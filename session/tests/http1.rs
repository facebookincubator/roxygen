/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::thread::ThreadId;
use std::time::Duration;

use bytes::Bytes;
use roxygen_core::buf_queue::BufQueue;
use roxygen_core::byte_event::ByteEventType;
use roxygen_core::byte_event::HttpByteEvent;
use roxygen_core::byte_event::HttpByteEventCallback;
use roxygen_core::byte_event::HttpByteEventRegistration;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpBodyEventKind;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::events::ResumeStatus;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::headers::HttpHeaders;
use roxygen_core::http::HttpMethod;
use roxygen_core::http::TransportDirection;
use roxygen_core::source::HttpSource;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::cancellation::CancellationSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::driver::WorkerDriver;
use roxygen_runtime::tokio_host::HostedWorker;
use roxygen_runtime::tokio_host::HostedWorkerOptions;
use roxygen_runtime::wait::CancellableBaton;
use roxygen_runtime::worker::WorkerContext;
use roxygen_runtime::worker::WorkerHandle;
use roxygen_transport::byte_event::ByteEventWriteFlags;
use roxygen_transport::byte_stream::LocalTransportFuture;
use roxygen_transport::byte_stream::TransportWriteError;
use roxygen_transport::byte_stream::WriteInfo;
use tokio::runtime::Builder;
use tokio::task::LocalSet;

use crate::driver::SessionConfig;
use crate::driver::SessionRead;
use crate::driver::SessionReader;
use crate::driver::SessionTransport;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CloseKind {
    Open,
    ShutdownWrite,
    Closed,
    Reset,
}

struct TransportState {
    reads: VecDeque<ReadAction>,
    writes: Vec<Vec<u8>>,
    write_error: Option<HttpErrorCode>,
    write_gate: Option<(Vec<u8>, Rc<tokio::sync::Notify>)>,
    write_flags: Vec<ByteEventWriteFlags>,
    expected_drops_before_reset: Option<(Arc<AtomicUsize>, usize)>,
    close: CloseKind,
}

fn queue(bytes: &[u8]) -> BufQueue {
    BufQueue::from_bytes(Bytes::copy_from_slice(bytes), bytes.len()).unwrap()
}

/// Runs `suite` with every `run_on_worker` test in it on a `HostedWorker`,
/// whose owner thread drives a wheel timer: the session's timed batons and
/// host sleeps take slots on it.
pub(crate) fn on_hosted_workers(suite: impl FnOnce()) {
    struct Restore(bool);

    impl Drop for Restore {
        fn drop(&mut self) {
            ON_HOSTED_WORKER.set(self.0);
        }
    }

    let _restore = Restore(ON_HOSTED_WORKER.replace(true));
    suite();
}
enum ReadAction {
    Data(Vec<u8>),
    DataEof(Vec<u8>),
    YieldData(Vec<u8>),
    WaitData(Arc<tokio::sync::Notify>, Vec<u8>),
    WaitDataOrCancellation(Arc<tokio::sync::Notify>, Vec<u8>),
    WaitEof(Arc<tokio::sync::Notify>),
    WaitError(Arc<tokio::sync::Notify>, HttpErrorCode),
    Eof,
    Error(HttpErrorCode),
}

struct ScriptedTransport {
    state: Rc<RefCell<TransportState>>,
}

impl ScriptedTransport {
    fn new(reads: impl IntoIterator<Item = ReadAction>) -> (Rc<Self>, Rc<RefCell<TransportState>>) {
        let state = Rc::new(RefCell::new(TransportState {
            reads: reads.into_iter().collect(),
            writes: Vec::new(),
            write_error: None,
            write_gate: None,
            write_flags: Vec::new(),
            expected_drops_before_reset: None,
            close: CloseKind::Open,
        }));
        (
            Rc::new(Self {
                state: Rc::clone(&state),
            }),
            state,
        )
    }
}

impl SessionTransport for ScriptedTransport {
    fn read(
        &self,
        _context: &WorkerContext,
        _maximum: usize,
        _allocation_size: usize,
        _timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<SessionRead, HttpError>> {
        let action = self.state.borrow_mut().reads.pop_front();
        Box::pin(async move {
            match action {
                Some(ReadAction::Data(bytes)) => Ok(SessionRead::new(queue(&bytes), false)),
                Some(ReadAction::DataEof(bytes)) => Ok(SessionRead::new(queue(&bytes), true)),
                Some(ReadAction::YieldData(bytes)) => {
                    tokio::task::yield_now().await;
                    Ok(SessionRead::new(queue(&bytes), false))
                }
                Some(ReadAction::WaitData(ready, bytes)) => {
                    ready.notified().await;
                    tokio::task::yield_now().await;
                    Ok(SessionRead::new(queue(&bytes), false))
                }
                Some(ReadAction::WaitDataOrCancellation(ready, bytes)) => {
                    let cancelled = CancellableBaton::new();
                    tokio::select! {
                        () = ready.notified() => Ok(SessionRead::new(queue(&bytes), false)),
                        _ = cancelled.wait(cancellation) => Err(HttpError::with_message(
                            HttpErrorCode::CORO_CANCELLED,
                            b"H1 peer read cancelled",
                        )),
                    }
                }
                Some(ReadAction::WaitEof(ready)) => {
                    ready.notified().await;
                    Ok(SessionRead::new(BufQueue::new(0), true))
                }
                Some(ReadAction::WaitError(ready, code)) => {
                    ready.notified().await;
                    Err(HttpError::with_message(
                        code,
                        b"scripted delayed read failure",
                    ))
                }
                Some(ReadAction::Eof) => Ok(SessionRead::new(BufQueue::new(0), true)),
                Some(ReadAction::Error(code)) => {
                    Err(HttpError::with_message(code, b"scripted read failure"))
                }
                None => {
                    let baton = CancellableBaton::new();
                    let _ = baton.wait(cancellation).await;
                    Err(HttpError::with_message(
                        HttpErrorCode::CORO_CANCELLED,
                        b"scripted read cancelled",
                    ))
                }
            }
        })
    }

    fn write(
        &self,
        _context: &WorkerContext,
        data: BufQueue,
        flags: ByteEventWriteFlags,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
        let len = data.chain_length();
        let bytes = data.coalesce(len).expect("bounded scripted write").to_vec();
        let error = self.state.borrow().write_error;
        let gate = self
            .state
            .borrow()
            .write_gate
            .as_ref()
            .filter(|(needle, _)| {
                bytes
                    .windows(needle.len())
                    .any(|part| part == needle.as_slice())
            })
            .map(|(_, gate)| Rc::clone(gate));
        if error.is_none() {
            let mut state = self.state.borrow_mut();
            state.writes.push(bytes);
            state.write_flags.push(flags);
        }
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.notified().await;
            }
            match error {
                Some(code) => Err(TransportWriteError::new(
                    HttpError::with_message(code, b"scripted write failure"),
                    0,
                )),
                None => Ok(WriteInfo { bytes_written: len }),
            }
        })
    }

    fn shutdown_write(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.state.borrow_mut().close = CloseKind::ShutdownWrite;
        Ok(())
    }

    fn close(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.state.borrow_mut().close = CloseKind::Closed;
        Ok(())
    }

    fn close_with_reset(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        let mut state = self.state.borrow_mut();
        if let Some((drops, expected)) = &state.expected_drops_before_reset {
            assert_eq!(drops.load(Ordering::SeqCst), *expected);
        }
        state.close = CloseKind::Reset;
        Ok(())
    }
}

/// Reads started through each path of a [`ReaderTransport`].
#[derive(Default)]
pub(crate) struct ReadCounts {
    pub(crate) direct: Cell<usize>,
    pub(crate) reader: Cell<usize>,
}

/// Delegates to `inner`, and offers `inner`'s reads through a [`SessionReader`] as well as
/// through `read`, counting the reads each path starts.
pub(crate) struct ReaderTransport {
    inner: Rc<dyn SessionTransport>,
    counts: Rc<ReadCounts>,
}

impl ReaderTransport {
    pub(crate) fn new(inner: Rc<dyn SessionTransport>) -> (Rc<Self>, Rc<ReadCounts>) {
        let counts = Rc::new(ReadCounts::default());
        (
            Rc::new(Self {
                inner,
                counts: Rc::clone(&counts),
            }),
            counts,
        )
    }
}

/// Reads one `inner.read` future at a time.
struct FutureReader {
    inner: Rc<dyn SessionTransport>,
    context: WorkerContext,
    timeout: Duration,
    cancellation: CancellationToken,
    read: Option<LocalTransportFuture<Result<SessionRead, HttpError>>>,
    counts: Rc<ReadCounts>,
}

impl SessionReader for FutureReader {
    fn start_read(&mut self, maximum: usize, allocation_size: usize) -> Result<(), HttpError> {
        assert!(self.read.is_none(), "one read at a time");
        self.counts.reader.set(self.counts.reader.get() + 1);
        self.read = Some(self.inner.read(
            &self.context,
            maximum,
            allocation_size,
            self.timeout,
            self.cancellation.clone(),
        ));
        Ok(())
    }

    fn poll_read(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> Poll<Result<SessionRead, HttpError>> {
        let read = self.read.as_mut().expect("a polled read was started");
        let result = std::task::ready!(read.as_mut().poll(context));
        self.read = None;
        Poll::Ready(result)
    }
}

impl SessionTransport for ReaderTransport {
    fn try_write_queue(
        &self,
        context: &WorkerContext,
        maximum_write_size: usize,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn crate::driver::SessionWriteQueue>>, HttpError> {
        self.inner
            .try_write_queue(context, maximum_write_size, timeout, cancellation)
    }

    fn try_reader(
        &self,
        context: &WorkerContext,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn SessionReader>>, HttpError> {
        Ok(Some(Box::new(FutureReader {
            inner: Rc::clone(&self.inner),
            context: context.clone(),
            timeout,
            cancellation,
            read: None,
            counts: Rc::clone(&self.counts),
        })))
    }

    fn read(
        &self,
        context: &WorkerContext,
        maximum: usize,
        allocation_size: usize,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<SessionRead, HttpError>> {
        self.counts.direct.set(self.counts.direct.get() + 1);
        self.inner
            .read(context, maximum, allocation_size, timeout, cancellation)
    }

    fn write(
        &self,
        context: &WorkerContext,
        data: BufQueue,
        flags: ByteEventWriteFlags,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
        self.inner
            .write(context, data, flags, timeout, cancellation)
    }

    fn shutdown_write(&self, context: &WorkerContext) -> Result<(), HttpError> {
        self.inner.shutdown_write(context)
    }

    fn close(&self, context: &WorkerContext) -> Result<(), HttpError> {
        self.inner.close(context)
    }

    fn close_with_reset(&self, context: &WorkerContext) -> Result<(), HttpError> {
        self.inner.close_with_reset(context)
    }

    fn peer_identity(
        &self,
        context: &WorkerContext,
    ) -> Result<Option<roxygen_transport::byte_stream::PeerIdentity>, HttpError> {
        self.inner.peer_identity(context)
    }
}

/// The reads a [`GatedReaderTransport`]'s reader may return, and how often it was polled.
#[derive(Default)]
pub(crate) struct ReadGate {
    /// Reads let through and not yet returned.
    open: Cell<usize>,
    /// The waker of the reader's last pending poll, or of the poll that returned a drained read.
    waker: RefCell<Option<std::task::Waker>>,
    /// `poll_read` calls, one per `poll_start_read`, that found the gate closed or returned a
    /// read. A poll that waits only for `inner`'s own read future is not counted.
    pub(crate) polls: Cell<usize>,
    /// Reads returned.
    pub(crate) reads: Cell<usize>,
}

impl ReadGate {
    /// Lets one more read through, and wakes the reader.
    pub(crate) fn open_one(&self) {
        self.open.set(self.open.get() + 1);
        let waker = self.waker.borrow_mut().take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Whether the reader waits for the gate: no read is let through and it keeps a waker.
    pub(crate) fn waiting(&self) -> bool {
        self.open.get() == 0 && self.waker.borrow().is_some()
    }
}

/// Delegates to `inner`, and offers `inner`'s reads only through a reader that returns each
/// once the [`ReadGate`] lets it through, as a socket returns bytes once they arrive. A read
/// returned with no further read let through reports the transport drained and keeps the waker
/// of its poll for the gate's next opening, as the native TCP reader does.
pub(crate) struct GatedReaderTransport {
    inner: Rc<dyn SessionTransport>,
    gate: Rc<ReadGate>,
}

impl GatedReaderTransport {
    pub(crate) fn new(inner: Rc<dyn SessionTransport>) -> (Rc<Self>, Rc<ReadGate>) {
        let gate = Rc::new(ReadGate::default());
        (
            Rc::new(Self {
                inner,
                gate: Rc::clone(&gate),
            }),
            gate,
        )
    }

    /// Runs `run` while opening the gate each time the reader waits for it, and returns the
    /// run's output with the reader's (polls, reads).
    pub(crate) async fn run_gated<T>(
        gate: &ReadGate,
        run: impl Future<Output = T>,
    ) -> (T, (usize, usize)) {
        let done = Cell::new(false);
        let (output, ()) = futures::join!(
            async {
                let output = run.await;
                done.set(true);
                output
            },
            async {
                while !done.get() {
                    tokio::task::yield_now().await;
                    if gate.waiting() {
                        gate.open_one();
                    }
                }
            }
        );
        (output, (gate.polls.get(), gate.reads.get()))
    }
}

/// How a test ends an owned driver whose drained reader is parked: it waits for its waker, with
/// no read started.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ParkedEnd {
    /// The peer's EOF arrives and wakes the reader, as a closed socket wakes a drained reader.
    PeerEof,
    /// The next read fails with this code and wakes the reader, as a reset
    /// (`TRANSPORT_READ_ERROR`) or dropped (`DROPPED`) transport wakes a drained reader.
    ReadError(HttpErrorCode),
    /// The connection is drained, or closed once idle: the driver's idle close requests the
    /// read's cancellation and marks the read wake in the same call (`close_idle`).
    Close,
    /// The connection is cancelled: the abort resets the transport, which requests the read's
    /// cancellation and marks the read wake in the same call (`reset_transport`).
    Cancel,
}

struct GatedReader {
    inner: Rc<dyn SessionTransport>,
    context: WorkerContext,
    timeout: Duration,
    cancellation: CancellationToken,
    gate: Rc<ReadGate>,
    read: Option<LocalTransportFuture<Result<SessionRead, HttpError>>>,
    drained: bool,
}

impl SessionReader for GatedReader {
    fn start_read(&mut self, maximum: usize, allocation_size: usize) -> Result<(), HttpError> {
        assert!(self.read.is_none(), "one read at a time");
        self.drained = false;
        self.read = Some(self.inner.read(
            &self.context,
            maximum,
            allocation_size,
            self.timeout,
            self.cancellation.clone(),
        ));
        Ok(())
    }

    fn poll_read(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> Poll<Result<SessionRead, HttpError>> {
        if self.gate.open.get() == 0 {
            self.gate.polls.set(self.gate.polls.get() + 1);
            *self.gate.waker.borrow_mut() = Some(context.waker().clone());
            return Poll::Pending;
        }
        let read = self.read.as_mut().expect("a polled read was started");
        let result = std::task::ready!(read.as_mut().poll(context));
        self.gate.polls.set(self.gate.polls.get() + 1);
        self.read = None;
        self.gate.open.set(self.gate.open.get() - 1);
        self.gate.reads.set(self.gate.reads.get() + 1);
        self.drained = self.gate.open.get() == 0 && matches!(&result, Ok(read) if !read.is_eof());
        if self.drained {
            *self.gate.waker.borrow_mut() = Some(context.waker().clone());
        }
        Poll::Ready(result)
    }

    fn is_drained(&self) -> bool {
        self.drained
    }
}

impl SessionTransport for GatedReaderTransport {
    fn try_write_queue(
        &self,
        context: &WorkerContext,
        maximum_write_size: usize,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn crate::driver::SessionWriteQueue>>, HttpError> {
        self.inner
            .try_write_queue(context, maximum_write_size, timeout, cancellation)
    }

    fn try_reader(
        &self,
        context: &WorkerContext,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn SessionReader>>, HttpError> {
        Ok(Some(Box::new(GatedReader {
            inner: Rc::clone(&self.inner),
            context: context.clone(),
            timeout,
            cancellation,
            gate: Rc::clone(&self.gate),
            read: None,
            drained: false,
        })))
    }

    fn read(
        &self,
        _context: &WorkerContext,
        _maximum: usize,
        _allocation_size: usize,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<SessionRead, HttpError>> {
        panic!("a driver reads a transport that offers a reader only through it");
    }

    fn write(
        &self,
        context: &WorkerContext,
        data: BufQueue,
        flags: ByteEventWriteFlags,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
        self.inner
            .write(context, data, flags, timeout, cancellation)
    }

    fn shutdown_write(&self, context: &WorkerContext) -> Result<(), HttpError> {
        self.inner.shutdown_write(context)
    }

    fn close(&self, context: &WorkerContext) -> Result<(), HttpError> {
        self.inner.close(context)
    }

    fn close_with_reset(&self, context: &WorkerContext) -> Result<(), HttpError> {
        self.inner.close_with_reset(context)
    }

    fn peer_identity(
        &self,
        context: &WorkerContext,
    ) -> Result<Option<roxygen_transport::byte_stream::PeerIdentity>, HttpError> {
        self.inner.peer_identity(context)
    }
}

fn run_local<T: 'static>(test: impl Future<Output = T> + 'static) -> T {
    Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("current-thread runtime")
        .block_on(LocalSet::new().run_until(test))
}

thread_local! {
    /// Whether `run_on_worker` runs its tests on a `HostedWorker`.
    static ON_HOSTED_WORKER: Cell<bool> = const { Cell::new(false) };
}

/// Whether `run_on_worker` tests run on a `HostedWorker` (`on_hosted_workers`).
pub(crate) fn on_hosted_worker() -> bool {
    ON_HOSTED_WORKER.get()
}

/// Runs `test` as a command on a fresh `HostedWorker` and joins the worker.
pub(crate) fn run_on_hosted_worker<T: Send + 'static>(
    test: impl FnOnce(WorkerContext) -> Pin<Box<dyn Future<Output = T>>> + Send + 'static,
) -> T {
    let worker = HostedWorker::spawn(HostedWorkerOptions {
        command_capacity: NonZeroUsize::new(16).expect("nonzero capacity"),
        thread_name: "owned-timers".to_owned(),
        on_owner_thread_stop: None,
    })
    .expect("hosted worker starts");
    let call = worker
        .handle()
        .call_local(move |context| {
            assert!(
                context.host().wheel_timer().is_some(),
                "a hosted worker drives a wheel timer"
            );
            test(context)
        })
        .expect("worker call");
    let result = futures::executor::block_on(call).expect("worker call completed");
    drop(worker);
    result
}

pub(crate) fn run_on_worker<T: Send + 'static>(
    test: impl FnOnce(WorkerContext) -> Pin<Box<dyn Future<Output = T>>> + Send + 'static,
) -> T {
    if on_hosted_worker() {
        return run_on_hosted_worker(test);
    }
    run_local(async move {
        let (worker, driver) = WorkerDriver::new(16).unwrap();
        let call = worker
            .call_local(move |context| {
                let worker = context.handle().clone();
                async move {
                    let result = test(context).await;
                    worker.begin_shutdown();
                    result
                }
            })
            .unwrap();
        let (_, result) = tokio::join!(driver, call);
        result.expect("worker call completed")
    })
}

/// `run_on_worker` on a runtime with I/O enabled, for loopback sockets.
fn run_on_io_worker<T: Send + 'static>(
    test: impl FnOnce(WorkerContext) -> Pin<Box<dyn Future<Output = T>>> + Send + 'static,
) -> T {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("I/O runtime")
        .block_on(LocalSet::new().run_until(async move {
            let (worker, driver) = WorkerDriver::new(16).unwrap();
            let call = worker
                .call_local(move |context| {
                    let worker = context.handle().clone();
                    async move {
                        let result = test(context).await;
                        worker.begin_shutdown();
                        result
                    }
                })
                .unwrap();
            let (_, result) = tokio::join!(driver, call);
            result.expect("worker call completed")
        }))
}
mod owned_h1 {
    include!("owned_h1.rs");
}

mod owned_upstream_h1 {
    include!("owned_upstream_h1.rs");
}
