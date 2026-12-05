/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

mod tcp_tls {
    use std::cell::Cell;
    use std::cell::RefCell;
    use std::collections::VecDeque;
    #[cfg(unix)]
    use std::error::Error;
    use std::future::Future;
    use std::future::poll_fn;
    use std::io;
    use std::io::Read;
    use std::net::IpAddr;
    use std::net::Ipv4Addr;
    use std::net::SocketAddr;
    #[cfg(unix)]
    use std::panic::AssertUnwindSafe;
    #[cfg(target_os = "linux")]
    use std::panic::catch_unwind;
    #[cfg(unix)]
    use std::panic::panic_any;
    #[cfg(unix)]
    use std::panic::resume_unwind;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Wake;
    use std::task::Waker;
    use std::thread::ThreadId;
    use std::time::Duration;

    #[cfg(unix)]
    use futures::FutureExt;
    use roxygen_core::buf_queue::BufQueue;
    use roxygen_core::byte_event::ByteEventType;
    use roxygen_core::byte_event::HttpByteEvent;
    use roxygen_core::byte_event::HttpByteEventCallback;
    use roxygen_core::byte_event::HttpByteEventRegistration;
    use roxygen_core::connection::TlsSessionFacts;
    use roxygen_core::error::HttpError;
    use roxygen_core::error::HttpErrorCode;
    use roxygen_core::ids::StreamId;
    use roxygen_core::message::SocketAddress;
    use roxygen_runtime::cancellation::CancellationSource;
    use roxygen_runtime::cancellation::CancellationToken;
    use roxygen_runtime::driver::WorkerDriver;
    #[cfg(target_os = "linux")]
    use roxygen_runtime::managed::QuiesceFuture;
    #[cfg(target_os = "linux")]
    use roxygen_runtime::managed::RuntimeConfig;
    #[cfg(target_os = "linux")]
    use roxygen_runtime::managed::RuntimeOwner;
    #[cfg(unix)]
    use roxygen_runtime::worker::WorkerContext;
    use roxygen_runtime::worker::WorkerHandle;
    use roxygen_runtime::worker::WorkerState;
    use rustls::ClientConfig;
    use rustls::NamedGroup;
    use rustls::RootCertStore;
    use rustls::ServerConfig;
    use rustls::client::ClientSessionMemoryCache;
    use rustls::client::ClientSessionStore;
    use rustls::client::Tls12ClientSessionValue;
    use rustls::client::Tls13ClientSessionValue;
    use rustls::crypto::CryptoProvider;
    use rustls::crypto::cipher::OutboundChunks;
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::PrivateKeyDer;
    use rustls::pki_types::ServerName;
    use rustls::server::ProducesTickets;
    use tokio::io::AsyncBufRead;
    use tokio::io::AsyncRead;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWrite;
    use tokio::io::AsyncWriteExt;
    #[cfg(target_os = "linux")]
    use tokio::io::Interest;
    use tokio::io::ReadBuf;
    use tokio::net::TcpListener;
    use tokio::net::TcpSocket;
    use tokio::net::TcpStream;
    use tokio::runtime::Builder;
    #[cfg(unix)]
    use tokio::sync::oneshot;
    use tokio::task::LocalSet;
    use tokio::task::coop;
    use tokio::time;
    use tokio_rustls::TlsAcceptor;
    use tokio_rustls::TlsConnector;

    use crate::TlsAlpnMismatch;
    use crate::TlsClientTrust;
    use crate::TlsClientVerification;
    use crate::TlsHandshakeFailureKind;
    use crate::TlsServerResumption;
    use crate::TlsServerSettings;
    use crate::byte_event::ByteEventWriteFlags;
    use crate::byte_stream::ByteEventCapability;
    use crate::byte_stream::ByteEventWriteState;
    use crate::byte_stream::ByteStreamLimits;
    use crate::byte_stream::ByteStreamTransport;
    use crate::byte_stream::LocalTransportFuture;
    use crate::byte_stream::OwnedByteStream;
    use crate::byte_stream::PeerIdentity;
    use crate::byte_stream::TransportEndpoint;
    use crate::byte_stream::TransportRead;
    #[cfg(target_os = "linux")]
    use crate::byte_stream::TransportRetirement;
    #[cfg(target_os = "linux")]
    use crate::byte_stream::TransportRetirementError;
    use crate::byte_stream::close_path_errors_for_test;
    use crate::byte_stream::read_queue_rebuilds_for_test;
    #[cfg(target_os = "linux")]
    use crate::established::AdoptedIoCompletion;
    #[cfg(target_os = "linux")]
    use crate::established::AdoptedIoState;
    use crate::established::AdoptedStream;
    use crate::established::EstablishedIo;
    #[cfg(target_os = "linux")]
    use crate::established::IoDropPublisher;
    use crate::established::adopt_local;
    use crate::tcp::AcceptedTcpStream;
    use crate::tcp::AwaitError;
    use crate::tcp::ConnectDeadline;
    use crate::tcp::OwnedRead;
    use crate::tcp::TcpConnectOptions;
    #[cfg(unix)]
    use crate::tcp::TcpSocketOption;
    #[cfg(unix)]
    use crate::tcp::TcpSocketOptionPhase;
    #[cfg(unix)]
    use crate::tcp::TcpSocketOptionValue;
    use crate::tcp::TcpTransport;
    use crate::tcp::TokioByteStream;
    use crate::tcp::accepted_stream_prepares_for_test;
    use crate::tcp::await_connect_with_deadline;
    use crate::tcp::close_drain_activations_for_test;
    #[cfg(unix)]
    use crate::tcp::connect_socket_with_options;
    use crate::tcp::last_tcp_first_reservation_for_test;
    use crate::tcp::owned_from_stream;
    #[cfg(target_os = "linux")]
    use crate::tcp::read_polls_for_test;
    use crate::tcp::setup_future;
    use crate::tcp::socket_address;
    use crate::tcp::tcp_first_reservations_for_test;
    use crate::tcp::tcp_queue_checks_for_test;
    use crate::tcp::write_iovec_vecs_for_test;
    use crate::tcp_zero_copy::SendOutcome;
    use crate::tcp_zero_copy::TcpZeroCopy;
    use crate::tls::CiphertextBackgroundForTest;
    use crate::tls::OwnedCiphertextStream;
    use crate::tls::OwnedTlsStream;
    use crate::tls::TlsClientOptions;
    use crate::tls::TlsPeerIdentityVerifier;
    use crate::tls::TlsServerOptions;
    use crate::tls::TlsStreamAccess;
    use crate::tls::TlsTransport;
    use crate::tls::await_handshake_with_deadline;
    use crate::tls::builtin_crypto_provider;
    use crate::tls::tls_error;
    use crate::tls_handshake_failure_kind;
    use crate::tls_handshake_rustls_error;

    std::thread_local! {
        static ESCAPED_TCP: RefCell<Option<(
            OwnedByteStream,
            LocalTransportFuture<Result<TransportRead, HttpError>>,
        )>> = const { RefCell::new(None) };
        static ESCAPED_SETUP: RefCell<
            Option<LocalTransportFuture<Result<(), HttpError>>>,
        > = const { RefCell::new(None) };
        static ESCAPED_HANDSHAKE: RefCell<
            Option<LocalTransportFuture<Result<TlsTransport, HttpError>>>,
        > = const { RefCell::new(None) };
        static ESCAPED_DRAIN: RefCell<Option<OwnedByteStream>> = const { RefCell::new(None) };
    }

    #[derive(Default)]
    struct WakeSignal {
        woken: AtomicBool,
        notify: tokio::sync::Notify,
    }

    impl WakeSignal {
        fn take(&self) -> bool {
            self.woken.swap(false, Ordering::AcqRel)
        }

        async fn wait(&self) {
            while !self.take() {
                self.notify.notified().await;
            }
        }
    }

    #[test]
    fn mapped_ipv6_socket_addresses_are_exposed_as_ipv4() {
        let mapped = SocketAddr::new(
            IpAddr::V6(Ipv4Addr::new(192, 0, 2, 17).to_ipv6_mapped()),
            443,
        );
        assert_eq!(
            socket_address(mapped),
            SocketAddress::new("192.0.2.17", 443)
        );
    }

    impl Wake for WakeSignal {
        fn wake(self: Arc<Self>) {
            self.woken.store(true, Ordering::Release);
            self.notify.notify_one();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.woken.store(true, Ordering::Release);
            self.notify.notify_one();
        }
    }

    struct SetupDropProbe {
        drops: Arc<AtomicUsize>,
        states: Arc<std::sync::Mutex<Vec<WorkerState>>>,
        threads: Arc<std::sync::Mutex<Vec<ThreadId>>>,
        worker: WorkerHandle,
    }

    impl Drop for SetupDropProbe {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::AcqRel);
            self.states.lock().unwrap().push(self.worker.state());
            self.threads
                .lock()
                .unwrap()
                .push(std::thread::current().id());
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    enum DrainAction {
        Write(ThreadId),
        ShutdownReady(ThreadId),
        ShutdownPending(ThreadId),
        Drop(WorkerState, ThreadId),
    }

    #[derive(Default)]
    struct DrainState {
        write_ready: bool,
        write_error: bool,
        shutdown_permits: usize,
        write_waker: Option<Waker>,
        shutdown_waker: Option<Waker>,
        observer_waker: Option<Waker>,
        actions: Vec<DrainAction>,
    }

    #[derive(Clone, Default)]
    struct DrainControl(Arc<std::sync::Mutex<DrainState>>);

    impl DrainControl {
        fn allow_write(&self) {
            let waker = {
                let mut state = self.0.lock().unwrap();
                state.write_ready = true;
                state.write_waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }

        fn fail_write(&self) {
            let waker = {
                let mut state = self.0.lock().unwrap();
                state.write_ready = true;
                state.write_error = true;
                state.write_waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }

        fn permit_shutdowns(&self, count: usize) {
            let waker = {
                let mut state = self.0.lock().unwrap();
                state.shutdown_permits += count;
                state.shutdown_waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }

        fn actions(&self) -> Vec<DrainAction> {
            self.0.lock().unwrap().actions.clone()
        }

        async fn wait_for_action(&self, predicate: impl Fn(&DrainAction) -> bool) {
            std::future::poll_fn(|context| {
                let mut state = self.0.lock().unwrap();
                if state.actions.iter().any(&predicate) {
                    Poll::Ready(())
                } else {
                    state.observer_waker = Some(context.waker().clone());
                    Poll::Pending
                }
            })
            .await;
        }
    }

    struct DrainStream {
        control: DrainControl,
        worker: WorkerHandle,
    }

    impl AsyncRead for DrainStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for DrainStream {
        fn poll_write(
            self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            let mut state = self.control.0.lock().unwrap();
            if !state.write_ready {
                state.write_waker = Some(context.waker().clone());
                return Poll::Pending;
            }
            state
                .actions
                .push(DrainAction::Write(std::thread::current().id()));
            if state.write_error {
                Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
            } else {
                Poll::Ready(Ok(buffer.len()))
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            let mut state = self.control.0.lock().unwrap();
            let action = if state.shutdown_permits == 0 {
                state.shutdown_waker = Some(context.waker().clone());
                DrainAction::ShutdownPending(std::thread::current().id())
            } else {
                state.shutdown_permits -= 1;
                DrainAction::ShutdownReady(std::thread::current().id())
            };
            state.actions.push(action.clone());
            if let Some(waker) = state.observer_waker.take() {
                waker.wake();
            }
            match action {
                DrainAction::ShutdownPending(_) => Poll::Pending,
                DrainAction::ShutdownReady(_) => Poll::Ready(Ok(())),
                _ => unreachable!(),
            }
        }
    }

    impl TokioByteStream for DrainStream {
        fn prepare_reset(&self) {}
    }

    /// A stream that offers the native write queue. Its first write panics and its later writes
    /// take every byte into `written`.
    struct FirstWritePanicStream {
        panicked: bool,
        written: Rc<RefCell<Vec<u8>>>,
    }

    impl AsyncRead for FirstWritePanicStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for FirstWritePanicStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            if !std::mem::replace(&mut self.panicked, true) {
                panic!("the first write attempt panics");
            }
            self.written.borrow_mut().extend_from_slice(buffer);
            Poll::Ready(Ok(buffer.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl TokioByteStream for FirstWritePanicStream {
        const WRITE_QUEUE: bool = true;

        fn prepare_reset(&self) {}
    }

    /// A stream whose reads can report a drained stream, as plaintext TCP's do. Its first read
    /// poll panics and its later polls return `data` once.
    struct FirstReadPanicStream {
        panicked: bool,
        data: Option<&'static [u8]>,
    }

    impl AsyncRead for FirstReadPanicStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if !std::mem::replace(&mut self.panicked, true) {
                panic!("the first read poll panics");
            }
            match self.data.take() {
                Some(data) => {
                    buffer.put_slice(data);
                    Poll::Ready(Ok(()))
                }
                None => Poll::Pending,
            }
        }
    }

    impl AsyncWrite for FirstReadPanicStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buffer.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl TokioByteStream for FirstReadPanicStream {
        const READ_DRAINS: bool = true;

        fn prepare_reset(&self) {}
    }

    struct BackingProbeStream {
        read_payload: Box<[u8]>,
        read_offset: usize,
        read_allocations: Rc<RefCell<Vec<usize>>>,
        write_pointers: Rc<RefCell<Vec<Vec<usize>>>>,
    }

    impl AsyncRead for BackingProbeStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let start = self.read_offset;
            if start == self.read_payload.len() {
                return Poll::Ready(Ok(()));
            }
            self.read_allocations
                .borrow_mut()
                .push(buffer.initialize_unfilled().as_ptr() as usize);
            let end = self.read_payload.len().min(start + buffer.remaining());
            buffer.put_slice(&self.read_payload[start..end]);
            self.read_offset = end;
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for BackingProbeStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.write_pointers
                .borrow_mut()
                .push(vec![buffer.as_ptr() as usize]);
            Poll::Ready(Ok(buffer.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffers: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            self.write_pointers.borrow_mut().push(
                buffers
                    .iter()
                    .map(|buffer| buffer.as_ptr() as usize)
                    .collect(),
            );
            Poll::Ready(Ok(buffers.iter().map(|buffer| buffer.len()).sum()))
        }
    }

    impl TokioByteStream for BackingProbeStream {
        fn prepare_reset(&self) {}
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct ReadPoll {
        offered: usize,
        /// Bytes read, or `None` when the poll did not complete with data or EOF.
        filled: Option<usize>,
    }

    /// Delegates to a real TCP stream and records every read poll.
    struct ReadPollProbe {
        stream: TcpStream,
        polls: Rc<RefCell<Vec<ReadPoll>>>,
    }

    impl AsyncRead for ReadPollProbe {
        fn poll_read(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let offered = buffer.remaining();
            let before = buffer.filled().len();
            let result = Pin::new(&mut self.stream).poll_read(context, buffer);
            let filled =
                matches!(result, Poll::Ready(Ok(()))).then(|| buffer.filled().len() - before);
            self.polls.borrow_mut().push(ReadPoll { offered, filled });
            result
        }
    }

    impl AsyncWrite for ReadPollProbe {
        fn poll_write(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.stream).poll_write(context, buffer)
        }

        fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_flush(context)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_shutdown(context)
        }
    }

    impl TokioByteStream for ReadPollProbe {
        fn prepare_reset(&self) {}
    }

    /// Checks that the pending polls before a read's first bytes each offered
    /// `allocation_size`, and returns the later polls as (offered, filled).
    fn data_polls(polls: Vec<ReadPoll>, allocation_size: usize) -> Vec<(usize, usize)> {
        let first_data = polls
            .iter()
            .position(|poll| poll.filled.is_some())
            .unwrap_or(polls.len());
        assert!(
            polls[..first_data]
                .iter()
                .all(|poll| poll.offered == allocation_size),
            "{polls:?}",
        );
        polls[first_data..]
            .iter()
            .map(|poll| {
                let filled = poll.filled.unwrap_or_else(|| panic!("{polls:?}"));
                (poll.offered, filled)
            })
            .collect()
    }

    fn pattern(length: usize, seed: u8) -> Vec<u8> {
        (0..length)
            .map(|index| (index % 251) as u8 ^ seed)
            .collect()
    }

    #[derive(Clone, Copy)]
    enum CiphertextSend {
        Pending,
        Write(usize),
        Error(io::ErrorKind),
    }

    #[derive(Default)]
    struct CiphertextProbeState {
        sends: VecDeque<CiphertextSend>,
        borrowed_sends: VecDeque<CiphertextSend>,
        borrowed_pointers: Vec<usize>,
        begin_lengths: Vec<usize>,
        zero_copy_flags: Vec<bool>,
        attempted_pointers: Vec<usize>,
        written: Vec<u8>,
        operations: Vec<&'static str>,
        zero_copy_threshold: usize,
        reset: bool,
        abandoned: bool,
        send_waker: Option<Waker>,
        observer_waker: Option<Waker>,
    }

    #[derive(Clone, Default)]
    struct CiphertextProbeControl(Rc<RefCell<CiphertextProbeState>>);

    impl CiphertextProbeControl {
        fn stream(&self, sends: impl IntoIterator<Item = CiphertextSend>) -> CiphertextProbeStream {
            self.0.borrow_mut().sends.extend(sends);
            CiphertextProbeStream {
                control: self.clone(),
            }
        }

        /// A stream with `FLUSH_IS_NOOP` set, as TCP streams have.
        fn noop_flush_stream(
            &self,
            sends: impl IntoIterator<Item = CiphertextSend>,
        ) -> CiphertextProbeStream<true> {
            self.0.borrow_mut().sends.extend(sends);
            CiphertextProbeStream {
                control: self.clone(),
            }
        }

        fn allow_send(&self, written: usize) {
            let waker = {
                let mut state = self.0.borrow_mut();
                state.sends.push_back(CiphertextSend::Write(written));
                state.send_waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }

        async fn wait_written(&self, length: usize) {
            std::future::poll_fn(|context| {
                let mut state = self.0.borrow_mut();
                if state.written.len() >= length {
                    Poll::Ready(())
                } else {
                    state.observer_waker = Some(context.waker().clone());
                    Poll::Pending
                }
            })
            .await;
        }
    }

    struct CiphertextProbeStream<const NOOP_FLUSH: bool = false> {
        control: CiphertextProbeControl,
    }

    impl<const NOOP_FLUSH: bool> AsyncRead for CiphertextProbeStream<NOOP_FLUSH> {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl<const NOOP_FLUSH: bool> AsyncWrite for CiphertextProbeStream<NOOP_FLUSH> {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "owned-write hook is required",
            )))
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.control.0.borrow_mut().operations.push("flush");
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.control.0.borrow_mut().operations.push("shutdown");
            Poll::Ready(Ok(()))
        }
    }

    impl<const NOOP_FLUSH: bool> TokioByteStream for CiphertextProbeStream<NOOP_FLUSH> {
        const FLUSH_IS_NOOP: bool = NOOP_FLUSH;

        fn prepare_reset(&self) {
            self.control.0.borrow_mut().reset = true;
        }

        fn begin_owned_write(&mut self, length: usize) -> bool {
            let mut state = self.control.0.borrow_mut();
            state.begin_lengths.push(length);
            length >= state.zero_copy_threshold
        }

        fn try_write_borrowed(
            &mut self,
            _context: &mut Context<'_>,
            buffers: &[io::IoSlice<'_>],
        ) -> io::Result<usize> {
            let mut state = self.control.0.borrow_mut();
            let Some(send) = state.borrowed_sends.pop_front() else {
                return Err(io::ErrorKind::WouldBlock.into());
            };
            state.borrowed_pointers.push(buffers[0].as_ptr() as usize);
            match send {
                CiphertextSend::Pending => Err(io::ErrorKind::WouldBlock.into()),
                CiphertextSend::Write(written) => {
                    state.written.extend(
                        buffers
                            .iter()
                            .flat_map(|buffer| buffer.iter().copied())
                            .take(written),
                    );
                    state.operations.push("borrowed write");
                    Ok(written)
                }
                CiphertextSend::Error(kind) => Err(kind.into()),
            }
        }

        fn poll_write_owned(
            &mut self,
            context: &mut Context<'_>,
            data: &BufQueue,
            zero_copy: bool,
        ) -> Poll<io::Result<usize>> {
            let mut state = self.control.0.borrow_mut();
            state.zero_copy_flags.push(zero_copy);
            state.attempted_pointers.push(
                data.front()
                    .expect("ciphertext write has a first segment")
                    .as_ptr() as usize,
            );
            match state.sends.pop_front().unwrap_or(CiphertextSend::Pending) {
                CiphertextSend::Pending => {
                    state.send_waker = Some(context.waker().clone());
                    Poll::Pending
                }
                CiphertextSend::Write(written) => {
                    let available = data.chain_length();
                    assert!(written <= available, "scripted write must fit ciphertext");
                    state.written.extend(
                        data.segments()
                            .flat_map(|segment| segment.iter().copied())
                            .take(written),
                    );
                    state.operations.push("write");
                    if let Some(waker) = state.observer_waker.take() {
                        waker.wake();
                    }
                    Poll::Ready(Ok(written))
                }
                CiphertextSend::Error(kind) => Poll::Ready(Err(kind.into())),
            }
        }

        fn abandon_zero_copy(&mut self) {
            self.control.0.borrow_mut().abandoned = true;
        }

        #[cfg(test)]
        fn zero_copy_owner_for_test(&self) -> Option<usize> {
            Some(7)
        }
    }

    #[derive(Clone, Copy)]
    enum TlsFlushAction {
        Pending,
        Ready,
        Error(io::ErrorKind),
    }

    struct ScriptedTlsStream<S = CiphertextProbeStream>
    where
        S: TokioByteStream,
    {
        transport: OwnedCiphertextStream<S>,
        ciphertext: &'static [u8],
        accepted_plaintext: usize,
        flushes: VecDeque<TlsFlushAction>,
        plaintext_writes: Rc<Cell<usize>>,
        wants_write: bool,
        wants_write_after_accept: bool,
        block_after_first: bool,
    }

    impl<S> AsyncRead for ScriptedTlsStream<S>
    where
        S: TokioByteStream,
    {
        fn poll_read(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.transport).poll_read(context, buffer)
        }
    }

    impl<S> AsyncBufRead for ScriptedTlsStream<S>
    where
        S: TokioByteStream,
    {
        fn poll_fill_buf(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<io::Result<&[u8]>> {
            let mut buffer = ReadBuf::new(&mut []);
            Pin::new(&mut self.transport)
                .poll_read(context, &mut buffer)
                .map_ok(|()| &[][..])
        }

        fn consume(self: Pin<&mut Self>, amount: usize) {
            assert_eq!(amount, 0);
        }
    }

    impl<S> AsyncWrite for ScriptedTlsStream<S>
    where
        S: TokioByteStream,
    {
        fn poll_write(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            plaintext: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.block_after_first && self.plaintext_writes.get() != 0 {
                return Poll::Pending;
            }
            let ciphertext = self.ciphertext;
            match Pin::new(&mut self.transport).poll_write(context, ciphertext) {
                Poll::Ready(Ok(_)) => {
                    self.plaintext_writes.set(self.plaintext_writes.get() + 1);
                    self.wants_write = self.wants_write_after_accept;
                    Poll::Ready(Ok(self.accepted_plaintext.min(plaintext.len())))
                }
                Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                Poll::Pending => Poll::Pending,
            }
        }

        fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.flushes.pop_front().unwrap_or(TlsFlushAction::Ready) {
                TlsFlushAction::Pending => Poll::Pending,
                TlsFlushAction::Ready => {
                    self.wants_write = false;
                    Pin::new(&mut self.transport).poll_flush(context)
                }
                TlsFlushAction::Error(kind) => {
                    self.wants_write = false;
                    Poll::Ready(Err(kind.into()))
                }
            }
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.transport).poll_shutdown(context)
        }
    }

    impl<S> TlsStreamAccess for ScriptedTlsStream<S>
    where
        S: TokioByteStream,
    {
        type Tcp = S;

        fn transport(&self) -> &OwnedCiphertextStream<Self::Tcp> {
            &self.transport
        }

        fn transport_mut(&mut self) -> &mut OwnedCiphertextStream<Self::Tcp> {
            &mut self.transport
        }

        fn wants_write(&self) -> bool {
            self.wants_write
        }

        fn decrypted_plaintext(&mut self) -> io::Result<&[u8]> {
            Ok(&[])
        }
    }

    struct ZeroCopyLifecycleStream {
        controller: Rc<RefCell<TcpZeroCopy>>,
        sends: Rc<RefCell<VecDeque<io::Result<usize>>>>,
        abandoned: Arc<AtomicBool>,
        shutdown_complete: Arc<AtomicBool>,
    }

    impl AsyncRead for ZeroCopyLifecycleStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for ZeroCopyLifecycleStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buffer.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.controller.borrow_mut().poll_drain(context) {
                Poll::Ready(()) => {
                    self.shutdown_complete.store(true, Ordering::Release);
                    Poll::Ready(Ok(()))
                }
                Poll::Pending => Poll::Pending,
            }
        }
    }

    impl TokioByteStream for ZeroCopyLifecycleStream {
        const SHUTDOWN_INLINE: bool = true;

        fn prepare_reset(&self) {}

        fn enable_zero_copy(
            &mut self,
            _context: &roxygen_runtime::worker::WorkerContext,
            threshold: usize,
        ) -> io::Result<bool> {
            Ok(self.controller.borrow_mut().enable_for_test(threshold))
        }

        fn set_zero_copy_reenable_threshold(&mut self, threshold: usize) {
            self.controller
                .borrow_mut()
                .set_reenable_threshold(threshold);
        }

        fn begin_owned_write(&mut self, length: usize) -> bool {
            self.controller.borrow_mut().begin_write(length)
        }

        fn poll_write_owned(
            &mut self,
            _context: &mut Context<'_>,
            data: &BufQueue,
            zero_copy: bool,
        ) -> Poll<io::Result<usize>> {
            let result = self
                .sends
                .borrow_mut()
                .pop_front()
                .unwrap_or_else(|| Err(io::ErrorKind::WouldBlock.into()));
            let (outcome, _) =
                self.controller
                    .borrow_mut()
                    .write_after_ready_for_test(data, zero_copy, [result]);
            match outcome {
                SendOutcome::Written(written) => Poll::Ready(Ok(written)),
                SendOutcome::Wait => Poll::Pending,
                SendOutcome::Error(error) => Poll::Ready(Err(error)),
                SendOutcome::RetryOrdinary => {
                    unreachable!("the production decision path consumes ordinary retries")
                }
            }
        }

        fn abandon_zero_copy(&mut self) {
            self.controller.borrow_mut().force_teardown();
            self.abandoned.store(true, Ordering::Release);
        }

        #[cfg(test)]
        fn zero_copy_owner_for_test(&self) -> Option<usize> {
            Some(self.controller.borrow().completion_owner_for_test())
        }

        #[cfg(test)]
        fn zero_copy_pending_for_test(&self) -> usize {
            self.controller.borrow().pending_count_for_test()
        }
    }

    impl Drop for DrainStream {
        fn drop(&mut self) {
            let mut state = self.control.0.lock().unwrap();
            state.actions.push(DrainAction::Drop(
                self.worker.state(),
                std::thread::current().id(),
            ));
            if let Some(waker) = state.observer_waker.take() {
                waker.wake();
            }
        }
    }

    #[derive(Clone, Default)]
    struct CapableEventControl {
        flags: Rc<RefCell<Vec<ByteEventWriteFlags>>>,
        pending: Rc<RefCell<Vec<(u64, ByteEventWriteState)>>>,
    }

    impl CapableEventControl {
        fn notify(&self, event_type: ByteEventType, offset: u64) {
            let ready = {
                let mut pending = self.pending.borrow_mut();
                let mut ready = Vec::new();
                let mut retained = Vec::new();
                for (boundary, events) in std::mem::take(&mut *pending) {
                    if boundary <= offset {
                        ready.push(events.clone());
                    }
                    if boundary > offset || !events.is_empty() {
                        retained.push((boundary, events));
                    }
                }
                *pending = retained;
                ready
            };
            for events in ready {
                events.fire(event_type, offset);
            }
            self.pending
                .borrow_mut()
                .retain(|(_, events)| !events.is_empty());
        }
    }

    struct CapableDrainStream {
        inner: DrainStream,
        events: CapableEventControl,
    }

    impl AsyncRead for CapableDrainStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(context, buffer)
        }
    }

    impl AsyncWrite for CapableDrainStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.inner).poll_write(context, buffer)
        }

        fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(context)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(context)
        }
    }

    impl TokioByteStream for CapableDrainStream {
        fn prepare_reset(&self) {}

        fn byte_event_capability(&self) -> ByteEventCapability {
            ByteEventCapability::TransportEvents
        }

        fn register_byte_events(
            &mut self,
            flags: ByteEventWriteFlags,
            transport_offset: u64,
            byte_events: Option<ByteEventWriteState>,
        ) -> io::Result<()> {
            self.events.flags.borrow_mut().push(flags);
            if let Some(byte_events) = byte_events {
                self.events
                    .pending
                    .borrow_mut()
                    .push((transport_offset, byte_events));
            }
            Ok(())
        }

        fn take_byte_events(&mut self) -> Vec<ByteEventWriteState> {
            std::mem::take(&mut *self.events.pending.borrow_mut())
                .into_iter()
                .map(|(_, events)| events)
                .collect()
        }
    }

    #[derive(Default)]
    struct TransportEventLog {
        fired: RefCell<Vec<HttpByteEvent>>,
        cancelled: RefCell<Vec<(HttpByteEvent, HttpErrorCode)>>,
    }

    impl HttpByteEventCallback for TransportEventLog {
        fn on_byte_event(&self, event: HttpByteEvent) {
            self.fired.borrow_mut().push(event);
        }

        fn on_byte_event_cancelled(&self, event: HttpByteEvent, error: HttpError) {
            self.cancelled.borrow_mut().push((event, error.code()));
        }
    }

    fn limits() -> ByteStreamLimits {
        ByteStreamLimits::new(64, 1024, 8).unwrap()
    }

    fn address(address: std::net::SocketAddr) -> SocketAddress {
        SocketAddress::new(address.ip().to_string(), address.port())
    }

    fn queue(segments: &[&[u8]]) -> BufQueue {
        let length = segments.iter().map(|segment| segment.len()).sum();
        let mut queue = BufQueue::new(length);
        for segment in segments {
            queue.push_copy(segment).unwrap();
        }
        queue
    }

    fn zero_copy_lifecycle_transport(
        context: &roxygen_runtime::worker::WorkerContext,
        sends: impl IntoIterator<Item = io::Result<usize>>,
        abandoned: Arc<AtomicBool>,
        shutdown_complete: Arc<AtomicBool>,
    ) -> (OwnedByteStream, Rc<RefCell<TcpZeroCopy>>) {
        let controller = Rc::new(RefCell::new(TcpZeroCopy::new()));
        let stream = ZeroCopyLifecycleStream {
            controller: Rc::clone(&controller),
            sends: Rc::new(RefCell::new(sends.into_iter().collect())),
            abandoned,
            shutdown_complete,
        };
        let transport = owned_from_stream(
            context,
            stream,
            SocketAddress::new("127.0.0.1", 1000),
            SocketAddress::new("127.0.0.1", 2000),
            None,
            limits(),
        )
        .expect("zero-copy lifecycle stream is adopted");
        (transport, controller)
    }

    fn read_bytes(read: TransportRead) -> Vec<u8> {
        read.into_data()
            .into_bytes_segments()
            .into_iter()
            .flat_map(|segment| segment.to_vec())
            .collect()
    }

    fn read_bytes_ref(read: &TransportRead) -> Vec<u8> {
        read.data()
            .segments()
            .flat_map(|segment| segment.iter().copied())
            .collect()
    }

    fn poll_once<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[cfg(unix)]
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum NoDelayEndpoint {
        Hostname,
        Numeric,
        BoundNumeric,
    }

    #[cfg(unix)]
    impl NoDelayEndpoint {
        /// `localhost` can resolve to `::1` first, so the hostname listener
        /// binds the same name; otherwise another socket on `[::1]:port` would
        /// take the connection.
        fn listen_address(self) -> &'static str {
            if self == Self::Hostname {
                "localhost:0"
            } else {
                "127.0.0.1:0"
            }
        }

        fn connection(
            self,
            destination: SocketAddr,
            socket_options: Vec<TcpSocketOption>,
        ) -> (SocketAddress, TcpConnectOptions) {
            let destination = if self == Self::Hostname {
                SocketAddress::new("localhost", destination.port())
            } else {
                address(destination)
            };
            let options = TcpConnectOptions {
                bind_address: (self == Self::BoundNumeric)
                    .then(|| SocketAddress::new("127.0.0.1", 0)),
                socket_options,
                congestion_flavor: None,
            };
            (destination, options)
        }
    }

    #[cfg(unix)]
    #[derive(Debug)]
    struct NoDelayCase {
        endpoint: NoDelayEndpoint,
        options: Vec<TcpSocketOption>,
        expected: bool,
    }

    #[cfg(unix)]
    fn no_delay_cases() -> Vec<NoDelayCase> {
        let mut cases = Vec::new();
        for endpoint in [
            NoDelayEndpoint::Hostname,
            NoDelayEndpoint::Numeric,
            NoDelayEndpoint::BoundNumeric,
        ] {
            cases.push(NoDelayCase {
                endpoint,
                options: Vec::new(),
                expected: true,
            });
            for phase in [
                TcpSocketOptionPhase::PreBind,
                TcpSocketOptionPhase::PreConnect,
                TcpSocketOptionPhase::PostConnect,
            ] {
                if endpoint == NoDelayEndpoint::Hostname
                    && phase != TcpSocketOptionPhase::PostConnect
                {
                    continue;
                }
                for expected in [false, true] {
                    cases.push(NoDelayCase {
                        endpoint,
                        options: vec![TcpSocketOption::no_delay_at(expected, phase)],
                        expected,
                    });
                }
            }
        }
        for endpoint in [NoDelayEndpoint::Numeric, NoDelayEndpoint::BoundNumeric] {
            for expected in [false, true] {
                cases.push(NoDelayCase {
                    endpoint,
                    options: vec![
                        TcpSocketOption::no_delay_at(expected, TcpSocketOptionPhase::PreConnect),
                        TcpSocketOption::no_delay_at(!expected, TcpSocketOptionPhase::PreBind),
                    ],
                    expected,
                });
                cases.push(NoDelayCase {
                    endpoint,
                    options: vec![
                        TcpSocketOption::no_delay(expected),
                        TcpSocketOption::no_delay_at(!expected, TcpSocketOptionPhase::PreConnect),
                        TcpSocketOption::no_delay_at(!expected, TcpSocketOptionPhase::PreBind),
                    ],
                    expected,
                });
            }
        }
        for expected in [false, true] {
            cases.push(NoDelayCase {
                endpoint: NoDelayEndpoint::Hostname,
                options: vec![
                    TcpSocketOption::no_delay(!expected),
                    TcpSocketOption::no_delay(expected),
                ],
                expected,
            });
        }
        cases
    }

    #[cfg(unix)]
    async fn observe_no_delay(context: &WorkerContext, case: &NoDelayCase) -> bool {
        let listener = TcpListener::bind(case.endpoint.listen_address())
            .await
            .expect("loopback listener");
        let destination = listener.local_addr().expect("listener address");
        let (destination, options) = case.endpoint.connection(destination, case.options.clone());
        let setup_context = context.clone();
        let setup = setup_future(context, async move {
            let deadline = ConnectDeadline::new(Duration::from_secs(1));
            let connected = connect_socket_with_options(
                destination,
                &deadline,
                CancellationToken::never(),
                options,
            )
            .await?;
            let actual = connected
                .stream
                .nodelay()
                .expect("actual connected TCP_NODELAY getter");
            let transport = owned_from_stream(
                &setup_context,
                AcceptedTcpStream::new(connected.stream),
                connected.local_address,
                connected.peer_address,
                None,
                limits(),
            )?;
            Ok((transport, actual))
        })
        .expect("owner-local connect setup admission");
        let (transport, actual) = setup.await.expect("actual shared TCP connect succeeds");
        let (mut peer, remote) = listener
            .accept()
            .await
            .expect("actual connected peer accepted");
        assert!(context.is_owner_thread());
        assert_eq!(
            transport
                .local_address(context)
                .expect("local endpoint")
                .port(),
            remote.port()
        );
        transport
            .close(context)
            .expect("schedule actual graceful transport close");
        let mut byte = [0];
        assert_eq!(
            peer.read(&mut byte)
                .await
                .expect("peer observes actual native FIN"),
            0
        );
        drop(peer);
        drop(transport);
        actual
    }

    #[cfg(unix)]
    async fn reject_no_delay_option(
        context: &WorkerContext,
        endpoint: NoDelayEndpoint,
        phase: TcpSocketOptionPhase,
    ) {
        let listener = TcpListener::bind(endpoint.listen_address())
            .await
            .expect("option-error listener");
        let destination = listener
            .local_addr()
            .expect("option-error listener address");
        let (destination, options) = endpoint.connection(
            destination,
            vec![TcpSocketOption {
                level: libc::IPPROTO_TCP,
                name: libc::TCP_NODELAY,
                value: TcpSocketOptionValue::Bytes(Vec::new().into_boxed_slice()),
                phase,
            }],
        );
        let setup = setup_future(context, async move {
            let deadline = ConnectDeadline::new(Duration::from_secs(1));
            connect_socket_with_options(destination, &deadline, CancellationToken::never(), options)
                .await
        })
        .expect("owner-local invalid-option setup admission");
        let error = match setup.await {
            Ok(connected) => {
                drop(connected);
                panic!(
                    "explicit invalid TCP_NODELAY unexpectedly succeeded: {endpoint:?}/{phase:?}"
                );
            }
            Err(error) => error,
        };
        if phase == TcpSocketOptionPhase::PostConnect {
            let (mut peer, _) = listener
                .accept()
                .await
                .expect("post-connect failure reached peer");
            let mut byte = [0];
            assert_eq!(
                peer.read(&mut byte)
                    .await
                    .expect("failed explicit option closes socket"),
                0
            );
        } else {
            let mut accept = Box::pin(listener.accept());
            assert!(
                poll_once(accept.as_mut()).is_pending(),
                "invalid early option precedes connect"
            );
        }
        assert_eq!(
            error.code(),
            HttpErrorCode::CONNECT_ERROR,
            "{endpoint:?}/{phase:?}: {error}"
        );
        assert!(context.is_owner_thread());
    }

    #[cfg(unix)]
    async fn run_no_delay_worker(
        operation: impl FnOnce(WorkerContext) -> LocalTransportFuture<()> + Send + 'static,
    ) {
        let (worker, driver) = WorkerDriver::new(4).expect("TCP option worker");
        let call = worker
            .call_local(move |context| async move {
                AssertUnwindSafe(async move { operation(context).await })
                    .catch_unwind()
                    .await
            })
            .expect("TCP option worker command admitted");
        let close_worker = async {
            let result = call.await;
            worker.begin_shutdown();
            result
        };
        let (_, result) = tokio::join!(driver, close_worker);
        assert_eq!(
            worker.state(),
            WorkerState::Closed,
            "actual inline driver joined"
        );
        if let Err(payload) = result.expect("TCP option command outcome after worker cleanup") {
            resume_unwind(payload);
        }
    }

    #[cfg(target_os = "linux")]
    #[derive(Default)]
    struct RetirementProbeState {
        flush: bool,
        shutdown: bool,
        flush_polled: bool,
        shutdown_polled: bool,
        shutdown_complete: bool,
        shutdown_error: Option<io::Error>,
        waker: Option<Waker>,
        observer: Option<Waker>,
        body_drops: usize,
        field_drops: usize,
        panic_on_drop: bool,
        receipt: Option<TransportRetirement>,
        field_observer: Option<Arc<AtomicUsize>>,
    }

    #[cfg(target_os = "linux")]
    struct RetirementField {
        state: Rc<RefCell<RetirementProbeState>>,
        owner: ThreadId,
    }

    #[cfg(target_os = "linux")]
    impl Drop for RetirementField {
        fn drop(&mut self) {
            assert_eq!(self.owner, std::thread::current().id());
            let receipt = self.state.borrow().receipt.clone();
            if let Some(receipt) = receipt {
                let mut waiting = Box::pin(receipt.wait_retired());
                assert!(
                    poll_once(waiting.as_mut()).is_pending(),
                    "field destruction precedes the I/O boundary"
                );
            }
            self.state.borrow_mut().field_drops += 1;
            if let Some(observer) = &self.state.borrow().field_observer {
                observer.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[cfg(target_os = "linux")]
    struct RetirementProbe {
        field: RetirementField,
    }

    #[cfg(target_os = "linux")]
    impl Drop for RetirementProbe {
        fn drop(&mut self) {
            assert_eq!(self.field.owner, std::thread::current().id());
            let panic_on_drop = {
                let mut state = self.field.state.borrow_mut();
                state.body_drops += 1;
                state.panic_on_drop
            };
            if panic_on_drop {
                panic_any("original native value destruction panic");
            }
        }
    }

    #[cfg(target_os = "linux")]
    impl AsyncRead for RetirementProbe {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    #[cfg(target_os = "linux")]
    impl AsyncWrite for RetirementProbe {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(bytes.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            let (ready, observer) = {
                let mut state = self.field.state.borrow_mut();
                state.flush_polled = true;
                if !state.flush {
                    state.waker = Some(context.waker().clone());
                }
                (state.flush, state.observer.take())
            };
            if let Some(observer) = observer {
                observer.wake();
            }
            if ready {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<io::Result<()>> {
            match self.as_mut().poll_flush(context) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {}
            }
            let (ready, error, observer) = {
                let mut state = self.field.state.borrow_mut();
                state.shutdown_polled = true;
                state.shutdown_complete = state.shutdown;
                if !state.shutdown {
                    state.waker = Some(context.waker().clone());
                }
                let error = if state.shutdown {
                    state.shutdown_error.take()
                } else {
                    None
                };
                (state.shutdown, error, state.observer.take())
            };
            if let Some(observer) = observer {
                observer.wake();
            }
            if ready {
                Poll::Ready(error.map_or(Ok(()), Err))
            } else {
                Poll::Pending
            }
        }
    }

    #[cfg(target_os = "linux")]
    impl TokioByteStream for RetirementProbe {
        fn prepare_reset(&self) {}
    }

    #[cfg(target_os = "linux")]
    async fn retirement_probe_phase(
        state: &Rc<RefCell<RetirementProbeState>>,
        predicate: impl Fn(&RetirementProbeState) -> bool,
    ) {
        poll_fn(|context| {
            let mut state = state.borrow_mut();
            if predicate(&state) {
                Poll::Ready(())
            } else {
                state.observer = Some(context.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }

    #[cfg(target_os = "linux")]
    fn release_retirement_probe(state: &Rc<RefCell<RetirementProbeState>>, shutdown: bool) {
        let waker = {
            let mut state = state.borrow_mut();
            state.flush = true;
            state.shutdown = shutdown;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    #[cfg(target_os = "linux")]
    struct RetirementWake(AtomicUsize);

    #[cfg(target_os = "linux")]
    impl Wake for RetirementWake {
        fn wake(self: Arc<Self>) {
            let previous = self.0.fetch_add(1, Ordering::SeqCst);
            panic_any(if previous == 0 {
                "first retirement observer panic"
            } else {
                "secondary retirement observer panic"
            });
        }
    }

    #[cfg(target_os = "linux")]
    struct RetirementScopeDrop(Rc<Cell<usize>>);

    #[cfg(target_os = "linux")]
    impl Drop for RetirementScopeDrop {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
            panic_any("original scope capture destruction panic");
        }
    }

    #[cfg(target_os = "linux")]
    async fn retirement_uncertainty_control(context: &WorkerContext) {
        let drops = Rc::new(Cell::new(0));
        let owned = RetirementScopeDrop(Rc::clone(&drops));
        let registration = context
            .register_scope(async move {
                let _owned = owned;
                std::future::pending::<()>().await;
            })
            .unwrap();
        let scope = registration.observe();
        let shared = Arc::new(AdoptedIoState::default());
        let publisher = IoDropPublisher::new(Arc::clone(&shared));
        let receipt = TransportRetirement::new(AdoptedIoCompletion::new(shared, scope));
        let mut observing = Box::pin(receipt.wait_retired());
        assert!(poll_once(observing.as_mut()).is_pending());
        let panic = catch_unwind(AssertUnwindSafe(|| registration.disarm()))
            .expect_err("actual reserved scope capture destruction failed");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"original scope capture destruction panic")
        );
        assert_eq!(drops.get(), 1);
        assert!(
            poll_once(observing.as_mut()).is_pending(),
            "scope uncertainty still waits for the separate value publisher"
        );
        drop(publisher);
        assert_eq!(
            observing.await,
            Err(TransportRetirementError::BothUnconfirmed)
        );
        assert_eq!(
            receipt.wait_retired().await,
            Err(TransportRetirementError::BothUnconfirmed)
        );
    }

    #[cfg(target_os = "linux")]
    #[derive(Debug, thiserror::Error)]
    #[error("original ready shutdown error")]
    struct RetirementReadyError {
        errors: Arc<AtomicUsize>,
        payloads: Arc<AtomicUsize>,
    }

    #[cfg(target_os = "linux")]
    impl Drop for RetirementReadyError {
        fn drop(&mut self) {
            assert_eq!(self.errors.fetch_add(1, Ordering::SeqCst), 0);
            panic_any(RetirementReadyErrorPanic(Arc::clone(&self.payloads)));
        }
    }

    #[cfg(target_os = "linux")]
    struct RetirementReadyErrorPanic(Arc<AtomicUsize>);

    #[cfg(target_os = "linux")]
    impl Drop for RetirementReadyErrorPanic {
        fn drop(&mut self) {
            assert_eq!(self.0.fetch_add(1, Ordering::SeqCst), 0);
            panic_any("secondary shutdown-error panic payload destructor");
        }
    }

    #[cfg(target_os = "linux")]
    async fn retirement_ready_error_control() {
        let (worker, driver) = WorkerDriver::new(4).unwrap();
        let fields = Arc::new(AtomicUsize::new(0));
        let errors = Arc::new(AtomicUsize::new(0));
        let payloads = Arc::new(AtomicUsize::new(0));
        let notifications = Arc::new(RetirementWake(AtomicUsize::new(0)));
        let (publish, published) = oneshot::channel();
        let call = worker
            .call_local({
                let fields = Arc::clone(&fields);
                let errors = Arc::clone(&errors);
                let payloads = Arc::clone(&payloads);
                let notifications = Arc::clone(&notifications);
                move |context| async move {
                    let state = Rc::new(RefCell::new(RetirementProbeState {
                        field_observer: Some(fields),
                        ..RetirementProbeState::default()
                    }));
                    let transport = owned_from_stream(
                        &context,
                        RetirementProbe {
                            field: RetirementField {
                                state: Rc::clone(&state),
                                owner: std::thread::current().id(),
                            },
                        },
                        SocketAddress::default(),
                        SocketAddress::default(),
                        None,
                        limits(),
                    )
                    .unwrap();
                    let receipt = transport.retirement().unwrap();
                    state.borrow_mut().receipt = Some(receipt.clone());
                    state.borrow_mut().shutdown_error =
                        Some(io::Error::other(RetirementReadyError { errors, payloads }));
                    let waker = Waker::from(notifications);
                    let mut observer = Box::pin(receipt.wait_retired());
                    assert!(
                        observer
                            .as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    assert!(publish.send(receipt).is_ok());
                    transport.close(&context).unwrap();
                    retirement_probe_phase(&state, |state| state.flush_polled).await;
                    drop(transport);
                    release_retirement_probe(&state, true);
                    std::future::pending::<()>().await;
                    drop(observer);
                }
            })
            .unwrap();
        let independent = async {
            let receipt: TransportRetirement = published.await.unwrap();
            let outcome = receipt.wait_retired().await;
            (receipt, outcome)
        };
        let (driver_result, (receipt, outcome)) =
            tokio::join!(AssertUnwindSafe(driver).catch_unwind(), independent);
        let panic = driver_result.expect_err(
            "real close-scope notification failure remains observable after inline joining",
        );
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"first retirement observer panic")
        );
        assert_eq!(worker.state(), WorkerState::Closed);
        assert!(
            call.await.is_err(),
            "intentional worker failure cancels the retained command"
        );
        assert_eq!(
            outcome,
            Ok(()),
            "value/scope destruction is not I/O-success qualification"
        );
        assert_eq!(receipt.wait_retired().await, outcome);
        assert_eq!(fields.load(Ordering::SeqCst), 1);
        assert_eq!(errors.load(Ordering::SeqCst), 1);
        assert_eq!(payloads.load(Ordering::SeqCst), 1);
        assert_eq!(notifications.0.load(Ordering::SeqCst), 2);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn native_retirement_waits_for_io_and_close_scope() {
        fn send_sync_clone<T: Send + Sync + Clone>() {}
        send_sync_clone::<TransportRetirement>();
        Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            time::timeout(Duration::from_secs(5), run_no_delay_worker(|context| Box::pin(async move {
                for mode in 0..6 {
                    let state = Rc::new(RefCell::new(RetirementProbeState::default()));
                    let transport = owned_from_stream(
                        &context,
                        RetirementProbe { field: RetirementField {
                            state: Rc::clone(&state), owner: std::thread::current().id(),
                        } },
                        SocketAddress::default(), SocketAddress::default(), None, limits(),
                    ).unwrap();
                    let receipt = transport.retirement().expect("ordinary native backend has a receipt");
                    state.borrow_mut().receipt = Some(receipt.clone());
                    let mut abandoned = Box::pin(receipt.wait_retired());
                    assert!(poll_once(abandoned.as_mut()).is_pending());
                    drop(abandoned);
                    let mut observing = Box::pin(receipt.wait_retired());
                    assert!(poll_once(observing.as_mut()).is_pending());
                    match mode {
                        0 => drop(transport),
                        1 | 4 => {
                            transport.shutdown_write(&context).unwrap();
                            state.borrow_mut().panic_on_drop = mode == 4;
                            let reset = catch_unwind(AssertUnwindSafe(|| transport.close_with_reset(&context)));
                            if mode == 4 {
                                let payload = reset.expect_err("original backend Drop panic reaches caller");
                                assert_eq!(payload.downcast_ref::<&str>(), Some(&"original native value destruction panic"));
                            } else {
                                reset.unwrap().unwrap();
                            }
                            assert_eq!(state.borrow().field_drops, 1);
                            assert!(poll_once(observing.as_mut()).is_pending(), "disposed I/O does not short-circuit an active close scope, including uncertainty");
                            drop(transport);
                        }
                        2 | 3 => {
                            if mode == 2 { transport.close(&context).unwrap(); }
                            else { transport.shutdown_write(&context).unwrap(); }
                            retirement_probe_phase(&state, |state| state.flush_polled).await;
                            assert!(poll_once(observing.as_mut()).is_pending());
                            release_retirement_probe(&state, false);
                            retirement_probe_phase(&state, |state| state.shutdown_polled).await;
                            assert!(poll_once(observing.as_mut()).is_pending());
                            assert_eq!(state.borrow().field_drops, 0);
                            if mode == 2 {
                                drop(transport);
                                assert_eq!(state.borrow().body_drops, 0, "root drop preserves the admitted drain");
                                release_retirement_probe(&state, true);
                            } else {
                                release_retirement_probe(&state, true);
                                retirement_probe_phase(&state, |state| state.shutdown_complete).await;
                                assert!(poll_once(observing.as_mut()).is_pending(), "half-close is not I/O value destruction");
                                transport.close(&context).unwrap();
                                drop(transport);
                            }
                        }
                        5 => {
                            let wake = Arc::new(RetirementWake(AtomicUsize::new(0)));
                            let waker = Waker::from(Arc::clone(&wake));
                            let mut panicking = Box::pin(receipt.wait_retired());
                            assert!(panicking.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
                            let panic = catch_unwind(AssertUnwindSafe(|| transport.close_with_reset(&context)))
                                .expect_err("first notification panic remains caller-visible");
                            assert_eq!(panic.downcast_ref::<&str>(), Some(&"first retirement observer panic"));
                            assert_eq!(wake.0.load(Ordering::SeqCst), 2, "both independent publishers attempted notification");
                            assert_eq!(state.borrow().field_drops, 1, "notification panic cannot skip complete I/O destruction");
                            drop(panicking);
                            drop(transport);
                        }
                        _ => unreachable!(),
                    }
                    let expected = if mode == 4 { Err(TransportRetirementError::IoDestructionUnconfirmed) } else { Ok(()) };
                    assert_eq!(observing.await, expected);
                    assert_eq!(receipt.wait_retired().await, expected);
                    assert_eq!(state.borrow().body_drops, 1);
                    assert_eq!(state.borrow().field_drops, 1);
                    assert!(context.is_owner_thread() && context.handle().is_accepting());
                }
                retirement_uncertainty_control(&context).await;
            }))).await.expect("bounded real native close scopes and owned values");
            time::timeout(Duration::from_secs(5), retirement_ready_error_control()).await
                .expect("bounded original notification/error/payload retirement with actual inline driver completion");
        });
    }

    #[cfg(unix)]
    #[test]
    fn tcp_connect_no_delay_default_and_overrides() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("TCP option reactor")
            .block_on(LocalSet::new().run_until(async {
                time::timeout(Duration::from_secs(30), async {
                    run_no_delay_worker(|context| {
                        Box::pin(async move {
                            let owner = std::thread::current().id();
                            let cases = no_delay_cases();
                            assert_eq!(cases.len(), 27, "fixed reachable default/override matrix");
                            for case in cases {
                                let actual = time::timeout(
                                    Duration::from_secs(5),
                                    observe_no_delay(&context, &case),
                                )
                                .await
                                .expect("bounded actual option observation and close");
                                assert_eq!(actual, case.expected, "kernel TCP_NODELAY: {case:?}");
                                assert_eq!(std::thread::current().id(), owner);
                            }
                            for endpoint in [
                                NoDelayEndpoint::Hostname,
                                NoDelayEndpoint::Numeric,
                                NoDelayEndpoint::BoundNumeric,
                            ] {
                                for phase in [
                                    TcpSocketOptionPhase::PreBind,
                                    TcpSocketOptionPhase::PreConnect,
                                    TcpSocketOptionPhase::PostConnect,
                                ] {
                                    if endpoint == NoDelayEndpoint::Hostname
                                        && phase != TcpSocketOptionPhase::PostConnect
                                    {
                                        continue;
                                    }
                                    time::timeout(
                                        Duration::from_secs(5),
                                        reject_no_delay_option(&context, endpoint, phase),
                                    )
                                    .await
                                    .expect("bounded strict explicit-option error and close");
                                }
                            }
                        })
                    })
                    .await;
                })
                .await
                .expect("fixed TCP option matrix and worker retirement bound");
            }));
    }

    #[cfg(unix)]
    struct NoDelayFixturePanic {
        drops: Arc<AtomicUsize>,
    }

    #[cfg(unix)]
    impl Drop for NoDelayFixturePanic {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[cfg(unix)]
    #[test]
    fn tcp_no_delay_fixture_panic_joins_admitted_cleanup() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("TCP fixture failure reactor")
            .block_on(LocalSet::new().run_until(async {
                time::timeout(Duration::from_secs(5), async {
                    let owner = std::thread::current().id();
                    let completed = Arc::new(AtomicBool::new(false));
                    let drops = Arc::new(AtomicUsize::new(0));
                    let states = Arc::new(Mutex::new(Vec::new()));
                    let threads = Arc::new(Mutex::new(Vec::new()));
                    let panic_drops = Arc::new(AtomicUsize::new(0));
                    let (published_sender, published_receiver) = oneshot::channel();
                    let (closing_sender, closing_receiver) = oneshot::channel();
                    let (release_sender, mut release_receiver) = oneshot::channel();
                    let cleanup_completed = Arc::clone(&completed);
                    let cleanup_drops = Arc::clone(&drops);
                    let cleanup_states = Arc::clone(&states);
                    let cleanup_threads = Arc::clone(&threads);
                    let command_panic_drops = Arc::clone(&panic_drops);
                    let failing = AssertUnwindSafe(run_no_delay_worker(move |context| {
                        Box::pin(async move {
                            assert_eq!(context.owner_thread(), owner);
                            let cleanup_worker = context.handle().clone();
                            let marker = Rc::new(SetupDropProbe {
                                drops: cleanup_drops,
                                states: cleanup_states,
                                threads: cleanup_threads,
                                worker: cleanup_worker.clone(),
                            });
                            let (started_sender, started_receiver) = oneshot::channel();
                            let mut closing_sender = Some(closing_sender);
                            let registration = context
                                .register_cleanup_task(async move {
                                    assert_eq!(std::thread::current().id(), owner);
                                    assert_eq!(cleanup_worker.state(), WorkerState::Open);
                                    started_sender
                                        .send(())
                                        .expect("command observes cleanup start");
                                    poll_fn(|task_context| {
                                        assert_eq!(std::thread::current().id(), owner);
                                        if cleanup_worker.state() == WorkerState::Closing
                                            && let Some(sender) = closing_sender.take()
                                        {
                                            sender.send(()).expect("root observes held cleanup");
                                        }
                                        Pin::new(&mut release_receiver).poll(task_context)
                                    })
                                    .await
                                    .expect("root explicitly releases asynchronous cleanup");
                                    assert_eq!(cleanup_worker.state(), WorkerState::Closing);
                                    assert_eq!(Rc::strong_count(&marker), 1);
                                    cleanup_completed.store(true, Ordering::SeqCst);
                                    drop(marker);
                                })
                                .expect("owner-local asynchronous cleanup admitted while Open");
                            assert!(
                                published_sender
                                    .send((context.handle().clone(), registration.observe()))
                                    .is_ok(),
                                "root retains worker and actual cleanup observer"
                            );
                            drop(registration);
                            started_receiver.await.expect("cleanup is actually pending");
                            panic_any(NoDelayFixturePanic {
                                drops: command_panic_drops,
                            });
                        })
                    }))
                    .catch_unwind();
                    let release = async {
                        let (worker, observer) = published_receiver
                            .await
                            .expect("admitted cleanup publication");
                        closing_receiver
                            .await
                            .expect("normal shutdown polls the still-held cleanup");
                        assert_eq!(worker.state(), WorkerState::Closing);
                        assert!(!completed.load(Ordering::SeqCst));
                        assert_eq!(drops.load(Ordering::SeqCst), 0);
                        assert_eq!(panic_drops.load(Ordering::SeqCst), 0);
                        let mut waiting = Box::pin(observer.wait());
                        assert!(poll_once(waiting.as_mut()).is_pending());
                        drop(waiting);
                        release_sender
                            .send(())
                            .expect("cleanup retains its real gate");
                        (worker, observer)
                    };
                    let (outcome, (worker, observer)) = tokio::join!(failing, release);
                    let payload = match outcome {
                        Err(payload) => payload,
                        Ok(()) => panic!("the original command panic was swallowed"),
                    };
                    assert_eq!(worker.state(), WorkerState::Closed);
                    assert!(completed.load(Ordering::SeqCst));
                    assert_eq!(drops.load(Ordering::SeqCst), 1);
                    assert_eq!(*states.lock().unwrap(), [WorkerState::Closing]);
                    assert_eq!(*threads.lock().unwrap(), [owner]);
                    observer
                        .wait()
                        .await
                        .expect("actual cleanup future retired");
                    observer.wait().await.expect("sticky cleanup retirement");
                    let payload = payload
                        .downcast::<NoDelayFixturePanic>()
                        .unwrap_or_else(|payload| resume_unwind(payload));
                    assert!(Arc::ptr_eq(&payload.drops, &panic_drops));
                    assert_eq!(panic_drops.load(Ordering::SeqCst), 0);
                    drop(payload);
                    assert_eq!(panic_drops.load(Ordering::SeqCst), 1);
                })
                .await
                .expect("bounded original panic, actual cleanup and worker join");
            }));
    }

    #[test]
    fn connect_and_handshake_deadlines_keep_committed_timeout() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async move {
                time::pause();
                for _phase in ["connect", "handshake"] {
                    let ready = Rc::new(Cell::new(false));
                    let future_ready = Rc::clone(&ready);
                    let operation = std::future::poll_fn(move |_context| {
                        if future_ready.get() {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    });
                    let deadline = ConnectDeadline::new(Duration::from_millis(5));
                    let mut operation: Pin<Box<dyn Future<Output = Result<(), AwaitError>> + '_>> =
                        if _phase == "connect" {
                            Box::pin(await_connect_with_deadline(
                                operation,
                                &deadline,
                                CancellationToken::never(),
                            ))
                        } else {
                            Box::pin(await_handshake_with_deadline(
                                operation,
                                &deadline,
                                CancellationToken::never(),
                            ))
                        };
                    let signal = Arc::new(WakeSignal::default());
                    let waker = Waker::from(Arc::clone(&signal));
                    assert!(
                        operation
                            .as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    time::advance(Duration::from_millis(5)).await;
                    signal.wait().await;
                    ready.set(true);
                    assert_eq!(
                        operation.as_mut().poll(&mut Context::from_waker(&waker)),
                        Poll::Ready(Err(AwaitError::TimedOut)),
                    );
                }

                let deadline = ConnectDeadline::new(Duration::from_millis(5));
                assert_eq!(
                    await_connect_with_deadline(
                        std::future::ready(7),
                        &deadline,
                        CancellationToken::never(),
                    )
                    .await,
                    Ok(7),
                );
            });
    }

    #[test]
    fn tls_validation_and_transport_failures_are_distinct() {
        for (kind, code) in [
            (
                io::ErrorKind::InvalidData,
                HttpErrorCode::INADEQUATE_SECURITY,
            ),
            (io::ErrorKind::UnexpectedEof, HttpErrorCode::TRANSPORT_EOF),
            (
                io::ErrorKind::ConnectionReset,
                HttpErrorCode::TRANSPORT_READ_ERROR,
            ),
            (
                io::ErrorKind::BrokenPipe,
                HttpErrorCode::TRANSPORT_READ_ERROR,
            ),
        ] {
            assert_eq!(tls_error(io::Error::from(kind)).code(), code);
        }
    }

    #[test]
    fn tls_immediate_timed_write_preserves_idle_background_registration() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                time::pause();
                let control = CiphertextProbeControl::default();
                control.0.borrow_mut().borrowed_sends = VecDeque::from([CiphertextSend::Write(6)]);
                let transport = OwnedCiphertextStream::new(
                    control.stream([CiphertextSend::Write(3), CiphertextSend::Write(3)]),
                );
                let background = transport.background_for_test();
                let mut stream = OwnedTlsStream::new(ScriptedTlsStream {
                    transport,
                    ciphertext: b"record",
                    accepted_plaintext: 4,
                    flushes: VecDeque::new(),
                    plaintext_writes: Rc::new(Cell::new(0)),
                    wants_write: false,
                    wants_write_after_accept: false,
                    block_after_first: false,
                });
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut background_context = Context::from_waker(&waker);
                let mut context = Context::from_waker(Waker::noop());
                let data = queue(&[b"ping"]);
                assert!(background.poll(&mut background_context).is_pending());

                stream.prepare_write_timeout(Duration::from_secs(5));
                assert!(!stream.begin_owned_write(4));
                assert!(
                    !signal.take(),
                    "an idle deadline needs no background service"
                );
                assert!(matches!(
                    stream.poll_write_owned(&mut context, &data, false),
                    Poll::Ready(Ok(4)),
                ));
                assert!(!signal.take());
                assert!(!background.has_deadline());
                assert_eq!(control.0.borrow().written, b"record");

                stream.prepare_write_timeout(Duration::from_secs(5));
                assert!(!stream.begin_owned_write(4));
                assert!(!signal.take());
                assert!(matches!(
                    stream.poll_write_owned(&mut context, &data, false),
                    Poll::Ready(Ok(4)),
                ));
                assert!(signal.take(), "staging wakes the retained registration");
                assert!(background.has_deadline());
                assert!(background.poll(&mut background_context).is_pending());
                assert!(!background.has_deadline());
                assert_eq!(control.0.borrow().written, b"recordrecord");

                assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
                assert!(signal.take(), "a flush still wakes the background owner");
                assert!(background.poll(&mut background_context).is_pending());
                assert!(matches!(
                    Pin::new(&mut stream).poll_flush(&mut context),
                    Poll::Ready(Ok(())),
                ));
                assert_eq!(
                    control.0.borrow().operations,
                    ["borrowed write", "write", "write", "flush"],
                );
            });
    }

    #[test]
    fn tls_earlier_background_deadline_wakes_without_new_ciphertext() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                time::pause();
                let control = CiphertextProbeControl::default();
                let transport =
                    OwnedCiphertextStream::new(control.stream([CiphertextSend::Pending]));
                let background = transport.background_for_test();
                let mut stream = OwnedTlsStream::new(ScriptedTlsStream {
                    transport,
                    ciphertext: b"record",
                    accepted_plaintext: 4,
                    flushes: VecDeque::new(),
                    plaintext_writes: Rc::new(Cell::new(0)),
                    wants_write: false,
                    wants_write_after_accept: false,
                    block_after_first: true,
                });
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut background_context = Context::from_waker(&waker);
                let mut context = Context::from_waker(Waker::noop());
                let data = queue(&[b"ping"]);

                stream.prepare_write_timeout(Duration::from_secs(60));
                assert!(!stream.begin_owned_write(4));
                assert!(matches!(
                    stream.poll_write_owned(&mut context, &data, false),
                    Poll::Ready(Ok(4)),
                ));
                assert!(background.poll(&mut background_context).is_pending());
                assert!(!signal.take());

                stream.prepare_write_timeout(Duration::from_secs(1));
                assert!(!stream.begin_owned_write(4));
                assert!(
                    stream
                        .poll_write_owned(&mut context, &data, false)
                        .is_pending()
                );
                assert!(
                    signal.take(),
                    "the earlier deadline wakes without another enqueue"
                );
                assert!(background.poll(&mut background_context).is_pending());
                assert!(!control.0.borrow().reset);
                assert!(!signal.take());

                time::advance(Duration::from_secs(2)).await;
                time::timeout(Duration::from_secs(1), signal.wait())
                    .await
                    .expect("the replacement timer wakes without socket progress");
                assert!(background.poll(&mut background_context).is_ready());
                assert!(!background.has_deadline());
                let Poll::Ready(Err(error)) = Pin::new(&mut stream).poll_flush(&mut context) else {
                    panic!("the background timeout must remain sticky");
                };
                assert_eq!(error.kind(), io::ErrorKind::TimedOut);
                let state = control.0.borrow();
                assert!(state.reset);
                assert!(state.abandoned);
                assert!(state.written.is_empty());
            });
    }

    #[test]
    fn tls_immediate_ciphertext_write_keeps_short_write_and_staged_fifo_order() {
        let control = CiphertextProbeControl::default();
        control.0.borrow_mut().borrowed_sends = VecDeque::from([
            CiphertextSend::Write(3),
            CiphertextSend::Pending,
            CiphertextSend::Write(4),
        ]);
        let mut stream = OwnedCiphertextStream::new(control.stream([CiphertextSend::Write(9)]));
        let signal = Arc::new(WakeSignal::default());
        let background_waker = Waker::from(Arc::clone(&signal));
        assert!(
            stream
                .poll_background_for_test(&mut Context::from_waker(&background_waker))
                .is_pending()
        );
        let mut context = Context::from_waker(Waker::noop());
        let mut source = b"handshake".to_vec();
        let pointer = source.as_ptr() as usize;
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, &source),
            Poll::Ready(Ok(3)),
        ));
        assert_eq!(stream.pending_length_for_test(), 0);
        assert_eq!(control.0.borrow().written, b"han");
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, &source[3..]),
            Poll::Ready(Ok(6)),
        ));
        source.fill(b'x');
        assert!(signal.take(), "backpressure wakes the background owner");
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, b"end"),
            Poll::Ready(Ok(3)),
        ));
        assert_eq!(stream.pending_length_for_test(), 9);
        assert_eq!(control.0.borrow().borrowed_pointers, [pointer, pointer + 3]);
        assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut context),
            Poll::Ready(Ok(())),
        ));
        assert_eq!(control.0.borrow().written, b"handshakeend");
        assert!(matches!(
            Pin::new(&mut stream).poll_write_vectored(
                &mut context,
                &[io::IoSlice::new(b"ne"), io::IoSlice::new(b"xt")],
            ),
            Poll::Ready(Ok(4)),
        ));
        assert_eq!(stream.pending_length_for_test(), 0);
        assert_eq!(control.0.borrow().written, b"handshakeendnext");
        assert_eq!(
            control.0.borrow().operations,
            ["borrowed write", "write", "flush", "borrowed write"],
        );
    }

    #[test]
    fn tls_immediate_ciphertext_failure_is_sticky_and_resets_transport() {
        for (send, expected) in [
            (CiphertextSend::Write(0), io::ErrorKind::WriteZero),
            (CiphertextSend::Write(9), io::ErrorKind::InvalidData),
            (
                CiphertextSend::Error(io::ErrorKind::BrokenPipe),
                io::ErrorKind::BrokenPipe,
            ),
        ] {
            let control = CiphertextProbeControl::default();
            control.0.borrow_mut().borrowed_sends.push_back(send);
            let mut stream = OwnedCiphertextStream::new(control.stream([]));
            let mut context = Context::from_waker(Waker::noop());
            for _ in 0..2 {
                let Poll::Ready(Err(error)) =
                    Pin::new(&mut stream).poll_write(&mut context, b"record")
                else {
                    panic!("ciphertext failure must remain visible");
                };
                assert_eq!(error.kind(), expected);
            }
            assert_eq!(stream.pending_length_for_test(), 0);
            assert!(control.0.borrow().reset);
            assert!(control.0.borrow().abandoned);
        }
    }

    #[test]
    fn flush_with_nothing_staged_skips_the_writer_task() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let tcp = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (mut peer, _) = listener.accept().await.unwrap();
                tcp.writable().await.unwrap();
                let mut stream = OwnedCiphertextStream::new(AcceptedTcpStream::new(tcp));
                let signal = Arc::new(WakeSignal::default());
                let background_waker = Waker::from(Arc::clone(&signal));
                assert!(
                    stream
                        .poll_background_for_test(&mut Context::from_waker(&background_waker))
                        .is_pending()
                );
                let mut context = Context::from_waker(Waker::noop());
                for record in [b"record".as_slice(), b"end"] {
                    assert!(matches!(
                        Pin::new(&mut stream).poll_write(&mut context, record),
                        Poll::Ready(Ok(written)) if written == record.len(),
                    ));
                    assert!(matches!(
                        Pin::new(&mut stream).poll_flush(&mut context),
                        Poll::Ready(Ok(())),
                    ));
                }
                assert!(
                    !signal.take(),
                    "the flushes complete without waking the writer task"
                );
                assert_eq!(stream.staged_batches_for_test(), 0);
                let mut received = [0; 9];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"recordend");
            });
    }

    #[test]
    fn flush_with_staged_ciphertext_waits_for_the_write() {
        let control = CiphertextProbeControl::default();
        let mut stream = OwnedCiphertextStream::new(control.noop_flush_stream([]));
        let signal = Arc::new(WakeSignal::default());
        let background_waker = Waker::from(Arc::clone(&signal));
        let mut background_context = Context::from_waker(&background_waker);
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, b"record"),
            Poll::Ready(Ok(6)),
        ));
        assert_eq!(stream.pending_length_for_test(), 6);
        assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
        assert!(
            stream
                .poll_background_for_test(&mut background_context)
                .is_pending()
        );
        assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());

        control.allow_send(6);
        assert!(signal.take());
        assert!(
            stream
                .poll_background_for_test(&mut background_context)
                .is_pending()
        );
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut context),
            Poll::Ready(Ok(())),
        ));
        assert_eq!(control.0.borrow().operations, ["write", "flush"]);

        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, b"end"),
            Poll::Ready(Ok(3)),
        ));
        assert_eq!(stream.pending_length_for_test(), 3);
        assert!(
            Pin::new(&mut stream).poll_flush(&mut context).is_pending(),
            "a flush after a completed one waits for its staged ciphertext",
        );
        assert_eq!(control.0.borrow().operations, ["write", "flush"]);

        control.allow_send(3);
        assert!(
            stream
                .poll_background_for_test(&mut background_context)
                .is_pending()
        );
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut context),
            Poll::Ready(Ok(())),
        ));
        let state = control.0.borrow();
        assert_eq!(state.written, b"recordend");
        assert_eq!(state.operations, ["write", "flush", "write", "flush"]);
    }

    #[test]
    fn write_after_an_empty_flush_is_not_staged() {
        let control = CiphertextProbeControl::default();
        control.0.borrow_mut().borrowed_sends =
            VecDeque::from([CiphertextSend::Write(6), CiphertextSend::Write(3)]);
        let mut stream = OwnedCiphertextStream::new(control.noop_flush_stream([]));
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, b"record"),
            Poll::Ready(Ok(6)),
        ));
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut context),
            Poll::Ready(Ok(())),
        ));
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, b"end"),
            Poll::Ready(Ok(3)),
        ));
        assert_eq!(stream.staged_batches_for_test(), 0);
        let state = control.0.borrow();
        assert_eq!(state.written, b"recordend");
        assert_eq!(state.operations, ["borrowed write", "borrowed write"]);
    }

    #[test]
    fn adopted_stream_flush_keeps_the_round_trip() {
        let (io, _peer) = tokio::io::duplex(64);
        let mut stream = OwnedCiphertextStream::new(AdoptedStream::new(io));
        let signal = Arc::new(WakeSignal::default());
        let background_waker = Waker::from(Arc::clone(&signal));
        let mut background_context = Context::from_waker(&background_waker);
        assert!(
            stream
                .poll_background_for_test(&mut background_context)
                .is_pending()
        );
        let mut context = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
        assert!(signal.take(), "the flush wakes the writer task");
        assert!(
            stream
                .poll_background_for_test(&mut background_context)
                .is_pending()
        );
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut context),
            Poll::Ready(Ok(())),
        ));
    }

    #[test]
    fn idle_tls_writer_poll_does_not_clone_same_waker() {
        use std::task::RawWaker;
        use std::task::RawWakerVTable;

        thread_local! {
            static CLONES: Cell<usize> = const { Cell::new(0) };
        }
        // A static, not a const, so every clone shares the vtable address that `will_wake`
        // compares.
        static COUNTING_WAKER: RawWakerVTable =
            RawWakerVTable::new(clone_counting, ignore, ignore, ignore);

        fn clone_counting(_data: *const ()) -> RawWaker {
            CLONES.with(|clones| clones.set(clones.get() + 1));
            RawWaker::new(std::ptr::null(), &COUNTING_WAKER)
        }

        fn ignore(_data: *const ()) {}

        // SAFETY: the vtable ignores its null data pointer and owns no data, and its clone
        // touches only the calling thread's counter, so the waker is valid on any thread.
        let waker = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &COUNTING_WAKER)) };
        let control = CiphertextProbeControl::default();
        let stream = OwnedCiphertextStream::new(control.stream([]));
        let mut context = Context::from_waker(&waker);
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert_eq!(
            CLONES.with(Cell::get),
            1,
            "the idle writer keeps the waker that will wake the same task"
        );
    }

    #[test]
    fn tls_ciphertext_staging_preserves_owned_backing_fifo_and_close_order() {
        let control = CiphertextProbeControl::default();
        let mut stream = OwnedCiphertextStream::new(control.stream([
            CiphertextSend::Pending,
            CiphertextSend::Write(3),
            CiphertextSend::Write(5),
        ]));
        let mut source = b"handshake"[..8].to_vec();
        let source_pointer = source.as_ptr() as usize;
        let mut context = Context::from_waker(Waker::noop());

        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, &source),
            Poll::Ready(Ok(8)),
        ));
        let staged = stream.pending_segments_for_test();
        let staged_pointer = staged[0].0;
        assert_ne!(staged_pointer, source_pointer);
        source.fill(b'x');
        assert_eq!(staged[0].1, b"handshak");
        assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut context),
            Poll::Ready(Ok(())),
        ));
        {
            let state = control.0.borrow();
            assert_eq!(state.begin_lengths, [8]);
            assert_eq!(state.zero_copy_flags, [true, true, true]);
            assert_eq!(
                state.attempted_pointers,
                [staged_pointer, staged_pointer, staged_pointer + 3,]
            );
            assert_eq!(state.written, b"handshak");
            assert_eq!(state.operations, ["write", "write", "flush"]);
        }

        let close_control = CiphertextProbeControl::default();
        let mut close_stream = OwnedCiphertextStream::new(
            close_control.stream([CiphertextSend::Write(b"close-notify".len())]),
        );
        assert!(matches!(
            Pin::new(&mut close_stream).poll_write(&mut context, b"close-notify"),
            Poll::Ready(Ok(written)) if written == b"close-notify".len(),
        ));
        assert!(
            Pin::new(&mut close_stream)
                .poll_shutdown(&mut context)
                .is_pending()
        );
        assert!(matches!(
            close_stream.poll_background_for_test(&mut context),
            Poll::Ready(()),
        ));
        assert!(matches!(
            Pin::new(&mut close_stream).poll_shutdown(&mut context),
            Poll::Ready(Ok(())),
        ));
        assert_eq!(close_control.0.borrow().operations, ["write", "shutdown"],);

        let error_control = CiphertextProbeControl::default();
        let mut error_stream = OwnedCiphertextStream::new(
            error_control.stream([CiphertextSend::Error(io::ErrorKind::BrokenPipe)]),
        );
        assert!(matches!(
            Pin::new(&mut error_stream).poll_write(&mut context, b"alert"),
            Poll::Ready(Ok(5)),
        ));
        assert!(
            Pin::new(&mut error_stream)
                .poll_flush(&mut context)
                .is_pending()
        );
        assert!(matches!(
            error_stream.poll_background_for_test(&mut context),
            Poll::Ready(()),
        ));
        let Poll::Ready(Err(error)) = Pin::new(&mut error_stream).poll_flush(&mut context) else {
            panic!("scripted ciphertext error must be returned");
        };
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn tls_ciphertext_staging_aggregates_records_for_one_zero_copy_decision() {
        let control = CiphertextProbeControl::default();
        control.0.borrow_mut().zero_copy_threshold = 32 * 1024;
        let first = vec![b'a'; 20 * 1024];
        let second = vec![b'b'; 20 * 1024];
        let buffers = [io::IoSlice::new(&first), io::IoSlice::new(&second)];
        let mut stream = OwnedCiphertextStream::new(
            control.stream([CiphertextSend::Write(first.len() + second.len())]),
        );
        let mut context = Context::from_waker(Waker::noop());

        assert!(matches!(
            Pin::new(&mut stream).poll_write_vectored(&mut context, &buffers),
            Poll::Ready(Ok(written)) if written == first.len() + second.len(),
        ));
        let staged = stream.pending_segments_for_test();
        assert_eq!(staged.len(), 1);
        assert_eq!(stream.pending_length_for_test(), 40 * 1024);
        assert_eq!(stream.staged_batches_for_test(), 1);
        assert_ne!(staged[0].0 as *const u8, first.as_ptr());
        assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut context),
            Poll::Ready(Ok(())),
        ));
        let state = control.0.borrow();
        assert_eq!(state.begin_lengths, [40 * 1024]);
        assert_eq!(state.zero_copy_flags, [true]);
        assert_eq!(&state.written[..first.len()], first.as_slice());
        assert_eq!(&state.written[first.len()..], second.as_slice());
    }

    #[test]
    fn staged_ciphertext_batch_is_one_segment() {
        let control = CiphertextProbeControl::default();
        control.0.borrow_mut().borrowed_sends = VecDeque::from([CiphertextSend::Pending]);
        let records = [
            pattern(16 * 1024 + 22, 1),
            Vec::new(),
            pattern(16 * 1024 + 22, 2),
            pattern(517, 3),
        ];
        let buffers = records.each_ref().map(|record| io::IoSlice::new(record));
        let expected = records.concat();
        let mut stream =
            OwnedCiphertextStream::new(control.stream([CiphertextSend::Write(expected.len())]));
        let mut context = Context::from_waker(Waker::noop());

        assert!(matches!(
            Pin::new(&mut stream).poll_write_vectored(&mut context, &buffers),
            Poll::Ready(Ok(written)) if written == expected.len(),
        ));
        assert_eq!(
            control.0.borrow().borrowed_pointers.len(),
            1,
            "the batch is staged after the direct write would block",
        );
        let staged = stream.pending_segments_for_test();
        assert_eq!(staged.len(), 1, "the records share one staged allocation");
        assert_eq!(staged[0].1, expected);
        assert_eq!(stream.staged_batches_for_test(), 1);
        assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut context),
            Poll::Ready(Ok(())),
        ));
        assert_eq!(control.0.borrow().written, expected);
    }

    #[test]
    fn staging_truncates_a_batch_at_the_limit() {
        let control = CiphertextProbeControl::default();
        let mut stream =
            OwnedCiphertextStream::new(control.stream([CiphertextSend::Write(128 * 1024)]));
        let head = vec![b'a'; 100 * 1024];
        let first = vec![b'b'; 16 * 1024];
        let second = vec![b'c'; 16 * 1024];
        let third = vec![b'd'; 1];
        let mut context = Context::from_waker(Waker::noop());

        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, &head),
            Poll::Ready(Ok(written)) if written == head.len(),
        ));
        let buffers = [
            io::IoSlice::new(&first),
            io::IoSlice::new(&second),
            io::IoSlice::new(&third),
        ];
        // The 128 KiB limit leaves 28 KiB: all of `first` and 12 KiB of `second`.
        assert!(matches!(
            Pin::new(&mut stream).poll_write_vectored(&mut context, &buffers),
            Poll::Ready(Ok(written)) if written == 28 * 1024,
        ));
        let staged = stream.pending_segments_for_test();
        assert_eq!(staged.len(), 2);
        assert_eq!(
            staged[1].1,
            [first.as_slice(), &second[..12 * 1024]].concat()
        );
        assert_eq!(stream.pending_length_for_test(), 128 * 1024);
        assert_eq!(stream.staged_batches_for_test(), 2);
        let rest = [
            io::IoSlice::new(&second[12 * 1024..]),
            io::IoSlice::new(&third),
        ];
        assert!(
            Pin::new(&mut stream)
                .poll_write_vectored(&mut context, &rest)
                .is_pending(),
            "a full staging queue does not take more ciphertext",
        );
        assert_eq!(stream.staged_batches_for_test(), 2);

        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert!(matches!(
            Pin::new(&mut stream).poll_write_vectored(&mut context, &rest),
            Poll::Ready(Ok(written)) if written == 4 * 1024 + 1,
        ));
        assert_eq!(stream.pending_segments_for_test().len(), 1);
        assert_eq!(stream.staged_batches_for_test(), 3);
        control.allow_send(4 * 1024 + 1);
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert_eq!(
            control.0.borrow().written,
            [head, first, second, third].concat(),
        );
    }

    #[test]
    fn tls_ciphertext_survives_kernel_completion() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let controller = Rc::new(RefCell::new(TcpZeroCopy::new()));
                        let abandoned = Arc::new(AtomicBool::new(false));
                        let shutdown_complete = Arc::new(AtomicBool::new(false));
                        let lower = ZeroCopyLifecycleStream {
                            controller: Rc::clone(&controller),
                            sends: Rc::new(RefCell::new(VecDeque::from([Ok(6)]))),
                            abandoned: Arc::clone(&abandoned),
                            shutdown_complete: Arc::clone(&shutdown_complete),
                        };
                        let tls = ScriptedTlsStream {
                            transport: OwnedCiphertextStream::new(lower),
                            ciphertext: b"record",
                            accepted_plaintext: 4,
                            flushes: VecDeque::new(),
                            plaintext_writes: Rc::new(Cell::new(0)),
                            wants_write: false,
                            wants_write_after_accept: false,
                            block_after_first: false,
                        };
                        let mut stream = OwnedTlsStream::new(tls);
                        assert!(stream.enable_zero_copy(&context, 1).unwrap());
                        let completion_owner = controller.borrow().completion_owner_for_test();
                        assert_eq!(stream.zero_copy_owner_for_test(), Some(completion_owner));

                        let plaintext = queue(&[b"ping"]);
                        let mut task_context = Context::from_waker(Waker::noop());
                        assert!(!stream.begin_owned_write(plaintext.chain_length()));
                        assert!(matches!(
                            stream.poll_write_owned(&mut task_context, &plaintext, false),
                            Poll::Ready(Ok(4)),
                        ));
                        let staged = stream.pending_ciphertext_segments_for_test();
                        assert_eq!(staged.len(), 1);
                        assert_eq!(staged[0].1, b"record");
                        let staged_pointer = staged[0].0 as *const u8;
                        assert!(
                            stream
                                .poll_ciphertext_background_for_test(&mut task_context)
                                .is_pending()
                        );

                        let retained_pointer = {
                            let controller = controller.borrow();
                            assert_eq!(controller.pending_count_for_test(), 1);
                            let segments = controller.pending_segments_for_test(0);
                            assert_eq!(segments.len(), 1);
                            assert_eq!(segments[0].1, 6);
                            segments[0].0
                        };
                        assert_eq!(retained_pointer, staged_pointer);
                        assert!(stream.pending_ciphertext_segments_for_test().is_empty());
                        assert_eq!(stream.zero_copy_pending_for_test(), 1);
                        assert!(
                            Pin::new(&mut stream)
                                .poll_shutdown(&mut task_context)
                                .is_pending()
                        );
                        assert!(
                            stream
                                .poll_ciphertext_background_for_test(&mut task_context)
                                .is_pending()
                        );
                        assert!(!shutdown_complete.load(Ordering::Acquire));
                        assert_eq!(controller.borrow().pending_count_for_test(), 1);

                        assert_eq!(controller.borrow_mut().complete_for_test(1, 1, false), 0);
                        assert_eq!(controller.borrow().pending_count_for_test(), 1);
                        assert_eq!(controller.borrow_mut().complete_for_test(0, 0, false), 1);
                        assert_eq!(controller.borrow_mut().complete_for_test(0, 0, false), 0);
                        assert_eq!(stream.zero_copy_pending_for_test(), 0);
                        assert!(matches!(
                            stream.poll_ciphertext_background_for_test(&mut task_context),
                            Poll::Ready(()),
                        ));
                        assert!(matches!(
                            Pin::new(&mut stream).poll_shutdown(&mut task_context),
                            Poll::Ready(Ok(())),
                        ));
                        assert!(shutdown_complete.load(Ordering::Acquire));
                        assert!(!abandoned.load(Ordering::Acquire));
                        assert!(!TcpZeroCopy::is_quarantined_for_test(retained_pointer));

                        let cancelled_controller = Rc::new(RefCell::new(TcpZeroCopy::new()));
                        let cancelled_abandoned = Arc::new(AtomicBool::new(false));
                        let cancelled_lower = ZeroCopyLifecycleStream {
                            controller: Rc::clone(&cancelled_controller),
                            sends: Rc::new(RefCell::new(VecDeque::from([Ok(6)]))),
                            abandoned: Arc::clone(&cancelled_abandoned),
                            shutdown_complete: Arc::new(AtomicBool::new(false)),
                        };
                        let cancelled_tls = ScriptedTlsStream {
                            transport: OwnedCiphertextStream::new(cancelled_lower),
                            ciphertext: b"record",
                            accepted_plaintext: 4,
                            flushes: VecDeque::from([TlsFlushAction::Pending]),
                            plaintext_writes: Rc::new(Cell::new(0)),
                            wants_write: false,
                            wants_write_after_accept: true,
                            block_after_first: false,
                        };
                        let mut cancelled = OwnedTlsStream::new(cancelled_tls);
                        assert!(cancelled.enable_zero_copy(&context, 1).unwrap());
                        assert!(!cancelled.begin_owned_write(plaintext.chain_length()));
                        assert!(
                            cancelled
                                .poll_write_owned(&mut task_context, &plaintext, false)
                                .is_pending()
                        );
                        let cancelled_staged = cancelled.pending_ciphertext_segments_for_test();
                        assert_eq!(cancelled_staged.len(), 1);
                        assert_eq!(cancelled_staged[0].1, b"record");
                        let cancelled_staged_pointer = cancelled_staged[0].0 as *const u8;
                        assert!(
                            cancelled
                                .poll_ciphertext_background_for_test(&mut task_context)
                                .is_pending()
                        );
                        let cancelled_pointer = {
                            let controller = cancelled_controller.borrow();
                            assert_eq!(controller.pending_count_for_test(), 1);
                            controller.pending_segments_for_test(0)[0].0
                        };
                        assert_eq!(cancelled_pointer, cancelled_staged_pointer);
                        assert!(cancelled.pending_ciphertext_segments_for_test().is_empty());

                        cancelled.cancel_owned_write();
                        assert!(cancelled_controller.borrow().is_terminal_for_test());
                        assert!(cancelled_abandoned.load(Ordering::Acquire));
                        assert!(TcpZeroCopy::is_quarantined_for_test(cancelled_pointer));
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn tls_ciphertext_staging_applies_fifo_backpressure_at_128kib() {
        let control = CiphertextProbeControl::default();
        control.0.borrow_mut().zero_copy_threshold = 32 * 1024;
        let mut stream = OwnedCiphertextStream::new(control.stream([
            CiphertextSend::Write(64 * 1024),
            CiphertextSend::Write(64 * 1024),
            CiphertextSend::Write(4),
        ]));
        let full = vec![b'a'; 128 * 1024];
        let mut context = Context::from_waker(Waker::noop());

        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, &full),
            Poll::Ready(Ok(written)) if written == full.len(),
        ));
        assert!(
            Pin::new(&mut stream)
                .poll_write(&mut context, b"next")
                .is_pending()
        );
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut context, b"next"),
            Poll::Ready(Ok(4)),
        ));
        assert!(stream.poll_background_for_test(&mut context).is_pending());
        let state = control.0.borrow();
        assert_eq!(state.begin_lengths, [128 * 1024, 4]);
        assert_eq!(state.zero_copy_flags, [true, true, false]);
        assert_eq!(&state.written[..full.len()], full.as_slice());
        assert_eq!(&state.written[full.len()..], b"next");
    }

    #[test]
    fn tls_background_failure_wakes_distinct_read_and_write_waiters() {
        let control = CiphertextProbeControl::default();
        let mut stream = OwnedCiphertextStream::new(
            control.stream([CiphertextSend::Error(io::ErrorKind::BrokenPipe)]),
        );
        let full = vec![b'x'; 128 * 1024];
        let mut neutral_context = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut neutral_context, &full),
            Poll::Ready(Ok(written)) if written == full.len(),
        ));

        let read_signal = Arc::new(WakeSignal::default());
        let read_waker = Waker::from(Arc::clone(&read_signal));
        let mut read_context = Context::from_waker(&read_waker);
        let mut bytes = [0; 1];
        let mut read_buffer = ReadBuf::new(&mut bytes);
        stream.set_read_role_for_test();
        assert!(
            Pin::new(&mut stream)
                .poll_read(&mut read_context, &mut read_buffer)
                .is_pending()
        );

        let write_signal = Arc::new(WakeSignal::default());
        let write_waker = Waker::from(Arc::clone(&write_signal));
        let mut write_context = Context::from_waker(&write_waker);
        stream.set_write_role_for_test();
        assert!(
            Pin::new(&mut stream)
                .poll_write(&mut write_context, b"blocked")
                .is_pending()
        );

        assert!(matches!(
            stream.poll_background_for_test(&mut neutral_context),
            Poll::Ready(()),
        ));
        assert!(read_signal.take());
        assert!(write_signal.take());
    }

    /// A read that stages ciphertext while staging is full, as tokio-rustls does to send an alert
    /// for a bad record, is woken once TCP takes part of the staged ciphertext, also when a write
    /// starts waiting for staging room after it.
    #[test]
    fn tls_ciphertext_progress_wakes_a_read_waiting_for_staging_room() {
        let control = CiphertextProbeControl::default();
        let mut stream =
            OwnedCiphertextStream::new(control.stream(std::iter::empty::<CiphertextSend>()));
        let mut neutral_context = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut neutral_context, &vec![b'x'; 128 * 1024]),
            Poll::Ready(Ok(written)) if written == 128 * 1024,
        ));

        let read_signal = Arc::new(WakeSignal::default());
        let read_waker = Waker::from(Arc::clone(&read_signal));
        let mut read_context = Context::from_waker(&read_waker);
        stream.set_read_role_for_test();
        assert!(
            Pin::new(&mut stream)
                .poll_write(&mut read_context, b"alert")
                .is_pending()
        );
        let write_signal = Arc::new(WakeSignal::default());
        let write_waker = Waker::from(Arc::clone(&write_signal));
        let mut write_context = Context::from_waker(&write_waker);
        stream.set_write_role_for_test();
        assert!(
            Pin::new(&mut stream)
                .poll_write(&mut write_context, b"data")
                .is_pending()
        );

        control.allow_send(1024);
        assert!(
            stream
                .poll_background_for_test(&mut neutral_context)
                .is_pending()
        );
        assert!(read_signal.take(), "the freed room wakes the read");
        assert!(write_signal.take(), "the freed room wakes the write");
        stream.set_read_role_for_test();
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut read_context, b"alert"),
            Poll::Ready(Ok(5)),
        ));
    }

    /// Ciphertext progress wakes a write that waits for staging room and a flush, but not a read
    /// that waits for TCP, which TCP readiness wakes. The read first waits for staging room once.
    /// Then in each of three rounds the read pends on TCP, a write pends on full staging, and TCP
    /// takes 1 KiB, which the write restages. Last, TCP takes the rest, and a flush completes
    /// while the read pends on TCP.
    #[test]
    fn tls_ciphertext_progress_wakes_a_waiting_write_but_not_a_pending_read() {
        let control = CiphertextProbeControl::default();
        let mut stream =
            OwnedCiphertextStream::new(control.stream(std::iter::empty::<CiphertextSend>()));
        let full = vec![b'x'; 128 * 1024];
        let mut neutral_context = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut neutral_context, &full),
            Poll::Ready(Ok(written)) if written == full.len(),
        ));
        let read_signal = Arc::new(WakeSignal::default());
        let read_waker = Waker::from(Arc::clone(&read_signal));
        let mut read_context = Context::from_waker(&read_waker);
        let write_signal = Arc::new(WakeSignal::default());
        let write_waker = Waker::from(Arc::clone(&write_signal));
        let mut write_context = Context::from_waker(&write_waker);
        let barrier_signal = Arc::new(WakeSignal::default());
        let barrier_waker = Waker::from(Arc::clone(&barrier_signal));
        let mut barrier_context = Context::from_waker(&barrier_waker);
        let mut bytes = [0; 1];

        stream.set_read_role_for_test();
        assert!(
            Pin::new(&mut stream)
                .poll_write(&mut read_context, &full[..1024])
                .is_pending()
        );
        control.allow_send(1024);
        assert!(
            stream
                .poll_background_for_test(&mut neutral_context)
                .is_pending()
        );
        assert!(read_signal.take(), "the freed room wakes the read");
        assert!(matches!(
            Pin::new(&mut stream).poll_write(&mut read_context, &full[..1024]),
            Poll::Ready(Ok(1024)),
        ));

        let mut wakes = [0; 4];
        for _ in 0..3 {
            stream.set_read_role_for_test();
            assert!(
                Pin::new(&mut stream)
                    .poll_read(&mut read_context, &mut ReadBuf::new(&mut bytes))
                    .is_pending()
            );
            stream.set_write_role_for_test();
            assert!(
                Pin::new(&mut stream)
                    .poll_write(&mut write_context, &full[..1024])
                    .is_pending()
            );

            control.allow_send(1024);
            assert!(
                stream
                    .poll_background_for_test(&mut neutral_context)
                    .is_pending()
            );
            wakes[0] += usize::from(read_signal.take());
            wakes[1] += usize::from(write_signal.take());
            assert!(matches!(
                Pin::new(&mut stream).poll_write(&mut write_context, &full[..1024]),
                Poll::Ready(Ok(1024)),
            ));
        }

        control.allow_send(full.len());
        assert!(
            stream
                .poll_background_for_test(&mut neutral_context)
                .is_pending()
        );
        stream.set_read_role_for_test();
        assert!(
            Pin::new(&mut stream)
                .poll_read(&mut read_context, &mut ReadBuf::new(&mut bytes))
                .is_pending()
        );
        assert!(
            Pin::new(&mut stream)
                .poll_flush(&mut barrier_context)
                .is_pending()
        );
        assert!(
            stream
                .poll_background_for_test(&mut neutral_context)
                .is_pending()
        );
        wakes[2] += usize::from(read_signal.take());
        wakes[3] += usize::from(barrier_signal.take());
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut barrier_context),
            Poll::Ready(Ok(())),
        ));
        assert_eq!(
            wakes,
            [0, 3, 0, 1],
            "[read, write] wakes over the trims, then [read, barrier] wakes at the flush: progress \
             wakes each waiting write and flush and no read pending on TCP",
        );
    }

    #[test]
    fn tls_cancelled_read_releases_its_registered_waker() {
        let control = CiphertextProbeControl::default();
        let tls = ScriptedTlsStream {
            transport: OwnedCiphertextStream::new(
                control.stream(std::iter::empty::<CiphertextSend>()),
            ),
            ciphertext: b"record",
            accepted_plaintext: 4,
            flushes: VecDeque::new(),
            plaintext_writes: Rc::new(Cell::new(0)),
            wants_write: false,
            wants_write_after_accept: false,
            block_after_first: false,
        };
        let mut stream = OwnedTlsStream::new(tls);
        let weak = {
            let signal = Arc::new(WakeSignal::default());
            let weak = Arc::downgrade(&signal);
            let waker = Waker::from(signal);
            let mut context = Context::from_waker(&waker);
            let mut bytes = [0; 1];
            let mut buffer = ReadBuf::new(&mut bytes);
            assert!(
                Pin::new(&mut stream)
                    .poll_read(&mut context, &mut buffer)
                    .is_pending()
            );
            weak
        };
        assert!(weak.upgrade().is_some());
        TokioByteStream::cancel_read(&mut stream);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn tls_owned_read_pending_does_not_allocate_and_cancel_releases_waker() {
        let control = CiphertextProbeControl::default();
        let tls = ScriptedTlsStream {
            transport: OwnedCiphertextStream::new(
                control.stream(std::iter::empty::<CiphertextSend>()),
            ),
            ciphertext: b"record",
            accepted_plaintext: 4,
            flushes: VecDeque::new(),
            plaintext_writes: Rc::new(Cell::new(0)),
            wants_write: false,
            wants_write_after_accept: false,
            block_after_first: false,
        };
        let mut stream = OwnedTlsStream::new(tls);
        let mut read = OwnedRead::new(256 * 1024);
        let weak = {
            let signal = Arc::new(WakeSignal::default());
            let weak = Arc::downgrade(&signal);
            let waker = Waker::from(signal);
            let mut context = Context::from_waker(&waker);
            assert!(
                stream
                    .poll_read_owned(&mut context, 256 * 1024, 256 * 1024, &mut read)
                    .is_pending()
            );
            weak
        };
        assert!(read.is_empty());
        assert_eq!(read.held_capacity_for_test(), 0);
        assert!(weak.upgrade().is_some());
        TokioByteStream::cancel_read(&mut stream);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn tls_plaintext_progress_waits_for_ciphertext_and_uses_one_tcp_owner() {
        let control = CiphertextProbeControl::default();
        let plaintext_writes = Rc::new(Cell::new(0));
        let tls = ScriptedTlsStream {
            transport: OwnedCiphertextStream::new(
                control.stream([CiphertextSend::Write(b"ciphertext".len())]),
            ),
            ciphertext: b"ciphertext",
            accepted_plaintext: 5,
            flushes: VecDeque::from([TlsFlushAction::Pending, TlsFlushAction::Ready]),
            plaintext_writes: Rc::clone(&plaintext_writes),
            wants_write: false,
            wants_write_after_accept: false,
            block_after_first: false,
        };
        let mut stream = OwnedTlsStream::new(tls);
        let plaintext = b"hello".to_vec();
        let plaintext_pointer = plaintext.as_ptr() as usize;
        let data = BufQueue::from_bytes(plaintext.into(), 5).expect("plaintext fits");
        let mut context = Context::from_waker(Waker::noop());

        assert!(!stream.begin_owned_write(5));
        assert!(matches!(
            stream.poll_write_owned(&mut context, &data, false),
            Poll::Ready(Ok(5)),
        ));
        assert_eq!(plaintext_writes.get(), 1);
        assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
        assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
        assert!(
            stream
                .poll_ciphertext_background_for_test(&mut context)
                .is_pending()
        );
        assert!(matches!(
            Pin::new(&mut stream).poll_flush(&mut context),
            Poll::Ready(Ok(())),
        ));
        assert_eq!(TokioByteStream::zero_copy_owner_for_test(&stream), Some(7));
        {
            let state = control.0.borrow();
            assert_eq!(state.begin_lengths, [b"ciphertext".len()]);
            assert_eq!(state.zero_copy_flags, [true]);
            assert_eq!(state.written, b"ciphertext");
            assert_ne!(state.attempted_pointers[0], plaintext_pointer);
        }
        stream.cancel_owned_write();
        assert!(!stream.is_poisoned_for_test());
    }

    #[test]
    fn tls_plaintext_progress_waits_only_for_remaining_rustls_output() {
        let control = CiphertextProbeControl::default();
        let plaintext_writes = Rc::new(Cell::new(0));
        let tls = ScriptedTlsStream {
            transport: OwnedCiphertextStream::new(
                control.stream([CiphertextSend::Write(b"ciphertext".len())]),
            ),
            ciphertext: b"ciphertext",
            accepted_plaintext: 5,
            flushes: VecDeque::from([TlsFlushAction::Pending, TlsFlushAction::Ready]),
            plaintext_writes: Rc::clone(&plaintext_writes),
            wants_write: false,
            wants_write_after_accept: true,
            block_after_first: false,
        };
        let mut stream = OwnedTlsStream::new(tls);
        let data = BufQueue::copy_from_slice(b"hello", 5).expect("plaintext fits");
        let mut context = Context::from_waker(Waker::noop());

        assert!(!stream.begin_owned_write(5));
        assert!(
            stream
                .poll_write_owned(&mut context, &data, false)
                .is_pending()
        );
        assert_eq!(plaintext_writes.get(), 1);
        assert!(matches!(
            stream.poll_write_owned(&mut context, &data, false),
            Poll::Ready(Ok(5)),
        ));
        assert_eq!(plaintext_writes.get(), 1);
        assert!(
            stream
                .poll_ciphertext_background_for_test(&mut context)
                .is_pending()
        );
        assert_eq!(control.0.borrow().written, b"ciphertext");
    }

    #[test]
    fn tls_pending_plaintext_does_not_hide_lower_flush_error() {
        let control = CiphertextProbeControl::default();
        let tls = ScriptedTlsStream {
            transport: OwnedCiphertextStream::new(
                control.stream(std::iter::empty::<CiphertextSend>()),
            ),
            ciphertext: b"ciphertext",
            accepted_plaintext: 5,
            flushes: VecDeque::from([TlsFlushAction::Error(io::ErrorKind::BrokenPipe)]),
            plaintext_writes: Rc::new(Cell::new(0)),
            wants_write: false,
            wants_write_after_accept: true,
            block_after_first: false,
        };
        let mut stream = OwnedTlsStream::new(tls);
        let data = BufQueue::copy_from_slice(b"hello", 5).expect("plaintext fits");
        let mut context = Context::from_waker(Waker::noop());

        assert!(!stream.begin_owned_write(5));
        let Poll::Ready(Err(error)) = stream.poll_write_owned(&mut context, &data, false) else {
            panic!("lower flush error must precede retained plaintext progress");
        };
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(stream.is_poisoned_for_test());
        let state = control.0.borrow();
        assert!(state.reset);
        assert!(state.abandoned);
    }

    #[test]
    fn tls_transport_abandon_is_non_abortive_but_cancelled_write_resets() {
        let abandoned_control = CiphertextProbeControl::default();
        let abandoned_tls = ScriptedTlsStream {
            transport: OwnedCiphertextStream::new(
                abandoned_control.stream(std::iter::empty::<CiphertextSend>()),
            ),
            ciphertext: b"",
            accepted_plaintext: 0,
            flushes: VecDeque::new(),
            plaintext_writes: Rc::new(Cell::new(0)),
            wants_write: false,
            wants_write_after_accept: false,
            block_after_first: false,
        };
        let mut abandoned = OwnedTlsStream::new(abandoned_tls);

        abandoned.abandon_zero_copy();

        let state = abandoned_control.0.borrow();
        assert!(state.abandoned);
        assert!(!state.reset);
        drop(state);

        let cancelled_control = CiphertextProbeControl::default();
        let cancelled_tls = ScriptedTlsStream {
            transport: OwnedCiphertextStream::new(
                cancelled_control.stream(std::iter::empty::<CiphertextSend>()),
            ),
            ciphertext: b"",
            accepted_plaintext: 0,
            flushes: VecDeque::new(),
            plaintext_writes: Rc::new(Cell::new(0)),
            wants_write: false,
            wants_write_after_accept: false,
            block_after_first: false,
        };
        let mut cancelled = OwnedTlsStream::new(cancelled_tls);
        assert!(!cancelled.begin_owned_write(1));

        cancelled.cancel_owned_write();

        let state = cancelled_control.0.borrow();
        assert!(state.abandoned);
        assert!(state.reset);
    }

    #[test]
    fn tls_background_failure_follows_reported_plaintext_success() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let control = CiphertextProbeControl::default();
                        let transport =
                            OwnedCiphertextStream::new(control.stream([CiphertextSend::Pending]));
                        let background = transport.background_for_test();
                        let background_task = {
                            let background = background.clone();
                            tokio::task::spawn_local(async move {
                                std::future::poll_fn(|task_context| background.poll(task_context))
                                    .await;
                            })
                        };
                        let tls = ScriptedTlsStream {
                            transport,
                            ciphertext: b"record",
                            accepted_plaintext: 4,
                            flushes: VecDeque::new(),
                            plaintext_writes: Rc::new(Cell::new(0)),
                            wants_write: false,
                            wants_write_after_accept: false,
                            block_after_first: false,
                        };
                        let stream = owned_from_stream(
                            &context,
                            OwnedTlsStream::new(tls),
                            SocketAddress::default(),
                            SocketAddress::default(),
                            None,
                            limits(),
                        )
                        .unwrap();

                        let first = stream
                            .write(
                                &context,
                                queue(&[b"warm"]),
                                Duration::ZERO,
                                CancellationToken::never(),
                            )
                            .await
                            .expect("zero-timeout TLS plaintext stages successfully");
                        assert_eq!(first.bytes_written, 4);
                        tokio::task::yield_now().await;
                        let second = stream
                            .write(
                                &context,
                                queue(&[b"ping"]),
                                Duration::from_millis(20),
                                CancellationToken::never(),
                            )
                            .await
                            .expect("small TLS plaintext succeeds once ciphertext is staged");
                        assert_eq!(second.bytes_written, 4);
                        assert!(background.has_deadline());
                        let read =
                            stream.read(&context, 1, 1, Duration::ZERO, CancellationToken::never());
                        tokio::pin!(read);
                        std::future::poll_fn(|task_context| {
                            match read.as_mut().poll(task_context) {
                                Poll::Pending => Poll::Ready(()),
                                Poll::Ready(result) => {
                                    panic!("read completed before background timeout: {result:?}")
                                }
                            }
                        })
                        .await;
                        background_task.await.unwrap();
                        let read_error = read.await.expect_err("background timeout wakes the read");
                        assert_ne!(read_error.code(), HttpErrorCode::CORO_CANCELLED);
                        let error = stream
                            .write(
                                &context,
                                queue(&[b"x"]),
                                Duration::ZERO,
                                CancellationToken::never(),
                            )
                            .await
                            .expect_err("background timeout poisons the next operation");
                        assert_eq!(error.code(), HttpErrorCode::WRITE_TIMEOUT);
                        assert_eq!(error.bytes_written(), 0);
                        let state = control.0.borrow();
                        assert!(state.reset);
                        assert!(state.abandoned);
                        assert!(state.written.is_empty());
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn tls_reported_consecutive_writes_drain_after_tcp_unblocks() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let control = CiphertextProbeControl::default();
                let transport =
                    OwnedCiphertextStream::new(control.stream([CiphertextSend::Pending]));
                let background = transport.background_for_test();
                let background_task = tokio::task::spawn_local(async move {
                    std::future::poll_fn(|task_context| background.poll(task_context)).await;
                });
                let tls = ScriptedTlsStream {
                    transport,
                    ciphertext: b"record",
                    accepted_plaintext: 4,
                    flushes: VecDeque::new(),
                    plaintext_writes: Rc::new(Cell::new(0)),
                    wants_write: false,
                    wants_write_after_accept: false,
                    block_after_first: false,
                };
                let mut stream = OwnedTlsStream::new(tls);
                let mut context = Context::from_waker(Waker::noop());
                for plaintext in [b"one!".as_slice(), b"two!".as_slice()] {
                    let data = BufQueue::copy_from_slice(plaintext, 4).expect("plaintext fits");
                    assert!(!stream.begin_owned_write(4));
                    assert!(matches!(
                        stream.poll_write_owned(&mut context, &data, false),
                        Poll::Ready(Ok(4)),
                    ));
                }
                tokio::task::yield_now().await;
                assert!(control.0.borrow().written.is_empty());

                control.allow_send(12);
                time::timeout(Duration::from_secs(1), control.wait_written(12))
                    .await
                    .expect("queued ciphertext drains after TCP becomes writable");
                assert_eq!(control.0.borrow().written, b"recordrecord");
                drop(stream);
                background_task.await.unwrap();
            }));
    }

    #[test]
    fn tls_full_staging_blocks_plaintext_and_cancellation_resets() {
        let control = CiphertextProbeControl::default();
        let mut transport =
            OwnedCiphertextStream::new(control.stream(std::iter::empty::<CiphertextSend>()));
        let full = vec![b'x'; 128 * 1024];
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut transport).poll_write(&mut context, &full),
            Poll::Ready(Ok(written)) if written == full.len(),
        ));
        let tls = ScriptedTlsStream {
            transport,
            ciphertext: b"record",
            accepted_plaintext: 4,
            flushes: VecDeque::new(),
            plaintext_writes: Rc::new(Cell::new(0)),
            wants_write: false,
            wants_write_after_accept: false,
            block_after_first: false,
        };
        let mut stream = OwnedTlsStream::new(tls);
        let data = BufQueue::copy_from_slice(b"ping", 4).expect("plaintext fits");

        assert!(!stream.begin_owned_write(4));
        assert!(
            stream
                .poll_write_owned(&mut context, &data, false)
                .is_pending()
        );
        stream.cancel_owned_write();
        assert!(stream.is_poisoned_for_test());
        let state = control.0.borrow();
        assert!(state.reset);
        assert!(state.abandoned);
        assert!(state.written.is_empty());
    }

    #[test]
    fn tls_same_write_cancellation_reports_only_completed_plaintext_prefix() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let control = CiphertextProbeControl::default();
                        let tls = ScriptedTlsStream {
                            transport: OwnedCiphertextStream::new(
                                control.stream(std::iter::empty::<CiphertextSend>()),
                            ),
                            ciphertext: b"record",
                            accepted_plaintext: 4,
                            flushes: VecDeque::new(),
                            plaintext_writes: Rc::new(Cell::new(0)),
                            wants_write: false,
                            wants_write_after_accept: false,
                            block_after_first: true,
                        };
                        let stream = owned_from_stream(
                            &context,
                            OwnedTlsStream::new(tls),
                            SocketAddress::default(),
                            SocketAddress::default(),
                            None,
                            limits(),
                        )
                        .unwrap();
                        let cancellation = CancellationSource::new();
                        let write = stream.write(
                            &context,
                            queue(&[b"abcdefgh"]),
                            Duration::ZERO,
                            cancellation.token(),
                        );
                        tokio::pin!(write);
                        std::future::poll_fn(|task_context| {
                            match write.as_mut().poll(task_context) {
                                Poll::Pending => Poll::Ready(()),
                                Poll::Ready(result) => {
                                    panic!(
                                        "second plaintext prefix must remain blocked: {result:?}"
                                    )
                                }
                            }
                        })
                        .await;
                        assert!(cancellation.request_cancellation());
                        let error = write.await.expect_err("blocked TLS write is cancelled");
                        assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                        assert_eq!(error.bytes_written(), 4);
                        let state = control.0.borrow();
                        assert!(state.reset);
                        assert!(state.abandoned);
                        assert!(state.written.is_empty());
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn tls_nonempty_zero_plaintext_progress_poison_resets() {
        let control = CiphertextProbeControl::default();
        let tls = ScriptedTlsStream {
            transport: OwnedCiphertextStream::new(
                control.stream(std::iter::empty::<CiphertextSend>()),
            ),
            ciphertext: b"record",
            accepted_plaintext: 0,
            flushes: VecDeque::new(),
            plaintext_writes: Rc::new(Cell::new(0)),
            wants_write: false,
            wants_write_after_accept: false,
            block_after_first: false,
        };
        let mut stream = OwnedTlsStream::new(tls);
        let data = BufQueue::copy_from_slice(b"ping", 4).expect("plaintext fits");
        let mut context = Context::from_waker(Waker::noop());

        assert!(!stream.begin_owned_write(4));
        let Poll::Ready(Err(error)) = stream.poll_write_owned(&mut context, &data, false) else {
            panic!("nonempty TLS zero progress must fail");
        };
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
        assert!(stream.is_poisoned_for_test());
        let state = control.0.borrow();
        assert!(state.reset);
        assert!(state.abandoned);
    }

    #[test]
    fn tls_unsupported_zero_copy_delegation_keeps_writes_usable() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let control = CiphertextProbeControl::default();
                        let tls = ScriptedTlsStream {
                            transport: OwnedCiphertextStream::new(
                                control.stream([CiphertextSend::Write(6)]),
                            ),
                            ciphertext: b"record",
                            accepted_plaintext: 4,
                            flushes: VecDeque::new(),
                            plaintext_writes: Rc::new(Cell::new(0)),
                            wants_write: false,
                            wants_write_after_accept: false,
                            block_after_first: false,
                        };
                        let mut stream = OwnedTlsStream::new(tls);
                        assert!(!stream.enable_zero_copy(&context, 1).unwrap());
                        let data = BufQueue::copy_from_slice(b"ping", 4).expect("plaintext fits");
                        let mut task_context = Context::from_waker(Waker::noop());
                        assert!(!stream.begin_owned_write(4));
                        assert!(matches!(
                            stream.poll_write_owned(&mut task_context, &data, false),
                            Poll::Ready(Ok(4)),
                        ));
                        assert!(
                            stream
                                .poll_ciphertext_background_for_test(&mut task_context)
                                .is_pending()
                        );
                        assert_eq!(control.0.borrow().written, b"record");
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn owned_byte_stream_applies_tx_ack_write_flags_once() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let stream_worker = worker.clone();
                    let call = worker
                        .call_local(move |context| async move {
                            let delivered_control = DrainControl::default();
                            delivered_control.allow_write();
                            let delivered_events = CapableEventControl::default();
                            let delivered = owned_from_stream(
                                &context,
                                CapableDrainStream {
                                    inner: DrainStream {
                                        control: delivered_control,
                                        worker: stream_worker.clone(),
                                    },
                                    events: delivered_events.clone(),
                                },
                                SocketAddress::default(),
                                SocketAddress::default(),
                                None,
                                limits(),
                            )
                            .unwrap();
                            let delivered_log = Rc::new(TransportEventLog::default());
                            delivered
                                .register_byte_event(
                                    &context,
                                    HttpByteEventRegistration::new(
                                        None,
                                        ByteEventType::NicTx.bit()
                                            | ByteEventType::CumulativeAck.bit(),
                                        &delivered_log,
                                    ),
                                )
                                .unwrap();
                            assert_eq!(
                                delivered
                                    .write_with_byte_events(
                                        &context,
                                        queue(&[b"ping"]),
                                        ByteEventWriteFlags {
                                            timestamp_write: true,
                                            timestamp_tx: true,
                                            timestamp_ack: true,
                                        },
                                        Duration::ZERO,
                                        CancellationToken::never(),
                                    )
                                    .await
                                    .unwrap()
                                    .bytes_written,
                                4,
                            );
                            assert!(delivered_log.fired.borrow().is_empty());
                            assert_eq!(
                                delivered_events.flags.borrow().as_slice(),
                                &[ByteEventWriteFlags {
                                    timestamp_write: true,
                                    timestamp_tx: true,
                                    timestamp_ack: true,
                                }],
                            );
                            delivered_events.notify(ByteEventType::NicTx, 4);
                            assert_eq!(delivered_log.fired.borrow().len(), 1);
                            delivered_events.notify(ByteEventType::NicTx, 4);
                            delivered_events.notify(ByteEventType::CumulativeAck, 4);
                            delivered_events.notify(ByteEventType::CumulativeAck, 4);
                            assert_eq!(
                                delivered_log
                                    .fired
                                    .borrow()
                                    .iter()
                                    .map(|event| (event.event_type, event.transport_offset))
                                    .collect::<Vec<_>>(),
                                vec![(ByteEventType::NicTx, 4), (ByteEventType::CumulativeAck, 4),],
                            );
                            assert!(delivered_log.cancelled.borrow().is_empty());
                            drop(delivered);
                            assert_eq!(delivered_log.fired.borrow().len(), 2);

                            let cancelled_control = DrainControl::default();
                            cancelled_control.allow_write();
                            let cancelled_events = CapableEventControl::default();
                            let cancelled = owned_from_stream(
                                &context,
                                CapableDrainStream {
                                    inner: DrainStream {
                                        control: cancelled_control,
                                        worker: stream_worker,
                                    },
                                    events: cancelled_events.clone(),
                                },
                                SocketAddress::default(),
                                SocketAddress::default(),
                                None,
                                limits(),
                            )
                            .unwrap();
                            let cancelled_log = Rc::new(TransportEventLog::default());
                            cancelled
                                .register_byte_event(
                                    &context,
                                    HttpByteEventRegistration::new(
                                        None,
                                        ByteEventType::NicTx.bit()
                                            | ByteEventType::CumulativeAck.bit(),
                                        &cancelled_log,
                                    ),
                                )
                                .unwrap();
                            cancelled
                                .write_with_byte_events(
                                    &context,
                                    queue(&[b"pending"]),
                                    ByteEventWriteFlags {
                                        timestamp_write: true,
                                        timestamp_tx: true,
                                        timestamp_ack: true,
                                    },
                                    Duration::ZERO,
                                    CancellationToken::never(),
                                )
                                .await
                                .unwrap();
                            cancelled_events.notify(ByteEventType::NicTx, 7);
                            assert_eq!(cancelled_log.fired.borrow().len(), 1);
                            cancelled.close_with_reset(&context).unwrap();
                            assert_eq!(cancelled_log.cancelled.borrow().len(), 1);
                            assert_eq!(
                                cancelled_log.cancelled.borrow()[0].0.event_type,
                                ByteEventType::CumulativeAck,
                            );
                            assert_eq!(
                                cancelled_log.cancelled.borrow()[0].1,
                                HttpErrorCode::TRANSPORT_WRITE_ERROR,
                            );
                            drop(cancelled);
                            assert_eq!(cancelled_log.fired.borrow().len(), 1);
                            assert_eq!(cancelled_log.cancelled.borrow().len(), 1);
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    assert!(worker.begin_shutdown());
                    driver_task.await.unwrap();
                })
                .await
                .expect("production byte-event bridge must remain bounded");
            }));
    }

    #[test]
    fn pending_half_close_drop_cancels_events_but_keeps_drain() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let stream_worker = worker.clone();
                    let call = worker
                        .call_local(move |context| async move {
                            let control = DrainControl::default();
                            control.allow_write();
                            let events = CapableEventControl::default();
                            let transport = owned_from_stream(
                                &context,
                                CapableDrainStream {
                                    inner: DrainStream {
                                        control: control.clone(),
                                        worker: stream_worker,
                                    },
                                    events: events.clone(),
                                },
                                SocketAddress::default(),
                                SocketAddress::default(),
                                None,
                                limits(),
                            )
                            .unwrap();
                            let log = Rc::new(TransportEventLog::default());
                            transport
                                .register_byte_event(
                                    &context,
                                    HttpByteEventRegistration::new(
                                        None,
                                        ByteEventType::CumulativeAck.bit(),
                                        &log,
                                    ),
                                )
                                .unwrap();
                            transport
                                .write_with_byte_events(
                                    &context,
                                    queue(&[b"done"]),
                                    ByteEventWriteFlags {
                                        timestamp_ack: true,
                                        ..Default::default()
                                    },
                                    Duration::ZERO,
                                    CancellationToken::never(),
                                )
                                .await
                                .unwrap();
                            transport.shutdown_write(&context).unwrap();
                            control
                                .wait_for_action(|action| {
                                    matches!(action, DrainAction::ShutdownPending(..))
                                })
                                .await;
                            assert!(log.cancelled.borrow().is_empty());
                            drop(transport);
                            assert_eq!(log.cancelled.borrow().len(), 1);
                            assert_eq!(log.cancelled.borrow()[0].1, HttpErrorCode::DROPPED);
                            assert!(
                                !control
                                    .actions()
                                    .iter()
                                    .any(|action| matches!(action, DrainAction::Drop(..)))
                            );
                            control.permit_shutdowns(1);
                            control
                                .wait_for_action(|action| matches!(action, DrainAction::Drop(..)))
                                .await;
                            assert!(
                                control
                                    .actions()
                                    .iter()
                                    .any(|action| matches!(action, DrainAction::ShutdownReady(..)))
                            );
                            events.notify(ByteEventType::CumulativeAck, 4);
                            assert!(log.fired.borrow().is_empty());
                            assert_eq!(log.cancelled.borrow().len(), 1);
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                })
                .await
                .expect("dropped half-close drain completes within its bound");
            }));
    }

    #[test]
    fn graceful_close_drain_is_worker_owned_and_shutdown_safe() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let owner = std::thread::current().id();
                    let control = DrainControl::default();
                    let call_control = control.clone();
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let stream_worker = worker.clone();
                    let call = worker
                        .call_local(move |context| async move {
                            let events = CapableEventControl::default();
                            let transport = owned_from_stream(
                                &context,
                                CapableDrainStream {
                                    inner: DrainStream {
                                        control: call_control.clone(),
                                        worker: stream_worker,
                                    },
                                    events: events.clone(),
                                },
                                SocketAddress::default(),
                                SocketAddress::default(),
                                None,
                                limits(),
                            )
                            .unwrap();
                            let log = Rc::new(TransportEventLog::default());
                            transport
                                .register_byte_event(
                                    &context,
                                    HttpByteEventRegistration::new(
                                        None,
                                        ByteEventType::CumulativeAck.bit(),
                                        &log,
                                    ),
                                )
                                .unwrap();
                            let mut write = transport.write_with_byte_events(
                                &context,
                                queue(&[b"drain"]),
                                ByteEventWriteFlags {
                                    timestamp_ack: true,
                                    ..Default::default()
                                },
                                Duration::ZERO,
                                CancellationToken::never(),
                            );
                            assert!(poll_once(write.as_mut()).is_pending());
                            transport.close(&context).unwrap();
                            assert!(call_control.actions().is_empty());
                            assert!(log.cancelled.borrow().is_empty());
                            drop(transport);
                            assert_eq!(log.cancelled.borrow().len(), 1);
                            assert_eq!(log.cancelled.borrow()[0].1, HttpErrorCode::DROPPED);
                            call_control.permit_shutdowns(1);
                            call_control.allow_write();
                            assert_eq!(write.await.unwrap().bytes_written, 5);
                            call_control
                                .wait_for_action(|action| matches!(action, DrainAction::Drop(..)))
                                .await;
                            assert_eq!(
                                call_control.actions(),
                                vec![
                                    DrainAction::Write(owner),
                                    DrainAction::ShutdownReady(owner),
                                    DrainAction::Drop(WorkerState::Open, owner),
                                ],
                            );
                            events.notify(ByteEventType::CumulativeAck, 5);
                            assert!(log.fired.borrow().is_empty());
                            assert_eq!(log.cancelled.borrow().len(), 1);
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    let completed = control.actions();
                    assert!(worker.begin_shutdown());
                    driver_task.await.unwrap();
                    assert_eq!(worker.state(), WorkerState::Closed);
                    tokio::task::yield_now().await;
                    assert_eq!(control.actions(), completed);
                })
                .await
                .expect("normal graceful close drain must remain bounded");
            }));

        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let owner = std::thread::current().id();
                    let control = DrainControl::default();
                    let call_control = control.clone();
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let stream_worker = worker.clone();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport = owned_from_stream(
                                &context,
                                DrainStream {
                                    control: call_control.clone(),
                                    worker: stream_worker,
                                },
                                SocketAddress::default(),
                                SocketAddress::default(),
                                None,
                                limits(),
                            )
                            .unwrap();
                            transport.close(&context).unwrap();
                            call_control
                                .wait_for_action(|action| {
                                    matches!(action, DrainAction::ShutdownPending(_))
                                })
                                .await;
                            ESCAPED_DRAIN.with(|escaped| {
                                assert!(escaped.replace(Some(transport)).is_none());
                            });
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    assert!(worker.begin_shutdown());
                    driver_task.await.unwrap();
                    assert_eq!(worker.state(), WorkerState::Closed);
                    let closed = control.actions();
                    assert_eq!(
                        closed
                            .iter()
                            .filter(|action| matches!(action, DrainAction::Drop(..)))
                            .count(),
                        1,
                    );
                    assert_eq!(
                        closed.last(),
                        Some(&DrainAction::Drop(WorkerState::Closing, owner)),
                    );
                    assert!(closed.iter().all(|action| match action {
                        DrainAction::Write(thread)
                        | DrainAction::ShutdownReady(thread)
                        | DrainAction::ShutdownPending(thread)
                        | DrainAction::Drop(_, thread) => *thread == owner,
                    }));
                    ESCAPED_DRAIN.with(|escaped| drop(escaped.replace(None)));
                    tokio::task::yield_now().await;
                    assert_eq!(control.actions(), closed);
                })
                .await
                .expect("shutdown during graceful drain must remain bounded");
            }));
    }

    #[test]
    fn shutdown_write_drain_outlives_transport_handle() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let owner = std::thread::current().id();
                    let control = DrainControl::default();
                    let call_control = control.clone();
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let stream_worker = worker.clone();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport = owned_from_stream(
                                &context,
                                DrainStream {
                                    control: call_control.clone(),
                                    worker: stream_worker,
                                },
                                SocketAddress::default(),
                                SocketAddress::default(),
                                None,
                                limits(),
                            )
                            .unwrap();
                            transport.shutdown_write(&context).unwrap();
                            call_control
                                .wait_for_action(|action| {
                                    matches!(action, DrainAction::ShutdownPending(_))
                                })
                                .await;

                            drop(transport);
                            assert!(
                                !call_control
                                    .actions()
                                    .iter()
                                    .any(|action| matches!(action, DrainAction::Drop(..))),
                            );

                            call_control.permit_shutdowns(1);
                            call_control
                                .wait_for_action(|action| matches!(action, DrainAction::Drop(..)))
                                .await;
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    assert_eq!(
                        control.actions(),
                        vec![
                            DrainAction::ShutdownPending(owner),
                            DrainAction::ShutdownReady(owner),
                            DrainAction::Drop(WorkerState::Open, owner),
                        ],
                    );
                    assert!(worker.begin_shutdown());
                    driver_task.await.unwrap();
                })
                .await
                .expect("detached graceful shutdown must remain bounded");
            }));
    }

    #[test]
    fn shutdown_drain_records_guard_completion_and_repolls_half_close() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let owner = std::thread::current().id();
                    let control = DrainControl::default();
                    let call_control = control.clone();
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let stream_worker = worker.clone();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport = owned_from_stream(
                                &context,
                                DrainStream {
                                    control: call_control.clone(),
                                    worker: stream_worker,
                                },
                                SocketAddress::default(),
                                SocketAddress::default(),
                                None,
                                limits(),
                            )
                            .unwrap();
                            let mut write = transport.write(
                                &context,
                                queue(&[b"error"]),
                                Duration::ZERO,
                                CancellationToken::never(),
                            );
                            assert!(poll_once(write.as_mut()).is_pending());
                            transport.close(&context).unwrap();
                            call_control.permit_shutdowns(1);
                            call_control.fail_write();
                            assert_eq!(
                                write.await.err().unwrap().code(),
                                HttpErrorCode::TRANSPORT_WRITE_ERROR,
                            );
                            call_control
                                .wait_for_action(|action| matches!(action, DrainAction::Drop(..)))
                                .await;
                            assert_eq!(
                                call_control.actions(),
                                vec![
                                    DrainAction::Write(owner),
                                    DrainAction::ShutdownReady(owner),
                                    DrainAction::Drop(WorkerState::Open, owner),
                                ],
                            );
                            drop(transport);
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    assert!(worker.begin_shutdown());
                    driver_task.await.unwrap();
                    assert_eq!(worker.state(), WorkerState::Closed);
                })
                .await
                .expect("guard-completed shutdown drain must remain bounded");
            }));

        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let owner = std::thread::current().id();
                    let control = DrainControl::default();
                    let call_control = control.clone();
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let stream_worker = worker.clone();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport = owned_from_stream(
                                &context,
                                DrainStream {
                                    control: call_control.clone(),
                                    worker: stream_worker,
                                },
                                SocketAddress::default(),
                                SocketAddress::default(),
                                None,
                                limits(),
                            )
                            .unwrap();
                            transport.shutdown_write(&context).unwrap();
                            call_control
                                .wait_for_action(|action| {
                                    matches!(action, DrainAction::ShutdownPending(_))
                                })
                                .await;
                            call_control.permit_shutdowns(1);
                            call_control
                                .wait_for_action(|action| {
                                    matches!(action, DrainAction::ShutdownReady(_))
                                })
                                .await;
                            let before_drop = call_control.actions();
                            assert!(before_drop.iter().any(|action| {
                                matches!(action, DrainAction::ShutdownPending(_))
                            }));
                            assert_eq!(
                                before_drop
                                    .iter()
                                    .filter(|action| {
                                        matches!(action, DrainAction::ShutdownReady(_))
                                    })
                                    .count(),
                                1,
                            );
                            assert!(
                                !before_drop
                                    .iter()
                                    .any(|action| matches!(action, DrainAction::Drop(..)))
                            );
                            drop(transport);
                            let after_drop = call_control.actions();
                            assert_eq!(
                                after_drop
                                    .iter()
                                    .filter(|action| matches!(action, DrainAction::Drop(..)))
                                    .count(),
                                1,
                            );
                            assert_eq!(
                                after_drop.last(),
                                Some(&DrainAction::Drop(WorkerState::Open, owner)),
                            );
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    assert!(worker.begin_shutdown());
                    driver_task.await.unwrap();
                    assert_eq!(worker.state(), WorkerState::Closed);
                })
                .await
                .expect("pending half-close drain must remain bounded");
            }));
    }

    #[test]
    fn tcp_read_preserves_allocation() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(|context| async move {
                        let read_allocations = Rc::new(RefCell::new(Vec::new()));
                        let stream = BackingProbeStream {
                            read_payload: Box::from(&b"abcdef"[..]),
                            read_offset: 0,
                            read_allocations: Rc::clone(&read_allocations),
                            write_pointers: Rc::new(RefCell::new(Vec::new())),
                        };
                        let transport = owned_from_stream(
                            &context,
                            stream,
                            SocketAddress::new("127.0.0.1", 1000),
                            SocketAddress::new("127.0.0.1", 2000),
                            None,
                            limits(),
                        )
                        .expect("probe transport is adopted");

                        let read = transport
                            .read(&context, 6, 3, Duration::ZERO, CancellationToken::never())
                            .await
                            .expect("probe read succeeds");
                        assert_eq!(read_bytes_ref(&read), b"abcdef");
                        let allocations = read_allocations.borrow().clone();
                        assert_eq!(
                            allocations.len(),
                            2,
                            "a 3-byte first buffer fills, so the read offers 3 more bytes",
                        );
                        let segments = read
                            .data()
                            .segments()
                            .map(|segment| segment.as_ptr() as usize)
                            .collect::<Vec<_>>();
                        assert_eq!(segments.len(), 2);
                        assert_ne!(
                            segments[0], allocations[0],
                            "the first 3 bytes are an exact-size copy out of the staging buffer",
                        );
                        assert_eq!(
                            segments[1], allocations[1],
                            "the continuation segment is the buffer the stream filled",
                        );
                        assert_eq!(
                            read.data().backing_capacity_upper_bound(),
                            Some(6),
                            "the 3-byte copy and the 3-byte continuation buffer hold 6 bytes",
                        );

                        transport.close(&context).expect("transport closes");
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    /// Waits until `length` bytes are queued on `socket`, a clone of a
    /// nonblocking reading socket, because a sender's `write_all` does not
    /// mean the receiver can already read every byte.
    async fn wait_until_queued(socket: &std::net::TcpStream, length: usize) {
        let mut queued = vec![0; length];
        loop {
            match socket.peek(&mut queued) {
                Ok(peeked) if peeked >= length => return,
                Ok(_) => {}
                Err(error) => assert_eq!(error.kind(), io::ErrorKind::WouldBlock, "{error}"),
            }
            tokio::task::yield_now().await;
        }
    }

    #[test]
    fn tcp_read_starts_at_allocation_size_and_grows_toward_maximum() {
        const ALLOCATION_SIZE: usize = 1_000;
        const MAXIMUM: usize = 8_000;
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let peer = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                peer.set_nodelay(true).unwrap();
                let (accepted, _) = listener.accept().await.unwrap();
                let (accepted, peer) = (accepted.into_std().unwrap(), peer.into_std().unwrap());
                let observer = accepted.try_clone().unwrap();
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let polls = Rc::new(RefCell::new(Vec::new()));
                        let transport = owned_from_stream(
                            &context,
                            ReadPollProbe {
                                stream: TcpStream::from_std(accepted).unwrap(),
                                polls: Rc::clone(&polls),
                            },
                            SocketAddress::new("127.0.0.1", 1000),
                            SocketAddress::new("127.0.0.1", 2000),
                            None,
                            ByteStreamLimits::new(64 * 1024, 1024, 8).unwrap(),
                        )
                        .unwrap();
                        let mut peer = TcpStream::from_std(peer).unwrap();
                        let read = || {
                            transport.read(
                                &context,
                                MAXIMUM,
                                ALLOCATION_SIZE,
                                Duration::from_secs(5),
                                CancellationToken::never(),
                            )
                        };

                        let mut idle = read();
                        assert!(poll_once(idle.as_mut()).is_pending());
                        assert_eq!(
                            polls.take(),
                            vec![ReadPoll {
                                offered: 1_000,
                                filled: None,
                            }],
                            "an idle read offers only allocation_size bytes",
                        );

                        let burst = pattern(5_000, 1);
                        peer.write_all(&burst).await.unwrap();
                        wait_until_queued(&observer, burst.len()).await;
                        let response = idle.await.unwrap();
                        assert_eq!(response.bytes_read(), burst.len());
                        assert!(read_bytes(response) == burst);
                        assert_eq!(
                            data_polls(polls.take(), ALLOCATION_SIZE),
                            vec![
                                (1_000, 1_000),
                                (1_000, 1_000),
                                (2_000, 2_000),
                                (4_000, 1_000)
                            ],
                            "each filled poll doubles the gathered capacity, so a burst \
                             between allocation_size and maximum takes one read",
                        );

                        let burst = pattern(11_000, 2);
                        peer.write_all(&burst).await.unwrap();
                        wait_until_queued(&observer, burst.len()).await;
                        let first = read().await.unwrap();
                        assert_eq!(first.bytes_read(), MAXIMUM);
                        assert_eq!(
                            data_polls(polls.take(), ALLOCATION_SIZE),
                            vec![
                                (1_000, 1_000),
                                (1_000, 1_000),
                                (2_000, 2_000),
                                (4_000, 4_000)
                            ],
                            "growth stops once the read holds maximum bytes",
                        );
                        let rest = read().await.unwrap();
                        assert_eq!(
                            data_polls(polls.take(), ALLOCATION_SIZE),
                            vec![(1_000, 1_000), (1_000, 1_000), (2_000, 1_000)],
                            "the next read starts again at allocation_size",
                        );
                        let mut received = read_bytes(first);
                        received.extend(read_bytes(rest));
                        assert!(received == burst);

                        transport.close(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("TCP read growth remains bounded")
                    .unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn tcp_read_spends_one_coop_budget_unit_and_still_batches() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut peer = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (mut accepted, _) = listener.accept().await.unwrap();
                let burst = pattern(5_000, 6);
                peer.write_all(&burst).await.unwrap();
                let mut queued = vec![0; burst.len()];
                while accepted.peek(&mut queued).await.unwrap() < burst.len() {
                    tokio::task::yield_now().await;
                }

                // Measure a fresh budget, then leave exactly one unit of the next.
                tokio::task::yield_now().await;
                let mut budget = 0;
                while coop::has_budget_remaining() {
                    coop::consume_budget().await;
                    budget += 1;
                }
                tokio::task::yield_now().await;
                for _ in 1..budget {
                    coop::consume_budget().await;
                }
                assert!(coop::has_budget_remaining());

                let mut read = OwnedRead::new(8_000);
                let eof =
                    poll_fn(|context| accepted.poll_read_owned(context, 8_000, 1_000, &mut read))
                        .await
                        .unwrap();
                assert!(!eof);
                assert!(
                    !coop::has_budget_remaining(),
                    "the read's first poll spends the last unit",
                );
                assert_eq!(
                    read.len(),
                    burst.len(),
                    "continuation polls spend no budget, so a readable burst of at \
                     most maximum bytes still comes back from one read",
                );
                let data = read.into_data().unwrap();
                let received: Vec<u8> = data
                    .segments()
                    .flat_map(|segment| segment.iter().copied())
                    .collect();
                assert!(received == burst);
            });
    }

    #[test]
    fn tcp_read_that_returns_after_a_pending_continuation_releases_its_waker() {
        /// Reads 1_000 queued bytes, so the socket is empty for the
        /// continuation that follows the filled first buffer.
        fn read_queued<S: TokioByteStream>(stream: &mut S, kind: &str) {
            let signal = Arc::new(WakeSignal::default());
            let waker = Waker::from(Arc::clone(&signal));
            let mut read = OwnedRead::new(8_000);
            let polled =
                stream.poll_read_owned(&mut Context::from_waker(&waker), 8_000, 1_000, &mut read);
            assert!(
                matches!(polled, Poll::Ready(Ok(false))),
                "{kind}: {polled:?}"
            );
            assert_eq!(read.len(), 1_000, "{kind}");
            drop(waker);
            assert_eq!(
                Arc::strong_count(&signal),
                1,
                "{kind}: the completed read left no clone of its waker behind",
            );
        }

        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let connected = || async {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let mut peer = TcpStream::connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    let (accepted, _) = listener.accept().await.unwrap();
                    peer.write_all(&pattern(1_000, 7)).await.unwrap();
                    let mut queued = [0; 1_000];
                    while accepted.peek(&mut queued).await.unwrap() < queued.len() {
                        tokio::task::yield_now().await;
                    }
                    (accepted, peer)
                };

                let (mut stream, _peer) = connected().await;
                read_queued(&mut stream, "TcpStream");
                let (stream, _peer) = connected().await;
                read_queued(&mut AcceptedTcpStream::new(stream), "AcceptedTcpStream");
            });
    }

    /// Leaves the current task with no Tokio cooperative budget.
    async fn exhaust_coop_budget() {
        for _ in 0..1_000 {
            if !coop::has_budget_remaining() {
                return;
            }
            coop::consume_budget().await;
        }
        panic!("Tokio's cooperative budget never ran out");
    }

    #[test]
    fn idle_tcp_read_ended_without_data_releases_its_waker() {
        #[derive(Clone, Copy, Debug)]
        enum Stream {
            Tokio,
            Accepted,
        }
        #[derive(Clone, Copy, Debug)]
        enum End {
            Drop,
            Cancel,
            Timeout,
        }

        for stream in [Stream::Tokio, Stream::Accepted] {
            for end in [End::Drop, End::Cancel, End::Timeout] {
                Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(LocalSet::new().run_until(async move {
                        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                        let peer = TcpStream::connect(listener.local_addr().unwrap())
                            .await
                            .unwrap();
                        let (accepted, _) = listener.accept().await.unwrap();
                        let accepted = accepted.into_std().unwrap();
                        let (worker, driver) = WorkerDriver::new(8).unwrap();
                        let call = worker
                            .call_local(move |context| async move {
                                let transport = match stream {
                                    Stream::Tokio => owned_from_stream(
                                        &context,
                                        TcpStream::from_std(accepted).unwrap(),
                                        SocketAddress::new("127.0.0.1", 1000),
                                        SocketAddress::new("127.0.0.1", 2000),
                                        None,
                                        limits(),
                                    ),
                                    Stream::Accepted => {
                                        TcpTransport::from_accepted(&context, accepted, limits())
                                    }
                                }
                                .unwrap();
                                let cancellation = CancellationSource::new();
                                let timeout = match end {
                                    End::Timeout => Duration::from_millis(10),
                                    End::Drop | End::Cancel => Duration::ZERO,
                                };
                                let signal = Arc::new(WakeSignal::default());
                                let waker = Waker::from(Arc::clone(&signal));
                                let mut read =
                                    transport.read(&context, 64, 7, timeout, cancellation.token());
                                assert!(
                                    read.as_mut()
                                        .poll(&mut Context::from_waker(&waker))
                                        .is_pending()
                                );
                                // A dropped or cancelled read ends in a task with no budget
                                // left; Tokio's timer cannot fire without budget.
                                let expected = match end {
                                    End::Drop => {
                                        exhaust_coop_budget().await;
                                        None
                                    }
                                    End::Cancel => {
                                        assert!(cancellation.request_cancellation());
                                        exhaust_coop_budget().await;
                                        Some(HttpErrorCode::CORO_CANCELLED)
                                    }
                                    End::Timeout => Some(HttpErrorCode::READ_TIMEOUT),
                                };
                                if let Some(expected) = expected {
                                    let result = loop {
                                        if let Poll::Ready(result) =
                                            read.as_mut().poll(&mut Context::from_waker(&waker))
                                        {
                                            break result;
                                        }
                                        assert!(
                                            matches!(end, End::Timeout),
                                            "{stream:?} {end:?}: a cancelled read ends at once",
                                        );
                                        signal.wait().await;
                                    };
                                    assert_eq!(
                                        result.unwrap_err().code(),
                                        expected,
                                        "{stream:?} {end:?}"
                                    );
                                }
                                drop(read);
                                // Runs the wakes Tokio deferred for the exhausted budget.
                                tokio::task::yield_now().await;
                                drop(waker);
                                assert_eq!(
                                    Arc::strong_count(&signal),
                                    1,
                                    "{stream:?} {end:?}: Tokio's reactor kept no clone of the \
                                     idle read's waker",
                                );
                                transport.close(&context).unwrap();
                            })
                            .unwrap();
                        let driver_task = tokio::task::spawn_local(driver);
                        time::timeout(Duration::from_secs(5), call)
                            .await
                            .expect("idle TCP read cleanup remains bounded")
                            .unwrap();
                        worker.begin_shutdown();
                        driver_task.await.unwrap();
                        drop(peer);
                    }));
            }
        }
    }

    /// Leaves the current task exactly one unit of a fresh Tokio budget.
    async fn leave_one_coop_budget_unit() {
        tokio::task::yield_now().await;
        let mut budget = 0;
        while coop::has_budget_remaining() {
            coop::consume_budget().await;
            budget += 1;
        }
        tokio::task::yield_now().await;
        for _ in 1..budget {
            coop::consume_budget().await;
        }
        assert!(coop::has_budget_remaining());
    }

    #[derive(Clone, Copy, Debug)]
    enum TcpReadType {
        Tokio,
        Accepted,
    }

    /// Dispatches to the read of the `TcpStream` or `AcceptedTcpStream` under
    /// test.
    enum TcpReadStream {
        Tokio(TcpStream),
        Accepted(AcceptedTcpStream),
    }

    impl TcpReadStream {
        fn new(kind: TcpReadType, stream: TcpStream) -> Self {
            match kind {
                TcpReadType::Tokio => Self::Tokio(stream),
                TcpReadType::Accepted => Self::Accepted(AcceptedTcpStream::new(stream)),
            }
        }

        fn poll_read_owned(
            &mut self,
            context: &mut Context<'_>,
            maximum: usize,
            allocation_size: usize,
            read: &mut OwnedRead,
        ) -> Poll<io::Result<bool>> {
            match self {
                Self::Tokio(stream) => {
                    stream.poll_read_owned(context, maximum, allocation_size, read)
                }
                Self::Accepted(stream) => {
                    stream.poll_read_owned(context, maximum, allocation_size, read)
                }
            }
        }

        fn poll_with(
            &mut self,
            waker: &Waker,
            maximum: usize,
            allocation_size: usize,
            read: &mut OwnedRead,
        ) -> Poll<io::Result<bool>> {
            self.poll_read_owned(
                &mut Context::from_waker(waker),
                maximum,
                allocation_size,
                read,
            )
        }

        async fn read(&mut self, maximum: usize, allocation_size: usize) -> (OwnedRead, bool) {
            let mut read = OwnedRead::new(maximum);
            let eof = time::timeout(
                Duration::from_secs(5),
                poll_fn(|context| {
                    self.poll_read_owned(context, maximum, allocation_size, &mut read)
                }),
            )
            .await
            .expect("a TCP read of queued bytes completes")
            .unwrap();
            (read, eof)
        }
    }

    /// An accepted socket read through one of the two types, its connected
    /// peer, and a nonblocking clone of the reading socket.
    struct TcpReadCase {
        stream: TcpReadStream,
        peer: TcpStream,
        observer: std::net::TcpStream,
    }

    /// Runs `test` on a fresh runtime for each type of Roxygen-owned TCP read.
    fn on_tcp_read_types<Work>(test: impl Fn(TcpReadCase, TcpReadType) -> Work)
    where
        Work: Future<Output = ()>,
    {
        for kind in [TcpReadType::Tokio, TcpReadType::Accepted] {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let peer = TcpStream::connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    peer.set_nodelay(true).unwrap();
                    let (accepted, _) = listener.accept().await.unwrap();
                    let accepted = accepted.into_std().unwrap();
                    let observer = accepted.try_clone().unwrap();
                    let case = TcpReadCase {
                        stream: TcpReadStream::new(kind, TcpStream::from_std(accepted).unwrap()),
                        peer,
                        observer,
                    };
                    test(case, kind).await;
                });
        }
    }

    fn owned_bytes(read: OwnedRead) -> Vec<u8> {
        read.into_data()
            .unwrap()
            .segments()
            .flat_map(|segment| segment.iter().copied())
            .collect()
    }

    #[test]
    fn idle_tcp_read_holds_no_buffer_until_readable() {
        on_tcp_read_types(|case, kind| async move {
            let TcpReadCase {
                mut stream,
                mut peer,
                observer,
            } = case;
            let reservations = tcp_first_reservations_for_test();
            let signal = Arc::new(WakeSignal::default());
            let waker = Waker::from(Arc::clone(&signal));
            let mut read = OwnedRead::new(8_000);
            assert!(
                stream
                    .poll_with(&waker, 8_000, 1_000, &mut read)
                    .is_pending(),
                "{kind:?}",
            );
            assert_eq!(
                read.held_capacity_for_test(),
                0,
                "{kind:?}: a read waiting on an idle socket holds no buffer",
            );
            assert_eq!(
                tcp_first_reservations_for_test(),
                reservations,
                "{kind:?}: the read reserves nothing before the socket is readable",
            );

            let burst = pattern(700, 3);
            peer.write_all(&burst).await.unwrap();
            time::timeout(Duration::from_secs(5), signal.wait())
                .await
                .unwrap_or_else(|_| panic!("{kind:?}: read readiness wakes the caller's waker"));
            wait_until_queued(&observer, burst.len()).await;
            let polled = stream.poll_with(&waker, 8_000, 1_000, &mut read);
            assert!(
                matches!(polled, Poll::Ready(Ok(false))),
                "{kind:?}: {polled:?}"
            );
            assert_eq!(
                tcp_first_reservations_for_test(),
                reservations + 1,
                "{kind:?}: the readable socket gets the read's one first-step reservation",
            );
            assert!(owned_bytes(read) == burst, "{kind:?}");

            // Linux reports a reset with no queued bytes once, then EOF.
            #[cfg(target_os = "linux")]
            {
                let mut read = OwnedRead::new(8_000);
                assert!(
                    stream
                        .poll_with(&waker, 8_000, 1_000, &mut read)
                        .is_pending(),
                    "{kind:?}",
                );
                #[expect(deprecated, reason = "Tokio's only linger-zero reset setter")]
                let linger = peer.set_linger(Some(Duration::ZERO));
                linger.unwrap();
                drop(peer);
                time::timeout(Duration::from_secs(5), signal.wait())
                    .await
                    .unwrap_or_else(|_| panic!("{kind:?}: the reset wakes the idle read"));
                let polled = stream.poll_with(&waker, 8_000, 1_000, &mut read);
                assert!(
                    matches!(
                        &polled,
                        Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::ConnectionReset
                    ),
                    "{kind:?}: the read's first step returns the reset: {polled:?}",
                );
                let (read, eof) = stream.read(8_000, 1_000).await;
                assert!(
                    eof && read.is_empty(),
                    "{kind:?}: the next read ends at EOF"
                );
            }
        });

        // Tokio's readiness poll fails only once its I/O driver has shut down.
        for kind in [TcpReadType::Tokio, TcpReadType::Accepted] {
            let runtime = Builder::new_current_thread().enable_all().build().unwrap();
            let (accepted, mut peer) = runtime.block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let peer = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                (listener.accept().await.unwrap().0, peer)
            });
            drop(runtime);
            let mut stream = TcpReadStream::new(kind, accepted);
            let reservations = tcp_first_reservations_for_test();
            let mut read = OwnedRead::new(8_000);
            let polled = stream.poll_with(Waker::noop(), 8_000, 1_000, &mut read);
            let mut byte = [0];
            let expected = Pin::new(&mut peer).poll_read(
                &mut Context::from_waker(Waker::noop()),
                &mut ReadBuf::new(&mut byte),
            );
            let (Poll::Ready(Err(error)), Poll::Ready(Err(expected))) = (&polled, &expected) else {
                panic!("{kind:?}: {polled:?}, Tokio's poll_read: {expected:?}");
            };
            assert_eq!(
                (error.kind(), error.to_string()),
                (expected.kind(), expected.to_string()),
                "{kind:?}: the read returns the readiness error Tokio's poll_read returns",
            );
            assert_eq!(
                tcp_first_reservations_for_test(),
                reservations,
                "{kind:?}: a failed readiness poll reserves nothing",
            );
        }
    }

    #[test]
    fn tcp_read_after_readiness_keeps_its_lengths_and_capacities() {
        const ALLOCATION_SIZE: usize = 1_000;
        const MAXIMUM: usize = 8_000;
        // (burst, returned segment lengths, returned backing capacity). On
        // Linux a filled first offer of 1_000 bytes is followed by one offer
        // of one byte more than the queued bytes, capped at MAXIMUM, or by
        // none when the queue is empty.
        #[cfg(target_os = "linux")]
        let cases: [(usize, &[usize], usize); 9] = [
            (1, &[1], 1_000),
            (999, &[999], 1_000),
            (1_000, &[1_000], 1_000),
            (1_001, &[1_000, 1], 1_002),
            (2_000, &[1_000, 1_000], 2_001),
            (2_001, &[1_000, 1_001], 2_002),
            (4_000, &[1_000, 3_000], 4_001),
            (4_001, &[1_000, 3_001], 4_002),
            (8_000, &[1_000, 7_000], 8_000),
        ];
        // Elsewhere, offers of 1_000, 1_000, 2_000 and 4_000 bytes, ending at
        // a short poll, a pending continuation whose empty buffer is freed, or
        // MAXIMUM.
        #[cfg(not(target_os = "linux"))]
        let cases: [(usize, &[usize], usize); 9] = [
            (1, &[1], 1_000),
            (999, &[999], 1_000),
            (1_000, &[1_000], 1_000),
            (1_001, &[1_000, 1], 2_000),
            (2_000, &[1_000, 1_000], 2_000),
            (2_001, &[1_000, 1_000, 1], 4_000),
            (4_000, &[1_000, 1_000, 2_000], 4_000),
            (4_001, &[1_000, 1_000, 2_000, 1], 8_000),
            (8_000, &[1_000, 1_000, 2_000, 4_000], 8_000),
        ];
        on_tcp_read_types(|case, kind| async move {
            let TcpReadCase {
                mut stream,
                mut peer,
                observer,
            } = case;
            for (seed, (length, lengths, capacity)) in (0u8..).zip(cases) {
                let burst = pattern(length, seed);
                peer.write_all(&burst).await.unwrap();
                wait_until_queued(&observer, length).await;
                let (read, eof) = stream.read(MAXIMUM, ALLOCATION_SIZE).await;
                assert!(!eof, "{kind:?} {length}");
                let data = read.into_data().unwrap();
                assert_eq!(
                    data.segments()
                        .map(|segment| segment.len())
                        .collect::<Vec<_>>(),
                    lengths,
                    "{kind:?}: a {length}-byte burst",
                );
                assert_eq!(
                    data.backing_capacity_upper_bound(),
                    Some(capacity),
                    "{kind:?}: a {length}-byte burst",
                );
                assert_eq!(
                    data.front().map(|segment| segment.as_ptr() as usize),
                    last_tcp_first_reservation_for_test(),
                    "{kind:?}: a {length}-byte burst's first buffer is the one the read \
                     offered to Tokio, not a staging copy",
                );
                let received: Vec<u8> = data
                    .segments()
                    .flat_map(|segment| segment.iter().copied())
                    .collect();
                assert!(received == burst, "{kind:?} {length}");
            }

            drop(peer);
            let (read, eof) = stream.read(MAXIMUM, ALLOCATION_SIZE).await;
            assert!(eof, "{kind:?}: the peer's FIN ends the next read");
            assert!(read.is_empty(), "{kind:?}");
        });
    }

    /// On Linux a 64 KiB burst takes the 4_000-byte first offer, one queue check and one offer of
    /// one byte more than the queued bytes, capped at the maximum, so two polls of the socket. At
    /// a 64 KiB maximum the second buffer is exactly as long as its bytes, and with room to spare
    /// it holds one byte more.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_64_kib_burst_takes_two_recvs() {
        on_tcp_read_types(|case, kind| async move {
            let TcpReadCase {
                mut stream,
                mut peer,
                observer,
            } = case;
            for (seed, (maximum, capacity)) in (0u8..).zip([(65_536, 65_536), (262_144, 65_537)]) {
                let burst = pattern(65_536, seed);
                peer.write_all(&burst).await.unwrap();
                wait_until_queued(&observer, burst.len()).await;
                let polls = read_polls_for_test();
                let queue_checks = tcp_queue_checks_for_test();
                let (read, eof) = stream.read(maximum, 4_000).await;
                assert!(!eof, "{kind:?} {maximum}");
                assert_eq!(
                    (
                        read_polls_for_test() - polls,
                        tcp_queue_checks_for_test() - queue_checks,
                    ),
                    (2, 1),
                    "{kind:?} {maximum}: polls and queue checks",
                );
                assert_eq!(
                    read.held_capacity_for_test(),
                    capacity,
                    "{kind:?} {maximum}"
                );
                let data = read.into_data().unwrap();
                assert_eq!(
                    data.segments()
                        .map(|segment| segment.len())
                        .collect::<Vec<_>>(),
                    [4_000, 61_536],
                    "{kind:?} {maximum}",
                );
                let received: Vec<u8> = data
                    .segments()
                    .flat_map(|segment| segment.iter().copied())
                    .collect();
                assert!(received == burst, "{kind:?} {maximum}");
            }
        });
    }

    /// On Linux a read of a queue longer than the maximum offers only the rest of the maximum
    /// after its first offer: an 11_000-byte burst read with a 1_000-byte allocation size and an
    /// 8_000-byte maximum comes back as 1_000 and 7_000 bytes, and the next read returns the other
    /// 3_000.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_queue_sized_offer_stops_at_the_maximum() {
        on_tcp_read_types(|case, kind| async move {
            let TcpReadCase {
                mut stream,
                mut peer,
                observer,
            } = case;
            let burst = pattern(11_000, 6);
            peer.write_all(&burst).await.unwrap();
            wait_until_queued(&observer, burst.len()).await;
            let mut received = Vec::new();
            for (lengths, capacity) in [(&[1_000, 7_000][..], 8_000), (&[1_000, 2_000], 3_001)] {
                let queue_checks = tcp_queue_checks_for_test();
                let (read, eof) = stream.read(8_000, 1_000).await;
                assert!(!eof, "{kind:?}");
                assert_eq!(tcp_queue_checks_for_test() - queue_checks, 1, "{kind:?}");
                assert_eq!(read.held_capacity_for_test(), capacity, "{kind:?}");
                let data = read.into_data().unwrap();
                assert_eq!(
                    data.segments()
                        .map(|segment| segment.len())
                        .collect::<Vec<_>>(),
                    lengths,
                    "{kind:?}",
                );
                received.extend(data.segments().flat_map(|segment| segment.iter().copied()));
            }
            assert!(received == burst, "{kind:?}");
        });
    }

    /// Waits until the peer's FIN or RST reaches `socket`, a clone of a reading socket.
    #[cfg(target_os = "linux")]
    fn wait_until_peer_closed(socket: &std::net::TcpStream) {
        use std::os::fd::AsRawFd;

        let mut socket = libc::pollfd {
            fd: socket.as_raw_fd(),
            events: libc::POLLRDHUP,
            revents: 0,
        };
        // SAFETY: `poll` reads and writes one `pollfd` at the pointer, `socket`, which is
        // initialized and outlives the call.
        let ready = unsafe { libc::poll(&mut socket, 1, 5000) };
        assert_eq!(ready, 1, "the peer's close reaches the socket");
    }

    /// On Linux a FIN directly behind a burst ends the next read, both when the burst exactly
    /// fills the first offer and the read ends at the empty queue, and when the read ends at a
    /// short second poll.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_fin_behind_a_burst_ends_the_next_read() {
        for length in [4_000, 10_000] {
            on_tcp_read_types(move |case, kind| async move {
                let TcpReadCase {
                    mut stream,
                    mut peer,
                    observer,
                } = case;
                let burst = pattern(length, 4);
                peer.write_all(&burst).await.unwrap();
                peer.shutdown().await.unwrap();
                wait_until_queued(&observer, length).await;
                wait_until_peer_closed(&observer);
                let (read, eof) = stream.read(65_536, 4_000).await;
                assert!(!eof, "{kind:?} {length}");
                assert!(owned_bytes(read) == burst, "{kind:?} {length}");
                let (read, eof) = stream.read(65_536, 4_000).await;
                assert!(eof, "{kind:?} {length}: the FIN ends the next read");
                assert!(read.is_empty(), "{kind:?} {length}");
            });
        }
    }

    /// An adopted stream does not report its receive queue, even over a TCP socket, so its
    /// continuations keep doubling: a 5_000-byte burst read with a 1_000-byte allocation size
    /// comes back as 1_000, 1_000, 2_000 and 1_000 bytes.
    #[test]
    fn adopted_streams_keep_doubling() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut peer = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                peer.set_nodelay(true).unwrap();
                let (accepted, _) = listener.accept().await.unwrap();
                let accepted = accepted.into_std().unwrap();
                let observer = accepted.try_clone().unwrap();
                let mut stream = AdoptedStream::new(TcpStream::from_std(accepted).unwrap());
                let burst = pattern(5_000, 3);
                peer.write_all(&burst).await.unwrap();
                wait_until_queued(&observer, burst.len()).await;
                let queue_checks = tcp_queue_checks_for_test();
                let mut read = OwnedRead::new(8_000);
                let eof = time::timeout(
                    Duration::from_secs(5),
                    poll_fn(|context| stream.poll_read_owned(context, 8_000, 1_000, &mut read)),
                )
                .await
                .expect("an adopted read of queued bytes completes")
                .unwrap();
                assert!(!eof);
                assert_eq!(tcp_queue_checks_for_test(), queue_checks);
                let data = read.into_data().unwrap();
                assert_eq!(
                    data.segments()
                        .map(|segment| segment.len())
                        .collect::<Vec<_>>(),
                    [1_000, 1_000, 2_000, 1_000],
                );
                let received: Vec<u8> = data
                    .segments()
                    .flat_map(|segment| segment.iter().copied())
                    .collect();
                assert!(received == burst);
            });
    }

    /// A stream that reports its receive queue. Each poll first queues the next of `arrivals`, as
    /// bytes that arrive during that poll.
    struct QueueReportingStream {
        queued: Vec<u8>,
        arrivals: VecDeque<Vec<u8>>,
        offers: Vec<usize>,
    }

    impl AsyncRead for QueueReportingStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let stream = &mut *self;
            stream.offers.push(buffer.remaining());
            if let Some(arrival) = stream.arrivals.pop_front() {
                stream.queued.extend(arrival);
            }
            if stream.queued.is_empty() {
                return Poll::Pending;
            }
            let length = buffer.remaining().min(stream.queued.len());
            buffer.put_slice(&stream.queued[..length]);
            stream.queued.drain(..length);
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for QueueReportingStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buffer.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl TokioByteStream for QueueReportingStream {
        fn prepare_reset(&self) {}

        fn try_queued_read_bytes(&self) -> Option<usize> {
            Some(self.queued.len())
        }
    }

    /// A read of a stream that reports its receive queue makes at most one continuation, offered
    /// one byte more than the queued bytes. When bytes that arrive during that continuation fill
    /// it, the read still ends there and leaves the rest for the next read, so a peer that keeps
    /// sending small segments cannot hold one read in a loop of tiny polls.
    #[test]
    fn bytes_that_arrive_during_a_sized_continuation_are_left_for_the_next_read() {
        let first = pattern(5_000, 1);
        let arrival = pattern(100, 2);
        let mut stream = QueueReportingStream {
            queued: first.clone(),
            arrivals: VecDeque::from([Vec::new(), arrival.clone()]),
            offers: Vec::new(),
        };
        let mut read = OwnedRead::new(65_536);
        let polled = stream.poll_read_owned(
            &mut Context::from_waker(Waker::noop()),
            65_536,
            1_000,
            &mut read,
        );
        assert!(matches!(polled, Poll::Ready(Ok(false))), "{polled:?}");
        assert_eq!(
            stream.offers,
            [1_000, 4_001],
            "the first offer, then one byte more than the queued bytes",
        );
        assert_eq!(read.held_capacity_for_test(), 5_001);
        assert!(owned_bytes(read) == [&first[..], &arrival[..1]].concat());
        assert!(
            stream.queued == arrival[1..],
            "the rest of the bytes that arrived during the continuation stay queued",
        );

        let mut read = OwnedRead::new(65_536);
        let polled = stream.poll_read_owned(
            &mut Context::from_waker(Waker::noop()),
            65_536,
            1_000,
            &mut read,
        );
        assert!(matches!(polled, Poll::Ready(Ok(false))), "{polled:?}");
        assert!(
            owned_bytes(read) == arrival[1..],
            "the next read returns them"
        );
    }

    #[test]
    fn tcp_read_that_finds_no_data_after_readiness_releases_its_reservation() {
        on_tcp_read_types(|case, kind| async move {
            let TcpReadCase {
                mut stream,
                mut peer,
                mut observer,
            } = case;
            peer.write_all(&pattern(2_000, 4)).await.unwrap();
            wait_until_queued(&observer, 2_000).await;
            let (first, _) = stream.read(1_000, 1_000).await;
            assert_eq!(
                first.len(),
                1_000,
                "{kind:?}: the read stops at its maximum without a short read, so \
                 Tokio keeps the socket's read readiness",
            );
            let mut drained = [0; 1_000];
            observer.read_exact(&mut drained).unwrap();

            let reservations = tcp_first_reservations_for_test();
            let signal = Arc::new(WakeSignal::default());
            let waker = Waker::from(Arc::clone(&signal));
            let mut read = OwnedRead::new(8_000);
            assert!(
                stream
                    .poll_with(&waker, 8_000, 1_000, &mut read)
                    .is_pending(),
                "{kind:?}",
            );
            assert_eq!(
                tcp_first_reservations_for_test(),
                reservations + 1,
                "{kind:?}: the cached readiness lets the read reserve and poll the socket",
            );
            assert_eq!(
                read.held_capacity_for_test(),
                0,
                "{kind:?}: a read that finds no data releases its reservation",
            );

            let burst = pattern(300, 5);
            peer.write_all(&burst).await.unwrap();
            time::timeout(Duration::from_secs(5), signal.wait())
                .await
                .unwrap_or_else(|_| panic!("{kind:?}: new data wakes the pending read"));
            wait_until_queued(&observer, burst.len()).await;
            let polled = stream.poll_with(&waker, 8_000, 1_000, &mut read);
            assert!(
                matches!(polled, Poll::Ready(Ok(false))),
                "{kind:?}: {polled:?}"
            );
            assert!(owned_bytes(read) == burst, "{kind:?}");
        });
    }

    /// Tokio clears read readiness after a short read only on its epoll and
    /// kqueue selectors (`PollEvented::poll_read`).
    #[cfg(target_os = "linux")]
    #[test]
    fn idle_tcp_read_after_a_short_read_reserves_nothing_and_spends_no_budget() {
        on_tcp_read_types(|case, kind| async move {
            let TcpReadCase {
                mut stream,
                mut peer,
                observer,
            } = case;
            let burst = pattern(600, 6);
            peer.write_all(&burst).await.unwrap();
            wait_until_queued(&observer, burst.len()).await;
            let (short, eof) = stream.read(8_000, 1_000).await;
            assert!(!eof, "{kind:?}");
            assert_eq!(
                short.len(),
                600,
                "{kind:?}: 600 bytes do not fill the 1_000-byte offer",
            );

            leave_one_coop_budget_unit().await;
            let reservations = tcp_first_reservations_for_test();
            let signal = Arc::new(WakeSignal::default());
            let waker = Waker::from(Arc::clone(&signal));
            let mut read = OwnedRead::new(8_000);
            assert!(
                stream
                    .poll_with(&waker, 8_000, 1_000, &mut read)
                    .is_pending(),
                "{kind:?}",
            );
            assert_eq!(
                tcp_first_reservations_for_test(),
                reservations,
                "{kind:?}: Tokio cleared its read readiness after the short read, so \
                 the idle read reserves nothing",
            );
            assert_eq!(read.held_capacity_for_test(), 0, "{kind:?}");
            assert!(
                coop::has_budget_remaining(),
                "{kind:?}: the idle read leaves the task's last budget unit",
            );

            let next = pattern(200, 7);
            peer.write_all(&next).await.unwrap();
            time::timeout(Duration::from_secs(5), signal.wait())
                .await
                .unwrap_or_else(|_| panic!("{kind:?}: new data wakes the idle read"));
            wait_until_queued(&observer, next.len()).await;
            let polled = stream.poll_with(&waker, 8_000, 1_000, &mut read);
            assert!(
                matches!(polled, Poll::Ready(Ok(false))),
                "{kind:?}: {polled:?}"
            );
            assert!(owned_bytes(read) == next, "{kind:?}");
        });
    }

    #[test]
    fn tcp_read_without_budget_yields_before_reserving() {
        on_tcp_read_types(|case, kind| async move {
            let TcpReadCase {
                mut stream,
                mut peer,
                observer,
            } = case;
            exhaust_coop_budget().await;
            let signal = Arc::new(WakeSignal::default());
            let waker = Waker::from(Arc::clone(&signal));
            let mut read = OwnedRead::new(8_000);
            assert!(
                stream
                    .poll_with(&waker, 8_000, 1_000, &mut read)
                    .is_pending(),
                "{kind:?}",
            );
            tokio::task::yield_now().await;
            assert!(
                signal.take(),
                "{kind:?}: Tokio wakes a read refused for budget on an idle socket once the \
                 task yields",
            );
            drop(waker);
            assert_eq!(
                Arc::strong_count(&signal),
                1,
                "{kind:?}: the refused idle read left no waker in Tokio's reactor",
            );

            let queued = pattern(6_000, 8);
            peer.write_all(&queued).await.unwrap();
            wait_until_queued(&observer, queued.len()).await;
            let (first, _) = stream.read(1_000, 1_000).await;
            assert_eq!(
                first.len(),
                1_000,
                "{kind:?}: the read stops at its maximum without a short read, so \
                 Tokio keeps the socket's read readiness",
            );
            let burst = queued[1_000..].to_vec();

            exhaust_coop_budget().await;
            let reservations = tcp_first_reservations_for_test();
            let signal = Arc::new(WakeSignal::default());
            let waker = Waker::from(Arc::clone(&signal));
            let mut read = OwnedRead::new(8_000);
            assert!(
                stream
                    .poll_with(&waker, 8_000, 1_000, &mut read)
                    .is_pending(),
                "{kind:?}",
            );
            assert_eq!(
                tcp_first_reservations_for_test(),
                reservations,
                "{kind:?}: a read refused for budget reserves nothing",
            );
            assert_eq!(read.held_capacity_for_test(), 0, "{kind:?}");
            assert!(read.is_empty(), "{kind:?}");
            let mut queued = vec![0; burst.len()];
            assert_eq!(
                observer.peek(&mut queued).unwrap(),
                burst.len(),
                "{kind:?}: the refused read reads no byte",
            );
            tokio::task::yield_now().await;
            assert!(
                signal.take(),
                "{kind:?}: Tokio wakes the refused read once the task yields",
            );

            leave_one_coop_budget_unit().await;
            let polled = stream.poll_with(&waker, 8_000, 1_000, &mut read);
            assert!(
                matches!(polled, Poll::Ready(Ok(false))),
                "{kind:?}: {polled:?}"
            );
            assert!(
                !coop::has_budget_remaining(),
                "{kind:?}: the read's first step spends the last budget unit",
            );
            assert_eq!(
                read.len(),
                burst.len(),
                "{kind:?}: continuation polls spend no budget, so the whole burst \
                 above allocation_size comes back",
            );
            assert!(owned_bytes(read) == burst, "{kind:?}");
        });
    }

    /// Adopting an accepted stream with its peer's address reports that address as given, and
    /// reads the local address from the socket.
    #[test]
    fn tcp_from_accepted_parts_reports_the_given_peer() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (accepted, _) = listener.accept().unwrap();
        accepted.set_nonblocking(true).unwrap();
        let local = accepted.local_addr().unwrap();
        let given_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7)), 4_242);
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let transport = TcpTransport::from_accepted_parts(
                            &context,
                            accepted,
                            given_peer,
                            limits(),
                        )
                        .unwrap();
                        assert_eq!(
                            transport.peer_address(&context).unwrap(),
                            SocketAddress::new("192.0.2.7", 4_242),
                        );
                        assert_eq!(transport.local_address(&context).unwrap(), address(local));
                        transport.close(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("adoption completes")
                    .unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
        drop(client);
    }

    /// A TLS accept of a stream with its peer's address reports that address as given, and does
    /// not set the socket's mode or read its peer address. `TlsTransport::accept` does both.
    #[test]
    fn tls_accept_parts_reports_the_given_peer() {
        let given_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7)), 4_242);
        assert_eq!(
            accept_tls_once(Some(given_peer)),
            (SocketAddress::new("192.0.2.7", 4_242), 0),
            "the reported peer and the accepted-stream preparations",
        );
        let (peer, prepares) = accept_tls_once(None);
        assert_eq!(peer.host(), b"127.0.0.1");
        assert_eq!(prepares, 1);
    }

    /// Accepts one loopback TLS connection with `TlsTransport::accept_parts` and `peer`, or with
    /// `TlsTransport::accept` when `peer` is `None`. Returns the peer address that the accepted
    /// transport reports and the accepted-stream preparations that the accept made.
    fn accept_tls_once(peer: Option<SocketAddr>) -> (SocketAddress, usize) {
        let (certificate, server_config) = tls_fixture();
        let options = TlsServerOptions::from_rustls_config(Arc::unwrap_or_clone(server_config));
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from(certificate)).unwrap();
        let client_config =
            ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let stream = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (accepted, _) = listener.accept().await.unwrap();
                let accepted = accepted.into_std().unwrap();
                let client = tokio::task::spawn_local(async move {
                    let mut tls = TlsConnector::from(Arc::new(client_config))
                        .connect(ServerName::try_from("localhost").unwrap(), stream)
                        .await
                        .unwrap();
                    let _ = tls.read_to_end(&mut Vec::new()).await;
                });
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let before = accepted_stream_prepares_for_test();
                        let accept = match peer {
                            Some(peer) => TlsTransport::accept_parts(
                                &context,
                                accepted,
                                peer,
                                options,
                                limits(),
                                Duration::from_secs(5),
                                CancellationToken::never(),
                            ),
                            None => TlsTransport::accept(
                                &context,
                                accepted,
                                options,
                                limits(),
                                Duration::from_secs(5),
                                CancellationToken::never(),
                            ),
                        };
                        let transport = accept.await.unwrap();
                        let prepares = accepted_stream_prepares_for_test() - before;
                        let peer = transport.peer_address(&context).unwrap();
                        transport.close(&context).unwrap();
                        (peer, prepares)
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                let accepted = time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("the TLS accept completes")
                    .unwrap();
                time::timeout(Duration::from_secs(5), client)
                    .await
                    .expect("the TLS client reads to the close")
                    .unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
                accepted
            }))
    }

    /// A TLS accept with its peer's address, of a stream that the client reset after the accept,
    /// fails in the handshake's first read with the reset, as a reset during the handshake does.
    /// `TlsTransport::accept` fails before the handshake, reading the reset socket's peer address.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_tls_accept_parts_of_a_reset_stream_fails_in_its_handshake_read() {
        let given_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7)), 4_242);
        assert_eq!(
            accept_reset_tls_once(Some(given_peer)),
            (
                HttpErrorCode::TRANSPORT_READ_ERROR,
                io::ErrorKind::ConnectionReset,
                TlsHandshakeFailureKind::Io,
            ),
            "the error code, its I/O cause and the failure kind",
        );
        assert_eq!(
            accept_reset_tls_once(None),
            (
                HttpErrorCode::CONNECT_ERROR,
                io::ErrorKind::NotConnected,
                TlsHandshakeFailureKind::Io,
            ),
        );
    }

    /// Accepts one loopback TCP connection, resets it from the client, then runs a TLS accept of
    /// it with `TlsTransport::accept_parts` and `peer`, or with `TlsTransport::accept` when `peer`
    /// is `None`. Returns the failed accept's error code, the kind of its I/O cause and its
    /// handshake failure kind.
    #[cfg(target_os = "linux")]
    fn accept_reset_tls_once(
        peer: Option<SocketAddr>,
    ) -> (HttpErrorCode, io::ErrorKind, TlsHandshakeFailureKind) {
        let (_, server_config) = tls_fixture();
        let options = TlsServerOptions::from_rustls_config(Arc::unwrap_or_clone(server_config));
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let client = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (accepted, _) = listener.accept().await.unwrap();
                let accepted = accepted.into_std().unwrap();
                let observer = accepted.try_clone().unwrap();
                #[expect(deprecated, reason = "Tokio's only linger-zero reset setter")]
                let linger = client.set_linger(Some(Duration::ZERO));
                linger.unwrap();
                drop(client);
                TcpStream::from_std(observer)
                    .unwrap()
                    .ready(Interest::ERROR)
                    .await
                    .unwrap();
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let accept = match peer {
                            Some(peer) => TlsTransport::accept_parts(
                                &context,
                                accepted,
                                peer,
                                options,
                                limits(),
                                Duration::from_secs(5),
                                CancellationToken::never(),
                            ),
                            None => TlsTransport::accept(
                                &context,
                                accepted,
                                options,
                                limits(),
                                Duration::from_secs(5),
                                CancellationToken::never(),
                            ),
                        };
                        let Err(error) = accept.await else {
                            panic!("the TLS accept of a reset stream succeeded");
                        };
                        let cause = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
                        (
                            error.code(),
                            cause.kind(),
                            tls_handshake_failure_kind(&error),
                        )
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                let failed = time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("the TLS accept of a reset stream completes")
                    .unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
                failed
            }))
    }

    /// Checks the socket behavior that deferred read errors rely on: Linux
    /// returns the bytes queued before a reset, then reports the reset once,
    /// then EOF.
    #[cfg(target_os = "linux")]
    #[test]
    fn tcp_reset_after_a_filled_buffer_fails_the_next_read_once() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let peer = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (accepted, _) = listener.accept().await.unwrap();
                let accepted = accepted.into_std().unwrap();
                let observer = accepted.try_clone().unwrap();
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let transport = TcpTransport::from_accepted(
                            &context,
                            accepted,
                            ByteStreamLimits::new(8_000, 1024, 8).unwrap(),
                        )
                        .unwrap();
                        let burst = pattern(1_000, 9);
                        let mut peer = peer;
                        peer.write_all(&burst).await.unwrap();
                        #[expect(deprecated, reason = "Tokio's only linger-zero reset setter")]
                        let linger = peer.set_linger(Some(Duration::ZERO));
                        linger.unwrap();
                        drop(peer);
                        TcpStream::from_std(observer)
                            .unwrap()
                            .ready(Interest::ERROR)
                            .await
                            .unwrap();
                        let read = || {
                            transport.read(
                                &context,
                                8_000,
                                1_000,
                                Duration::from_secs(5),
                                CancellationToken::never(),
                            )
                        };

                        let first = read().await.unwrap();
                        assert!(!first.is_eof());
                        assert!(
                            read_bytes(first) == burst,
                            "the bytes queued before the reset come first, although the \
                             poll after them failed",
                        );
                        let error = read().await.unwrap_err();
                        assert_eq!(error.code(), HttpErrorCode::TRANSPORT_READ_ERROR);
                        let cause = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
                        assert_eq!(cause.kind(), io::ErrorKind::ConnectionReset);
                        assert!(
                            read().await.unwrap().is_eof(),
                            "the socket reports the reset only once",
                        );
                        transport.close_with_reset(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("reads after a TCP reset remain bounded")
                    .unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    /// More bytes than the peer's 4096-byte receive buffer holds, which the
    /// accepted stream's large send buffer takes in one write.
    #[cfg(target_os = "linux")]
    const UNRECEIVED_BURST: usize = 48 * 1024;

    /// Writes `UNRECEIVED_BURST` bytes on an accepted stream whose peer does not
    /// read until `close_with_reset` has closed it. Returns how many bytes the
    /// peer then read and whether the connection ended with a reset.
    #[cfg(target_os = "linux")]
    fn reset_with_bytes_in_flight(non_abortive: bool) -> (usize, bool) {
        let _spawn = crate::TEST_PROCESS_SPAWN_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpSocket::new_v4().unwrap();
                // Accepted sockets inherit the listener's send buffer.
                listener.set_send_buffer_size(256 * 1024).unwrap();
                listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                let listener = listener.listen(8).unwrap();
                let peer = TcpSocket::new_v4().unwrap();
                peer.set_recv_buffer_size(4096).unwrap();
                let mut peer = peer.connect(listener.local_addr().unwrap()).await.unwrap();
                let (accepted, _) = listener.accept().await.unwrap();
                let accepted = accepted.into_std().unwrap();
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let transport = TcpTransport::from_accepted(
                            &context,
                            accepted,
                            ByteStreamLimits::new(8_000, UNRECEIVED_BURST, 8).unwrap(),
                        )
                        .unwrap();
                        if non_abortive {
                            transport.enable_non_abortive_close(&context).unwrap();
                        }
                        transport
                            .write(
                                &context,
                                BufQueue::from_vec(vec![b'x'; UNRECEIVED_BURST], UNRECEIVED_BURST)
                                    .unwrap(),
                                Duration::from_secs(5),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        transport.close_with_reset(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("the write and the reset finish")
                    .unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
                let mut received = 0;
                loop {
                    let mut chunk = [0; 4096];
                    let read = time::timeout(Duration::from_secs(5), peer.read(&mut chunk))
                        .await
                        .expect("the connection ends");
                    match read {
                        Ok(0) => return (received, false),
                        Ok(read) => received += read,
                        Err(error) => {
                            assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
                            return (received, true);
                        }
                    }
                }
            }))
    }

    /// Checks the default: the linger-zero close discards the bytes still in the
    /// send buffer and resets the peer.
    #[cfg(target_os = "linux")]
    #[test]
    fn tcp_reset_discards_bytes_the_peer_has_not_received() {
        let (received, reset) = reset_with_bytes_in_flight(false);
        assert!(reset, "the abortive close resets the peer");
        assert!(
            received < UNRECEIVED_BURST,
            "the bytes left in the send buffer are discarded: {received} arrived"
        );
    }

    /// With `enable_non_abortive_close`, a reset closes the socket as dropping a
    /// Tokio stream does: the kernel still sends every written byte, then FIN.
    #[cfg(target_os = "linux")]
    #[test]
    fn tcp_reset_with_non_abortive_close_sends_written_bytes_then_fin() {
        assert_eq!(
            reset_with_bytes_in_flight(true),
            (UNRECEIVED_BURST, false),
            "every written byte arrives, then EOF"
        );
    }

    /// Reads until EOF, checking each read's bound, and returns the bytes and
    /// the size of every read.
    async fn read_to_eof(
        context: &roxygen_runtime::worker::WorkerContext,
        transport: &dyn ByteStreamTransport,
        maximum: usize,
        allocation_size: usize,
    ) -> (Vec<u8>, Vec<usize>) {
        let mut received = Vec::new();
        let mut sizes = Vec::new();
        loop {
            let read = transport
                .read(
                    context,
                    maximum,
                    allocation_size,
                    Duration::from_secs(5),
                    CancellationToken::never(),
                )
                .await
                .unwrap();
            if read.is_eof() {
                assert_eq!(read.bytes_read(), 0, "EOF follows the last bytes");
                return (received, sizes);
            }
            assert!((1..=maximum).contains(&read.bytes_read()));
            sizes.push(read.bytes_read());
            received.extend(read_bytes(read));
        }
    }

    #[test]
    fn allocation_sized_reads_preserve_bytes_and_eof() {
        // With a 7-byte allocation size and a 64-byte maximum, a 7-byte payload
        // fills the first buffer and its EOF ends the next poll. 64 bytes fill a
        // whole read, and 1_000 bytes take many reads.
        for (length, expected_sizes) in [
            (7, vec![7]),
            (64, vec![64]),
            (1_000, [vec![64; 15], vec![40]].concat()),
        ] {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let mut peer = TcpStream::connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    let (accepted, _) = listener.accept().await.unwrap();
                    let payload = pattern(length, 3);
                    peer.write_all(&payload).await.unwrap();
                    peer.shutdown().await.unwrap();
                    let mut queued = vec![0; length];
                    while accepted.peek(&mut queued).await.unwrap() < length {
                        tokio::task::yield_now().await;
                    }
                    let accepted = accepted.into_std().unwrap();
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport =
                                TcpTransport::from_accepted(&context, accepted, limits()).unwrap();
                            let (received, sizes) = read_to_eof(&context, &transport, 64, 7).await;
                            assert!(received == payload, "{length}-byte payload");
                            assert_eq!(sizes, expected_sizes, "{length}-byte payload");
                            transport.close(&context).unwrap();
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(5), call)
                        .await
                        .expect("TCP reads to EOF remain bounded")
                        .unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                    drop(peer);
                }));
        }
    }

    #[test]
    fn tls_allocation_sized_reads_preserve_bytes_and_eof() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (certificate, server_config) = tls_fixture();
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let acceptor = TlsAcceptor::from(server_config);
                let payload = pattern(5_000, 5);
                let sent = payload.clone();
                let server = tokio::task::spawn_local(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut stream = acceptor.accept(stream).await.unwrap();
                    for chunk in sent.chunks(1_500) {
                        stream.write_all(chunk).await.unwrap();
                        stream.flush().await.unwrap();
                    }
                    stream.shutdown().await.unwrap();
                    let mut eof = [0; 1];
                    let _ = stream.read(&mut eof).await;
                });
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let mut options = TlsClientOptions::new("localhost");
                        options.add_root_certificate(certificate);
                        let transport = TlsTransport::connect(
                            &context,
                            address(destination),
                            options,
                            limits(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                        let (received, _) = read_to_eof(&context, &transport, 64, 7).await;
                        assert!(received == payload);
                        transport.close(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("TLS reads to EOF remain bounded")
                    .unwrap();
                worker.begin_shutdown();
                time::timeout(Duration::from_secs(5), driver_task)
                    .await
                    .expect("worker shutdown remains bounded")
                    .unwrap();
                time::timeout(Duration::from_secs(5), server)
                    .await
                    .expect("TLS peer remains bounded")
                    .unwrap();
            }));
    }

    /// A TLS graceful close writes its close_notify on the close drain. The peer reads the
    /// close_notify, then the FIN.
    #[test]
    fn tls_close_with_pending_close_notify_uses_the_drain() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (certificate, server_config) = tls_fixture();
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let acceptor = TlsAcceptor::from(server_config);
                let server = tokio::task::spawn_local(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut stream = acceptor.accept(stream).await.unwrap();
                    let mut received = Vec::new();
                    stream.read_to_end(&mut received).await.unwrap();
                    assert_eq!(received, b"done");
                    assert_eq!(stream.get_mut().0.read(&mut [0; 1]).await.unwrap(), 0);
                });
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let mut options = TlsClientOptions::new("localhost");
                        options.add_root_certificate(certificate);
                        let transport = TlsTransport::connect(
                            &context,
                            address(destination),
                            options,
                            limits(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                        transport
                            .write(
                                &context,
                                queue(&[b"done"]),
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        let receipt = transport.retirement().unwrap();
                        let activations = close_drain_activations_for_test();
                        transport.close(&context).unwrap();
                        assert_eq!(close_drain_activations_for_test(), activations + 1);
                        drop(transport);
                        assert_eq!(receipt.wait_retired().await, Ok(()));
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("TLS close remains bounded")
                    .unwrap();
                time::timeout(Duration::from_secs(5), server)
                    .await
                    .expect("TLS peer remains bounded")
                    .unwrap();
                worker.begin_shutdown();
                time::timeout(Duration::from_secs(5), driver_task)
                    .await
                    .expect("worker shutdown remains bounded")
                    .unwrap();
            }));
    }

    /// A TLS read returns each record's plaintext copy as one segment, in the queue the backend
    /// built, however small its allocation size. One 12_000-byte record comes back as one
    /// 12_000-byte segment backed by exactly those bytes.
    #[test]
    fn a_tls_read_returns_its_plaintext_as_one_segment() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (certificate, server_config) = tls_fixture();
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let acceptor = TlsAcceptor::from(server_config);
                let payload = pattern(12_000, 6);
                let sent = payload.clone();
                let server = tokio::task::spawn_local(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut stream = acceptor.accept(stream).await.unwrap();
                    stream.write_all(&sent).await.unwrap();
                    stream.flush().await.unwrap();
                    stream.shutdown().await.unwrap();
                    let mut eof = [0; 1];
                    let _ = stream.read(&mut eof).await;
                });
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let mut options = TlsClientOptions::new("localhost");
                        options.add_root_certificate(certificate);
                        let transport = TlsTransport::connect(
                            &context,
                            address(destination),
                            options,
                            ByteStreamLimits::new(65_536, 1024, 8).unwrap(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                        let rebuilds = read_queue_rebuilds_for_test();
                        let mut reads = Vec::new();
                        let mut received = Vec::new();
                        loop {
                            let read = transport
                                .read(
                                    &context,
                                    65_536,
                                    1_000,
                                    Duration::from_secs(5),
                                    CancellationToken::never(),
                                )
                                .await
                                .unwrap();
                            if read.is_eof() {
                                break;
                            }
                            reads.push((
                                read.bytes_read(),
                                read.data().segment_count(),
                                read.data().backing_capacity_upper_bound(),
                            ));
                            received.extend(read_bytes(read));
                        }
                        assert_eq!(reads, [(12_000, 1, Some(12_000))]);
                        assert_eq!(read_queue_rebuilds_for_test(), rebuilds);
                        assert!(received == payload);
                        transport.close(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("TLS reads to EOF remain bounded")
                    .unwrap();
                worker.begin_shutdown();
                time::timeout(Duration::from_secs(5), driver_task)
                    .await
                    .expect("worker shutdown remains bounded")
                    .unwrap();
                time::timeout(Duration::from_secs(5), server)
                    .await
                    .expect("TLS peer remains bounded")
                    .unwrap();
            }));
    }

    #[test]
    fn owned_chain_reaches_tcp_writer() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(|context| async move {
                        let write_pointers = Rc::new(RefCell::new(Vec::new()));
                        let stream = BackingProbeStream {
                            read_payload: Box::default(),
                            read_offset: 0,
                            read_allocations: Rc::new(RefCell::new(Vec::new())),
                            write_pointers: Rc::clone(&write_pointers),
                        };
                        let transport = owned_from_stream(
                            &context,
                            stream,
                            SocketAddress::new("127.0.0.1", 1000),
                            SocketAddress::new("127.0.0.1", 2000),
                            None,
                            limits(),
                        )
                        .expect("probe transport is adopted");
                        let first = vec![b'a'; 8];
                        let second = vec![b'b'; 5];
                        let expected = vec![first.as_ptr() as usize, second.as_ptr() as usize];
                        let mut data = BufQueue::new(first.len() + second.len());
                        data.push_bytes(first.into())
                            .expect("first owned segment fits the write bound");
                        data.push_bytes(second.into())
                            .expect("second owned segment fits the write bound");

                        let written = transport
                            .write(&context, data, Duration::ZERO, CancellationToken::never())
                            .await
                            .expect("probe write succeeds");
                        assert_eq!(written.bytes_written, 13);
                        assert_eq!(*write_pointers.borrow(), vec![expected]);

                        transport.close(&context).expect("transport closes");
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn tcp_loopback_preserves_byte_stream_contract() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let server = tokio::task::spawn_local(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = [0; 6];
                    stream.read_exact(&mut request).await.unwrap();
                    assert_eq!(&request, b"abcdef");
                    stream.write_all(b"reply").await.unwrap();
                    let mut eof = [0; 1];
                    assert_eq!(stream.read(&mut eof).await.unwrap(), 0);
                    stream.write_all(b"tail").await.unwrap();
                    stream.shutdown().await.unwrap();

                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut byte = [0; 1];
                    stream.read_exact(&mut byte).await.unwrap();
                    assert_eq!(byte, *b"x");
                    let error = stream
                        .read(&mut byte)
                        .await
                        .expect_err("reset close must be abortive");
                    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
                });

                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let transport = TcpTransport::connect(
                            &context,
                            address(destination),
                            limits(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                        transport.enable_zero_copy(&context, 32_768).unwrap();
                        assert_eq!(
                            transport.byte_event_capability(&context).unwrap(),
                            ByteEventCapability::Unsupported,
                        );
                        let unsupported_events = Rc::new(TransportEventLog::default());
                        assert!(
                            transport
                                .register_byte_event(
                                    &context,
                                    HttpByteEventRegistration::new(
                                        None,
                                        ByteEventType::NicTx.bit()
                                            | ByteEventType::CumulativeAck.bit(),
                                        &unsupported_events,
                                    ),
                                )
                                .is_err()
                        );
                        assert!(unsupported_events.fired.borrow().is_empty());
                        assert_eq!(
                            unsupported_events
                                .cancelled
                                .borrow()
                                .iter()
                                .map(|(event, code)| (event.event_type, *code))
                                .collect::<Vec<_>>(),
                            vec![
                                (
                                    ByteEventType::NicTx,
                                    HttpErrorCode::INVALID_STATE_TRANSITION,
                                ),
                                (
                                    ByteEventType::CumulativeAck,
                                    HttpErrorCode::INVALID_STATE_TRANSITION,
                                ),
                            ],
                        );
                        assert_eq!(
                            transport.peer_address(&context).unwrap().port(),
                            destination.port(),
                        );
                        assert!(transport.local_address(&context).unwrap().port() != 0);
                        assert_eq!(transport.peer_identity(&context).unwrap(), None);

                        let written = transport
                            .write(
                                &context,
                                queue(&[b"ab", b"cd", b"ef"]),
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        assert_eq!(written.bytes_written, 6);

                        let mut reply = Vec::new();
                        while reply.len() < 5 {
                            let read = transport
                                .read(
                                    &context,
                                    3,
                                    2,
                                    Duration::from_secs(1),
                                    CancellationToken::never(),
                                )
                                .await
                                .unwrap();
                            assert!(!read.is_eof());
                            assert!(read.bytes_read() <= 3);
                            assert!(read.data().segments().all(|segment| segment.len() <= 2));
                            reply.extend(read_bytes(read));
                        }
                        assert_eq!(reply, b"reply");

                        time::pause();
                        let mut timeout_read = transport.read(
                            &context,
                            1,
                            1,
                            Duration::from_millis(5),
                            CancellationToken::never(),
                        );
                        assert!(poll_once(timeout_read.as_mut()).is_pending());
                        time::advance(Duration::from_millis(5)).await;
                        assert_eq!(
                            timeout_read.await.unwrap_err().code(),
                            HttpErrorCode::READ_TIMEOUT,
                        );
                        time::resume();

                        transport.shutdown_write(&context).unwrap();
                        let mut tail = Vec::new();
                        loop {
                            let read = transport
                                .read(
                                    &context,
                                    4,
                                    2,
                                    Duration::from_secs(1),
                                    CancellationToken::never(),
                                )
                                .await
                                .unwrap();
                            if read.is_eof() {
                                break;
                            }
                            tail.extend(read_bytes(read));
                        }
                        assert_eq!(tail, b"tail");

                        let cancellation = CancellationSource::new();
                        cancellation.request_cancellation();
                        let error = match TcpTransport::connect(
                            &context,
                            address(destination),
                            limits(),
                            Duration::from_secs(1),
                            cancellation.token(),
                        )
                        .await
                        {
                            Ok(_) => panic!("pre-cancelled TCP connect must fail"),
                            Err(error) => error,
                        };
                        assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                        let error = match TcpTransport::connect(
                            &context,
                            SocketAddress::default(),
                            limits(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        {
                            Ok(_) => panic!("uninitialized TCP address must fail"),
                            Err(error) => error,
                        };
                        assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);

                        let reset = TcpTransport::connect(
                            &context,
                            address(destination),
                            limits(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                        reset
                            .write(
                                &context,
                                queue(&[b"x"]),
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        reset.close_with_reset(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("TCP client I/O must remain bounded")
                    .unwrap();
                worker.begin_shutdown();
                time::timeout(Duration::from_secs(5), driver_task)
                    .await
                    .expect("worker shutdown must remain bounded")
                    .unwrap();
                time::timeout(Duration::from_secs(5), server)
                    .await
                    .expect("TCP server I/O must remain bounded")
                    .unwrap();
            }));

        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let server = tokio::task::spawn_local(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut byte = [0; 1];
                    let result = stream.read(&mut byte).await;
                    assert!(matches!(result, Ok(0) | Err(_)));
                });
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let transport = TcpTransport::connect(
                            &context,
                            address(destination),
                            limits(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                        let mut read = transport.read(
                            &context,
                            1,
                            1,
                            Duration::ZERO,
                            CancellationToken::never(),
                        );
                        assert!(poll_once(read.as_mut()).is_pending());
                        ESCAPED_TCP.with(|escaped| {
                            assert!(escaped.replace(Some((transport, read))).is_none());
                        });
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("escaped TCP setup must remain bounded")
                    .unwrap();
                assert!(worker.begin_shutdown());
                time::timeout(Duration::from_secs(5), driver_task)
                    .await
                    .expect("worker shutdown must remain bounded")
                    .unwrap();
                assert_eq!(worker.state(), WorkerState::Closed);
                time::timeout(Duration::from_secs(5), server)
                    .await
                    .expect("escaped TCP peer read must remain bounded")
                    .unwrap();
                ESCAPED_TCP.with(|escaped| drop(escaped.replace(None)));
            }));
    }

    #[test]
    fn escaped_connect_and_handshake_setup_drain_while_closing() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let owner = std::thread::current().id();
                    let drops = Arc::new(AtomicUsize::new(0));
                    let states = Arc::new(std::sync::Mutex::new(Vec::new()));
                    let threads = Arc::new(std::sync::Mutex::new(Vec::new()));
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let probe_worker = worker.clone();
                    let probe_drops = Arc::clone(&drops);
                    let probe_states = Arc::clone(&states);
                    let probe_threads = Arc::clone(&threads);
                    let call = worker
                        .call_local(move |context| async move {
                            let probe = SetupDropProbe {
                                drops: probe_drops,
                                states: probe_states,
                                threads: probe_threads,
                                worker: probe_worker,
                            };
                            let setup = setup_future(&context, async move {
                                let _probe = probe;
                                std::future::pending::<Result<(), HttpError>>().await
                            })
                            .unwrap();
                            ESCAPED_SETUP.with(|escaped| {
                                assert!(escaped.replace(Some(setup)).is_none());
                            });
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(5), call)
                        .await
                        .expect("pending setup installation must remain bounded")
                        .unwrap();
                    assert!(worker.begin_shutdown());
                    time::timeout(Duration::from_secs(5), driver_task)
                        .await
                        .expect("setup cleanup must remain bounded")
                        .unwrap();
                    assert_eq!(worker.state(), WorkerState::Closed);
                    assert_eq!(drops.load(Ordering::Acquire), 1);
                    assert_eq!(states.lock().unwrap().as_slice(), &[WorkerState::Closing]);
                    assert_eq!(threads.lock().unwrap().as_slice(), &[owner]);
                    ESCAPED_SETUP.with(|escaped| drop(escaped.replace(None)));
                    assert_eq!(drops.load(Ordering::Acquire), 1);
                })
                .await
                .expect("pending connect cleanup must remain bounded");
            }));

        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let destination = listener.local_addr().unwrap();
                    let (hello_tx, hello_rx) = tokio::sync::oneshot::channel();
                    let server = tokio::task::spawn_local(async move {
                        let (mut stream, _) = listener.accept().await.unwrap();
                        let mut hello = [0; 1024];
                        assert!(stream.read(&mut hello).await.unwrap() != 0);
                        hello_tx.send(()).unwrap();
                        let mut remaining = Vec::new();
                        stream.read_to_end(&mut remaining).await.unwrap();
                    });
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let call = worker
                        .call_local(move |context| async move {
                            let mut handshake = TlsTransport::connect(
                                &context,
                                address(destination),
                                TlsClientOptions::new("localhost"),
                                limits(),
                                Duration::ZERO,
                                CancellationToken::never(),
                            );
                            tokio::pin!(hello_rx);
                            tokio::select! {
                                biased;
                                result = &mut handshake => {
                                    panic!("silent peer completed TLS setup: {:?}", result.err());
                                }
                                result = &mut hello_rx => result.unwrap(),
                            }
                            ESCAPED_HANDSHAKE.with(|escaped| {
                                assert!(escaped.replace(Some(handshake)).is_none());
                            });
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(5), call)
                        .await
                        .expect("pending TLS handshake installation must remain bounded")
                        .unwrap();
                    assert!(worker.begin_shutdown());
                    time::timeout(Duration::from_secs(5), driver_task)
                        .await
                        .expect("TLS setup cleanup must remain bounded")
                        .unwrap();
                    assert_eq!(worker.state(), WorkerState::Closed);
                    time::timeout(Duration::from_secs(5), server)
                        .await
                        .expect("TLS setup peer EOF must remain bounded")
                        .unwrap();
                    ESCAPED_HANDSHAKE.with(|escaped| drop(escaped.replace(None)));
                })
                .await
                .expect("pending TLS handshake cleanup must remain bounded");
            }));
    }

    fn tls_fixture() -> (Vec<u8>, Arc<ServerConfig>) {
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let certificate = generated.cert.der().to_vec();
        let certificate_der = CertificateDer::from(certificate.clone());
        let private_key =
            PrivateKeyDer::try_from(generated.signing_key.serialized_der().to_vec()).unwrap();
        let mut config = ServerConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate_der], private_key)
            .unwrap();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        (certificate, Arc::new(config))
    }

    /// The built-in provider with X25519 as its only key exchange group, for
    /// tests that check the negotiated group.
    fn builtin_x25519_only() -> CryptoProvider {
        let mut provider = builtin_crypto_provider();
        provider
            .kx_groups
            .retain(|group| group.name() == NamedGroup::X25519);
        provider
    }

    fn tls_owned_read_payload() -> Vec<u8> {
        (0..=250).cycle().take(48 * 1024 + 37).collect()
    }

    async fn send_tls_owned_read_fixture(
        mut tls: tokio_rustls::TlsStream<TcpStream>,
        more: tokio::sync::oneshot::Receiver<()>,
        read_done: tokio::sync::oneshot::Receiver<()>,
        close_notify: bool,
    ) {
        tls.write_all(b"tiny").await.unwrap();
        tls.flush().await.unwrap();
        more.await.unwrap();
        tls.write_all(&tls_owned_read_payload()).await.unwrap();
        tls.flush().await.unwrap();
        if close_notify {
            tls.shutdown().await.unwrap();
        } else {
            tls.get_mut().0.shutdown().await.unwrap();
        }
        read_done.await.unwrap();
    }

    async fn read_owned_tls_chunk<T: TokioByteStream>(
        stream: &mut T,
        maximum: usize,
    ) -> io::Result<BufQueue> {
        // TLS ignores the allocation size and copies the available plaintext.
        let mut read = OwnedRead::new(maximum);
        let result =
            std::future::poll_fn(|context| stream.poll_read_owned(context, maximum, 1, &mut read))
                .await;
        let amount = read.len();
        let held = read.held_capacity_for_test();
        let allocation = read.tail_for_test().as_ptr();
        let data = read.into_data().unwrap();
        match result {
            Ok(eof) => {
                assert!(amount <= maximum);
                assert_eq!(eof, amount == 0);
                assert_eq!(held, amount, "TLS makes exact-size copies");
                assert_eq!(data.chain_length(), amount);
                assert_eq!(data.backing_capacity_upper_bound(), Some(amount));
                if let Some(segment) = data.segments().last() {
                    assert_eq!(segment.as_ptr(), allocation);
                }
                Ok(data)
            }
            Err(error) => {
                assert_eq!(amount, 0);
                assert_eq!(held, 0, "a failed TLS read holds no capacity");
                Err(error)
            }
        }
    }

    async fn assert_native_tls_owned_reads<T: TlsStreamAccess>(
        tls: T,
        more: tokio::sync::oneshot::Sender<()>,
        read_done: tokio::sync::oneshot::Sender<()>,
        close_notify: bool,
    ) {
        let mut stream = OwnedTlsStream::new(tls);
        let tiny = read_owned_tls_chunk(&mut stream, 256 * 1024).await.unwrap();
        assert_eq!(tiny.front().unwrap().as_ref(), b"tiny");
        more.send(()).unwrap();

        let expected = tls_owned_read_payload();
        let mut received = 0;
        let mut chunks = Vec::new();
        while received < expected.len() {
            let maximum = [1, 7, 1023, 256 * 1024][chunks.len() % 4];
            let chunk = read_owned_tls_chunk(&mut stream, maximum).await.unwrap();
            assert!(!chunk.is_empty());
            received += chunk.chain_length();
            chunks.push(chunk);
        }
        let eof = read_owned_tls_chunk(&mut stream, 256 * 1024).await;
        if close_notify {
            assert!(eof.unwrap().is_empty());
        } else {
            assert_eq!(eof.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
        }
        drop(stream);

        assert_eq!(tiny.front().unwrap().as_ref(), b"tiny");
        assert_eq!(
            chunks
                .iter()
                .flat_map(BufQueue::segments)
                .flat_map(|segment| segment.iter().copied())
                .collect::<Vec<_>>(),
            expected,
        );
        read_done.send(()).unwrap();
    }

    async fn drive_tls_owned_read_handshake<T>(
        handshake: impl Future<Output = io::Result<T>>,
        background: CiphertextBackgroundForTest<TcpStream>,
    ) -> T {
        tokio::pin!(handshake);
        std::future::poll_fn(|context| {
            let result = handshake.as_mut().poll(context);
            let _ = background.poll(context);
            result
        })
        .await
        .unwrap()
    }

    async fn native_tls_owned_read_fixture(server_side: bool, close_notify: bool) {
        let (certificate, server_config) = tls_fixture();
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from(certificate)).unwrap();
        let client_config =
            ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_config));
        let acceptor = TlsAcceptor::from(server_config);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let destination = listener.local_addr().unwrap();
        let (more_tx, more_rx) = tokio::sync::oneshot::channel();
        let (read_done_tx, read_done_rx) = tokio::sync::oneshot::channel();

        let peer = async {
            if server_side {
                let tcp = TcpStream::connect(destination).await.unwrap();
                let tls = connector
                    .connect(ServerName::try_from("localhost").unwrap(), tcp)
                    .await
                    .unwrap();
                send_tls_owned_read_fixture(tls.into(), more_rx, read_done_rx, close_notify).await;
            } else {
                let (tcp, _) = listener.accept().await.unwrap();
                let tls = acceptor.accept(tcp).await.unwrap();
                send_tls_owned_read_fixture(tls.into(), more_rx, read_done_rx, close_notify).await;
            }
        };
        let reader = async {
            if server_side {
                let (tcp, _) = listener.accept().await.unwrap();
                let wire = OwnedCiphertextStream::new(tcp);
                let background = wire.background_for_test();
                let tls = drive_tls_owned_read_handshake(acceptor.accept(wire), background).await;
                assert_native_tls_owned_reads(tls, more_tx, read_done_tx, close_notify).await;
            } else {
                let tcp = TcpStream::connect(destination).await.unwrap();
                let wire = OwnedCiphertextStream::new(tcp);
                let background = wire.background_for_test();
                let tls = drive_tls_owned_read_handshake(
                    connector.connect(ServerName::try_from("localhost").unwrap(), wire),
                    background,
                )
                .await;
                assert_native_tls_owned_reads(tls, more_tx, read_done_tx, close_notify).await;
            }
        };
        tokio::join!(reader, peer);
    }

    fn native_tls_owned_read_cases(server_side: bool) {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                for close_notify in [false, true] {
                    time::timeout(
                        Duration::from_secs(5),
                        native_tls_owned_read_fixture(server_side, close_notify),
                    )
                    .await
                    .expect("native TLS owned reads remain bounded");
                }
            });
    }

    #[test]
    fn native_tls_client_owned_reads_allocate_only_available_plaintext() {
        native_tls_owned_read_cases(false);
    }

    #[test]
    fn native_tls_server_owned_reads_allocate_only_available_plaintext() {
        native_tls_owned_read_cases(true);
    }

    /// One owned read of an `OwnedTlsStream`: its segments, whether it returned EOF, how many
    /// times it was polled, and how many ciphertext reads those polls made.
    struct TlsRecordRead {
        segments: Vec<Vec<u8>>,
        eof: bool,
        polls: usize,
        ciphertext_reads: usize,
    }

    async fn read_tls_records<T: TlsStreamAccess>(
        tls: T,
        arrived: impl Future<Output = ()>,
        maximums: &[usize],
    ) -> Vec<TlsRecordRead> {
        let mut stream = OwnedTlsStream::new(tls);
        arrived.await;
        let mut reads = Vec::new();
        for &maximum in maximums {
            let ciphertext_reads = stream.ciphertext_reads_for_test();
            let mut polls = 0;
            let mut read = OwnedRead::new(maximum);
            let eof = poll_fn(|context| {
                polls += 1;
                stream.poll_read_owned(context, maximum, 1, &mut read)
            })
            .await
            .unwrap();
            let data = read.into_data().unwrap();
            assert_eq!(
                data.backing_capacity_upper_bound(),
                Some(data.chain_length()),
                "each buffer is exactly as long as the plaintext that it holds",
            );
            reads.push(TlsRecordRead {
                segments: data.segments().map(|segment| segment.to_vec()).collect(),
                eof,
                polls,
                ciphertext_reads: stream.ciphertext_reads_for_test() - ciphertext_reads,
            });
        }
        reads
    }

    /// Reads `maximums` from an `OwnedTlsStream` whose peer has sent each of `records` as its own
    /// TLS record, then close_notify if `close_notify`, in one TCP write that has fully arrived.
    /// The reader is the TLS server if `server_side`.
    async fn read_records_sent_at_once(
        server_side: bool,
        records: &[Vec<u8>],
        close_notify: bool,
        maximums: &[usize],
    ) -> Vec<TlsRecordRead> {
        use std::io::Write as _;

        let (certificate, server_config) = tls_fixture();
        let mut server_config = Arc::unwrap_or_clone(server_config);
        // Session tickets would reach a client reader in the same read as the records.
        server_config.send_tls13_tickets = 0;
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from(certificate)).unwrap();
        let client_config =
            ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_config));
        let name = ServerName::try_from("localhost").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let destination = listener.local_addr().unwrap();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (sent_tx, sent_rx) = tokio::sync::oneshot::channel();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();

        let peer = async {
            let (mut tcp, mut connection): (TcpStream, rustls::Connection) = if server_side {
                let tcp = TcpStream::connect(destination).await.unwrap();
                let tls = connector.connect(name.clone(), tcp).await.unwrap();
                let (tcp, connection) = tls.into_inner();
                (tcp, connection.into())
            } else {
                let (tcp, _) = listener.accept().await.unwrap();
                let (tcp, connection) = acceptor.accept(tcp).await.unwrap().into_inner();
                (tcp, connection.into())
            };
            ready_rx.await.unwrap();
            for record in records {
                connection.writer().write_all(record).unwrap();
            }
            if close_notify {
                connection.send_close_notify();
            }
            let mut wire = Vec::new();
            while connection.wants_write() {
                connection.write_tls(&mut wire).unwrap();
            }
            tcp.write_all(&wire).await.unwrap();
            sent_tx.send(wire.len()).unwrap();
            done_rx.await.unwrap();
        };
        let reader = async {
            let tcp = if server_side {
                listener.accept().await.unwrap().0
            } else {
                TcpStream::connect(destination).await.unwrap()
            };
            let tcp = tcp.into_std().unwrap();
            let probe = tcp.try_clone().unwrap();
            let wire = OwnedCiphertextStream::new(TcpStream::from_std(tcp).unwrap());
            let background = wire.background_for_test();
            // The peer sends once the reader's handshake is done, so that its records do not
            // arrive in a handshake read.
            let arrived = async {
                ready_tx.send(()).unwrap();
                let length = sent_rx.await.unwrap();
                let mut queued = vec![0; length];
                while probe.peek(&mut queued).unwrap_or(0) < length {
                    tokio::task::yield_now().await;
                }
            };
            let reads = if server_side {
                let tls = drive_tls_owned_read_handshake(acceptor.accept(wire), background).await;
                read_tls_records(tls, arrived, maximums).await
            } else {
                let handshake = connector.connect(name.clone(), wire);
                let tls = drive_tls_owned_read_handshake(handshake, background).await;
                read_tls_records(tls, arrived, maximums).await
            };
            done_tx.send(()).unwrap();
            reads
        };
        tokio::join!(reader, peer).0
    }

    /// `read_records_sent_at_once` with the reader as the TLS client, then as the TLS server.
    fn tls_reads_of_records_sent_at_once(
        records: &[Vec<u8>],
        close_notify: bool,
        maximums: &[usize],
    ) -> [Vec<TlsRecordRead>; 2] {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        [false, true].map(|server_side| {
            runtime.block_on(async {
                time::timeout(
                    Duration::from_secs(5),
                    read_records_sent_at_once(server_side, records, close_notify, maximums),
                )
                .await
                .expect("TLS record reads remain bounded")
            })
        })
    }

    #[test]
    fn tls_read_returns_every_buffered_record() {
        let records: Vec<_> = (0..10)
            .map(|index| pattern(20 + usize::from(index), index))
            .collect();
        for reads in tls_reads_of_records_sent_at_once(&records, false, &[256 * 1024]) {
            let [read] = &reads[..] else {
                unreachable!("one read was requested");
            };
            assert!(!read.eof);
            assert!(
                read.segments == records,
                "one read returns the 10 records, each as its own segment",
            );
        }
    }

    #[test]
    fn tls_read_stops_at_maximum() {
        let records: Vec<_> = (0..10).map(|index| pattern(100, index)).collect();
        for reads in tls_reads_of_records_sent_at_once(&records, false, &[250; 4]) {
            assert!(reads.iter().all(|read| !read.eof));
            assert_eq!(
                reads
                    .iter()
                    .map(|read| read.segments.iter().map(Vec::len).collect::<Vec<_>>())
                    .collect::<Vec<_>>(),
                [
                    [100, 100, 50],
                    [50, 100, 100],
                    [100, 100, 50],
                    [50, 100, 100]
                ],
                "each read stops at 250 bytes, inside a record, and the next read resumes there",
            );
            assert!(
                reads
                    .iter()
                    .flat_map(|read| read.segments.concat())
                    .collect::<Vec<_>>()
                    == records.concat(),
                "the reads return the records' bytes in order",
            );
        }
    }

    #[test]
    fn tls_read_leaves_close_notify_for_the_next_read() {
        let records: Vec<_> = (0..3).map(|index| pattern(30, index)).collect();
        for reads in tls_reads_of_records_sent_at_once(&records, true, &[256 * 1024; 2]) {
            let [records_read, eof] = &reads[..] else {
                unreachable!("two reads were requested");
            };
            assert!(!records_read.eof, "the records come back without EOF");
            assert!(records_read.segments == records);
            assert!(eof.eof, "close_notify ends the next read");
            assert!(eof.segments.is_empty());
        }
    }

    #[test]
    fn tls_read_does_not_poll_the_socket_after_its_first_record() {
        let records: Vec<_> = (0..10).map(|index| pattern(20, index)).collect();
        for reads in tls_reads_of_records_sent_at_once(&records, false, &[256 * 1024]) {
            let [read] = &reads[..] else {
                unreachable!("one read was requested");
            };
            assert_eq!(read.segments.len(), 10);
            assert_eq!(
                read.ciphertext_reads, read.polls,
                "each poll of the read reads ciphertext once, for its first record, and the \
                 records after it do not read ciphertext",
            );
        }
    }

    /// `count` segments of `length` bytes each; segment `index` holds
    /// `pattern(length, index % 251)`.
    fn patterned_segments(count: usize, length: usize) -> BufQueue {
        let mut data = BufQueue::new(count * length);
        for index in 0..count {
            data.push_copy(&pattern(length, (index % 251) as u8))
                .unwrap();
        }
        data
    }

    fn leading_bytes(data: &BufQueue, length: usize) -> Vec<u8> {
        data.segments()
            .flat_map(|segment| segment.iter().copied())
            .take(length)
            .collect()
    }

    #[test]
    fn default_owned_write_keeps_up_to_64_iovecs_on_the_stack() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut stream = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (mut peer, _) = listener.accept().await.unwrap();
                let mut context = Context::from_waker(Waker::noop());
                for (count, passed, vecs) in
                    [(1, 1, 0), (64, 64, 0), (65, 65, 1), (1_100, 1_024, 1)]
                {
                    let data = patterned_segments(count, 8);
                    let before = write_iovec_vecs_for_test();
                    let Poll::Ready(Ok(written)) =
                        stream.poll_write_owned(&mut context, &data, false)
                    else {
                        panic!("a fresh loopback socket accepts the write");
                    };
                    assert_eq!(
                        written,
                        passed * 8,
                        "one write passes the first {passed} of {count} segments",
                    );
                    assert_eq!(
                        write_iovec_vecs_for_test() - before,
                        vecs,
                        "a write of {count} segments builds {vecs} heap iovec vectors",
                    );
                    let mut received = vec![0; written];
                    peer.read_exact(&mut received).await.unwrap();
                    assert!(received == leading_bytes(&data, written));
                }
            });
    }

    /// Writes `data` with one poll of an owned write of an `OwnedTlsStream` client over loopback,
    /// then flushes it. Returns the plaintext that the write accepted, the heap iovec vectors
    /// that the write and the flush built, and the plaintext of each TLS record that the server
    /// received.
    async fn tls_records_of_one_owned_write(data: &BufQueue) -> (usize, usize, Vec<Vec<u8>>) {
        let (certificate, server_config) = tls_fixture();
        let acceptor = TlsAcceptor::from(server_config);
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from(certificate)).unwrap();
        let client_config =
            ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let destination = listener.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
        let (written_tx, written_rx) = tokio::sync::oneshot::channel();

        let client = async {
            let wire = OwnedCiphertextStream::new(TcpStream::connect(destination).await.unwrap());
            let background = wire.background_for_test();
            let handshake = connector.connect(ServerName::try_from("localhost").unwrap(), wire);
            let tls = drive_tls_owned_read_handshake(handshake, background.clone()).await;
            accepted_rx.await.unwrap();
            let mut stream = OwnedTlsStream::new(tls);
            let vecs = write_iovec_vecs_for_test();
            assert!(!stream.begin_owned_write(data.chain_length()));
            let mut context = Context::from_waker(Waker::noop());
            let Poll::Ready(Ok(written)) = stream.poll_write_owned(&mut context, data, false)
            else {
                panic!("the ciphertext of one write fits the staging queue");
            };
            poll_fn(|context| {
                let _ = background.poll(context);
                Pin::new(&mut stream).poll_flush(context)
            })
            .await
            .unwrap();
            written_tx.send(written).unwrap();
            (written, write_iovec_vecs_for_test() - vecs, stream)
        };
        let server = async {
            let (tcp, _) = listener.accept().await.unwrap();
            let (mut tcp, mut connection) = acceptor.accept(tcp).await.unwrap().into_inner();
            accepted_tx.send(()).unwrap();
            let written = written_rx.await.unwrap();
            let mut wire = Vec::new();
            let mut records = Vec::new();
            while records.iter().map(Vec::len).sum::<usize>() < written {
                let length = (wire.len() >= 5)
                    .then(|| 5 + usize::from(u16::from_be_bytes([wire[3], wire[4]])))
                    .filter(|&length| wire.len() >= length);
                let Some(length) = length else {
                    let mut chunk = [0; 4096];
                    let read = tcp.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0, "the client keeps its connection open");
                    wire.extend_from_slice(&chunk[..read]);
                    continue;
                };
                let mut record = &wire[..length];
                while !record.is_empty() {
                    connection.read_tls(&mut record).unwrap();
                }
                let state = connection.process_new_packets().unwrap();
                let mut plaintext = vec![0; state.plaintext_bytes_to_read()];
                connection.reader().read_exact(&mut plaintext).unwrap();
                records.push(plaintext);
                wire.drain(..length);
            }
            records
        };
        let ((written, vecs, _stream), records) = tokio::join!(client, server);
        (written, vecs, records)
    }

    fn tls_records_of_owned_writes<const N: usize>(
        writes: [&BufQueue; N],
    ) -> [(usize, usize, Vec<Vec<u8>>); N] {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        writes.map(|data| {
            runtime.block_on(async {
                time::timeout(Duration::from_secs(5), tls_records_of_one_owned_write(data))
                    .await
                    .expect("a TLS write and flush over loopback remain bounded")
            })
        })
    }

    #[test]
    fn tls_write_with_few_segments_builds_no_iovec_vec() {
        let writes = [1, 3, 64].map(|count| patterned_segments(count, 100));
        for (data, (written, vecs, records)) in writes
            .iter()
            .zip(tls_records_of_owned_writes(writes.each_ref()))
        {
            let count = data.segment_count();
            assert_eq!(
                written,
                count * 100,
                "one write passes all {count} segments"
            );
            assert_eq!(
                vecs, 0,
                "a write of {count} segments and its flush keep their iovecs on the stack",
            );
            assert!(
                records == [leading_bytes(data, written)],
                "rustls cuts one record"
            );
        }
    }

    #[test]
    fn tls_write_of_more_than_64_segments_passes_up_to_1024_of_them() {
        let writes = [65, 1_100].map(|count| patterned_segments(count, 20));
        // rustls cuts records of at most 16 KiB from the plaintext of one write.
        let expected = [(65, &[1_300][..]), (1_024, &[16_384, 4_096][..])];
        for ((data, (written, vecs, records)), (passed, record_lengths)) in writes
            .iter()
            .zip(tls_records_of_owned_writes(writes.each_ref()))
            .zip(expected)
        {
            let count = data.segment_count();
            assert_eq!(
                written,
                passed * 20,
                "one write passes the first {passed} of {count} segments",
            );
            assert_eq!(
                vecs, 1,
                "only the write of {count} segments builds a heap vector"
            );
            assert_eq!(
                records.iter().map(Vec::len).collect::<Vec<_>>(),
                record_lengths,
            );
            assert!(records.concat() == leading_bytes(data, written));
        }
    }

    mod h1 {
        use super::*;

        #[test]
        fn httpdownstream_session_test_invalid_peer_certificate() {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let (certificate, server_config) = tls_fixture();
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let destination = listener.local_addr().unwrap();
                    let acceptor = TlsAcceptor::from(server_config);
                    let server = tokio::task::spawn_local(async move {
                        let (stream, _) = listener.accept().await.unwrap();
                        let _trusted = acceptor.accept(stream).await.unwrap();
                        let (stream, _) = listener.accept().await.unwrap();
                        assert!(acceptor.accept(stream).await.is_err());
                    });
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let call = worker
                        .call_local(move |context| async move {
                            struct BadActorIdentity;
                            impl TlsPeerIdentityVerifier for BadActorIdentity {
                                fn verify(
                                    &self,
                                    _certificate_der: &[u8],
                                ) -> Result<PeerIdentity, HttpError>
                                {
                                    Ok(PeerIdentity::new(b"bad_actor"))
                                }
                            }

                            let mut trusted = TlsClientOptions::new("localhost");
                            trusted.add_root_certificate(&certificate);
                            trusted.set_alpn_protocols([b"http/1.1".as_slice()]);
                            trusted.set_identity_verifier(Rc::new(BadActorIdentity));
                            trusted.set_crypto_provider(Arc::new(builtin_x25519_only()));
                            let transport = TlsTransport::connect(
                                &context,
                                address(destination),
                                trusted,
                                limits(),
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                            assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), None);
                            let enabled = transport.enable_zero_copy(&context, 32_768).unwrap();
                            let owner = transport.zero_copy_owner_for_test(&context).unwrap();
                            assert_eq!(
                                owner.is_some(),
                                enabled,
                                "TLS delegates to one TCP completion owner",
                            );
                            let peer_identity = transport.peer_identity(&context).unwrap().unwrap();
                            assert_eq!(peer_identity.as_bytes(), b"bad_actor");
                            let response_status = if peer_identity.as_bytes() == b"good_actor" {
                                200
                            } else {
                                407
                            };
                            assert_eq!(response_status, 407);
                            assert_eq!(
                                transport.connection_info().application_protocol(),
                                Some(b"http/1.1".as_slice()),
                            );
                            assert!(
                                transport
                                    .connection_info()
                                    .cipher_suite()
                                    .is_some_and(|suite| suite.starts_with("TLS13_")),
                            );
                            assert_eq!(
                                transport.connection_info().key_exchange_group(),
                                Some("X25519"),
                            );
                            assert_eq!(
                                transport.connection_info().protocol_version(),
                                Some("TLSv1_3"),
                            );
                            assert_eq!(
                                transport.connection_info().session_facts(),
                                Some(TlsSessionFacts::new(0x0304, false)),
                                "a first TLS 1.3 connection",
                            );
                            transport.close(&context).unwrap();

                            let untrusted = TlsClientOptions::new("localhost");
                            let error = match TlsTransport::connect(
                                &context,
                                address(destination),
                                untrusted,
                                limits(),
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            {
                                Ok(_) => panic!("untrusted peer certificate must fail"),
                                Err(error) => error,
                            };
                            assert_eq!(error.code(), HttpErrorCode::INADEQUATE_SECURITY);
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(5), call)
                        .await
                        .expect("TLS identity policy must remain bounded")
                        .unwrap();
                    worker.begin_shutdown();
                    time::timeout(Duration::from_secs(5), driver_task)
                        .await
                        .expect("worker shutdown must remain bounded")
                        .unwrap();
                    time::timeout(Duration::from_secs(5), server)
                        .await
                        .expect("TLS accept must remain bounded")
                        .unwrap();
                }));
        }
    }

    #[test]
    fn rustls_adapter_does_not_own_session() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (certificate, server_config) = tls_fixture();
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let acceptor = TlsAcceptor::from(server_config);
                let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
                let server = tokio::task::spawn_local(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut stream = acceptor.accept(stream).await.unwrap();
                    let mut request = [0; 4];
                    stream.read_exact(&mut request).await.unwrap();
                    assert_eq!(&request, b"ping");
                    stream.write_all(b"pong").await.unwrap();
                    let mut eof = [0; 1];
                    assert_eq!(stream.read(&mut eof).await.unwrap(), 0);
                    closed_tx.send(()).unwrap();
                });
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let session_destroyed = Rc::new(std::cell::Cell::new(false));
                struct SessionOwner(Rc<std::cell::Cell<bool>>);
                impl Drop for SessionOwner {
                    fn drop(&mut self) {
                        self.0.set(true);
                    }
                }
                let owner = SessionOwner(Rc::clone(&session_destroyed));
                let call = worker
                    .call_local(move |context| async move {
                        let mut options = TlsClientOptions::new("localhost");
                        options.add_root_certificate(certificate);
                        let transport = TlsTransport::connect(
                            &context,
                            address(destination),
                            options,
                            limits(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                        assert_eq!(
                            transport.byte_event_capability(&context).unwrap(),
                            ByteEventCapability::Unsupported,
                        );
                        assert_eq!(
                            transport
                                .write(
                                    &context,
                                    queue(&[b"p", b"ing"]),
                                    Duration::from_secs(1),
                                    CancellationToken::never(),
                                )
                                .await
                                .unwrap()
                                .bytes_written,
                            4,
                        );
                        let response = transport
                            .read(
                                &context,
                                4,
                                2,
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        assert_eq!(read_bytes(response), b"pong");
                        transport.close(&context).unwrap();
                        time::timeout(Duration::from_secs(5), closed_rx)
                            .await
                            .expect("TLS graceful close must drain close_notify")
                            .unwrap();
                        drop(transport);
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("TLS adapter I/O must remain bounded")
                    .unwrap();
                assert!(!session_destroyed.get());
                drop(owner);
                assert!(session_destroyed.get());
                worker.begin_shutdown();
                time::timeout(Duration::from_secs(5), driver_task)
                    .await
                    .expect("worker shutdown must remain bounded")
                    .unwrap();
                time::timeout(Duration::from_secs(5), server)
                    .await
                    .expect("TLS I/O must remain bounded")
                    .unwrap();
            }));
    }

    #[test]
    fn tls_plaintext_fragments_copy_the_selected_byte_range() {
        let chunks: &[&[u8]] = &[b"", b"ab", b"", b"cdefg", b"h", b"", b"ijkl", b""];
        let flat = b"abcdefghijkl";
        for start in 0..=flat.len() {
            for end in start..=flat.len() {
                let payload = OutboundChunks::Multiple { chunks, start, end };
                let mut actual = b"prefix:".to_vec();
                payload.copy_to_vec(&mut actual);
                let mut expected = b"prefix:".to_vec();
                expected.extend_from_slice(&flat[start..end]);
                assert_eq!(actual, expected, "range {start}..{end}");
            }
        }

        let (_, tail) = OutboundChunks::new(chunks).split_at(3);
        let (fragment, _) = tail.split_at(6);
        let mut actual = b"prefix:".to_vec();
        fragment.copy_to_vec(&mut actual);
        assert_eq!(actual, b"prefix:defghi");
    }

    #[test]
    fn tls_accept_preserves_one_tcp_owner_through_reenable_and_io() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let generated =
                    rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
                let certificate = generated.cert.der().to_vec();
                let private_key = generated.signing_key.serialized_der().to_vec();
                let server_options = TlsServerOptions::new(
                    vec![certificate.clone().into_boxed_slice()],
                    private_key.into_boxed_slice(),
                    vec![b"http/1.1".to_vec().into_boxed_slice()],
                )
                .unwrap();
                let mut roots = RootCertStore::empty();
                roots
                    .add(CertificateDer::from(certificate))
                    .expect("generated certificate is a valid root");
                let mut client_config =
                    ClientConfig::builder_with_provider(Arc::new(builtin_x25519_only()))
                        .with_safe_default_protocol_versions()
                        .unwrap()
                        .with_root_certificates(roots)
                        .with_no_client_auth();
                client_config.alpn_protocols = vec![b"http/1.1".to_vec()];

                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let client = tokio::task::spawn_local(async move {
                    let stream = TcpStream::connect(destination).await.unwrap();
                    let server_name = ServerName::try_from("localhost").unwrap();
                    let mut tls = TlsConnector::from(Arc::new(client_config))
                        .connect(server_name, stream)
                        .await
                        .unwrap();
                    tls.write_all(b"ping").await.unwrap();
                    let mut response = vec![0; 128 * 1024];
                    tls.read_exact(&mut response).await.unwrap();
                    assert!(response[..64 * 1024].iter().all(|byte| *byte == b'a'));
                    assert!(response[64 * 1024..].iter().all(|byte| *byte == b'b'));
                    tls.shutdown().await.unwrap();
                });
                let (stream, _) = listener.accept().await.unwrap();
                let accepted = stream.into_std().unwrap();
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let transport = TlsTransport::accept(
                            &context,
                            accepted,
                            server_options,
                            ByteStreamLimits::new(64, 256 * 1024, 8).unwrap(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), None);
                        let enabled = transport.enable_zero_copy(&context, 32 * 1024).unwrap();
                        let owner = transport.zero_copy_owner_for_test(&context).unwrap();
                        assert_eq!(owner.is_some(), enabled);
                        assert_eq!(
                            transport.enable_zero_copy(&context, 64 * 1024).unwrap(),
                            enabled,
                        );
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), owner);
                        assert!(
                            transport
                                .connection_info()
                                .cipher_suite()
                                .is_some_and(|suite| suite.starts_with("TLS13_")),
                        );
                        assert_eq!(
                            transport.connection_info().key_exchange_group(),
                            Some("X25519"),
                        );
                        assert_eq!(
                            transport.connection_info().protocol_version(),
                            Some("TLSv1_3"),
                        );
                        let stream = transport.into_byte_stream();
                        let request = stream
                            .read(
                                &context,
                                4,
                                4,
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        assert_eq!(read_bytes(request), b"ping");
                        let first = vec![b'a'; 64 * 1024];
                        let second = vec![b'b'; 64 * 1024];
                        let written = stream
                            .write(
                                &context,
                                queue(&[&first, &second]),
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        assert_eq!(written.bytes_written, 128 * 1024);
                        stream.close(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("accepted TLS I/O must remain bounded")
                    .unwrap();
                time::timeout(Duration::from_secs(5), client)
                    .await
                    .expect("TLS client must observe the response")
                    .unwrap();
                worker.begin_shutdown();
                time::timeout(Duration::from_secs(5), driver_task)
                    .await
                    .expect("worker shutdown must remain bounded")
                    .unwrap();
            }));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn tls_real_rustls_write_times_out_when_ciphertext_staging_blocks() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (certificate, server_config) = tls_fixture();
                let socket = TcpSocket::new_v4().unwrap();
                socket.set_recv_buffer_size(4096).unwrap();
                socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                let listener = socket.listen(1).unwrap();
                let destination = listener.local_addr().unwrap();
                let (release_tx, release_rx) = tokio::sync::oneshot::channel();
                let server = tokio::task::spawn_local(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let _tls = TlsAcceptor::from(server_config)
                        .accept(stream)
                        .await
                        .unwrap();
                    let _ = release_rx.await;
                });
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let mut options = TlsClientOptions::new("localhost");
                        options.add_root_certificate(certificate);
                        let tcp_options = TcpConnectOptions {
                            bind_address: None,
                            socket_options: vec![TcpSocketOption {
                                level: libc::SOL_SOCKET,
                                name: libc::SO_SNDBUF,
                                value: TcpSocketOptionValue::Integer(4096),
                                phase: TcpSocketOptionPhase::PostConnect,
                            }],
                            congestion_flavor: None,
                        };
                        let transport = TlsTransport::connect_with_tcp_options(
                            &context,
                            address(destination),
                            options,
                            ByteStreamLimits::new(64, 256 * 1024, 8).unwrap(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                            tcp_options,
                        )
                        .await
                        .unwrap();
                        let payload = vec![b'x'; 256 * 1024];
                        let error = transport
                            .write(
                                &context,
                                BufQueue::from_bytes(payload.into(), 256 * 1024).unwrap(),
                                Duration::from_millis(100),
                                CancellationToken::never(),
                            )
                            .await
                            .expect_err(
                                "TLS write must block behind bounded socket and staging buffers",
                            );
                        assert_eq!(error.code(), HttpErrorCode::WRITE_TIMEOUT);
                        assert!(error.bytes_written() < 256 * 1024);
                        let _ = release_tx.send(());
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                time::timeout(Duration::from_secs(5), call)
                    .await
                    .expect("blocked real-rustls write must time out")
                    .unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
                server.await.unwrap();
            }));
    }

    fn zero_copy_controller(threshold: usize) -> TcpZeroCopy {
        let mut controller = TcpZeroCopy::new();
        assert!(controller.enable_for_test(threshold));
        controller
    }

    fn submit_zero_copy(controller: &mut TcpZeroCopy, data: &BufQueue, written: usize) -> u32 {
        let cookie = controller.next_cookie_for_test();
        let (outcome, calls) = controller.write_after_ready_for_test(data, true, [Ok(written)]);
        assert!(matches!(
            outcome,
            SendOutcome::Written(amount) if amount == written
        ));
        assert_eq!(calls, vec![true]);
        cookie
    }

    #[test]
    fn zero_copy_completion_before_registration() {
        let mut controller = zero_copy_controller(1);
        let data = queue(&[b"completion-race"]);

        assert!(matches!(
            controller.submit_for_test(
                &data,
                Ok(data.chain_length()),
                Some((0, 0, false)),
            ),
            SendOutcome::Written(amount) if amount == data.chain_length()
        ));
        assert_eq!(controller.pending_count_for_test(), 0);
        assert_eq!(controller.next_cookie_for_test(), 1);
    }

    #[test]
    fn zero_copy_repeated_enable_preserves_pending_state() {
        let mut controller = zero_copy_controller(4);
        let data = queue(&[b"pending"]);
        assert_eq!(submit_zero_copy(&mut controller, &data, 7), 0);

        let owner = controller.completion_owner_for_test();
        assert!(controller.enable_for_test(32));
        assert_eq!(controller.completion_owner_for_test(), owner);
        assert_eq!(controller.pending_count_for_test(), 1);
        assert_eq!(controller.next_cookie_for_test(), 1);
        assert!(!controller.begin_write(31));
        assert!(controller.begin_write(32));
    }

    #[test]
    fn zero_copy_partial_writes_share_allocation() {
        let first = Vec::from(&b"first"[..]);
        let second = Vec::from(&b"second-segment"[..]);
        let third = Vec::from(&b"third"[..]);
        let first_pointer = first.as_ptr();
        let second_pointer = second.as_ptr();
        let mut data = BufQueue::new(first.len() + second.len() + third.len());
        data.push_vec(first).expect("first segment fits");
        data.push_vec(second).expect("second segment fits");
        data.push_vec(third).expect("third segment fits");
        let mut controller = zero_copy_controller(1);

        submit_zero_copy(&mut controller, &data, 8);
        assert_eq!(
            controller.pending_segments_for_test(0),
            vec![(first_pointer, 5), (second_pointer, 3)],
        );
    }

    #[test]
    fn zero_copy_completion_range_releases_once() {
        let mut controller = zero_copy_controller(1);
        let data = queue(&[b"range"]);
        (0..3).for_each(|cookie| {
            assert_eq!(submit_zero_copy(&mut controller, &data, 5), cookie);
        });

        let wake = Arc::new(WakeSignal::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut context = Context::from_waker(&waker);
        assert!(controller.poll_drain(&mut context).is_pending());
        assert_eq!(controller.complete_for_test(0, 2, false), 3);
        assert!(wake.take(), "the idle completion consumer wakes the drain");
        assert_eq!(controller.complete_for_test(0, 2, false), 0);
        assert_eq!(controller.pending_count_for_test(), 0);
        assert!(controller.poll_drain(&mut context).is_ready());
    }

    #[test]
    fn zero_copy_cookie_wraparound_releases_once() {
        let mut controller = zero_copy_controller(1);
        controller.set_next_cookie_for_test(u32::MAX - 1);
        let data = queue(&[b"wrap"]);
        [u32::MAX - 1, u32::MAX, 0]
            .into_iter()
            .for_each(|cookie| assert_eq!(submit_zero_copy(&mut controller, &data, 4), cookie));

        assert_eq!(controller.complete_for_test(u32::MAX, 0, false), 2);
        assert_eq!(controller.pending_count_for_test(), 1);
        assert_eq!(controller.complete_for_test(u32::MAX, 0, false), 0);
        assert_eq!(
            controller.complete_for_test(u32::MAX - 1, u32::MAX - 1, false),
            1,
        );
    }

    #[test]
    fn zero_copy_enobufs_retries_and_reenables() {
        let mut controller = zero_copy_controller(1);
        controller.set_reenable_threshold(2);
        assert!(!controller.allows_borrowed_write());
        let data = queue(&[b"retry"]);

        let (outcome, calls) = controller.write_after_ready_for_test(
            &data,
            true,
            [
                Err(io::Error::from_raw_os_error(libc::ENOBUFS)),
                Ok(data.chain_length()),
            ],
        );
        assert!(matches!(
            outcome,
            SendOutcome::Written(amount) if amount == data.chain_length()
        ));
        assert_eq!(calls, vec![true, false]);
        assert_eq!(controller.pending_count_for_test(), 0);
        assert_eq!(controller.next_cookie_for_test(), 0);
        assert!(!controller.allows_borrowed_write());
        assert!(!controller.begin_write(5));
        assert!(!controller.allows_borrowed_write());
        assert!(controller.begin_write(5));
        assert!(!controller.allows_borrowed_write());
        assert!(!controller.enable_for_test(0));
        assert!(controller.allows_borrowed_write());
        controller.force_teardown();
        assert!(!controller.allows_borrowed_write());
    }

    #[test]
    fn zero_copy_copied_completion_releases_and_disables() {
        let mut controller = zero_copy_controller(1);
        let data = queue(&[b"copied"]);
        submit_zero_copy(&mut controller, &data, 6);

        assert_eq!(controller.complete_for_test(0, 0, true), 1);
        assert_eq!(controller.pending_count_for_test(), 0);
        assert!(!controller.is_enabled_for_test());
        assert!(!controller.begin_write(6));
        assert!(controller.enable_for_test(1));
    }

    #[test]
    fn zero_copy_eagain_waits_without_state_change() {
        let mut controller = zero_copy_controller(1);
        let data = queue(&[b"again"]);

        let (outcome, calls) = controller.write_after_ready_for_test(
            &data,
            true,
            [Err(io::ErrorKind::WouldBlock.into())],
        );
        assert!(matches!(outcome, SendOutcome::Wait));
        assert_eq!(calls, vec![true]);
        assert_eq!(controller.pending_count_for_test(), 0);
        assert_eq!(controller.next_cookie_for_test(), 0);
        assert!(controller.is_enabled_for_test());
    }

    #[test]
    fn zero_copy_other_send_errors_propagate() {
        let mut controller = zero_copy_controller(1);
        let data = queue(&[b"error"]);

        let (outcome, calls) = controller.write_after_ready_for_test(
            &data,
            true,
            [Err(io::Error::from_raw_os_error(libc::EPIPE))],
        );
        assert!(matches!(
            outcome,
            SendOutcome::Error(error) if error.raw_os_error() == Some(libc::EPIPE)
        ));
        assert_eq!(calls, vec![true]);
        assert_eq!(controller.pending_count_for_test(), 0);
        assert_eq!(controller.next_cookie_for_test(), 0);
        assert!(controller.is_enabled_for_test());
    }

    #[test]
    fn zero_copy_connected_socket_uses_one_completion_owner() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let peer = tokio::task::spawn_local(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut payload = vec![0; 128 * 1024];
                    stream.read_exact(&mut payload).await.unwrap();
                    assert!(payload.iter().all(|byte| *byte == b'z'));
                });
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let transport = TcpTransport::connect(
                            &context,
                            address(destination),
                            ByteStreamLimits::new(64, 256 * 1024, 8).unwrap(),
                            Duration::from_secs(1),
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), None);
                        let enabled = transport.enable_zero_copy(&context, 32_768).unwrap();
                        let owner = transport.zero_copy_owner_for_test(&context).unwrap();
                        assert_eq!(owner.is_some(), enabled);
                        let enabled_again =
                            transport.enable_zero_copy(&context, 64 * 1024).unwrap();
                        assert_eq!(enabled_again, enabled);
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), owner);
                        let payload = vec![b'z'; 128 * 1024];
                        transport
                            .write(
                                &context,
                                BufQueue::from_vec(payload, 128 * 1024)
                                    .expect("payload fits transport write bound"),
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        time::timeout(Duration::from_secs(1), async {
                            while transport.zero_copy_pending_for_test(&context).unwrap() != 0 {
                                tokio::task::yield_now().await;
                            }
                        })
                        .await
                        .expect("the worker's write epoll releases the idle socket's backing");
                        transport.close(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
                peer.await.unwrap();
            }));
    }

    #[test]
    fn zero_copy_accepted_socket_uses_one_completion_owner() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let client = tokio::task::spawn_local(TcpStream::connect(destination));
                let (stream, _) = listener.accept().await.unwrap();
                let accepted = stream.into_std().unwrap();
                let mut client = client.await.unwrap().unwrap();
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let transport = TcpTransport::from_accepted(&context, accepted, limits())
                            .expect("accepted stream is adopted");
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), None);
                        let enabled = transport.enable_zero_copy(&context, 32_768).unwrap();
                        let owner = transport.zero_copy_owner_for_test(&context).unwrap();
                        assert_eq!(owner.is_some(), enabled);
                        transport.enable_zero_copy(&context, 64 * 1024).unwrap();
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), owner);
                        transport.close(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
                let mut byte = [0; 1];
                assert_eq!(client.read(&mut byte).await.unwrap(), 0);
            }));
    }

    /// A TCP stream creates zero-copy state only at a successful enable or to
    /// hold a re-enable threshold; ordinary writes and a zero threshold do not.
    #[test]
    fn zero_copy_state_is_created_only_when_configured() {
        assert!(
            size_of::<AcceptedTcpStream>() <= size_of::<TcpStream>() + 2 * size_of::<usize>(),
            "zero-copy state costs a TCP stream one pointer",
        );
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                let mut accepted = Vec::new();
                let mut clients = Vec::new();
                for _ in 0..2 {
                    let client = tokio::task::spawn_local(TcpStream::connect(destination));
                    let (stream, _) = listener.accept().await.unwrap();
                    accepted.push(stream.into_std().unwrap());
                    clients.push(client.await.unwrap().unwrap());
                }
                let mut reader = clients.remove(0);
                let peer = tokio::task::spawn_local(async move {
                    let mut payload = vec![0; 128 * 1024];
                    reader.read_exact(&mut payload).await.unwrap();
                    assert!(payload.iter().all(|byte| *byte == b'p'));
                });
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let limits = ByteStreamLimits::new(64, 256 * 1024, 8).unwrap();
                        let reconfigured = accepted.pop().unwrap();
                        let transport =
                            TcpTransport::from_accepted(&context, accepted.pop().unwrap(), limits)
                                .expect("accepted stream is adopted");
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), None);
                        assert!(!transport.enable_zero_copy(&context, 0).unwrap());
                        transport
                            .write(
                                &context,
                                BufQueue::from_vec(vec![b'p'; 128 * 1024], 128 * 1024)
                                    .expect("payload fits transport write bound"),
                                Duration::from_secs(1),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), None);
                        let enabled = transport.enable_zero_copy(&context, 32_768).unwrap();
                        let owner = transport.zero_copy_owner_for_test(&context).unwrap();
                        assert_eq!(owner.is_some(), enabled);
                        assert!(!transport.enable_zero_copy(&context, 0).unwrap());
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), owner);
                        transport.close(&context).unwrap();

                        let transport = TcpTransport::from_accepted(&context, reconfigured, limits)
                            .expect("accepted stream is adopted");
                        transport
                            .set_zero_copy_reenable_threshold(&context, 0)
                            .unwrap();
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), None);
                        transport
                            .set_zero_copy_reenable_threshold(&context, 2)
                            .unwrap();
                        let owner = transport.zero_copy_owner_for_test(&context).unwrap();
                        assert!(owner.is_some(), "the stream keeps its re-enable threshold");
                        transport.enable_zero_copy(&context, 32_768).unwrap();
                        assert_eq!(transport.zero_copy_owner_for_test(&context).unwrap(), owner);
                        transport.close(&context).unwrap();
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
                peer.await.unwrap();
            }));
    }

    #[test]
    fn zero_copy_sockets_do_not_share_completion_state() {
        let mut first = zero_copy_controller(1);
        let mut second = zero_copy_controller(1);
        assert_ne!(
            first.completion_owner_for_test(),
            second.completion_owner_for_test(),
        );
        let data = queue(&[b"isolated"]);
        submit_zero_copy(&mut first, &data, 8);
        submit_zero_copy(&mut second, &data, 8);

        assert_eq!(first.complete_for_test(0, 0, false), 1);
        assert_eq!(first.pending_count_for_test(), 0);
        assert_eq!(second.pending_count_for_test(), 1);
    }

    #[test]
    fn zero_copy_sliced_backing_survives_completion() {
        let backing = Vec::from(&b"prefix-visible-suffix"[..]);
        let expected = backing.as_ptr().wrapping_add(7);
        let mut full = BufQueue::from_vec(backing, 21).expect("backing fits");
        full.trim_start(7).expect("prefix exists");
        let mut controller = zero_copy_controller(1);

        submit_zero_copy(&mut controller, &full, 7);
        assert_eq!(controller.pending_segments_for_test(0), vec![(expected, 7)],);
        assert_eq!(controller.complete_for_test(0, 0, false), 1);
    }

    #[test]
    fn zero_copy_close_reset_cancel_retains_until_teardown() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let abandoned = Arc::new(AtomicBool::new(false));
                let call_abandoned = Arc::clone(&abandoned);
                let call = worker
                    .call_local(move |context| async move {
                        let (transport, controller) = zero_copy_lifecycle_transport(
                            &context,
                            [Ok(4), Err(io::ErrorKind::WouldBlock.into())],
                            call_abandoned,
                            Arc::new(AtomicBool::new(false)),
                        );
                        assert!(transport.enable_zero_copy(&context, 1).unwrap());
                        let backing = Vec::from(&b"cancelled"[..]);
                        let pointer = backing.as_ptr();
                        let data = BufQueue::from_vec(backing, 9).expect("backing fits");
                        let cancellation = CancellationSource::new();
                        let write =
                            transport.write(&context, data, Duration::ZERO, cancellation.token());
                        tokio::pin!(write);
                        std::future::poll_fn(|task_context| {
                            match write.as_mut().poll(task_context) {
                                Poll::Pending => Poll::Ready(()),
                                Poll::Ready(result) => {
                                    panic!("write completed before cancellation: {result:?}")
                                }
                            }
                        })
                        .await;
                        assert_eq!(controller.borrow().pending_count_for_test(), 1);
                        assert!(cancellation.request_cancellation());
                        let error = write.await.expect_err("cancelled write fails");
                        assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                        assert_eq!(error.bytes_written(), 4);
                        assert!(controller.borrow().is_terminal_for_test());
                        assert!(TcpZeroCopy::is_quarantined_for_test(pointer));
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                assert!(abandoned.load(Ordering::Acquire));
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn zero_copy_graceful_close_waits_for_completion() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let shutdown_complete = Arc::new(AtomicBool::new(false));
                let call_shutdown = Arc::clone(&shutdown_complete);
                let call = worker
                    .call_local(move |context| async move {
                        let (transport, controller) = zero_copy_lifecycle_transport(
                            &context,
                            [Ok(8)],
                            Arc::new(AtomicBool::new(false)),
                            call_shutdown,
                        );
                        assert!(transport.enable_zero_copy(&context, 1).unwrap());
                        transport
                            .write(
                                &context,
                                queue(&[b"graceful"]),
                                Duration::ZERO,
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        assert_eq!(controller.borrow().pending_count_for_test(), 1);

                        let activations = close_drain_activations_for_test();
                        transport.close(&context).unwrap();
                        assert_eq!(close_drain_activations_for_test(), activations + 1);
                        tokio::task::yield_now().await;
                        assert!(!shutdown_complete.load(Ordering::Acquire));
                        assert_eq!(controller.borrow_mut().complete_for_test(0, 0, false), 1);
                        while !shutdown_complete.load(Ordering::Acquire) {
                            tokio::task::yield_now().await;
                        }
                        drop(transport);
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn zero_copy_reset_quarantines_submitted_backing() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let abandoned = Arc::new(AtomicBool::new(false));
                let call_abandoned = Arc::clone(&abandoned);
                let call = worker
                    .call_local(move |context| async move {
                        let (transport, controller) = zero_copy_lifecycle_transport(
                            &context,
                            [Ok(5)],
                            call_abandoned,
                            Arc::new(AtomicBool::new(false)),
                        );
                        assert!(transport.enable_zero_copy(&context, 1).unwrap());
                        let backing = Vec::from(&b"reset"[..]);
                        let pointer = backing.as_ptr();
                        transport
                            .write(
                                &context,
                                BufQueue::from_vec(backing, 5).expect("backing fits"),
                                Duration::ZERO,
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        transport.close_with_reset(&context).unwrap();
                        assert!(controller.borrow().is_terminal_for_test());
                        assert!(TcpZeroCopy::is_quarantined_for_test(pointer));
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                assert!(abandoned.load(Ordering::Acquire));
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn zero_copy_drop_quarantines_submitted_backing() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let abandoned = Arc::new(AtomicBool::new(false));
                let call_abandoned = Arc::clone(&abandoned);
                let call = worker
                    .call_local(move |context| async move {
                        let (transport, controller) = zero_copy_lifecycle_transport(
                            &context,
                            [Ok(4)],
                            call_abandoned,
                            Arc::new(AtomicBool::new(false)),
                        );
                        assert!(transport.enable_zero_copy(&context, 1).unwrap());
                        let backing = Vec::from(&b"drop"[..]);
                        let pointer = backing.as_ptr();
                        transport
                            .write(
                                &context,
                                BufQueue::from_vec(backing, 4).expect("backing fits"),
                                Duration::ZERO,
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        drop(transport);
                        assert!(controller.borrow().is_terminal_for_test());
                        assert!(TcpZeroCopy::is_quarantined_for_test(pointer));
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                assert!(abandoned.load(Ordering::Acquire));
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    #[test]
    fn zero_copy_worker_cleanup_quarantines_submitted_backing() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let abandoned = Arc::new(AtomicBool::new(false));
                let call_abandoned = Arc::clone(&abandoned);
                let call = worker
                    .call_local(move |context| async move {
                        let (transport, _) = zero_copy_lifecycle_transport(
                            &context,
                            [Ok(7)],
                            call_abandoned,
                            Arc::new(AtomicBool::new(false)),
                        );
                        assert!(transport.enable_zero_copy(&context, 1).unwrap());
                        let backing = Vec::from(&b"cleanup"[..]);
                        let pointer = backing.as_ptr() as usize;
                        transport
                            .write(
                                &context,
                                BufQueue::from_vec(backing, 7).expect("backing fits"),
                                Duration::ZERO,
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        ESCAPED_DRAIN.with(|slot| slot.replace(Some(transport)));
                        pointer
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                let pointer = call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
                assert!(abandoned.load(Ordering::Acquire));
                assert!(TcpZeroCopy::is_quarantined_for_test(pointer as *const u8));
                ESCAPED_DRAIN.with(|slot| slot.borrow_mut().take());
            }));
    }

    #[test]
    fn zero_copy_live_cookie_collision_uses_ordinary_write() {
        let mut controller = zero_copy_controller(1);
        let data = queue(&[b"collision"]);
        submit_zero_copy(&mut controller, &data, 9);
        controller.set_next_cookie_for_test(0);

        let (outcome, calls) =
            controller.write_after_ready_for_test(&data, true, [Ok(data.chain_length())]);
        assert!(matches!(outcome, SendOutcome::Written(9)));
        assert_eq!(calls, vec![false]);
        assert_eq!(controller.pending_count_for_test(), 1);
        assert_eq!(controller.next_cookie_for_test(), 0);
    }

    #[test]
    fn zero_copy_malformed_completion_quarantines_pending_backing() {
        #[cfg(target_os = "linux")]
        assert!(TcpZeroCopy::completion_parser_validation_for_test());
        [false, true].into_iter().for_each(|truncated| {
            let backing = Vec::from(&b"malformed"[..]);
            let pointer = backing.as_ptr();
            let data = BufQueue::from_vec(backing, 9).expect("backing fits");
            let mut controller = zero_copy_controller(1);
            submit_zero_copy(&mut controller, &data, 9);

            #[cfg(target_os = "linux")]
            controller.drain_malformed_for_test(truncated);
            #[cfg(not(target_os = "linux"))]
            {
                let _ = truncated;
                controller.force_teardown();
            }
            assert!(controller.is_terminal_for_test());
            assert_eq!(controller.pending_count_for_test(), 0);
            assert!(TcpZeroCopy::is_quarantined_for_test(pointer));
            assert!(!controller.enable_for_test(1));
            assert!(!controller.begin_write(data.chain_length()));
            let (outcome, calls) =
                controller.write_after_ready_for_test(&data, true, [Ok(data.chain_length())]);
            assert!(matches!(outcome, SendOutcome::Written(9)));
            assert_eq!(calls, vec![false]);
        });
    }

    #[test]
    fn zero_copy_abandoned_preparation_quarantines_backing() {
        let backing = Vec::from(&b"panic-guard"[..]);
        let pointer = backing.as_ptr();
        let data = BufQueue::from_vec(backing, 11).expect("backing fits");
        let mut controller = zero_copy_controller(1);

        controller.abandon_prepared_send_for_test(&data);
        assert_eq!(controller.pending_count_for_test(), 0);
        assert!(TcpZeroCopy::is_quarantined_for_test(pointer));
    }

    #[test]
    fn zero_copy_inherited_socket_option_fallback_is_best_effort() {
        let (enabled, set_calls, get_calls) = TcpZeroCopy::inherited_enable_fallback_for_test();

        assert!(enabled);
        assert_eq!(set_calls, 2);
        assert_eq!(get_calls, 1);
    }

    #[test]
    fn zero_copy_below_threshold_uses_only_ordinary_write() {
        let mut controller = zero_copy_controller(16);
        let data = queue(&[b"short"]);
        let zero_copy = controller.begin_write(data.chain_length());

        let (outcome, calls) =
            controller.write_after_ready_for_test(&data, zero_copy, [Ok(data.chain_length())]);
        assert!(matches!(outcome, SendOutcome::Written(5)));
        assert_eq!(calls, vec![false]);
        assert_eq!(controller.pending_count_for_test(), 0);
    }

    type TransportCancellation = (Option<StreamId>, ByteEventType, HttpErrorCode, Vec<u8>);

    #[derive(Default)]
    struct TransportMessageLog {
        cancelled: RefCell<Vec<TransportCancellation>>,
    }

    impl HttpByteEventCallback for TransportMessageLog {
        fn on_byte_event(&self, _event: HttpByteEvent) {}

        fn on_byte_event_cancelled(&self, event: HttpByteEvent, error: HttpError) {
            self.cancelled.borrow_mut().push((
                event.stream_id,
                event.event_type,
                error.code(),
                error.message().to_vec(),
            ));
        }
    }

    fn transport_cancellation(
        stream: u64,
        event_type: ByteEventType,
        code: HttpErrorCode,
        message: &[u8],
    ) -> TransportCancellation {
        (
            Some(StreamId::new(stream)),
            event_type,
            code,
            message.to_vec(),
        )
    }

    /// The cancellations of the byte events that
    /// `transport_with_stream_byte_events` leaves in the stream, in order.
    fn stream_cancellations(code: HttpErrorCode, message: &[u8]) -> Vec<TransportCancellation> {
        [1, 3]
            .into_iter()
            .map(|stream| {
                transport_cancellation(stream, ByteEventType::CumulativeAck, code, message)
            })
            .collect()
    }

    fn drain_transport(
        context: &roxygen_runtime::worker::WorkerContext,
        worker: &WorkerHandle,
        control: &DrainControl,
    ) -> OwnedByteStream {
        control.allow_write();
        owned_from_stream(
            context,
            DrainStream {
                control: control.clone(),
                worker: worker.clone(),
            },
            SocketAddress::default(),
            SocketAddress::default(),
            None,
            limits(),
        )
        .unwrap()
    }

    /// A native transport whose stream holds the byte events of two completed
    /// writes, the first of them partly fired, and, when `unbound`, one more
    /// registration that no write has taken.
    async fn transport_with_stream_byte_events(
        context: &roxygen_runtime::worker::WorkerContext,
        worker: &WorkerHandle,
        control: &DrainControl,
        log: &Rc<TransportMessageLog>,
        unbound: bool,
    ) -> OwnedByteStream {
        control.allow_write();
        let events = CapableEventControl::default();
        let transport = owned_from_stream(
            context,
            CapableDrainStream {
                inner: DrainStream {
                    control: control.clone(),
                    worker: worker.clone(),
                },
                events: events.clone(),
            },
            SocketAddress::default(),
            SocketAddress::default(),
            None,
            limits(),
        )
        .unwrap();
        for (stream, bits, flags, payload) in [
            (
                1,
                ByteEventType::NicTx.bit() | ByteEventType::CumulativeAck.bit(),
                ByteEventWriteFlags {
                    timestamp_write: true,
                    timestamp_tx: true,
                    timestamp_ack: true,
                },
                &b"ping"[..],
            ),
            (
                3,
                ByteEventType::CumulativeAck.bit(),
                ByteEventWriteFlags {
                    timestamp_write: true,
                    timestamp_tx: false,
                    timestamp_ack: true,
                },
                &b"pong"[..],
            ),
        ] {
            transport
                .register_byte_event(
                    context,
                    HttpByteEventRegistration::new(Some(StreamId::new(stream)), bits, log),
                )
                .unwrap();
            transport
                .write_with_byte_events(
                    context,
                    queue(&[payload]),
                    flags,
                    Duration::ZERO,
                    CancellationToken::never(),
                )
                .await
                .unwrap();
        }
        events.notify(ByteEventType::NicTx, 8);
        if unbound {
            transport
                .register_byte_event(
                    context,
                    HttpByteEventRegistration::new(
                        Some(StreamId::new(5)),
                        ByteEventType::TransportWrite.bit(),
                        log,
                    ),
                )
                .unwrap();
        }
        assert!(log.cancelled.borrow().is_empty());
        transport
    }

    async fn wait_for_shutdown_pending(control: &DrainControl) {
        control
            .wait_for_action(|action| matches!(action, DrainAction::ShutdownPending(..)))
            .await;
    }

    async fn wait_for_stream_drop(control: &DrainControl) {
        control
            .wait_for_action(|action| matches!(action, DrainAction::Drop(..)))
            .await;
    }

    fn on_drain_worker(
        test: impl FnOnce(
            roxygen_runtime::worker::WorkerContext,
            WorkerHandle,
        ) -> LocalTransportFuture<()>
        + Send
        + 'static,
    ) {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::timeout(Duration::from_secs(5), async move {
                    let (worker, driver) = WorkerDriver::new(4).unwrap();
                    let stream_worker = worker.clone();
                    let call = worker
                        .call_local(move |context| test(context, stream_worker))
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                })
                .await
                .expect("native close paths finish within their bound");
            }));
    }

    #[test]
    fn tcp_retire_and_drain_cancel_byte_events_with_unchanged_codes_and_messages() {
        const TCP_RESET: &[u8] = b"transport reset cancelled pending byte event";
        const TCP_DROPPED: &[u8] = b"TCP transport owner was dropped";
        const TCP_CLOSED: &[u8] = b"transport closed before byte event";
        const RESET: &[u8] = b"byte-stream reset cancelled byte event";
        const DROPPED: &[u8] = b"byte-stream transport was dropped";
        const CLOSED: &[u8] = b"byte-stream closed before byte event";
        const SHUT_DOWN: &[u8] = b"byte-stream write side was shut down before byte event";
        on_drain_worker(|context, worker| {
            Box::pin(async move {
                // Reset: the stream's byte events, then the unbound registration.
                let control = DrainControl::default();
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, true)
                        .await;
                transport.close_with_reset(&context).unwrap();
                let mut expected =
                    stream_cancellations(HttpErrorCode::TRANSPORT_WRITE_ERROR, TCP_RESET);
                expected.push(transport_cancellation(
                    5,
                    ByteEventType::TransportWrite,
                    HttpErrorCode::TRANSPORT_WRITE_ERROR,
                    RESET,
                ));
                assert_eq!(*log.cancelled.borrow(), expected);
                drop(transport);
                wait_for_stream_drop(&control).await;
                assert_eq!(*log.cancelled.borrow(), expected);

                // Drop: the stream's byte events, then the unbound registration.
                let control = DrainControl::default();
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, true)
                        .await;
                drop(transport);
                let mut expected = stream_cancellations(HttpErrorCode::DROPPED, TCP_DROPPED);
                expected.push(transport_cancellation(
                    5,
                    ByteEventType::TransportWrite,
                    HttpErrorCode::DROPPED,
                    DROPPED,
                ));
                assert_eq!(*log.cancelled.borrow(), expected);
                wait_for_stream_drop(&control).await;
                assert_eq!(*log.cancelled.borrow(), expected);

                // Drop while a half-close drains: the drain keeps the stream,
                // and the drop cancels its byte events.
                let control = DrainControl::default();
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, true)
                        .await;
                transport.shutdown_write(&context).unwrap();
                let mut expected = vec![transport_cancellation(
                    5,
                    ByteEventType::TransportWrite,
                    HttpErrorCode::TRANSPORT_WRITE_ERROR,
                    SHUT_DOWN,
                )];
                assert_eq!(*log.cancelled.borrow(), expected);
                wait_for_shutdown_pending(&control).await;
                drop(transport);
                expected.extend(stream_cancellations(HttpErrorCode::DROPPED, TCP_DROPPED));
                assert_eq!(*log.cancelled.borrow(), expected);
                control.permit_shutdowns(1);
                wait_for_stream_drop(&control).await;
                assert_eq!(*log.cancelled.borrow(), expected);

                // Graceful close: the unbound registration immediately, the
                // stream's byte events when the drain retires the stream.
                let control = DrainControl::default();
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, true)
                        .await;
                transport.close(&context).unwrap();
                let mut expected = vec![transport_cancellation(
                    5,
                    ByteEventType::TransportWrite,
                    HttpErrorCode::CORO_CANCELLED,
                    CLOSED,
                )];
                assert_eq!(*log.cancelled.borrow(), expected);
                wait_for_shutdown_pending(&control).await;
                assert_eq!(*log.cancelled.borrow(), expected);
                control.permit_shutdowns(1);
                wait_for_stream_drop(&control).await;
                expected.extend(stream_cancellations(
                    HttpErrorCode::CORO_CANCELLED,
                    TCP_CLOSED,
                ));
                assert_eq!(*log.cancelled.borrow(), expected);
                drop(transport);
                assert_eq!(*log.cancelled.borrow(), expected);

                // Close after a completed half-close retires the stream immediately.
                let control = DrainControl::default();
                control.permit_shutdowns(1);
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, true)
                        .await;
                transport.shutdown_write(&context).unwrap();
                control
                    .wait_for_action(|action| matches!(action, DrainAction::ShutdownReady(..)))
                    .await;
                let mut expected = vec![transport_cancellation(
                    5,
                    ByteEventType::TransportWrite,
                    HttpErrorCode::TRANSPORT_WRITE_ERROR,
                    SHUT_DOWN,
                )];
                assert_eq!(*log.cancelled.borrow(), expected);
                transport.close(&context).unwrap();
                expected.extend(stream_cancellations(
                    HttpErrorCode::CORO_CANCELLED,
                    TCP_CLOSED,
                ));
                assert_eq!(*log.cancelled.borrow(), expected);
                drop(transport);
                wait_for_stream_drop(&control).await;
                assert_eq!(*log.cancelled.borrow(), expected);
            })
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn native_io_destruction_keeps_its_phase_on_graceful_shutdown_and_reset_paths() {
        #[derive(Clone, Copy, Debug)]
        enum Path {
            Graceful,
            ShutdownWriteThenDrop,
            Reset,
        }

        fn destroyed(state: &Rc<RefCell<RetirementProbeState>>) -> (usize, usize) {
            let state = state.borrow();
            (state.body_drops, state.field_drops)
        }

        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                time::timeout(
                Duration::from_secs(5),
                run_no_delay_worker(|context| {
                    Box::pin(async move {
                        for path in [Path::Graceful, Path::ShutdownWriteThenDrop, Path::Reset] {
                            let state = Rc::new(RefCell::new(RetirementProbeState::default()));
                            let transport = owned_from_stream(
                                &context,
                                RetirementProbe {
                                    field: RetirementField {
                                        state: Rc::clone(&state),
                                        owner: std::thread::current().id(),
                                    },
                                },
                                SocketAddress::default(),
                                SocketAddress::default(),
                                None,
                                limits(),
                            )
                            .unwrap();
                            let receipt = transport.retirement().unwrap();
                            state.borrow_mut().receipt = Some(receipt.clone());
                            let mut observing = Box::pin(receipt.wait_retired());
                            assert!(poll_once(observing.as_mut()).is_pending());
                            match path {
                                Path::Graceful => {
                                    transport.close(&context).unwrap();
                                    retirement_probe_phase(&state, |state| state.flush_polled)
                                        .await;
                                    assert_eq!(destroyed(&state), (0, 0), "{path:?}");
                                    release_retirement_probe(&state, false);
                                    retirement_probe_phase(&state, |state| state.shutdown_polled)
                                        .await;
                                    assert_eq!(destroyed(&state), (0, 0), "{path:?}");
                                    assert!(poll_once(observing.as_mut()).is_pending());
                                    release_retirement_probe(&state, true);
                                    assert_eq!(observing.await, Ok(()));
                                    assert_eq!(
                                        destroyed(&state),
                                        (1, 1),
                                        "the drain destroys the I/O when its shutdown completes, \
                                         before the handle drops",
                                    );
                                    drop(transport);
                                }
                                Path::ShutdownWriteThenDrop => {
                                    transport.shutdown_write(&context).unwrap();
                                    retirement_probe_phase(&state, |state| state.flush_polled)
                                        .await;
                                    release_retirement_probe(&state, false);
                                    retirement_probe_phase(&state, |state| state.shutdown_polled)
                                        .await;
                                    drop(transport);
                                    assert_eq!(
                                        destroyed(&state),
                                        (0, 0),
                                        "the half-close drain keeps the I/O after the handle drops",
                                    );
                                    assert!(poll_once(observing.as_mut()).is_pending());
                                    release_retirement_probe(&state, true);
                                    assert_eq!(observing.await, Ok(()));
                                    assert_eq!(destroyed(&state), (1, 1), "{path:?}");
                                }
                                Path::Reset => {
                                    transport.close_with_reset(&context).unwrap();
                                    assert_eq!(
                                        destroyed(&state),
                                        (1, 1),
                                        "reset destroys the I/O before it returns",
                                    );
                                    assert_eq!(observing.await, Ok(()));
                                    drop(transport);
                                }
                            }
                            assert_eq!(destroyed(&state), (1, 1), "{path:?}");
                            assert_eq!(receipt.wait_retired().await, Ok(()), "{path:?}");
                        }
                    })
                }),
            )
            .await
            .expect("bounded native close scopes and owned values");
            });
    }

    #[test]
    fn tcp_close_paths_without_byte_events_build_no_error() {
        on_drain_worker(|context, worker| {
            Box::pin(async move {
                let errors = close_path_errors_for_test;

                // A native stream without byte events.
                let control = DrainControl::default();
                let transport = drain_transport(&context, &worker, &control);
                let before = errors();
                transport.close_with_reset(&context).unwrap();
                drop(transport);
                wait_for_stream_drop(&control).await;
                assert_eq!(errors(), before, "native reset");

                let control = DrainControl::default();
                let transport = drain_transport(&context, &worker, &control);
                let before = errors();
                drop(transport);
                wait_for_stream_drop(&control).await;
                assert_eq!(errors(), before, "native drop");

                let control = DrainControl::default();
                let transport = drain_transport(&context, &worker, &control);
                let before = errors();
                transport.shutdown_write(&context).unwrap();
                wait_for_shutdown_pending(&control).await;
                drop(transport);
                control.permit_shutdowns(1);
                wait_for_stream_drop(&control).await;
                assert_eq!(errors(), before, "native drop during a half-close drain");

                let control = DrainControl::default();
                let transport = drain_transport(&context, &worker, &control);
                let before = errors();
                transport.close(&context).unwrap();
                wait_for_shutdown_pending(&control).await;
                control.permit_shutdowns(1);
                wait_for_stream_drop(&control).await;
                drop(transport);
                assert_eq!(errors(), before, "native graceful close");

                let control = DrainControl::default();
                control.permit_shutdowns(1);
                let transport = drain_transport(&context, &worker, &control);
                let before = errors();
                transport.shutdown_write(&context).unwrap();
                control
                    .wait_for_action(|action| matches!(action, DrainAction::ShutdownReady(..)))
                    .await;
                transport.close(&context).unwrap();
                drop(transport);
                wait_for_stream_drop(&control).await;
                assert_eq!(
                    errors(),
                    before,
                    "native close after a completed half-close"
                );

                // A real loopback TCP stream.
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                for path in 0..3 {
                    let transport = TcpTransport::connect(
                        &context,
                        address(destination),
                        limits(),
                        Duration::from_secs(1),
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                    let (_peer, _) = listener.accept().await.unwrap();
                    let receipt = transport.retirement().unwrap();
                    let before = errors();
                    match path {
                        0 => transport.close_with_reset(&context).unwrap(),
                        1 => transport.close(&context).unwrap(),
                        _ => transport.shutdown_write(&context).unwrap(),
                    }
                    drop(transport);
                    assert_eq!(receipt.wait_retired().await, Ok(()));
                    assert_eq!(errors(), before, "loopback TCP path {path}");
                }

                // An adopted stream.
                for path in 0..4 {
                    let (io, _peer) = tokio::io::duplex(64);
                    let transport = adopt_local(
                        &context,
                        EstablishedIo::new(
                            io,
                            TransportEndpoint::Unknown,
                            TransportEndpoint::Unknown,
                            None,
                        ),
                        limits(),
                    )
                    .unwrap();
                    let receipt = transport.retirement().unwrap();
                    let before = errors();
                    match path {
                        0 => transport.close_with_reset(&context).unwrap(),
                        1 => {}
                        2 => transport.close(&context).unwrap(),
                        _ => transport.shutdown_write(&context).unwrap(),
                    }
                    drop(transport);
                    assert_eq!(receipt.wait_retired().await, Ok(()));
                    assert_eq!(errors(), before, "adopted path {path}");
                }

                // With byte events in the stream, each path builds its error once.
                let control = DrainControl::default();
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, false)
                        .await;
                let before = errors();
                transport.close_with_reset(&context).unwrap();
                assert_eq!(errors(), before + 1, "native reset");
                drop(transport);
                wait_for_stream_drop(&control).await;
                assert_eq!(errors(), before + 1, "native reset");

                let control = DrainControl::default();
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, false)
                        .await;
                let before = errors();
                drop(transport);
                wait_for_stream_drop(&control).await;
                assert_eq!(errors(), before + 1, "native drop");

                let control = DrainControl::default();
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, false)
                        .await;
                let before = errors();
                transport.shutdown_write(&context).unwrap();
                wait_for_shutdown_pending(&control).await;
                assert_eq!(errors(), before);
                drop(transport);
                assert_eq!(
                    errors(),
                    before + 1,
                    "native drop during a half-close drain"
                );
                control.permit_shutdowns(1);
                wait_for_stream_drop(&control).await;
                assert_eq!(
                    errors(),
                    before + 1,
                    "native drop during a half-close drain"
                );

                let control = DrainControl::default();
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, false)
                        .await;
                let before = errors();
                transport.close(&context).unwrap();
                wait_for_shutdown_pending(&control).await;
                assert_eq!(errors(), before);
                control.permit_shutdowns(1);
                wait_for_stream_drop(&control).await;
                assert_eq!(errors(), before + 1, "native graceful close");
                drop(transport);
                assert_eq!(errors(), before + 1, "native graceful close");

                let control = DrainControl::default();
                control.permit_shutdowns(1);
                let log = Rc::new(TransportMessageLog::default());
                let transport =
                    transport_with_stream_byte_events(&context, &worker, &control, &log, false)
                        .await;
                let before = errors();
                transport.shutdown_write(&context).unwrap();
                control
                    .wait_for_action(|action| matches!(action, DrainAction::ShutdownReady(..)))
                    .await;
                assert_eq!(errors(), before);
                transport.close(&context).unwrap();
                assert_eq!(
                    errors(),
                    before + 1,
                    "native close after a completed half-close"
                );
                drop(transport);
                wait_for_stream_drop(&control).await;
                assert_eq!(
                    errors(),
                    before + 1,
                    "native close after a completed half-close"
                );
            })
        });
    }

    /// With the write side idle, a close shuts down at once and retires the transport before it
    /// returns, and so does a close that follows a half-close. The peer reads the bytes, then the
    /// FIN.
    #[test]
    fn idle_graceful_close_shuts_down_without_the_drain_task() {
        on_drain_worker(|context, _worker| {
            Box::pin(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let destination = listener.local_addr().unwrap();
                for half_close in [false, true] {
                    let transport = TcpTransport::connect(
                        &context,
                        address(destination),
                        limits(),
                        Duration::from_secs(1),
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                    let (mut peer, _) = listener.accept().await.unwrap();
                    transport
                        .write(
                            &context,
                            queue(&[b"done"]),
                            Duration::ZERO,
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                    let receipt = transport.retirement().unwrap();
                    let mut retired = Box::pin(receipt.wait_retired());
                    let activations = close_drain_activations_for_test();
                    let mut received = Vec::new();
                    if half_close {
                        transport.shutdown_write(&context).unwrap();
                        peer.read_to_end(&mut received).await.unwrap();
                        assert!(poll_once(retired.as_mut()).is_pending());
                    }
                    transport.close(&context).unwrap();
                    assert_eq!(poll_once(retired.as_mut()), Poll::Ready(Ok(())));
                    assert_eq!(close_drain_activations_for_test(), activations);
                    if !half_close {
                        peer.read_to_end(&mut received).await.unwrap();
                    }
                    assert_eq!(received, b"done");
                }
            })
        });
    }

    /// An adopted I/O's flush and shutdown run on the close drain, so `shutdown_write` and
    /// `close` return before the peer reads EOF and before the transport retires.
    #[test]
    fn adopted_io_graceful_close_shuts_down_on_the_drain_task() {
        on_drain_worker(|context, _worker| {
            Box::pin(async move {
                for half_close in [false, true] {
                    let (io, mut peer) = tokio::io::duplex(64);
                    let transport = adopt_local(
                        &context,
                        EstablishedIo::new(
                            io,
                            TransportEndpoint::Unknown,
                            TransportEndpoint::Unknown,
                            None,
                        ),
                        limits(),
                    )
                    .unwrap();
                    let receipt = transport.retirement().unwrap();
                    let mut retired = Box::pin(receipt.wait_retired());
                    let activations = close_drain_activations_for_test();
                    if half_close {
                        transport.shutdown_write(&context).unwrap();
                    } else {
                        transport.close(&context).unwrap();
                    }
                    assert_eq!(close_drain_activations_for_test(), activations + 1);
                    let mut received = Vec::new();
                    let mut eof = Box::pin(peer.read_to_end(&mut received));
                    assert!(poll_once(eof.as_mut()).is_pending());
                    assert!(poll_once(retired.as_mut()).is_pending());
                    assert_eq!(eof.await.unwrap(), 0);
                    if half_close {
                        transport.close(&context).unwrap();
                    }
                    assert_eq!(retired.await, Ok(()));
                }
            })
        });
    }

    mod native_write_queue {
        use std::time::Instant;

        use bytes::Bytes;
        use roxygen_runtime::host::Host;
        use roxygen_runtime::host::LocalFuture;
        use roxygen_runtime::host::LocalHost;
        use roxygen_runtime::host::timer::WheelTimer;
        use roxygen_runtime::host::timer::WheelWakeup;
        use roxygen_runtime::worker::WorkerContext;

        use super::*;
        use crate::byte_stream::write_deadline_batons_for_test;
        use crate::byte_stream::write_operations_for_test;
        use crate::byte_stream::write_progress_cells_for_test;
        use crate::byte_stream::write_registrations_for_test;
        use crate::tcp::held_queued_writes_for_test;
        use crate::tcp::io_write_futures_for_test;
        use crate::tcp_tls_tests::tcp_tls::owned_reader::with_accepted_tls;
        use crate::tcp_tls_tests::tcp_tls::owned_reader::with_observed_tcp;
        #[cfg(target_os = "linux")]
        use crate::tcp_zero_copy::send_iovec_arrays_for_test;

        /// The send and receive buffer size set on both ends of a `with_accepted_tcp` connection.
        /// Pinned buffers do not autotune, so what the connection holds while the peer does not
        /// read stays far below `STALLING_WRITE` whatever the host's TCP buffer settings and
        /// however much the connection has carried.
        const PINNED_SOCKET_BUFFER: u32 = 64 << 10;

        /// A TCP socket whose buffers are pinned to `PINNED_SOCKET_BUFFER`.
        fn pinned_socket() -> TcpSocket {
            let socket = TcpSocket::new_v4().unwrap();
            socket.set_send_buffer_size(PINNED_SOCKET_BUFFER).unwrap();
            socket.set_recv_buffer_size(PINNED_SOCKET_BUFFER).unwrap();
            socket
        }

        /// Runs `test` on a worker with an accepted TCP transport bounded by `limits` and the
        /// connecting peer's Tokio stream, both with pinned socket buffers.
        pub(super) fn with_accepted_tcp<F, Fut>(limits: ByteStreamLimits, test: F)
        where
            F: FnOnce(WorkerContext, OwnedByteStream, TcpStream) -> Fut + Send + 'static,
            Fut: Future<Output = ()> + 'static,
        {
            with_accepted_tcp_on(None, limits, test);
        }

        /// `with_accepted_tcp` on a worker with `host`, or with the Tokio host.
        fn with_accepted_tcp_on<F, Fut>(host: Option<Host>, limits: ByteStreamLimits, test: F)
        where
            F: FnOnce(WorkerContext, OwnedByteStream, TcpStream) -> Fut + Send + 'static,
            Fut: Future<Output = ()> + 'static,
        {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let listener = pinned_socket();
                    listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                    // Accepted sockets inherit the listener's buffers.
                    let listener = listener.listen(1).unwrap();
                    let peer = pinned_socket()
                        .connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    let (accepted, _) = listener.accept().await.unwrap();
                    let accepted = accepted.into_std().unwrap();
                    let (worker, driver) = match host {
                        Some(host) => WorkerDriver::with_host(8, host),
                        None => WorkerDriver::new(8),
                    }
                    .unwrap();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport =
                                TcpTransport::from_accepted(&context, accepted, limits).unwrap();
                            test(context, transport, peer).await;
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(10), call)
                        .await
                        .expect("the queue test is bounded")
                        .unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                }));
        }

        /// The write timeout the owned drivers get by default.
        const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

        struct ManualWakeup(Rc<Cell<Option<Instant>>>);

        impl WheelWakeup for ManualWakeup {
            fn arm(&self, deadline: Instant) {
                self.0.set(Some(deadline));
            }

            fn disarm(&self) {
                self.0.set(None);
            }
        }

        /// A host on the running `LocalSet` whose clock moves only when a test advances it, which
        /// counts its clock reads and times out on a wheel timer with a 1 ms tick. Its clock runs a
        /// day ahead of Tokio's.
        struct WheelClockHost {
            now: Cell<Instant>,
            reads: Cell<usize>,
            wheel: Rc<WheelTimer>,
            wakeup: Rc<Cell<Option<Instant>>>,
        }

        impl WheelClockHost {
            fn advance(&self, duration: Duration) {
                self.now.set(self.now.get() + duration);
                while let Some(wakeup) = self.wakeup.get()
                    && wakeup <= self.now.get()
                {
                    self.wakeup.set(None);
                    self.wheel.expire(self.now.get());
                }
            }

            fn reads(&self) -> usize {
                self.reads.get()
            }
        }

        impl LocalHost for WheelClockHost {
            fn spawn_local(&self, future: LocalFuture) {
                tokio::task::spawn_local(future);
            }

            fn now(&self) -> Instant {
                self.reads.set(self.reads.get() + 1);
                self.now.get()
            }

            fn sleep_until(&self, _deadline: Instant) -> LocalFuture {
                unreachable!("the wheel clock host times out only on its wheel")
            }

            fn yield_to_io(&self) -> LocalFuture {
                Box::pin(tokio::task::yield_now())
            }

            fn wheel_timer(&self) -> Option<Rc<WheelTimer>> {
                Some(Rc::clone(&self.wheel))
            }
        }

        std::thread_local! {
            static WHEEL_CLOCK_HOST: RefCell<Option<Rc<WheelClockHost>>> =
                const { RefCell::new(None) };
        }

        /// The running test's host. A worker command must be `Send`, so the `!Send` host reaches
        /// the test through its thread.
        fn wheel_clock_host() -> Rc<WheelClockHost> {
            WHEEL_CLOCK_HOST.with_borrow(|host| {
                Rc::clone(
                    host.as_ref()
                        .expect("the test runs on its wheel clock host"),
                )
            })
        }

        /// `with_accepted_tcp` on a worker whose host is a `WheelClockHost`.
        fn with_accepted_tcp_on_wheel_clock<F, Fut>(limits: ByteStreamLimits, test: F)
        where
            F: FnOnce(WorkerContext, OwnedByteStream, TcpStream) -> Fut + Send + 'static,
            Fut: Future<Output = ()> + 'static,
        {
            let now = Instant::now() + Duration::from_secs(86_400);
            let wakeup = Rc::new(Cell::new(None));
            let host = Rc::new(WheelClockHost {
                now: Cell::new(now),
                reads: Cell::new(0),
                wheel: WheelTimer::new(
                    Duration::from_millis(1),
                    now,
                    Box::new(ManualWakeup(Rc::clone(&wakeup))),
                ),
                wakeup,
            });
            WHEEL_CLOCK_HOST.set(Some(Rc::clone(&host)));
            with_accepted_tcp_on(Some(Host::new(host)), limits, test);
            WHEEL_CLOCK_HOST.set(None);
        }

        /// I/O write futures, write operations, progress cells and deadline batons built, and clock
        /// reads made, on this thread.
        fn write_costs() -> [usize; 5] {
            [
                io_write_futures_for_test(),
                write_operations_for_test(),
                write_progress_cells_for_test(),
                write_deadline_batons_for_test(),
                wheel_clock_host().reads(),
            ]
        }

        fn write_costs_since(before: [usize; 5]) -> [usize; 5] {
            let now = write_costs();
            std::array::from_fn(|index| now[index] - before[index])
        }

        /// Three timed writes that the socket takes whole, issued as the owned drivers issue them:
        /// through the transport's write queue when it offers one for the timeout, otherwise
        /// through `write`. The queue builds its one write operation and progress cell, and its
        /// writes build no I/O write future or deadline baton and do not read the clock.
        #[test]
        fn timed_queued_writes_build_no_io_write_future() {
            with_accepted_tcp_on_wheel_clock(limits(), |context, transport, mut peer| async move {
                // The first write waits until the new socket is reported writable.
                transport
                    .write(
                        &context,
                        queue(&[b"new "]),
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                let before = write_costs();
                let mut writer = transport
                    .write_queue(&context, 1024, WRITE_TIMEOUT, CancellationToken::never())
                    .unwrap();
                for chunk in [&b"one "[..], b"two ", b"six "] {
                    let written = match writer.as_mut() {
                        Some(writer) => {
                            writer.start_write(queue(&[chunk])).unwrap();
                            poll_fn(|context| writer.poll_complete(context))
                                .await
                                .result
                        }
                        None => {
                            transport
                                .write(
                                    &context,
                                    queue(&[chunk]),
                                    WRITE_TIMEOUT,
                                    CancellationToken::never(),
                                )
                                .await
                        }
                    };
                    assert_eq!(written.unwrap().bytes_written, 4);
                }
                assert_eq!(
                    write_costs_since(before),
                    [0, 1, 1, 0, 0],
                    "timed writes through the queue keep their I/O state in the backend, reuse its \
                     one operation slot and progress cell, and arm no deadline"
                );
                drop(writer);
                // Control: the single-write API builds an I/O future, a write operation and a
                // progress cell per timed write, and reads the clock at its first poll.
                let before = write_costs();
                transport
                    .write(
                        &context,
                        queue(&[b"ten "]),
                        WRITE_TIMEOUT,
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                assert_eq!(write_costs_since(before), [1, 1, 1, 0, 1]);
                let mut received = [0; 20];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"new one two six ten ");
                transport.close(&context).unwrap();
            });
        }

        /// Starts a timed write larger than the socket buffers on `transport`'s write queue and
        /// drives it until `peer` has received some of its bytes, so the queue holds it.
        async fn held_timed_write(
            context: &WorkerContext,
            transport: &OwnedByteStream,
            peer: &TcpStream,
            payload: &[u8],
            cancellation: CancellationToken,
        ) -> crate::byte_stream::OwnedWriteQueue {
            let mut writer = transport
                .write_queue(context, STALLING_WRITE, WRITE_TIMEOUT, cancellation)
                .unwrap()
                .expect("a timed TCP transport offers its native write queue");
            writer.start_write(queue(&[payload])).unwrap();
            stall_after_progress(&mut writer, peer).await;
            writer
        }

        /// A held timed write takes a timeout slot and arms it at its first pending poll, which
        /// reads the clock once. The deadline wakes the task that last polled the write and fails
        /// it as it fails a timed write: WRITE_TIMEOUT after the bytes the socket took, with the
        /// write retired, its slot released and the transport left open.
        #[test]
        fn a_held_timed_write_fails_at_its_deadline() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp_on_wheel_clock(limits, |context, transport, peer| async move {
                let host = wheel_clock_host();
                let idle = host.wheel.stats();
                let reads = host.reads();
                let mut writer = held_timed_write(
                    &context,
                    &transport,
                    &peer,
                    &pattern(STALLING_WRITE, 23),
                    CancellationToken::never(),
                )
                .await;
                assert_eq!(host.reads(), reads + 1, "the deadline reads the clock once");
                assert_eq!(host.wheel.stats().armed, idle.armed + 1);
                assert_eq!(host.wheel.stats().live_slots, idle.live_slots + 1);

                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                assert!(
                    writer
                        .poll_complete(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                host.advance(WRITE_TIMEOUT - Duration::from_millis(1));
                assert!(
                    !signal.take(),
                    "the write is not woken one millisecond short of its deadline"
                );
                host.advance(Duration::from_millis(1));
                assert!(signal.take(), "the deadline wakes the write's last poller");
                let Poll::Ready(receipt) = writer.poll_complete(&mut Context::from_waker(&waker))
                else {
                    panic!("the expired write delivers its receipt");
                };
                assert_eq!(receipt.requested_bytes, STALLING_WRITE);
                let error = receipt.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::WRITE_TIMEOUT);
                assert!(
                    error.bytes_written() > 0 && error.bytes_written() < STALLING_WRITE,
                    "the receipt reports the bytes the socket took: {}",
                    error.bytes_written(),
                );
                assert_eq!(host.wheel.stats().armed, idle.armed);
                assert_eq!(host.wheel.stats().live_slots, idle.live_slots);
                assert!(
                    !transport.has_pending_write(&context).unwrap(),
                    "the timed-out write is retired"
                );
                assert!(
                    writer.is_idle() && !writer.is_saturated(),
                    "a write timeout leaves the transport open, as a timed write's does"
                );
                transport.close_with_reset(&context).unwrap();
            });
        }

        /// A held timed write keeps its deadline through a graceful close, and its completion
        /// releases the deadline's slot.
        #[test]
        fn a_held_timed_write_keeps_its_deadline_until_it_completes() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp_on_wheel_clock(limits, |context, transport, mut peer| async move {
                let host = wheel_clock_host();
                let idle = host.wheel.stats();
                let payload = pattern(STALLING_WRITE, 29);
                let mut writer = held_timed_write(
                    &context,
                    &transport,
                    &peer,
                    &payload,
                    CancellationToken::never(),
                )
                .await;
                transport.close(&context).unwrap();
                assert_eq!(host.wheel.stats().armed, idle.armed + 1);
                let reader = async {
                    let mut received = Vec::new();
                    peer.read_to_end(&mut received).await.unwrap();
                    received
                };
                let (receipt, received) =
                    tokio::join!(poll_fn(|context| writer.poll_complete(context)), reader);
                assert_eq!(receipt.result.unwrap().bytes_written, STALLING_WRITE);
                assert!(
                    received == payload,
                    "the peer reads the whole write, then the FIN"
                );
                assert_eq!(
                    (host.wheel.stats().armed, host.wheel.stats().live_slots),
                    (idle.armed, idle.live_slots),
                    "the completion releases the deadline's slot"
                );
                host.advance(WRITE_TIMEOUT);
                assert_eq!(host.wheel.stats().fired, idle.fired);
            });
        }

        /// Dropping a queue that holds a timed write resets the transport, as for an untimed
        /// write, and releases the write's timeout slot.
        #[test]
        fn dropping_a_queue_with_a_held_timed_write_releases_its_slot() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp_on_wheel_clock(limits, |context, transport, mut peer| async move {
                let host = wheel_clock_host();
                let idle = host.wheel.stats();
                let writer = held_timed_write(
                    &context,
                    &transport,
                    &peer,
                    &pattern(STALLING_WRITE, 31),
                    CancellationToken::never(),
                )
                .await;
                drop(writer);
                assert_eq!(host.wheel.stats().armed, idle.armed);
                assert_eq!(host.wheel.stats().live_slots, idle.live_slots);
                assert!(!transport.has_pending_write(&context).unwrap());
                let mut drained = Vec::new();
                assert_eq!(
                    peer.read_to_end(&mut drained).await.unwrap_err().kind(),
                    io::ErrorKind::ConnectionReset,
                );
            });
        }

        /// A reset ends a held timed write, which releases its timeout slot at once, and the
        /// queue's next poll delivers the failure.
        #[test]
        fn a_reset_fails_a_held_timed_write_and_releases_its_deadline() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp_on_wheel_clock(limits, |context, transport, peer| async move {
                let host = wheel_clock_host();
                let idle = host.wheel.stats();
                let mut writer = held_timed_write(
                    &context,
                    &transport,
                    &peer,
                    &pattern(STALLING_WRITE, 37),
                    CancellationToken::never(),
                )
                .await;
                transport.close_with_reset(&context).unwrap();
                assert_eq!(
                    (host.wheel.stats().armed, host.wheel.stats().live_slots),
                    (idle.armed, idle.live_slots),
                );
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(
                    receipt.result.unwrap_err().code(),
                    HttpErrorCode::TRANSPORT_WRITE_ERROR
                );
            });
        }

        /// A wheel that stops under a held timed write cancels it, as it cancels a timed write's
        /// wait: CORO_CANCELLED, with the transport reset.
        #[test]
        fn a_stopped_wheel_cancels_a_held_timed_write() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp_on_wheel_clock(limits, |context, transport, mut peer| async move {
                let host = wheel_clock_host();
                let mut writer = held_timed_write(
                    &context,
                    &transport,
                    &peer,
                    &pattern(STALLING_WRITE, 41),
                    CancellationToken::never(),
                )
                .await;
                assert_eq!(host.wheel.stop(), 1, "the held write's deadline is armed");
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                let error = receipt.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                assert!(error.bytes_written() > 0);
                assert!(
                    writer.is_saturated(),
                    "the cancellation reset the transport"
                );
                let mut drained = Vec::new();
                assert_eq!(
                    peer.read_to_end(&mut drained).await.unwrap_err().kind(),
                    io::ErrorKind::ConnectionReset,
                );
            });
        }

        /// A cancellation requested before the queue observes an elapsed deadline cancels the held
        /// timed write, as it cancels a timed write whose wait has not observed its expiry:
        /// CORO_CANCELLED, with the transport reset and the write's slot released.
        #[test]
        fn a_cancellation_wins_over_an_unobserved_deadline_of_a_held_timed_write() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp_on_wheel_clock(limits, |context, transport, mut peer| async move {
                let host = wheel_clock_host();
                let idle = host.wheel.stats();
                let cancellation = CancellationSource::new();
                let mut writer = held_timed_write(
                    &context,
                    &transport,
                    &peer,
                    &pattern(STALLING_WRITE, 43),
                    cancellation.token(),
                )
                .await;
                host.advance(WRITE_TIMEOUT);
                assert_eq!(host.wheel.stats().fired, idle.fired + 1);
                cancellation.request_cancellation();
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                let error = receipt.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                assert!(error.bytes_written() > 0);
                assert!(
                    writer.is_saturated(),
                    "the cancellation reset the transport"
                );
                assert_eq!(
                    (host.wheel.stats().armed, host.wheel.stats().live_slots),
                    (idle.armed, idle.live_slots),
                );
                let mut drained = Vec::new();
                assert_eq!(
                    peer.read_to_end(&mut drained).await.unwrap_err().kind(),
                    io::ErrorKind::ConnectionReset,
                );
            });
        }

        #[test]
        fn tcp_transport_offers_an_untimed_or_timed_native_write_queue() {
            with_accepted_tcp(limits(), |context, transport, _peer| async move {
                let queue = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .expect("an untimed TCP transport offers its native write queue");
                assert!(queue.is_idle());
                assert!(
                    !queue.is_saturated(),
                    "an idle queue on an open transport is not saturated"
                );
                assert!(queue.can_write(1024));
                assert!(!queue.is_timed());
                let timed = transport
                    .write_queue(&context, 1024, WRITE_TIMEOUT, CancellationToken::never())
                    .unwrap()
                    .expect("a timed TCP transport offers its native write queue");
                assert!(timed.is_timed());
                assert!(
                    timed.is_idle() && !timed.is_saturated() && timed.can_write(1024),
                    "a timed queue reports capacity and saturation as an untimed one does"
                );
                drop((queue, timed));
                transport.close(&context).unwrap();
            });
        }

        /// TLS keeps the single-write API, which times each write, under a write timeout.
        #[test]
        fn a_tls_transport_offers_no_timed_write_queue() {
            with_accepted_tls(limits(), |context, transport, _peer, _| async move {
                assert!(
                    transport
                        .write_queue(&context, 1024, WRITE_TIMEOUT, CancellationToken::never())
                        .unwrap()
                        .is_none()
                );
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn queued_writes_reach_the_peer_with_ordered_receipts() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                writer.start_write(BufQueue::new(0)).unwrap();
                writer.start_write(queue(&[b"first "])).unwrap();
                let receipts = [
                    poll_fn(|context| writer.poll_complete(context)).await,
                    poll_fn(|context| writer.poll_complete(context)).await,
                ];
                assert_eq!(
                    receipts
                        .iter()
                        .map(|receipt| (
                            receipt.requested_bytes,
                            receipt.result.as_ref().unwrap().bytes_written
                        ))
                        .collect::<Vec<_>>(),
                    [(0, 0), (6, 6)],
                    "the empty submission's receipt comes first, then the write's",
                );
                writer.start_write(queue(&[b"sec", b"ond"])).unwrap();
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(receipt.requested_bytes, 6);
                assert_eq!(receipt.result.unwrap().bytes_written, 6);
                assert!(writer.is_idle());
                let mut received = [0; 12];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"first second");
                transport.close(&context).unwrap();
            });
        }

        /// Many times what a `with_accepted_tcp` connection holds while the peer does not read.
        const STALLING_WRITE: usize = 16 << 20;

        /// Polls `writer` once.
        async fn poll_once(
            writer: &mut crate::byte_stream::OwnedWriteQueue,
        ) -> Poll<crate::byte_stream::QueuedWriteCompletion> {
            poll_fn(|context| Poll::Ready(writer.poll_complete(context))).await
        }

        /// Drives `writer`'s outstanding write until `peer` has received some of its bytes; the
        /// write stays outstanding because `peer` does not read.
        async fn stall_after_progress(
            writer: &mut crate::byte_stream::OwnedWriteQueue,
            peer: &TcpStream,
        ) {
            let mut byte = [0];
            tokio::select! {
                _ = poll_fn(|context| writer.poll_complete(context)) => {
                    panic!("a write larger than the socket buffers completes only as the peer reads")
                }
                peeked = peer.peek(&mut byte) => assert_eq!(peeked.unwrap(), 1),
            }
        }

        #[test]
        fn an_outstanding_write_holds_capacity_and_saturates_the_queue() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .unwrap()
                    .unwrap();
                let payload = pattern(STALLING_WRITE, 3);
                writer.start_write(queue(&[&payload])).unwrap();
                assert!(
                    writer.is_saturated(),
                    "a started write is outstanding until it is polled to completion"
                );
                assert!(!writer.can_write(0) && !writer.can_write(1));
                assert!(poll_once(&mut writer).await.is_pending());
                assert!(writer.is_saturated());
                assert!(!writer.can_write(1));
                assert!(!writer.is_idle());
                let reader = async {
                    let mut received = vec![0; STALLING_WRITE];
                    peer.read_exact(&mut received).await.unwrap();
                    received
                };
                let (receipt, received) =
                    tokio::join!(poll_fn(|context| writer.poll_complete(context)), reader);
                assert_eq!(receipt.requested_bytes, STALLING_WRITE);
                assert_eq!(receipt.result.unwrap().bytes_written, STALLING_WRITE);
                assert!(
                    received == payload,
                    "the peer receives the payload in order"
                );
                assert!(!writer.is_saturated());
                assert!(writer.can_write(1));
                assert!(writer.is_idle());
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn unconsumed_receipts_bound_the_queue() {
            with_accepted_tcp(limits(), |context, transport, _peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                for _ in 0..8 {
                    assert!(writer.can_write(0));
                    writer.start_write(BufQueue::new(0)).unwrap();
                }
                assert!(
                    !writer.can_write(0) && !writer.can_write(1),
                    "eight unconsumed receipts fill the queue"
                );
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(receipt.result.unwrap().bytes_written, 0);
                assert!(
                    writer.can_write(1),
                    "consuming a receipt returns its capacity"
                );
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn receipt_storage_is_allocated_only_for_a_second_pending_receipt() {
            let size = size_of::<crate::byte_stream::OwnedWriteQueue>();
            assert!(
                size <= 256,
                "the boxed queue fits a 256-byte allocation; it takes {size} bytes"
            );
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                assert_eq!(writer.later_receipt_capacity_for_test(), 0);
                for payload in [&b"first "[..], b"second"] {
                    writer.start_write(queue(&[payload])).unwrap();
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(receipt.result.unwrap().bytes_written, payload.len());
                }
                writer.start_write(BufQueue::new(0)).unwrap();
                assert_eq!(
                    writer.later_receipt_capacity_for_test(),
                    0,
                    "one pending receipt at a time needs no storage"
                );
                writer.start_write(BufQueue::new(0)).unwrap();
                assert!(
                    writer.later_receipt_capacity_for_test() > 0,
                    "a second pending receipt allocates the storage"
                );
                for _ in 0..2 {
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(receipt.result.unwrap().bytes_written, 0);
                }
                assert!(writer.is_idle());
                let mut received = [0; 12];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"first second");
                transport.close(&context).unwrap();
            });
        }

        /// Seven empty submissions finish at entry, then a write larger than the socket buffers
        /// stays outstanding as the eighth receipt. A reset completes that write behind the
        /// older receipts, which frees its slot for another submission, and every receipt is
        /// delivered in submission order.
        #[test]
        fn a_write_outstanding_behind_finished_receipts_completes_in_order() {
            fn poll_now(
                writer: &mut crate::byte_stream::OwnedWriteQueue,
            ) -> Poll<crate::byte_stream::QueuedWriteCompletion> {
                writer.poll_complete(&mut Context::from_waker(Waker::noop()))
            }
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, _peer| async move {
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .unwrap()
                    .unwrap();
                for _ in 0..7 {
                    writer.start_write(BufQueue::new(0)).unwrap();
                }
                writer
                    .start_write(queue(&[&pattern(STALLING_WRITE, 13)]))
                    .unwrap();
                let refused = writer.start_write(BufQueue::new(0)).unwrap_err();
                assert_eq!(refused.code(), HttpErrorCode::INVALID_STATE_TRANSITION);

                transport.close_with_reset(&context).unwrap();
                let Poll::Ready(first) = poll_now(&mut writer) else {
                    panic!("a finished receipt is delivered at once");
                };
                assert_eq!(first.requested_bytes, 0);
                assert!(
                    writer.can_write(4),
                    "the reset write returned its capacity behind the older receipts"
                );
                writer.start_write(queue(&[b"late"])).unwrap();
                assert!(!writer.can_write(0), "eight receipts are pending again");

                let receipts: Vec<_> = std::iter::from_fn(|| match poll_now(&mut writer) {
                    Poll::Ready(receipt) => Some((
                        receipt.requested_bytes,
                        receipt
                            .result
                            .map(|info| info.bytes_written)
                            .map_err(|error| error.code()),
                    )),
                    Poll::Pending => None,
                })
                .collect();
                let failed = Err(HttpErrorCode::TRANSPORT_WRITE_ERROR);
                let mut expected = vec![(0, Ok(0)); 6];
                expected.extend([(STALLING_WRITE, failed), (4, failed)]);
                assert_eq!(receipts, expected);
                assert!(writer.is_idle());
            });
        }

        #[test]
        fn a_write_shut_transport_saturates_the_queue_and_fails_submissions() {
            with_accepted_tcp(limits(), |context, transport, _peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                transport.shutdown_write(&context).unwrap();
                assert!(
                    writer.is_saturated(),
                    "a transport whose write side is shut cannot write"
                );
                assert!(
                    writer.can_write(5),
                    "capacity does not hide terminal transport state"
                );
                writer.start_write(queue(&[b"after"])).unwrap();
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(receipt.requested_bytes, 5);
                let error = receipt.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::TRANSPORT_WRITE_ERROR);
                assert_eq!(error.bytes_written(), 0, "a zero-byte failure receipt");
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn a_reset_fails_the_outstanding_write_and_saturates_the_queue() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, peer| async move {
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .unwrap()
                    .unwrap();
                writer
                    .start_write(queue(&[&pattern(STALLING_WRITE, 5)]))
                    .unwrap();
                stall_after_progress(&mut writer, &peer).await;
                transport.close_with_reset(&context).unwrap();
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(receipt.requested_bytes, STALLING_WRITE);
                let error = receipt.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::TRANSPORT_WRITE_ERROR);
                assert!(
                    error.bytes_written() > 0 && error.bytes_written() < STALLING_WRITE,
                    "the receipt reports the bytes the socket took before the reset: {}",
                    error.bytes_written(),
                );
                assert!(writer.is_saturated(), "a reset transport cannot write");
                writer.start_write(queue(&[b"late"])).unwrap();
                let late = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(late.result.unwrap_err().bytes_written(), 0);
            });
        }

        #[test]
        fn a_graceful_close_finishes_the_outstanding_write_before_its_fin() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .unwrap()
                    .unwrap();
                let payload = pattern(STALLING_WRITE, 7);
                writer.start_write(queue(&[&payload])).unwrap();
                stall_after_progress(&mut writer, &peer).await;
                transport.close(&context).unwrap();
                let reader = async {
                    let mut received = Vec::new();
                    peer.read_to_end(&mut received).await.unwrap();
                    received
                };
                let (receipt, received) =
                    tokio::join!(poll_fn(|context| writer.poll_complete(context)), reader);
                assert_eq!(receipt.result.unwrap().bytes_written, STALLING_WRITE);
                assert!(
                    received == payload,
                    "the peer reads the whole write, then the FIN"
                );
            });
        }

        #[test]
        fn close_during_a_write_still_drains_after_it() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let payload = pattern(STALLING_WRITE, 9);
                let mut write = transport.write(
                    &context,
                    queue(&[&payload]),
                    Duration::ZERO,
                    CancellationToken::never(),
                );
                assert!(super::poll_once(write.as_mut()).is_pending());
                let activations = close_drain_activations_for_test();
                transport.close(&context).unwrap();
                assert_eq!(close_drain_activations_for_test(), activations + 1);
                let reader = async {
                    let mut received = Vec::new();
                    peer.read_to_end(&mut received).await.unwrap();
                    received
                };
                let (written, received) = tokio::join!(write, reader);
                assert_eq!(written.unwrap().bytes_written, STALLING_WRITE);
                assert!(
                    received == payload,
                    "the peer reads the whole write, then the FIN"
                );
            });
        }

        #[test]
        fn cancellation_fails_the_outstanding_write_and_resets_the_transport() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let cancellation = CancellationSource::new();
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        cancellation.token(),
                    )
                    .unwrap()
                    .unwrap();
                writer
                    .start_write(queue(&[&pattern(STALLING_WRITE, 11)]))
                    .unwrap();
                stall_after_progress(&mut writer, &peer).await;
                cancellation.request_cancellation();
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                let error = receipt.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                assert!(error.bytes_written() > 0);
                assert!(
                    writer.is_saturated(),
                    "the cancelled write reset the transport"
                );
                let mut drained = Vec::new();
                assert_eq!(
                    peer.read_to_end(&mut drained).await.unwrap_err().kind(),
                    io::ErrorKind::ConnectionReset,
                );
            });
        }

        #[test]
        fn a_cancellation_reset_whose_wake_panics_keeps_the_receipt_for_the_next_poll() {
            struct PanickingWake;
            impl Wake for PanickingWake {
                fn wake(self: Arc<Self>) {
                    panic!("the reset's wake panics");
                }
            }
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, peer| async move {
                let cancellation = CancellationSource::new();
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        cancellation.token(),
                    )
                    .unwrap()
                    .unwrap();
                // A write larger than the socket buffers stays outstanding past its first attempt.
                writer
                    .start_write(queue(&[&pattern(STALLING_WRITE, 31)]))
                    .unwrap();
                stall_after_progress(&mut writer, &peer).await;
                cancellation.request_cancellation();
                let waker = Waker::from(Arc::new(PanickingWake));
                let panic = catch_unwind(AssertUnwindSafe(|| {
                    writer.poll_complete(&mut Context::from_waker(&waker))
                }))
                .expect_err("the cancellation's reset wakes the polling task, which panics");
                assert_eq!(
                    panic.downcast_ref::<&str>(),
                    Some(&"the reset's wake panics")
                );
                let capacity = writer.can_write(1);
                let polled = writer.poll_complete(&mut Context::from_waker(Waker::noop()));
                assert_eq!(
                    (capacity, polled.is_ready()),
                    (false, true),
                    "the reset write holds the queue's slot until the next poll delivers its receipt",
                );
                let Poll::Ready(receipt) = polled else {
                    unreachable!("the receipt was delivered");
                };
                assert_eq!(receipt.requested_bytes, STALLING_WRITE);
                assert_eq!(
                    receipt.result.unwrap_err().code(),
                    HttpErrorCode::TRANSPORT_WRITE_ERROR,
                    "the next poll finds the transport reset",
                );
                assert!(writer.is_idle() && writer.is_saturated());
            });
        }

        #[test]
        fn dropping_the_queue_with_an_outstanding_write_resets_the_transport() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .unwrap()
                    .unwrap();
                writer
                    .start_write(queue(&[&pattern(STALLING_WRITE, 13)]))
                    .unwrap();
                stall_after_progress(&mut writer, &peer).await;
                drop(writer);
                assert!(
                    !transport.has_pending_write(&context).unwrap(),
                    "the abandoned write is retired"
                );
                let error = transport
                    .write(
                        &context,
                        queue(&[b"x"]),
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(
                    error.code(),
                    HttpErrorCode::TRANSPORT_WRITE_ERROR,
                    "the transport was reset, as for a dropped write future"
                );
                let mut drained = Vec::new();
                assert_eq!(
                    peer.read_to_end(&mut drained).await.unwrap_err().kind(),
                    io::ErrorKind::ConnectionReset,
                );
            });
        }

        #[test]
        fn submissions_without_capacity_or_over_the_bound_are_misuse() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 8, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let error = writer.start_write(queue(&[b"012345678"])).unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
                assert!(writer.is_idle(), "a refused submission leaves no receipt");
                writer.start_write(queue(&[b"01234567"])).unwrap();
                assert!(!writer.can_write(1));
                let error = writer.start_write(queue(&[b"8"])).unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(receipt.result.unwrap().bytes_written, 8);
                assert!(writer.is_idle(), "the refused submission left no receipt");
                let mut received = [0; 8];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"01234567");
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn a_stream_without_native_queue_support_offers_no_queue() {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(|context| async move {
                            let transport = owned_from_stream(
                                &context,
                                DrainStream {
                                    control: DrainControl::default(),
                                    worker: context.handle().clone(),
                                },
                                SocketAddress::new("127.0.0.1", 1000),
                                SocketAddress::new("127.0.0.1", 2000),
                                None,
                                limits(),
                            )
                            .unwrap();
                            assert!(
                                transport
                                    .write_queue(
                                        &context,
                                        1024,
                                        Duration::ZERO,
                                        CancellationToken::never(),
                                    )
                                    .unwrap()
                                    .is_none(),
                                "only TCP and TLS streams drive queued writes; others keep \
                                 the single-write API",
                            );
                            transport.close_with_reset(&context).unwrap();
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                }));
        }

        #[test]
        fn a_pending_queued_write_arms_no_deadline_baton() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .unwrap()
                    .unwrap();
                let batons = write_deadline_batons_for_test();
                writer
                    .start_write(queue(&[&pattern(STALLING_WRITE, 17)]))
                    .unwrap();
                stall_after_progress(&mut writer, &peer).await;
                assert_eq!(
                    write_deadline_batons_for_test(),
                    batons,
                    "an untimed queued write that pends arms no per-write deadline"
                );
                let drain = async {
                    let mut received = vec![0; STALLING_WRITE];
                    peer.read_exact(&mut received).await.unwrap();
                };
                let (receipt, ()) =
                    tokio::join!(poll_fn(|context| writer.poll_complete(context)), drain);
                receipt.result.unwrap();
                drop(writer);

                // Control: the single-write API arms one deadline for a write that pends.
                let mut write = transport.write(
                    &context,
                    queue(&[&pattern(STALLING_WRITE, 19)]),
                    Duration::ZERO,
                    CancellationToken::never(),
                );
                let mut byte = [0];
                tokio::select! {
                    _ = &mut write => panic!("the write completes only as the peer reads"),
                    peeked = peer.peek(&mut byte) => assert_eq!(peeked.unwrap(), 1),
                }
                assert_eq!(write_deadline_batons_for_test(), batons + 1);
                let drain = async {
                    let mut received = vec![0; STALLING_WRITE];
                    peer.read_exact(&mut received).await.unwrap();
                };
                let (written, ()) = tokio::join!(write, drain);
                written.unwrap();
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn queued_writes_reuse_one_progress_cell() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let cells = write_progress_cells_for_test();
                for chunk in [&b"one "[..], b"two "] {
                    writer.start_write(queue(&[chunk])).unwrap();
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(
                        receipt.result.unwrap().bytes_written,
                        4,
                        "each write counts its own progress"
                    );
                }
                assert_eq!(
                    write_progress_cells_for_test(),
                    cells,
                    "queued writes count their progress in the queue's one cell"
                );
                // Control: the single-write API builds one cell per write.
                transport
                    .write(
                        &context,
                        queue(&[b"six "]),
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                assert_eq!(write_progress_cells_for_test(), cells + 1);
                let mut received = [0; 12];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"one two six ");
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn queued_writes_build_no_io_write_future() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let futures = io_write_futures_for_test();
                for chunk in [&b"one "[..], b"two "] {
                    writer.start_write(queue(&[chunk])).unwrap();
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(receipt.result.unwrap().bytes_written, 4);
                }
                assert_eq!(
                    io_write_futures_for_test(),
                    futures,
                    "queued writes keep their I/O state in the backend, not in a boxed future"
                );
                // Control: the single-write API builds one I/O future per write.
                transport
                    .write(
                        &context,
                        queue(&[b"six "]),
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                assert_eq!(io_write_futures_for_test(), futures + 1);
                let mut received = [0; 12];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"one two six ");
                transport.close(&context).unwrap();
            });
        }

        /// Untimed TLS writes, issued as the owned drivers issue them (through the transport's
        /// write queue when it offers one, otherwise through the single-write API), keep their I/O
        /// state in the backend: three writes build no I/O write future and share the queue's one
        /// write operation and progress cell.
        #[test]
        fn queued_tls_writes_build_no_io_write_future() {
            with_accepted_tls(limits(), |context, transport, mut peer, _| async move {
                let counts = || {
                    (
                        io_write_futures_for_test(),
                        write_operations_for_test(),
                        write_progress_cells_for_test(),
                    )
                };
                let chunks = [&b"one "[..], b"two ", b"six "];
                let before = counts();
                match transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                {
                    Some(mut writer) => {
                        for chunk in chunks {
                            writer.start_write(queue(&[chunk])).unwrap();
                            let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                            assert_eq!(receipt.result.unwrap().bytes_written, 4);
                        }
                    }
                    None => {
                        for chunk in chunks {
                            let written = transport
                                .write(
                                    &context,
                                    queue(&[chunk]),
                                    Duration::ZERO,
                                    CancellationToken::never(),
                                )
                                .await
                                .unwrap();
                            assert_eq!(written.bytes_written, 4);
                        }
                    }
                }
                let after = counts();
                assert_eq!(
                    (after.0 - before.0, after.1 - before.1, after.2 - before.2),
                    (0, 1, 1),
                    "untimed TLS writes go through the native queue, which builds no I/O write \
                     future and reuses its one operation slot and progress cell",
                );
                // Control: the single-write API builds one of each per write.
                transport
                    .write(
                        &context,
                        queue(&[b"ten "]),
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                let control = counts();
                assert_eq!(
                    (
                        control.0 - after.0,
                        control.1 - after.1,
                        control.2 - after.2
                    ),
                    (1, 1, 1),
                );
                let mut received = [0; 16];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"one two six ten ");
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn a_tls_transport_offers_its_write_queue_only_for_untimed_writes() {
            with_accepted_tls(limits(), |context, transport, _peer, _| async move {
                let queue = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .expect("an untimed TLS transport offers its native write queue");
                assert!(queue.is_idle() && !queue.is_saturated() && queue.can_write(1024));
                assert!(
                    transport
                        .write_queue(
                            &context,
                            1024,
                            Duration::from_secs(5),
                            CancellationToken::never(),
                        )
                        .unwrap()
                        .is_none(),
                    "a write timeout keeps the single-write API, which times each write",
                );
                drop(queue);
                transport.close(&context).unwrap();
            });
        }

        /// A queue acquired for a larger maximum than the TLS transport's write bound gets a
        /// submission over that bound refused at entry. Like a write finished at entry, the
        /// refused submission holds the queue's capacity until a poll consumes its receipt, so a
        /// writer that waits for capacity observes the failure. The refusal writes nothing and
        /// leaves the transport writable.
        #[test]
        fn a_tls_submission_refused_at_entry_holds_capacity_until_its_receipt_is_consumed() {
            with_accepted_tls(limits(), |context, transport, mut peer, _| async move {
                let mut writer = transport
                    .write_queue(&context, 2048, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .expect("an untimed TLS transport offers its native write queue");
                writer.start_write(queue(&[&pattern(1025, 3)])).unwrap();
                assert!(
                    !writer.is_idle() && !writer.can_write(1),
                    "the refused submission holds its receipt and the queue's capacity"
                );
                let Poll::Ready(receipt) = poll_once(&mut writer).await else {
                    panic!("a submission refused at entry has its receipt at once");
                };
                assert_eq!(receipt.requested_bytes, 1025);
                let error = receipt.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::TRANSPORT_WRITE_ERROR);
                assert_eq!(error.bytes_written(), 0);
                assert!(
                    writer.is_idle() && writer.can_write(4) && !writer.is_saturated(),
                    "consuming the receipt returns the capacity of an open transport"
                );
                writer.start_write(queue(&[b"next"])).unwrap();
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(receipt.result.unwrap().bytes_written, 4);
                let mut received = [0; 4];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"next");
                transport.close(&context).unwrap();
            });
        }

        /// Many times what the TLS ciphertext staging and a `with_accepted_tls` connection hold
        /// while the peer does not read.
        const TLS_STALLING_WRITE: usize = 1 << 20;

        fn tls_stalling_limits() -> ByteStreamLimits {
            ByteStreamLimits::new(64, TLS_STALLING_WRITE, 8).unwrap()
        }

        /// A TLS write that fills the ciphertext staging is held: its first attempt, made with no
        /// waker, leaves it outstanding, and the queue's next poll registers the poller's waker
        /// for staging room. That waker is woken as the peer reads, every time the write waits
        /// again, and the write completes with its bytes in order. The completing poll does not
        /// wake it.
        #[test]
        fn a_tls_write_held_by_full_staging_completes_as_the_peer_reads() {
            with_accepted_tls(
                tls_stalling_limits(),
                |context, transport, mut peer, _| async move {
                    let mut writer = transport
                        .write_queue(
                            &context,
                            TLS_STALLING_WRITE,
                            Duration::ZERO,
                            CancellationToken::never(),
                        )
                        .unwrap()
                        .expect("an untimed TLS transport offers its native write queue");
                    let held = held_queued_writes_for_test();
                    let payload = pattern(TLS_STALLING_WRITE, 41);
                    writer.start_write(queue(&[&payload])).unwrap();
                    assert_eq!(
                        held_queued_writes_for_test(),
                        held + 1,
                        "the write's first attempt fills the staging and leaves it held"
                    );
                    let signal = Arc::new(WakeSignal::default());
                    let waker = Waker::from(Arc::clone(&signal));
                    assert!(
                        writer
                            .poll_complete(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    let drive = async {
                        loop {
                            time::timeout(Duration::from_secs(5), signal.wait())
                                .await
                                .expect("the peer's reads wake the held write's poller");
                            if let Poll::Ready(receipt) =
                                writer.poll_complete(&mut Context::from_waker(&waker))
                            {
                                assert!(
                                    !signal.take(),
                                    "the poll that completes the write does not wake its waker"
                                );
                                break receipt;
                            }
                        }
                    };
                    let reader = async {
                        let mut received = vec![0; TLS_STALLING_WRITE];
                        peer.read_exact(&mut received).await.unwrap();
                        received
                    };
                    let (receipt, received) = tokio::join!(drive, reader);
                    assert_eq!(receipt.result.unwrap().bytes_written, TLS_STALLING_WRITE);
                    assert!(
                        received == payload,
                        "the peer receives the payload in order"
                    );
                    transport.close(&context).unwrap();
                },
            );
        }

        /// Cancelling a held TLS write fails it at the queue's next poll and resets the
        /// transport, which poisons the TLS stream, as a cancelled single write does.
        #[test]
        fn a_cancellation_fails_a_held_tls_write_and_resets_the_transport() {
            with_accepted_tls(
                tls_stalling_limits(),
                |context, transport, mut peer, _| async move {
                    let cancellation = CancellationSource::new();
                    let mut writer = transport
                        .write_queue(
                            &context,
                            TLS_STALLING_WRITE,
                            Duration::ZERO,
                            cancellation.token(),
                        )
                        .unwrap()
                        .expect("an untimed TLS transport offers its native write queue");
                    writer
                        .start_write(queue(&[&pattern(TLS_STALLING_WRITE, 43)]))
                        .unwrap();
                    assert!(poll_once(&mut writer).await.is_pending());
                    cancellation.request_cancellation();
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    let error = receipt.result.unwrap_err();
                    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                    assert!(
                        error.bytes_written() > 0 && error.bytes_written() < TLS_STALLING_WRITE,
                        "the receipt reports the plaintext staged before the cancellation: {}",
                        error.bytes_written(),
                    );
                    assert!(
                        writer.is_saturated(),
                        "the cancelled write reset the transport"
                    );
                    drop(writer);
                    let late = transport
                        .write(
                            &context,
                            queue(&[b"x"]),
                            Duration::ZERO,
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap_err();
                    assert_eq!(late.code(), HttpErrorCode::TRANSPORT_WRITE_ERROR);
                    let mut drained = Vec::new();
                    assert_eq!(
                        peer.read_to_end(&mut drained).await.unwrap_err().kind(),
                        io::ErrorKind::ConnectionReset,
                    );
                },
            );
        }

        /// Shutting the write side down, or closing the transport, while the queue holds a TLS
        /// write lets the write finish first: the peer reads all of it, then close_notify.
        fn ending_a_held_tls_write(close: bool) {
            with_accepted_tls(
                tls_stalling_limits(),
                move |context, transport, mut peer, _| async move {
                    let mut writer = transport
                        .write_queue(
                            &context,
                            TLS_STALLING_WRITE,
                            Duration::ZERO,
                            CancellationToken::never(),
                        )
                        .unwrap()
                        .expect("an untimed TLS transport offers its native write queue");
                    let payload = pattern(TLS_STALLING_WRITE, 47);
                    writer.start_write(queue(&[&payload])).unwrap();
                    assert!(poll_once(&mut writer).await.is_pending());
                    if close {
                        transport.close(&context).unwrap();
                    } else {
                        transport.shutdown_write(&context).unwrap();
                    }
                    let reader = async {
                        let mut received = Vec::new();
                        peer.read_to_end(&mut received).await.unwrap();
                        received
                    };
                    let (receipt, received) =
                        tokio::join!(poll_fn(|context| writer.poll_complete(context)), reader);
                    assert_eq!(receipt.result.unwrap().bytes_written, TLS_STALLING_WRITE);
                    assert!(
                        received == payload,
                        "the peer reads the whole write, then close_notify"
                    );
                    if !close {
                        transport.close(&context).unwrap();
                    }
                },
            );
        }

        #[test]
        fn a_write_shutdown_finishes_a_held_tls_write_before_close_notify() {
            ending_a_held_tls_write(false);
        }

        #[test]
        fn a_graceful_close_finishes_a_held_tls_write_before_close_notify() {
            ending_a_held_tls_write(true);
        }

        #[test]
        fn queued_writes_reuse_the_queues_operation_slot() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let operations = write_operations_for_test();
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                for chunk in [&b"one "[..], b"two "] {
                    writer.start_write(queue(&[chunk])).unwrap();
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(receipt.result.unwrap().bytes_written, 4);
                }
                assert_eq!(
                    write_operations_for_test(),
                    operations + 1,
                    "a queue builds one write operation, its slot, and its writes reuse it"
                );
                drop(writer);
                // Control: the single-write API builds one write operation per write.
                transport
                    .write(
                        &context,
                        queue(&[b"six "]),
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                assert_eq!(write_operations_for_test(), operations + 2);
                let mut received = [0; 12];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"one two six ");
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn dropping_an_idle_queue_leaves_the_transport_open() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                writer.start_write(queue(&[b"one "])).unwrap();
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(receipt.result.unwrap().bytes_written, 4);
                drop(writer);
                drop(
                    transport
                        .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap(),
                );
                let written = transport
                    .write(
                        &context,
                        queue(&[b"two "]),
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    written.bytes_written, 4,
                    "dropping a queue with no outstanding write leaves the transport writable"
                );
                let mut received = [0; 8];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"one two ");
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn a_cancelled_queue_refuses_its_submission_and_resets_the_transport() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancellation = CancellationSource::new();
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, cancellation.token())
                    .unwrap()
                    .unwrap();
                cancellation.request_cancellation();
                writer.start_write(queue(&[b"late"])).unwrap();
                assert!(
                    !writer.is_idle() && !writer.can_write(1),
                    "the refused submission holds its receipt and the queue's capacity, but no \
                     write"
                );
                let receipt = poll_once(&mut writer).await;
                let Poll::Ready(receipt) = receipt else {
                    panic!("a submission refused at entry has its receipt at once");
                };
                assert_eq!(receipt.requested_bytes, 4);
                let error = receipt.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                assert_eq!(error.bytes_written(), 0);
                assert!(
                    writer.is_saturated(),
                    "the cancellation reset the transport"
                );
                let mut drained = Vec::new();
                assert_eq!(
                    peer.read_to_end(&mut drained).await.unwrap_err().kind(),
                    io::ErrorKind::ConnectionReset,
                );
            });
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn queued_writes_build_no_heap_iovec_array() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let arrays = send_iovec_arrays_for_test();
                for segments in [
                    [&b"o"[..], &b"n"[..], &b"e "[..]],
                    [&b"t"[..], &b"w"[..], &b"o "[..]],
                ] {
                    writer.start_write(queue(&segments)).unwrap();
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(receipt.result.unwrap().bytes_written, 4);
                }
                assert_eq!(
                    send_iovec_arrays_for_test(),
                    arrays,
                    "queued writes of a few segments pass their iovecs from the stack"
                );
                // Control: a write of more than 64 segments builds one heap iovec array.
                let many = [&b"x"[..]; 65];
                writer.start_write(queue(&many)).unwrap();
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(receipt.result.unwrap().bytes_written, 65);
                assert_eq!(send_iovec_arrays_for_test(), arrays + 1);
                let mut received = [0; 73];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received[..8], b"one two ");
                assert_eq!(&received[8..], [b'x'; 65]);
                transport.close(&context).unwrap();
            });
        }

        /// A reset of the transport wakes the task that polled the outstanding write, so that
        /// task observes the failure receipt without polling again for another reason.
        #[test]
        fn a_reset_wakes_the_task_awaiting_the_outstanding_write() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, peer| async move {
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .unwrap()
                    .unwrap();
                writer
                    .start_write(queue(&[&pattern(STALLING_WRITE, 17)]))
                    .unwrap();
                stall_after_progress(&mut writer, &peer).await;
                let wake = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&wake));
                assert!(
                    writer
                        .poll_complete(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                assert!(!wake.take(), "the stalled write has not woken its task");
                transport.close_with_reset(&context).unwrap();
                assert!(wake.take(), "the reset wakes the task awaiting the write");
                let Poll::Ready(receipt) = poll_once(&mut writer).await else {
                    panic!("the reset completes the outstanding write");
                };
                assert_eq!(
                    receipt.result.unwrap_err().code(),
                    HttpErrorCode::TRANSPORT_WRITE_ERROR
                );
            });
        }

        /// A cancellation requested from another thread wakes the task that last polled the
        /// outstanding write, which then observes the cancelled receipt and the reset transport.
        #[test]
        fn a_cancellation_from_another_thread_wakes_the_task_awaiting_the_outstanding_write() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let cancellation = CancellationSource::new();
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        cancellation.token(),
                    )
                    .unwrap()
                    .unwrap();
                writer
                    .start_write(queue(&[&pattern(STALLING_WRITE, 19)]))
                    .unwrap();
                stall_after_progress(&mut writer, &peer).await;
                let wake = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&wake));
                assert!(
                    writer
                        .poll_complete(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                assert!(!wake.take(), "the stalled write has not woken its task");
                std::thread::spawn(move || cancellation.request_cancellation())
                    .join()
                    .unwrap();
                time::timeout(Duration::from_secs(2), wake.wait())
                    .await
                    .expect("the cancellation wakes the task awaiting the write");
                let Poll::Ready(receipt) = poll_once(&mut writer).await else {
                    panic!("the cancellation completes the outstanding write");
                };
                assert_eq!(
                    receipt.result.unwrap_err().code(),
                    HttpErrorCode::CORO_CANCELLED
                );
                assert!(
                    writer.is_saturated(),
                    "the cancelled write reset the transport"
                );
                let mut drained = Vec::new();
                assert_eq!(
                    peer.read_to_end(&mut drained).await.unwrap_err().kind(),
                    io::ErrorKind::ConnectionReset,
                );
            });
        }

        /// Lets the reactor observe a new socket's writability, as it has by the time a
        /// connection that has read anything writes. Until then a send waits for readiness
        /// without attempting the socket.
        async fn observe_writability() {
            tokio::task::yield_now().await;
        }

        /// A submission to an idle queue goes out at entry when its first attempt finishes it.
        /// Its capacity and saturation still wait for the next poll, which delivers its receipt,
        /// as when that poll wrote it.
        #[test]
        fn a_submission_its_first_attempt_finishes_is_written_at_entry() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                observe_writability().await;
                writer.start_write(queue(&[b"thr", b"ough"])).unwrap();
                let mut received = [0; 7];
                time::timeout(Duration::from_secs(2), peer.read_exact(&mut received))
                    .await
                    .expect("the peer receives the submission before the queue is polled")
                    .unwrap();
                assert_eq!(&received, b"through");
                assert!(
                    !transport.has_pending_write(&context).unwrap(),
                    "a write finished at entry leaves no transport write pending"
                );
                assert!(
                    !writer.can_write(1) && writer.is_saturated() && !writer.is_idle(),
                    "capacity returns at the poll that delivers the receipt"
                );
                let Poll::Ready(receipt) = poll_once(&mut writer).await else {
                    panic!("the next poll delivers the finished write's receipt");
                };
                assert_eq!(receipt.requested_bytes, 7);
                assert_eq!(receipt.result.unwrap().bytes_written, 7);
                assert!(writer.can_write(1) && !writer.is_saturated() && writer.is_idle());
                transport.close(&context).unwrap();
            });
        }

        /// A write finished by its first attempt is never registered with the transport as an
        /// operation.
        #[test]
        fn writes_finished_at_entry_register_no_transport_write() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                observe_writability().await;
                let registrations = write_registrations_for_test();
                for chunk in [&b"one "[..], b"two "] {
                    writer.start_write(queue(&[chunk])).unwrap();
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(receipt.result.unwrap().bytes_written, 4);
                }
                assert_eq!(
                    write_registrations_for_test(),
                    registrations,
                    "writes finished at entry register no transport write"
                );
                drop(writer);
                // Control: the single-write API registers each write.
                transport
                    .write(
                        &context,
                        queue(&[b"six "]),
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap();
                assert_eq!(write_registrations_for_test(), registrations + 1);
                let mut received = [0; 12];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"one two six ");
                transport.close(&context).unwrap();
            });
        }

        /// A first attempt that the socket takes only part of leaves the rest of the write
        /// outstanding, registered once, and the queue's polls finish it in order.
        #[test]
        fn a_partial_first_attempt_leaves_the_rest_outstanding() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .unwrap()
                    .unwrap();
                let registrations = write_registrations_for_test();
                let payload = pattern(STALLING_WRITE, 23);
                observe_writability().await;
                writer.start_write(queue(&[&payload])).unwrap();
                let mut byte = [0];
                let peeked = time::timeout(Duration::from_secs(2), peer.peek(&mut byte))
                    .await
                    .expect("the first attempt sends what the socket takes before any poll")
                    .unwrap();
                assert_eq!(peeked, 1);
                assert!(
                    transport.has_pending_write(&context).unwrap(),
                    "the rest of the write is outstanding"
                );
                assert!(writer.is_saturated() && !writer.can_write(1) && !writer.is_idle());
                assert_eq!(
                    write_registrations_for_test(),
                    registrations + 1,
                    "the unfinished write is registered once"
                );
                assert!(poll_once(&mut writer).await.is_pending());
                let reader = async {
                    let mut received = vec![0; STALLING_WRITE];
                    peer.read_exact(&mut received).await.unwrap();
                    received
                };
                let (receipt, received) =
                    tokio::join!(poll_fn(|context| writer.poll_complete(context)), reader);
                assert_eq!(receipt.requested_bytes, STALLING_WRITE);
                assert_eq!(receipt.result.unwrap().bytes_written, STALLING_WRITE);
                assert!(
                    received == payload,
                    "the peer receives the payload in order"
                );
                assert_eq!(write_registrations_for_test(), registrations + 1);
                assert!(!writer.is_saturated() && writer.can_write(1) && writer.is_idle());
                transport.close(&context).unwrap();
            });
        }

        /// A first attempt against a full socket (`WouldBlock`) leaves the whole write outstanding.
        /// The poll that pends registers the polling task's waker, so the socket's writability
        /// wakes that task and the next poll finishes the write.
        #[test]
        fn a_first_attempt_that_would_block_leaves_the_write_to_the_queues_polls() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, mut observer| async move {
                    let mut writer = transport
                        .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    // Fill the socket behind the transport once the reactor has seen it
                    // writable, so that the first attempt's send would block.
                    observe_writability().await;
                    observer.set_nonblocking(true).unwrap();
                    let filler = pattern(64 << 10, 29);
                    let mut filled = 0;
                    loop {
                        match io::Write::write(&mut observer, &filler) {
                            Ok(written) => filled += written,
                            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                            Err(error) => panic!("filling the socket failed: {error}"),
                        }
                    }
                    writer.start_write(queue(&[b"after"])).unwrap();
                    assert!(
                        transport.has_pending_write(&context).unwrap(),
                        "a blocked first attempt leaves the write outstanding"
                    );
                    assert!(writer.is_saturated() && !writer.can_write(1));
                    let wake = Arc::new(WakeSignal::default());
                    let waker = Waker::from(Arc::clone(&wake));
                    assert!(
                        writer
                            .poll_complete(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    let mut received = vec![0; filled];
                    peer.read_exact(&mut received).await.unwrap();
                    time::timeout(Duration::from_secs(5), wake.wait())
                        .await
                        .expect("the socket's writability wakes the task that polled the write");
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(receipt.requested_bytes, 5);
                    assert_eq!(receipt.result.unwrap().bytes_written, 5);
                    let mut after = [0; 5];
                    peer.read_exact(&mut after).await.unwrap();
                    assert_eq!(&after, b"after");
                    assert!(writer.can_write(1) && writer.is_idle());
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A first attempt that fails delivers its failure receipt, with the bytes it wrote, at
        /// the next poll. Capacity waits for that poll.
        #[test]
        fn a_first_attempt_that_fails_delivers_its_receipt_at_the_next_poll() {
            with_observed_tcp(limits(), |context, transport, peer, observer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                #[expect(deprecated, reason = "Tokio's only linger-zero reset setter")]
                let linger = peer.set_linger(Some(Duration::ZERO));
                linger.unwrap();
                drop(peer);
                // The peer's reset has arrived once the socket reports it.
                observer.set_nonblocking(true).unwrap();
                while observer
                    .peek(&mut [0])
                    .is_err_and(|error| error.kind() == io::ErrorKind::WouldBlock)
                {
                    time::sleep(Duration::from_millis(1)).await;
                }
                observe_writability().await;
                writer.start_write(queue(&[b"lost"])).unwrap();
                assert!(!writer.can_write(1) && writer.is_saturated() && !writer.is_idle());
                let Poll::Ready(receipt) = poll_once(&mut writer).await else {
                    panic!("the next poll delivers the failed write's receipt");
                };
                assert_eq!(receipt.requested_bytes, 4);
                let error = receipt.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::TRANSPORT_WRITE_ERROR);
                assert_eq!(error.bytes_written(), 0);
                assert!(writer.can_write(1) && writer.is_idle());
                transport.close_with_reset(&context).unwrap();
            });
        }

        /// The queue's cancellation applies to its outstanding write. A write finished by its
        /// first attempt is not outstanding, so a later cancellation leaves its receipt and
        /// rejects the next submission at entry, as for an idle queue.
        #[test]
        fn a_cancellation_after_a_write_finished_at_entry_refuses_the_next_submission() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancellation = CancellationSource::new();
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, cancellation.token())
                    .unwrap()
                    .unwrap();
                observe_writability().await;
                writer.start_write(queue(&[b"done"])).unwrap();
                cancellation.request_cancellation();
                let Poll::Ready(receipt) = poll_once(&mut writer).await else {
                    panic!("the next poll delivers the finished write's receipt");
                };
                assert_eq!(receipt.result.unwrap().bytes_written, 4);
                assert!(
                    !writer.is_saturated(),
                    "the transport stays open until a submission observes the cancellation"
                );
                writer.start_write(queue(&[b"late"])).unwrap();
                let Poll::Ready(late) = poll_once(&mut writer).await else {
                    panic!("a submission refused at entry has its receipt at once");
                };
                let error = late.result.unwrap_err();
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                assert_eq!(error.bytes_written(), 0);
                assert!(writer.is_saturated(), "the refusal reset the transport");
                let mut received = [0; 4];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"done");
                let mut drained = Vec::new();
                assert_eq!(
                    peer.read_to_end(&mut drained).await.unwrap_err().kind(),
                    io::ErrorKind::ConnectionReset,
                );
            });
        }

        /// A first attempt that panics leaves the write outstanding. The panic surfaces from
        /// `start_write`, the write stays registered and holds the queue's capacity, and the
        /// next poll continues it.
        #[test]
        fn a_first_attempt_that_panics_leaves_the_write_outstanding() {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(|context| async move {
                            let written = Rc::new(RefCell::new(Vec::new()));
                            let transport = owned_from_stream(
                                &context,
                                FirstWritePanicStream {
                                    panicked: false,
                                    written: Rc::clone(&written),
                                },
                                SocketAddress::new("127.0.0.1", 1000),
                                SocketAddress::new("127.0.0.1", 2000),
                                None,
                                limits(),
                            )
                            .unwrap();
                            let mut writer = transport
                                .write_queue(
                                    &context,
                                    1024,
                                    Duration::ZERO,
                                    CancellationToken::never(),
                                )
                                .unwrap()
                                .expect("the stream offers the native write queue");
                            let panic = catch_unwind(AssertUnwindSafe(|| {
                                writer.start_write(queue(&[b"data"]))
                            }))
                            .expect_err("the first attempt's panic surfaces from the submission");
                            assert_eq!(
                                panic.downcast_ref::<&str>(),
                                Some(&"the first write attempt panics")
                            );
                            assert!(
                                transport.has_pending_write(&context).unwrap(),
                                "the panicked write stays registered"
                            );
                            assert!(
                                !writer.can_write(1) && writer.is_saturated() && !writer.is_idle()
                            );
                            let Poll::Ready(receipt) =
                                writer.poll_complete(&mut Context::from_waker(Waker::noop()))
                            else {
                                panic!("the next poll continues the write to its end");
                            };
                            assert_eq!(receipt.requested_bytes, 4);
                            assert_eq!(receipt.result.unwrap().bytes_written, 4);
                            assert_eq!(&*written.borrow(), b"data");
                            assert!(writer.can_write(1) && writer.is_idle());
                            transport.close_with_reset(&context).unwrap();
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                }));
        }

        /// A write finished by its first attempt is never held as backend write state, the
        /// record that an unfinished write keeps for the queue's polls to continue.
        #[test]
        fn writes_finished_at_entry_hold_no_backend_write_state() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                observe_writability().await;
                let held = held_queued_writes_for_test();
                for chunk in [&b"one "[..], b"two "] {
                    writer.start_write(queue(&[chunk])).unwrap();
                    let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(receipt.result.unwrap().bytes_written, 4);
                }
                assert_eq!(
                    held_queued_writes_for_test(),
                    held,
                    "writes finished at entry hold no backend write state"
                );
                let mut received = [0; 8];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"one two ");
                transport.close(&context).unwrap();
            });
        }

        /// A first attempt that leaves the write unfinished holds its backend state once, and
        /// the queue's polls continue that state to the write's end.
        #[test]
        fn an_unfinished_first_attempt_holds_its_backend_write_state_once() {
            let limits = ByteStreamLimits::new(64, STALLING_WRITE, 8).unwrap();
            with_accepted_tcp(limits, |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(
                        &context,
                        STALLING_WRITE,
                        Duration::ZERO,
                        CancellationToken::never(),
                    )
                    .unwrap()
                    .unwrap();
                let held = held_queued_writes_for_test();
                let payload = pattern(STALLING_WRITE, 31);
                observe_writability().await;
                writer.start_write(queue(&[&payload])).unwrap();
                assert!(transport.has_pending_write(&context).unwrap());
                assert_eq!(
                    held_queued_writes_for_test(),
                    held + 1,
                    "the unfinished write's state is held once"
                );
                assert!(poll_once(&mut writer).await.is_pending());
                let reader = async {
                    let mut received = vec![0; STALLING_WRITE];
                    peer.read_exact(&mut received).await.unwrap();
                    received
                };
                let (receipt, received) =
                    tokio::join!(poll_fn(|context| writer.poll_complete(context)), reader);
                assert_eq!(receipt.result.unwrap().bytes_written, STALLING_WRITE);
                assert!(
                    received == payload,
                    "the peer receives the payload in order"
                );
                assert_eq!(
                    held_queued_writes_for_test(),
                    held + 1,
                    "the queue's polls continue the held state"
                );
                transport.close(&context).unwrap();
            });
        }

        /// A write finished by its first attempt is not outstanding, so shutting the write side
        /// before the queue is polled half-closes immediately, after the write's bytes.
        #[test]
        fn a_shutdown_after_a_write_finished_at_entry_half_closes_after_its_bytes() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                observe_writability().await;
                writer.start_write(queue(&[b"last"])).unwrap();
                assert!(!transport.has_pending_write(&context).unwrap());
                transport.shutdown_write(&context).unwrap();
                let mut received = Vec::new();
                time::timeout(Duration::from_secs(2), peer.read_to_end(&mut received))
                    .await
                    .expect("the half-close follows the bytes without a poll of the queue")
                    .unwrap();
                assert_eq!(received, b"last");
                let Poll::Ready(receipt) = poll_once(&mut writer).await else {
                    panic!("the next poll delivers the finished write's receipt");
                };
                assert_eq!(receipt.result.unwrap().bytes_written, 4);
                transport.close(&context).unwrap();
            });
        }

        /// With zero-copy enabled, a submission finished by its first attempt is still sent
        /// with `MSG_ZEROCOPY`, and its bytes stay retained until the kernel's completion.
        #[cfg(target_os = "linux")]
        #[test]
        fn a_zero_copy_submission_finished_at_entry_retains_its_bytes_until_completion() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                // Before zero copy starts the write epoll's task, which the yield would run first.
                observe_writability().await;
                assert!(
                    transport.enable_zero_copy(&context, 1).unwrap(),
                    "loopback TCP supports MSG_ZEROCOPY"
                );
                writer.start_write(queue(&[b"zero"])).unwrap();
                assert!(!transport.has_pending_write(&context).unwrap());
                assert_eq!(
                    transport.zero_copy_pending_for_test(&context).unwrap(),
                    1,
                    "the zero-copy send retains its bytes until the kernel completes it"
                );
                let receipt = poll_fn(|context| writer.poll_complete(context)).await;
                assert_eq!(receipt.result.unwrap().bytes_written, 4);
                let mut received = [0; 4];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"zero");
                time::timeout(Duration::from_secs(2), async {
                    while transport.zero_copy_pending_for_test(&context).unwrap() != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the worker's write epoll releases the submitted bytes");
                transport.close(&context).unwrap();
            });
        }

        /// A stream that offers the native write queue, takes every byte it is given, and
        /// records the write timeouts it is prepared with.
        struct TimeoutProbeStream {
            timeouts: Rc<RefCell<Vec<Duration>>>,
            written: Rc<RefCell<Vec<u8>>>,
        }

        impl AsyncRead for TimeoutProbeStream {
            fn poll_read(
                self: Pin<&mut Self>,
                _context: &mut Context<'_>,
                _buffer: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Pending
            }
        }

        impl AsyncWrite for TimeoutProbeStream {
            fn poll_write(
                self: Pin<&mut Self>,
                _context: &mut Context<'_>,
                buffer: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.written.borrow_mut().extend_from_slice(buffer);
                Poll::Ready(Ok(buffer.len()))
            }

            fn poll_flush(
                self: Pin<&mut Self>,
                _context: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: Pin<&mut Self>,
                _context: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        impl TokioByteStream for TimeoutProbeStream {
            const WRITE_QUEUE: bool = true;

            fn prepare_reset(&self) {}

            fn prepare_write_timeout(&mut self, timeout: Duration) {
                self.timeouts.borrow_mut().push(timeout);
            }
        }

        /// Each submission prepares the stream with the queue's zero write timeout before its
        /// first attempt, as the single-write API prepares each write with its own.
        #[test]
        fn each_queued_submission_prepares_a_zero_write_timeout() {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(|context| async move {
                            let timeouts = Rc::new(RefCell::new(Vec::new()));
                            let written = Rc::new(RefCell::new(Vec::new()));
                            let transport = owned_from_stream(
                                &context,
                                TimeoutProbeStream {
                                    timeouts: Rc::clone(&timeouts),
                                    written: Rc::clone(&written),
                                },
                                SocketAddress::new("127.0.0.1", 1000),
                                SocketAddress::new("127.0.0.1", 2000),
                                None,
                                limits(),
                            )
                            .unwrap();
                            let mut writer = transport
                                .write_queue(
                                    &context,
                                    1024,
                                    Duration::ZERO,
                                    CancellationToken::never(),
                                )
                                .unwrap()
                                .expect("the stream offers the native write queue");
                            for chunk in [&b"one"[..], b"two"] {
                                writer.start_write(queue(&[chunk])).unwrap();
                                assert_eq!(
                                    timeouts.borrow().last(),
                                    Some(&Duration::ZERO),
                                    "the submission prepared its write timeout at entry"
                                );
                                let receipt =
                                    poll_fn(|context| writer.poll_complete(context)).await;
                                assert_eq!(receipt.result.unwrap().bytes_written, 3);
                            }
                            assert_eq!(*timeouts.borrow(), [Duration::ZERO, Duration::ZERO]);
                            assert_eq!(&*written.borrow(), b"onetwo");
                            // Control: the single-write API prepares its own timeout.
                            transport
                                .write(
                                    &context,
                                    queue(&[b"six"]),
                                    Duration::from_secs(5),
                                    CancellationToken::never(),
                                )
                                .await
                                .unwrap();
                            assert_eq!(
                                *timeouts.borrow(),
                                [Duration::ZERO, Duration::ZERO, Duration::from_secs(5)]
                            );
                            transport.close_with_reset(&context).unwrap();
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                }));
        }

        /// A stream that offers the native write queue. Each of its first `writes` writes takes
        /// the whole buffer it is given into `written`, and every later write fails. It counts
        /// its shutdowns and resets.
        struct ScriptedWriteStream {
            writes: usize,
            observed: ScriptedWrites,
        }

        /// What a test observes of its [`ScriptedWriteStream`].
        #[derive(Clone, Default)]
        struct ScriptedWrites {
            written: Rc<RefCell<Vec<u8>>>,
            shutdowns: Rc<Cell<usize>>,
            resets: Rc<Cell<usize>>,
        }

        impl AsyncRead for ScriptedWriteStream {
            fn poll_read(
                self: Pin<&mut Self>,
                _context: &mut Context<'_>,
                _buffer: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Pending
            }
        }

        impl AsyncWrite for ScriptedWriteStream {
            fn poll_write(
                mut self: Pin<&mut Self>,
                _context: &mut Context<'_>,
                buffer: &[u8],
            ) -> Poll<io::Result<usize>> {
                if self.writes == 0 {
                    return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
                }
                self.writes -= 1;
                self.observed.written.borrow_mut().extend_from_slice(buffer);
                Poll::Ready(Ok(buffer.len()))
            }

            fn poll_flush(
                self: Pin<&mut Self>,
                _context: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: Pin<&mut Self>,
                _context: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                let shutdowns = &self.observed.shutdowns;
                shutdowns.set(shutdowns.get() + 1);
                Poll::Ready(Ok(()))
            }
        }

        impl TokioByteStream for ScriptedWriteStream {
            const WRITE_QUEUE: bool = true;

            fn prepare_reset(&self) {
                let resets = &self.observed.resets;
                resets.set(resets.get() + 1);
            }
        }

        /// Runs `test` on a worker with a transport over a [`ScriptedWriteStream`] whose first
        /// `writes` writes succeed.
        fn with_scripted_stream<F, Fut>(writes: usize, test: F)
        where
            F: FnOnce(WorkerContext, OwnedByteStream, ScriptedWrites) -> Fut + Send + 'static,
            Fut: Future<Output = ()> + 'static,
        {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(move |context| async move {
                            let observed = ScriptedWrites::default();
                            let transport = owned_from_stream(
                                &context,
                                ScriptedWriteStream {
                                    writes,
                                    observed: observed.clone(),
                                },
                                SocketAddress::new("127.0.0.1", 1000),
                                SocketAddress::new("127.0.0.1", 2000),
                                None,
                                limits(),
                            )
                            .unwrap();
                            test(context, transport, observed).await;
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    call.await.unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                }));
        }

        std::thread_local! {
            /// What the next [`HookedOwner`] to drop on this thread runs.
            static OWNER_DROP_HOOK: RefCell<Option<Box<dyn FnOnce()>>> =
                const { RefCell::new(None) };
        }

        /// The owner of a `Bytes` segment, which runs this thread's `OWNER_DROP_HOOK` as it
        /// drops.
        struct HookedOwner(&'static [u8]);

        impl AsRef<[u8]> for HookedOwner {
            fn as_ref(&self) -> &[u8] {
                self.0
            }
        }

        impl Drop for HookedOwner {
            fn drop(&mut self) {
                let hook = OWNER_DROP_HOOK.with(|hook| hook.borrow_mut().take());
                if let Some(hook) = hook {
                    hook();
                }
            }
        }

        fn set_owner_drop_hook(hook: impl FnOnce() + 'static) {
            OWNER_DROP_HOOK.with(|slot| slot.replace(Some(Box::new(hook))));
        }

        /// A submission of `hooked`, in a segment that a [`HookedOwner`] owns, then `rest` in a
        /// segment of its own.
        fn hooked_submission(hooked: &'static [u8], rest: &[u8]) -> BufQueue {
            let mut data = BufQueue::new(hooked.len() + rest.len());
            data.push_bytes(Bytes::from_owner(HookedOwner(hooked)))
                .unwrap();
            if !rest.is_empty() {
                data.push_bytes(Bytes::copy_from_slice(rest)).unwrap();
            }
            data
        }

        /// A submission made while a first attempt writes, here from the drop of the owner of a
        /// segment the attempt wrote, is rejected as while the backend holds a write, so another
        /// write cannot land inside the attempt's bytes.
        #[test]
        fn a_submission_during_a_first_attempt_is_refused() {
            with_scripted_stream(usize::MAX, |context, transport, observed| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let mut nested = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let refused = Rc::new(Cell::new(None));
                let hook_refused = Rc::clone(&refused);
                set_owner_drop_hook(move || {
                    let submitted =
                        catch_unwind(AssertUnwindSafe(|| nested.start_write(queue(&[b"nested"]))));
                    hook_refused.set(Some(submitted.is_err()));
                });
                writer
                    .start_write(hooked_submission(b"head", b"tail"))
                    .unwrap();
                assert_eq!(
                    &*observed.written.borrow(),
                    b"headtail",
                    "no other write lands inside the attempt's bytes"
                );
                assert_eq!(
                    refused.get(),
                    Some(true),
                    "the submission during the attempt is refused"
                );
                let Poll::Ready(receipt) =
                    writer.poll_complete(&mut Context::from_waker(Waker::noop()))
                else {
                    panic!("the next poll delivers the finished write's receipt");
                };
                assert_eq!(receipt.result.unwrap().bytes_written, 8);
                transport.close_with_reset(&context).unwrap();
            });
        }

        /// A first attempt that fails, and whose unwritten bytes' owner panics as it drops,
        /// leaves the write outstanding. The panic surfaces from `start_write`, the write stays
        /// registered, and dropping the queue resets the transport.
        #[test]
        fn a_panic_dropping_a_failed_first_attempts_bytes_leaves_the_write_outstanding() {
            with_scripted_stream(0, |context, transport, observed| async move {
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                set_owner_drop_hook(|| panic!("the unwritten bytes' owner panics"));
                let panic = catch_unwind(AssertUnwindSafe(|| {
                    writer.start_write(hooked_submission(b"lost", b""))
                }))
                .expect_err("the owner's panic surfaces from the submission");
                assert_eq!(
                    panic.downcast_ref::<&str>(),
                    Some(&"the unwritten bytes' owner panics")
                );
                assert!(
                    transport.has_pending_write(&context).unwrap(),
                    "the write whose cleanup panicked stays registered"
                );
                assert!(!writer.can_write(1) && writer.is_saturated() && !writer.is_idle());
                assert_eq!(observed.resets.get(), 0);
                drop(writer);
                assert_eq!(
                    observed.resets.get(),
                    1,
                    "dropping the queue with its write outstanding resets the transport"
                );
                assert!(observed.written.borrow().is_empty());
            });
        }

        /// A shutdown requested while a first attempt writes, here from the drop of the owner of
        /// a segment the attempt wrote, is attempted as the write ends when the attempt then
        /// fails, as for a write the backend holds.
        #[test]
        fn a_shutdown_during_a_failed_first_attempt_is_attempted_as_the_write_ends() {
            with_scripted_stream(1, |context, transport, observed| async move {
                let transport = Rc::new(transport);
                let mut writer = transport
                    .write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let hook_transport = Rc::clone(&transport);
                let hook_context = context.clone();
                set_owner_drop_hook(move || {
                    hook_transport.shutdown_write(&hook_context).unwrap();
                });
                writer
                    .start_write(hooked_submission(b"head", b"tail"))
                    .unwrap();
                assert_eq!(&*observed.written.borrow(), b"head");
                assert_eq!(
                    observed.shutdowns.get(),
                    1,
                    "the shutdown is attempted as the failed write ends, before the submission returns"
                );
                let Poll::Ready(receipt) =
                    writer.poll_complete(&mut Context::from_waker(Waker::noop()))
                else {
                    panic!("the next poll delivers the failed write's receipt");
                };
                assert_eq!(receipt.result.unwrap_err().bytes_written(), 4);
                drop(writer);
                transport.close_with_reset(&context).unwrap();
            });
        }
    }

    mod owned_reader {
        use std::mem::ManuallyDrop;
        use std::task::RawWaker;
        use std::task::RawWakerVTable;

        use super::*;
        use crate::byte_stream::OwnedReader;
        use crate::byte_stream::read_operations_for_test;
        use crate::byte_stream::read_registrations_for_test;
        use crate::byte_stream::reader_wake_registrations_for_test;
        use crate::tcp::ReadRoom;
        use crate::tcp::free_read_rooms_for_test;
        use crate::tcp::io_read_futures_for_test;
        use crate::tcp::owned_read_copies_for_test;
        use crate::tcp_tls_tests::tcp_tls::native_write_queue::with_accepted_tcp;

        /// As `with_accepted_tcp`, with a peer that disables Nagle's algorithm and a clone of the
        /// accepted socket through which the test checks how many bytes are queued.
        pub(super) fn with_observed_tcp<F, Fut>(limits: ByteStreamLimits, test: F)
        where
            F: FnOnce(WorkerContext, OwnedByteStream, TcpStream, std::net::TcpStream) -> Fut
                + Send
                + 'static,
            Fut: Future<Output = ()> + 'static,
        {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let peer = TcpStream::connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    peer.set_nodelay(true).unwrap();
                    let (accepted, _) = listener.accept().await.unwrap();
                    let accepted = accepted.into_std().unwrap();
                    let observer = accepted.try_clone().unwrap();
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport =
                                TcpTransport::from_accepted(&context, accepted, limits).unwrap();
                            test(context, transport, peer, observer).await;
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(10), call)
                        .await
                        .expect("the reader test is bounded")
                        .unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                }));
        }

        /// Once a reader read's bytes are released, the next read reclaims the same buffer, so
        /// sequential reads make one first-buffer reservation, where a buffer per read would make
        /// three.
        #[test]
        fn tcp_reader_reads_reuse_one_reclaimed_buffer() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let reservations = tcp_first_reservations_for_test();
                let mut start = None;
                for chunk in [&b"one "[..], b"two ", b"six "] {
                    peer.write_all(chunk).await.unwrap();
                    reader.start_read(64, 64).unwrap();
                    let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    let front = read.data().front().unwrap().as_ptr() as usize;
                    assert_eq!(
                        *start.get_or_insert(front),
                        front,
                        "each read fills the reclaimed buffer from its start",
                    );
                    assert_eq!(read_bytes(read), chunk);
                }
                assert_eq!(
                    tcp_first_reservations_for_test(),
                    reservations + 1,
                    "the reads reuse the reader's one buffer",
                );
                transport.close(&context).unwrap();
            });
        }

        /// The TCP backend bounds a read's queue at the read's maximum, so a reader read whose
        /// bytes fit one allocation-size buffer returns that queue instead of moving its bytes into
        /// a new one, with the same bound, bytes and backing.
        #[test]
        fn tcp_reader_reads_within_their_bounds_keep_the_backends_queue() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let rebuilds = read_queue_rebuilds_for_test();
                for chunk in [&b"one "[..], b"two ", b"six "] {
                    peer.write_all(chunk).await.unwrap();
                    reader.start_read(64, 64).unwrap();
                    let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    assert_eq!(read.data().limit(), 64);
                    assert_eq!(read.data().remaining_capacity(), 60);
                    assert_eq!(read.data().backing_capacity_upper_bound(), Some(64));
                    assert_eq!(read_bytes(read), chunk);
                }
                assert_eq!(
                    read_queue_rebuilds_for_test(),
                    rebuilds,
                    "reader reads within their bounds keep the backend's queue",
                );
                transport.close(&context).unwrap();
            });
        }

        /// Through `read`, an ordinary TCP read within its bounds also returns the queue the
        /// backend built.
        #[test]
        fn tcp_reads_within_their_bounds_keep_the_backends_queue() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let rebuilds = read_queue_rebuilds_for_test();
                for chunk in [&b"one "[..], b"two ", b"six "] {
                    peer.write_all(chunk).await.unwrap();
                    let read = transport
                        .read(&context, 64, 64, Duration::ZERO, CancellationToken::never())
                        .await
                        .unwrap();
                    assert_eq!(read.data().limit(), 64);
                    assert_eq!(read.data().remaining_capacity(), 60);
                    assert_eq!(
                        read.data().backing_capacity_upper_bound(),
                        Some(64),
                        "a TCP read's first buffer has the allocation size",
                    );
                    assert_eq!(read_bytes(read), chunk);
                }
                assert_eq!(
                    read_queue_rebuilds_for_test(),
                    rebuilds,
                    "reads within their bounds keep the backend's queue",
                );
                transport.close(&context).unwrap();
            });
        }

        /// A TCP reader read that continues past its first buffer returns the buffers it gathered,
        /// unsplit, in the queue the backend built: a 64-byte burst read with a 7-byte allocation
        /// size comes back as 7 and 57 bytes on Linux, which sizes the continuation from the
        /// receive queue, and as 7, 7, 14, 28 and 8 bytes elsewhere, backed by the 64 bytes
        /// offered.
        #[test]
        fn a_tcp_reader_read_past_its_first_buffer_returns_its_gathered_buffers() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let burst = pattern(64, 5);
                    peer.write_all(&burst).await.unwrap();
                    wait_until_queued(&observer, burst.len()).await;
                    let rebuilds = read_queue_rebuilds_for_test();
                    reader.start_read(64, 7).unwrap();
                    let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    assert_eq!(read.data().limit(), 64);
                    let expected: &[usize] = if cfg!(target_os = "linux") {
                        &[7, 57]
                    } else {
                        &[7, 7, 14, 28, 8]
                    };
                    assert_eq!(
                        read.data()
                            .segments()
                            .map(|segment| segment.len())
                            .collect::<Vec<_>>(),
                        expected,
                        "the first offer, then the queued bytes or offers that double what was \
                         gathered, up to 64",
                    );
                    assert_eq!(read.data().backing_capacity_upper_bound(), Some(64));
                    assert!(read_bytes(read) == burst);
                    assert_eq!(read_queue_rebuilds_for_test(), rebuilds);
                    transport.close(&context).unwrap();
                },
            );
        }

        /// Through `read`, an ordinary TCP read of a 31_041-byte burst with a 4_000-byte allocation
        /// size returns the buffers it gathered, unsplit, in the queue the backend built. On Linux
        /// it gathers 4_000 bytes and then the 27_041 queued bytes, its offer of 27_042 bytes
        /// ending short. Elsewhere it gathers 4_000, 4_000, 8_000 and 15_041 bytes, its last offer
        /// of 16_000 bytes ending short. Either way the buffers are backed by the bytes offered.
        #[test]
        fn a_tcp_read_past_its_first_buffer_returns_the_buffers_it_gathered() {
            with_observed_tcp(
                ByteStreamLimits::new(65_536, 1024, 8).unwrap(),
                |context, transport, mut peer, observer| async move {
                    let burst = pattern(31_041, 9);
                    peer.write_all(&burst).await.unwrap();
                    wait_until_queued(&observer, burst.len()).await;
                    let rebuilds = read_queue_rebuilds_for_test();
                    let read = transport
                        .read(
                            &context,
                            65_536,
                            4_000,
                            Duration::ZERO,
                            CancellationToken::never(),
                        )
                        .await
                        .unwrap();
                    assert_eq!(read.data().limit(), 65_536);
                    let (expected, backing): (&[usize], usize) = if cfg!(target_os = "linux") {
                        (&[4_000, 27_041], 31_042)
                    } else {
                        (&[4_000, 4_000, 8_000, 15_041], 32_000)
                    };
                    assert_eq!(
                        read.data()
                            .segments()
                            .map(|segment| segment.len())
                            .collect::<Vec<_>>(),
                        expected,
                    );
                    assert_eq!(read.data().backing_capacity_upper_bound(), Some(backing));
                    assert!(read_bytes(read) == burst);
                    assert_eq!(read_queue_rebuilds_for_test(), rebuilds);
                    transport.close(&context).unwrap();
                },
            );
        }

        /// While earlier reads' bytes are held, a reader read fills the rest of their buffer as
        /// long as at least `MIN_READ_SIZE` (1_460) bytes of it are left, and otherwise takes a
        /// new `allocation_size` buffer. Each read's view reports its whole buffer as backing.
        #[test]
        fn tcp_reader_reads_fill_a_retained_buffers_tailroom() {
            let limits = ByteStreamLimits::new(8_000, 1024, 8).unwrap();
            with_observed_tcp(
                limits,
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let reservations = tcp_first_reservations_for_test();
                    // 2_000 and 540 bytes leave 1_460 bytes of the 4_000-byte buffer, which the
                    // third read still fills. Its 100 bytes leave 1_360, so the fourth takes a new
                    // buffer.
                    let mut held = Vec::new();
                    for (seed, length) in (0u8..).zip([2_000, 540, 100, 100]) {
                        let burst = pattern(length, seed);
                        peer.write_all(&burst).await.unwrap();
                        wait_until_queued(&observer, length).await;
                        reader.start_read(8_000, 4_000).unwrap();
                        let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                        assert_eq!(read.data().segment_count(), 1, "{length}");
                        assert_eq!(
                            read.data().backing_capacity_upper_bound(),
                            Some(4_000),
                            "a {length}-byte read's view pins its whole buffer",
                        );
                        assert!(read_bytes_ref(&read) == burst, "{length}");
                        held.push(read);
                    }
                    let starts: Vec<usize> = held
                        .iter()
                        .map(|read| read.data().front().unwrap().as_ptr() as usize)
                        .collect();
                    assert_eq!(
                        starts[1],
                        starts[0] + 2_000,
                        "the second read fills the held buffer's tailroom",
                    );
                    assert_eq!(
                        starts[2],
                        starts[0] + 2_540,
                        "1_460 bytes of tailroom are still filled",
                    );
                    assert!(
                        !(starts[0]..starts[0] + 4_000).contains(&starts[3]),
                        "1_360 bytes of tailroom are not",
                    );
                    assert_eq!(tcp_first_reservations_for_test(), reservations + 2);
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A first offer of partial tailroom that the read fills continues the read, as a full
        /// first buffer does, so one read still returns the whole burst.
        #[test]
        fn a_tcp_reader_read_that_fills_partial_tailroom_continues() {
            let limits = ByteStreamLimits::new(8_000, 1024, 8).unwrap();
            with_observed_tcp(
                limits,
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let first = pattern(2_000, 1);
                    peer.write_all(&first).await.unwrap();
                    wait_until_queued(&observer, first.len()).await;
                    reader.start_read(8_000, 4_000).unwrap();
                    let held = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    assert!(read_bytes_ref(&held) == first);
                    // `held` keeps the buffer, so 2_000 bytes of its tailroom are offered first.
                    let burst = pattern(5_000, 2);
                    peer.write_all(&burst).await.unwrap();
                    wait_until_queued(&observer, burst.len()).await;
                    reader.start_read(8_000, 4_000).unwrap();
                    let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    assert!(
                        read_bytes_ref(&read) == burst,
                        "one read returns the whole 5_000-byte burst",
                    );
                    drop(held);
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A reader read of an empty socket does not reserve a buffer. The first bytes reserve one.
        #[test]
        fn a_pending_tcp_reader_read_reserves_nothing_before_data() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let reservations = tcp_first_reservations_for_test();
                reader.start_read(64, 64).unwrap();
                assert!(
                    reader
                        .poll_read(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                assert_eq!(
                    tcp_first_reservations_for_test(),
                    reservations,
                    "a reader read that finds no data reserves no buffer",
                );
                peer.write_all(b"data").await.unwrap();
                let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                assert_eq!(read_bytes(read), b"data");
                assert_eq!(tcp_first_reservations_for_test(), reservations + 1);
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn tcp_reader_reads_build_no_io_read_future() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let futures = io_read_futures_for_test();
                for chunk in [&b"one "[..], b"two "] {
                    peer.write_all(chunk).await.unwrap();
                    reader.start_read(64, 64).unwrap();
                    let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    assert_eq!(read_bytes(read), chunk);
                }
                assert_eq!(
                    io_read_futures_for_test(),
                    futures,
                    "reader reads keep their I/O state in the backend, not in a boxed future",
                );
                // Control: the read API builds one I/O future per read.
                peer.write_all(b"six ").await.unwrap();
                let read = transport
                    .read(&context, 64, 64, Duration::ZERO, CancellationToken::never())
                    .await
                    .unwrap();
                assert_eq!(read_bytes(read), b"six ");
                assert_eq!(io_read_futures_for_test(), futures + 1);
                transport.close(&context).unwrap();
            });
        }

        /// A reader builds one read operation, its slot, and its reads reuse it, where an
        /// operation per read would build three.
        #[test]
        fn tcp_reader_reads_reuse_the_readers_operation_slot() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let operations = read_operations_for_test();
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                for chunk in [&b"one "[..], b"two ", b"six "] {
                    peer.write_all(chunk).await.unwrap();
                    reader.start_read(64, 64).unwrap();
                    let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    assert_eq!(read_bytes(read), chunk);
                }
                assert_eq!(
                    read_operations_for_test(),
                    operations + 1,
                    "a reader builds one read operation, its slot, and its reads reuse it",
                );
                drop(reader);
                // Control: the read API builds one read operation per read.
                peer.write_all(b"ten ").await.unwrap();
                let read = transport
                    .read(&context, 64, 64, Duration::ZERO, CancellationToken::never())
                    .await
                    .unwrap();
                assert_eq!(read_bytes(read), b"ten ");
                assert_eq!(read_operations_for_test(), operations + 2);
                transport.close(&context).unwrap();
            });
        }

        /// A reader read that ends unfinished, dropped or cancelled, releases its backend state,
        /// so the next read starts clean.
        #[test]
        fn an_unfinished_tcp_reader_read_releases_its_backend_state() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                for cancel in [false, true] {
                    let source = CancellationSource::new();
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, source.token())
                        .unwrap()
                        .unwrap();
                    reader.start_read(64, 64).unwrap();
                    assert!(
                        reader
                            .poll_read(&mut Context::from_waker(Waker::noop()))
                            .is_pending()
                    );
                    if cancel {
                        source.request_cancellation();
                        assert_eq!(
                            poll_fn(|context| reader.poll_read(context))
                                .await
                                .unwrap_err()
                                .code(),
                            HttpErrorCode::CORO_CANCELLED,
                        );
                    }
                    drop(reader);
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    peer.write_all(b"next").await.unwrap();
                    reader.start_read(64, 64).unwrap();
                    let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    assert_eq!(read_bytes(read), b"next", "cancelled: {cancel}");
                }
                transport.close(&context).unwrap();
            });
        }

        /// Dropping a reader whose read pends ends only that read. The pending read releases the
        /// reader's buffer to the thread's free list, so the next reader's read reclaims it instead
        /// of reserving one.
        #[test]
        fn dropping_a_pending_tcp_reader_read_keeps_the_readers_buffer() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                peer.write_all(b"one ").await.unwrap();
                reader.start_read(64, 64).unwrap();
                let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                let start = read.data().front().unwrap().as_ptr() as usize;
                assert_eq!(read_bytes(read), b"one ");
                assert_eq!(
                    free_read_rooms_for_test(),
                    0,
                    "a read that does not report the socket drained keeps its buffer",
                );
                let reservations = tcp_first_reservations_for_test();
                reader.start_read(64, 64).unwrap();
                assert!(
                    reader
                        .poll_read(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                assert_eq!(
                    free_read_rooms_for_test(),
                    1,
                    "the pending read leaves the buffer on the free list",
                );
                drop(reader);

                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                peer.write_all(b"two ").await.unwrap();
                reader.start_read(64, 64).unwrap();
                let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                assert_eq!(
                    read.data().front().unwrap().as_ptr() as usize,
                    start,
                    "the next read fills the kept buffer from its start",
                );
                assert_eq!(read_bytes(read), b"two ");
                assert_eq!(
                    tcp_first_reservations_for_test(),
                    reservations,
                    "the cancelled read's reader buffer outlives it",
                );
                transport.close(&context).unwrap();
            });
        }

        /// A read that drains the socket releases its buffer to the thread's free list, even while
        /// the read's bytes are held, so the idle transport does not hold a buffer. The next read
        /// takes the buffer back and fills its tailroom.
        #[test]
        fn a_drained_tcp_reader_read_releases_its_buffer() {
            let limits = ByteStreamLimits::new(8_000, 1024, 8).unwrap();
            with_observed_tcp(
                limits,
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let signal = Arc::new(WakeSignal::default());
                    let reservations = tcp_first_reservations_for_test();
                    let mut held = Vec::new();
                    for chunk in [&b"one "[..], b"two "] {
                        peer.write_all(chunk).await.unwrap();
                        wait_until_queued(&observer, chunk.len()).await;
                        let read = read_through(&mut reader, &signal, 8_000, 4_000)
                            .await
                            .unwrap();
                        assert!(reader.is_drained());
                        assert_eq!(free_read_rooms_for_test(), 1);
                        assert_eq!(read_bytes_ref(&read), chunk);
                        held.push(read);
                        signal.take();
                    }
                    let starts: Vec<usize> = held
                        .iter()
                        .map(|read| read.data().front().unwrap().as_ptr() as usize)
                        .collect();
                    assert_eq!(
                        starts[1],
                        starts[0] + 4,
                        "the second read fills the released buffer's tailroom",
                    );
                    assert_eq!(tcp_first_reservations_for_test(), reservations + 1);
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A buffer that one transport's drained read released, its bytes since dropped, is
        /// reclaimed by the next read of another transport on the same thread.
        #[test]
        fn a_tcp_reader_read_reclaims_a_buffer_that_another_transport_released() {
            with_observed_tcp(
                limits(),
                |context, first, mut first_peer, first_observer| async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let mut second_peer = TcpStream::connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    let accepted = listener.accept().await.unwrap().0.into_std().unwrap();
                    let second_observer = accepted.try_clone().unwrap();
                    let second = TcpTransport::from_accepted(&context, accepted, limits()).unwrap();
                    let signal = Arc::new(WakeSignal::default());

                    let reservations = tcp_first_reservations_for_test();
                    let mut reader = first
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    drain_once(&mut reader, &signal, &mut first_peer, &first_observer).await;
                    assert_eq!(tcp_first_reservations_for_test(), reservations + 1);
                    let start = last_tcp_first_reservation_for_test().unwrap();

                    let mut reader = second
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    second_peer.write_all(b"two ").await.unwrap();
                    wait_until_queued(&second_observer, 4).await;
                    let read = read_through(&mut reader, &signal, 64, 64).await.unwrap();
                    assert_eq!(
                        read.data().front().unwrap().as_ptr() as usize,
                        start,
                        "the second transport fills the first one's buffer from its start",
                    );
                    assert_eq!(read_bytes(read), b"two ");
                    assert_eq!(tcp_first_reservations_for_test(), reservations + 1);
                    first.close(&context).unwrap();
                    second.close(&context).unwrap();
                },
            );
        }

        /// Runs `test` on a current-thread runtime with an accepted TCP stream and its peer.
        fn with_tcp_pair<F, Fut>(test: F)
        where
            F: FnOnce(TcpStream, TcpStream) -> Fut,
            Fut: Future<Output = ()>,
        {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let peer = TcpStream::connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    let (stream, _) = listener.accept().await.unwrap();
                    test(stream, peer).await;
                });
        }

        /// Has `peer` write `data`, then reads it from `stream` with a first poll into `room`.
        async fn read_data_through_room(
            stream: &mut TcpStream,
            peer: &mut TcpStream,
            room: &mut ReadRoom,
        ) -> BufQueue {
            peer.write_all(b"data").await.unwrap();
            let mut read = OwnedRead::new(4_000);
            let eof = time::timeout(
                Duration::from_secs(5),
                poll_fn(|context| stream.poll_read_reusing(context, 4_000, 4_000, &mut read, room)),
            )
            .await
            .expect("a TCP read of queued bytes completes")
            .unwrap();
            assert!(!eof);
            let data = read.into_data().unwrap();
            assert_eq!(data.front().unwrap().as_ref(), b"data");
            data
        }

        fn start_of(data: &BufQueue) -> usize {
            data.front().unwrap().as_ptr() as usize
        }

        /// A dropped room releases its buffer to the thread's free list, which keeps at most 16.
        #[test]
        fn dropped_read_rooms_fill_a_bounded_free_list() {
            with_tcp_pair(|mut stream, mut peer| async move {
                let mut rooms: Vec<ReadRoom> = (0..17).map(|_| ReadRoom::default()).collect();
                for room in &mut rooms {
                    read_data_through_room(&mut stream, &mut peer, room).await;
                }
                assert_eq!(
                    free_read_rooms_for_test(),
                    0,
                    "each room keeps its buffer between reads",
                );
                drop(rooms.pop());
                assert_eq!(free_read_rooms_for_test(), 1);
                drop(rooms);
                assert_eq!(free_read_rooms_for_test(), 16);
            });
        }

        /// A room without a buffer takes the latest free buffer that it can reclaim whole, ahead
        /// of a later one whose bytes are still held. With only the held one free, it fills that
        /// one's tailroom.
        #[test]
        fn a_read_room_takes_a_reclaimable_free_buffer_ahead_of_a_held_one() {
            with_tcp_pair(|mut stream, mut peer| async move {
                let mut first = ReadRoom::default();
                let mut second = ReadRoom::default();
                read_data_through_room(&mut stream, &mut peer, &mut first).await;
                let reclaimable = last_tcp_first_reservation_for_test().unwrap();
                let held = read_data_through_room(&mut stream, &mut peer, &mut second).await;
                drop(first);
                drop(second);
                assert_eq!(free_read_rooms_for_test(), 2);
                let reservations = tcp_first_reservations_for_test();

                let mut room = ReadRoom::default();
                let data = read_data_through_room(&mut stream, &mut peer, &mut room).await;
                assert_eq!(
                    start_of(&data),
                    reclaimable,
                    "the read fills the reclaimed buffer from its start",
                );
                let mut room = ReadRoom::default();
                let data = read_data_through_room(&mut stream, &mut peer, &mut room).await;
                assert_eq!(
                    start_of(&data),
                    start_of(&held) + 4,
                    "the read fills the held buffer's tailroom",
                );
                assert_eq!(tcp_first_reservations_for_test(), reservations);
            });
        }

        type ReaderWakerDropHook = RefCell<Option<Box<dyn FnOnce()>>>;

        thread_local! {
            static ON_READER_WAKER_DROP: ReaderWakerDropHook = const { RefCell::new(None) };
            static READER_WAKER_WOKEN: Cell<bool> = const { Cell::new(false) };
        }

        const READER_WAKER: RawWakerVTable = RawWakerVTable::new(
            clone_reader_waker,
            wake_reader_waker,
            wake_reader_waker,
            drop_reader_waker,
        );

        fn clone_reader_waker(_data: *const ()) -> RawWaker {
            RawWaker::new(std::ptr::null(), &READER_WAKER)
        }

        /// Records the wake in this thread's `READER_WAKER_WOKEN`.
        fn wake_reader_waker(_data: *const ()) {
            READER_WAKER_WOKEN.with(|woken| woken.set(true));
        }

        /// Runs this thread's `ON_READER_WAKER_DROP` hook, once, at the first drop of a
        /// `reader_waker` clone.
        fn drop_reader_waker(_data: *const ()) {
            let hook = ON_READER_WAKER_DROP.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook {
                hook();
            }
        }

        fn reader_waker() -> Waker {
            // SAFETY: the vtable ignores its null data pointer and owns no data. Each callback
            // accesses only the invoking thread's hook or wake record, so the waker is valid on
            // any thread.
            unsafe { Waker::from_raw(clone_reader_waker(std::ptr::null())) }
        }

        /// Parks a first reader's read under `reader_waker`. When the dropped reader cancels that
        /// read, releasing `reader_waker` starts a second reader's read on the same transport,
        /// then panics if `panic_after_start`. The replacement read survives the old read's
        /// cleanup and reads the next bytes. A `cancellable` first reader's wake registration
        /// also holds `reader_waker` clones.
        fn replacement_during_reader_drop(panic_after_start: bool, cancellable: bool) {
            with_accepted_tcp(limits(), move |context, transport, mut peer| async move {
                let cancellation = CancellationSource::new();
                let token = if cancellable {
                    cancellation.token()
                } else {
                    CancellationToken::never()
                };
                let mut first = transport
                    .reader(&context, Duration::ZERO, token)
                    .unwrap()
                    .unwrap();
                let second = Rc::new(RefCell::new(
                    transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap(),
                ));
                let started = Rc::new(Cell::new(false));
                first.start_read(64, 64).unwrap();
                let waker = reader_waker();
                {
                    let mut reading = std::pin::pin!(coop::unconstrained(poll_fn(|context| {
                        first.poll_read(context)
                    })));
                    assert!(
                        reading
                            .as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                }
                ON_READER_WAKER_DROP.with(|slot| {
                    let second = Rc::clone(&second);
                    let started = Rc::clone(&started);
                    assert!(
                        slot.replace(Some(Box::new(move || {
                            second.borrow_mut().start_read(64, 64).unwrap();
                            started.set(true);
                            assert!(!panic_after_start, "replacement admitted before panic");
                        })))
                        .is_none()
                    );
                });
                let result = catch_unwind(AssertUnwindSafe(|| drop(first)));
                assert!(
                    started.get(),
                    "socket waker release admitted the replacement"
                );
                if panic_after_start {
                    let panic = result.expect_err("the cancellation callback panics");
                    assert_eq!(
                        panic.downcast_ref::<&'static str>(),
                        Some(&"replacement admitted before panic")
                    );
                } else {
                    result.expect("dropping the first reader preserves its replacement");
                }
                assert!(transport.has_pending_read(&context).unwrap());
                peer.write_all(b"replacement").await.unwrap();
                let read = poll_fn(|context| second.borrow_mut().poll_read(context))
                    .await
                    .unwrap();
                assert_eq!(read_bytes(read), b"replacement");
                assert!(!transport.has_pending_read(&context).unwrap());
                transport.close(&context).unwrap();
            });
        }

        #[test]
        fn dropping_a_tcp_reader_can_admit_a_replacement_read() {
            replacement_during_reader_drop(false, false);
        }

        #[test]
        fn tcp_reader_cancellation_panic_preserves_a_replacement_read() {
            replacement_during_reader_drop(true, false);
        }

        #[test]
        fn dropping_a_cancellable_tcp_reader_can_admit_a_replacement_read() {
            replacement_during_reader_drop(false, true);
        }

        #[test]
        fn cancellable_tcp_reader_cancellation_panic_preserves_a_replacement_read() {
            replacement_during_reader_drop(true, true);
        }

        /// A read that observes its reader's cancellation in a poll cancels its socket read,
        /// whose `reader_waker` release starts a second reader's read and panics. The first
        /// reader keeps its unfinished operation; dropping it afterwards leaves the
        /// replacement read registered, and the replacement reads the next bytes.
        #[test]
        fn dropping_a_reader_after_cancellation_poll_panics_preserves_its_replacement() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let source = CancellationSource::new();
                let mut first = transport
                    .reader(&context, Duration::ZERO, source.token())
                    .unwrap()
                    .unwrap();
                peer.write_all(b"seed").await.unwrap();
                first.start_read(64, 64).unwrap();
                let read = poll_fn(|context| first.poll_read(context)).await.unwrap();
                assert_eq!(read_bytes(read), b"seed");

                let second = Rc::new(RefCell::new(
                    transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap(),
                ));
                let started = Rc::new(Cell::new(false));
                first.start_read(64, 64).unwrap();
                source.request_cancellation();
                let waker = reader_waker();
                ON_READER_WAKER_DROP.with(|slot| {
                    let second = Rc::clone(&second);
                    let started = Rc::clone(&started);
                    assert!(
                        slot.replace(Some(Box::new(move || {
                            second.borrow_mut().start_read(64, 64).unwrap();
                            started.set(true);
                            panic!("replacement admitted during cancellation poll");
                        })))
                        .is_none()
                    );
                });
                let result = {
                    let mut reading = std::pin::pin!(coop::unconstrained(poll_fn(|context| {
                        first.poll_read(context)
                    })));
                    catch_unwind(AssertUnwindSafe(|| {
                        reading.as_mut().poll(&mut Context::from_waker(&waker))
                    }))
                };
                let panic = result.expect_err("the cancellation callback panics");
                assert_eq!(
                    panic.downcast_ref::<&'static str>(),
                    Some(&"replacement admitted during cancellation poll")
                );
                assert!(started.get());
                assert!(transport.has_pending_read(&context).unwrap());
                drop(first);
                assert!(
                    transport.has_pending_read(&context).unwrap(),
                    "the old operation's cleanup leaves the replacement read"
                );
                peer.write_all(b"replacement").await.unwrap();
                let read = poll_fn(|context| second.borrow_mut().poll_read(context))
                    .await
                    .unwrap();
                assert_eq!(read_bytes(read), b"replacement");
                assert!(!transport.has_pending_read(&context).unwrap());
                transport.close(&context).unwrap();
            });
        }

        /// Waits until this thread wakes a `reader_waker` clone, then clears that record.
        async fn reader_waker_wake() {
            while !READER_WAKER_WOKEN.with(|woken| woken.replace(false)) {
                time::sleep(Duration::from_millis(1)).await;
            }
        }

        fn second_reader(
            transport: &OwnedByteStream,
            context: &WorkerContext,
        ) -> Rc<RefCell<OwnedReader>> {
            Rc::new(RefCell::new(
                transport
                    .reader(context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap(),
            ))
        }

        /// Makes the next `reader_waker` drop on this thread start `second`'s read, and returns
        /// whether it has.
        fn start_on_reader_waker_drop(second: &Rc<RefCell<OwnedReader>>) -> Rc<Cell<bool>> {
            let started = Rc::new(Cell::new(false));
            ON_READER_WAKER_DROP.with(|slot| {
                let second = Rc::clone(second);
                let started = Rc::clone(&started);
                assert!(
                    slot.replace(Some(Box::new(move || {
                        second.borrow_mut().start_read(64, 64).unwrap();
                        started.set(true);
                    })))
                    .is_none()
                );
            });
            started
        }

        /// The replacement read that `second` started is the transport's pending read, and reads
        /// the next bytes.
        async fn replacement_reads_next_bytes(
            context: &WorkerContext,
            transport: &OwnedByteStream,
            second: &RefCell<OwnedReader>,
            peer: &mut TcpStream,
        ) {
            assert!(
                transport.has_pending_read(context).unwrap(),
                "the replacement read survives the old read's retirement",
            );
            peer.write_all(b"replacement").await.unwrap();
            let read = poll_fn(|context| second.borrow_mut().poll_read(context))
                .await
                .unwrap();
            assert_eq!(read_bytes(read), b"replacement");
            assert!(!transport.has_pending_read(context).unwrap());
            transport.close(context).unwrap();
        }

        /// Reads `one ` through a read started and polled immediately with `reader_waker`, a read
        /// that drains the socket, so that the reader's cancellation wake keeps that waker.
        async fn drain_with_reader_waker(reader: &mut OwnedReader, peer: &mut TcpStream) {
            peer.write_all(b"one ").await.unwrap();
            let waker = reader_waker();
            let mut polled = reader.poll_start_read(&mut Context::from_waker(&waker), 64, 64);
            let read = loop {
                if let Poll::Ready(read) = polled {
                    break read.unwrap();
                }
                time::sleep(Duration::from_millis(1)).await;
                polled = reader.poll_read(&mut Context::from_waker(&waker));
            };
            assert_eq!(read_bytes(read), b"one ");
            assert!(reader.is_drained());
        }

        /// A drained reader's next read that pends, with a cancellation requested, ends its
        /// registration before the reader's cancellation wake releases its `reader_waker` clone,
        /// whose drop starts a second reader's read. The replacement read survives.
        #[test]
        fn a_cancelled_drained_tcp_reader_read_that_pends_preserves_a_replacement_read() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancel = CancellationSource::new();
                let mut first = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                let second = second_reader(&transport, &context);
                drain_with_reader_waker(&mut first, &mut peer).await;
                cancel.request_cancellation();
                let started = start_on_reader_waker_drop(&second);
                let waker = reader_waker();
                let Poll::Ready(Err(error)) =
                    first.poll_start_read(&mut Context::from_waker(&waker), 64, 64)
                else {
                    panic!("the drained reader's next read observes the cancellation");
                };
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                assert!(started.get());
                replacement_reads_next_bytes(&context, &transport, &second, &mut peer).await;
            });
        }

        /// A drained reader's next read that gets bytes and drains the socket again, with a
        /// cancellation requested, ends its registration before the reader's cancellation wake
        /// releases its `reader_waker` clone, whose drop starts a second reader's read. The
        /// replacement read survives.
        #[test]
        fn a_cancelled_drained_tcp_reader_read_with_bytes_preserves_a_replacement_read() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancel = CancellationSource::new();
                let mut first = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                let second = second_reader(&transport, &context);
                drain_with_reader_waker(&mut first, &mut peer).await;
                READER_WAKER_WOKEN.with(|woken| woken.set(false));
                peer.write_all(b"two ").await.unwrap();
                reader_waker_wake().await;
                cancel.request_cancellation();
                let started = start_on_reader_waker_drop(&second);
                let waker = reader_waker();
                let Poll::Ready(Ok(read)) =
                    first.poll_start_read(&mut Context::from_waker(&waker), 64, 64)
                else {
                    panic!("the bytes win over the cancellation");
                };
                assert_eq!(read_bytes(read), b"two ");
                assert!(!first.is_drained());
                assert!(started.get());
                replacement_reads_next_bytes(&context, &transport, &second, &mut peer).await;
            });
        }

        /// A started read that observes its reader's cancellation in a later poll ends before the
        /// reader's cancellation wake releases its `reader_waker` clone, and outside the
        /// transport's state, so the clone's drop can start a second reader's read, which
        /// survives.
        #[test]
        fn a_tcp_reader_read_cancelled_between_polls_preserves_a_replacement_read() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancel = CancellationSource::new();
                let mut first = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                let second = second_reader(&transport, &context);
                let waker = reader_waker();
                first.start_read(64, 64).unwrap();
                assert!(
                    first
                        .poll_read(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                cancel.request_cancellation();
                let started = start_on_reader_waker_drop(&second);
                let Poll::Ready(Err(error)) = first.poll_read(&mut Context::from_waker(&waker))
                else {
                    panic!("the read observes its cancellation");
                };
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                assert!(started.get());
                replacement_reads_next_bytes(&context, &transport, &second, &mut peer).await;
            });
        }

        /// A started read that observes its reader's cancellation in a later poll releases every
        /// clone of its waker, its reader's cancellation wake's included, before the reader drops.
        #[test]
        fn a_tcp_reader_read_cancelled_between_polls_releases_its_waker() {
            with_accepted_tcp(limits(), |context, transport, _peer| async move {
                let cancel = CancellationSource::new();
                let mut reader = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut context_ = Context::from_waker(&waker);
                reader.start_read(64, 64).unwrap();
                assert!(reader.poll_read(&mut context_).is_pending());
                cancel.request_cancellation();
                let Poll::Ready(Err(error)) = reader.poll_read(&mut context_) else {
                    panic!("the read observes its cancellation");
                };
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                drop(waker);
                assert_eq!(
                    Arc::strong_count(&signal),
                    1,
                    "the cancelled read released every clone of its waker",
                );
                transport.close(&context).unwrap();
            });
        }

        /// A started read's pending poll with a new waker replaces the `reader_waker` that the
        /// reader's cancellation wake kept from an earlier read outside the transport's state,
        /// so that waker's drop can start a second reader's read. The transport rejects it while
        /// the first read pends.
        #[test]
        fn a_tcp_reader_poll_releases_its_replaced_cancellation_waker_outside_the_transport() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancel = CancellationSource::new();
                let mut first = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                let second = second_reader(&transport, &context);
                let waker = reader_waker();
                first.start_read(64, 64).unwrap();
                assert!(
                    first
                        .poll_read(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                peer.write_all(b"one ").await.unwrap();
                let read = loop {
                    if let Poll::Ready(read) = first.poll_read(&mut Context::from_waker(&waker)) {
                        break read.unwrap();
                    }
                    time::sleep(Duration::from_millis(1)).await;
                };
                assert_eq!(read_bytes(read), b"one ");

                let started = start_on_reader_waker_drop(&second);
                first.start_read(64, 64).unwrap();
                assert!(
                    first
                        .poll_read(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                assert!(started.get());
                let Poll::Ready(Err(error)) = second
                    .borrow_mut()
                    .poll_read(&mut Context::from_waker(Waker::noop()))
                else {
                    panic!("the second read is refused while the first pends");
                };
                assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
                peer.write_all(b"two ").await.unwrap();
                let read = poll_fn(|context| first.poll_read(context)).await.unwrap();
                assert_eq!(read_bytes(read), b"two ");
                transport.close(&context).unwrap();
            });
        }

        /// Through a reader, the bytes queued before a TCP reset come first although the read's
        /// continuation poll met the reset, the next read reports the reset once, and the one after
        /// is EOF.
        #[cfg(target_os = "linux")]
        #[test]
        fn tcp_reader_returns_bytes_before_a_later_reset() {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let peer = TcpStream::connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    let (accepted, _) = listener.accept().await.unwrap();
                    let accepted = accepted.into_std().unwrap();
                    let observer = accepted.try_clone().unwrap();
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport = TcpTransport::from_accepted(
                                &context,
                                accepted,
                                ByteStreamLimits::new(8_000, 1024, 8).unwrap(),
                            )
                            .unwrap();
                            let burst = pattern(1_000, 9);
                            let mut peer = peer;
                            peer.write_all(&burst).await.unwrap();
                            #[expect(deprecated, reason = "Tokio's only linger-zero reset setter")]
                            let linger = peer.set_linger(Some(Duration::ZERO));
                            linger.unwrap();
                            drop(peer);
                            TcpStream::from_std(observer)
                                .unwrap()
                                .ready(Interest::ERROR)
                                .await
                                .unwrap();
                            let mut reader = transport
                                .reader(&context, Duration::ZERO, CancellationToken::never())
                                .unwrap()
                                .unwrap();
                            reader.start_read(8_000, 1_000).unwrap();
                            let first = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                            assert!(!first.is_eof());
                            assert!(
                                read_bytes(first) == burst,
                                "the bytes queued before the reset come first",
                            );
                            reader.start_read(8_000, 1_000).unwrap();
                            let error = poll_fn(|context| reader.poll_read(context))
                                .await
                                .unwrap_err();
                            assert_eq!(error.code(), HttpErrorCode::TRANSPORT_READ_ERROR);
                            let cause =
                                error.source().unwrap().downcast_ref::<io::Error>().unwrap();
                            assert_eq!(cause.kind(), io::ErrorKind::ConnectionReset);
                            reader.start_read(8_000, 1_000).unwrap();
                            assert!(
                                poll_fn(|context| reader.poll_read(context))
                                    .await
                                    .unwrap()
                                    .is_eof(),
                                "the socket reports the reset only once",
                            );
                            transport.close_with_reset(&context).unwrap();
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(5), call)
                        .await
                        .expect("reader reads after a TCP reset remain bounded")
                        .unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                }));
        }

        /// Reader reads are bounded by the maximum, keep every byte, and end at EOF, as
        /// `read`'s do.
        #[test]
        fn tcp_reader_reads_keep_their_sizes_bytes_and_eof() {
            // As `allocation_sized_reads_preserve_bytes_and_eof`: a 7-byte allocation size and
            // a 64-byte maximum read a 1_000-byte payload in fifteen 64-byte reads and a 40-byte
            // one.
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let mut peer = TcpStream::connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    let (accepted, _) = listener.accept().await.unwrap();
                    let payload = pattern(1_000, 3);
                    peer.write_all(&payload).await.unwrap();
                    peer.shutdown().await.unwrap();
                    let mut queued = vec![0; payload.len()];
                    while accepted.peek(&mut queued).await.unwrap() < payload.len() {
                        tokio::task::yield_now().await;
                    }
                    let accepted = accepted.into_std().unwrap();
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport =
                                TcpTransport::from_accepted(&context, accepted, limits()).unwrap();
                            let mut reader = transport
                                .reader(&context, Duration::ZERO, CancellationToken::never())
                                .unwrap()
                                .unwrap();
                            let mut received = Vec::new();
                            let mut sizes = Vec::new();
                            loop {
                                reader.start_read(64, 7).unwrap();
                                let read =
                                    poll_fn(|context| reader.poll_read(context)).await.unwrap();
                                if read.is_eof() {
                                    assert_eq!(read.bytes_read(), 0, "EOF follows the last bytes");
                                    break;
                                }
                                sizes.push(read.bytes_read());
                                received.extend(read_bytes(read));
                            }
                            assert!(received == payload);
                            assert_eq!(sizes, [vec![64; 15], vec![40]].concat());
                            transport.close(&context).unwrap();
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(5), call)
                        .await
                        .expect("TCP reader reads to EOF remain bounded")
                        .unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                    drop(peer);
                }));
        }

        /// Through a reader, a TCP reader read's first buffer has the allocation size's capacity,
        /// as `read`'s does.
        #[test]
        fn tcp_reader_read_first_buffer_has_the_allocation_size() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                peer.write_all(b"abc").await.unwrap();
                reader.start_read(64, 7).unwrap();
                let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                assert_eq!(
                    read.data().backing_capacity_upper_bound(),
                    Some(7),
                    "the 3 bytes arrive in the 7-byte first buffer",
                );
                assert_eq!(read_bytes(read), b"abc");
                transport.close(&context).unwrap();
            });
        }

        /// Starts a read through `poll_start_read` with `signal`'s waker, then polls it with that
        /// waker until it is ready.
        async fn read_through(
            reader: &mut OwnedReader,
            signal: &Arc<WakeSignal>,
            maximum: usize,
            allocation_size: usize,
        ) -> Result<TransportRead, HttpError> {
            let waker = Waker::from(Arc::clone(signal));
            let mut context = Context::from_waker(&waker);
            let mut polled = reader.poll_start_read(&mut context, maximum, allocation_size);
            loop {
                if let Poll::Ready(result) = polled {
                    return result;
                }
                signal.wait().await;
                polled = reader.poll_read(&mut context);
            }
        }

        /// A read started and polled immediately that ends at a short read reports the stream
        /// drained, and the next bytes wake the waker of the poll that returned it. A read that
        /// fills its maximum leaves the socket readable, so it does not report the stream drained.
        #[test]
        fn a_short_tcp_reader_read_reports_the_stream_drained() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let signal = Arc::new(WakeSignal::default());
                    peer.write_all(b"one ").await.unwrap();
                    wait_until_queued(&observer, 4).await;
                    let read = read_through(&mut reader, &signal, 64, 64).await.unwrap();
                    assert_eq!(read_bytes(read), b"one ");
                    assert!(
                        reader.is_drained(),
                        "a 4-byte read of a 64-byte offer drains the socket",
                    );

                    signal.take();
                    peer.write_all(b"two ").await.unwrap();
                    time::timeout(Duration::from_secs(5), signal.wait())
                        .await
                        .expect("the next bytes wake the waker of the drained read's poll");

                    // 104 bytes are queued, so an 8-byte read fills its maximum.
                    let burst = pattern(100, 7);
                    peer.write_all(&burst).await.unwrap();
                    wait_until_queued(&observer, 104).await;
                    let read = read_through(&mut reader, &signal, 8, 8).await.unwrap();
                    assert_eq!(read_bytes(read), [&b"two "[..], &burst[..4]].concat());
                    assert!(
                        !reader.is_drained(),
                        "a read that fills its maximum leaves the socket readable",
                    );
                    transport.close(&context).unwrap();
                },
            );
        }

        /// On Linux a reader read that ends at the end of the receive queue reports the stream
        /// drained without a poll that finds no data: a burst that exactly fills the first offer
        /// takes one poll and finds the queue empty, and a longer burst takes a second poll that
        /// ends short. Each read checks the queue once. The next bytes still wake the waker of the
        /// drained read's poll.
        #[cfg(target_os = "linux")]
        #[test]
        fn a_read_that_ends_at_the_queue_end_leaves_the_reader_drained() {
            with_observed_tcp(
                ByteStreamLimits::new(65_536, 1024, 8).unwrap(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let signal = Arc::new(WakeSignal::default());
                    for (seed, (length, polls)) in (0u8..).zip([(4_000, 1), (10_000, 2)]) {
                        let burst = pattern(length, seed);
                        peer.write_all(&burst).await.unwrap();
                        wait_until_queued(&observer, length).await;
                        let before = (read_polls_for_test(), tcp_queue_checks_for_test());
                        let read = read_through(&mut reader, &signal, 65_536, 4_000)
                            .await
                            .unwrap();
                        assert!(read_bytes(read) == burst, "{length}");
                        assert!(reader.is_drained(), "{length}");
                        assert_eq!(
                            (
                                read_polls_for_test() - before.0,
                                tcp_queue_checks_for_test() - before.1,
                            ),
                            (polls, 1),
                            "{length}: polls and queue checks, without a poll that finds no data",
                        );
                    }

                    signal.take();
                    peer.write_all(b"two ").await.unwrap();
                    time::timeout(Duration::from_secs(5), signal.wait())
                        .await
                        .expect("the next bytes wake the waker of the drained read's poll");
                    let read = read_through(&mut reader, &signal, 65_536, 4_000)
                        .await
                        .unwrap();
                    assert_eq!(read_bytes(read), b"two ");
                    transport.close(&context).unwrap();
                },
            );
        }

        /// On Linux a FIN directly behind a burst ends the reader's next read, both when the burst
        /// exactly fills the first offer, which leaves the queue empty, and when a second poll
        /// ends short. The read returns the burst without EOF. If it reported the stream drained,
        /// the waker of its poll fires for the FIN, and the next read returns EOF.
        #[cfg(target_os = "linux")]
        #[test]
        fn a_fin_behind_a_reader_read_s_burst_ends_the_next_read() {
            for length in [4_000, 10_000] {
                with_observed_tcp(
                    ByteStreamLimits::new(65_536, 1024, 8).unwrap(),
                    move |context, transport, mut peer, observer| async move {
                        let mut reader = transport
                            .reader(&context, Duration::ZERO, CancellationToken::never())
                            .unwrap()
                            .unwrap();
                        let burst = pattern(length, 8);
                        peer.write_all(&burst).await.unwrap();
                        peer.shutdown().await.unwrap();
                        wait_until_queued(&observer, length).await;
                        wait_until_peer_closed(&observer);
                        assert!(reader.peer_closed(), "{length}");
                        let signal = Arc::new(WakeSignal::default());
                        let read = read_through(&mut reader, &signal, 65_536, 4_000)
                            .await
                            .unwrap();
                        assert!(!read.is_eof(), "{length}");
                        assert!(read_bytes(read) == burst, "{length}");
                        if reader.is_drained() {
                            time::timeout(Duration::from_secs(5), signal.wait())
                                .await
                                .expect("the FIN wakes the waker of the drained read's poll");
                        }
                        let read = time::timeout(
                            Duration::from_secs(5),
                            read_through(&mut reader, &signal, 65_536, 4_000),
                        )
                        .await
                        .expect("the next read reaches the FIN")
                        .unwrap();
                        assert!(read.is_eof(), "{length}: the FIN ends the next read");
                        transport.close(&context).unwrap();
                    },
                );
            }
        }

        /// Reads 4 bytes through `poll_start_read` with `signal`'s waker, a read that drains the
        /// socket, and clears the signal.
        async fn drain_once(
            reader: &mut OwnedReader,
            signal: &Arc<WakeSignal>,
            peer: &mut TcpStream,
            observer: &std::net::TcpStream,
        ) {
            peer.write_all(b"one ").await.unwrap();
            wait_until_queued(observer, 4).await;
            let read = read_through(reader, signal, 64, 64).await.unwrap();
            assert_eq!(read_bytes(read), b"one ");
            assert!(reader.is_drained());
            signal.take();
        }

        #[derive(Clone, Copy, Debug)]
        enum Ending {
            Close,
            Reset,
            DropTransport,
        }

        /// A drained reader keeps its read registered with the waker of the poll that drained the
        /// socket. Closing, resetting or dropping the transport therefore wakes that waker and
        /// releases the socket's clone of it, as for a pending read, and the next read observes the
        /// end.
        fn ending_after_a_drained_read(ending: Ending) {
            with_observed_tcp(
                limits(),
                move |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let signal = Arc::new(WakeSignal::default());
                    drain_once(&mut reader, &signal, &mut peer, &observer).await;
                    match ending {
                        Ending::Close => transport.close(&context).unwrap(),
                        Ending::Reset => transport.close_with_reset(&context).unwrap(),
                        Ending::DropTransport => drop(transport),
                    }
                    assert!(
                        signal.take(),
                        "{ending:?} wakes the waker of the drained read's poll",
                    );
                    let waker = Waker::from(Arc::clone(&signal));
                    let Poll::Ready(result) =
                        reader.poll_start_read(&mut Context::from_waker(&waker), 64, 64)
                    else {
                        panic!("the next read observes the {ending:?} at once");
                    };
                    match ending {
                        Ending::Close => assert!(result.unwrap().is_eof()),
                        Ending::Reset => assert_eq!(
                            result.unwrap_err().code(),
                            HttpErrorCode::TRANSPORT_READ_ERROR
                        ),
                        Ending::DropTransport => {
                            assert_eq!(result.unwrap_err().code(), HttpErrorCode::DROPPED)
                        }
                    }
                    drop(waker);
                    assert_eq!(
                        Arc::strong_count(&signal),
                        1,
                        "the {ending:?} released every clone of the drained read's waker",
                    );
                },
            );
        }

        #[test]
        fn closing_after_a_drained_tcp_reader_read_wakes_the_reader() {
            ending_after_a_drained_read(Ending::Close);
        }

        /// A drained reader's next drained read moves its registration to the waker of that
        /// read's poll, as a pending read's poll moves it. A close then wakes that waker, not an
        /// earlier one.
        #[test]
        fn closing_after_drained_reads_wakes_the_latest_drained_poll() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let first = Arc::new(WakeSignal::default());
                    drain_once(&mut reader, &first, &mut peer, &observer).await;
                    peer.write_all(b"two ").await.unwrap();
                    time::timeout(Duration::from_secs(5), first.wait())
                        .await
                        .expect("the bytes wake the drained read's waker");
                    let second = Arc::new(WakeSignal::default());
                    let waker = Waker::from(Arc::clone(&second));
                    let Poll::Ready(Ok(read)) =
                        reader.poll_start_read(&mut Context::from_waker(&waker), 64, 64)
                    else {
                        panic!("the readable socket's bytes are read at once");
                    };
                    assert_eq!(read_bytes(read), b"two ");
                    assert!(reader.is_drained());
                    transport.close(&context).unwrap();
                    assert!(
                        second.take(),
                        "closing wakes the latest drained poll's waker"
                    );
                    assert!(
                        !first.take(),
                        "closing does not wake an earlier poll's waker"
                    );
                },
            );
        }

        #[test]
        fn resetting_after_a_drained_tcp_reader_read_wakes_the_reader() {
            ending_after_a_drained_read(Ending::Reset);
        }

        #[test]
        fn dropping_the_transport_after_a_drained_tcp_reader_read_wakes_the_reader() {
            ending_after_a_drained_read(Ending::DropTransport);
        }

        #[cfg(target_os = "linux")]
        #[derive(Clone, Copy, Debug)]
        enum PeerClose {
            Fin,
            BytesThenFin,
            Reset,
        }

        /// `peer_closed` reports a peer's FIN or RST once it is in the socket, behind unread
        /// bytes too, whether or not Tokio has seen it, and does not consume any bytes.
        #[cfg(target_os = "linux")]
        #[test]
        fn a_tcp_reader_reports_the_peer_s_close_behind_unread_bytes() {
            for close in [PeerClose::Fin, PeerClose::BytesThenFin, PeerClose::Reset] {
                with_observed_tcp(
                    limits(),
                    move |context, transport, mut peer, observer| async move {
                        use std::os::fd::AsRawFd;

                        let mut reader = transport
                            .reader(&context, Duration::ZERO, CancellationToken::never())
                            .unwrap()
                            .unwrap();
                        assert!(!reader.peer_closed(), "{close:?}: the peer is open");
                        match close {
                            PeerClose::Fin => peer.shutdown().await.unwrap(),
                            PeerClose::BytesThenFin => {
                                peer.write_all(b"one ").await.unwrap();
                                wait_until_queued(&observer, 4).await;
                                assert!(!reader.peer_closed(), "unread bytes are not a close");
                                peer.shutdown().await.unwrap();
                            }
                            PeerClose::Reset => {
                                #[expect(
                                    deprecated,
                                    reason = "Tokio's only linger-zero reset setter"
                                )]
                                let linger = peer.set_linger(Some(Duration::ZERO));
                                linger.unwrap();
                                drop(peer);
                            }
                        }
                        let mut socket = libc::pollfd {
                            fd: observer.as_raw_fd(),
                            events: libc::POLLRDHUP,
                            revents: 0,
                        };
                        // SAFETY: `poll` reads and writes one `pollfd` at the pointer,
                        // `socket`, which is initialized and outlives the call.
                        let ready = unsafe { libc::poll(&mut socket, 1, 5000) };
                        assert_eq!(ready, 1, "{close:?} reaches the socket");
                        assert!(reader.peer_closed(), "{close:?} is a close");
                        if let PeerClose::BytesThenFin = close {
                            let signal = Arc::new(WakeSignal::default());
                            let read = read_through(&mut reader, &signal, 64, 64).await.unwrap();
                            assert_eq!(read_bytes(read), b"one ", "the probe consumed nothing");
                            let read = read_through(&mut reader, &signal, 64, 64).await.unwrap();
                            assert!(read.is_eof());
                        }
                        transport.close(&context).unwrap();
                    },
                );
            }
        }

        /// A drained reader's read stays registered, so an ordinary read is rejected while it is,
        /// as while a pending read is. Dropping the reader ends that registration as it ends a
        /// pending read: the read is unregistered, the socket's clone of the waker is released, and
        /// the transport's next read gets the next bytes.
        #[test]
        fn dropping_a_drained_tcp_reader_releases_its_registration() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let signal = Arc::new(WakeSignal::default());
                    drain_once(&mut reader, &signal, &mut peer, &observer).await;
                    assert!(
                        transport.has_pending_read(&context).unwrap(),
                        "a drained reader keeps its read registered",
                    );
                    assert_eq!(
                        transport
                            .read(&context, 64, 64, Duration::ZERO, CancellationToken::never())
                            .await
                            .unwrap_err()
                            .code(),
                        HttpErrorCode::INVALID_STATE_TRANSITION,
                        "an ordinary read is refused while the drained read is registered",
                    );
                    drop(reader);
                    assert!(!transport.has_pending_read(&context).unwrap());
                    assert_eq!(
                        Arc::strong_count(&signal),
                        1,
                        "dropping the reader released every clone of the drained read's waker",
                    );
                    peer.write_all(b"two ").await.unwrap();
                    let read = transport
                        .read(&context, 64, 64, Duration::ZERO, CancellationToken::never())
                        .await
                        .unwrap();
                    assert_eq!(read_bytes(read), b"two ");
                    transport.close(&context).unwrap();
                },
            );
        }

        /// `start_read` on a drained reader ends the drained registration as a cancelled read
        /// ends, releasing the socket's clone of its waker, then starts the requested read.
        #[test]
        fn start_read_after_a_drained_tcp_reader_read_ends_its_registration() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let signal = Arc::new(WakeSignal::default());
                    drain_once(&mut reader, &signal, &mut peer, &observer).await;
                    reader.start_read(64, 64).unwrap();
                    assert!(!reader.is_drained());
                    assert!(transport.has_pending_read(&context).unwrap());
                    assert_eq!(
                        Arc::strong_count(&signal),
                        1,
                        "the ended registration released every clone of its waker",
                    );
                    peer.write_all(b"two ").await.unwrap();
                    let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    assert_eq!(read_bytes(read), b"two ");
                    assert!(
                        !reader.is_drained(),
                        "start_read reads never report drained"
                    );
                    transport.close(&context).unwrap();
                },
            );
        }

        /// Reads started and polled immediately are not registered one by one. The first drained
        /// read registers the reader's read once and the reads after it reuse that registration
        /// while they read bytes, where `start_read` registers each read.
        #[test]
        fn tcp_reader_reads_polled_at_once_reuse_one_registration() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let signal = Arc::new(WakeSignal::default());
                    let registrations = read_registrations_for_test();
                    for chunk in [&b"one "[..], b"two ", b"six "] {
                        peer.write_all(chunk).await.unwrap();
                        wait_until_queued(&observer, chunk.len()).await;
                        let read = read_through(&mut reader, &signal, 64, 64).await.unwrap();
                        assert_eq!(read_bytes(read), chunk);
                        assert!(reader.is_drained());
                    }
                    assert_eq!(
                        read_registrations_for_test(),
                        registrations + 1,
                        "three drained reads share one registration",
                    );
                    drop(reader);

                    // Control: `start_read` registers each read.
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let registrations = read_registrations_for_test();
                    for chunk in [&b"ten "[..], b"two "] {
                        peer.write_all(chunk).await.unwrap();
                        reader.start_read(64, 64).unwrap();
                        let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                        assert_eq!(read_bytes(read), chunk);
                    }
                    assert_eq!(read_registrations_for_test(), registrations + 2);
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A read started and polled immediately on an empty socket pends registered, as a
        /// started read does: another start is rejected, and the next bytes wake and complete it.
        #[test]
        fn a_tcp_reader_read_polled_at_once_without_bytes_pends_registered() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .unwrap();
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut context_ = Context::from_waker(&waker);
                assert!(reader.poll_start_read(&mut context_, 64, 64).is_pending());
                assert!(transport.has_pending_read(&context).unwrap());
                assert_eq!(
                    reader.start_read(64, 64).unwrap_err().code(),
                    HttpErrorCode::INVALID_STATE_TRANSITION,
                );
                let Poll::Ready(Err(error)) = reader.poll_start_read(&mut context_, 64, 64) else {
                    panic!("a second read is refused while the first pends");
                };
                assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
                peer.write_all(b"late").await.unwrap();
                time::timeout(Duration::from_secs(5), signal.wait())
                    .await
                    .expect("the bytes wake the pending read");
                let Poll::Ready(Ok(read)) = reader.poll_read(&mut context_) else {
                    panic!("the woken read completes");
                };
                assert_eq!(read_bytes(read), b"late");
                assert!(reader.is_drained());
                transport.close(&context).unwrap();
            });
        }

        /// Reads started and polled immediately keep `read`'s entry results and clamps: an empty
        /// read for a zero maximum, a zero allocation size rejected, a read rejected while an
        /// ordinary read pends, the maximum clamped to the transport's limit, a cancelled reader
        /// rejected, and EOF after a graceful close.
        #[test]
        fn tcp_reader_reads_polled_at_once_keep_reads_entry_results() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    let noop = &mut Context::from_waker(Waker::noop());
                    let Poll::Ready(Ok(empty)) = reader.poll_start_read(noop, 0, 0) else {
                        panic!("a zero maximum reads nothing at once");
                    };
                    assert_eq!(empty.bytes_read(), 0);
                    assert!(!empty.is_eof());
                    let Poll::Ready(Err(error)) = reader.poll_start_read(noop, 64, 0) else {
                        panic!("a zero allocation size is refused at once");
                    };
                    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);

                    let mut pending = transport.read(
                        &context,
                        64,
                        64,
                        Duration::ZERO,
                        CancellationToken::never(),
                    );
                    assert!(poll_once(pending.as_mut()).is_pending());
                    let Poll::Ready(Err(error)) = reader.poll_start_read(noop, 64, 64) else {
                        panic!("a read is refused while an ordinary read pends");
                    };
                    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
                    drop(pending);

                    // `limits()` caps reads at 64 bytes.
                    let burst = pattern(100, 1);
                    peer.write_all(&burst).await.unwrap();
                    wait_until_queued(&observer, burst.len()).await;
                    let signal = Arc::new(WakeSignal::default());
                    let read = read_through(&mut reader, &signal, 200, 4_000)
                        .await
                        .unwrap();
                    assert_eq!(read.data().limit(), 64);
                    assert!(read_bytes(read) == burst[..64]);
                    assert!(
                        !reader.is_drained(),
                        "a full read leaves the socket readable"
                    );
                    let read = read_through(&mut reader, &signal, 64, 64).await.unwrap();
                    assert!(read_bytes(read) == burst[64..]);
                    assert!(reader.is_drained());
                    // A drained reader's next read is clamped as well.
                    peer.write_all(&burst).await.unwrap();
                    wait_until_queued(&observer, burst.len()).await;
                    let read = read_through(&mut reader, &signal, 200, 4_000)
                        .await
                        .unwrap();
                    assert_eq!(read.data().limit(), 64);
                    assert!(read_bytes(read) == burst[..64]);
                    let read = read_through(&mut reader, &signal, 64, 64).await.unwrap();
                    assert!(read_bytes(read) == burst[64..]);

                    let cancel = CancellationSource::new();
                    let mut cancelled = transport
                        .reader(&context, Duration::ZERO, cancel.token())
                        .unwrap()
                        .unwrap();
                    cancel.request_cancellation();
                    let Poll::Ready(Err(error)) = cancelled.poll_start_read(noop, 64, 64) else {
                        panic!("a cancelled reader refuses a read at once");
                    };
                    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);

                    let mut idle = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .unwrap();
                    drop(reader);
                    transport.close(&context).unwrap();
                    let Poll::Ready(Ok(eof)) = idle.poll_start_read(noop, 64, 64) else {
                        panic!("a closed transport reads EOF at once");
                    };
                    assert!(eof.is_eof());
                },
            );
        }

        /// A read started and polled immediately that pends registers its reader's cancellation
        /// wake, as a pending poll of a started read does: cancelling wakes it and fails it.
        #[test]
        fn a_cancellation_wakes_and_fails_a_pending_tcp_reader_read_polled_at_once() {
            with_accepted_tcp(limits(), |context, transport, _peer| async move {
                let cancel = CancellationSource::new();
                let mut reader = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut context_ = Context::from_waker(&waker);
                assert!(reader.poll_start_read(&mut context_, 64, 64).is_pending());
                cancel.request_cancellation();
                assert!(signal.take(), "cancelling the pending read wakes its waker");
                let Poll::Ready(Err(error)) = reader.poll_read(&mut context_) else {
                    panic!("the woken read observes its cancellation");
                };
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                assert!(!transport.has_pending_read(&context).unwrap());
                transport.close(&context).unwrap();
            });
        }

        /// A drained reader's cancellation wake follows the waker of the poll that drained the
        /// socket, as it follows that of a pending poll: cancelling wakes that waker, not an
        /// earlier one, and the next read fails with `CORO_CANCELLED`, releasing every clone of the
        /// waker.
        #[test]
        fn a_cancellation_wakes_a_drained_tcp_reader_and_fails_its_next_read() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, observer| async move {
                    let cancel = CancellationSource::new();
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, cancel.token())
                        .unwrap()
                        .unwrap();
                    let first = Arc::new(WakeSignal::default());
                    drain_once(&mut reader, &first, &mut peer, &observer).await;
                    // The bytes wake the first waker, so the socket is readable when the second
                    // polls, and that poll reads them immediately and drains the socket again.
                    peer.write_all(b"two ").await.unwrap();
                    time::timeout(Duration::from_secs(5), first.wait())
                        .await
                        .expect("the bytes wake the drained read's waker");
                    let second = Arc::new(WakeSignal::default());
                    let waker = Waker::from(Arc::clone(&second));
                    let Poll::Ready(Ok(read)) =
                        reader.poll_start_read(&mut Context::from_waker(&waker), 64, 64)
                    else {
                        panic!("the readable socket's bytes are read at once");
                    };
                    assert_eq!(read_bytes(read), b"two ");
                    assert!(reader.is_drained());

                    cancel.request_cancellation();
                    assert!(
                        second.take(),
                        "cancelling wakes the waker of the drained read's poll",
                    );
                    assert!(!first.take(), "the earlier waker is not woken");
                    let Poll::Ready(Err(error)) =
                        reader.poll_start_read(&mut Context::from_waker(&waker), 64, 64)
                    else {
                        panic!("the next read observes the cancellation");
                    };
                    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                    assert!(!reader.is_drained());
                    assert!(!transport.has_pending_read(&context).unwrap());
                    drop(waker);
                    assert_eq!(
                        Arc::strong_count(&second),
                        1,
                        "the cancelled read released every clone of its waker",
                    );
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A `poll_start_read` read whose first socket poll panics stays started, as any started
        /// read does when its poll panics. It stays registered, another start is rejected, and
        /// the next poll finishes the same read.
        #[test]
        fn a_reader_read_polled_at_once_whose_poll_panics_stays_started() {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(|context| async move {
                            let transport = owned_from_stream(
                                &context,
                                FirstReadPanicStream {
                                    panicked: false,
                                    data: Some(b"data"),
                                },
                                SocketAddress::new("127.0.0.1", 1000),
                                SocketAddress::new("127.0.0.1", 2000),
                                None,
                                limits(),
                            )
                            .unwrap();
                            let mut reader = transport
                                .reader(&context, Duration::ZERO, CancellationToken::never())
                                .unwrap()
                                .unwrap();
                            let panic = catch_unwind(AssertUnwindSafe(|| {
                                reader.poll_start_read(
                                    &mut Context::from_waker(Waker::noop()),
                                    64,
                                    64,
                                )
                            }))
                            .expect_err("the socket poll's panic surfaces from the read");
                            assert_eq!(
                                panic.downcast_ref::<&str>(),
                                Some(&"the first read poll panics")
                            );
                            assert!(
                                transport.has_pending_read(&context).unwrap(),
                                "the read whose poll panicked stays registered",
                            );
                            assert_eq!(
                                reader.start_read(64, 64).unwrap_err().code(),
                                HttpErrorCode::INVALID_STATE_TRANSITION,
                                "the read whose poll panicked is still started",
                            );
                            let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                            assert_eq!(read_bytes(read), b"data");
                            assert!(!transport.has_pending_read(&context).unwrap());
                            transport.close(&context).unwrap();
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(5), call)
                        .await
                        .expect("the panicking read test is bounded")
                        .unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                }));
        }

        /// The state of a `hooked_waker`. Its strong count counts the waker's clones, and its
        /// wakes set `signal`. The first clone after `cancel_on_clone` is set requests that
        /// cancellation. Once `drops_before_panic` is set, the drop after that many more drops
        /// panics. A wake that consumes a clone is not a drop.
        #[derive(Default)]
        struct HookedWake {
            signal: Arc<WakeSignal>,
            cancel_on_clone: Mutex<Option<CancellationSource>>,
            drops_before_panic: Mutex<Option<usize>>,
        }

        const HOOKED_WAKER: RawWakerVTable =
            RawWakerVTable::new(clone_hooked, wake_hooked, wake_hooked_by_ref, drop_hooked);

        fn hooked_waker(hooked: &Arc<HookedWake>) -> Waker {
            fn shareable<T: Send + Sync>(_: &T) {}
            shareable(&**hooked);
            let data = Arc::into_raw(Arc::clone(hooked)).cast::<()>();
            // SAFETY: `data` is a strong reference of an `Arc<HookedWake>`, which the waker owns:
            // each `HOOKED_WAKER` function takes a new reference for a clone and releases the
            // waker's own when it consumes the waker, so `data` stays valid while any clone
            // lives. `HookedWake` is `Send + Sync`, so the functions can run on any thread.
            unsafe { Waker::from_raw(RawWaker::new(data, &HOOKED_WAKER)) }
        }

        /// # Safety
        ///
        /// `data` is a strong reference of an `Arc<HookedWake>` that the calling waker owns
        /// (`hooked_waker`).
        unsafe fn clone_hooked(data: *const ()) -> RawWaker {
            // SAFETY: `data` is a live `Arc<HookedWake>` reference, per the contract;
            // `ManuallyDrop` leaves it with the calling waker.
            let hooked = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<HookedWake>()) });
            let cancel = hooked.cancel_on_clone.lock().unwrap().take();
            if let Some(cancel) = cancel {
                cancel.request_cancellation();
            }
            RawWaker::new(
                Arc::into_raw(Arc::clone(&hooked)).cast::<()>(),
                &HOOKED_WAKER,
            )
        }

        /// # Safety
        ///
        /// As `clone_hooked`; the wake consumes the waker's reference.
        unsafe fn wake_hooked(data: *const ()) {
            // SAFETY: `data` is a live `Arc<HookedWake>` reference, per the contract, which the
            // consumed waker gives up here.
            let hooked = unsafe { Arc::from_raw(data.cast::<HookedWake>()) };
            hooked.signal.wake_by_ref();
        }

        /// # Safety
        ///
        /// As `clone_hooked`.
        unsafe fn wake_hooked_by_ref(data: *const ()) {
            // SAFETY: `data` is a live `Arc<HookedWake>` reference, per the contract;
            // `ManuallyDrop` leaves it with the calling waker.
            let hooked = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<HookedWake>()) });
            hooked.signal.wake_by_ref();
        }

        /// # Safety
        ///
        /// As `clone_hooked`; the drop releases the waker's reference.
        unsafe fn drop_hooked(data: *const ()) {
            // SAFETY: `data` is a live `Arc<HookedWake>` reference, per the contract, which the
            // dropped waker gives up here.
            let hooked = unsafe { Arc::from_raw(data.cast::<HookedWake>()) };
            let panics = {
                let mut drops = hooked.drops_before_panic.lock().unwrap();
                let panics = *drops == Some(0);
                *drops = drops.and_then(|remaining| remaining.checked_sub(1));
                panics
            };
            drop(hooked);
            if panics {
                panic!("the hooked waker's drop panics");
            }
        }

        /// A cancellation requested before a drained reader's next read gets bytes loses to
        /// those bytes, but that read's readiness poll registered its waker with the socket. As
        /// the cancellation leaves the read not drained, the read ends its registration as a
        /// cancelled read ends, which releases that clone. Once the reader is dropped, the open
        /// transport does not hold any clone of the waker.
        #[test]
        fn a_cancellation_overtaking_a_drained_tcp_reader_read_with_bytes_releases_its_waker() {
            with_observed_tcp(
                limits(),
                |context, transport, mut peer, observer| async move {
                    let cancel = CancellationSource::new();
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, cancel.token())
                        .unwrap()
                        .unwrap();
                    let first = Arc::new(WakeSignal::default());
                    drain_once(&mut reader, &first, &mut peer, &observer).await;
                    peer.write_all(b"two ").await.unwrap();
                    time::timeout(Duration::from_secs(5), first.wait())
                        .await
                        .expect("the bytes wake the drained read's waker");
                    cancel.request_cancellation();

                    let second = Arc::new(WakeSignal::default());
                    let waker = Waker::from(Arc::clone(&second));
                    let Poll::Ready(Ok(read)) =
                        reader.poll_start_read(&mut Context::from_waker(&waker), 64, 64)
                    else {
                        panic!("the bytes win over the cancellation");
                    };
                    assert_eq!(read_bytes(read), b"two ");
                    assert!(
                        !reader.is_drained(),
                        "a read that a cancellation overtook is not drained",
                    );
                    assert!(!transport.has_pending_read(&context).unwrap());
                    drop(reader);
                    drop(waker);
                    assert_eq!(
                        Arc::strong_count(&second),
                        1,
                        "the open transport holds no clone of the overtaken read's waker",
                    );
                    transport.close(&context).unwrap();
                },
            );
        }

        /// As for a drained reader's next read, a cancellation requested before a pending read
        /// polled immediately gets bytes loses to them, and the read releases the waker that its
        /// readiness poll registered with the socket.
        #[test]
        fn a_cancellation_overtaking_a_pending_tcp_reader_read_with_bytes_releases_its_waker() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancel = CancellationSource::new();
                let mut reader = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut context_ = Context::from_waker(&waker);
                assert!(reader.poll_start_read(&mut context_, 64, 64).is_pending());
                peer.write_all(b"late").await.unwrap();
                time::timeout(Duration::from_secs(5), signal.wait())
                    .await
                    .expect("the bytes wake the pending read");
                cancel.request_cancellation();

                let Poll::Ready(Ok(read)) = reader.poll_read(&mut context_) else {
                    panic!("the bytes win over the cancellation");
                };
                assert_eq!(read_bytes(read), b"late");
                assert!(
                    !reader.is_drained(),
                    "a read that a cancellation overtook is not drained",
                );
                assert!(!transport.has_pending_read(&context).unwrap());
                drop(reader);
                drop(waker);
                assert_eq!(
                    Arc::strong_count(&signal),
                    1,
                    "the open transport holds no clone of the overtaken read's waker",
                );
                transport.close(&context).unwrap();
            });
        }

        /// A cancellation requested while an idle reader's read polled immediately is under way,
        /// here by its readiness poll's clone of the waker, loses to the bytes that read returned,
        /// and the read releases the waker that the poll registered with the socket.
        #[test]
        fn a_cancellation_during_an_idle_tcp_reader_read_with_bytes_releases_its_waker() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancel = CancellationSource::new();
                let token = cancel.token();
                let mut reader = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                // A started read that fills its 4-byte maximum leaves the socket readable, and
                // the reader idle.
                reader.start_read(4, 4).unwrap();
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut context_ = Context::from_waker(&waker);
                assert!(reader.poll_read(&mut context_).is_pending());
                peer.write_all(b"one two ").await.unwrap();
                time::timeout(Duration::from_secs(5), signal.wait())
                    .await
                    .expect("the bytes wake the started read");
                let Poll::Ready(Ok(read)) = reader.poll_read(&mut context_) else {
                    panic!("the woken read completes");
                };
                assert_eq!(read_bytes(read), b"one ");

                let hooked = Arc::new(HookedWake::default());
                *hooked.cancel_on_clone.lock().unwrap() = Some(cancel);
                let hooked_waker = hooked_waker(&hooked);
                let Poll::Ready(Ok(read)) =
                    reader.poll_start_read(&mut Context::from_waker(&hooked_waker), 64, 64)
                else {
                    panic!("the bytes win over the cancellation");
                };
                assert!(
                    token.is_cancellation_requested(),
                    "the read's readiness poll cloned the waker",
                );
                assert_eq!(read_bytes(read), b"two ");
                assert!(
                    !reader.is_drained(),
                    "a read that a cancellation overtook is not drained",
                );
                assert!(!transport.has_pending_read(&context).unwrap());
                drop(reader);
                drop(hooked_waker);
                assert_eq!(
                    Arc::strong_count(&hooked),
                    1,
                    "the open transport holds no clone of the overtaken read's waker",
                );
                transport.close(&context).unwrap();
            });
        }

        /// A read started and polled immediately that pends stays started when updating the
        /// reader's cancellation wake panics, here at the drop of the waker the update replaces.
        /// The read stays registered, another start is rejected, and the next poll resumes it.
        #[test]
        fn a_reader_read_polled_at_once_whose_cancellation_wake_update_panics_stays_started() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancel = CancellationSource::new();
                let mut reader = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                // The reader's cancellation wake keeps the waker of a started read's pending poll
                // after that read returns.
                let hooked = Arc::new(HookedWake::default());
                let hooked_waker = hooked_waker(&hooked);
                let mut hooked_context = Context::from_waker(&hooked_waker);
                reader.start_read(64, 64).unwrap();
                assert!(reader.poll_read(&mut hooked_context).is_pending());
                peer.write_all(b"one ").await.unwrap();
                time::timeout(Duration::from_secs(5), hooked.signal.wait())
                    .await
                    .expect("the bytes wake the started read");
                let Poll::Ready(Ok(read)) = reader.poll_read(&mut hooked_context) else {
                    panic!("the woken read completes");
                };
                assert_eq!(read_bytes(read), b"one ");

                *hooked.drops_before_panic.lock().unwrap() = Some(0);
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut context_ = Context::from_waker(&waker);
                let panic = catch_unwind(AssertUnwindSafe(|| {
                    reader.poll_start_read(&mut context_, 64, 64)
                }))
                .expect_err("the replaced cancellation waker's drop panics");
                assert_eq!(
                    panic.downcast_ref::<&str>(),
                    Some(&"the hooked waker's drop panics")
                );
                assert!(
                    reader.poll_read(&mut context_).is_pending(),
                    "the read whose wake update panicked is still started",
                );
                assert!(transport.has_pending_read(&context).unwrap());
                assert_eq!(
                    reader.start_read(64, 64).unwrap_err().code(),
                    HttpErrorCode::INVALID_STATE_TRANSITION,
                );
                peer.write_all(b"two ").await.unwrap();
                time::timeout(Duration::from_secs(5), signal.wait())
                    .await
                    .expect("the bytes wake the resumed read");
                let Poll::Ready(Ok(read)) = reader.poll_read(&mut context_) else {
                    panic!("the resumed read completes");
                };
                assert_eq!(read_bytes(read), b"two ");
                transport.close(&context).unwrap();
            });
        }

        /// A pending read polled immediately whose bytes drain the socket is the reader's drained
        /// read before it updates the reader's cancellation wake, so when that update panics, here
        /// at the drop of the waker it replaces, the reader is drained, its read registered, and
        /// its next read returns the next bytes.
        #[test]
        fn a_drained_tcp_reader_read_whose_cancellation_wake_update_panics_stays_drained() {
            with_accepted_tcp(limits(), |context, transport, mut peer| async move {
                let cancel = CancellationSource::new();
                let mut reader = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .unwrap();
                let hooked = Arc::new(HookedWake::default());
                let hooked_waker = hooked_waker(&hooked);
                assert!(
                    reader
                        .poll_start_read(&mut Context::from_waker(&hooked_waker), 64, 64)
                        .is_pending()
                );
                peer.write_all(b"one ").await.unwrap();
                time::timeout(Duration::from_secs(5), hooked.signal.wait())
                    .await
                    .expect("the bytes wake the pending read");

                // The woken read's poll first moves the read's registration off the hooked
                // waker. The drop after that one, of the cancellation wake's clone, panics.
                *hooked.drops_before_panic.lock().unwrap() = Some(1);
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut context_ = Context::from_waker(&waker);
                let panic = catch_unwind(AssertUnwindSafe(|| reader.poll_read(&mut context_)))
                    .expect_err("the replaced cancellation waker's drop panics");
                assert_eq!(
                    panic.downcast_ref::<&str>(),
                    Some(&"the hooked waker's drop panics")
                );
                assert!(
                    reader.is_drained(),
                    "the read whose wake update panicked is the drained read",
                );
                assert!(transport.has_pending_read(&context).unwrap());
                peer.write_all(b"two ").await.unwrap();
                time::timeout(Duration::from_secs(5), signal.wait())
                    .await
                    .expect("the bytes wake the drained read's waker");
                let Poll::Ready(Ok(read)) = reader.poll_start_read(&mut context_, 64, 64) else {
                    panic!("the drained reader's next read finds the bytes");
                };
                assert_eq!(read_bytes(read), b"two ");
                transport.close(&context).unwrap();
            });
        }

        /// The send and receive buffer size of both ends of a `with_accepted_tls` connection, small
        /// enough that a write the peer does not read leaves ciphertext staged.
        const TLS_SOCKET_BUFFER: u32 = 4 << 10;

        /// Runs `test` on a worker with a TLS transport bounded by `limits` and accepted from a
        /// loopback connection, the connecting peer's TLS stream, which disables Nagle's
        /// algorithm, and a clone of the accepted socket through which the test checks how many
        /// bytes are queued. Both sockets have `TLS_SOCKET_BUFFER`-byte buffers.
        pub(super) fn with_accepted_tls<F, Fut>(limits: ByteStreamLimits, test: F)
        where
            F: FnOnce(
                    WorkerContext,
                    TlsTransport,
                    tokio_rustls::client::TlsStream<TcpStream>,
                    std::net::TcpStream,
                ) -> Fut
                + Send
                + 'static,
            Fut: Future<Output = ()> + 'static,
        {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(LocalSet::new().run_until(async move {
                    let (certificate, server_config) = tls_fixture();
                    let options =
                        TlsServerOptions::from_rustls_config(Arc::unwrap_or_clone(server_config));
                    let mut roots = RootCertStore::empty();
                    roots.add(CertificateDer::from(certificate)).unwrap();
                    let client_config =
                        ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
                            .with_safe_default_protocol_versions()
                            .unwrap()
                            .with_root_certificates(roots)
                            .with_no_client_auth();
                    let small_socket = || {
                        let socket = TcpSocket::new_v4().unwrap();
                        socket.set_send_buffer_size(TLS_SOCKET_BUFFER).unwrap();
                        socket.set_recv_buffer_size(TLS_SOCKET_BUFFER).unwrap();
                        socket
                    };
                    let listener = small_socket();
                    listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                    // Accepted sockets inherit the listener's buffers.
                    let listener = listener.listen(1).unwrap();
                    let stream = small_socket()
                        .connect(listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    stream.set_nodelay(true).unwrap();
                    let (accepted, _) = listener.accept().await.unwrap();
                    let accepted = accepted.into_std().unwrap();
                    let observer = accepted.try_clone().unwrap();
                    let peer = tokio::task::spawn_local(
                        TlsConnector::from(Arc::new(client_config))
                            .connect(ServerName::try_from("localhost").unwrap(), stream),
                    );
                    let (worker, driver) = WorkerDriver::new(8).unwrap();
                    let call = worker
                        .call_local(move |context| async move {
                            let transport = TlsTransport::accept(
                                &context,
                                accepted,
                                options,
                                limits,
                                Duration::from_secs(5),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                            let peer = peer.await.unwrap().unwrap();
                            test(context, transport, peer, observer).await;
                        })
                        .unwrap();
                    let driver_task = tokio::task::spawn_local(driver);
                    time::timeout(Duration::from_secs(10), call)
                        .await
                        .expect("the TLS test is bounded")
                        .unwrap();
                    worker.begin_shutdown();
                    driver_task.await.unwrap();
                }));
        }

        /// A TLS transport offers its reader, whose reads keep their I/O state in the backend and
        /// reuse the reader's one read operation: three reads through the read API build three
        /// I/O read futures and three read operations, and three reader reads build neither. The
        /// reader builds its operation slot and its cancellation wake registration once.
        #[test]
        fn tls_reader_reads_build_no_io_read_future() {
            with_accepted_tls(limits(), |context, transport, mut peer, _| async move {
                let chunks = [&b"one "[..], b"two ", b"six "];
                let futures = io_read_futures_for_test();
                let operations = read_operations_for_test();
                for chunk in chunks {
                    peer.write_all(chunk).await.unwrap();
                    peer.flush().await.unwrap();
                    let read = transport
                        .read(&context, 64, 64, Duration::ZERO, CancellationToken::never())
                        .await
                        .unwrap();
                    assert_eq!(read_bytes(read), chunk);
                }
                assert_eq!(
                    (
                        io_read_futures_for_test() - futures,
                        read_operations_for_test() - operations,
                    ),
                    (3, 3),
                    "each read through the read API builds an I/O read future and a read operation",
                );

                let futures = io_read_futures_for_test();
                let operations = read_operations_for_test();
                let registrations = reader_wake_registrations_for_test();
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .expect("an untimed TLS transport offers its reader");
                for chunk in chunks {
                    peer.write_all(chunk).await.unwrap();
                    peer.flush().await.unwrap();
                    reader.start_read(64, 64).unwrap();
                    let read = poll_fn(|context| reader.poll_read(context)).await.unwrap();
                    assert_eq!(read_bytes(read), chunk);
                }
                assert_eq!(
                    (
                        io_read_futures_for_test() - futures,
                        read_operations_for_test() - operations,
                        reader_wake_registrations_for_test() - registrations,
                    ),
                    (0, 1, 1),
                    "reader reads build no I/O read future and reuse the reader's operation slot \
                     and cancellation wake registration",
                );
                transport.close(&context).unwrap();
            });
        }

        /// The poll that completes a TLS reader read, with one record or with several records in
        /// one read, does not wake the waker it was polled with, so an owner that polls its reader
        /// inline is not woken by its own read. The first poll of a read can pend until the
        /// runtime sees the queued bytes, so the reads go through `read_through`, which takes the
        /// wake before the completing poll.
        #[test]
        fn completing_tls_reader_reads_do_not_wake_their_waker() {
            with_accepted_tls(
                ByteStreamLimits::new(65_536, 1024, 8).unwrap(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    let signal = Arc::new(WakeSignal::default());
                    for records in [&[&b"one "[..]][..], &[b"two ", b"six ", b"ten "]] {
                        for record in records {
                            peer.write_all(record).await.unwrap();
                        }
                        peer.flush().await.unwrap();
                        // A TLS 1.3 record adds a 5-byte header, the content type and a 16-byte
                        // tag to its plaintext.
                        let ciphertext = records.iter().map(|record| record.len() + 22).sum();
                        wait_until_queued(&observer, ciphertext).await;
                        let read = read_through(&mut reader, &signal, 65_536, 1_024)
                            .await
                            .unwrap();
                        assert_eq!(read_bytes(read), records.concat());
                        assert!(
                            !signal.take(),
                            "the poll that completes a read does not wake its waker",
                        );
                    }
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A pending TLS reader read registers its reader's cancellation wake: cancelling wakes it
        /// and fails it, and the TLS stream stays readable for the next read.
        #[test]
        fn a_cancellation_wakes_and_fails_a_pending_tls_reader_read() {
            with_accepted_tls(limits(), |context, transport, mut peer, _| async move {
                let cancel = CancellationSource::new();
                let mut reader = transport
                    .reader(&context, Duration::ZERO, cancel.token())
                    .unwrap()
                    .expect("an untimed TLS transport offers its reader");
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut context_ = Context::from_waker(&waker);
                assert!(reader.poll_start_read(&mut context_, 64, 64).is_pending());
                cancel.request_cancellation();
                assert!(signal.take(), "cancelling the pending read wakes its waker");
                let Poll::Ready(Err(error)) = reader.poll_read(&mut context_) else {
                    panic!("the woken read observes its cancellation");
                };
                assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
                peer.write_all(b"next").await.unwrap();
                peer.flush().await.unwrap();
                let read = transport
                    .read(&context, 64, 64, Duration::ZERO, CancellationToken::never())
                    .await
                    .unwrap();
                assert_eq!(read_bytes(read), b"next");
                transport.close(&context).unwrap();
            });
        }

        /// Closing, resetting or dropping a TLS transport wakes a pending reader read, which then
        /// observes the end as a read through the read API does.
        fn ending_a_pending_tls_reader_read(ending: Ending) {
            with_accepted_tls(limits(), move |context, transport, peer, _| async move {
                let mut reader = transport
                    .reader(&context, Duration::ZERO, CancellationToken::never())
                    .unwrap()
                    .expect("an untimed TLS transport offers its reader");
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut context_ = Context::from_waker(&waker);
                assert!(reader.poll_start_read(&mut context_, 64, 64).is_pending());
                match ending {
                    Ending::Close => transport.close(&context).unwrap(),
                    Ending::Reset => transport.close_with_reset(&context).unwrap(),
                    Ending::DropTransport => drop(transport),
                }
                assert!(signal.take(), "{ending:?} wakes the pending read");
                let Poll::Ready(result) = reader.poll_read(&mut context_) else {
                    panic!("the woken read observes the {ending:?}");
                };
                match ending {
                    Ending::Close => assert!(result.unwrap().is_eof()),
                    Ending::Reset => assert_eq!(
                        result.unwrap_err().code(),
                        HttpErrorCode::TRANSPORT_READ_ERROR
                    ),
                    Ending::DropTransport => {
                        assert_eq!(result.unwrap_err().code(), HttpErrorCode::DROPPED)
                    }
                }
                drop(peer);
            });
        }

        #[test]
        fn closing_a_tls_transport_ends_a_pending_reader_read() {
            ending_a_pending_tls_reader_read(Ending::Close);
        }

        #[test]
        fn resetting_a_tls_transport_ends_a_pending_reader_read() {
            ending_a_pending_tls_reader_read(Ending::Reset);
        }

        #[test]
        fn dropping_a_tls_transport_ends_a_pending_reader_read() {
            ending_a_pending_tls_reader_read(Ending::DropTransport);
        }

        /// A ciphertext writer failure in the background wakes a pending TLS reader read and a
        /// pending write through their own wakers, and both then fail. The peer reads nothing, so
        /// 64 KiB writes stage ciphertext behind the full socket buffers until one waits for
        /// staging room, and shutting down the socket's sending side fails the writer's next
        /// write without making the socket readable. The read pends first and the write registers
        /// its waker after it, as in `tls_background_failure_wakes_distinct_read_and_write_waiters`.
        #[cfg(target_os = "linux")]
        #[test]
        fn a_tls_background_failure_wakes_a_pending_reader_read_and_a_pending_write() {
            with_accepted_tls(
                ByteStreamLimits::new(64, 64 * 1024, 8).unwrap(),
                |context, transport, peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    let read_signal = Arc::new(WakeSignal::default());
                    let read_waker = Waker::from(Arc::clone(&read_signal));
                    let mut read_context = Context::from_waker(&read_waker);
                    assert!(
                        reader
                            .poll_start_read(&mut read_context, 64, 64)
                            .is_pending()
                    );

                    let write_signal = Arc::new(WakeSignal::default());
                    let write_waker = Waker::from(Arc::clone(&write_signal));
                    let mut write_context = Context::from_waker(&write_waker);
                    let write = || {
                        transport.write(
                            &context,
                            queue(&[&pattern(64 * 1024, 3)]),
                            Duration::ZERO,
                            CancellationToken::never(),
                        )
                    };
                    let mut pending_write = write();
                    // The background writer's progress wakes the waiters, which poll again.
                    // Writing stops once neither is woken for longer than a delayed
                    // acknowledgement takes to free socket room.
                    loop {
                        if let Poll::Ready(written) =
                            pending_write.as_mut().poll(&mut write_context)
                        {
                            written.unwrap();
                            pending_write = write();
                            continue;
                        }
                        let woken = time::timeout(Duration::from_millis(250), async {
                            tokio::select! {
                                biased;
                                () = read_signal.wait() => true,
                                () = write_signal.wait() => false,
                            }
                        })
                        .await;
                        match woken {
                            Err(_) => break,
                            Ok(true) => {
                                assert!(reader.poll_read(&mut read_context).is_pending());
                            }
                            Ok(false) => {}
                        }
                    }

                    observer.shutdown(std::net::Shutdown::Write).unwrap();
                    time::timeout(Duration::from_secs(5), read_signal.wait())
                        .await
                        .expect("the writer's failure wakes the pending read");
                    time::timeout(Duration::from_secs(5), write_signal.wait())
                        .await
                        .expect("the writer's failure wakes the pending write");
                    let Poll::Ready(Err(error)) = reader.poll_read(&mut read_context) else {
                        panic!("the woken read observes the writer's failure");
                    };
                    assert_eq!(error.code(), HttpErrorCode::TRANSPORT_READ_ERROR);
                    assert!(
                        matches!(
                            pending_write.as_mut().poll(&mut write_context),
                            Poll::Ready(Err(_)),
                        ),
                        "the woken write observes the writer's failure",
                    );
                    drop(peer);
                },
            );
        }

        /// Limits under which a TLS reader read can ask for up to 64 KiB.
        fn wide_read_limits() -> ByteStreamLimits {
            ByteStreamLimits::new(65_536, 1024, 8).unwrap()
        }

        /// Sends each of `records` from `peer` as its own TLS record, then waits until the
        /// accepted socket, which `observer` clones, holds all of their ciphertext. A TLS 1.3
        /// record adds a 5-byte header, the content type and a 16-byte tag to its plaintext.
        async fn send_tls_records(
            peer: &mut tokio_rustls::client::TlsStream<TcpStream>,
            observer: &std::net::TcpStream,
            records: &[Vec<u8>],
        ) {
            for record in records {
                peer.write_all(record).await.unwrap();
            }
            peer.flush().await.unwrap();
            wait_until_queued(
                observer,
                records.iter().map(|record| record.len() + 22).sum(),
            )
            .await;
        }

        fn segment_lengths(read: &TransportRead) -> Vec<usize> {
            read.data()
                .segments()
                .map(|segment| segment.len())
                .collect()
        }

        /// Ten small records that one TLS reader read finds decrypted, all within its first offer,
        /// are copied into the reader's buffer and come back as one view of it, with no
        /// exact-size copy.
        #[test]
        fn tls_reader_reads_copy_small_records_into_the_readers_buffer() {
            with_accepted_tls(
                wide_read_limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    let records: Vec<_> = (0..10)
                        .map(|index| pattern(20 + usize::from(index), index))
                        .collect();
                    send_tls_records(&mut peer, &observer, &records).await;
                    let copies = owned_read_copies_for_test();
                    let signal = Arc::new(WakeSignal::default());
                    let read = read_through(&mut reader, &signal, 65_536, 4_000)
                        .await
                        .unwrap();
                    assert_eq!(
                        (
                            owned_read_copies_for_test() - copies,
                            segment_lengths(&read)
                        ),
                        (0, vec![245]),
                        "the records are copied into the reader's buffer and come back as one \
                         view of it, not as an exact-size buffer each",
                    );
                    assert_eq!(read_bytes(read), records.concat());
                    transport.close(&context).unwrap();
                },
            );
        }

        /// TLS reader reads fill the tailroom of the reader's one buffer while each returned view
        /// is held, as owned TCP reader reads do: three reads come back as consecutive views of
        /// one 4_000-byte buffer.
        #[test]
        fn tls_reader_reads_fill_one_buffer_while_their_views_are_held() {
            with_accepted_tls(
                wide_read_limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    let signal = Arc::new(WakeSignal::default());
                    let mut held = Vec::new();
                    for chunk in [&b"one "[..], b"two ", b"six "] {
                        send_tls_records(&mut peer, &observer, &[chunk.to_vec()]).await;
                        let read = read_through(&mut reader, &signal, 65_536, 4_000)
                            .await
                            .unwrap();
                        assert_eq!(read_bytes_ref(&read), chunk);
                        held.push(read);
                    }
                    let starts: Vec<_> = held
                        .iter()
                        .map(|read| read.data().front().unwrap().as_ptr() as usize)
                        .collect();
                    assert_eq!(
                        starts,
                        [starts[0], starts[0] + 4, starts[0] + 8],
                        "each read continues where the held view of the previous read ends",
                    );
                    assert!(
                        held.iter()
                            .all(|read| read.data().backing_capacity_upper_bound() == Some(4_000)),
                        "each view reports the reader's buffer as its backing",
                    );
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A TLS reader read whose first record is larger than its first offer, as an upload's
        /// 16 KiB records are, copies the record into a buffer of exactly its length and takes no
        /// buffer for the reader.
        #[test]
        fn a_tls_reader_read_of_a_record_above_its_offer_copies_it_exactly() {
            with_accepted_tls(
                wide_read_limits(),
                |context, transport, mut peer, _| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    let record = pattern(16 * 1024, 7);
                    let copies = owned_read_copies_for_test();
                    let reservations = tcp_first_reservations_for_test();
                    let signal = Arc::new(WakeSignal::default());
                    // The record's ciphertext is larger than the socket buffers, so the peer
                    // writes it while the read runs.
                    let ((), read) = tokio::join!(
                        async {
                            peer.write_all(&record).await.unwrap();
                            peer.flush().await.unwrap();
                        },
                        read_through(&mut reader, &signal, 65_536, 4_000),
                    );
                    let read = read.unwrap();
                    assert_eq!(
                        (
                            owned_read_copies_for_test() - copies,
                            tcp_first_reservations_for_test() - reservations,
                        ),
                        (1, 0),
                        "the record is copied once, and the reader takes no buffer",
                    );
                    assert_eq!(segment_lengths(&read), [16 * 1024]);
                    assert_eq!(read.data().backing_capacity_upper_bound(), Some(16 * 1024));
                    assert_eq!(read_bytes(read), record);
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A TLS reader read copies whole records into the reader's buffer while they fit its
        /// first offer, then copies each later record exactly, up to the read's maximum. The next
        /// read resumes inside the record that the maximum split, so the reads return every byte
        /// once and in order.
        #[test]
        fn tls_reader_reads_split_records_at_the_offer_and_at_the_maximum() {
            with_accepted_tls(
                wide_read_limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    let records: Vec<_> = (0..10).map(|index| pattern(30, index)).collect();
                    send_tls_records(&mut peer, &observer, &records).await;
                    let signal = Arc::new(WakeSignal::default());
                    let first = read_through(&mut reader, &signal, 250, 100).await.unwrap();
                    let second = read_through(&mut reader, &signal, 250, 100).await.unwrap();
                    assert_eq!(
                        [segment_lengths(&first), segment_lengths(&second)],
                        [vec![90, 30, 30, 30, 30, 30, 10], vec![50]],
                        "three records fill the first offer of 100 bytes, the maximum of 250 \
                         splits the ninth record, and the second read's 50 bytes fit its offer",
                    );
                    assert!(!first.is_eof() && !second.is_eof());
                    assert_eq!(
                        [read_bytes(first), read_bytes(second)].concat(),
                        records.concat(),
                    );
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A TLS reader read that finds records and close_notify returns the records without EOF,
        /// and the next read returns EOF.
        #[test]
        fn a_tls_reader_read_leaves_close_notify_for_the_next_read() {
            with_accepted_tls(
                wide_read_limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    let records: Vec<_> = (0..3).map(|index| pattern(30, index)).collect();
                    for record in &records {
                        peer.write_all(record).await.unwrap();
                    }
                    peer.shutdown().await.unwrap();
                    // The close_notify alert's record holds 2 bytes of plaintext.
                    wait_until_queued(&observer, 3 * (30 + 22) + 2 + 22).await;
                    let signal = Arc::new(WakeSignal::default());
                    let read = read_through(&mut reader, &signal, 65_536, 4_000)
                        .await
                        .unwrap();
                    assert!(!read.is_eof(), "the records come back without EOF");
                    assert_eq!(read_bytes(read), records.concat());
                    let read = read_through(&mut reader, &signal, 65_536, 4_000)
                        .await
                        .unwrap();
                    assert!(read.is_eof(), "close_notify ends the next read");
                    assert!(read.data().is_empty());
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A pending TLS reader read releases the reader's buffer to its thread's free list, so an
        /// idle TLS connection does not hold one, and the next read takes it back.
        #[test]
        fn a_pending_tls_reader_read_releases_the_readers_buffer() {
            with_accepted_tls(
                wide_read_limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    let signal = Arc::new(WakeSignal::default());
                    send_tls_records(&mut peer, &observer, &[b"one ".to_vec()]).await;
                    let read = read_through(&mut reader, &signal, 65_536, 4_000)
                        .await
                        .unwrap();
                    assert_eq!(read_bytes(read), b"one ");
                    let free = free_read_rooms_for_test();
                    let waker = Waker::from(Arc::clone(&signal));
                    let mut context_ = Context::from_waker(&waker);
                    assert!(
                        reader
                            .poll_start_read(&mut context_, 65_536, 4_000)
                            .is_pending()
                    );
                    assert_eq!(
                        free_read_rooms_for_test(),
                        free + 1,
                        "the pending read releases the reader's buffer",
                    );
                    send_tls_records(&mut peer, &observer, &[b"two ".to_vec()]).await;
                    let read = loop {
                        signal.wait().await;
                        if let Poll::Ready(read) = reader.poll_read(&mut context_) {
                            break read.unwrap();
                        }
                    };
                    assert_eq!(read_bytes(read), b"two ");
                    assert_eq!(
                        free_read_rooms_for_test(),
                        free,
                        "the next read takes the released buffer back",
                    );
                    transport.close(&context).unwrap();
                },
            );
        }

        /// Reads one record through `reader`, a read that completes without pending again once
        /// it has bytes and so leaves the reader's buffer in place, then starts the read that
        /// the peer's close ends at its first poll. Returns that read's result and the length of
        /// its thread's free list before it.
        async fn read_to_the_close(
            reader: &mut OwnedReader,
            signal: &Arc<WakeSignal>,
        ) -> (Result<TransportRead, HttpError>, usize) {
            let read = read_through(reader, signal, 65_536, 4_000).await.unwrap();
            assert!(!read.is_eof(), "the record comes back without the close");
            assert_eq!(read_bytes(read), b"one ");
            let free = free_read_rooms_for_test();
            let waker = Waker::from(Arc::clone(signal));
            let mut context = Context::from_waker(&waker);
            let Poll::Ready(ended) = reader.poll_start_read(&mut context, 65_536, 4_000) else {
                panic!("the close is queued behind the record");
            };
            (ended, free)
        }

        /// A TLS reader read that ends at close_notify releases the reader's buffer to its
        /// thread's free list, as a pending read does, so a connection that keeps writing after
        /// the peer's close does not hold it.
        #[test]
        fn a_tls_reader_read_that_ends_at_close_notify_releases_the_readers_buffer() {
            with_accepted_tls(
                wide_read_limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    peer.write_all(b"one ").await.unwrap();
                    peer.shutdown().await.unwrap();
                    // The close_notify alert's record holds 2 bytes of plaintext.
                    wait_until_queued(&observer, (4 + 22) + (2 + 22)).await;
                    let signal = Arc::new(WakeSignal::default());
                    let (ended, free) = read_to_the_close(&mut reader, &signal).await;
                    let ended = ended.unwrap();
                    assert!(ended.is_eof() && ended.data().is_empty());
                    assert_eq!(
                        free_read_rooms_for_test(),
                        free + 1,
                        "the read that ends the stream releases the reader's buffer",
                    );
                    transport.close(&context).unwrap();
                },
            );
        }

        /// A TLS reader read that ends at a FIN without close_notify, which fails with
        /// `TRANSPORT_EOF`, releases the reader's buffer to its thread's free list.
        #[cfg(target_os = "linux")]
        #[test]
        fn a_tls_reader_read_that_ends_without_close_notify_releases_the_readers_buffer() {
            with_accepted_tls(
                wide_read_limits(),
                |context, transport, mut peer, observer| async move {
                    let mut reader = transport
                        .reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TLS transport offers its reader");
                    peer.write_all(b"one ").await.unwrap();
                    peer.flush().await.unwrap();
                    peer.get_mut().0.shutdown().await.unwrap();
                    wait_until_queued(&observer, 4 + 22).await;
                    wait_until_peer_closed(&observer);
                    let signal = Arc::new(WakeSignal::default());
                    let (ended, free) = read_to_the_close(&mut reader, &signal).await;
                    assert_eq!(ended.unwrap_err().code(), HttpErrorCode::TRANSPORT_EOF);
                    assert_eq!(
                        free_read_rooms_for_test(),
                        free + 1,
                        "the read that ends the stream releases the reader's buffer",
                    );
                    transport.close(&context).unwrap();
                },
            );
        }
    }

    /// A TLS stream over the ciphertext probe that turns 4 plaintext bytes into the 6-byte record
    /// `record`.
    fn record_stream(
        transport: OwnedCiphertextStream<CiphertextProbeStream>,
    ) -> OwnedTlsStream<ScriptedTlsStream> {
        OwnedTlsStream::new(ScriptedTlsStream {
            transport,
            ciphertext: b"record",
            accepted_plaintext: 4,
            flushes: VecDeque::new(),
            plaintext_writes: Rc::new(Cell::new(0)),
            wants_write: false,
            wants_write_after_accept: false,
            block_after_first: false,
        })
    }

    /// A timed plaintext write whose ciphertext TCP accepts immediately does not need the
    /// background task, so it does not build a deadline timer. One whose ciphertext is staged
    /// builds exactly one.
    #[test]
    fn tls_timed_write_builds_a_deadline_timer_only_for_staged_ciphertext() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                time::pause();
                let control = CiphertextProbeControl::default();
                control.0.borrow_mut().borrowed_sends = VecDeque::from([CiphertextSend::Write(6)]);
                let transport =
                    OwnedCiphertextStream::new(control.stream([CiphertextSend::Pending]));
                let background = transport.background_for_test();
                let mut stream = record_stream(transport);
                let mut context = Context::from_waker(Waker::noop());
                let data = queue(&[b"ping"]);

                let before = crate::tls::deadline_timers_for_test();
                stream.prepare_write_timeout(Duration::from_secs(60));
                assert!(!stream.begin_owned_write(4));
                assert!(matches!(
                    stream.poll_write_owned(&mut context, &data, false),
                    Poll::Ready(Ok(4)),
                ));
                assert_eq!(control.0.borrow().written, b"record");
                assert!(!background.has_deadline());
                assert_eq!(
                    crate::tls::deadline_timers_for_test() - before,
                    0,
                    "ciphertext TCP took at once needs no deadline timer"
                );

                stream.prepare_write_timeout(Duration::from_secs(60));
                assert!(!stream.begin_owned_write(4));
                assert!(matches!(
                    stream.poll_write_owned(&mut context, &data, false),
                    Poll::Ready(Ok(4)),
                ));
                assert!(background.has_deadline(), "staged ciphertext is timed");
                assert_eq!(crate::tls::deadline_timers_for_test() - before, 1);
            });
    }

    /// A write timeout beyond Tokio's 30-year `sleep` bound gets the deadline
    /// `tokio::time::sleep(timeout)` would, before and after its ciphertext is staged.
    #[test]
    fn tls_write_deadline_clamps_a_long_timeout_like_tokio_sleep() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                time::pause();
                let timeout = Duration::from_secs(86_400 * 365 * 31);
                let control = CiphertextProbeControl::default();
                let transport =
                    OwnedCiphertextStream::new(control.stream([CiphertextSend::Pending]));
                let background = transport.background_for_test();
                let mut stream = record_stream(transport);
                let mut context = Context::from_waker(Waker::noop());
                let data = queue(&[b"ping"]);

                let expected = time::sleep(timeout).deadline();
                stream.prepare_write_timeout(timeout);
                assert!(!stream.begin_owned_write(4));
                assert_eq!(background.deadline(), Some(expected), "unstaged");
                assert!(matches!(
                    stream.poll_write_owned(&mut context, &data, false),
                    Poll::Ready(Ok(4)),
                ));
                assert!(control.0.borrow().written.is_empty());
                assert_eq!(background.deadline(), Some(expected), "staged");
            });
    }

    /// The deadline of staged ciphertext runs from the start of its plaintext write, not from the
    /// staging: time that passes between `begin_owned_write` and the poll that stages counts.
    #[test]
    fn tls_staged_ciphertext_deadline_runs_from_the_write_start() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                time::pause();
                let timeout = Duration::from_secs(5);
                let before_staging = Duration::from_secs(2);
                let control = CiphertextProbeControl::default();
                let transport =
                    OwnedCiphertextStream::new(control.stream([CiphertextSend::Pending]));
                let background = transport.background_for_test();
                let mut stream = record_stream(transport);
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut background_context = Context::from_waker(&waker);
                let mut context = Context::from_waker(Waker::noop());
                let data = queue(&[b"ping"]);

                stream.prepare_write_timeout(timeout);
                assert!(!stream.begin_owned_write(4));
                time::advance(before_staging).await;
                assert!(matches!(
                    stream.poll_write_owned(&mut context, &data, false),
                    Poll::Ready(Ok(4)),
                ));
                assert!(background.poll(&mut background_context).is_pending());
                assert!(!signal.take());

                time::advance(timeout - before_staging - Duration::from_millis(1)).await;
                tokio::task::yield_now().await;
                assert!(
                    !signal.take(),
                    "the deadline did not pass before its write's start plus the timeout"
                );
                assert!(background.poll(&mut background_context).is_pending());

                time::advance(Duration::from_millis(2)).await;
                tokio::task::yield_now().await;
                assert!(
                    signal.take(),
                    "the deadline passed at its write's start plus the timeout"
                );
                assert!(background.poll(&mut background_context).is_ready());
                let Poll::Ready(Err(error)) = Pin::new(&mut stream).poll_flush(&mut context) else {
                    panic!("the background timeout is sticky");
                };
                assert_ciphertext_write_timeout(&error);
                assert!(control.0.borrow().reset);
            });
    }

    /// A plaintext write still unstaged when its deadline passes stages its ciphertext instead of
    /// handing it to TCP, and the background fails it with the timeout.
    #[test]
    fn tls_write_polled_after_its_deadline_stages_and_times_out() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                time::pause();
                let timeout = Duration::from_secs(1);
                let control = CiphertextProbeControl::default();
                control.0.borrow_mut().borrowed_sends = VecDeque::from([CiphertextSend::Write(6)]);
                let transport =
                    OwnedCiphertextStream::new(control.stream([CiphertextSend::Pending]));
                let background = transport.background_for_test();
                let mut stream = record_stream(transport);
                let signal = Arc::new(WakeSignal::default());
                let waker = Waker::from(Arc::clone(&signal));
                let mut background_context = Context::from_waker(&waker);
                let mut context = Context::from_waker(Waker::noop());
                let data = queue(&[b"ping"]);

                stream.prepare_write_timeout(timeout);
                assert!(!stream.begin_owned_write(4));
                time::advance(timeout + Duration::from_millis(1)).await;
                assert!(matches!(
                    stream.poll_write_owned(&mut context, &data, false),
                    Poll::Ready(Ok(4)),
                ));
                assert!(
                    control.0.borrow().written.is_empty(),
                    "an expired write's ciphertext does not go to TCP directly"
                );
                assert!(background.has_deadline());
                assert!(background.poll(&mut background_context).is_ready());
                let Poll::Ready(Err(error)) = Pin::new(&mut stream).poll_flush(&mut context) else {
                    panic!("the background timeout is sticky");
                };
                assert_ciphertext_write_timeout(&error);
                assert_eq!(control.0.borrow().operations, Vec::<&str>::new());
            });
    }

    /// The background's deadline failure, typed so that `write_io_error` reports `WRITE_TIMEOUT`.
    fn assert_ciphertext_write_timeout(error: &io::Error) {
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(
            error
                .get_ref()
                .is_some_and(|cause| cause.is::<crate::tls::CiphertextWriteTimeout>()),
            "the background deadline failure keeps its typed cause: {error:?}"
        );
    }

    /// A timed write whose ciphertext TCP accepts immediately does not build a deadline timer.
    /// The next one, whose ciphertext is staged, builds its timer only at the staging, yet the
    /// deadline still runs from that write's start, and its expiry reports `WRITE_TIMEOUT` to
    /// the operation it poisons.
    #[test]
    fn tls_lazily_built_write_deadline_reports_write_timeout() {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                time::pause();
                let (worker, driver) = WorkerDriver::new(4).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let timeout = Duration::from_millis(20);
                        let control = CiphertextProbeControl::default();
                        control.0.borrow_mut().borrowed_sends =
                            VecDeque::from([CiphertextSend::Write(6)]);
                        let transport =
                            OwnedCiphertextStream::new(control.stream([CiphertextSend::Pending]));
                        let background = transport.background_for_test();
                        let background_task = {
                            let background = background.clone();
                            tokio::task::spawn_local(async move {
                                std::future::poll_fn(|task_context| background.poll(task_context))
                                    .await;
                                time::Instant::now()
                            })
                        };
                        let stream = owned_from_stream(
                            &context,
                            record_stream(transport),
                            SocketAddress::default(),
                            SocketAddress::default(),
                            None,
                            limits(),
                        )
                        .unwrap();
                        let timers = crate::tls::deadline_timers_for_test();

                        let first = stream
                            .write(
                                &context,
                                queue(&[b"warm"]),
                                timeout,
                                CancellationToken::never(),
                            )
                            .await
                            .expect("TCP takes the first write's ciphertext at once");
                        assert_eq!(first.bytes_written, 4);
                        assert_eq!(control.0.borrow().written, b"record");
                        assert!(!background.has_deadline());
                        assert_eq!(
                            crate::tls::deadline_timers_for_test() - timers,
                            0,
                            "ciphertext TCP took at once builds no deadline timer"
                        );

                        let started = time::Instant::now();
                        let second = stream
                            .write(
                                &context,
                                queue(&[b"ping"]),
                                timeout,
                                CancellationToken::never(),
                            )
                            .await
                            .expect("the second write's plaintext is reported once staged");
                        assert_eq!(second.bytes_written, 4);
                        assert!(background.has_deadline(), "staged ciphertext is timed");
                        assert_eq!(
                            crate::tls::deadline_timers_for_test() - timers,
                            1,
                            "the staging builds the deadline timer"
                        );

                        let elapsed = background_task.await.unwrap() - started;
                        assert!(
                            elapsed >= timeout && elapsed <= timeout + Duration::from_millis(1),
                            "the lazily built deadline runs from its write's start, within the \
                             timer's 1 ms tick: {elapsed:?}"
                        );
                        let error = stream
                            .write(
                                &context,
                                queue(&[b"x"]),
                                Duration::ZERO,
                                CancellationToken::never(),
                            )
                            .await
                            .expect_err("the background timeout poisons the next operation");
                        assert_eq!(error.code(), HttpErrorCode::WRITE_TIMEOUT);
                        assert_eq!(error.bytes_written(), 0);
                        let mut cause = std::error::Error::source(error.error());
                        let mut typed = false;
                        while let Some(current) = cause {
                            typed |= current.is::<crate::tls::CiphertextWriteTimeout>()
                                || current.downcast_ref::<io::Error>().is_some_and(|io| {
                                    io.get_ref().is_some_and(|inner| {
                                        inner.is::<crate::tls::CiphertextWriteTimeout>()
                                    })
                                });
                            cause = current.source();
                        }
                        assert!(typed, "the typed timeout is the error's cause: {error:?}");
                        let state = control.0.borrow();
                        assert!(state.reset);
                        assert!(state.abandoned);
                        assert_eq!(state.written, b"record");
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                call.await.unwrap();
                worker.begin_shutdown();
                driver_task.await.unwrap();
            }));
    }

    /// The plaintext that `BlockedTlsClose`'s server writes before its
    /// close_notify: several times the socket buffers and the ciphertext
    /// staging limit together.
    #[cfg(target_os = "linux")]
    const BLOCKED_CLOSE_PAYLOAD: usize = 512 * 1024;

    /// What a `BlockedTlsClose` client read, how its TLS stream ended, and
    /// what its next TCP read returned.
    #[cfg(target_os = "linux")]
    type BlockedCloseEnd = (Vec<u8>, io::Result<()>, io::Result<usize>);

    /// One TLS connection, accepted on the only worker of a runtime, whose
    /// server writes `BLOCKED_CLOSE_PAYLOAD` bytes and then shuts the TLS
    /// stream down while the client reads nothing. Both socket buffers are 4
    /// KiB, so the ciphertext writer holds staged ciphertext, with the
    /// close_notify queued behind it, until the client reads.
    ///
    /// The stream's owner is a plain local task, not a worker command or
    /// scope, so only the ciphertext writer can hold the worker open for the
    /// flush. The owner drops the stream once its TLS shutdown completes.
    #[cfg(target_os = "linux")]
    struct BlockedTlsClose {
        read: std::sync::mpsc::SyncSender<()>,
        client: std::thread::JoinHandle<BlockedCloseEnd>,
    }

    #[cfg(target_os = "linux")]
    impl BlockedTlsClose {
        fn start() -> (RuntimeOwner, Self) {
            let (certificate, server_config) = tls_fixture();
            let runtime = RuntimeOwner::start(RuntimeConfig {
                workers: 1,
                command_capacity: 4,
            })
            .unwrap();
            let worker = runtime.handle().worker(0).unwrap();
            let (bound_tx, bound_rx) = std::sync::mpsc::sync_channel(1);
            let (owned_tx, owned_rx) = std::sync::mpsc::sync_channel(1);
            worker
                .spawn_local(move |context| async move {
                    let socket = TcpSocket::new_v4().unwrap();
                    socket.set_send_buffer_size(4096).unwrap();
                    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                    let listener = socket.listen(1).unwrap();
                    bound_tx.send(listener.local_addr().unwrap()).unwrap();
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut wire = OwnedCiphertextStream::new(AcceptedTcpStream::new(stream));
                    wire.start_background_for_test(&context).unwrap();
                    let mut tls = TlsAcceptor::from(server_config).accept(wire).await.unwrap();
                    tokio::task::spawn_local(async move {
                        let payload = vec![b'p'; BLOCKED_CLOSE_PAYLOAD];
                        if tls.write_all(&payload).await.is_ok() {
                            let _ = tls.shutdown().await;
                        }
                    });
                    owned_tx.send(()).unwrap();
                })
                .unwrap();
            let destination = bound_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let (handshaken_tx, handshaken_rx) = std::sync::mpsc::sync_channel(1);
            let (read, read_rx) = std::sync::mpsc::sync_channel(1);
            let client = std::thread::spawn(move || {
                let runtime = Builder::new_current_thread().enable_all().build().unwrap();
                let mut tls = runtime.block_on(async {
                    let socket = TcpSocket::new_v4().unwrap();
                    socket.set_recv_buffer_size(4096).unwrap();
                    let stream = socket.connect(destination).await.unwrap();
                    let mut roots = RootCertStore::empty();
                    roots.add(CertificateDer::from(certificate)).unwrap();
                    let config =
                        ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
                            .with_safe_default_protocol_versions()
                            .unwrap()
                            .with_root_certificates(roots)
                            .with_no_client_auth();
                    TlsConnector::from(Arc::new(config))
                        .connect(ServerName::try_from("localhost").unwrap(), stream)
                        .await
                        .unwrap()
                });
                handshaken_tx.send(()).unwrap();
                read_rx.recv().unwrap();
                runtime.block_on(async {
                    let mut received = Vec::new();
                    let tls_end =
                        time::timeout(Duration::from_secs(10), tls.read_to_end(&mut received))
                            .await
                            .expect("the server ends the TLS stream")
                            .map(drop);
                    let (mut tcp, _) = tls.into_inner();
                    let tcp_end = time::timeout(Duration::from_secs(10), tcp.read(&mut [0; 1]))
                        .await
                        .expect("the server ends the TCP stream");
                    (received, tls_end, tcp_end)
                })
            });
            handshaken_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            owned_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            (runtime, Self { read, client })
        }

        /// Lets the client read until the server ends the connection.
        fn read_to_end(self) -> BlockedCloseEnd {
            self.read.send(()).unwrap();
            self.client.join().unwrap()
        }
    }

    #[cfg(target_os = "linux")]
    fn await_quiesce(quiesced: QuiesceFuture) {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async { time::timeout(Duration::from_secs(10), quiesced).await })
            .expect("quiesce finishes")
            .unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn tls_close_notify_flushes_before_graceful_worker_quiesce() {
        let (mut runtime, client) = BlockedTlsClose::start();
        let worker = runtime.handle().worker(0).unwrap();
        let quiesced = runtime.handle().quiesce(Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            worker.state(),
            WorkerState::Open,
            "the pending close_notify flush holds graceful quiesce open"
        );

        let (received, tls_end, tcp_end) = client.read_to_end();
        tls_end.expect("the client reads the close_notify before TCP ends");
        assert_eq!(received.len(), BLOCKED_CLOSE_PAYLOAD);
        assert_eq!(
            tcp_end.expect("TCP ends cleanly"),
            0,
            "then TCP reaches EOF"
        );
        await_quiesce(quiesced);
        assert_eq!(runtime.join().unwrap().workers_forced, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn tls_writer_cleanup_runs_at_force_deadline() {
        let (mut runtime, client) = BlockedTlsClose::start();
        let worker = runtime.handle().worker(0).unwrap();
        await_quiesce(runtime.handle().quiesce(Duration::from_millis(100)));
        assert_eq!(
            runtime.join().unwrap().workers_forced,
            1,
            "the blocked ciphertext writer was still running at the deadline"
        );
        let stats = worker.poll_stats();
        assert_eq!(
            (stats.cleanups_registered, stats.cleanups_active),
            (0, 0),
            "{stats:?}"
        );

        let (received, tls_end, _) = client.read_to_end();
        assert!(
            tls_end.is_err(),
            "the forced close discards the staged close_notify"
        );
        assert!(received.len() < BLOCKED_CLOSE_PAYLOAD);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn tls_accept_after_worker_quiesce_starts_is_dropped() {
        let (_, server_config) = tls_fixture();
        let options = TlsServerOptions::from_rustls_config(Arc::unwrap_or_clone(server_config));
        let mut runtime = RuntimeOwner::start(RuntimeConfig {
            workers: 1,
            command_capacity: 4,
        })
        .unwrap();
        let worker = runtime.handle().worker(0).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (accepted, _) = listener.accept().unwrap();
        let (quiescing_tx, quiescing_rx) = oneshot::channel::<()>();
        let (refused_tx, refused_rx) = std::sync::mpsc::sync_channel(1);
        worker
            .spawn_local(move |context| async move {
                let _ = quiescing_rx.await;
                let accept = TlsTransport::accept(
                    &context,
                    accepted,
                    options,
                    limits(),
                    Duration::from_secs(1),
                    CancellationToken::never(),
                )
                .await;
                refused_tx
                    .send(
                        accept
                            .err()
                            .map(|error| (error.code(), tls_handshake_failure_kind(&error))),
                    )
                    .unwrap();
            })
            .unwrap();

        let quiesced = runtime.handle().quiesce(Duration::from_secs(10));
        quiescing_tx.send(()).unwrap();
        assert_eq!(
            refused_rx.recv_timeout(Duration::from_secs(10)).unwrap(),
            Some((HttpErrorCode::DROPPED, TlsHandshakeFailureKind::Cancelled)),
            "a TLS accept that starts after quiesce begins is refused before its handshake, \
             which counts as a cancellation"
        );
        await_quiesce(quiesced);
        assert_eq!(runtime.join().unwrap().workers_forced, 0);
        drop(client);
    }

    /// Accepts one loopback connection, drives its client side with `client`,
    /// and returns the error from `TlsTransport::accept`.
    fn tls_accept_error<Client>(
        options: TlsServerOptions,
        timeout: Duration,
        cancellation: CancellationToken,
        client: impl FnOnce(TcpStream) -> Client + 'static,
    ) -> HttpError
    where
        Client: Future<Output = ()> + 'static,
    {
        tls_accept_error_observed(options, timeout, cancellation, |stream, _| client(stream))
    }

    /// Like `tls_accept_error`, and also passes `client` a nonblocking clone
    /// of the accepted socket, so it can see which bytes the server has read.
    fn tls_accept_error_observed<Client>(
        options: TlsServerOptions,
        timeout: Duration,
        cancellation: CancellationToken,
        client: impl FnOnce(TcpStream, std::net::TcpStream) -> Client + 'static,
    ) -> HttpError
    where
        Client: Future<Output = ()> + 'static,
    {
        tls_accept_error_timed(options, timeout, cancellation, client).0
    }

    /// Like `tls_accept_error_observed`, and also returns how long the accept
    /// took, from just before `TlsTransport::accept` until it failed.
    fn tls_accept_error_timed<Client>(
        options: TlsServerOptions,
        timeout: Duration,
        cancellation: CancellationToken,
        client: impl FnOnce(TcpStream, std::net::TcpStream) -> Client + 'static,
    ) -> (HttpError, Duration)
    where
        Client: Future<Output = ()> + 'static,
    {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let stream = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (accepted, _) = listener.accept().await.unwrap();
                let accepted = accepted.into_std().unwrap();
                let client =
                    tokio::task::spawn_local(client(stream, accepted.try_clone().unwrap()));
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let started = time::Instant::now();
                        match TlsTransport::accept(
                            &context,
                            accepted,
                            options,
                            limits(),
                            timeout,
                            cancellation,
                        )
                        .await
                        {
                            Ok(_) => panic!("the TLS accept must fail"),
                            Err(error) => (error, started.elapsed()),
                        }
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                let error = time::timeout(Duration::from_secs(10), call)
                    .await
                    .expect("the TLS accept must finish")
                    .unwrap();
                time::timeout(Duration::from_secs(10), client)
                    .await
                    .expect("the client must finish")
                    .unwrap();
                worker.begin_shutdown();
                time::timeout(Duration::from_secs(10), driver_task)
                    .await
                    .expect("worker shutdown must remain bounded")
                    .unwrap();
                error
            }))
    }

    /// Reads from `stream` until the server closes it or 10 s pass.
    async fn read_until_closed(mut stream: impl AsyncRead + Unpin) {
        let mut buffer = [0; 1024];
        let _ = time::timeout(Duration::from_secs(10), async {
            while matches!(stream.read(&mut buffer).await, Ok(read) if read > 0) {}
        })
        .await;
    }

    #[test]
    fn tls_failure_kind_untrusted_client_certificate() {
        let server = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "trusted client CA");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let trusted_ca = ca_params
            .self_signed(&rcgen::KeyPair::generate().unwrap())
            .unwrap();
        // Self-signed, so its issuer is not the trusted CA.
        let untrusted_client =
            rcgen::generate_simple_self_signed(vec!["client".to_owned()]).unwrap();
        let options = TlsServerOptions::new_with_client_auth(
            vec![server.cert.der().to_vec().into_boxed_slice()],
            server
                .signing_key
                .serialized_der()
                .to_vec()
                .into_boxed_slice(),
            Vec::new(),
            vec![trusted_ca.der().to_vec().into_boxed_slice()],
        )
        .unwrap();
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(server.cert.der().to_vec()))
            .unwrap();
        let client_config =
            ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_client_auth_cert(
                    vec![CertificateDer::from(untrusted_client.cert.der().to_vec())],
                    PrivateKeyDer::try_from(untrusted_client.signing_key.serialized_der().to_vec())
                        .unwrap(),
                )
                .unwrap();

        let error = tls_accept_error(
            options,
            Duration::from_secs(10),
            CancellationToken::never(),
            move |stream| async move {
                // A TLS 1.3 client finishes its handshake before the server
                // checks its certificate, then reads the server's alert.
                if let Ok(tls) = TlsConnector::from(Arc::new(client_config))
                    .connect(ServerName::try_from("localhost").unwrap(), stream)
                    .await
                {
                    read_until_closed(tls).await;
                }
            },
        );

        assert_eq!(
            tls_handshake_failure_kind(&error),
            TlsHandshakeFailureKind::Certificate,
            "{error:?}"
        );
        assert!(
            matches!(
                tls_handshake_rustls_error(&error),
                Some(rustls::Error::InvalidCertificate(
                    rustls::CertificateError::UnknownIssuer
                ))
            ),
            "{:?}",
            tls_handshake_rustls_error(&error)
        );
    }

    #[test]
    fn tls_failure_kind_plaintext_bytes() {
        let (_, server_config) = tls_fixture();
        let options = TlsServerOptions::from_rustls_config(Arc::unwrap_or_clone(server_config));

        let error = tls_accept_error(
            options,
            Duration::from_secs(10),
            CancellationToken::never(),
            |mut stream| async move {
                stream
                    .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .await
                    .unwrap();
                read_until_closed(stream).await;
            },
        );

        assert_eq!(
            tls_handshake_failure_kind(&error),
            TlsHandshakeFailureKind::Protocol,
            "{error:?}"
        );
        assert!(
            tls_handshake_rustls_error(&error).is_some(),
            "rustls rejected the bytes: {error:?}"
        );
    }

    /// A client's first TLS flight, its ClientHello.
    fn client_hello() -> Vec<u8> {
        client_hello_offering(Vec::new())
    }

    /// A ClientHello that offers the ALPN `protocols`.
    fn client_hello_offering(protocols: Vec<Vec<u8>>) -> Vec<u8> {
        let mut config = ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(RootCertStore::empty())
            .with_no_client_auth();
        config.alpn_protocols = protocols;
        let mut client_hello = Vec::new();
        rustls::ClientConnection::new(Arc::new(config), ServerName::try_from("localhost").unwrap())
            .unwrap()
            .write_tls(&mut client_hello)
            .unwrap();
        client_hello
    }

    #[test]
    fn tls_failure_kind_client_eof_mid_handshake() {
        let (_, server_config) = tls_fixture();
        let options = TlsServerOptions::from_rustls_config(Arc::unwrap_or_clone(server_config));
        let client_hello = client_hello();

        let error = tls_accept_error(
            options,
            Duration::from_secs(10),
            CancellationToken::never(),
            move |mut stream| async move {
                // Half a ClientHello, then FIN.
                stream
                    .write_all(&client_hello[..client_hello.len() / 2])
                    .await
                    .unwrap();
                stream.shutdown().await.unwrap();
                read_until_closed(stream).await;
            },
        );

        assert_eq!(
            tls_handshake_failure_kind(&error),
            TlsHandshakeFailureKind::Eof,
            "{error:?}"
        );
    }

    #[test]
    fn tls_failure_kind_tcp_reset() {
        let (_, server_config) = tls_fixture();
        let options = TlsServerOptions::from_rustls_config(Arc::unwrap_or_clone(server_config));
        let client_hello = client_hello();

        let error = tls_accept_error_observed(
            options,
            Duration::from_secs(10),
            CancellationToken::never(),
            move |mut stream, accepted| async move {
                // Half a ClientHello. Wait for all of it to reach the server's
                // socket without yielding, so the worker cannot read any first.
                let half = &client_hello[..client_hello.len() / 2];
                stream.write_all(half).await.unwrap();
                let mut queued = vec![0; half.len()];
                let deadline = time::Instant::now() + Duration::from_secs(10);
                while !matches!(accepted.peek(&mut queued), Ok(peeked) if peeked == half.len()) {
                    assert!(time::Instant::now() < deadline, "the bytes must arrive");
                    std::thread::yield_now();
                }
                // Once the handshake has read all of them, it waits for the rest.
                loop {
                    match accepted.peek(&mut [0]) {
                        Ok(_) => tokio::task::yield_now().await,
                        Err(error) => {
                            assert_eq!(error.kind(), io::ErrorKind::WouldBlock, "{error}");
                            break;
                        }
                    }
                }
                #[expect(deprecated, reason = "Tokio's only linger-zero reset setter")]
                let linger = stream.set_linger(Some(Duration::ZERO));
                linger.unwrap();
                drop(stream);
            },
        );

        assert_eq!(
            tls_handshake_failure_kind(&error),
            TlsHandshakeFailureKind::Io,
            "{error:?}"
        );
        assert_eq!(
            error.code(),
            HttpErrorCode::TRANSPORT_READ_ERROR,
            "the handshake's read of the reset socket failed: {error:?}"
        );
    }

    #[test]
    fn tls_failure_kind_stalled_handshake() {
        let (_, server_config) = tls_fixture();
        let options = TlsServerOptions::from_rustls_config(Arc::unwrap_or_clone(server_config));

        // The client connects and never sends a ClientHello.
        let error = tls_accept_error(
            options,
            Duration::from_millis(100),
            CancellationToken::never(),
            read_until_closed,
        );

        assert_eq!(
            tls_handshake_failure_kind(&error),
            TlsHandshakeFailureKind::Timeout,
            "{error:?}"
        );
    }

    #[test]
    fn tls_failure_kind_cancellation() {
        let (_, server_config) = tls_fixture();
        let options = TlsServerOptions::from_rustls_config(Arc::unwrap_or_clone(server_config));
        let cancellation = CancellationSource::new();
        let token = cancellation.token();

        // The client never sends a ClientHello, and cancels the accept once it
        // is waiting for one.
        let error = tls_accept_error(
            options,
            Duration::from_secs(10),
            token,
            move |stream| async move {
                time::sleep(Duration::from_millis(50)).await;
                cancellation.request_cancellation();
                read_until_closed(stream).await;
            },
        );

        assert_eq!(
            tls_handshake_failure_kind(&error),
            TlsHandshakeFailureKind::Cancelled,
            "{error:?}"
        );
    }

    #[test]
    fn tls_failure_kind_maps_other_rustls_errors_and_unknown_codes() {
        let rustls_failure =
            |error: rustls::Error| tls_error(io::Error::new(io::ErrorKind::InvalidData, error));
        for (error, kind) in [
            (
                rustls_failure(rustls::Error::NoCertificatesPresented),
                TlsHandshakeFailureKind::Certificate,
            ),
            (
                rustls_failure(rustls::Error::InvalidCertRevocationList(
                    rustls::CertRevocationListError::BadSignature,
                )),
                TlsHandshakeFailureKind::Certificate,
            ),
            (
                rustls_failure(rustls::Error::AlertReceived(
                    rustls::AlertDescription::HandshakeFailure,
                )),
                TlsHandshakeFailureKind::Protocol,
            ),
            (
                HttpError::new(HttpErrorCode::ENHANCE_YOUR_CALM),
                TlsHandshakeFailureKind::Other,
            ),
        ] {
            assert_eq!(tls_handshake_failure_kind(&error), kind, "{error:?}");
        }
    }

    /// A CA certificate with the parameters and key that issue under it.
    struct TestCa {
        params: rcgen::CertificateParams,
        key: rcgen::KeyPair,
        der: Box<[u8]>,
        pem: String,
    }

    impl TestCa {
        /// A self-signed CA named `name`.
        fn root(name: &str) -> Self {
            let params = ca_params(name);
            let key = rcgen::KeyPair::generate().unwrap();
            let certificate = params.self_signed(&key).unwrap();
            Self {
                der: certificate.der().to_vec().into(),
                pem: certificate.pem(),
                params,
                key,
            }
        }

        /// A CA with `params` and its own new key, issued by this CA.
        fn issue_ca(&self, params: rcgen::CertificateParams) -> Self {
            self.issue_ca_with_key(params, rcgen::KeyPair::generate().unwrap())
        }

        /// A CA with `params` and `key`, issued by this CA.
        fn issue_ca_with_key(&self, params: rcgen::CertificateParams, key: rcgen::KeyPair) -> Self {
            let certificate = params
                .signed_by(&key, &rcgen::Issuer::from_params(&self.params, &self.key))
                .unwrap();
            Self {
                der: certificate.der().to_vec().into(),
                pem: certificate.pem(),
                params,
                key,
            }
        }

        /// A client certificate issued by this CA, and its private key.
        fn issue_client(&self) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
            let mut params = rcgen::CertificateParams::new(vec!["client".to_owned()]).unwrap();
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, "client");
            let key = rcgen::KeyPair::generate().unwrap();
            let certificate = params
                .signed_by(&key, &rcgen::Issuer::from_params(&self.params, &self.key))
                .unwrap();
            (
                certificate.der().clone(),
                PrivateKeyDer::try_from(key.serialized_der().to_vec()).unwrap(),
            )
        }

        /// A `localhost` server certificate issued by this CA, and its private
        /// key, both DER.
        fn issue_server(&self) -> (Box<[u8]>, Box<[u8]>) {
            let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
            let key = rcgen::KeyPair::generate().unwrap();
            let certificate = params
                .signed_by(&key, &rcgen::Issuer::from_params(&self.params, &self.key))
                .unwrap();
            (
                certificate.der().to_vec().into(),
                key.serialized_der().to_vec().into(),
            )
        }

        fn certificate(&self) -> CertificateDer<'static> {
            CertificateDer::from(self.der.to_vec())
        }
    }

    /// Unconstrained CA parameters with the common name `name`.
    fn ca_params(name: &str) -> rcgen::CertificateParams {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
    }

    /// The server's self-signed `localhost` certificate and its key.
    struct ServerIdentity {
        certificate: Box<[u8]>,
        key: Box<[u8]>,
    }

    impl ServerIdentity {
        fn new() -> Self {
            let generated =
                rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            Self {
                certificate: generated.cert.der().to_vec().into(),
                key: generated.signing_key.serialized_der().to_vec().into(),
            }
        }

        fn settings(&self) -> TlsServerSettings {
            TlsServerSettings::new(vec![self.certificate.clone()], self.key.clone())
        }

        /// A client that trusts this server, offers `versions` and presents
        /// `client`'s certificate chain and key, if any.
        fn client(
            &self,
            client: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
            versions: &[&'static rustls::SupportedProtocolVersion],
        ) -> ClientConfig {
            let builder = self.client_builder(versions);
            match client {
                Some((chain, key)) => builder.with_client_auth_cert(chain, key).unwrap(),
                None => builder.with_no_client_auth(),
            }
        }

        /// A client config builder that trusts this server and offers `versions`.
        fn client_builder(
            &self,
            versions: &[&'static rustls::SupportedProtocolVersion],
        ) -> rustls::ConfigBuilder<ClientConfig, rustls::client::WantsClientCert> {
            let mut roots = RootCertStore::empty();
            roots
                .add(CertificateDer::from(self.certificate.to_vec()))
                .unwrap();
            ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
                .with_protocol_versions(versions)
                .unwrap()
                .with_root_certificates(roots)
        }
    }

    /// What one TLS accept with client verification observed.
    struct ClientAuthOutcome {
        /// The accept's result: the client certificate the server exposes, if any.
        server: Result<Option<PeerIdentity>, HttpError>,
        /// Whether the server resumed a session.
        server_resumed: bool,
        /// The protocol ALPN selected, as the accepted transport reports it.
        server_protocol: Option<Vec<u8>>,
        /// The negotiated key exchange group reported by the accepted transport.
        server_key_exchange_group: Option<String>,
        /// The client's handshake result, with the protocol ALPN selected.
        client_handshake: Result<Option<Vec<u8>>, io::Error>,
        /// What the client read after sending `ping`.
        client_received: Vec<u8>,
    }

    /// Accepts one loopback TLS connection with `options` from a client using
    /// `client_config`. After a handshake that succeeds on both sides, the
    /// client sends `ping`, and the server answers `pong` and closes.
    fn accept_with_client_auth(
        options: TlsServerOptions,
        client_config: ClientConfig,
    ) -> ClientAuthOutcome {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(LocalSet::new().run_until(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let stream = TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (accepted, _) = listener.accept().await.unwrap();
                let accepted = accepted.into_std().unwrap();
                let client = tokio::task::spawn_local(async move {
                    let mut tls = match TlsConnector::from(Arc::new(client_config))
                        .connect(ServerName::try_from("localhost").unwrap(), stream)
                        .await
                    {
                        Ok(tls) => tls,
                        Err(error) => return (Err(error), Vec::new()),
                    };
                    let protocol = tls.get_ref().1.alpn_protocol().map(<[u8]>::to_vec);
                    // A TLS 1.3 client finishes its handshake before the server
                    // checks its certificate, then reads the server's alert.
                    let mut received = Vec::new();
                    if tls.write_all(b"ping").await.is_ok() {
                        let _ =
                            time::timeout(Duration::from_secs(10), tls.read_to_end(&mut received))
                                .await;
                    }
                    (Ok(protocol), received)
                });
                let (worker, driver) = WorkerDriver::new(8).unwrap();
                let call = worker
                    .call_local(move |context| async move {
                        let transport = TlsTransport::accept(
                            &context,
                            accepted,
                            options,
                            limits(),
                            Duration::from_secs(10),
                            CancellationToken::never(),
                        )
                        .await?;
                        let identity = transport.peer_identity(&context).unwrap();
                        assert_eq!(
                            transport
                                .peer_identity(&context)
                                .unwrap()
                                .map(|again| again.as_bytes().as_ptr()),
                            identity.as_ref().map(|first| first.as_bytes().as_ptr()),
                            "the transport keeps one copy of the client certificate",
                        );
                        let resumed = transport.connection_info().session_resumed();
                        let protocol = transport
                            .connection_info()
                            .application_protocol()
                            .map(<[u8]>::to_vec);
                        let group = transport
                            .connection_info()
                            .key_exchange_group()
                            .map(str::to_owned);
                        let stream = transport.into_byte_stream();
                        let request = stream
                            .read(
                                &context,
                                4,
                                4,
                                Duration::from_secs(10),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        assert_eq!(read_bytes(request), b"ping");
                        stream
                            .write(
                                &context,
                                queue(&[b"pong"]),
                                Duration::from_secs(10),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap();
                        stream.close(&context).unwrap();
                        Ok((identity, resumed, protocol, group))
                    })
                    .unwrap();
                let driver_task = tokio::task::spawn_local(driver);
                let server = time::timeout(Duration::from_secs(10), call)
                    .await
                    .expect("the TLS accept must finish")
                    .unwrap();
                let (client_handshake, client_received) =
                    time::timeout(Duration::from_secs(10), client)
                        .await
                        .expect("the client must finish")
                        .unwrap();
                worker.begin_shutdown();
                time::timeout(Duration::from_secs(10), driver_task)
                    .await
                    .expect("worker shutdown must remain bounded")
                    .unwrap();
                let (server_resumed, server_protocol, server_key_exchange_group) = match &server {
                    Ok((_, resumed, protocol, group)) => {
                        (*resumed, protocol.clone(), group.clone())
                    }
                    Err(_) => (false, None, None),
                };
                ClientAuthOutcome {
                    server_resumed,
                    server_protocol,
                    server_key_exchange_group,
                    server: server.map(|(identity, _, _, _)| identity),
                    client_handshake,
                    client_received,
                }
            }))
    }

    /// Returns the rustls error that failed the server's accept.
    fn rejected_certificate(outcome: &ClientAuthOutcome) -> &rustls::Error {
        let error = outcome
            .server
            .as_ref()
            .expect_err("the server must reject the client");
        assert_eq!(
            tls_handshake_failure_kind(error),
            TlsHandshakeFailureKind::Certificate,
            "{error:?}"
        );
        tls_handshake_rustls_error(error).expect("rustls failed the handshake")
    }

    fn bundle(certificates: &[&TestCa]) -> TlsClientTrust {
        TlsClientTrust::from_der(certificates.iter().map(|ca| ca.der.clone()).collect()).unwrap()
    }

    #[test]
    fn if_presented_accepts_anonymous_client() {
        let server = ServerIdentity::new();
        let root = TestCa::root("client root CA");
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_client_verification(TlsClientVerification::IfPresented(bundle(&[&root]))),
        )
        .unwrap();

        let outcome =
            accept_with_client_auth(options, server.client(None, rustls::DEFAULT_VERSIONS));

        assert_eq!(
            outcome.server.unwrap(),
            None,
            "a client without a certificate has no peer identity"
        );
        assert_eq!(
            outcome.client_received, b"pong",
            "application bytes flow both ways after the handshake"
        );
    }

    #[test]
    fn always_rejects_anonymous() {
        let server = ServerIdentity::new();
        let root = TestCa::root("client root CA");
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_client_verification(TlsClientVerification::Always(bundle(&[&root]))),
        )
        .unwrap();

        let outcome =
            accept_with_client_auth(options, server.client(None, rustls::DEFAULT_VERSIONS));

        assert!(
            matches!(
                rejected_certificate(&outcome),
                rustls::Error::NoCertificatesPresented
            ),
            "{:?}",
            outcome.server.err()
        );
    }

    #[test]
    fn if_presented_exposes_valid_client_der() {
        let server = ServerIdentity::new();
        let root = TestCa::root("client root CA");
        let intermediate = root.issue_ca(ca_params("client intermediate CA"));
        let (leaf, key) = intermediate.issue_client();
        let options = TlsServerOptions::from_settings(server.settings().with_client_verification(
            TlsClientVerification::IfPresented(bundle(&[&root, &intermediate])),
        ))
        .unwrap();

        let outcome = accept_with_client_auth(
            options,
            server.client(
                Some((vec![leaf.clone(), intermediate.certificate()], key)),
                rustls::DEFAULT_VERSIONS,
            ),
        );

        assert_eq!(
            outcome.server.unwrap(),
            Some(PeerIdentity::new(leaf.as_ref())),
            "the server exposes the client's leaf"
        );
        assert_eq!(outcome.client_received, b"pong");
    }

    #[test]
    fn peer_identity_clones_share_their_bytes() {
        let identity = PeerIdentity::new(b"der");
        let clone = identity.clone();
        assert_eq!(clone.as_bytes().as_ptr(), identity.as_bytes().as_ptr());
        let shared = clone.into_shared();
        assert_eq!(shared.as_ptr(), identity.as_bytes().as_ptr());
        assert_eq!(&shared[..], b"der");
        assert_eq!(
            identity,
            PeerIdentity::new(b"der"),
            "equality compares bytes"
        );
        assert_eq!(
            format!("{identity:?}"),
            "PeerIdentity { encoded: [100, 101, 114] }"
        );
    }

    #[test]
    fn if_presented_rejects_untrusted_certificate_in_handshake() {
        let server = ServerIdentity::new();
        let trusted = TestCa::root("trusted client CA");
        let untrusted = TestCa::root("untrusted client CA");
        let (leaf, key) = untrusted.issue_client();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_client_verification(TlsClientVerification::IfPresented(bundle(&[&trusted]))),
        )
        .unwrap();

        // Under TLS 1.2 the server checks the certificate before its Finished,
        // so the client's handshake fails too.
        let outcome = accept_with_client_auth(
            options,
            server.client(Some((vec![leaf], key)), &[&rustls::version::TLS12]),
        );

        assert!(
            matches!(
                rejected_certificate(&outcome),
                rustls::Error::InvalidCertificate(rustls::CertificateError::UnknownIssuer)
            ),
            "{:?}",
            outcome.server.as_ref().err()
        );
        assert!(
            outcome.client_handshake.is_err(),
            "the client's handshake fails"
        );
    }

    #[test]
    fn bundle_intermediate_validates_leaf() {
        let server = ServerIdentity::new();
        let root = TestCa::root("client root CA");
        let intermediate = root.issue_ca(ca_params("client intermediate CA"));
        let (leaf, key) = intermediate.issue_client();
        let options = TlsServerOptions::from_settings(server.settings().with_client_verification(
            TlsClientVerification::IfPresented(bundle(&[&root, &intermediate])),
        ))
        .unwrap();

        // The client sends only its leaf; the bundle supplies the intermediate.
        let outcome = accept_with_client_auth(
            options,
            server.client(Some((vec![leaf.clone()], key)), rustls::DEFAULT_VERSIONS),
        );

        assert_eq!(
            outcome.server.unwrap(),
            Some(PeerIdentity::new(leaf.as_ref()))
        );
    }

    #[test]
    fn expired_bundle_intermediate_is_rejected() {
        let server = ServerIdentity::new();
        let root = TestCa::root("client root CA");
        let mut expired = ca_params("expired client intermediate CA");
        expired.not_before = rcgen::date_time_ymd(2000, 1, 1);
        expired.not_after = rcgen::date_time_ymd(2001, 1, 1);
        let intermediate = root.issue_ca(expired);
        let (leaf, key) = intermediate.issue_client();
        let options = TlsServerOptions::from_settings(server.settings().with_client_verification(
            TlsClientVerification::IfPresented(bundle(&[&root, &intermediate])),
        ))
        .unwrap();

        // The bundle intermediate is a path member whose validity is checked,
        // not a trust anchor.
        let outcome = accept_with_client_auth(
            options,
            server.client(Some((vec![leaf], key)), rustls::DEFAULT_VERSIONS),
        );

        assert!(
            matches!(
                rejected_certificate(&outcome),
                rustls::Error::InvalidCertificate(
                    rustls::CertificateError::Expired
                        | rustls::CertificateError::ExpiredContext { .. }
                )
            ),
            "{:?}",
            outcome.server.as_ref().err()
        );
    }

    #[test]
    fn self_issued_certificate_signed_by_another_key_is_an_intermediate() {
        let server = ServerIdentity::new();
        let root = TestCa::root("shared client CA name");
        // The same subject Name as `root`, with its own key, signed by `root`.
        let self_issued = root.issue_ca(ca_params("shared client CA name"));
        let unrelated = TestCa::root("unrelated client CA");
        let (leaf, key) = self_issued.issue_client();
        let accept = |trust| {
            let options = TlsServerOptions::from_settings(
                server
                    .settings()
                    .with_client_verification(TlsClientVerification::IfPresented(trust)),
            )
            .unwrap();
            accept_with_client_auth(
                options,
                server.client(
                    Some((vec![leaf.clone()], key.clone_key())),
                    rustls::DEFAULT_VERSIONS,
                ),
            )
        };

        // Not an anchor, so nothing in this bundle anchors the leaf's chain.
        let without_root = accept(bundle(&[&self_issued, &unrelated]));
        rejected_certificate(&without_root);

        // As an intermediate it chains to the root that signed it.
        let with_root = accept(bundle(&[&self_issued, &unrelated, &root]));
        assert_eq!(
            with_root.server.unwrap(),
            Some(PeerIdentity::new(leaf.as_ref()))
        );
    }

    /// Records the CertificateRequest's CA names and presents no certificate.
    #[derive(Debug, Default)]
    struct HintRecorder(Mutex<Option<Vec<Vec<u8>>>>);

    impl rustls::client::ResolvesClientCert for HintRecorder {
        fn resolve(
            &self,
            root_hint_subjects: &[&[u8]],
            _: &[rustls::SignatureScheme],
        ) -> Option<Arc<rustls::sign::CertifiedKey>> {
            *self.0.lock().unwrap() = Some(
                root_hint_subjects
                    .iter()
                    .map(|subject| subject.to_vec())
                    .collect(),
            );
            None
        }

        fn has_certs(&self) -> bool {
            true
        }
    }

    #[test]
    fn certificate_request_lists_every_bundle_subject() {
        let server = ServerIdentity::new();
        let root = TestCa::root("client root CA");
        let first = root.issue_ca(ca_params("first client intermediate CA"));
        let second = root.issue_ca(ca_params("second client intermediate CA"));
        let options = TlsServerOptions::from_settings(server.settings().with_client_verification(
            TlsClientVerification::IfPresented(bundle(&[&root, &first, &second])),
        ))
        .unwrap();
        let recorder = Arc::new(HintRecorder::default());

        let outcome = accept_with_client_auth(
            options,
            server
                .client_builder(rustls::DEFAULT_VERSIONS)
                .with_client_cert_resolver(Arc::clone(&recorder) as _),
        );

        assert_eq!(outcome.server.unwrap(), None);
        let mut hinted = recorder
            .0
            .lock()
            .unwrap()
            .take()
            .expect("the server requested a certificate");
        hinted.sort();
        // rustls's own reading of each certificate's subject Name.
        let mut subjects = RootCertStore::empty();
        for ca in [&root, &first, &second] {
            subjects.add(ca.certificate()).unwrap();
        }
        let mut expected: Vec<Vec<u8>> = subjects
            .subjects()
            .iter()
            .map(|subject| subject.as_ref().to_vec())
            .collect();
        expected.sort();
        assert_eq!(
            hinted, expected,
            "the root and both intermediates are hinted"
        );
    }

    /// A file under the temporary directory, removed when dropped.
    struct TemporaryFile(std::path::PathBuf);

    impl TemporaryFile {
        fn new(name: &str, contents: &[u8]) -> Self {
            let path = std::env::temp_dir()
                .join(format!("roxygen-transport-{}-{name}", std::process::id()));
            std::fs::write(&path, contents).unwrap();
            Self(path)
        }
    }

    impl Drop for TemporaryFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[test]
    fn trust_from_non_default_bundle_path() {
        let server = ServerIdentity::new();
        let root = TestCa::root("client root CA");
        let intermediate = root.issue_ca(ca_params("client intermediate CA"));
        let (leaf, key) = intermediate.issue_client();
        let file = TemporaryFile::new(
            "trust_from_non_default_bundle_path.pem",
            format!("{}{}", root.pem, intermediate.pem).as_bytes(),
        );
        let trust = TlsClientTrust::from_pem_file(&file.0).unwrap();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_client_verification(TlsClientVerification::IfPresented(trust)),
        )
        .unwrap();

        let outcome = accept_with_client_auth(
            options,
            server.client(Some((vec![leaf.clone()], key)), rustls::DEFAULT_VERSIONS),
        );

        assert_eq!(
            outcome.server.unwrap(),
            Some(PeerIdentity::new(leaf.as_ref())),
            "the bundle read from the file anchors and completes the chain"
        );
    }

    #[test]
    fn client_trust_rejects_an_unreadable_bundle() {
        let root = TestCa::root("client root CA");
        let truncated = root.der[..root.der.len() - 1].into();
        let no_certificates = TemporaryFile::new(
            "client_trust_rejects_an_unreadable_bundle.pem",
            b"no PEM certificates here\n",
        );
        let missing = std::env::temp_dir().join(format!(
            "roxygen-transport-{}-client_trust_rejects_an_unreadable_bundle.missing",
            std::process::id()
        ));

        for (case, result) in [
            ("empty", TlsClientTrust::from_der(Vec::new())),
            (
                "not DER",
                TlsClientTrust::from_der(vec![b"not a certificate".to_vec().into()]),
            ),
            (
                "truncated",
                TlsClientTrust::from_der(vec![root.der.clone(), truncated]),
            ),
            (
                "no PEM certificates",
                TlsClientTrust::from_pem_file(&no_certificates.0),
            ),
            ("missing file", TlsClientTrust::from_pem_file(&missing)),
        ] {
            let error = result.expect_err(case);
            assert_eq!(
                error.code(),
                HttpErrorCode::INADEQUATE_SECURITY,
                "{case}: {error:?}"
            );
        }
    }

    /// Splits the DER element at the front of `input` into its header, its
    /// contents and the bytes after it. Test certificates have lengths below
    /// 64 KiB.
    fn split_der(input: &[u8]) -> (&[u8], &[u8], &[u8]) {
        let (header_length, length) = match input[1] {
            short @ 0..=0x7f => (2, usize::from(short)),
            0x81 => (3, usize::from(input[2])),
            0x82 => (4, usize::from(u16::from_be_bytes([input[2], input[3]]))),
            other => panic!("unexpected DER length octet {other:#x}"),
        };
        let (header, rest) = input.split_at(header_length);
        let (contents, rest) = rest.split_at(length);
        (header, contents, rest)
    }

    /// The DER elements in `contents`, each with its header.
    fn der_children(mut contents: &[u8]) -> Vec<Vec<u8>> {
        std::iter::from_fn(|| {
            (!contents.is_empty()).then(|| {
                let (header, element, rest) = split_der(contents);
                contents = rest;
                [header, element].concat()
            })
        })
        .collect()
    }

    /// A DER element with the shortest length encoding.
    fn der_encode(tag: u8, contents: &[u8]) -> Vec<u8> {
        let length = u16::try_from(contents.len()).unwrap();
        let [high, low] = length.to_be_bytes();
        let header = match length {
            0..=0x7f => vec![tag, low],
            0x80..=0xff => vec![tag, 0x81, low],
            _ => vec![tag, 0x82, high, low],
        };
        [&header, contents].concat()
    }

    /// `certificate` with its TBSCertificate fields changed by `edit` and the
    /// enclosing lengths re-encoded. The signature is not updated, which the
    /// structural checks of `TlsClientTrust::from_der` do not look at.
    fn edit_tbs_fields(certificate: &[u8], edit: impl FnOnce(&mut Vec<Vec<u8>>)) -> Box<[u8]> {
        let (_, certificate_contents, _) = split_der(certificate);
        let mut parts = der_children(certificate_contents);
        let (_, tbs_contents, _) = split_der(&parts[0]);
        let mut fields = der_children(tbs_contents);
        assert_eq!(
            fields.iter().map(|field| field[0]).collect::<Vec<_>>(),
            [0xa0, 0x02, 0x30, 0x30, 0x30, 0x30, 0x30, 0xa3],
            "version, serial number, signature, issuer, validity, subject, subject public key \
             info and extensions"
        );
        edit(&mut fields);
        parts[0] = der_encode(0x30, &fields.concat());
        der_encode(0x30, &parts.concat()).into()
    }

    /// Asserts that `TlsClientTrust::from_der` rejects `certificate`.
    fn assert_trust_rejects(case: &str, certificate: Box<[u8]>) {
        let error = TlsClientTrust::from_der(vec![certificate]).expect_err(case);
        assert_eq!(
            error.code(),
            HttpErrorCode::INADEQUATE_SECURITY,
            "{case}: {error:?}"
        );
    }

    /// Asserts that webpki does not accept `certificate` as a trust anchor,
    /// and that `TlsClientTrust::from_der` rejects it too.
    fn assert_unreadable_certificate(case: &str, certificate: Box<[u8]>) {
        assert!(
            RootCertStore::empty()
                .add(CertificateDer::from(certificate.to_vec()))
                .is_err(),
            "{case}: webpki rejects it"
        );
        assert_trust_rejects(case, certificate);
    }

    #[test]
    fn client_trust_rejects_non_minimal_der_lengths() {
        let root = TestCa::root("client root CA");
        assert_eq!(
            edit_tbs_fields(&root.der, |_| {}),
            root.der,
            "re-encoding an unchanged certificate gives the same bytes"
        );
        TlsClientTrust::from_der(vec![root.der.clone()]).expect("the unchanged certificate");

        assert_eq!(root.der[..2], [0x30, 0x82], "two length octets");
        assert_unreadable_certificate(
            "a leading zero length octet",
            [&[0x30, 0x83, 0x00][..], &root.der[2..]].concat().into(),
        );
        assert_unreadable_certificate(
            "the long form for a length below 128",
            edit_tbs_fields(&root.der, |fields| {
                let (_, version, _) = split_der(&fields[0]);
                fields[0] = [
                    &[0xa0, 0x81, u8::try_from(version.len()).unwrap()][..],
                    version,
                ]
                .concat();
            }),
        );
    }

    #[test]
    fn client_trust_rejects_unknown_fields_after_the_subject_public_key_info() {
        let root = TestCa::root("client root CA");
        TlsClientTrust::from_der(vec![edit_tbs_fields(&root.der, |fields| {
            fields.pop();
        })])
        .expect("the extensions are optional");

        assert_unreadable_certificate(
            "an INTEGER after the extensions",
            edit_tbs_fields(&root.der, |fields| fields.push(vec![0x02, 0x01, 0x00])),
        );
        // webpki accepts no unique identifiers, so neither does the trust.
        assert_unreadable_certificate(
            "an issuer unique identifier before the extensions",
            edit_tbs_fields(&root.der, |fields| {
                fields.insert(7, vec![0x81, 0x02, 0x00, 0x00]);
            }),
        );
    }

    #[test]
    fn client_trust_rejects_trailing_data_inside_certificate_fields() {
        let root = TestCa::root("client root CA");
        let with_trailing_null = |index: usize| {
            edit_tbs_fields(&root.der, |fields| {
                let (header, contents, _) = split_der(&fields[index]);
                fields[index] = der_encode(header[0], &[contents, &[0x05, 0x00]].concat());
            })
        };

        assert_unreadable_certificate("a NULL inside the version", with_trailing_null(0));
        assert_unreadable_certificate("a NULL inside the extensions", with_trailing_null(7));
        // webpki keeps an anchor's subject public key info unparsed, and rejects
        // the extra NULL only when it verifies a signature with the key.
        assert_trust_rejects(
            "a NULL inside the subject public key info",
            with_trailing_null(6),
        );
    }

    type SignatureAlgorithm = &'static dyn rustls::pki_types::SignatureVerificationAlgorithm;

    /// The built-in provider without Ed25519 signature verification.
    fn builtin_without_ed25519_verification() -> Arc<CryptoProvider> {
        // The provider needs `'static` lists; a static keeps them reachable.
        static ALGORITHMS: OnceLock<(
            Vec<SignatureAlgorithm>,
            Vec<(rustls::SignatureScheme, &'static [SignatureAlgorithm])>,
        )> = OnceLock::new();
        let mut provider = builtin_crypto_provider();
        let defaults = provider.signature_verification_algorithms;
        let (all, mapping) = ALGORITHMS.get_or_init(|| {
            (
                defaults
                    .all
                    .iter()
                    .copied()
                    .filter(|algorithm| {
                        algorithm.public_key_alg_id() != rustls::pki_types::alg_id::ED25519
                    })
                    .collect(),
                defaults
                    .mapping
                    .iter()
                    .filter(|(scheme, _)| *scheme != rustls::SignatureScheme::ED25519)
                    .cloned()
                    .collect(),
            )
        });
        provider.signature_verification_algorithms =
            rustls::crypto::WebPkiSupportedAlgorithms { all, mapping };
        Arc::new(provider)
    }

    #[test]
    fn client_verification_uses_the_settings_provider() {
        let server = ServerIdentity::new();
        let root = TestCa::root("client root CA");
        // An Ed25519 intermediate, so the leaf carries an Ed25519 signature.
        let intermediate = root.issue_ca_with_key(
            ca_params("Ed25519 client intermediate CA"),
            rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap(),
        );
        let (leaf, key) = intermediate.issue_client();
        let accept = |settings: TlsServerSettings| {
            let options = TlsServerOptions::from_settings(settings.with_client_verification(
                TlsClientVerification::IfPresented(bundle(&[&root, &intermediate])),
            ))
            .unwrap();
            accept_with_client_auth(
                options,
                server.client(
                    Some((vec![leaf.clone()], key.clone_key())),
                    rustls::DEFAULT_VERSIONS,
                ),
            )
        };

        let default_provider = accept(server.settings());
        assert_eq!(
            default_provider.server.unwrap(),
            Some(PeerIdentity::new(leaf.as_ref())),
            "the default provider verifies Ed25519"
        );

        let restricted = accept(
            server
                .settings()
                .with_crypto_provider(builtin_without_ed25519_verification()),
        );
        assert!(
            matches!(
                rejected_certificate(&restricted),
                rustls::Error::InvalidCertificate(
                    rustls::CertificateError::UnsupportedSignatureAlgorithmContext { .. }
                )
            ),
            "the settings' provider cannot verify the leaf: {:?}",
            restricted.server.as_ref().err()
        );
    }

    #[test]
    fn settings_alpn_protocols_are_negotiated() {
        let server = ServerIdentity::new();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_alpn(vec![b"http/1.1".to_vec().into()], TlsAlpnMismatch::Reject),
        )
        .unwrap();
        let mut client = server.client(None, rustls::DEFAULT_VERSIONS);
        client.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

        let outcome = accept_with_client_auth(options, client);

        assert_eq!(outcome.server.unwrap(), None);
        assert_eq!(
            outcome.client_handshake.unwrap().as_deref(),
            Some(&b"http/1.1"[..]),
            "the server selects its only protocol"
        );
    }

    #[cfg(feature = "aws-lc-rs")]
    #[test]
    fn builtin_provider_negotiates_post_quantum_key_exchange() {
        let server = ServerIdentity::new();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_crypto_provider(Arc::new(builtin_crypto_provider())),
        )
        .unwrap();
        let client = server.client(None, &[&rustls::version::TLS13]);

        let outcome = accept_with_client_auth(options, client);

        assert_eq!(outcome.server.unwrap(), None);
        assert!(outcome.client_handshake.is_ok());
        assert_eq!(
            outcome.server_key_exchange_group.as_deref(),
            Some("X25519MLKEM768"),
        );
        assert_eq!(outcome.client_received, b"pong");
    }

    #[test]
    fn builtin_provider_falls_back_to_classical_key_exchange() {
        let server = ServerIdentity::new();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_crypto_provider(Arc::new(builtin_x25519_only())),
        )
        .unwrap();
        let client = server.client(None, &[&rustls::version::TLS13]);
        #[cfg(feature = "aws-lc-rs")]
        assert_eq!(
            client.crypto_provider().kx_groups[0].name(),
            NamedGroup::X25519MLKEM768,
            "the client prefers post-quantum key exchange",
        );

        let outcome = accept_with_client_auth(options, client);

        assert_eq!(outcome.server.unwrap(), None);
        assert!(outcome.client_handshake.is_ok());
        assert_eq!(outcome.server_key_exchange_group.as_deref(), Some("X25519"));
        assert_eq!(outcome.client_received, b"pong");
    }

    #[test]
    fn reload_keeps_ticket_keys() {
        let server = ServerIdentity::new();
        let resumption = TlsServerResumption::new(256).unwrap();
        let load = || {
            TlsServerOptions::from_settings(server.settings().with_resumption(resumption.clone()))
                .unwrap()
        };
        let client = server.client(None, &[&rustls::version::TLS13]);

        let first = accept_with_client_auth(load(), client.clone());
        assert!(
            !first.server_resumed,
            "the first connection is a full handshake"
        );

        let reloaded = accept_with_client_auth(load(), client);
        assert!(
            reloaded.server_resumed,
            "a reload with the same resumption state decrypts the ticket"
        );
        assert_eq!(
            reloaded.client_received, b"pong",
            "application bytes flow both ways on the resumed session"
        );
    }

    /// Makes `client` resume TLS 1.2 sessions only by session ID, from a
    /// session store of its own.
    fn resume_by_session_id_only(client: &mut ClientConfig) {
        client.resumption = rustls::client::Resumption::in_memory_sessions(8)
            .tls12_resumption(rustls::client::Tls12Resumption::SessionIdOnly);
    }

    /// A TLS 1.2 client that trusts `server`, resumes only by session ID, and
    /// has its own session store.
    fn session_id_client(server: &ServerIdentity) -> ClientConfig {
        let mut client = server.client(None, &[&rustls::version::TLS12]);
        resume_by_session_id_only(&mut client);
        client
    }

    #[test]
    fn session_cache_capacity_is_honored() {
        let server = ServerIdentity::new();
        let resumption = TlsServerResumption::new(2).unwrap();
        let load = || {
            TlsServerOptions::from_settings(server.settings().with_resumption(resumption.clone()))
                .unwrap()
        };
        let options = load();
        let clients: Vec<ClientConfig> = (0..3).map(|_| session_id_client(&server)).collect();
        for client in &clients {
            assert!(!connect_resumes(options.clone(), client.clone()));
        }

        // The reconnects go to reloaded options with unchanged settings, which
        // share the cache. Newest first, because a resumed handshake stores no
        // new session.
        let reloaded = load();
        let resumed: Vec<bool> = clients
            .iter()
            .rev()
            .map(|client| connect_resumes(reloaded.clone(), client.clone()))
            .collect();
        assert_eq!(
            resumed,
            [true, true, false],
            "the shared cache keeps the two newest sessions and evicted the oldest"
        );
    }

    /// Whether the server resumed a session when `client` connected to
    /// `options`. Panics unless the handshake succeeded on both sides and
    /// `ping`/`pong` crossed it, so a failed handshake never counts as a full
    /// one.
    fn connect_resumes(options: TlsServerOptions, client: ClientConfig) -> bool {
        let outcome = accept_with_client_auth(options, client);
        assert!(
            outcome.server.is_ok(),
            "the server completes the handshake: {:?}",
            outcome.server.as_ref().err()
        );
        assert_eq!(
            outcome.client_received, b"pong",
            "application bytes cross the connection"
        );
        outcome.server_resumed
    }

    /// Whether `client` resumes when it connects a second time to the options
    /// that `settings` with `resumption` build.
    fn reconnect_resumes(
        settings: TlsServerSettings,
        resumption: TlsServerResumption,
        client: ClientConfig,
    ) -> bool {
        let options =
            TlsServerOptions::from_settings(settings.with_resumption(resumption)).unwrap();
        assert!(!connect_resumes(options.clone(), client.clone()));
        connect_resumes(options, client)
    }

    #[test]
    fn tickets_only_has_no_session_id_cache() {
        let server = ServerIdentity::new();

        assert!(
            reconnect_resumes(
                server.settings(),
                TlsServerResumption::new(256).unwrap(),
                session_id_client(&server)
            ),
            "a session cache resumes a TLS 1.2 session ID"
        );
        assert!(
            !reconnect_resumes(
                server.settings(),
                TlsServerResumption::tickets_only().unwrap(),
                session_id_client(&server)
            ),
            "tickets only keeps no session to resume by ID"
        );
        assert!(
            reconnect_resumes(
                server.settings(),
                TlsServerResumption::tickets_only().unwrap(),
                server.client(None, &[&rustls::version::TLS13])
            ),
            "tickets only still resumes a TLS 1.3 ticket"
        );
    }

    /// A client session store that counts the TLS 1.3 tickets it receives.
    #[derive(Debug)]
    struct TicketCountingStore {
        inner: ClientSessionMemoryCache,
        tls13_tickets: AtomicUsize,
    }

    impl ClientSessionStore for TicketCountingStore {
        fn set_kx_hint(&self, server_name: ServerName<'static>, group: NamedGroup) {
            self.inner.set_kx_hint(server_name, group);
        }

        fn kx_hint(&self, server_name: &ServerName<'_>) -> Option<NamedGroup> {
            self.inner.kx_hint(server_name)
        }

        fn set_tls12_session(
            &self,
            server_name: ServerName<'static>,
            value: Tls12ClientSessionValue,
        ) {
            self.inner.set_tls12_session(server_name, value);
        }

        fn tls12_session(&self, server_name: &ServerName<'_>) -> Option<Tls12ClientSessionValue> {
            self.inner.tls12_session(server_name)
        }

        fn remove_tls12_session(&self, server_name: &ServerName<'static>) {
            self.inner.remove_tls12_session(server_name);
        }

        fn insert_tls13_ticket(
            &self,
            server_name: ServerName<'static>,
            value: Tls13ClientSessionValue,
        ) {
            self.tls13_tickets.fetch_add(1, Ordering::SeqCst);
            self.inner.insert_tls13_ticket(server_name, value);
        }

        fn take_tls13_ticket(
            &self,
            server_name: &ServerName<'static>,
        ) -> Option<Tls13ClientSessionValue> {
            self.inner.take_tls13_ticket(server_name)
        }
    }

    /// The TLS 1.3 tickets that `client` receives from `options` on a full
    /// handshake and then on a resumed one. Panics unless the second
    /// connection resumes.
    fn tickets_per_handshake(options: TlsServerOptions, mut client: ClientConfig) -> [usize; 2] {
        let store = Arc::new(TicketCountingStore {
            inner: ClientSessionMemoryCache::new(8),
            tls13_tickets: AtomicUsize::new(0),
        });
        client.resumption = rustls::client::Resumption::store(Arc::clone(&store) as _);

        assert!(
            !connect_resumes(options.clone(), client.clone()),
            "the first connection is a full handshake"
        );
        let full = store.tls13_tickets.load(Ordering::SeqCst);
        assert!(
            connect_resumes(options, client),
            "the second connection resumes with a ticket from the first"
        );
        [full, store.tls13_tickets.load(Ordering::SeqCst) - full]
    }

    #[test]
    fn built_configurations_send_one_ticket_per_handshake() {
        let server = ServerIdentity::new();
        let tls13_client = || server.client(None, &[&rustls::version::TLS13]);

        let new = TlsServerOptions::new(
            vec![server.certificate.clone()],
            server.key.clone(),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(tickets_per_handshake(new, tls13_client()), [1, 1], "new");

        let root = TestCa::root("client root CA");
        let (leaf, key) = root.issue_client();
        let client_auth = TlsServerOptions::new_with_client_auth(
            vec![server.certificate.clone()],
            server.key.clone(),
            Vec::new(),
            vec![root.der.clone()],
        )
        .unwrap();
        assert_eq!(
            tickets_per_handshake(
                client_auth,
                server.client(Some((vec![leaf], key)), &[&rustls::version::TLS13])
            ),
            [1, 1],
            "new_with_client_auth"
        );

        let from_settings = TlsServerOptions::from_settings(server.settings()).unwrap();
        assert_eq!(
            tickets_per_handshake(from_settings, tls13_client()),
            [1, 1],
            "from_settings"
        );

        let without_alpn = TlsServerOptions::from_settings(
            server
                .settings()
                .with_alpn(h2_and_http1(), TlsAlpnMismatch::ContinueWithoutAlpn),
        )
        .unwrap();
        let mut unknown_protocol_client = tls13_client();
        unknown_protocol_client.alpn_protocols = vec![UNKNOWN_PROTOCOL.to_vec()];
        assert_eq!(
            tickets_per_handshake(without_alpn, unknown_protocol_client),
            [1, 1],
            "the copy without ALPN keeps the count"
        );
    }

    #[test]
    fn rustls_configuration_keeps_its_ticket_count() {
        let server = ServerIdentity::new();
        let config = ServerConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(server.certificate.to_vec())],
                PrivateKeyDer::try_from(server.key.to_vec()).unwrap(),
            )
            .unwrap();
        assert_eq!(config.send_tls13_tickets, 2, "the rustls default");

        assert_eq!(
            tickets_per_handshake(
                TlsServerOptions::from_rustls_config(config),
                server.client(None, &[&rustls::version::TLS13])
            ),
            [2, 2]
        );
    }

    type TicketerFactory =
        Arc<dyn Fn() -> Result<Arc<dyn ProducesTickets>, rustls::Error> + Send + Sync>;

    /// The calls that a `counting_ticketer` factory and its ticketers saw.
    #[derive(Debug, Default)]
    struct TicketerCounts {
        made: AtomicUsize,
        encrypted: AtomicUsize,
        decrypted: AtomicUsize,
    }

    impl TicketerCounts {
        fn made(&self) -> usize {
            self.made.load(Ordering::SeqCst)
        }
    }

    #[derive(Debug)]
    struct CountingTicketer {
        inner: Arc<dyn ProducesTickets>,
        counts: Arc<TicketerCounts>,
    }

    impl ProducesTickets for CountingTicketer {
        fn enabled(&self) -> bool {
            self.inner.enabled()
        }

        fn lifetime(&self) -> u32 {
            self.inner.lifetime()
        }

        fn encrypt(&self, plain: &[u8]) -> Option<Vec<u8>> {
            self.counts.encrypted.fetch_add(1, Ordering::SeqCst);
            self.inner.encrypt(plain)
        }

        fn decrypt(&self, cipher: &[u8]) -> Option<Vec<u8>> {
            self.counts.decrypted.fetch_add(1, Ordering::SeqCst);
            self.inner.decrypt(cipher)
        }
    }

    /// A factory of counting ticketers on the built-in backend whose call
    /// number `fail_on`, if any, fails.
    fn counting_ticketer(fail_on: Option<usize>) -> (Arc<TicketerCounts>, TicketerFactory) {
        let counts = Arc::new(TicketerCounts::default());
        let factory_counts = Arc::clone(&counts);
        let factory: TicketerFactory = Arc::new(move || {
            let call = factory_counts.made.fetch_add(1, Ordering::SeqCst) + 1;
            if fail_on == Some(call) {
                return Err(rustls::Error::General("ticketer unavailable".to_owned()));
            }
            Ok(Arc::new(CountingTicketer {
                inner: crate::tls::backend::Ticketer::new()?,
                counts: Arc::clone(&factory_counts),
            }))
        });
        (counts, factory)
    }

    #[test]
    fn with_ticketer_uses_the_given_ticketer() {
        let server = ServerIdentity::new();
        let (counts, factory) = counting_ticketer(None);
        let resumption = TlsServerResumption::new(256)
            .unwrap()
            .with_ticketer(factory);
        assert_eq!(counts.made(), 1, "with_ticketer makes the first ticketer");
        let load = || {
            TlsServerOptions::from_settings(server.settings().with_resumption(resumption.clone()))
                .unwrap()
        };
        let client = server.client(None, &[&rustls::version::TLS13]);

        let first = load();
        assert_eq!(counts.made(), 1, "the first options use that ticketer");
        assert!(!accept_with_client_auth(first, client.clone()).server_resumed);
        assert!(
            counts.encrypted.load(Ordering::SeqCst) > 0,
            "the given ticketer encrypts the tickets"
        );

        let reloaded = load();
        assert_eq!(
            counts.made(),
            1,
            "a reload with unchanged settings makes none"
        );
        assert!(accept_with_client_auth(reloaded, client).server_resumed);
        assert!(
            counts.decrypted.load(Ordering::SeqCst) > 0,
            "the given ticketer decrypts the resumed ticket"
        );
    }

    #[test]
    fn with_ticketer_keeps_the_session_cache_choice() {
        let server = ServerIdentity::new();
        let session_id_resumes = |resumption: TlsServerResumption| {
            reconnect_resumes(
                server.settings(),
                resumption.with_ticketer(counting_ticketer(None).1),
                session_id_client(&server),
            )
        };

        assert!(
            session_id_resumes(TlsServerResumption::new(256).unwrap()),
            "the session cache of `new` stays with the given ticketer"
        );
        assert!(
            !session_id_resumes(TlsServerResumption::tickets_only().unwrap()),
            "tickets only stays without a session cache with the given ticketer"
        );
    }

    #[test]
    fn disabled_resumption_never_resumes() {
        let server = ServerIdentity::new();
        let (counts, factory) = counting_ticketer(None);
        let disabled = TlsServerResumption::disabled().with_ticketer(factory);

        assert!(
            !reconnect_resumes(
                server.settings(),
                disabled.clone(),
                server.client(None, &[&rustls::version::TLS13])
            ),
            "a TLS 1.3 client gets no ticket"
        );
        assert!(
            !reconnect_resumes(
                server.settings(),
                disabled,
                server.client(None, &[&rustls::version::TLS12])
            ),
            "a TLS 1.2 client gets neither a session ID nor a ticket"
        );
        assert_eq!(
            counts.made(),
            0,
            "with_ticketer on a disabled value makes no ticketer"
        );
    }

    #[test]
    fn ticketer_factory_error_fails_from_settings() {
        let server = ServerIdentity::new();
        let (counts, factory) = counting_ticketer(Some(1));
        let resumption = TlsServerResumption::new(256)
            .unwrap()
            .with_ticketer(factory);

        for _ in 0..2 {
            let error = TlsServerOptions::from_settings(
                server.settings().with_resumption(resumption.clone()),
            )
            .err()
            .expect("options must not build without their ticketer");
            assert_eq!(error.code(), HttpErrorCode::INADEQUATE_SECURITY);
            assert!(
                error
                    .message()
                    .starts_with(b"failed to initialize TLS tickets: "),
                "{error:?}"
            );
        }
        assert_eq!(counts.made(), 1, "the failed first call is not retried");
    }

    /// Presents a client certificate once `present` is set, and none before.
    #[derive(Debug)]
    struct SwitchedClientCertificate {
        present: AtomicBool,
        certified: Arc<rustls::sign::CertifiedKey>,
    }

    impl SwitchedClientCertificate {
        fn new(leaf: CertificateDer<'static>, key: PrivateKeyDer<'static>) -> Self {
            let key = builtin_crypto_provider()
                .key_provider
                .load_private_key(key)
                .unwrap();
            Self {
                present: AtomicBool::new(false),
                certified: Arc::new(rustls::sign::CertifiedKey::new(vec![leaf], key)),
            }
        }
    }

    impl rustls::client::ResolvesClientCert for SwitchedClientCertificate {
        fn resolve(
            &self,
            _: &[&[u8]],
            _: &[rustls::SignatureScheme],
        ) -> Option<Arc<rustls::sign::CertifiedKey>> {
            self.present
                .load(Ordering::SeqCst)
                .then(|| Arc::clone(&self.certified))
        }

        fn has_certs(&self) -> bool {
            true
        }
    }

    /// A session made under `IfPresented` by a client that presents no
    /// certificate must not resume after a reload to `Always` over the same
    /// bundle and resumption value: the same client, now presenting a
    /// certificate, gets a full handshake that verifies it. `configure`
    /// finishes the client configuration for `versions`.
    fn assert_client_verification_change_does_not_resume(
        versions: &[&'static rustls::SupportedProtocolVersion],
        configure: impl FnOnce(&mut ClientConfig),
    ) {
        let server = ServerIdentity::new();
        let root = TestCa::root("client root CA");
        let (leaf, key) = root.issue_client();
        let resumption = TlsServerResumption::new(256).unwrap();
        let load = |verification: TlsClientVerification| {
            TlsServerOptions::from_settings(
                server
                    .settings()
                    .with_client_verification(verification)
                    .with_resumption(resumption.clone()),
            )
            .unwrap()
        };
        // One client configuration throughout, because a rustls client offers
        // a stored session only with the certificate resolver that stored it.
        let certificate = Arc::new(SwitchedClientCertificate::new(leaf.clone(), key));
        let mut client = server
            .client_builder(versions)
            .with_client_cert_resolver(Arc::clone(&certificate) as _);
        configure(&mut client);

        let anonymous = accept_with_client_auth(
            load(TlsClientVerification::IfPresented(bundle(&[&root]))),
            client.clone(),
        );
        assert_eq!(anonymous.server.unwrap(), None);

        certificate.present.store(true, Ordering::SeqCst);
        let reloaded = accept_with_client_auth(
            load(TlsClientVerification::Always(bundle(&[&root]))),
            client,
        );
        assert!(
            !reloaded.server_resumed,
            "a session without a client certificate does not resume where one is required"
        );
        assert_eq!(
            reloaded.server.unwrap(),
            Some(PeerIdentity::new(leaf.as_ref())),
            "the full handshake verifies the client's certificate"
        );
    }

    #[test]
    fn reload_with_changed_client_verification_does_not_resume_old_sessions() {
        assert_client_verification_change_does_not_resume(&[&rustls::version::TLS13], |_| {});
    }

    #[test]
    fn reload_with_changed_client_verification_does_not_resume_old_session_ids() {
        assert_client_verification_change_does_not_resume(
            &[&rustls::version::TLS12],
            resume_by_session_id_only,
        );
    }

    #[test]
    fn reload_with_changed_trust_bundle_gets_fresh_ticketer() {
        let server = ServerIdentity::new();
        let first_root = TestCa::root("first client root CA");
        let second_root = TestCa::root("second client root CA");
        let (counts, factory) = counting_ticketer(None);
        let resumption = TlsServerResumption::new(256)
            .unwrap()
            .with_ticketer(factory);
        let load = |trust: &[&TestCa]| {
            TlsServerOptions::from_settings(
                server
                    .settings()
                    .with_client_verification(TlsClientVerification::IfPresented(bundle(trust)))
                    .with_resumption(resumption.clone()),
            )
            .unwrap()
        };
        let client = server.client(None, &[&rustls::version::TLS13]);

        let first = load(&[&first_root]);
        assert_eq!(counts.made(), 1);
        assert!(!connect_resumes(first, client.clone()));

        let widened = load(&[&first_root, &second_root]);
        assert_eq!(counts.made(), 2, "another trust anchor gets a new ticketer");
        assert!(
            !connect_resumes(widened, client.clone()),
            "a session from the old bundle does not resume"
        );

        let reordered = load(&[&second_root, &first_root]);
        assert_eq!(
            counts.made(),
            2,
            "the bundle's order is not part of the key"
        );
        assert!(connect_resumes(reordered, client.clone()));

        let first_intermediate = first_root.issue_ca(ca_params("first client intermediate CA"));
        let second_intermediate = first_root.issue_ca(ca_params("second client intermediate CA"));
        let with_intermediates = load(&[
            &second_root,
            &first_root,
            &first_intermediate,
            &second_intermediate,
        ]);
        assert_eq!(
            counts.made(),
            3,
            "other intermediates under the same anchors get a new ticketer"
        );
        assert!(
            !connect_resumes(with_intermediates, client.clone()),
            "a session from before the intermediates changed does not resume"
        );

        let intermediates_reordered = load(&[
            &second_intermediate,
            &second_root,
            &first_intermediate,
            &first_root,
        ]);
        assert_eq!(
            counts.made(),
            3,
            "the intermediates' order is not part of the key"
        );
        assert!(connect_resumes(intermediates_reordered, client));
    }

    #[test]
    fn reload_with_changed_certificate_chain_does_not_resume() {
        let server_ca = TestCa::root("server CA");
        let resumption = TlsServerResumption::new(256).unwrap();
        let load = |(certificate, key): (Box<[u8]>, Box<[u8]>)| {
            TlsServerOptions::from_settings(
                TlsServerSettings::new(vec![certificate], key).with_resumption(resumption.clone()),
            )
            .unwrap()
        };
        let mut roots = RootCertStore::empty();
        roots.add(server_ca.certificate()).unwrap();
        let client = ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();

        let first = accept_with_client_auth(load(server_ca.issue_server()), client.clone());
        assert!(!first.server_resumed);

        let reloaded = accept_with_client_auth(load(server_ca.issue_server()), client);
        assert!(
            !reloaded.server_resumed,
            "a session made under another certificate does not resume"
        );
        assert_eq!(
            reloaded.client_received, b"pong",
            "the client verifies the new chain in a full handshake"
        );
    }

    #[test]
    fn reload_with_changed_settings_keeps_the_session_cache_choice() {
        let server = ServerIdentity::new();
        let other = ServerIdentity::new();
        let session_id_resumes_after_change = |resumption: TlsServerResumption| {
            TlsServerOptions::from_settings(server.settings().with_resumption(resumption.clone()))
                .unwrap();
            reconnect_resumes(other.settings(), resumption, session_id_client(&other))
        };

        assert!(
            session_id_resumes_after_change(TlsServerResumption::new(256).unwrap()),
            "the empty cache made for the changed chain resumes a TLS 1.2 session ID"
        );
        assert!(
            !session_id_resumes_after_change(TlsServerResumption::tickets_only().unwrap()),
            "tickets only stays without a session cache after the chain changes"
        );
    }

    #[test]
    fn failed_reload_keeps_the_bound_resumption_state() {
        let server = ServerIdentity::new();
        let other = ServerIdentity::new();
        let (counts, factory) = counting_ticketer(Some(2));
        let resumption = TlsServerResumption::new(256)
            .unwrap()
            .with_ticketer(factory);
        let load = |settings: TlsServerSettings| {
            TlsServerOptions::from_settings(settings.with_resumption(resumption.clone()))
        };
        let client = server.client(None, &[&rustls::version::TLS13]);
        let original_resumes = || {
            accept_with_client_auth(load(server.settings()).unwrap(), client.clone()).server_resumed
        };

        assert!(
            !accept_with_client_auth(load(server.settings()).unwrap(), client.clone())
                .server_resumed
        );

        let error = load(other.settings())
            .err()
            .expect("the changed chain needs a ticketer, and making it fails");
        assert_eq!(error.code(), HttpErrorCode::INADEQUATE_SECURITY);
        assert_eq!(counts.made(), 2);
        assert!(
            original_resumes(),
            "the failed reload left the state bound to the original settings"
        );

        // These reloads also change the settings, but fail before binding.
        let anchorless =
            TestCa::root("client root CA").issue_ca(ca_params("client intermediate CA"));
        let failing_reloads = [
            (
                "the client verifier",
                server
                    .settings()
                    .with_client_verification(TlsClientVerification::IfPresented(bundle(&[
                        &anchorless,
                    ]))),
                &b"invalid TLS client verifier: "[..],
            ),
            (
                "the certificate",
                TlsServerSettings::new(vec![other.certificate.clone()], server.key.clone()),
                &b"invalid TLS server certificate: "[..],
            ),
        ];
        for (failing_part, settings, message) in failing_reloads {
            let error = load(settings).err().expect("the reload must fail");
            assert!(error.message().starts_with(message), "{error:?}");
            assert_eq!(
                counts.made(),
                2,
                "a reload that fails building {failing_part} makes no ticketer"
            );
            assert!(
                original_resumes(),
                "a reload that fails building {failing_part} leaves the state bound to the original settings"
            );
        }
    }

    #[test]
    fn alpn_clone_shares_resumption_with_its_source() {
        let server = ServerIdentity::new();
        let source = TlsServerOptions::from_settings(
            server
                .settings()
                .with_alpn(vec![b"h2".to_vec().into()], TlsAlpnMismatch::Reject)
                .with_resumption(TlsServerResumption::new(256).unwrap()),
        )
        .unwrap();
        let mut client = server.client(None, &[&rustls::version::TLS13]);
        client.alpn_protocols = vec![b"h2".to_vec()];

        let first = accept_with_client_auth(source.clone(), client.clone());
        assert_eq!(first.client_handshake.unwrap().as_deref(), Some(&b"h2"[..]));

        let clone = accept_with_client_auth(source.without_alpn(), client);
        assert_eq!(
            clone.client_handshake.unwrap(),
            None,
            "the clone negotiates no protocol"
        );
        assert!(
            clone.server_resumed,
            "the clone resumes the source's session"
        );
    }

    /// The ALPN protocols that the `ContinueWithoutAlpn` tests' servers offer,
    /// in order of preference.
    fn h2_and_http1() -> Vec<Box<[u8]>> {
        vec![b"h2".to_vec().into(), b"http/1.1".to_vec().into()]
    }

    /// A protocol that no test server offers.
    const UNKNOWN_PROTOCOL: &[u8] = b"x-unknown/1";

    #[test]
    fn alpn_no_overlap_continues_without_alpn() {
        let server = ServerIdentity::new();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_alpn(h2_and_http1(), TlsAlpnMismatch::ContinueWithoutAlpn),
        )
        .unwrap();
        let mut client = server.client(None, rustls::DEFAULT_VERSIONS);
        client.alpn_protocols = vec![UNKNOWN_PROTOCOL.to_vec()];

        let outcome = accept_with_client_auth(options, client);

        assert!(
            outcome.server.is_ok(),
            "the server completes the handshake: {:?}",
            outcome.server.as_ref().err()
        );
        assert_eq!(
            outcome
                .client_handshake
                .expect("the client completes the handshake"),
            None,
            "the client sees no protocol selected"
        );
        assert_eq!(
            outcome.server_protocol, None,
            "the server selected no protocol"
        );
        assert_eq!(
            outcome.client_received, b"pong",
            "application bytes flow both ways"
        );
    }

    #[test]
    fn alpn_overlap_negotiates_h2() {
        let server = ServerIdentity::new();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_alpn(h2_and_http1(), TlsAlpnMismatch::ContinueWithoutAlpn),
        )
        .unwrap();
        let mut client = server.client(None, rustls::DEFAULT_VERSIONS);
        client.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

        let outcome = accept_with_client_auth(options, client);

        assert!(
            outcome.server.is_ok(),
            "the server completes the handshake: {:?}",
            outcome.server.as_ref().err()
        );
        assert_eq!(
            outcome
                .client_handshake
                .expect("the client completes the handshake")
                .as_deref(),
            Some(&b"h2"[..]),
            "the client sees the server's first preference"
        );
        assert_eq!(
            outcome.server_protocol.as_deref(),
            Some(&b"h2"[..]),
            "the server selected its first preference"
        );
    }

    #[test]
    fn reject_mode_sends_no_application_protocol() {
        let server = ServerIdentity::new();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_alpn(vec![b"h2".to_vec().into()], TlsAlpnMismatch::Reject),
        )
        .unwrap();
        let mut client = server.client(None, rustls::DEFAULT_VERSIONS);
        client.alpn_protocols = vec![b"http/1.1".to_vec()];

        let outcome = accept_with_client_auth(options, client);

        let client_error = outcome
            .client_handshake
            .expect_err("the client's handshake fails");
        assert!(
            matches!(
                client_error
                    .get_ref()
                    .and_then(|error| error.downcast_ref::<rustls::Error>()),
                Some(rustls::Error::AlertReceived(
                    rustls::AlertDescription::NoApplicationProtocol
                ))
            ),
            "the client receives the no_application_protocol alert: {client_error:?}"
        );
        let server_error = outcome
            .server
            .as_ref()
            .expect_err("the server's accept fails");
        assert!(
            matches!(
                tls_handshake_rustls_error(server_error),
                Some(rustls::Error::NoApplicationProtocol)
            ),
            "{server_error:?}"
        );
        assert_eq!(
            tls_handshake_failure_kind(server_error),
            TlsHandshakeFailureKind::Protocol,
            "{server_error:?}"
        );
    }

    #[test]
    fn one_deadline_covers_client_hello_and_handshake() {
        const TIMEOUT: Duration = Duration::from_secs(1);
        let server = ServerIdentity::new();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_alpn(h2_and_http1(), TlsAlpnMismatch::ContinueWithoutAlpn),
        )
        .unwrap();
        let client_hello = client_hello_offering(vec![UNKNOWN_PROTOCOL.to_vec()]);

        let (error, elapsed) = tls_accept_error_timed(
            options,
            TIMEOUT,
            CancellationToken::never(),
            move |mut stream, _| async move {
                // Most of the budget passes before the ClientHello arrives.
                // The server then answers it and waits for a client flight
                // that never comes.
                time::sleep(TIMEOUT * 4 / 5).await;
                stream.write_all(&client_hello).await.unwrap();
                read_until_closed(stream).await;
            },
        );

        assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT, "{error:?}");
        assert_eq!(error.message(), b"TLS handshake timed out");
        assert!(
            elapsed >= TIMEOUT && elapsed < TIMEOUT * 3 / 2,
            "one deadline from the start of the accept bounds both the ClientHello read and the \
             rest of the handshake; a timeout for each would take at least 1.8 s: {elapsed:?}"
        );
    }

    #[test]
    fn no_overlap_session_resumes_with_shared_tickets() {
        let server = ServerIdentity::new();
        let options = TlsServerOptions::from_settings(
            server
                .settings()
                .with_alpn(h2_and_http1(), TlsAlpnMismatch::ContinueWithoutAlpn)
                .with_resumption(TlsServerResumption::new(256).unwrap()),
        )
        .unwrap();
        let mut client = server.client(None, &[&rustls::version::TLS13]);
        client.alpn_protocols = vec![UNKNOWN_PROTOCOL.to_vec()];

        // `connect_resumes` also checks that `ping`/`pong` crossed, so the
        // client read past the ticket that the server sent after its handshake.
        assert!(
            !connect_resumes(options.clone(), client.clone()),
            "the first connection is a full handshake"
        );
        let resumed = accept_with_client_auth(options.clone(), client);
        assert!(
            resumed.server_resumed,
            "the second connection resumes the first one's session"
        );
        assert_eq!(
            resumed
                .client_handshake
                .expect("the client completes the handshake"),
            None,
            "the client sees no protocol selected on the resumed session"
        );
        assert_eq!(
            resumed.server_protocol, None,
            "the server selected no protocol on the resumed session"
        );

        // Clones of a client config share its session store.
        let mut h2_client = server.client(None, &[&rustls::version::TLS13]);
        h2_client.alpn_protocols = vec![b"h2".to_vec()];
        let h2 = accept_with_client_auth(options.clone(), h2_client.clone());
        assert_eq!(h2.server_protocol.as_deref(), Some(&b"h2"[..]));
        assert!(!h2.server_resumed, "a new client makes a full handshake");
        let mut switched = h2_client;
        switched.alpn_protocols = vec![UNKNOWN_PROTOCOL.to_vec()];
        let crossed = accept_with_client_auth(options, switched);
        assert!(
            crossed.server_resumed,
            "a session made while h2 was negotiated resumes on the handshake without ALPN, \
             which shares the server's tickets"
        );
        assert_eq!(crossed.server_protocol, None);
    }

    #[test]
    fn continue_without_alpn_keeps_failure_kinds() {
        let server = ServerIdentity::new();
        let options = || {
            TlsServerOptions::from_settings(
                server
                    .settings()
                    .with_alpn(h2_and_http1(), TlsAlpnMismatch::ContinueWithoutAlpn),
            )
            .unwrap()
        };

        let plaintext = tls_accept_error(
            options(),
            Duration::from_secs(10),
            CancellationToken::never(),
            |mut stream| async move {
                stream
                    .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .await
                    .unwrap();
                read_until_closed(stream).await;
            },
        );
        assert_eq!(
            tls_handshake_failure_kind(&plaintext),
            TlsHandshakeFailureKind::Protocol,
            "{plaintext:?}"
        );
        assert!(
            tls_handshake_rustls_error(&plaintext).is_some(),
            "rustls rejected the bytes: {plaintext:?}"
        );

        let client_hello = client_hello_offering(vec![UNKNOWN_PROTOCOL.to_vec()]);
        let eof = tls_accept_error(
            options(),
            Duration::from_secs(10),
            CancellationToken::never(),
            move |mut stream| async move {
                // Half a ClientHello, then FIN.
                stream
                    .write_all(&client_hello[..client_hello.len() / 2])
                    .await
                    .unwrap();
                stream.shutdown().await.unwrap();
                read_until_closed(stream).await;
            },
        );
        assert_eq!(
            tls_handshake_failure_kind(&eof),
            TlsHandshakeFailureKind::Eof,
            "{eof:?}"
        );
        assert_eq!(eof.code(), HttpErrorCode::TRANSPORT_EOF, "{eof:?}");

        // The client connects and never sends a ClientHello.
        let stalled = tls_accept_error(
            options(),
            Duration::from_millis(100),
            CancellationToken::never(),
            read_until_closed,
        );
        assert_eq!(
            tls_handshake_failure_kind(&stalled),
            TlsHandshakeFailureKind::Timeout,
            "{stalled:?}"
        );
    }

    #[test]
    fn resumption_can_move_between_threads() {
        fn assert_send_sync<Value: Send + Sync>() {}
        fn assert_send<Value: Send>() {}

        assert_send_sync::<TlsServerResumption>();
        assert_send::<TlsServerSettings>();
    }
}
