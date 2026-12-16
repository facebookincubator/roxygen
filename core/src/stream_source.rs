/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::borrow::BorrowMut;
use std::cell::Cell;
use std::cell::OnceCell;
use std::cell::RefCell;
use std::cell::RefMut;
use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::rc::Weak;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::thread::ThreadId;
use std::time::Duration;
use std::time::Instant;

use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::host::Host;
use roxygen_runtime::wait::TimedBaton;
use roxygen_runtime::wait::TimedWait;
use roxygen_runtime::wait::WaitStatus;
use thiserror::Error;

use crate::buf_queue::BufQueue;
use crate::error::HttpError;
use crate::error::HttpErrorCode;
use crate::error::get_error_string;
use crate::events::HeaderEventError;
use crate::events::HttpBodyEvent;
use crate::events::HttpHeaderEvent;
use crate::events::HttpPushEvent;
use crate::events::ResumeStatus;
use crate::flow_control::WindowContainer;
use crate::headers::HttpHeaderCode;
use crate::headers::HttpHeaders;
use crate::ids::MAX_STREAM_ID;
use crate::ids::StreamId;
use crate::ingress_completion::IngressCompletion;
use crate::ingress_completion::IngressCompletionPublisher;
use crate::ingress_state::HttpTransactionIngressStateMachine;
use crate::ingress_state::IngressEvent;
use crate::ingress_state::IngressState;
use crate::message::HttpMessage;
use crate::source::HttpSource;
use crate::source::LocalSourceFuture;
use crate::source_holder::HttpSourceHolder;
use crate::source_holder::RetirementPanic;
use crate::source_holder::finish_retirement_panic;
use crate::source_holder::retain_retirement_panic;
use crate::source_holder::retire_source;

const DEFAULT_RECEIVE_WINDOW: u32 = 65_535;
const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FlowControlState {
    Open,
    Closed,
    Error,
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum StreamSourceCreateError {
    #[error("stream flow-control capacity exceeds the signed window range")]
    InvalidFlowControlCapacity,
}

/// A pending read timeout and its handling of consumer updates before arming.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeferredReadTimeout {
    /// Consumer updates remain deferred; arming applies the latest duration.
    DeferUpdates(Duration),
    /// Consumer updates apply immediately; arming restores this duration.
    ReplaceUpdates(Duration),
    /// The first consumer update applies immediately and cancels this timeout.
    CancelOnUpdate(Duration),
}

impl DeferredReadTimeout {
    fn duration(self) -> Duration {
        match self {
            Self::DeferUpdates(timeout)
            | Self::ReplaceUpdates(timeout)
            | Self::CancelOnUpdate(timeout) => timeout,
        }
    }
}

/// Owner-local flow-control and completion callbacks for a stream source.
pub trait HttpStreamSourceCallback: 'static {
    fn bytes_processed(&mut self, _id: StreamId, _amount: usize, _to_acknowledge: usize) {}

    fn window_open(&mut self, _id: StreamId) {}

    /// A reader stop installed `error` while a read was still active, so
    /// `source_complete` waits for that read to retire. A stop that completes
    /// the source at once reports only the completion.
    fn reading_stopped(&mut self, _id: StreamId, _error: &HttpError) {}

    fn source_complete(&mut self, _id: StreamId, _error: Option<HttpError>) {}
}

/// Owner-local callbacks retained through shared ownership by a stream source.
/// Each source serializes its event delivery, including reentrant events.
pub trait HttpStreamSourceSharedCallback: 'static {
    fn bytes_processed(&self, _id: StreamId, _amount: usize, _to_acknowledge: usize) {}

    fn window_open(&self, _id: StreamId) {}

    /// A reader stop installed `error` while a read was still active, so
    /// `source_complete` waits for that read to retire. A stop that completes
    /// the source at once reports only the completion.
    fn reading_stopped(&self, _id: StreamId, _error: &HttpError) {}

    fn source_complete(&self, _id: StreamId, _error: Option<HttpError>) {}
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReadState {
    HeaderEvents,
    BodyEvents,
}

struct QueuedHeader {
    message: Box<HttpMessage>,
    eom: bool,
}

/// A queued body event. Trailers always end the message, so they carry no EOM flag.
enum QueuedBody {
    Body { body: BufQueue, eom: bool },
    PushPromise { push: HttpPushEvent, eom: bool },
    Trailers(HttpHeaders),
    Padding { bytes: u16, eom: bool },
}

// Every stream source's shared state holds one queued event inline; keep it at the size of a
// body and its EOM flag.
const _: () = assert!(size_of::<QueuedBody>() <= 80);

impl QueuedBody {
    fn set_eom(&mut self) {
        match self {
            Self::Body { eom, .. } | Self::PushPromise { eom, .. } | Self::Padding { eom, .. } => {
                *eom = true;
            }
            Self::Trailers(_) => {}
        }
    }

    fn into_event(self) -> HttpBodyEvent {
        match self {
            Self::Body { body, eom } => HttpBodyEvent::body(body, eom),
            Self::PushPromise { push, eom } => HttpBodyEvent::from_push_event(push, eom),
            Self::Trailers(trailers) => HttpBodyEvent::trailers(trailers),
            Self::Padding { bytes, eom } => HttpBodyEvent::padding(bytes, eom),
        }
    }
}

enum IngressQueue<T> {
    Inline(Option<T>),
    Heap(VecDeque<T>),
}

impl<T> IngressQueue<T> {
    fn is_empty(&self) -> bool {
        match self {
            Self::Inline(event) => event.is_none(),
            Self::Heap(events) => events.is_empty(),
        }
    }

    fn back_mut(&mut self) -> Option<&mut T> {
        match self {
            Self::Inline(event) => event.as_mut(),
            Self::Heap(events) => heap_back_mut(events),
        }
    }

    fn pop_back(&mut self) -> Option<T> {
        match self {
            Self::Inline(event) => event.take(),
            Self::Heap(events) => heap_pop_back(events),
        }
    }

    fn push_back(&mut self, event: T) {
        match self {
            Self::Inline(slot) => {
                if let Some(previous) = slot.take() {
                    self.spill(previous, event);
                } else {
                    *slot = Some(event);
                }
            }
            Self::Heap(events) => heap_push_back(events, event),
        }
    }

    fn pop_front(&mut self) -> Option<T> {
        match self {
            Self::Inline(event) => event.take(),
            Self::Heap(events) => heap_pop_front(events),
        }
    }

    fn push_front(&mut self, event: T) {
        match self {
            Self::Inline(slot) => {
                if let Some(previous) = slot.take() {
                    self.spill(event, previous);
                } else {
                    *slot = Some(event);
                }
            }
            Self::Heap(events) => heap_push_front(events, event),
        }
    }

    #[cold]
    #[inline(never)]
    fn spill(&mut self, first: T, second: T) {
        let mut events = VecDeque::new();
        events.push_back(first);
        events.push_back(second);
        *self = Self::Heap(events);
    }

    fn clear(&mut self) {
        match self {
            Self::Inline(event) => drop(event.take()),
            Self::Heap(events) => events.clear(),
        }
    }
}

#[inline(never)]
fn heap_back_mut<T>(events: &mut VecDeque<T>) -> Option<&mut T> {
    events.back_mut()
}

#[inline(never)]
fn heap_pop_back<T>(events: &mut VecDeque<T>) -> Option<T> {
    events.pop_back()
}

#[inline(never)]
fn heap_pop_front<T>(events: &mut VecDeque<T>) -> Option<T> {
    events.pop_front()
}

#[inline(never)]
fn heap_push_back<T>(events: &mut VecDeque<T>, event: T) {
    events.push_back(event);
}

#[inline(never)]
fn heap_push_front<T>(events: &mut VecDeque<T>, event: T) {
    events.push_front(event);
}

struct StoredError {
    error: HttpError,
    ingress: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ReadActivity {
    General(u64),
    Exclusive,
}

struct StreamState {
    id: StreamId,
    error: Option<StoredError>,
    header_queue: IngressQueue<QueuedHeader>,
    body_queue: IngressQueue<QueuedBody>,
    receive_window: WindowContainer,
    expected_content_length: u64,
    remaining_content_length: u64,
    ingress_state: IngressState,
    read_state: ReadState,
    active_read: Option<ReadActivity>,
    next_read_id: u64,
    sink_mode: bool,
    deliver_ingress_before_abort: bool,
    /// An ingress abort left the queued events to be read before its error.
    keeps_queued_events: bool,
    drain_on_drop: bool,
    draining: bool,
    source_complete: bool,
    strict_flow_control: bool,
    should_validate_content_length: bool,
    empty_content_length_is_zero: bool,
    can_suspend: bool,
    suspend_wait_active: bool,
    /// The largest growth hint of a body that left the queue, so coalescing
    /// grows a body container once instead of doubling it.
    body_segment_hint: u16,
    /// The buffered-ingress level below which a paused producer resumes.
    resume_threshold: Option<u32>,
    inline_reads: bool,
}

struct StreamShared {
    owner_thread: ThreadId,
    state: RefCell<StreamState>,
    callback: RefCell<CallbackSlot>,
    // Keep the host alive through state and callback destruction without a baton.
    host: Host,
    event: OnceCell<TimedBaton>,
    /// A pending exclusive read waiting for the event without a `TimedWait`.
    direct_wait: RefCell<Option<DirectWait>>,
    /// The `TimedWait` that took over that read's wait when a read timeout was
    /// set during it, until the read next polls. It is boxed because few
    /// sources set a read timeout during a wait. It reuses the box in
    /// `resident_wait` if there is one, and a resident read that adopts the wait
    /// moves the box back there for its later waits.
    retimed_wait: RefCell<Option<Box<Option<TimedWait>>>>,
    /// The `TimedWait` of a waiting resident read between its polls. The box is
    /// allocated by the source's first such wait and kept for later ones.
    resident_wait: Cell<Option<Box<Option<TimedWait>>>>,
    uninitialized_read_timeout: Cell<Duration>,
    deferred_read_timeout: Cell<Option<DeferredReadTimeout>>,
    ingress_completion: IngressCompletionPublisher,
}

/// An exclusive read's wait for the source event while the source has no read
/// timeout. It stands in for a `TimedWait` on `event` with no cancellation, so
/// it is woken as `event` wakes its registered waiter until the signal wakes
/// it, and `event` is neither created nor signalled for it.
struct DirectWait {
    /// The reader's waker, which the first signal since the wait started takes
    /// to wake the reader. That signal is the one status change after which
    /// `TimedBaton` stops waking its waiter on a signal.
    waker: Option<Waker>,
}

enum CallbackOwner {
    Owned(Box<dyn HttpStreamSourceCallback>),
    Shared(Rc<dyn HttpStreamSourceSharedCallback>),
}

impl HttpStreamSourceCallback for CallbackOwner {
    fn bytes_processed(&mut self, id: StreamId, amount: usize, to_acknowledge: usize) {
        match self {
            Self::Owned(callback) => callback.bytes_processed(id, amount, to_acknowledge),
            Self::Shared(callback) => callback.bytes_processed(id, amount, to_acknowledge),
        }
    }

    fn window_open(&mut self, id: StreamId) {
        match self {
            Self::Owned(callback) => callback.window_open(id),
            Self::Shared(callback) => callback.window_open(id),
        }
    }

    fn reading_stopped(&mut self, id: StreamId, error: &HttpError) {
        match self {
            Self::Owned(callback) => callback.reading_stopped(id, error),
            Self::Shared(callback) => callback.reading_stopped(id, error),
        }
    }

    fn source_complete(&mut self, id: StreamId, error: Option<HttpError>) {
        match self {
            Self::Owned(callback) => callback.source_complete(id, error),
            Self::Shared(callback) => callback.source_complete(id, error),
        }
    }
}

struct CallbackSlot {
    callback: Option<CallbackOwner>,
    /// Events emitted during a dispatch, allocated by the first one.
    #[expect(
        clippy::box_collection,
        reason = "a slot that never defers an event keeps 8 bytes instead of an empty deque's 32"
    )]
    pending: Option<Box<VecDeque<CallbackEvent>>>,
    dispatching: bool,
    /// Holder reads of the source are resident reads. Only the `new_shared`
    /// constructors set it.
    resident_reads: bool,
}

enum CallbackEvent {
    BytesProcessed {
        id: StreamId,
        amount: usize,
        to_acknowledge: usize,
    },
    WindowOpen(StreamId),
    ReadingStopped {
        id: StreamId,
        error: HttpError,
    },
    SourceComplete {
        id: StreamId,
        error: Option<HttpError>,
    },
}

impl StreamShared {
    fn assert_owner(&self) {
        debug_assert_eq!(std::thread::current().id(), self.owner_thread);
    }

    fn reset_event(&self) {
        if let Some(event) = self.event.get() {
            event.reset();
        }
    }

    fn event(&self) -> &TimedBaton {
        self.event.get_or_init(|| {
            TimedBaton::with_host(
                Some(self.uninitialized_read_timeout.get()),
                self.host.clone(),
            )
        })
    }

    fn wait_event(&self, cancellation: CancellationToken) -> TimedWait {
        self.event().wait(cancellation)
    }

    fn signal_event(&self) {
        if self.direct_wait.borrow().is_some() {
            return self.signal_direct_wait();
        }
        if let Some(event) = self.event.get() {
            event.signal();
        }
    }

    fn signal_direct_wait(&self) {
        let waker = self
            .direct_wait
            .borrow_mut()
            .as_mut()
            .and_then(|wait| wait.waker.take());
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Whether a wait that starts now would arm a read timeout.
    fn has_read_timeout(&self) -> bool {
        self.event.get().map_or_else(
            || !self.uninitialized_read_timeout.get().is_zero(),
            |event| event.timeout().is_some(),
        )
    }

    /// Applies a timeout update to a direct wait the same way
    /// `TimedBaton::set_timeout` does for a registered `TimedWait`. It wakes an
    /// unsignalled waiter, and an enabled timeout counts from now. For that, an
    /// unsignalled wait moves to the `TimedWait` it stands in for, registered
    /// with the same waker. A signalled waiter is not woken again: the signal
    /// took its waker to wake it, and its next poll completes.
    #[cold]
    #[inline(never)]
    fn retime_direct_wait(&self, timeout: Duration) {
        let signalled = self
            .direct_wait
            .borrow()
            .as_ref()
            .is_some_and(|wait| wait.waker.is_none());
        if timeout.is_zero() || signalled {
            self.store_read_timeout(timeout);
            let waker = self
                .direct_wait
                .borrow()
                .as_ref()
                .and_then(|wait| wait.waker.clone());
            if let Some(waker) = waker {
                waker.wake();
            }
            return;
        }
        let Some(DirectWait { waker: Some(waker) }) = self.direct_wait.take() else {
            return self.store_read_timeout(timeout);
        };
        // The event was reset when the wait started and is not signalled.
        let event = self.event();
        let mut wait = event.wait(CancellationToken::never());
        let registered = Pin::new(&mut wait).poll(&mut Context::from_waker(&waker));
        debug_assert!(registered.is_pending(), "an unsignalled wait registers");
        let mut slot = self.resident_wait.take().unwrap_or_default();
        debug_assert!(
            slot.is_none(),
            "no resident wait is stored during a direct wait"
        );
        *slot = Some(wait);
        *self.retimed_wait.borrow_mut() = Some(slot);
        event.set_timeout(Some(timeout));
    }

    fn event_status(&self) -> WaitStatus {
        self.event
            .get()
            .map_or(WaitStatus::NotReady, TimedBaton::status)
    }

    fn read_timeout(&self) -> Duration {
        self.event.get().map_or_else(
            || self.uninitialized_read_timeout.get(),
            |event| event.timeout().unwrap_or_default(),
        )
    }

    fn set_read_timeout(&self, timeout: Duration) {
        if self.direct_wait.borrow().is_some() {
            self.retime_direct_wait(timeout);
        } else {
            self.store_read_timeout(timeout);
        }
    }

    /// Whether a nonzero `timeout` must be rejected because inline reads are
    /// enabled. Inline reads have no wait that could time out.
    fn refuses_read_timeout(&self, timeout: Duration) -> bool {
        !timeout.is_zero() && self.state.borrow().inline_reads
    }

    fn store_read_timeout(&self, timeout: Duration) {
        if let Some(event) = self.event.get() {
            event.set_timeout(Some(timeout));
        } else {
            self.uninitialized_read_timeout.set(timeout);
        }
    }
}

/// The single-consumer, owner-local half of a producer-fed HTTP source.
pub struct HttpStreamSource {
    shared: Rc<StreamShared>,
}

/// Owns one concrete stream source and stops it before unfinished destruction.
///
/// Reads retain their own state without borrowing this move-only owner.
pub struct HttpStreamSourceOwner {
    source: Option<HttpStreamSource>,
}

impl HttpStreamSourceOwner {
    /// Takes ownership without reading or changing the source.
    pub fn new(source: HttpStreamSource) -> Self {
        Self {
            source: Some(source),
        }
    }

    /// Borrows the source while it remains owned.
    pub fn source(&self) -> Option<&HttpStreamSource> {
        self.source.as_ref()
    }

    /// Stops and destroys the owned source, even if its stop callback panics.
    ///
    /// The owner is emptied before callbacks run. The first cleanup panic is
    /// propagated unless the caller is already unwinding.
    pub fn clear(&mut self, error: Option<HttpErrorCode>) {
        let unwinding = std::thread::panicking();
        let failure = self.stop_source(error);
        finish_retirement_panic(failure, unwinding);
    }

    /// Destroys the source after a terminal read without an additional explicit stop.
    pub fn retire_terminal(&mut self) {
        let unwinding = std::thread::panicking();
        let failure = self.destroy_source();
        finish_retirement_panic(failure, unwinding);
    }

    /// Converts into the source's body reader, whose empty reads wait instead
    /// of suspending. An empty owner gives a reader that is not readable.
    pub fn into_body_reader(self) -> HttpBodyReader {
        HttpBodyReader {
            owner: self,
            wait: ExclusiveWait::Idle,
            maximum: u32::MAX,
            completed: true,
        }
    }

    /// Empties the owner, then stops and destroys its source, and returns the
    /// first cleanup panic.
    fn stop_source(&mut self, error: Option<HttpErrorCode>) -> Option<RetirementPanic> {
        self.source
            .take()
            .and_then(|source| retire_source(source, |source| source.stop_reading(error)))
    }

    /// Empties the owner and destroys its source, and returns the panic of
    /// that destruction.
    fn destroy_source(&mut self) -> Option<RetirementPanic> {
        let source = self.source.take();
        catch_unwind(AssertUnwindSafe(|| drop(source))).err()
    }

    /// Transfers the same source into the generic holder without reading or stopping it.
    ///
    /// An already empty owner produces an empty holder.
    pub fn into_source_holder(mut self) -> HttpSourceHolder {
        self.source
            .take()
            .map_or_else(HttpSourceHolder::empty, |source| {
                HttpSourceHolder::new(Box::new(source))
            })
    }
}

impl Drop for HttpStreamSourceOwner {
    fn drop(&mut self) {
        self.clear(None);
    }
}

/// The single reader of an owned stream source's body, made by
/// [`HttpStreamSourceOwner::into_body_reader`]. An empty read waits in place
/// for the next event instead of returning [`HttpBodyEvent::suspend`].
///
/// Each read is admitted and completed as an exclusive read, so the source
/// completes as it would for the general source API. A read ends with the next
/// body, padding, trailers or terminal event, a source error, or the source's
/// read timeout, which fails it with `READ_TIMEOUT`. While the source has no
/// read timeout, a pending read does not allocate or create a timer.
///
/// The reader owns its source. [`Self::clear`], [`Self::retire_terminal`] and
/// Drop first retire a pending read, then stop or destroy the source as the
/// owner's methods of the same names do.
pub struct HttpBodyReader {
    owner: HttpStreamSourceOwner,
    wait: BodyReadWait,
    maximum: u32,
    /// The reader does not hold an admitted read.
    completed: bool,
}

/// A body reader's wait. Its timed state is boxed, so that a reader of a
/// source without a read timeout stays at 32 bytes.
type BodyReadWait = ExclusiveWait<Box<TimedWait>>;

impl HttpBodyReader {
    /// Whether the reader still owns its source.
    pub fn readable(&self) -> bool {
        self.owner.source.is_some()
    }

    /// Polls for the next body event of at most `maximum` body bytes. It never
    /// returns [`HttpBodyEvent::suspend`].
    ///
    /// The poll that starts a read fixes its maximum. Later polls of the same
    /// pending read ignore theirs, and the next read takes the maximum of the
    /// poll that starts it.
    ///
    /// # Errors
    ///
    /// Fails with `DROPPED` if the reader no longer owns its source, and with
    /// `INVALID_STATE_TRANSITION` if a read or a suspend's resume wait that
    /// started on the source before the conversion is still active. Otherwise
    /// it fails as a body read of the source does.
    pub fn poll_body(
        &mut self,
        context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        let mut guard = BodyReadPollGuard {
            reader: self,
            armed: true,
        };
        let result = guard.reader.poll_read(context, maximum);
        guard.armed = false;
        result
    }

    fn poll_read(
        &mut self,
        context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        let Some(source) = &self.owner.source else {
            return Poll::Ready(Err(source_not_readable()));
        };
        let shared = &source.shared;
        shared.assert_owner();
        if self.completed {
            validate_read(shared, ReadKind::Body, maximum)?;
            let mut state = shared.state.borrow_mut();
            if state.active_read.is_some() || state.suspend_wait_active {
                return Poll::Ready(Err(read_already_active()));
            }
            state.active_read = Some(ReadActivity::Exclusive);
            self.maximum = maximum;
            self.completed = false;
        }
        self.operation().poll(context).map(|result| {
            result.map(|event| match event {
                StreamReadOutput::Body(event) => event,
                StreamReadOutput::Header(_) => unreachable!("a body read returns body events"),
            })
        })
    }

    /// Retires a pending read, then stops and destroys the source, as
    /// [`HttpStreamSourceOwner::clear`] does. The source is destroyed even if
    /// the read's retirement panics. The first cleanup panic is propagated
    /// unless the caller is already unwinding.
    pub fn clear(&mut self, error: Option<HttpErrorCode>) {
        let unwinding = std::thread::panicking();
        let mut first = self.retire_read();
        retain_retirement_panic(&mut first, self.owner.stop_source(error));
        finish_retirement_panic(first, unwinding);
    }

    /// Retires a pending read, then destroys the source without an explicit
    /// stop, as [`HttpStreamSourceOwner::retire_terminal`] does.
    pub fn retire_terminal(&mut self) {
        let unwinding = std::thread::panicking();
        let mut first = self.retire_read();
        retain_retirement_panic(&mut first, self.owner.destroy_source());
        finish_retirement_panic(first, unwinding);
    }

    /// Releases a pending read's wait and admission, and returns the first
    /// panic of that retirement.
    fn retire_read(&mut self) -> Option<RetirementPanic> {
        if self.completed {
            return None;
        }
        self.operation().retire_inner()
    }

    fn operation(&mut self) -> ReadOperation<'_, ExclusiveRead<BodyReadWait>> {
        let source = self
            .owner
            .source
            .as_ref()
            .expect("the source of a pending read stays owned until the read retires");
        ReadOperation {
            shared: &source.shared,
            role: ExclusiveRead {
                suspend_free: true,
                wait: PhantomData,
            },
            kind: ReadKind::Body,
            maximum: self.maximum,
            wait: &mut self.wait,
            completed: &mut self.completed,
        }
    }
}

impl Drop for HttpBodyReader {
    fn drop(&mut self) {
        self.clear(None);
    }
}

struct BodyReadPollGuard<'a> {
    reader: &'a mut HttpBodyReader,
    armed: bool,
}

impl Drop for BodyReadPollGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let unwinding = std::thread::panicking();
            let failure = self.reader.retire_read();
            finish_retirement_panic(failure, unwinding);
        }
    }
}

/// A new response source, before any read. Split it with [`Self::split`] or
/// convert it with [`Self::into_source_owner`].
pub struct HttpResponseSource {
    owner: HttpStreamSourceOwner,
}

impl HttpResponseSource {
    /// Creates a response source with the session's receive window and no read timeout.
    pub fn new(
        id: StreamId,
        callback: Option<Box<dyn HttpStreamSourceCallback>>,
        receive_window: u32,
        host: Host,
    ) -> Result<Self, StreamSourceCreateError> {
        HttpStreamSource::new(
            id,
            callback.map(CallbackOwner::Owned),
            receive_window,
            Duration::ZERO,
            true,
            host,
        )
        .map(|source| Self {
            owner: HttpStreamSourceOwner::new(source),
        })
    }

    /// Creates a response source retaining a shared callback and no read timeout.
    pub fn new_shared(
        id: StreamId,
        callback: Rc<dyn HttpStreamSourceSharedCallback>,
        receive_window: u32,
        host: Host,
    ) -> Result<Self, StreamSourceCreateError> {
        HttpStreamSource::new_resident(id, callback, receive_window, host).map(|source| Self {
            owner: HttpStreamSourceOwner::new(source),
        })
    }

    /// Returns the original source's non-owning producer.
    pub fn producer(&self) -> HttpStreamSourceProducer {
        self.owner
            .source()
            .expect("a fresh response is owned")
            .producer()
    }

    /// Observes producer completion independently of response consumption.
    pub fn ingress_completion(&self) -> Option<IngressCompletion> {
        self.owner.source().and_then(HttpSource::ingress_completion)
    }

    /// Suppresses body-length validation for a response to HEAD.
    pub fn skip_content_length_validation(&self) {
        self.owner
            .source()
            .expect("a fresh response is owned")
            .skip_content_length_validation();
    }

    /// Makes a later ingress abort leave queued events to be read before its error.
    /// See [`HttpStreamSource::deliver_ingress_before_abort`].
    pub fn deliver_ingress_before_abort(&self) {
        self.owner
            .source()
            .expect("a fresh response is owned")
            .deliver_ingress_before_abort();
    }

    /// Initializes a source whose header has been delivered separately.
    pub fn initialize_body_only(&self, message: &mut HttpMessage, eom: bool) -> bool {
        self.owner
            .source()
            .expect("a fresh response is owned")
            .initialize_body_only(message, eom)
    }

    /// Splits the source into its owner and its single reader.
    pub fn split(self) -> (HttpResponseSourceOwner, HttpResponseReader) {
        let shared = Rc::downgrade(
            &self
                .owner
                .source()
                .expect("a fresh response is owned")
                .shared,
        );
        (
            HttpResponseSourceOwner { owner: self.owner },
            HttpResponseReader {
                shared,
                active: None,
                kind: ReadKind::Header,
                maximum: u32::MAX,
                wait: ExclusiveWait::Idle,
                admitted: false,
                completed: true,
                body_started: false,
                suspend_free: false,
                armed_idle: false,
            },
        )
    }

    /// Converts into an [`HttpStreamSourceOwner`] for the general source API,
    /// instead of splitting off a reader.
    pub fn into_source_owner(self) -> HttpStreamSourceOwner {
        self.owner
    }
}

/// The detachable owner paired with one exclusive response reader.
pub struct HttpResponseSourceOwner {
    owner: HttpStreamSourceOwner,
}

impl HttpResponseSourceOwner {
    /// Whether the original source is still owned.
    pub fn readable(&self) -> bool {
        self.owner.source().is_some()
    }

    /// Identifies the original stream while its source is still owned.
    pub fn stream_id(&self) -> Option<StreamId> {
        self.owner.source().map(HttpStreamSource::id)
    }

    /// Stops and destroys the source before independently owned read retirement.
    pub fn clear(&mut self, error: Option<HttpErrorCode>) {
        self.owner.clear(error);
    }

    /// Destroys the source after a terminal read without explicitly stopping it.
    pub fn retire_terminal(&mut self) {
        self.owner.retire_terminal();
    }

    /// Converts matching idle handles after final headers and before body polling.
    /// Rejection returns both handles unchanged, without stopping or reading them.
    #[expect(
        clippy::result_large_err,
        reason = "rejection returns the original capabilities without allocating"
    )]
    pub fn try_into_source_holder(
        self,
        reader: HttpResponseReader,
    ) -> Result<HttpSourceHolder, (Self, HttpResponseReader)> {
        let valid = self.owner.source().is_some_and(|source| {
            let state = source.shared.state.borrow();
            reader.matches(source)
                && !reader.is_active()
                && !reader.body_started
                && state.read_state == ReadState::BodyEvents
                && state.active_read.is_none()
                && !state.suspend_wait_active
        });
        if !valid {
            return Err((self, reader));
        }
        drop(reader);
        Ok(self.owner.into_source_holder())
    }
}

/// The single reader of a response source. Between reads it holds only a weak
/// reference to the source state, and a pending read keeps that state alive.
pub struct HttpResponseReader {
    shared: Weak<StreamShared>,
    active: Option<Rc<StreamShared>>,
    kind: ReadKind,
    maximum: u32,
    wait: ExclusiveWait,
    admitted: bool,
    completed: bool,
    body_started: bool,
    /// Empty body reads wait instead of suspending.
    suspend_free: bool,
    /// A suspend-free body read stays armed after a non-terminal event,
    /// holding only `shared` until its next poll.
    armed_idle: bool,
}

impl HttpResponseReader {
    fn matches(&self, source: &HttpStreamSource) -> bool {
        self.shared.as_ptr() == Rc::as_ptr(&source.shared)
    }

    /// Whether a read is armed or pending. A pending operation retains the
    /// original source state. A suspend-free reader that stays armed between
    /// body events holds only its weak reference.
    pub fn is_active(&self) -> bool {
        self.active.is_some() || self.armed_idle
    }

    /// Makes an empty body read wait in place for the next event instead of
    /// returning [`HttpBodyEvent::suspend`]. Defaults to `false`.
    ///
    /// The setting belongs to this reader. Header reads and a source converted
    /// by `try_into_source_holder` are unaffected. Changing it does not affect a
    /// read that is already waiting. The setting applies the next time a body
    /// read is polled with no event queued.
    ///
    /// With it set, a body read that returns a non-terminal event leaves the
    /// reader armed for the next body read with the same maximum. The reader
    /// stays active, and `poll_body` reads on without `arm_body`, which can
    /// still re-arm it with a new maximum. Between events it holds only its weak
    /// reference, so if the owner releases the source, the next poll fails as
    /// `arm_body` would. Terminal events and errors retire the read.
    pub fn set_suspend_free(&mut self, suspend_free: bool) {
        self.suspend_free = suspend_free;
    }

    /// Arms a header read without validation, wait registration, or callbacks.
    pub fn arm_header(&mut self, owner: &HttpResponseSourceOwner) -> Result<(), HttpError> {
        self.arm(owner, ReadKind::Header, u32::MAX)
    }

    /// Arms a body read; its maximum remains fixed until the operation retires.
    /// This method does not validate HTTP state, register waits, or invoke callbacks.
    pub fn arm_body(
        &mut self,
        owner: &HttpResponseSourceOwner,
        maximum: u32,
    ) -> Result<(), HttpError> {
        self.arm(owner, ReadKind::Body, maximum)
    }

    fn arm(
        &mut self,
        owner: &HttpResponseSourceOwner,
        kind: ReadKind,
        maximum: u32,
    ) -> Result<(), HttpError> {
        // A reader armed between body events re-arms or, on failure, retires.
        self.armed_idle = false;
        let Some(source) = owner.owner.source() else {
            return Err(source_not_readable());
        };
        if self.active.is_some() || !self.matches(source) {
            return Err(HttpError::with_message(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"response read requires its matching idle source owner",
            ));
        }
        self.active = Some(Rc::clone(&source.shared));
        self.kind = kind;
        self.maximum = maximum;
        self.admitted = false;
        self.completed = false;
        Ok(())
    }

    /// Polls the armed header operation after the source-owner borrow has ended.
    pub fn poll_header(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        self.poll(context, ReadKind::Header).map(|result| {
            result.map(|event| match event {
                StreamReadOutput::Header(event) => event,
                StreamReadOutput::Body(_) => unreachable!("a header operation returns headers"),
            })
        })
    }

    /// Polls the armed body operation after the source-owner borrow has ended.
    #[inline]
    pub fn poll_body(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        self.poll(context, ReadKind::Body).map(|result| {
            result.map(|event| match event {
                StreamReadOutput::Body(event) => event,
                StreamReadOutput::Header(_) => unreachable!("a body operation returns body events"),
            })
        })
    }

    fn poll(
        &mut self,
        context: &mut Context<'_>,
        kind: ReadKind,
    ) -> Poll<Result<StreamReadOutput, HttpError>> {
        let mut guard = ResponseReadPollGuard {
            reader: self,
            armed: true,
        };
        let result = guard.reader.poll_inner(context, kind);
        if let Poll::Ready(output) = &result {
            if guard.reader.stays_armed(output) {
                guard.reader.admitted = false;
                guard.reader.armed_idle = true;
                drop(guard.reader.active.take());
            } else {
                guard.reader.retire_active_read();
            }
        }
        guard.armed = false;
        result
    }

    /// Whether a completed read leaves this reader armed for the next body read.
    /// The owner's reference makes dropping the read's reference trivial.
    fn stays_armed(&self, output: &Result<StreamReadOutput, HttpError>) -> bool {
        self.suspend_free
            && matches!(output, Ok(StreamReadOutput::Body(event)) if !event.eom())
            && self
                .active
                .as_ref()
                .is_some_and(|shared| Rc::strong_count(shared) > 1)
    }

    fn poll_inner(
        &mut self,
        context: &mut Context<'_>,
        kind: ReadKind,
    ) -> Poll<Result<StreamReadOutput, HttpError>> {
        if self.armed_idle {
            self.armed_idle = false;
            if kind != self.kind {
                return Poll::Ready(Err(response_read_not_armed()));
            }
            let Some(shared) = self.shared.upgrade() else {
                return Poll::Ready(Err(source_not_readable()));
            };
            self.active = Some(shared);
            self.completed = false;
        }
        let Some(shared) = &self.active else {
            return Poll::Ready(Err(response_read_not_armed()));
        };
        assert!(
            kind == self.kind,
            "response read kind changed while pending"
        );
        shared.assert_owner();
        if !self.admitted {
            self.body_started |= matches!(kind, ReadKind::Body);
            validate_read(shared, kind, self.maximum)?;
            let mut state = shared.state.borrow_mut();
            if state.active_read.is_some() || state.suspend_wait_active {
                return Poll::Ready(Err(read_already_active()));
            }
            state.active_read = Some(ReadActivity::Exclusive);
            self.admitted = true;
        }
        ReadOperation {
            shared,
            role: ExclusiveRead {
                suspend_free: self.suspend_free,
                wait: PhantomData,
            },
            kind,
            maximum: self.maximum,
            wait: &mut self.wait,
            completed: &mut self.completed,
        }
        .poll(context)
    }

    /// Retires only the active read and wait, leaving the real source owner intact.
    pub fn retire_active_read(&mut self) {
        self.armed_idle = false;
        let Some(shared) = self.active.take() else {
            return;
        };
        let admitted = std::mem::replace(&mut self.admitted, false);
        let unwinding = std::thread::panicking();
        let mut first = if admitted {
            ReadOperation {
                shared: &shared,
                role: ExclusiveRead {
                    suspend_free: self.suspend_free,
                    wait: PhantomData,
                },
                kind: self.kind,
                maximum: self.maximum,
                wait: &mut self.wait,
                completed: &mut self.completed,
            }
            .retire_inner()
        } else {
            catch_unwind(AssertUnwindSafe(|| self.wait.release(&shared))).err()
        };
        self.completed = true;
        retain_retirement_panic(
            &mut first,
            catch_unwind(AssertUnwindSafe(|| drop(shared))).err(),
        );
        finish_retirement_panic(first, unwinding);
    }

    /// Takes the next queued header event without waiting, for a source whose
    /// producer enabled inline reads
    /// ([`HttpStreamSourceProducer::enable_inline_reads`]).
    ///
    /// The read is validated and admitted as an armed read is. It takes the
    /// event as that read's first poll would, including events kept by an
    /// ingress abort, and completes as it would, completing the source when it
    /// can.
    ///
    /// `None` means the queue is empty. The read does not stay admitted and does
    /// not register a wait or waker, so queueing the next event does not wake
    /// anything. The caller polls the producer before reading again.
    ///
    /// # Errors
    ///
    /// Fails with `INVALID_STATE_TRANSITION`, without changing anything, if the
    /// source does not have inline reads enabled, a read is armed or pending, or
    /// `owner` owns another source. Fails with `DROPPED` if the source was
    /// released.
    pub fn try_read_header(
        &mut self,
        owner: &HttpResponseSourceOwner,
    ) -> Option<Result<HttpHeaderEvent, HttpError>> {
        self.try_read(owner, ReadKind::Header, u32::MAX)
            .map(|result| {
                result.map(|event| match event {
                    StreamReadOutput::Header(event) => event,
                    StreamReadOutput::Body(_) => unreachable!("a header read returns headers"),
                })
            })
    }

    /// Takes the next queued body event, of at most `maximum` body bytes,
    /// without waiting, like [`Self::try_read_header`]. Bodies are split and
    /// credited as for an armed read. It never returns
    /// [`HttpBodyEvent::suspend`].
    #[inline]
    pub fn try_read_body(
        &mut self,
        owner: &HttpResponseSourceOwner,
        maximum: u32,
    ) -> Option<Result<HttpBodyEvent, HttpError>> {
        self.try_read(owner, ReadKind::Body, maximum).map(|result| {
            result.map(|event| match event {
                StreamReadOutput::Body(event) => event,
                StreamReadOutput::Header(_) => unreachable!("a body read returns body events"),
            })
        })
    }

    #[inline]
    fn try_read(
        &mut self,
        owner: &HttpResponseSourceOwner,
        kind: ReadKind,
        maximum: u32,
    ) -> Option<Result<StreamReadOutput, HttpError>> {
        let Some(source) = owner.owner.source() else {
            return Some(Err(source_not_readable()));
        };
        if self.is_active() || !self.matches(source) {
            return Some(Err(inline_read_requires_an_idle_reader()));
        }
        let shared = &source.shared;
        shared.assert_owner();
        if !shared.state.borrow().inline_reads {
            return Some(Err(inline_reads_not_enabled()));
        }
        self.body_started |= matches!(kind, ReadKind::Body);
        if let Err(error) = validate_read(shared, kind, maximum) {
            return Some(Err(error));
        }
        {
            let mut state = shared.state.borrow_mut();
            if state.active_read.is_some() || state.suspend_wait_active {
                return Some(Err(read_already_active()));
            }
            state.active_read = Some(ReadActivity::Exclusive);
        }
        let mut admission = InlineReadAdmission {
            shared,
            admitted: true,
        };
        let result = take_ready_event(shared, kind, maximum);
        admission.admitted = false;
        let Some(result) = result else {
            shared.state.borrow_mut().active_read = None;
            return None;
        };
        let eom = result.as_ref().ok().is_some_and(|event| match event {
            StreamReadOutput::Header(event) => event.eom(),
            StreamReadOutput::Body(event) => event.eom(),
        });
        finish_exclusive_read(shared, eom);
        Some(result)
    }
}

impl Drop for HttpResponseReader {
    fn drop(&mut self) {
        self.retire_active_read();
    }
}

/// Retires an inline read if taking its event unwinds, as a panicking armed
/// read is retired.
struct InlineReadAdmission<'a> {
    shared: &'a Rc<StreamShared>,
    admitted: bool,
}

impl Drop for InlineReadAdmission<'_> {
    fn drop(&mut self) {
        if self.admitted {
            let unwinding = std::thread::panicking();
            let failure = catch_unwind(AssertUnwindSafe(|| {
                finish_exclusive_read(self.shared, false)
            }))
            .err();
            finish_retirement_panic(failure, unwinding);
        }
    }
}

struct ResponseReadPollGuard<'a> {
    reader: &'a mut HttpResponseReader,
    armed: bool,
}

impl Drop for ResponseReadPollGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.reader.retire_active_read();
        }
    }
}

/// A fresh, exclusive ingress body with no independently admitted reader.
///
/// It can be moved into a body transfer or consumed into the general source API
/// before reading. Construction never adopts an existing source or read.
pub struct HttpIngressBody {
    owner: HttpStreamSourceOwner,
}

impl HttpIngressBody {
    /// Creates an owner-local ingress body with no read timeout.
    pub fn new(
        id: StreamId,
        callback: impl HttpStreamSourceCallback,
        receive_window: u32,
        host: Host,
    ) -> Result<Self, StreamSourceCreateError> {
        HttpStreamSource::new_session_with_host(id, callback, receive_window, Duration::ZERO, host)
            .map(|source| Self {
                owner: HttpStreamSourceOwner::new(source),
            })
    }

    /// Creates an ingress body retaining a shared callback and no read timeout.
    pub fn new_shared(
        id: StreamId,
        callback: Rc<dyn HttpStreamSourceSharedCallback>,
        receive_window: u32,
        host: Host,
    ) -> Result<Self, StreamSourceCreateError> {
        HttpStreamSource::new_resident(id, callback, receive_window, host).map(|source| Self {
            owner: HttpStreamSourceOwner::new(source),
        })
    }

    /// Creates a body that holds no source, for a request that is complete at its head. It is the
    /// value that [`retire_empty_body`] returns: [`ingress_completion`] is `None`, the methods
    /// that need a source panic, and [`into_source_owner`] gives an empty owner.
    ///
    /// [`retire_empty_body`]: Self::retire_empty_body
    /// [`ingress_completion`]: Self::ingress_completion
    /// [`into_source_owner`]: Self::into_source_owner
    pub fn header_only() -> Self {
        Self {
            owner: HttpStreamSourceOwner { source: None },
        }
    }

    /// Returns the non-owning producer for this fresh body.
    pub fn producer(&self) -> HttpStreamSourceProducer {
        self.owner
            .source()
            .expect("a fresh source is owned")
            .producer()
    }

    /// Observes producer completion independently of body consumption.
    pub fn ingress_completion(&self) -> Option<IngressCompletion> {
        self.owner.source().and_then(HttpSource::ingress_completion)
    }

    /// Keeps graceful draining and its flow credit alive after consumer Drop.
    pub fn drain_on_drop(&self) -> HttpStreamSourceDrain {
        self.owner
            .source()
            .expect("a fresh source is owned")
            .drain_on_drop()
    }

    /// Keeps ingress validation and discarding alive after consumer Drop,
    /// without draining. See [`HttpStreamSource::retain_ingress`].
    pub fn retain_ingress(&self) -> HttpStreamSourceRetention {
        self.owner
            .source()
            .expect("a fresh source is owned")
            .retain_ingress()
    }

    /// Makes the source treat a present but empty `content-length` as zero when it
    /// checks the body. See [`HttpStreamSource::read_empty_content_length_as_zero`].
    pub fn read_empty_content_length_as_zero(&self) {
        self.owner
            .source()
            .expect("a fresh source is owned")
            .read_empty_content_length_as_zero();
    }

    /// Validates the separately delivered request head and enters body reading.
    pub fn initialize_body_only(&self, message: &mut HttpMessage, eom: bool) -> bool {
        self.owner
            .source()
            .expect("a fresh source is owned")
            .initialize_body_only(message, eom)
    }

    /// Consumes the terminal empty event before a header-only request handoff.
    /// On success the returned body does not hold a source. Only a real EOM
    /// retires the source as terminal. Otherwise the source is stopped as usual
    /// when it is dropped.
    pub fn retire_empty_body(mut self, context: &mut Context<'_>) -> Result<Self, HttpError> {
        let source = self.owner.source().expect("a fresh source is owned");
        if take_terminal_empty_body(&source.shared) {
            self.owner.retire_terminal();
            return Ok(self);
        }
        let mut terminal = source.read_body_event_unboxed(1, CancellationToken::never());
        let poll = Pin::new(&mut terminal).poll(context);
        if let Poll::Ready(result) = &poll
            && result.as_ref().is_ok_and(HttpBodyEvent::eom)
        {
            self.owner.retire_terminal();
        }
        let result = match poll {
            Poll::Ready(Ok(event))
                if event.eom() && event.as_body().is_some_and(BufQueue::is_empty) =>
            {
                Ok(())
            }
            Poll::Ready(Err(error)) => Err(error),
            _ => Err(HttpError::with_message(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"header-only request did not expose its terminal body read",
            )),
        };
        drop(terminal);
        result?;
        Ok(self)
    }

    /// Transfers the original source to the general API without polling it.
    pub fn into_source_owner(self) -> HttpStreamSourceOwner {
        self.owner
    }

    pub(crate) fn readable(&self) -> bool {
        self.owner.source().is_some()
    }

    pub(crate) fn clear(&mut self, error: Option<HttpErrorCode>) {
        self.owner.clear(error);
    }

    pub(crate) fn into_receiver(self) -> IngressBodyReceiver {
        IngressBodyReceiver {
            source: IngressReceiverSource::Owned(self.owner),
            phase: IngressReadPhase::Idle,
        }
    }
}

/// Keeps producer validation and flow credit alive after the consumer stops reading.
///
/// A graceful consumer stop discards unread body until producer EOM. Dropping this
/// owner before EOM cancels an active drain, or restores normal consumer-drop behavior
/// if the consumer is still reading. It is not another consumer.
pub struct HttpStreamSourceDrain {
    shared: Rc<StreamShared>,
}

impl HttpStreamSourceDrain {
    /// Stops a drain that a graceful consumer stop started, completing the
    /// source without error instead of waiting for producer EOM. Returns
    /// whether it stopped an active drain: a drain that the producer already
    /// ended, or that already carries an error, keeps that outcome. Input
    /// that follows is validated and discarded while the state stays alive.
    pub fn stop_draining(&self) -> bool {
        self.shared.assert_owner();
        {
            let state = self.shared.state.borrow();
            if !state.draining
                || state.source_complete
                || state.error.is_some()
                || is_eom_seen(&state)
            {
                return false;
            }
        }
        stop_reading(&self.shared, Some(HttpErrorCode::NO_ERROR));
        true
    }
}

impl Drop for HttpStreamSourceDrain {
    fn drop(&mut self) {
        let draining = {
            let mut state = self.shared.state.borrow_mut();
            state.drain_on_drop = false;
            state.draining && !state.source_complete && !is_eom_seen(&state)
        };
        if draining {
            let unwinding = std::thread::panicking();
            let failure = catch_unwind(AssertUnwindSafe(|| {
                stop_reading(&self.shared, Some(HttpErrorCode::DROPPED));
            }))
            .err();
            finish_retirement_panic(failure, unwinding);
        }
    }
}

/// Keeps producer validation and flow credit alive after the consumer stops
/// reading or is dropped.
///
/// Unlike a drain owner, it does not change a stop: a graceful stop still
/// completes the source, unless a drain owner turns that stop into a drain.
/// The producer then validates and discards the body, trailers and EOM that
/// follow. After a stop that completed the source, discarded bytes do
/// not earn stream credit. Dropping this owner only releases the state.
/// It is not another consumer.
pub struct HttpStreamSourceRetention {
    _shared: Rc<StreamShared>,
}

impl HttpStreamSource {
    pub fn new_session(
        id: StreamId,
        callback: impl HttpStreamSourceCallback,
        receive_window: u32,
        read_timeout: Duration,
    ) -> Result<Self, StreamSourceCreateError> {
        Self::new_session_with_host(id, callback, receive_window, read_timeout, Host::tokio())
    }

    /// Creates a session source using the owner's clock and timers.
    pub fn new_session_with_host(
        id: StreamId,
        callback: impl HttpStreamSourceCallback,
        receive_window: u32,
        read_timeout: Duration,
        host: Host,
    ) -> Result<Self, StreamSourceCreateError> {
        Self::new(
            id,
            Some(CallbackOwner::Owned(Box::new(callback))),
            receive_window,
            read_timeout,
            true,
            host,
        )
    }

    pub fn new_async(
        id: Option<StreamId>,
        callback: Option<Box<dyn HttpStreamSourceCallback>>,
        egress_buffer_size: u32,
    ) -> Result<Self, StreamSourceCreateError> {
        Self::new_async_with_host(id, callback, egress_buffer_size, Host::tokio())
    }

    /// Creates an asynchronous source using the owner's clock and timers.
    pub fn new_async_with_host(
        id: Option<StreamId>,
        callback: Option<Box<dyn HttpStreamSourceCallback>>,
        egress_buffer_size: u32,
        host: Host,
    ) -> Result<Self, StreamSourceCreateError> {
        Self::new(
            id.unwrap_or(MAX_STREAM_ID),
            callback.map(CallbackOwner::Owned),
            egress_buffer_size,
            Duration::ZERO,
            false,
            host,
        )
    }

    pub fn default_session(
        id: StreamId,
        callback: impl HttpStreamSourceCallback,
    ) -> Result<Self, StreamSourceCreateError> {
        Self::new_session(id, callback, DEFAULT_RECEIVE_WINDOW, DEFAULT_READ_TIMEOUT)
    }

    fn new(
        id: StreamId,
        callback: Option<CallbackOwner>,
        receive_window: u32,
        read_timeout: Duration,
        strict_flow_control: bool,
        host: Host,
    ) -> Result<Self, StreamSourceCreateError> {
        let receive_window = WindowContainer::new(receive_window)
            .ok_or(StreamSourceCreateError::InvalidFlowControlCapacity)?;
        // `new_cyclic` allocates before the value is built, so the value is written in place
        // instead of being built on the stack and copied into the allocation.
        Ok(Self {
            shared: Rc::new_cyclic(|_| StreamShared {
                owner_thread: host.owner_thread(),
                state: RefCell::new(StreamState {
                    id,
                    error: None,
                    header_queue: IngressQueue::Inline(None),
                    body_queue: IngressQueue::Inline(None),
                    receive_window,
                    expected_content_length: 0,
                    remaining_content_length: 0,
                    ingress_state: HttpTransactionIngressStateMachine::get_new_instance(),
                    read_state: ReadState::HeaderEvents,
                    active_read: None,
                    next_read_id: 1,
                    sink_mode: false,
                    deliver_ingress_before_abort: false,
                    keeps_queued_events: false,
                    drain_on_drop: false,
                    draining: false,
                    source_complete: false,
                    strict_flow_control,
                    should_validate_content_length: true,
                    empty_content_length_is_zero: false,
                    can_suspend: true,
                    suspend_wait_active: false,
                    body_segment_hint: 0,
                    resume_threshold: None,
                    inline_reads: false,
                }),
                callback: RefCell::new(CallbackSlot {
                    callback,
                    pending: None,
                    dispatching: false,
                    resident_reads: false,
                }),
                host,
                event: OnceCell::new(),
                direct_wait: RefCell::new(None),
                retimed_wait: RefCell::new(None),
                resident_wait: Cell::new(None),
                uninitialized_read_timeout: Cell::new(read_timeout),
                deferred_read_timeout: Cell::new(None),
                ingress_completion: IngressCompletionPublisher::default(),
            }),
        })
    }

    /// [`Self::new`] with a shared callback and no read timeout, for the
    /// `new_shared` constructors. Holder reads of the source are resident
    /// reads.
    fn new_resident(
        id: StreamId,
        callback: Rc<dyn HttpStreamSourceSharedCallback>,
        receive_window: u32,
        host: Host,
    ) -> Result<Self, StreamSourceCreateError> {
        let source = Self::new(
            id,
            Some(CallbackOwner::Shared(callback)),
            receive_window,
            Duration::ZERO,
            true,
            host,
        )?;
        source.shared.callback.borrow_mut().resident_reads = true;
        Ok(source)
    }

    /// A resident read, if a `new_shared` constructor built the source.
    fn resident_read(&self, kind: ReadKind, maximum: u32) -> Option<ResidentRead> {
        let resident = self
            .shared
            .callback
            .try_borrow()
            .is_ok_and(|slot| slot.resident_reads);
        resident.then(|| ResidentRead::new(Rc::clone(&self.shared), kind, maximum))
    }

    pub fn producer(&self) -> HttpStreamSourceProducer {
        HttpStreamSourceProducer {
            shared: Rc::downgrade(&self.shared),
        }
    }

    /// Preserves ingress through producer EOM when the consumer stops without an error.
    ///
    /// The returned owner must remain alive until ingress completes or is aborted.
    /// Only one drain owner may be installed for a source at a time.
    pub fn drain_on_drop(&self) -> HttpStreamSourceDrain {
        self.shared.assert_owner();
        let mut state = self.shared.state.borrow_mut();
        assert!(!state.drain_on_drop, "source already has a drain owner");
        state.drain_on_drop = true;
        HttpStreamSourceDrain {
            shared: Rc::clone(&self.shared),
        }
    }

    /// Keeps the ingress state alive until the returned owner drops, so the
    /// producer can validate and discard input after the consumer stops
    /// reading or is dropped. It does not drain a graceful stop.
    pub fn retain_ingress(&self) -> HttpStreamSourceRetention {
        self.shared.assert_owner();
        HttpStreamSourceRetention {
            _shared: Rc::clone(&self.shared),
        }
    }

    pub fn id(&self) -> StreamId {
        self.shared.state.borrow().id
    }

    pub fn is_unprocessed(&self) -> bool {
        self.shared.state.borrow().ingress_state == IngressState::Start
    }

    pub fn headers_allowed(&self) -> bool {
        matches!(
            self.shared.state.borrow().ingress_state,
            IngressState::Start | IngressState::NonFinalHeadersReceived
        )
    }

    /// Makes a later ingress abort leave the header and body events already queued
    /// to be read, in order, before its error, as hyper's body channel and h2 deliver
    /// received data before a later error.
    ///
    /// An ingress abort is `abort` or `abort_with_error` on the producer, such as for
    /// a peer reset, transport EOF or connection error. The source completes once the
    /// consumer has taken the kept events, and stopping or dropping it releases them.
    /// Errors the source detects itself (flow control, content length, state
    /// transitions, read timeouts) and consumer stops still discard queued events,
    /// including those kept by an ingress abort. Reads then still return the abort's
    /// error.
    pub fn deliver_ingress_before_abort(&self) {
        self.shared.assert_owner();
        self.shared.state.borrow_mut().deliver_ingress_before_abort = true;
    }

    pub fn mark_egress_only(&self) {
        self.shared.assert_owner();
        self.shared.state.borrow_mut().ingress_state = IngressState::ReceivingDone;
        enable_sink_mode(&self.shared);
    }

    pub fn skip_content_length_validation(&self) {
        self.shared
            .state
            .borrow_mut()
            .should_validate_content_length = false;
    }

    /// Makes the source check the body of a final head with a present but empty
    /// `content-length` against a length of zero, as h2 does. Without this, such a
    /// body goes unchecked, as for any unparseable length. The field itself is
    /// unchanged.
    pub fn read_empty_content_length_as_zero(&self) {
        self.shared.assert_owner();
        self.shared.state.borrow_mut().empty_content_length_is_zero = true;
    }

    pub fn is_eom_seen(&self) -> bool {
        matches!(
            self.shared.state.borrow().ingress_state,
            IngressState::EomQueued | IngressState::ReceivingDone
        )
    }

    pub fn input_finished(&self) -> bool {
        let state = self.shared.state.borrow();
        state.error.is_some()
            || matches!(
                state.ingress_state,
                IngressState::EomQueued | IngressState::ReceivingDone
            )
    }

    pub fn source_complete(&self) -> bool {
        self.shared.state.borrow().source_complete
    }

    pub fn set_callback(&self, callback: Option<Box<dyn HttpStreamSourceCallback>>) {
        self.shared.callback.borrow_mut().callback = callback.map(CallbackOwner::Owned);
    }

    pub fn window_size(&self) -> i32 {
        self.shared.state.borrow().receive_window.size()
    }

    pub fn body_bytes_buffered(&self) -> u32 {
        self.shared
            .state
            .borrow()
            .receive_window
            .window()
            .outstanding()
    }

    pub fn read_timeout(&self) -> Duration {
        self.shared.read_timeout()
    }

    pub fn set_read_timeout_value(&self, timeout: Duration) {
        match self.shared.deferred_read_timeout.get() {
            Some(DeferredReadTimeout::DeferUpdates(_)) => {
                self.shared
                    .deferred_read_timeout
                    .set(Some(DeferredReadTimeout::DeferUpdates(timeout)));
                return;
            }
            Some(DeferredReadTimeout::CancelOnUpdate(_)) => {
                self.shared.deferred_read_timeout.set(None);
            }
            Some(DeferredReadTimeout::ReplaceUpdates(_)) | None => {}
        }
        self.shared.set_read_timeout(timeout);
    }

    pub fn read_header_event_with_cancellation(
        &self,
        cancellation: CancellationToken,
    ) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(self.read_header_event_unboxed(cancellation))
    }

    /// Creates a lazy header read without boxing its operation state.
    ///
    /// Admission and phase validation happen on first poll. The returned
    /// owner-local, `Unpin` future does not borrow this source. Dropping it before
    /// polling neither admits a read nor marks the source consumed.
    pub fn read_header_event_unboxed(
        &self,
        cancellation: CancellationToken,
    ) -> HttpStreamHeaderRead {
        HttpStreamHeaderRead {
            phase: StreamReadState::Unstarted {
                shared: Rc::clone(&self.shared),
                kind: ReadKind::Header,
                maximum: u32::MAX,
                cancellation,
            },
        }
    }

    pub fn read_body_event_with_cancellation(
        &self,
        maximum: u32,
        cancellation: CancellationToken,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        Box::pin(self.read_body_event_unboxed(maximum, cancellation))
    }

    /// Creates a lazy body read without boxing its operation state.
    ///
    /// Admission and phase/maximum validation happen on first poll. The returned
    /// owner-local, `Unpin` future does not borrow this source. Dropping it before
    /// polling neither admits a read nor marks the source consumed.
    pub fn read_body_event_unboxed(
        &self,
        maximum: u32,
        cancellation: CancellationToken,
    ) -> HttpStreamBodyRead {
        HttpStreamBodyRead {
            phase: StreamReadState::Unstarted {
                shared: Rc::clone(&self.shared),
                kind: ReadKind::Body,
                maximum,
                cancellation,
            },
        }
    }

    /// Initializes the source for a consumer that intentionally skips headers.
    pub fn initialize_body_only(&self, message: &mut HttpMessage, eom: bool) -> bool {
        self.shared.assert_owner();
        let valid_setup = {
            let state = self.shared.state.borrow();
            state.read_state == ReadState::HeaderEvents && state.header_queue.is_empty()
        };
        if !valid_setup {
            set_error(
                &self.shared,
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"body-only initialization after header consumption",
                false,
            );
            return false;
        }
        let valid = validate_headers(&self.shared, message, eom);
        self.shared.state.borrow_mut().read_state = ReadState::BodyEvents;
        if valid && eom {
            record_ingress_eom(&self.shared);
        }
        valid
    }
}

impl HttpSource for HttpStreamSource {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        self.read_header_event_with_cancellation(CancellationToken::never())
    }

    fn read_body_event(
        &mut self,
        maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        self.read_body_event_with_cancellation(maximum, CancellationToken::never())
    }

    fn stop_reading(&mut self, error: Option<HttpErrorCode>) {
        stop_reading(&self.shared, error);
    }

    fn get_stream_id(&self) -> Option<StreamId> {
        Some(self.id())
    }

    fn ingress_completion(&self) -> Option<IngressCompletion> {
        Some(self.shared.ingress_completion.observe())
    }

    fn set_read_timeout(&mut self, timeout: Duration) {
        self.set_read_timeout_value(timeout);
    }

    fn resident_body_read(&mut self, maximum: u32) -> Option<ResidentRead> {
        self.resident_read(ReadKind::Body, maximum)
    }

    fn resident_header_read(&mut self) -> Option<ResidentRead> {
        self.resident_read(ReadKind::Header, u32::MAX)
    }
}

impl Drop for HttpStreamSource {
    fn drop(&mut self) {
        if !self.shared.state.borrow().source_complete {
            stop_reading(&self.shared, None);
        }
    }
}

/// The producer side of a stream source. It holds a weak reference to the
/// source state and is owner-local.
#[derive(Clone)]
pub struct HttpStreamSourceProducer {
    shared: Weak<StreamShared>,
}

impl HttpStreamSourceProducer {
    /// Returns a producer without a source. Each operation behaves as it does once the source
    /// state has retired.
    pub fn detached() -> Self {
        Self {
            shared: Weak::new(),
        }
    }

    pub fn is_live(&self) -> bool {
        self.shared.strong_count() != 0
    }

    /// Whether the live source accepted EOM without an ingress error.
    ///
    /// Producer operations can accept input into sink mode after validation
    /// failed. Their success return alone does not establish this condition.
    pub fn ingress_eom_succeeded(&self) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        let state = shared.state.borrow();
        is_eom_seen(&state) && state.error.is_none()
    }

    /// Suppresses body-length validation, as
    /// [`HttpStreamSource::skip_content_length_validation`] does. Call it
    /// before delivering a final head whose body isn't length-framed.
    /// Returns false if the source state has retired.
    pub fn skip_content_length_validation(&self) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        shared.state.borrow_mut().should_validate_content_length = false;
        true
    }

    pub fn headers(&self, message: HttpMessage, eom: bool) -> bool {
        self.headers_impl(message, eom)
    }

    /// Takes ownership of an allocated header message without moving its contents.
    pub fn headers_boxed(&self, message: Box<HttpMessage>, eom: bool) -> bool {
        self.headers_impl(message, eom)
    }

    fn headers_impl<M>(&self, mut message: M, eom: bool) -> bool
    where
        M: std::borrow::BorrowMut<HttpMessage> + Into<Box<HttpMessage>>,
    {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        if !validate_headers(
            &shared,
            std::borrow::BorrowMut::borrow_mut(&mut message),
            eom,
        ) {
            return false;
        }
        let queued = {
            let mut state = shared.state.borrow_mut();
            if state.sink_mode {
                false
            } else {
                state.header_queue.push_back(QueuedHeader {
                    message: message.into(),
                    eom,
                });
                true
            }
        };
        if eom {
            record_ingress_eom(&shared);
        }
        if queued {
            shared.signal_event();
        }
        true
    }

    pub fn body(&self, mut body: BufQueue, padding: u16, eom: bool) -> FlowControlState {
        let Some(shared) = self.shared.upgrade() else {
            return FlowControlState::Error;
        };
        shared.assert_owner();
        let length = body.chain_length();
        let mut state = shared.state.borrow_mut();
        if !transit_ingress(&mut state, IngressEvent::Body, eom) {
            drop(state);
            reject_transition(&shared);
            return FlowControlState::Error;
        }
        if let Some((expected, observed)) = check_content_length(&mut state, eom, length) {
            drop(state);
            reject_content_length(&shared, expected, observed);
            state = shared.state.borrow_mut();
        }
        let strict = state.strict_flow_control;
        if !state.receive_window.reserve(length, padding, strict) {
            drop(state);
            reject_flow_control(&shared);
            return FlowControlState::Error;
        }
        let sink_mode = state.sink_mode;
        if !sink_mode {
            let segment_hint = state.body_segment_hint;
            if let Some(QueuedBody::Body {
                body: previous,
                eom: previous_eom,
            }) = state.body_queue.back_mut()
            {
                let combined_limit = previous
                    .chain_length()
                    .checked_add(length)
                    .expect("flow-control admission bounds the combined body length");
                previous
                    .set_limit(combined_limit)
                    .expect("the combined limit covers the previous body");
                previous
                    .append_with_growth_hint(&mut body, segment_hint)
                    .expect("the combined limit covers both bodies");
                *previous_eom = eom;
            } else {
                state.body_queue.push_back(QueuedBody::Body { body, eom });
            }
        }
        drop(state);

        shared.ingress_completion.add_body_bytes(length);
        if eom {
            record_ingress_eom(&shared);
        }
        if sink_mode {
            update_flow_control(&shared, length);
        } else {
            shared.signal_event();
        }

        // The callbacks and wakers above can re-enter the source and change the window.
        if shared.state.borrow().receive_window.size() > 0 {
            FlowControlState::Open
        } else {
            FlowControlState::Closed
        }
    }

    pub fn push_promise(
        &self,
        promise: HttpMessage,
        mut push_source: Box<dyn HttpSource>,
        eom: bool,
    ) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            push_source.stop_reading(None);
            return false;
        };
        shared.assert_owner();
        if !validate_transition(&shared, IngressEvent::Body, eom) {
            push_source.stop_reading(None);
            return false;
        }
        if shared.state.borrow().sink_mode {
            push_source.stop_reading(None);
            return false;
        }
        shared
            .state
            .borrow_mut()
            .body_queue
            .push_back(QueuedBody::PushPromise {
                push: HttpPushEvent::new(promise, Some(push_source)),
                eom,
            });
        if eom {
            record_ingress_eom(&shared);
        }
        shared.signal_event();
        true
    }

    pub fn trailers(&self, trailers: HttpHeaders) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        if !validate_transition(&shared, IngressEvent::Trailers, false) {
            return false;
        }
        validate_content_length(&shared, true, 0);
        let queued = {
            let mut state = shared.state.borrow_mut();
            if state.sink_mode {
                false
            } else {
                state.body_queue.push_back(QueuedBody::Trailers(trailers));
                true
            }
        };
        record_ingress_eom(&shared);
        if queued {
            shared.signal_event();
        }
        true
    }

    pub fn padding(&self, bytes: u16) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        if !validate_transition(&shared, IngressEvent::Body, false) {
            return false;
        }
        let queued = {
            let mut state = shared.state.borrow_mut();
            if state.sink_mode {
                false
            } else {
                state
                    .body_queue
                    .push_back(QueuedBody::Padding { bytes, eom: false });
                true
            }
        };
        if queued {
            shared.signal_event();
        }
        true
    }

    pub fn eom(&self) -> bool {
        self.eom_impl(None)
    }

    /// Accepts EOM as [`Self::eom`] does, with `completed_at` as the producer's completion
    /// time in place of a host clock read. `completed_at` must come from the host clock and
    /// must not precede the arrival of the EOM. A caller that completes several messages from
    /// one read can then share one clock read among them.
    pub fn eom_at(&self, completed_at: Instant) -> bool {
        self.eom_impl(Some(completed_at))
    }

    fn eom_impl(&self, completed_at: Option<Instant>) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        if !validate_transition(&shared, IngressEvent::Eom, false) {
            return false;
        }
        validate_content_length(&shared, true, 0);
        let mut signal = false;
        {
            let mut state = shared.state.borrow_mut();
            if state.sink_mode {
                drop(state);
                record_ingress_eom_at(&shared, completed_at);
                return true;
            }
            if let Some(body) = state.body_queue.back_mut() {
                body.set_eom();
            } else if let Some(header) = state.header_queue.back_mut() {
                header.eom = true;
            } else {
                state.body_queue.push_back(QueuedBody::Body {
                    body: BufQueue::new(0),
                    eom: true,
                });
                signal = true;
            }
        }
        record_ingress_eom_at(&shared, completed_at);
        if signal {
            shared.signal_event();
        }
        true
    }

    pub fn abort(&self, error: HttpErrorCode, details: impl AsRef<[u8]>) -> bool {
        self.abort_with_error(HttpError::new(error), details)
    }

    /// Aborts unfinished ingress with an owned error, preserving its typed cause.
    ///
    /// The first error wins. The diagnostic message has the same format as for
    /// `abort`, and a queued final header is attached exactly as for `abort`.
    pub fn abort_with_error(&self, error: HttpError, details: impl AsRef<[u8]>) -> bool {
        self.abort_owned(error, details.as_ref(), true)
    }

    /// Aborts as `abort_with_error` does, but discards queued events even when
    /// the source delivers ingress before an abort. Use it for an abort that the
    /// consumer requested.
    pub fn abort_discarding_queued(&self, error: HttpError, details: impl AsRef<[u8]>) -> bool {
        self.abort_owned(error, details.as_ref(), false)
    }

    fn abort_owned(&self, mut error: HttpError, details: &[u8], keep_queued: bool) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        if is_eom_seen(&shared.state.borrow()) {
            return false;
        }
        shared.state.borrow_mut().ingress_state = IngressState::ReceivingDone;
        let mut message =
            format!("HTTP source aborted err={}", get_error_string(error.code())).into_bytes();
        if !details.is_empty() {
            message.extend_from_slice(b", details=");
            message.extend_from_slice(details);
        }
        error.set_message(message);
        set_owned_error(&shared, error, true, keep_queued)
    }

    pub fn body_bytes_buffered(&self) -> Option<u32> {
        self.shared
            .upgrade()
            .map(|shared| shared.state.borrow().receive_window.window().outstanding())
    }

    pub fn stop_reading(&self, error: Option<HttpErrorCode>) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        stop_reading(&shared, error)
    }

    /// Sets the buffered-ingress level at which the producer pauses its input, and below
    /// which it resumes it.
    ///
    /// With a threshold, `bytes_processed` reports only a read that takes the buffered body
    /// bytes from at or above it to below it, with that read's amount and acknowledgement.
    /// Other reads are not reported, so a producer that sets one must not need per-read credit.
    /// `window_open` is unchanged. `None`, the default, reports every read. A threshold of
    /// zero does not report any read, because buffered ingress never falls below zero.
    /// Returns false if the source state has retired.
    pub fn set_resume_threshold(&self, threshold: Option<u32>) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        shared.state.borrow_mut().resume_threshold = threshold;
        true
    }

    /// Enables inline reads, for a producer driven by the source's exclusive
    /// reader. [`HttpResponseReader::try_read_header`] and
    /// [`HttpResponseReader::try_read_body`] can then take its events without
    /// waiting.
    ///
    /// Afterwards the producer rejects a nonzero read timeout, because a read
    /// that never waits cannot time out. `set_read_timeout` and
    /// `defer_read_timeout` with one return false without changing anything.
    ///
    /// Returns false without changing anything if the source has a read timeout
    /// or a deferred one, if a read or a suspend's resume wait is in progress, or
    /// if the source state has retired.
    pub fn enable_inline_reads(&self) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        if shared.has_read_timeout() || shared.deferred_read_timeout.get().is_some() {
            return false;
        }
        let mut state = shared.state.borrow_mut();
        if state.active_read.is_some() || state.suspend_wait_active {
            return false;
        }
        state.inline_reads = true;
        true
    }

    /// Sets the read timeout immediately. Returns false without changing anything
    /// if the source state has retired, or if the timeout is nonzero and inline
    /// reads are enabled.
    pub fn set_read_timeout(&self, timeout: Duration) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        if shared.refuses_read_timeout(timeout) {
            return false;
        }
        shared.set_read_timeout(timeout);
        true
    }

    /// Disables the current timeout until explicitly armed, using this update policy.
    ///
    /// Producer `set_read_timeout` remains immediate and bypasses this policy.
    /// Returns false if the source state has retired, or if the deferred
    /// timeout is nonzero and inline reads are enabled. Neither case changes
    /// anything.
    pub fn defer_read_timeout(&self, timeout: DeferredReadTimeout) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        if shared.refuses_read_timeout(timeout.duration()) {
            return false;
        }
        shared.deferred_read_timeout.set(Some(timeout));
        shared.set_read_timeout(Duration::ZERO);
        true
    }

    /// Applies the pending timeout once. Returns false if there is no pending timeout
    /// or the source state has retired.
    pub fn arm_read_timeout(&self) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        shared.assert_owner();
        let Some(timeout) = shared.deferred_read_timeout.take() else {
            return false;
        };
        shared.set_read_timeout(timeout.duration());
        true
    }
}

#[cfg(test)]
impl HttpStreamSourceProducer {
    /// Whether the live source has created its event baton.
    pub(crate) fn event_baton_created_for_test(&self) -> bool {
        self.shared
            .upgrade()
            .is_some_and(|shared| shared.event.get().is_some())
    }

    /// The size of the live source's shared state, and the size of each of its
    /// fields and of the fields of its state and callback slot.
    pub(crate) fn shared_layout_for_test(&self) -> (usize, Vec<(&'static str, usize)>) {
        use std::mem::size_of_val;

        let shared = self.shared.upgrade().expect("the source is live");
        let state = shared.state.borrow();
        let callback = shared.callback.borrow();
        let flags = [
            &state.sink_mode,
            &state.deliver_ingress_before_abort,
            &state.keeps_queued_events,
            &state.drain_on_drop,
            &state.draining,
            &state.source_complete,
            &state.strict_flow_control,
            &state.should_validate_content_length,
            &state.empty_content_length_is_zero,
            &state.can_suspend,
            &state.suspend_wait_active,
            &state.inline_reads,
        ]
        .into_iter()
        .map(size_of_val)
        .sum::<usize>();
        let fields = vec![
            ("owner_thread", size_of_val(&shared.owner_thread)),
            ("state", size_of_val(&shared.state)),
            ("state.id", size_of_val(&state.id)),
            ("state.error", size_of_val(&state.error)),
            ("state.header_queue", size_of_val(&state.header_queue)),
            ("state.body_queue", size_of_val(&state.body_queue)),
            ("state.receive_window", size_of_val(&state.receive_window)),
            (
                "state.expected_content_length",
                size_of_val(&state.expected_content_length),
            ),
            (
                "state.remaining_content_length",
                size_of_val(&state.remaining_content_length),
            ),
            ("state.ingress_state", size_of_val(&state.ingress_state)),
            ("state.read_state", size_of_val(&state.read_state)),
            ("state.active_read", size_of_val(&state.active_read)),
            ("state.next_read_id", size_of_val(&state.next_read_id)),
            (
                "state.body_segment_hint",
                size_of_val(&state.body_segment_hint),
            ),
            (
                "state.resume_threshold",
                size_of_val(&state.resume_threshold),
            ),
            ("state.flags (12 bools)", flags),
            ("callback", size_of_val(&shared.callback)),
            ("callback.callback", size_of_val(&callback.callback)),
            ("callback.pending", size_of_val(&callback.pending)),
            ("callback.dispatching", size_of_val(&callback.dispatching)),
            (
                "callback.resident_reads",
                size_of_val(&callback.resident_reads),
            ),
            ("host", size_of_val(&shared.host)),
            ("event", size_of_val(&shared.event)),
            ("direct_wait", size_of_val(&shared.direct_wait)),
            ("retimed_wait", size_of_val(&shared.retimed_wait)),
            ("resident_wait", size_of_val(&shared.resident_wait)),
            (
                "uninitialized_read_timeout",
                size_of_val(&shared.uninitialized_read_timeout),
            ),
            (
                "deferred_read_timeout",
                size_of_val(&shared.deferred_read_timeout),
            ),
            (
                "ingress_completion",
                size_of_val(&shared.ingress_completion),
            ),
        ];
        (size_of_val(&*shared), fields)
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ReadKind {
    Header,
    Body,
}

enum StreamReadOutput {
    Header(HttpHeaderEvent),
    Body(HttpBodyEvent),
}

enum StreamReadState {
    Unstarted {
        shared: Rc<StreamShared>,
        kind: ReadKind,
        maximum: u32,
        cancellation: CancellationToken,
    },
    Reading(StreamReadFuture),
    Done,
}

/// One lazy, owner-local header read that keeps its admitted state inline.
///
/// Construction and unpolled Drop do not reserve read admission. If polling
/// panics, admission is released even when the caller retains this future.
pub struct HttpStreamHeaderRead {
    phase: StreamReadState,
}

impl Future for HttpStreamHeaderRead {
    type Output = Result<HttpHeaderEvent, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().phase)
            .poll(context)
            .map(|result| {
                result.map(|output| match output {
                    StreamReadOutput::Header(event) => event,
                    StreamReadOutput::Body(_) => {
                        unreachable!("a header read returns a header event")
                    }
                })
            })
    }
}

/// One lazy, owner-local body read that keeps its admitted state inline.
///
/// Construction and unpolled Drop do not reserve read admission. If polling
/// panics, admission is released even when the caller retains this future.
pub struct HttpStreamBodyRead {
    phase: StreamReadState,
}

impl Future for HttpStreamBodyRead {
    type Output = Result<HttpBodyEvent, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().phase)
            .poll(context)
            .map(|result| {
                result.map(|output| match output {
                    StreamReadOutput::Body(event) => event,
                    StreamReadOutput::Header(_) => unreachable!("a body read returns a body event"),
                })
            })
    }
}

impl StreamReadState {
    fn poll_inner(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<StreamReadOutput, HttpError>> {
        if matches!(self, Self::Unstarted { .. }) {
            let Self::Unstarted {
                shared,
                kind,
                maximum,
                cancellation,
            } = std::mem::replace(self, Self::Done)
            else {
                unreachable!("an unstarted stream read retains its input");
            };
            *self = match begin_read(shared, kind, maximum, cancellation) {
                Ok(read) => Self::Reading(read),
                Err(error) => return Poll::Ready(Err(error)),
            };
        }
        let Self::Reading(read) = self else {
            panic!("a completed stream read cannot be polled again");
        };
        let Poll::Ready(result) = Pin::new(read).poll(context) else {
            return Poll::Pending;
        };
        let phase = std::mem::replace(self, Self::Done);
        drop(phase);
        Poll::Ready(result)
    }
}

struct StreamReadPollGuard<'a> {
    phase: &'a mut StreamReadState,
    armed: bool,
}

impl Drop for StreamReadPollGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let unwinding = std::thread::panicking();
            let phase = std::mem::replace(self.phase, StreamReadState::Done);
            let failure = catch_unwind(AssertUnwindSafe(|| drop(phase))).err();
            finish_retirement_panic(failure, unwinding);
        }
    }
}

impl Future for StreamReadState {
    type Output = Result<StreamReadOutput, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let mut guard = StreamReadPollGuard {
            phase: self.get_mut(),
            armed: true,
        };
        let result = guard.phase.poll_inner(context);
        guard.armed = false;
        result
    }
}

struct StreamReadFuture {
    shared: Rc<StreamShared>,
    read_id: u64,
    kind: ReadKind,
    maximum: u32,
    cancellation: CancellationToken,
    wait: Option<TimedWait>,
    completed: bool,
}

impl StreamReadFuture {
    fn operation(&mut self) -> ReadOperation<'_, GeneralRead<'_>> {
        ReadOperation {
            shared: &self.shared,
            role: GeneralRead {
                id: self.read_id,
                cancellation: &self.cancellation,
            },
            kind: self.kind,
            maximum: self.maximum,
            wait: &mut self.wait,
            completed: &mut self.completed,
        }
    }

    fn retire_inner(&mut self) -> Option<RetirementPanic> {
        self.operation().retire_inner()
    }
}

impl Future for StreamReadFuture {
    type Output = Result<StreamReadOutput, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().operation().poll(context)
    }
}

trait ReadRole {
    type Wait: OperationWait;

    fn finish(&self, shared: &Rc<StreamShared>, eom: bool);

    fn wait_token(&self) -> CancellationToken;

    /// Whether an empty body read may return `Suspend` instead of waiting.
    fn suspends(&self) -> bool;
}

struct GeneralRead<'a> {
    id: u64,
    cancellation: &'a CancellationToken,
}

impl ReadRole for GeneralRead<'_> {
    type Wait = Option<TimedWait>;

    fn finish(&self, shared: &Rc<StreamShared>, eom: bool) {
        finish_read(shared, self.id, eom);
    }

    fn wait_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    fn suspends(&self) -> bool {
        true
    }
}

/// An exclusive read whose wait has type `W`.
struct ExclusiveRead<W = ExclusiveWait> {
    suspend_free: bool,
    wait: PhantomData<W>,
}

impl<W: OperationWait> ReadRole for ExclusiveRead<W> {
    type Wait = W;

    fn finish(&self, shared: &Rc<StreamShared>, eom: bool) {
        finish_exclusive_read(shared, eom);
    }

    fn wait_token(&self) -> CancellationToken {
        CancellationToken::never()
    }

    fn suspends(&self) -> bool {
        !self.suspend_free
    }
}

/// The wait of one read operation on its source event.
trait OperationWait {
    fn is_waiting(&self) -> bool;

    /// Starts waiting on the reset event.
    fn start(&mut self, shared: &StreamShared, cancellation: CancellationToken);

    /// Polls the wait. After it returns `Ready`, `is_waiting` returns false.
    fn poll(&mut self, shared: &StreamShared, context: &mut Context<'_>) -> Poll<WaitStatus>;

    /// Ends an unfinished wait without reading the event status.
    fn release(&mut self, shared: &StreamShared);
}

impl OperationWait for Option<TimedWait> {
    #[inline]
    fn is_waiting(&self) -> bool {
        self.is_some()
    }

    #[inline]
    fn start(&mut self, shared: &StreamShared, cancellation: CancellationToken) {
        self.get_or_insert_with(|| shared.wait_event(cancellation));
    }

    #[inline]
    fn poll(&mut self, _shared: &StreamShared, context: &mut Context<'_>) -> Poll<WaitStatus> {
        let wait = self
            .as_mut()
            .expect("a waiting read retains its timed wait");
        let Poll::Ready(status) = Pin::new(wait).poll(context) else {
            return Poll::Pending;
        };
        self.take();
        Poll::Ready(status)
    }

    #[inline]
    fn release(&mut self, _shared: &StreamShared) {
        if self.is_some() {
            *self = None;
        }
    }
}

/// An exclusive read's wait. It takes no cancellation, so while the source has
/// no read timeout it is a `DirectWait` instead of a `TimedWait`, which `T`
/// holds inline or boxed.
enum ExclusiveWait<T = TimedWait> {
    Idle,
    Direct,
    Timed(T),
}

impl<T> OperationWait for ExclusiveWait<T>
where
    T: From<TimedWait> + BorrowMut<TimedWait>,
{
    #[inline]
    fn is_waiting(&self) -> bool {
        !matches!(self, Self::Idle)
    }

    fn start(&mut self, shared: &StreamShared, cancellation: CancellationToken) {
        debug_assert!(!cancellation.can_be_cancelled());
        *self = if shared.has_read_timeout() {
            Self::Timed(T::from(shared.wait_event(cancellation)))
        } else {
            Self::Direct
        };
    }

    #[inline]
    fn poll(&mut self, shared: &StreamShared, context: &mut Context<'_>) -> Poll<WaitStatus> {
        if matches!(self, Self::Direct) && shared.retimed_wait.borrow().is_some() {
            self.adopt_retimed_wait(shared);
        }
        let status = match self {
            Self::Idle => unreachable!("only a waiting read polls its wait"),
            Self::Direct => {
                let mut direct = shared.direct_wait.borrow_mut();
                match direct.as_mut() {
                    Some(DirectWait { waker: None }) => *direct = None,
                    Some(DirectWait { waker: Some(waker) }) => {
                        if !waker.will_wake(context.waker()) {
                            *waker = context.waker().clone();
                        }
                        return Poll::Pending;
                    }
                    None => {
                        *direct = Some(DirectWait {
                            waker: Some(context.waker().clone()),
                        });
                        return Poll::Pending;
                    }
                }
                WaitStatus::Signalled
            }
            Self::Timed(wait) => {
                let wait: &mut TimedWait = wait.borrow_mut();
                let Poll::Ready(status) = Pin::new(wait).poll(context) else {
                    return Poll::Pending;
                };
                status
            }
        };
        *self = Self::Idle;
        Poll::Ready(status)
    }

    #[inline]
    fn release(&mut self, shared: &StreamShared) {
        if !matches!(self, Self::Idle) {
            self.release_waiting(shared);
        }
    }
}

impl<T: From<TimedWait>> ExclusiveWait<T> {
    fn release_waiting(&mut self, shared: &StreamShared) {
        if matches!(std::mem::replace(self, Self::Idle), Self::Direct) {
            let direct = shared.direct_wait.take();
            drop(shared.retimed_wait.take());
            drop(direct);
        }
    }

    #[cold]
    #[inline(never)]
    fn adopt_retimed_wait(&mut self, shared: &StreamShared) {
        if let Some(wait) = shared.retimed_wait.take().and_then(|mut slot| slot.take()) {
            *self = Self::Timed(T::from(wait));
        }
    }
}

struct ReadOperation<'a, R: ReadRole> {
    shared: &'a Rc<StreamShared>,
    role: R,
    kind: ReadKind,
    maximum: u32,
    wait: &'a mut R::Wait,
    completed: &'a mut bool,
}

impl<R: ReadRole> ReadOperation<'_, R> {
    fn finish(&self, eom: bool) {
        self.role.finish(self.shared, eom);
    }

    fn try_ready(&mut self) -> Option<Result<StreamReadOutput, HttpError>> {
        // An existing wait's cancellation or timeout must be consumed first.
        if let Some(result) = take_ready_event(self.shared, self.kind, self.maximum) {
            self.wait.release(self.shared);
            *self.completed = true;
            let eom = result.as_ref().ok().is_some_and(|event| match event {
                StreamReadOutput::Header(event) => event.eom(),
                StreamReadOutput::Body(event) => event.eom(),
            });
            self.finish(eom);
            return Some(result);
        }

        if matches!(self.kind, ReadKind::Body) && self.role.suspends() {
            let suspend = {
                let mut state = self.shared.state.borrow_mut();
                if state.can_suspend {
                    state.can_suspend = false;
                    true
                } else {
                    false
                }
            };
            if suspend {
                self.shared.reset_event();
                self.shared.state.borrow_mut().suspend_wait_active = true;
                *self.completed = true;
                self.finish(false);
                let resume = SuspendResumeFuture {
                    shared: Rc::clone(self.shared),
                    wait: Some(self.shared.wait_event(self.role.wait_token())),
                    completed: false,
                };
                return Some(Ok(StreamReadOutput::Body(HttpBodyEvent::suspend(
                    Box::pin(resume),
                ))));
            }
        }

        None
    }

    #[inline]
    fn poll(&mut self, context: &mut Context<'_>) -> Poll<Result<StreamReadOutput, HttpError>> {
        self.shared.assert_owner();
        loop {
            if self.wait.is_waiting() {
                let Poll::Ready(status) = self.wait.poll(self.shared, context) else {
                    return Poll::Pending;
                };
                apply_wait_status(self.shared, status);
                if matches!(self.kind, ReadKind::Body) {
                    self.shared.state.borrow_mut().can_suspend = true;
                }
                continue;
            }

            if let Some(result) = self.try_ready() {
                return Poll::Ready(result);
            }

            if !self.wait.is_waiting() {
                self.shared.reset_event();
                self.wait.start(self.shared, self.role.wait_token());
            }
        }
    }

    fn retire_inner(&mut self) -> Option<RetirementPanic> {
        if *self.completed {
            return None;
        }
        *self.completed = true;
        let mut first = catch_unwind(AssertUnwindSafe(|| self.wait.release(self.shared))).err();
        retain_retirement_panic(
            &mut first,
            catch_unwind(AssertUnwindSafe(|| {
                apply_wait_status(self.shared, self.shared.event_status());
            }))
            .err(),
        );
        retain_retirement_panic(
            &mut first,
            catch_unwind(AssertUnwindSafe(|| self.finish(false))).err(),
        );
        first
    }
}

impl Drop for StreamReadFuture {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let unwinding = std::thread::panicking();
        let first = self.retire_inner();
        finish_retirement_panic(first, unwinding);
    }
}

/// Keeps `ResidentRead` out of the crate's public paths, so that only this
/// crate's sources make one.
mod resident {
    use std::rc::Rc;

    use super::ReadKind;
    use super::ResidentPhase;
    use super::StreamShared;

    /// A holder read of a stream source that a `new_shared` constructor built.
    /// It is the source's read future without the box: it keeps its wait in the
    /// source's state, admits the read on its first poll, holds the state until
    /// the read completes, and retires an unfinished read when dropped.
    pub struct ResidentRead {
        /// `None` once the read completed or failed to start.
        pub(super) shared: Option<Rc<StreamShared>>,
        pub(super) kind: ReadKind,
        pub(super) maximum: u32,
        pub(super) phase: ResidentPhase,
    }
}

pub(crate) use resident::ResidentRead;

/// How a resident read stands between its polls.
#[derive(Clone, Copy, Eq, PartialEq)]
enum ResidentPhase {
    /// Not polled, so not admitted, as an unpolled read future.
    Unstarted,
    /// Admitted and waiting on the source's direct wait.
    Direct,
    /// Admitted and waiting on the `TimedWait` in `StreamShared::resident_wait`.
    Timed,
}

impl ResidentRead {
    fn new(shared: Rc<StreamShared>, kind: ReadKind, maximum: u32) -> Self {
        Self {
            shared: Some(shared),
            kind,
            maximum,
            phase: ResidentPhase::Unstarted,
        }
    }

    pub(crate) fn poll_header(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        self.poll(context).map(|result| {
            result.map(|output| match output {
                StreamReadOutput::Header(event) => event,
                StreamReadOutput::Body(_) => unreachable!("a header read returns a header event"),
            })
        })
    }

    pub(crate) fn poll_body(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        self.poll(context).map(|result| {
            result.map(|output| match output {
                StreamReadOutput::Body(event) => event,
                StreamReadOutput::Header(_) => unreachable!("a body read returns a body event"),
            })
        })
    }

    fn poll(&mut self, context: &mut Context<'_>) -> Poll<Result<StreamReadOutput, HttpError>> {
        let shared = self
            .shared
            .as_ref()
            .expect("a completed resident read cannot be polled again");
        shared.assert_owner();
        let wait = match self.phase {
            ResidentPhase::Unstarted => {
                if let Err(error) = admit_resident_read(shared, self.kind, self.maximum) {
                    self.shared = None;
                    return Poll::Ready(Err(error));
                }
                ExclusiveWait::Idle
            }
            ResidentPhase::Direct => resident_direct_wait(shared),
            ResidentPhase::Timed => ExclusiveWait::Timed(take_resident_wait(shared)),
        };
        let mut guard = ResidentPollGuard {
            read: self,
            wait,
            completed: false,
            armed: true,
        };
        let result = guard.operation().poll(context);
        guard.armed = false;
        let wait = std::mem::replace(&mut guard.wait, ExclusiveWait::Idle);
        let read = &mut *guard.read;
        if result.is_ready() {
            drop(read.shared.take());
            return result;
        }
        read.phase = match wait {
            ExclusiveWait::Direct => ResidentPhase::Direct,
            ExclusiveWait::Timed(wait) => {
                let shared = read
                    .shared
                    .as_ref()
                    .expect("a waiting read holds the state");
                store_resident_wait(shared, wait);
                ResidentPhase::Timed
            }
            ExclusiveWait::Idle => unreachable!("a pending read waits"),
        };
        Poll::Pending
    }
}

impl Drop for ResidentRead {
    fn drop(&mut self) {
        let Some(shared) = self.shared.take() else {
            return;
        };
        let mut wait = match self.phase {
            ResidentPhase::Unstarted => return,
            ResidentPhase::Direct => ExclusiveWait::Direct,
            ResidentPhase::Timed => ExclusiveWait::Timed(take_resident_wait(&shared)),
        };
        let unwinding = std::thread::panicking();
        let mut first = ReadOperation {
            shared: &shared,
            role: ExclusiveRead {
                suspend_free: false,
                wait: PhantomData,
            },
            kind: self.kind,
            maximum: self.maximum,
            wait: &mut wait,
            completed: &mut false,
        }
        .retire_inner();
        retain_retirement_panic(
            &mut first,
            catch_unwind(AssertUnwindSafe(|| drop(shared))).err(),
        );
        finish_retirement_panic(first, unwinding);
    }
}

/// Retires a resident read whose poll unwinds, as dropping its read future
/// would, and releases the source state.
struct ResidentPollGuard<'a> {
    read: &'a mut ResidentRead,
    wait: ExclusiveWait,
    completed: bool,
    armed: bool,
}

impl ResidentPollGuard<'_> {
    fn operation(&mut self) -> ReadOperation<'_, ExclusiveRead> {
        ReadOperation {
            shared: self
                .read
                .shared
                .as_ref()
                .expect("a polled resident read holds the state"),
            role: ExclusiveRead {
                suspend_free: false,
                wait: PhantomData,
            },
            kind: self.read.kind,
            maximum: self.read.maximum,
            wait: &mut self.wait,
            completed: &mut self.completed,
        }
    }
}

impl Drop for ResidentPollGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let unwinding = std::thread::panicking();
        let mut first = self.operation().retire_inner();
        let shared = self.read.shared.take();
        retain_retirement_panic(
            &mut first,
            catch_unwind(AssertUnwindSafe(|| drop(shared))).err(),
        );
        finish_retirement_panic(first, unwinding);
    }
}

/// Admits a resident read as an exclusive read, as a read future's first poll
/// admits its read.
fn admit_resident_read(
    shared: &Rc<StreamShared>,
    kind: ReadKind,
    maximum: u32,
) -> Result<(), HttpError> {
    validate_read(shared, kind, maximum)?;
    let mut state = shared.state.borrow_mut();
    if state.active_read.is_some() || state.suspend_wait_active {
        return Err(read_already_active());
    }
    state.next_read_id = state.next_read_id.wrapping_add(1);
    state.active_read = Some(ReadActivity::Exclusive);
    Ok(())
}

/// Takes a waiting resident read's `TimedWait` out of its box, which stays for
/// the next wait.
fn take_resident_wait(shared: &StreamShared) -> TimedWait {
    let mut slot = shared.resident_wait.take();
    let wait = slot
        .as_mut()
        .and_then(|wait| wait.take())
        .expect("a timed resident read keeps its wait");
    shared.resident_wait.set(slot);
    wait
}

/// A resident read's direct wait, or the `TimedWait` that a read timeout set
/// during it moved the wait to. That wait's box stays for the next wait.
fn resident_direct_wait(shared: &StreamShared) -> ExclusiveWait {
    let Some(mut slot) = shared.retimed_wait.take() else {
        return ExclusiveWait::Direct;
    };
    let wait = slot.take().expect("a retimed wait is stored");
    shared.resident_wait.set(Some(slot));
    ExclusiveWait::Timed(wait)
}

fn store_resident_wait(shared: &StreamShared, wait: TimedWait) {
    let mut slot = shared.resident_wait.take();
    match &mut slot {
        Some(stored) => **stored = Some(wait),
        None => slot = Some(Box::new(Some(wait))),
    }
    shared.resident_wait.set(slot);
}

enum IngressReceiverSource {
    Owned(HttpStreamSourceOwner),
    Retiring(Rc<StreamShared>),
    Empty,
}

impl IngressReceiverSource {
    fn shared(&self) -> Option<&Rc<StreamShared>> {
        match self {
            Self::Owned(owner) => owner.source().map(|source| &source.shared),
            Self::Retiring(shared) => Some(shared),
            Self::Empty => None,
        }
    }
}

enum IngressReadPhase {
    Idle,
    Reading {
        maximum: u32,
        wait: Option<TimedWait>,
    },
    Suspended(TimedWait),
    ResumeReady(ResumeStatus),
}

pub(crate) struct IngressBodyReceiver {
    source: IngressReceiverSource,
    phase: IngressReadPhase,
}

impl IngressBodyReceiver {
    pub(crate) fn poll_resume(&mut self, context: &mut Context<'_>) -> Poll<Option<ResumeStatus>> {
        if let IngressReadPhase::ResumeReady(_) = self.phase {
            let IngressReadPhase::ResumeReady(status) =
                std::mem::replace(&mut self.phase, IngressReadPhase::Idle)
            else {
                unreachable!("the completed resume status is retained");
            };
            return Poll::Ready(Some(status));
        }
        let IngressReadPhase::Suspended(wait) = &mut self.phase else {
            return Poll::Ready(None);
        };
        let Poll::Ready(status) = Pin::new(wait).poll(context) else {
            return Poll::Pending;
        };
        self.drop_pending_read();
        Poll::Ready(Some(match status {
            WaitStatus::NotReady => ResumeStatus::NotReady,
            WaitStatus::Signalled => ResumeStatus::Signalled,
            WaitStatus::TimedOut => ResumeStatus::TimedOut,
            WaitStatus::Cancelled => ResumeStatus::Cancelled,
        }))
    }

    pub(crate) fn poll_body(
        &mut self,
        context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        let Some(shared) = self.source.shared() else {
            return Poll::Ready(Err(source_not_readable()));
        };
        shared.assert_owner();
        if matches!(self.phase, IngressReadPhase::Idle) {
            if let Err(error) = validate_read(shared, ReadKind::Body, maximum) {
                self.retire_rejected_read();
                return Poll::Ready(Err(error));
            }
            shared.state.borrow_mut().active_read = Some(ReadActivity::Exclusive);
            self.phase = IngressReadPhase::Reading {
                maximum,
                wait: None,
            };
        }
        loop {
            let IngressReadPhase::Reading { maximum, wait } = &mut self.phase else {
                return Poll::Pending;
            };
            if let Some(pending) = wait {
                let Poll::Ready(status) = Pin::new(pending).poll(context) else {
                    return Poll::Pending;
                };
                drop(wait.take());
                apply_wait_status(shared, status);
                shared.state.borrow_mut().can_suspend = true;
                continue;
            }
            if let Some(result) = take_ready_event(shared, ReadKind::Body, *maximum) {
                self.phase = IngressReadPhase::Idle;
                let result = result.map(|event| match event {
                    StreamReadOutput::Body(event) => event,
                    StreamReadOutput::Header(_) => {
                        unreachable!("a body receiver reads body events")
                    }
                });
                finish_exclusive_read(shared, result.as_ref().is_ok_and(HttpBodyEvent::eom));
                if result.as_ref().map_or(true, HttpBodyEvent::eom)
                    && let IngressReceiverSource::Owned(owner) = &mut self.source
                {
                    owner.retire_terminal();
                }
                return Poll::Ready(result);
            }
            shared.reset_event();
            let suspend = shared.state.borrow().can_suspend;
            if suspend {
                {
                    let mut state = shared.state.borrow_mut();
                    state.can_suspend = false;
                    state.suspend_wait_active = true;
                }
                self.phase =
                    IngressReadPhase::Suspended(shared.wait_event(CancellationToken::never()));
                finish_exclusive_read(shared, false);
                // The first wait poll must register before returning Pending. A
                // synchronous completion still crosses the owner's resume checkpoint.
                if let Poll::Ready(Some(status)) = self.poll_resume(context) {
                    self.phase = IngressReadPhase::ResumeReady(status);
                    context.waker().wake_by_ref();
                }
                return Poll::Pending;
            }
            *wait = Some(shared.wait_event(CancellationToken::never()));
        }
    }

    #[cold]
    #[inline(never)]
    fn retire_rejected_read(&mut self) {
        if let IngressReceiverSource::Owned(owner) = &mut self.source {
            owner.retire_terminal();
        }
    }

    pub(crate) fn prepare_stop(&mut self) -> Option<HttpStreamSourceOwner> {
        let source = std::mem::replace(&mut self.source, IngressReceiverSource::Empty);
        let IngressReceiverSource::Owned(owner) = source else {
            self.source = source;
            return None;
        };
        if matches!(
            self.phase,
            IngressReadPhase::Reading { .. } | IngressReadPhase::Suspended(_)
        ) && let Some(source) = owner.source()
        {
            // Source retirement precedes operation retirement. Only this cold
            // handoff needs a separate owner for an outstanding read or resume.
            self.source = IngressReceiverSource::Retiring(Rc::clone(&source.shared));
        }
        Some(owner)
    }

    pub(crate) fn drop_pending_read(&mut self) {
        if matches!(self.phase, IngressReadPhase::Idle)
            && !matches!(self.source, IngressReceiverSource::Retiring(_))
        {
            return;
        }
        let unwinding = std::thread::panicking();
        let phase = std::mem::replace(&mut self.phase, IngressReadPhase::Idle);
        let mut first = None;
        match phase {
            IngressReadPhase::Reading { wait, .. } => {
                first = catch_unwind(AssertUnwindSafe(|| drop(wait))).err();
                if let Some(shared) = self.source.shared() {
                    retain_retirement_panic(
                        &mut first,
                        catch_unwind(AssertUnwindSafe(|| {
                            apply_wait_status(shared, shared.event_status());
                        }))
                        .err(),
                    );
                    retain_retirement_panic(
                        &mut first,
                        catch_unwind(AssertUnwindSafe(|| {
                            finish_exclusive_read(shared, false);
                        }))
                        .err(),
                    );
                }
            }
            IngressReadPhase::Suspended(wait) => {
                first = catch_unwind(AssertUnwindSafe(|| drop(wait))).err();
                if let Some(shared) = self.source.shared() {
                    shared.state.borrow_mut().suspend_wait_active = false;
                }
            }
            IngressReadPhase::Idle | IngressReadPhase::ResumeReady(_) => {}
        }
        if matches!(self.source, IngressReceiverSource::Retiring(_)) {
            let source = std::mem::replace(&mut self.source, IngressReceiverSource::Empty);
            retain_retirement_panic(
                &mut first,
                catch_unwind(AssertUnwindSafe(|| drop(source))).err(),
            );
        }
        finish_retirement_panic(first, unwinding);
    }
}

impl Drop for IngressBodyReceiver {
    fn drop(&mut self) {
        self.drop_pending_read();
    }
}

fn finish_exclusive_read(shared: &Rc<StreamShared>, eom_return: bool) {
    shared.state.borrow_mut().active_read = None;
    maybe_complete(shared, eom_return);
}

struct SuspendResumeFuture {
    shared: Rc<StreamShared>,
    wait: Option<TimedWait>,
    completed: bool,
}

impl Future for SuspendResumeFuture {
    type Output = ResumeStatus;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        assert!(
            !self.completed,
            "a completed resume wait cannot be polled again"
        );
        let wait = self
            .wait
            .as_mut()
            .expect("an incomplete resume wait retains its timed wait");
        let Poll::Ready(status) = Pin::new(wait).poll(context) else {
            return Poll::Pending;
        };
        self.wait.take();
        self.shared.state.borrow_mut().suspend_wait_active = false;
        self.completed = true;
        let status = match status {
            WaitStatus::NotReady => ResumeStatus::NotReady,
            WaitStatus::Signalled => ResumeStatus::Signalled,
            WaitStatus::TimedOut => ResumeStatus::TimedOut,
            WaitStatus::Cancelled => ResumeStatus::Cancelled,
        };
        Poll::Ready(status)
    }
}

impl Drop for SuspendResumeFuture {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.wait.take();
        self.shared.state.borrow_mut().suspend_wait_active = false;
    }
}

fn apply_wait_status(shared: &Rc<StreamShared>, status: WaitStatus) {
    match status {
        WaitStatus::TimedOut => {
            let timeout = shared.read_timeout();
            let message = format!("Read timeout after {}", timeout.as_millis());
            set_error(
                shared,
                HttpErrorCode::READ_TIMEOUT,
                message.as_bytes(),
                false,
            );
        }
        WaitStatus::Cancelled => {
            set_error(
                shared,
                HttpErrorCode::CORO_CANCELLED,
                b"Read cancelled",
                false,
            );
        }
        WaitStatus::NotReady | WaitStatus::Signalled => {}
    }
}

fn validate_read(shared: &Rc<StreamShared>, kind: ReadKind, maximum: u32) -> Result<(), HttpError> {
    let stopped = {
        let state = shared.state.borrow();
        state.draining && state.error.is_none()
    };
    if stopped {
        return Err(stopped_reading());
    }
    let invalid_kind = {
        let state = shared.state.borrow();
        match kind {
            ReadKind::Header => state.read_state != ReadState::HeaderEvents,
            ReadKind::Body => state.read_state != ReadState::BodyEvents || maximum == 0,
        }
    };
    if invalid_kind {
        reject_read_kind(shared, kind, maximum);
    }

    Ok(())
}

#[cold]
#[inline(never)]
fn reject_read_kind(shared: &Rc<StreamShared>, kind: ReadKind, maximum: u32) {
    let message: &[u8] = match kind {
        ReadKind::Header => b"readHeaderEvent called after final headers read",
        ReadKind::Body if maximum == 0 => b"readBodyEvent called with a zero maximum",
        ReadKind::Body => b"readBodyEvent called before final headers read",
    };
    set_error(
        shared,
        HttpErrorCode::INVALID_STATE_TRANSITION,
        message,
        false,
    );
}

#[cold]
#[inline(never)]
fn stopped_reading() -> HttpError {
    HttpError::with_message(HttpErrorCode::NO_ERROR, b"Stopped reading")
}

#[cold]
#[inline(never)]
pub(crate) fn source_not_readable() -> HttpError {
    HttpError::with_message(HttpErrorCode::DROPPED, b"HTTP source is no longer readable")
}

#[cold]
#[inline(never)]
fn response_read_not_armed() -> HttpError {
    HttpError::with_message(HttpErrorCode::DROPPED, b"response read is not armed")
}

#[cold]
#[inline(never)]
fn inline_read_requires_an_idle_reader() -> HttpError {
    HttpError::with_message(
        HttpErrorCode::INVALID_STATE_TRANSITION,
        b"inline response read requires an idle reader and its matching source owner",
    )
}

#[cold]
#[inline(never)]
fn inline_reads_not_enabled() -> HttpError {
    HttpError::with_message(
        HttpErrorCode::INVALID_STATE_TRANSITION,
        b"inline response reads require a producer that enabled them",
    )
}

#[cold]
#[inline(never)]
fn read_already_active() -> HttpError {
    HttpError::with_message(
        HttpErrorCode::INVALID_STATE_TRANSITION,
        b"HTTP stream source already has an active read or resume wait",
    )
}

fn begin_read(
    shared: Rc<StreamShared>,
    kind: ReadKind,
    maximum: u32,
    cancellation: CancellationToken,
) -> Result<StreamReadFuture, HttpError> {
    validate_read(&shared, kind, maximum)?;

    let read_id = {
        let mut state = shared.state.borrow_mut();
        if state.active_read.is_some() || state.suspend_wait_active {
            return Err(read_already_active());
        }
        let id = state.next_read_id;
        state.next_read_id = state.next_read_id.wrapping_add(1);
        state.active_read = Some(ReadActivity::General(id));
        id
    };
    Ok(StreamReadFuture {
        shared,
        read_id,
        kind,
        maximum,
        cancellation,
        wait: None,
        completed: false,
    })
}

fn take_ready_event(
    shared: &Rc<StreamShared>,
    kind: ReadKind,
    maximum: u32,
) -> Option<Result<StreamReadOutput, HttpError>> {
    let mut flow_length = 0;
    let result = {
        let mut state = shared.state.borrow_mut();
        if state.draining || (state.error.is_some() && !kept_event_ready(&state, kind, maximum)) {
            return Some(Err(unreadable(&state)));
        }
        match kind {
            ReadKind::Header => {
                let header = state.header_queue.pop_front()?;
                let mut event =
                    match HttpHeaderEvent::from_boxed_headers(header.message, header.eom) {
                        Ok(event) => event,
                        Err(error) => return Some(Err(header_event_failed(error))),
                    };
                if event.is_final().unwrap_or(false) {
                    state.read_state = ReadState::BodyEvents;
                }
                Ok(StreamReadOutput::Header(event))
            }
            ReadKind::Body => {
                let mut queued = state.body_queue.pop_front()?;
                if let QueuedBody::Body { body, eom } = &mut queued {
                    let length = body.chain_length();
                    if length > maximum as usize {
                        let prefix = body.split_at_most(maximum as usize);
                        let remainder = std::mem::replace(body, prefix);
                        let original_eom = std::mem::replace(eom, false);
                        state.body_queue.push_front(QueuedBody::Body {
                            body: remainder,
                            eom: original_eom,
                        });
                        flow_length = maximum as usize;
                    } else if length != 0 {
                        flow_length = length;
                    }
                    state.body_segment_hint =
                        state.body_segment_hint.max(body.segment_growth_hint());
                }
                Ok(StreamReadOutput::Body(queued.into_event()))
            }
        }
    };
    if flow_length != 0 {
        update_flow_control(shared, flow_length);
    }
    Some(result)
}

/// Reads the empty terminal body event that EOM queues for a header-only message,
/// completing the source as a body read of that event does, and returns true.
/// Returns false without a change unless that event is the only one queued and
/// such a read would start and return it at once.
fn take_terminal_empty_body(shared: &Rc<StreamShared>) -> bool {
    shared.assert_owner();
    let taken = {
        let mut state = shared.state.borrow_mut();
        let state = &mut *state;
        if state.draining
            || state.error.is_some()
            || state.read_state != ReadState::BodyEvents
            || state.active_read.is_some()
            || state.suspend_wait_active
        {
            return false;
        }
        let IngressQueue::Inline(slot) = &mut state.body_queue else {
            return false;
        };
        match slot {
            Some(QueuedBody::Body { body, eom: true }) if body.is_empty() => {
                state.body_segment_hint = state.body_segment_hint.max(body.segment_growth_hint());
            }
            _ => return false,
        }
        state.next_read_id = state.next_read_id.wrapping_add(1);
        slot.take()
    };
    maybe_complete(shared, true);
    drop(taken);
    true
}

/// Whether a queued event kept by an ingress abort is the next one for a valid
/// read of `kind`. That is a header while headers are read, and a body event
/// after that.
fn kept_event_ready(state: &StreamState, kind: ReadKind, maximum: u32) -> bool {
    if !state.keeps_queued_events {
        return false;
    }
    match kind {
        ReadKind::Header => {
            state.read_state == ReadState::HeaderEvents && !state.header_queue.is_empty()
        }
        ReadKind::Body => {
            state.read_state == ReadState::BodyEvents
                && maximum != 0
                && !state.body_queue.is_empty()
        }
    }
}

#[cold]
#[inline(never)]
fn unreadable(state: &StreamState) -> HttpError {
    match &state.error {
        Some(error) => error.error.clone(),
        None => stopped_reading(),
    }
}

#[cold]
#[inline(never)]
fn header_event_failed(error: HeaderEventError) -> HttpError {
    HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, error.to_string().as_bytes())
}

fn finish_read(shared: &Rc<StreamShared>, read_id: u64, eom_return: bool) {
    {
        let mut state = shared.state.borrow_mut();
        if state.active_read == Some(ReadActivity::General(read_id)) {
            state.active_read = None;
        }
    }
    maybe_complete(shared, eom_return);
}

fn validate_headers(shared: &Rc<StreamShared>, message: &mut HttpMessage, eom: bool) -> bool {
    let final_headers = match message.is_final() {
        Ok(final_headers) => final_headers,
        Err(error) => {
            set_error(
                shared,
                HttpErrorCode::INVALID_STATE_TRANSITION,
                error.to_string().as_bytes(),
                false,
            );
            return false;
        }
    };
    let event = if final_headers {
        IngressEvent::FinalHeaders
    } else {
        IngressEvent::NonFinalHeaders
    };
    if !validate_transition(shared, event, eom) {
        return false;
    }

    if message.is_response() && message.status_code().ok() == Some(304) {
        shared.state.borrow_mut().should_validate_content_length = false;
    }
    if final_headers && shared.state.borrow().should_validate_content_length {
        let headers = message.headers();
        let content_length = headers.get_single_or_empty(HttpHeaderCode::ContentLength);
        let empty_is_zero = shared.state.borrow().empty_content_length_is_zero
            && content_length.is_empty()
            && headers.number_of_values(HttpHeaderCode::ContentLength) == 1;
        let content_length = if empty_is_zero {
            Some(0)
        } else {
            parse_content_length(content_length)
        };
        if let Some(content_length) = content_length {
            {
                let mut state = shared.state.borrow_mut();
                state.expected_content_length = content_length;
                state.remaining_content_length = content_length;
            }
            validate_content_length(shared, eom, 0);
        } else {
            shared.state.borrow_mut().should_validate_content_length = false;
        }
    }
    true
}

fn parse_content_length(value: &[u8]) -> Option<u64> {
    let mut start = 0;
    while start < value.len() && is_c_whitespace(value[start]) {
        start += 1;
    }
    let mut end = value.len();
    while end > start && is_c_whitespace(value[end - 1]) {
        end -= 1;
    }
    let value = &value[start..end];
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(value).ok()?.parse().ok()
}

const fn is_c_whitespace(byte: u8) -> bool {
    byte == b' ' || (byte >= b'\t' && byte <= b'\r')
}

fn validate_transition(shared: &Rc<StreamShared>, event: IngressEvent, eom: bool) -> bool {
    let valid = transit_ingress(&mut shared.state.borrow_mut(), event, eom);
    if !valid {
        reject_transition(shared);
    }
    valid
}

fn transit_ingress(state: &mut StreamState, event: IngressEvent, eom: bool) -> bool {
    let first = HttpTransactionIngressStateMachine::transit(&mut state.ingress_state, event);
    first
        && (!eom
            || HttpTransactionIngressStateMachine::transit(
                &mut state.ingress_state,
                IngressEvent::Eom,
            ))
}

#[cold]
#[inline(never)]
fn reject_flow_control(shared: &Rc<StreamShared>) {
    set_error(
        shared,
        HttpErrorCode::FLOW_CONTROL_ERROR,
        b"Sender exceeded flow control",
        false,
    );
}

#[cold]
#[inline(never)]
fn reject_transition(shared: &Rc<StreamShared>) {
    set_error(
        shared,
        HttpErrorCode::INVALID_STATE_TRANSITION,
        b"Invalid ingress state transition",
        false,
    );
}

fn validate_content_length(shared: &Rc<StreamShared>, eom: bool, added_body_length: usize) {
    let mismatch = check_content_length(&mut shared.state.borrow_mut(), eom, added_body_length);
    if let Some((expected, observed)) = mismatch {
        reject_content_length(shared, expected, observed);
    }
}

/// Counts `added_body_length` against the declared Content-Length. A mismatch
/// ends the check and returns the expected and observed lengths.
fn check_content_length(
    state: &mut StreamState,
    eom: bool,
    added_body_length: usize,
) -> Option<(u64, u64)> {
    if !state.should_validate_content_length {
        return None;
    }
    let added = u64::try_from(added_body_length).unwrap_or(u64::MAX);
    let observed = if added > state.remaining_content_length {
        Some(
            state
                .expected_content_length
                .saturating_add(added - state.remaining_content_length),
        )
    } else {
        state.remaining_content_length -= added;
        if eom && state.remaining_content_length > 0 {
            Some(state.expected_content_length - state.remaining_content_length)
        } else {
            None
        }
    };
    if observed.is_some() {
        state.remaining_content_length = 0;
        state.should_validate_content_length = false;
    }
    observed.map(|observed| (state.expected_content_length, observed))
}

#[cold]
#[inline(never)]
fn reject_content_length(shared: &Rc<StreamShared>, expected: u64, observed: u64) {
    let message = format!(
        "Content-Length/body mismatch on ingress: expected= {expected}, actual= {observed}"
    );
    set_error(
        shared,
        HttpErrorCode::CONTENT_LENGTH_MISMATCH,
        message.as_bytes(),
        false,
    );
}

fn set_error(
    shared: &Rc<StreamShared>,
    code: HttpErrorCode,
    message: &[u8],
    ingress: bool,
) -> bool {
    set_owned_error(
        shared,
        HttpError::with_message(code, message),
        ingress,
        false,
    )
}

/// Installs the first error. `keep_queued` lets an ingress abort leave queued
/// events to be read first on a source that delivers ingress before an abort.
/// A later error does not replace the first, but one that would have discarded
/// queued events still discards those an ingress abort left.
fn set_owned_error(
    shared: &Rc<StreamShared>,
    mut error: HttpError,
    ingress: bool,
    keep_queued: bool,
) -> bool {
    let _completion = CompleteDrainedSource(shared);
    let (installed, keep_queued) = {
        let mut state = shared.state.borrow_mut();
        let keep_queued = keep_queued && ingress && state.deliver_ingress_before_abort;
        if state.error.is_some() {
            let discard = !keep_queued && has_queued_events(&state);
            drop(state);
            if discard {
                enable_sink_mode(shared);
            }
            return false;
        }
        let attach_final = !keep_queued
            && state
                .header_queue
                .back_mut()
                .is_some_and(|header| header.message.is_final().unwrap_or(false));
        if attach_final {
            if let Some(header) = state.header_queue.pop_back() {
                error.set_http_message(Some(*header.message));
            }
        }
        state.error = Some(StoredError { error, ingress });
        (true, keep_queued)
    };
    if installed {
        if keep_queued {
            let mut state = shared.state.borrow_mut();
            state.keeps_queued_events = true;
            state.sink_mode = true;
        } else {
            enable_sink_mode(shared);
        }
        let error = shared
            .state
            .borrow()
            .error
            .as_ref()
            .expect("the first error was installed")
            .error
            .clone();
        // A completion waker's panic must not leave a parked reader asleep.
        let unwinding = std::thread::panicking();
        let mut failure = catch_unwind(AssertUnwindSafe(|| {
            shared.ingress_completion.finish(Err(error));
        }))
        .err();
        retain_retirement_panic(
            &mut failure,
            catch_unwind(AssertUnwindSafe(|| shared.signal_event())).err(),
        );
        finish_retirement_panic(failure, unwinding);
    }
    installed
}

fn record_ingress_eom(shared: &Rc<StreamShared>) {
    record_ingress_eom_at(shared, None);
}

/// Publishes the producer's EOM, completed at `completed_at` or else now.
fn record_ingress_eom_at(shared: &Rc<StreamShared>, completed_at: Option<Instant>) {
    let _completion = CompleteDrainedSource(shared);
    let outcome = shared.state.borrow().error.as_ref().map_or_else(
        || Ok(completed_at.unwrap_or_else(|| shared.host.now())),
        |error| Err(error.error.clone()),
    );
    shared.ingress_completion.finish(outcome);
}

// Producer observers may panic after publishing EOM. An abandoned consumer must
// still notify the session of completion on that path.
struct CompleteDrainedSource<'a>(&'a Rc<StreamShared>);

impl Drop for CompleteDrainedSource<'_> {
    fn drop(&mut self) {
        if !self.0.state.borrow().draining {
            return;
        }
        complete_drained_source(self.0);
    }
}

#[cold]
#[inline(never)]
fn complete_drained_source(shared: &Rc<StreamShared>) {
    let unwinding = std::thread::panicking();
    let mut failure = catch_unwind(AssertUnwindSafe(|| shared.signal_event())).err();
    retain_retirement_panic(
        &mut failure,
        catch_unwind(AssertUnwindSafe(|| maybe_complete(shared, false))).err(),
    );
    finish_retirement_panic(failure, unwinding);
}

fn enable_sink_mode(shared: &Rc<StreamShared>) {
    {
        let mut state = shared.state.borrow_mut();
        state.keeps_queued_events = false;
        state.header_queue.clear();
    }
    loop {
        let Some(event) = shared.state.borrow_mut().body_queue.pop_front() else {
            break;
        };
        if let QueuedBody::Body { body, .. } = &event
            && !body.is_empty()
        {
            update_flow_control(shared, body.chain_length());
        }
        drop(event);
    }
    shared.state.borrow_mut().sink_mode = true;
}

fn update_flow_control(shared: &Rc<StreamShared>, length: usize) {
    let (id, to_acknowledge, processed, opened) = {
        let mut state = shared.state.borrow_mut();
        let was_blocked = !state.sink_mode && state.receive_window.size() <= 0;
        let buffered = state.receive_window.window().outstanding();
        let to_acknowledge = state
            .receive_window
            .processed(length)
            .expect("admitted body credit must remain representable");
        let input_finished = state.error.is_some() || is_eom_seen(&state);
        let processed = state.resume_threshold.is_none_or(|threshold| {
            buffered >= threshold && state.receive_window.window().outstanding() < threshold
        });
        (
            state.id,
            if input_finished { 0 } else { to_acknowledge },
            processed,
            was_blocked && state.receive_window.size() > 0,
        )
    };
    if processed {
        emit_callback(
            shared,
            CallbackEvent::BytesProcessed {
                id,
                amount: length,
                to_acknowledge,
            },
        );
    }
    if opened {
        emit_callback(shared, CallbackEvent::WindowOpen(id));
    }
}

fn maybe_complete(shared: &Rc<StreamShared>, eom_return: bool) {
    let completion = {
        let mut state = shared.state.borrow_mut();
        let drained = state.draining && is_eom_seen(&state);
        if state.source_complete
            || (!eom_return && !drained && state.error.is_none())
            || state.active_read.is_some()
            || has_queued_events(&state)
        {
            None
        } else {
            state.source_complete = true;
            let error = state.error.as_ref().and_then(|error| {
                if error.ingress {
                    None
                } else {
                    Some(error.error.clone())
                }
            });
            Some((state.id, error))
        }
    };
    if let Some((id, error)) = completion {
        emit_callback(shared, CallbackEvent::SourceComplete { id, error });
    }
}

fn stop_reading(shared: &Rc<StreamShared>, error: Option<HttpErrorCode>) -> bool {
    shared.assert_owner();
    let drain = {
        let mut state = shared.state.borrow_mut();
        if state.source_complete {
            return false;
        }
        let drain = error.is_none() && state.drain_on_drop && state.error.is_none();
        if drain {
            if state.draining {
                return false;
            }
            state.draining = true;
        }
        drain
    };
    let _completion = CompleteDrainedSource(shared);
    if drain {
        enable_sink_mode(shared);
        return true;
    }
    let code = error.unwrap_or(HttpErrorCode::NO_ERROR);
    let installed = set_owned_error(
        shared,
        HttpError::with_static_message(code, b"Abandoned reading"),
        false,
        false,
    );
    maybe_complete(shared, false);
    if installed {
        // An active read defers the completion, so the stop is reported now,
        // in the call that installed it.
        let stopped = {
            let state = shared.state.borrow();
            (!state.source_complete).then(|| {
                (
                    state.id,
                    state
                        .error
                        .as_ref()
                        .expect("the stop installed its error")
                        .error
                        .clone(),
                )
            })
        };
        if let Some((id, error)) = stopped {
            emit_callback(shared, CallbackEvent::ReadingStopped { id, error });
        }
    }
    true
}

/// Whether events kept by an ingress abort (`deliver_ingress_before_abort`)
/// remain to be read.
fn has_queued_events(state: &StreamState) -> bool {
    state.keeps_queued_events && (!state.header_queue.is_empty() || !state.body_queue.is_empty())
}

fn emit_callback(shared: &Rc<StreamShared>, event: CallbackEvent) {
    let mut callback = {
        let mut slot = shared.callback.borrow_mut();
        if slot.dispatching {
            return defer_callback_event(&mut slot, event);
        }
        let Some(callback) = slot.callback.take() else {
            return discard_callback_event(slot, event);
        };
        slot.dispatching = true;
        callback
    };
    let mut event = event;
    let result = loop {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match event {
            CallbackEvent::BytesProcessed {
                id,
                amount,
                to_acknowledge,
            } => callback.bytes_processed(id, amount, to_acknowledge),
            CallbackEvent::WindowOpen(id) => callback.window_open(id),
            CallbackEvent::ReadingStopped { id, error } => callback.reading_stopped(id, &error),
            CallbackEvent::SourceComplete { id, error } => callback.source_complete(id, error),
        }));
        let mut slot = shared.callback.borrow_mut();
        if result.is_ok()
            && let Some(next) = slot
                .pending
                .as_mut()
                .and_then(|pending| pending.pop_front())
        {
            drop(slot);
            event = next;
            continue;
        }
        slot.dispatching = false;
        if let Some(replaced) = slot.callback.replace(callback) {
            drop_replaced_callback(replaced);
        }
        break result;
    };
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}

#[cold]
#[inline(never)]
fn defer_callback_event(slot: &mut CallbackSlot, event: CallbackEvent) {
    slot.pending.get_or_insert_default().push_back(event);
}

#[cold]
#[inline(never)]
fn discard_callback_event(slot: RefMut<'_, CallbackSlot>, event: CallbackEvent) {
    drop(slot);
    drop(event);
}

#[cold]
#[inline(never)]
fn drop_replaced_callback(callback: CallbackOwner) {
    drop(callback);
}

fn is_eom_seen(state: &StreamState) -> bool {
    matches!(
        state.ingress_state,
        IngressState::EomQueued | IngressState::ReceivingDone
    )
}
