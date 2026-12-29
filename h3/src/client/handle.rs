/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The owner-local side of a client connection: admission, reservations, submissions and the
//! connection's outcomes, shared with its session through an `Rc`.

use std::any::Any;
use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::future::poll_fn;
use std::mem;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::rc::Rc;
use std::rc::Weak;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::thread;
use std::time::Instant;

use mvfstr_proto::Initiator;
use roxygen_core::body_event_queue::HttpBodySource;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::ids::StreamId as HttpStreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::stream_source::HttpResponseSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::cancellation::CancellationWakeRegistration;
use roxygen_session::owned::OwnedRequestProgressExt;
use roxygen_session::owned::OwnedSubmissionRetirement;
use roxygen_session::owned::OwnedUpstreamObserver;

use super::H3Failure;
use super::H3FailureKind;
use super::datagrams::OwnedH3DatagramEnds;
use super::datagrams::OwnedH3DatagramHooks;
use super::datagrams::RequestDatagrams;
use crate::credit::CreditCell;
use crate::credit::WorkQueue;
use crate::transport::SessionWake;

/// The first panic of a teardown whose later steps still run.
pub(super) type Panic = Option<Box<dyn Any + Send>>;

/// Runs `step`, and keeps its panic in `first` unless an earlier step panicked.
pub(super) fn contain(first: &mut Panic, step: impl FnOnce()) {
    if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(step)) {
        first.get_or_insert(payload);
    }
}

/// Resumes the first panic of a teardown once every step has run, unless the thread is already
/// unwinding.
pub(super) fn resume(first: Panic) {
    if let Some(payload) = first
        && !thread::panicking()
    {
        panic::resume_unwind(payload);
    }
}

/// The admission state and outcomes that a connection's session and handles share.
pub(super) struct Shared {
    maximum: u32,
    /// Committed requests whose exchanges the session still holds.
    pub(super) active: Cell<u32>,
    /// Reservations not yet committed, queued submissions included.
    reserved: Cell<u32>,
    /// The request streams that the peer's limit lets the connection open, as the session last
    /// read it, or `None` before the handshake completes.
    pub(super) peer_credit: Cell<Option<u64>>,
    /// Requests committed on the connection.
    pub(super) committed: Cell<u64>,
    /// The error that refuses requests once admission has closed.
    closed: RefCell<Option<HttpError>>,
    /// Whether the connection closes once its requests end.
    pub(super) draining: Cell<bool>,
    /// Whether the connection's owner cancelled it.
    pub(super) cancelled: Cell<bool>,
    /// Whether the connection has closed or its session is gone.
    pub(super) finished: Cell<bool>,
    /// Whether the peer has sent a GOAWAY.
    peer_goaway: Cell<bool>,
    times: Cell<H3HandshakeTimes>,
    observer: RefCell<Option<Rc<dyn OwnedUpstreamObserver>>>,
    pub(super) queued: RefCell<VecDeque<Submission>>,
    pub(super) work: Arc<WorkQueue>,
    /// Wakes the session when the cancellation of a queued request fires.
    submission_waker: Waker,
    pub(super) connected: Outcome,
    pub(super) ended: Outcome,
}

impl Shared {
    pub(super) fn new(maximum: u32) -> Self {
        let work = Arc::new(WorkQueue::default());
        Self {
            maximum,
            active: Cell::new(0),
            reserved: Cell::new(0),
            peer_credit: Cell::new(None),
            committed: Cell::new(0),
            closed: RefCell::new(None),
            draining: Cell::new(false),
            cancelled: Cell::new(false),
            finished: Cell::new(false),
            peer_goaway: Cell::new(false),
            times: Cell::new(H3HandshakeTimes::default()),
            observer: RefCell::new(None),
            queued: RefCell::new(VecDeque::new()),
            submission_waker: Waker::from(Arc::new(SessionWaker(Arc::clone(&work)))),
            work,
            connected: Outcome::default(),
            ended: Outcome::default(),
        }
    }

    /// The local limit less the committed requests, or the peer's credit if lower, less the
    /// reservations, which the peer's credit must also cover.
    pub(super) fn available(&self) -> u32 {
        if self.closed.borrow().is_some() || self.finished.get() || self.cancelled.get() {
            return 0;
        }
        let local = self.maximum.saturating_sub(self.active.get());
        let streams = self.peer_credit.get().map_or(local, |credit| {
            u32::try_from(credit).map_or(local, |credit| credit.min(local))
        });
        streams.saturating_sub(self.reserved.get())
    }

    pub(super) fn observer(&self) -> Option<Rc<dyn OwnedUpstreamObserver>> {
        self.observer.borrow().clone()
    }

    pub(super) fn notify_available(&self) {
        if self.available() > 0
            && let Some(observer) = self.observer()
        {
            observer.capacity_available();
        }
    }

    /// Records when the handshake reached a step.
    pub(super) fn record(&self, step: impl FnOnce(&mut H3HandshakeTimes)) {
        let mut times = self.times.get();
        step(&mut times);
        self.times.set(times);
    }

    /// Closes admission with `error`, unless it is closed, refuses every queued submission, and
    /// notifies the observer that admission closed. A refusal or callback that panics unwinds once
    /// the others have run.
    pub(super) fn close(&self, error: HttpError) {
        let mut first = None;
        if self.refuse_all(&error, &mut first) {
            contain(&mut first, || self.notify_closed());
        }
        resume(first);
    }

    /// Closes admission with `error`, unless it is closed, and refuses every queued submission,
    /// keeping the first panic in `first`. Returns whether this call closed admission.
    pub(super) fn refuse_all(&self, error: &HttpError, first: &mut Panic) -> bool {
        let opened = {
            let mut closed = self.closed.borrow_mut();
            let opened = closed.is_none();
            closed.get_or_insert_with(|| error.clone());
            opened
        };
        let queued = mem::take(&mut *self.queued.borrow_mut());
        let committed = self.committed.get();
        for submission in queued {
            contain(first, || submission.refuse(error.clone(), committed));
        }
        opened
    }

    /// Notifies the observer that admission closed.
    pub(super) fn notify_closed(&self) {
        if let Some(observer) = self.observer() {
            observer.admission_closed();
        }
    }

    /// Closes admission for the peer's GOAWAY, which `peer_goaway` reports from now on, and starts
    /// draining.
    pub(super) fn close_for_goaway(&self, error: HttpError) {
        self.peer_goaway.set(true);
        self.draining.set(true);
        self.close(error);
    }

    /// Closes admission with `error`, so that the connection closes once its requests end.
    /// Returns whether this call started the drain.
    pub(super) fn drain(&self, error: HttpError) -> bool {
        let started = !self.draining.replace(true);
        self.close(error);
        started
    }

    /// Fails every queued submission whose consumer selected a cause, such as a cancellation.
    /// A submission that panics unwinds once the others have failed.
    pub(super) fn reject_cancelled(&self) {
        let cancelled: VecDeque<Submission> = {
            let mut queued = self.queued.borrow_mut();
            if !queued
                .iter()
                .any(|submission| submission.status.cause_selected())
            {
                return;
            }
            let (cancelled, kept) = mem::take(&mut *queued)
                .into_iter()
                .partition(|submission| submission.status.cause_selected());
            *queued = kept;
            cancelled
        };
        let mut first = None;
        for submission in cancelled {
            contain(&mut first, || {
                submission.reject(failure(
                    HttpErrorCode::CORO_CANCELLED,
                    b"request submission cancelled",
                ));
            });
        }
        resume(first);
    }

    /// Turns a submission's reservation into a slot of a committed request.
    pub(super) fn commit(&self, reservation: &mut OwnedH3UpstreamReservation) {
        reservation.active = false;
        self.reserved.set(self.reserved.get() - 1);
        self.active.set(self.active.get() + 1);
    }

    /// Returns the slot of a request whose stream closed, or whose connection ended, and notifies
    /// the observer.
    pub(super) fn release(&self, stream: HttpStreamId, status: &RequestStatus) {
        self.active.set(self.active.get() - 1);
        status.released.set(true);
        if let Some(observer) = self.observer() {
            if !status.taken() {
                status.released_undelivered.set(Some(stream));
                observer.capacity_released_before_delivery(stream);
            }
            observer.capacity_released(stream);
        }
        self.notify_available();
    }
}

/// A waker that wakes the session through its work queue.
struct SessionWaker(Arc<WorkQueue>);

impl Wake for SessionWaker {
    fn wake(self: Arc<Self>) {
        WorkQueue::wake(&self.0);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        WorkQueue::wake(&self.0);
    }
}

/// When a connection's handshake reached each step, read from the driver's clock.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct H3HandshakeTimes {
    /// When the session started, at its first callback just after the connect.
    pub started: Option<Instant>,
    /// When the handshake completed: the client has its 1-RTT keys and the server's transport
    /// parameters.
    pub connected: Option<Instant>,
    /// When the server confirmed the handshake with HANDSHAKE_DONE.
    pub confirmed: Option<Instant>,
}

/// An outcome that is set once, and the waiters of the futures that wait for it.
#[derive(Default)]
pub(super) struct Outcome {
    value: RefCell<Option<Result<(), HttpError>>>,
    waiters: RefCell<Vec<Weak<RefCell<Option<Waker>>>>>,
}

impl Outcome {
    /// The first outcome set wins. A waker that panics unwinds once every waiter is woken.
    pub(super) fn set(&self, value: Result<(), HttpError>) {
        {
            let mut slot = self.value.borrow_mut();
            if slot.is_some() {
                return;
            }
            *slot = Some(value);
        }
        let waiters = mem::take(&mut *self.waiters.borrow_mut());
        let mut first = None;
        for waiter in waiters {
            let waker = waiter
                .upgrade()
                .and_then(|waiter| waiter.borrow_mut().take());
            if let Some(waker) = waker {
                contain(&mut first, || waker.wake());
            }
        }
        resume(first);
    }

    fn get(&self) -> Option<Result<(), HttpError>> {
        self.value.borrow().clone()
    }
}

/// Returns a future that resolves with the outcome `pick` selects from `shared`.
pub(super) fn wait<T: 'static>(
    shared: Rc<T>,
    pick: fn(&T) -> &Outcome,
) -> impl Future<Output = Result<(), HttpError>> + 'static {
    let waiter = Rc::new(RefCell::new(None::<Waker>));
    if pick(&shared).get().is_none() {
        let mut waiters = pick(&shared).waiters.borrow_mut();
        waiters.retain(|waiter| waiter.strong_count() != 0);
        waiters.push(Rc::downgrade(&waiter));
    }
    poll_fn(move |cx| {
        if let Some(value) = pick(&shared).get() {
            return Poll::Ready(value);
        }
        if waiter
            .borrow()
            .as_ref()
            .is_none_or(|waker| !waker.will_wake(cx.waker()))
        {
            // The retired waker drops after the borrow ends, as its drop may set the outcome.
            drop(waiter.replace(Some(cx.waker().clone())));
        }
        Poll::Pending
    })
}

fn failure(code: HttpErrorCode, message: &[u8]) -> HttpError {
    HttpError::with_message(code, message)
}

/// Owner-local admission and lifetime controls of one HTTP/3 connection. The connection does not
/// close when every handle is dropped: it stays open until its idle timeout, unless the owner
/// calls [`close_when_idle`](Self::close_when_idle) or [`cancel`](Self::cancel) first.
#[derive(Clone)]
pub struct OwnedH3UpstreamHandle {
    shared: Rc<Shared>,
}

impl OwnedH3UpstreamHandle {
    pub(super) fn new(shared: Rc<Shared>) -> Self {
        Self { shared }
    }

    /// Installs the connection's wake before the session's first callback.
    pub(super) fn set_session_wake(&self, wake: Box<dyn SessionWake>) {
        self.shared.work.set_handle(wake);
    }

    /// Resolves once the QUIC handshake completes, or fails if the connection closes first or
    /// its session is dropped, with an error that carries the cause as an [`H3Failure`].
    pub fn connected(&self) -> impl Future<Output = Result<(), HttpError>> + 'static {
        wait(Rc::clone(&self.shared), |shared| &shared.connected)
    }

    /// Resolves once the connection has released its state, or its session is dropped. It
    /// succeeds when the connection closed with H3_NO_ERROR without a failure of its own, or
    /// timed out while idle. A transport close fails it even with NO_ERROR, as an HTTP/3 peer
    /// closes gracefully with an application close.
    pub fn closed(&self) -> impl Future<Output = Result<(), HttpError>> + 'static {
        wait(Rc::clone(&self.shared), |shared| &shared.ended)
    }

    /// When the handshake reached each step so far.
    pub fn handshake_times(&self) -> H3HandshakeTimes {
        self.shared.times.get()
    }

    /// The requests that can be reserved now: the local limit less the committed requests, or
    /// the request streams that the peer's limit lets the connection open if fewer, less the
    /// reservations. 0 once admission has closed or the connection is cancelled.
    pub fn available_capacity(&self) -> u32 {
        self.shared.available()
    }

    /// `Some(NO_ERROR)` once the peer has sent a GOAWAY, whether or not admission was still open;
    /// an HTTP/3 GOAWAY does not carry an error code. Set before the observer's `admission_closed`
    /// runs.
    pub fn peer_goaway(&self) -> Option<HttpErrorCode> {
        self.shared
            .peer_goaway
            .get()
            .then_some(HttpErrorCode::NO_ERROR)
    }

    /// Reservations and requests holding a slot.
    pub fn admitted_streams(&self) -> u32 {
        self.shared.active.get() + self.shared.reserved.get()
    }

    /// Reserves a slot for one request. Fails with `REFUSED_STREAM` when `available_capacity` is 0.
    pub fn reserve_request(&self) -> Result<OwnedH3UpstreamReservation, HttpError> {
        if self.available_capacity() == 0 {
            return Err(failure(
                HttpErrorCode::REFUSED_STREAM,
                b"owned upstream admission is unavailable",
            ));
        }
        self.shared.reserved.set(self.shared.reserved.get() + 1);
        Ok(OwnedH3UpstreamReservation {
            shared: Rc::clone(&self.shared),
            active: true,
        })
    }

    /// Installs the connection's observer, once and before the connection finishes. If admission
    /// has closed, `admission_closed` runs at once. The session runs the callbacks while its state
    /// is not borrowed, so they may call back into the handle.
    pub fn set_observer(&self, observer: Rc<dyn OwnedUpstreamObserver>) -> Result<(), HttpError> {
        if self.is_finished() || self.shared.observer.borrow().is_some() {
            return Err(failure(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"owned upstream observer is already installed or session finished",
            ));
        }
        *self.shared.observer.borrow_mut() = Some(Rc::clone(&observer));
        let closed = self.shared.closed.borrow().is_some();
        if closed {
            observer.admission_closed();
        }
        Ok(())
    }

    pub fn is_finished(&self) -> bool {
        self.shared.finished.get()
    }

    /// Whether the live connection does not hold a reservation or a request.
    pub fn is_idle(&self) -> bool {
        !self.is_finished() && self.admitted_streams() == 0
    }

    /// Closes admission and closes the connection with H3_NO_ERROR once every request has ended:
    /// its response has ended, and the peer has acknowledged its body, if it has one. Queued
    /// requests fail unprocessed. Returns whether this call started the drain.
    pub fn close_when_idle(&self) -> Result<bool, HttpError> {
        if self.is_finished() {
            return Ok(false);
        }
        let started = self.shared.drain(
            H3Failure::connection(H3FailureKind::Closed, Initiator::Local).error(
                HttpErrorCode::REFUSED_STREAM,
                b"owned upstream connection is draining",
            ),
        );
        WorkQueue::wake(&self.shared.work);
        Ok(started)
    }

    /// Closes the connection at once: with H3_REQUEST_CANCELLED while a request whose stream is
    /// open has work left, or H3_NO_ERROR otherwise. Queued requests fail unprocessed and live
    /// ones fail with `CORO_CANCELLED`.
    pub fn cancel(&self) {
        self.shared.cancelled.set(true);
        WorkQueue::wake(&self.shared.work);
    }
}

/// One admission slot, returned exactly once if it is not committed.
pub struct OwnedH3UpstreamReservation {
    shared: Rc<Shared>,
    active: bool,
}

impl OwnedH3UpstreamReservation {
    /// Submits a request whose response resolves to an unread `HttpResponseSource`, once the
    /// session has opened its stream and encoded its head. Unless the head ends the request, the
    /// session sends `source` as the request's body.
    ///
    /// Cancelling `cancellation`, cancelling the submission, or dropping it before the request
    /// is committed fails it. After commit, cancelling `cancellation` or the request, dropping
    /// the submission before it resolves, dropping or stopping the response source before the
    /// response ends, or a failed upload resets the request's stream with H3_REQUEST_CANCELLED,
    /// except that an upload that fails with `CONNECT_ERROR` in a CONNECT tunnel resets it with
    /// H3_CONNECT_ERROR. The [module documentation](super) covers what a tunnel needs from its
    /// head and its sources. Once the response has ended, dropping its source does not stop an
    /// unfinished upload, as RFC 9114 lets a client go on sending after a whole response: the
    /// upload ends with its source or with a cancellation.
    ///
    /// The session sends the body's bytes as `source` gives them, and does not check them
    /// against the head's Content-Length.
    ///
    /// The session does not deliver byte events: it cancels those registered on `headers` with
    /// `INVALID_STATE_TRANSITION` when it commits the request.
    pub fn submit_exclusive(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
    ) -> OwnedH3ExclusiveSubmission {
        self.submit(headers, source.into(), cancellation, false, None, None)
    }

    /// Submits a request as `submit_exclusive` does, but resolves once its first response head
    /// arrives, interim heads included, or once the response fails or ends before one.
    ///
    /// A caller whose deadline depends on the request producer's completion passes it as
    /// `producer_completion`. Until the submission resolves, an upload that fails after that
    /// producer failed fails the request with the producer's error.
    pub fn submit_with_response_interest(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
        producer_completion: Option<IngressCompletion>,
    ) -> OwnedH3ExclusiveSubmission {
        self.submit(
            headers,
            source.into(),
            cancellation,
            true,
            producer_completion,
            None,
        )
    }

    /// Submits an Extended CONNECT as `submit_exclusive` does, with `hooks` carrying its
    /// HTTP Datagrams (RFC 9297) on the connection's worker. The connection's settings
    /// must turn datagrams on, and the head must carry an upgrade protocol. A submission
    /// that does not meet those terms fails when the session reaches it at the front of
    /// the queue and checks its head. A GET or plain CONNECT at the front stays in place
    /// while stream credit is recorded as blocked, so its check waits for credit then,
    /// and it does not wait before a refused open or the credit probe records the block,
    /// as at the handshake against a peer that does not grant bidirectional streams. An
    /// Extended CONNECT at the front passes that blocked gate until the session has
    /// checked it, so its misuse check on a connection with datagrams off and the
    /// capability refusal below both run without credit. One behind another head waits
    /// in submission order. The session holds the
    /// tunnel for the peer's SETTINGS as it holds any Extended CONNECT, and it refuses the tunnel
    /// unprocessed when those SETTINGS do not offer datagrams or the peer's transport
    /// does not take DATAGRAM frames. That refusal carries an
    /// [`H3FailureKind::DatagramsNotOffered`] failure, and a tunnel that does not have
    /// hooks commits on the same connection.
    ///
    /// The returned ends resolve whether or not the tunnel ever had a stream, which is why
    /// they come back with the submission instead of with its response. The caller keeps
    /// its own datagram queues in the hooks, reads the response source for the status, and
    /// decides when the tunnel may carry datagrams. The client does not offer a
    /// response-interest form of this submission: it resolves at commit, and the head
    /// arrives on the source.
    pub fn submit_with_datagrams(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
        hooks: impl OwnedH3DatagramHooks,
    ) -> OwnedH3DatagramSubmission {
        let (datagrams, ends) = RequestDatagrams::new(hooks);
        let submission = self.submit(
            headers,
            source.into(),
            cancellation,
            false,
            None,
            Some(datagrams),
        );
        OwnedH3DatagramSubmission { submission, ends }
    }

    fn submit(
        self,
        headers: HttpHeaderEvent,
        source: HttpBodySource,
        cancellation: CancellationToken,
        interest: bool,
        producer: Option<IngressCompletion>,
        datagrams: Option<RequestDatagrams>,
    ) -> OwnedH3ExclusiveSubmission {
        let shared = Rc::clone(&self.shared);
        let cancellation_wake = cancellation.can_be_cancelled().then(|| {
            let mut registration = cancellation.wake_registration();
            registration.update_waker(&shared.submission_waker);
            registration
        });
        let status = Rc::new(RequestStatus::new(
            cancellation,
            interest,
            Arc::clone(&shared.work),
        ));
        let submission = Submission {
            reservation: self,
            headers,
            source: Some(source),
            producer,
            status: Rc::clone(&status),
            cancellation_wake,
            held_for_peer_settings: false,
            waiting_for_stream_credit: false,
            datagrams,
        };
        let closed = shared.closed.borrow().clone();
        if let Some(error) = closed {
            submission.refuse(error, shared.committed.get());
        } else {
            shared.queued.borrow_mut().push_back(submission);
            WorkQueue::wake(&shared.work);
        }
        OwnedH3ExclusiveSubmission {
            shared,
            status,
            complete: false,
        }
    }
}

/// Returns the slot before the observer runs, and an observer that panics while the thread unwinds
/// does not abort the process.
impl Drop for OwnedH3UpstreamReservation {
    fn drop(&mut self) {
        if self.active {
            self.shared.reserved.set(self.shared.reserved.get() - 1);
            let mut first = None;
            contain(&mut first, || self.shared.notify_available());
            resume(first);
        }
    }
}

/// What a request's submitter has received.
enum Response {
    Pending,
    Ready(Result<(HttpStreamId, HttpResponseSource), HttpError>),
    Taken,
}

/// The state of one request that its submission, its request control and its exchange share.
pub(super) struct RequestStatus {
    cancellation: CancellationToken,
    /// The first cause selected for the request's failure.
    error: RefCell<Option<HttpError>>,
    response: RefCell<Response>,
    waiter: RefCell<Option<Waker>>,
    /// The peer did not process the request: it was refused before commit, or the peer
    /// refused its stream before any response head.
    unprocessed: Cell<bool>,
    /// The number of earlier commits on the connection, fixed at commit or at a refusal.
    pub(super) sequence: Cell<Option<u64>>,
    /// Whether the submission resolves at the first response head instead of at commit.
    pub(super) interest: bool,
    /// Queues the request's stream for the session, from its commit on.
    stream: RefCell<Option<Arc<CreditCell>>>,
    /// Wakes the session for a request that is not committed.
    work: Arc<WorkQueue>,
    released: Cell<bool>,
    /// The stream whose slot was released before the submitter took the result.
    released_undelivered: Cell<Option<HttpStreamId>>,
}

impl RequestStatus {
    fn new(cancellation: CancellationToken, interest: bool, work: Arc<WorkQueue>) -> Self {
        Self {
            cancellation,
            error: RefCell::new(None),
            response: RefCell::new(Response::Pending),
            waiter: RefCell::new(None),
            unprocessed: Cell::new(false),
            sequence: Cell::new(None),
            interest,
            stream: RefCell::new(None),
            work,
            released: Cell::new(false),
            released_undelivered: Cell::new(None),
        }
    }

    pub(super) fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    pub(super) fn cause_selected(&self) -> bool {
        self.error.borrow().is_some() || self.cancellation.is_cancellation_requested()
    }

    pub(super) fn selected_error(&self) -> Option<HttpError> {
        if let Some(error) = &*self.error.borrow() {
            return Some(error.clone());
        }
        self.cancellation.is_cancellation_requested().then(|| {
            failure(
                HttpErrorCode::CORO_CANCELLED,
                b"request submission cancelled",
            )
        })
    }

    /// Selects `error` unless a cause is selected, and then wakes the session to act on it, so that
    /// repeated cancels queue the request's stream once. A later cancel retries a lost wake.
    fn cancel(&self, error: HttpError) {
        let selected = {
            let mut slot = self.error.borrow_mut();
            let selected = slot.is_none();
            slot.get_or_insert(error);
            selected
        };
        if !selected {
            if self.work.wake_lost() {
                WorkQueue::wake(&self.work);
            }
            return;
        }
        let stream = self.stream.borrow().clone();
        match stream {
            Some(cell) => cell.wake_stream(),
            None => WorkQueue::wake(&self.work),
        }
    }

    pub(super) fn mark_unprocessed(&self) {
        self.unprocessed.set(true);
    }

    /// Records the cell that queues the committed request's stream.
    pub(super) fn set_stream(&self, cell: Arc<CreditCell>) {
        *self.stream.borrow_mut() = Some(cell);
    }

    fn resolve(&self, result: Result<(HttpStreamId, HttpResponseSource), HttpError>) {
        {
            let mut response = self.response.borrow_mut();
            if !matches!(*response, Response::Pending) {
                return;
            }
            *response = Response::Ready(result);
        }
        let waiter = self.waiter.borrow_mut().take();
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    /// Hands the committed request's response source to its submitter.
    pub(super) fn acknowledge(&self, stream: HttpStreamId, source: HttpResponseSource) {
        self.resolve(Ok((stream, source)));
    }

    fn fail(&self, error: HttpError) {
        let error = self.error.borrow_mut().get_or_insert(error).clone();
        self.resolve(Err(error));
    }

    /// Marks the response taken for a submission dropped before it resolved, so that a source
    /// handed over later drops at once and the slot's release does not count as undelivered.
    fn abandon(&self) {
        let response = mem::replace(&mut *self.response.borrow_mut(), Response::Taken);
        // A source dropped here cancels its stream, after the borrow ends.
        drop(response);
    }

    fn is_pending(&self) -> bool {
        matches!(*self.response.borrow(), Response::Pending)
    }

    /// Whether the submitter has taken the response.
    pub(super) fn taken(&self) -> bool {
        matches!(*self.response.borrow(), Response::Taken)
    }

    fn take(&self) -> Option<Result<(HttpStreamId, HttpResponseSource), HttpError>> {
        let mut response = self.response.borrow_mut();
        match mem::replace(&mut *response, Response::Taken) {
            Response::Ready(result) => Some(result),
            other => {
                *response = other;
                None
            }
        }
    }
}

/// A request waiting for the session to commit it.
pub(super) struct Submission {
    pub(super) reservation: OwnedH3UpstreamReservation,
    pub(super) headers: HttpHeaderEvent,
    /// The request's body, which the commit takes.
    pub(super) source: Option<HttpBodySource>,
    /// The request producer's completion of a submission with response interest.
    pub(super) producer: Option<IngressCompletion>,
    pub(super) status: Rc<RequestStatus>,
    pub(super) cancellation_wake: Option<CancellationWakeRegistration>,
    /// Whether the session has encoded this Extended CONNECT and held it for the peer's
    /// SETTINGS, which it does not encode again while those SETTINGS are still missing.
    pub(super) held_for_peer_settings: bool,
    /// Whether the session has encoded this Extended CONNECT against the peer's SETTINGS
    /// and found that it can commit, which it does not encode again while stream credit
    /// is still missing.
    pub(super) waiting_for_stream_credit: bool,
    /// The datagram hooks and ends of a request with datagram hooks, which the commit
    /// takes into its exchange.
    pub(super) datagrams: Option<RequestDatagrams>,
}

impl Submission {
    /// Refuses the submission before commit. This does not close admission, as
    /// `Shared::refuse_all` does, so the connection may still admit requests. Unless its
    /// consumer selected a cause, the request failed unprocessed, after `committed`
    /// earlier commits.
    pub(super) fn refuse(self, error: HttpError, committed: u64) {
        let error = self.status.selected_error().unwrap_or_else(|| {
            self.status.unprocessed.set(true);
            self.status.sequence.set(Some(committed));
            error
        });
        self.reject_selected(error);
    }

    /// Fails the submission with its selected cause, or else with `error`.
    pub(super) fn reject(self, error: HttpError) {
        let error = self.status.selected_error().unwrap_or(error);
        self.reject_selected(error);
    }

    /// Fails the request and its datagram ends with `error`, then runs the head's and
    /// source's callbacks. A waiter or callback that panics unwinds once every step has run,
    /// so a panic does not replace the selected error with the drop fallback.
    fn reject_selected(mut self, error: HttpError) {
        let mut first = None;
        contain(&mut first, || self.status.fail(error.clone()));
        if let Some(datagrams) = &self.datagrams {
            contain(&mut first, || datagrams.end_both(&error));
        }
        contain(&mut first, || {
            cancel_byte_events(&mut self.headers, &error);
        });
        if let Some(source) = &mut self.source {
            contain(&mut first, || source.clear(Some(error.code())));
        }
        resume(first);
    }
}

/// A submission that is dropped before it is refused or committed, as when a callback panics,
/// fails its request and its datagram ends with one error, so that its submitter does not wait
/// forever and the ends do not name a different reason. A cause the caller selected, a cancelled
/// token included, comes before the lost-session fallback. A waker that panics while the thread
/// unwinds does not abort the process or keep the ends from resolving.
impl Drop for Submission {
    fn drop(&mut self) {
        if !self.status.is_pending() || self.status.stream.borrow().is_some() {
            return;
        }
        let error = self.status.selected_error().unwrap_or_else(|| {
            H3Failure::connection(H3FailureKind::SessionLost, Initiator::Internal).error(
                HttpErrorCode::DROPPED,
                b"request submission was dropped before commit",
            )
        });
        let mut first = None;
        contain(&mut first, || self.status.fail(error.clone()));
        if let Some(datagrams) = &self.datagrams {
            contain(&mut first, || datagrams.end_both(&error));
        }
        resume(first);
    }
}

/// Cancels the byte events registered on a request head; the session does not deliver them.
pub(super) fn cancel_byte_events(headers: &mut HttpHeaderEvent, error: &HttpError) {
    for mut registration in headers.take_byte_event_registrations() {
        registration.cancel(error, None);
    }
}

/// A pending submission that resolves to an [`OwnedH3ExclusiveResponse`] once its request is
/// committed, or once its first response head arrives for a submission with response interest.
pub struct OwnedH3ExclusiveSubmission {
    shared: Rc<Shared>,
    status: Rc<RequestStatus>,
    complete: bool,
}

impl OwnedH3ExclusiveSubmission {
    /// Selects `error` for the request; only the first cause is kept. Selected before the
    /// response is taken, it fails the submission.
    pub fn cancel(&self, error: HttpError) {
        self.status.cancel(error);
    }

    /// Notifies the observer that a submission whose slot was released before delivery is done.
    fn retire(&self, retirement: OwnedSubmissionRetirement) {
        if let Some(stream) = self.status.released_undelivered.get()
            && let Some(observer) = self.shared.observer()
        {
            observer.released_submission_retired(stream, retirement);
        }
    }
}

impl Future for OwnedH3ExclusiveSubmission {
    type Output = Result<OwnedH3ExclusiveResponse, HttpError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(result) = this.status.take() else {
            // The retired waker drops after the borrow ends, as its drop may resolve the request.
            drop(this.status.waiter.replace(Some(cx.waker().clone())));
            return Poll::Pending;
        };
        this.complete = true;
        // An unclaimed source dropped here cancels its stream.
        let result = match (result, this.status.selected_error()) {
            (Ok(_), Some(error)) => Err(error),
            (result, _) => result,
        };
        this.retire(if result.is_ok() {
            OwnedSubmissionRetirement::ResponseTaken
        } else {
            OwnedSubmissionRetirement::ErrorTaken
        });
        Poll::Ready(result.map(|(stream, source)| OwnedH3ExclusiveResponse {
            stream,
            source,
            control: OwnedH3UpstreamRequest(Rc::clone(&this.status)),
        }))
    }
}

/// A callback that panics here unwinds once the others have run, and does not abort the process
/// while the thread unwinds.
impl Drop for OwnedH3ExclusiveSubmission {
    fn drop(&mut self) {
        if self.complete {
            return;
        }
        self.status.cancel(failure(
            HttpErrorCode::CORO_CANCELLED,
            b"request submission was dropped",
        ));
        let queued = {
            let mut queued = self.shared.queued.borrow_mut();
            queued
                .iter()
                .position(|submission| Rc::ptr_eq(&submission.status, &self.status))
                .and_then(|position| queued.remove(position))
        };
        let mut first = None;
        if let Some(submission) = queued {
            contain(&mut first, || {
                submission.reject(failure(
                    HttpErrorCode::CORO_CANCELLED,
                    b"request submission was dropped",
                ));
            });
        }
        // A committed request's unread source drops, now or when the session hands it over, which
        // cancels its stream.
        contain(&mut first, || self.status.abandon());
        contain(&mut first, || {
            self.retire(OwnedSubmissionRetirement::Dropped)
        });
        resume(first);
    }
}

/// A submission with datagram hooks: the request itself, and the ends of its two
/// datagram sides. The ends are the caller's from the submission on, so a refusal before
/// commit resolves them with the refusal.
pub struct OwnedH3DatagramSubmission {
    pub submission: OwnedH3ExclusiveSubmission,
    pub ends: OwnedH3DatagramEnds,
}

/// A committed request's unread response source and its request control. `stream` is the Roxygen
/// ID of the request stream: its QUIC stream ID plus one.
pub struct OwnedH3ExclusiveResponse {
    pub stream: HttpStreamId,
    pub source: HttpResponseSource,
    pub control: OwnedH3UpstreamRequest,
}

/// The control and progress of a committed request.
#[derive(Clone)]
pub struct OwnedH3UpstreamRequest(Rc<RequestStatus>);

impl OwnedH3UpstreamRequest {
    /// Whether the request's slot has been released, at its stream's close or its connection's
    /// end.
    pub fn capacity_released(&self) -> bool {
        self.0.released.get()
    }

    /// Selects `error` for the request. The response fails with it unless the response has
    /// ended, and the stream is reset with H3_REQUEST_CANCELLED unless both messages have ended
    /// and the peer has acknowledged the request's body. Only the first cause is kept, and it
    /// does not act once `capacity_released()` is true.
    pub fn cancel(&self, error: HttpError) {
        if !self.capacity_released() {
            self.0.cancel(error);
        }
    }
}

impl OwnedRequestProgressExt for OwnedH3ExclusiveSubmission {
    fn request_unprocessed(&self) -> bool {
        self.status.unprocessed.get()
    }

    fn sequence_number(&self) -> Option<u64> {
        self.status.sequence.get()
    }
}

impl OwnedRequestProgressExt for OwnedH3UpstreamRequest {
    fn request_unprocessed(&self) -> bool {
        self.0.unprocessed.get()
    }

    fn sequence_number(&self) -> Option<u64> {
        self.0.sequence.get()
    }
}
