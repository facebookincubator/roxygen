/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The owner-local side of a client connection: admission, reservations, submissions and the
//! connection's outcomes, shared with its session through an `Rc`.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::future::poll_fn;
use std::mem;
use std::pin::Pin;
use std::rc::Rc;
use std::rc::Weak;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use roxygen_core::body_event_queue::HttpBodySource;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::ids::StreamId as HttpStreamId;
use roxygen_core::stream_source::HttpResponseSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::cancellation::CancellationWakeRegistration;
use roxygen_session::experimental::OwnedRequestProgressExt;

use crate::credit::WorkQueue;
use crate::transport::SessionWake;

/// The admission state and outcomes that a connection's session and handles share.
pub(super) struct Shared {
    maximum: u32,
    /// Committed requests whose exchanges the session still holds.
    pub(super) active: Cell<u32>,
    /// Reservations not yet committed, queued submissions included.
    reserved: Cell<u32>,
    /// Requests committed on the connection.
    pub(super) committed: Cell<u64>,
    /// The error that refuses requests once admission has closed.
    closed: RefCell<Option<HttpError>>,
    /// Whether the connection closes once its exchanges end.
    pub(super) draining: Cell<bool>,
    /// Whether the connection has closed or its session is gone.
    pub(super) finished: Cell<bool>,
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
            committed: Cell::new(0),
            closed: RefCell::new(None),
            draining: Cell::new(false),
            finished: Cell::new(false),
            queued: RefCell::new(VecDeque::new()),
            submission_waker: Waker::from(Arc::new(SessionWaker(Arc::clone(&work)))),
            work,
            connected: Outcome::default(),
            ended: Outcome::default(),
        }
    }

    fn available(&self) -> u32 {
        if self.closed.borrow().is_some() || self.finished.get() {
            return 0;
        }
        self.maximum
            .saturating_sub(self.active.get() + self.reserved.get())
    }

    /// Closes admission with `error`, unless it is closed, and refuses every queued submission.
    pub(super) fn close(&self, error: HttpError) {
        self.closed
            .borrow_mut()
            .get_or_insert_with(|| error.clone());
        let queued = mem::take(&mut *self.queued.borrow_mut());
        for submission in queued {
            submission.refuse(error.clone(), self.committed.get());
        }
    }

    /// Fails every queued submission whose consumer selected a cause, such as a cancellation.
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
        for submission in cancelled {
            submission.reject(failure(
                HttpErrorCode::CORO_CANCELLED,
                b"request submission cancelled",
            ));
        }
    }

    /// Turns a submission's reservation into a slot of a committed request.
    pub(super) fn commit(&self, reservation: &mut OwnedH3UpstreamReservation) {
        reservation.active = false;
        self.reserved.set(self.reserved.get() - 1);
        self.active.set(self.active.get() + 1);
    }
}

/// A waker that wakes the session through its work queue.
struct SessionWaker(Arc<WorkQueue>);

impl Wake for SessionWaker {
    fn wake(self: Arc<Self>) {
        self.0.wake();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.wake();
    }
}

/// An outcome that is set once, and the waiters of the futures that wait for it.
#[derive(Default)]
pub(super) struct Outcome {
    value: RefCell<Option<Result<(), HttpError>>>,
    waiters: RefCell<Vec<Weak<RefCell<Option<Waker>>>>>,
}

impl Outcome {
    /// The first outcome set wins.
    pub(super) fn set(&self, value: Result<(), HttpError>) {
        {
            let mut slot = self.value.borrow_mut();
            if slot.is_some() {
                return;
            }
            *slot = Some(value);
        }
        let waiters = mem::take(&mut *self.waiters.borrow_mut());
        for waiter in waiters {
            let waker = waiter
                .upgrade()
                .and_then(|waiter| waiter.borrow_mut().take());
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    fn get(&self) -> Option<Result<(), HttpError>> {
        self.value.borrow().clone()
    }
}

/// Returns a future that resolves with the outcome `pick` selects.
fn wait(
    shared: Rc<Shared>,
    pick: fn(&Shared) -> &Outcome,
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

/// Owner-local admission and lifetime controls of one HTTP/3 connection.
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
    /// its session is dropped.
    pub fn connected(&self) -> impl Future<Output = Result<(), HttpError>> + 'static {
        wait(Rc::clone(&self.shared), |shared| &shared.connected)
    }

    /// Resolves once the connection has released its state, or its session is dropped. It
    /// succeeds when the connection closed with H3_NO_ERROR, or timed out while idle.
    pub fn closed(&self) -> impl Future<Output = Result<(), HttpError>> + 'static {
        wait(Rc::clone(&self.shared), |shared| &shared.ended)
    }

    /// The requests that can be reserved now: the local limit less the reservations and the
    /// requests that hold a slot, or 0 once admission has closed.
    pub fn available_capacity(&self) -> u32 {
        self.shared.available()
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

    pub fn is_finished(&self) -> bool {
        self.shared.finished.get()
    }

    /// Whether the live connection does not hold a reservation or a request.
    pub fn is_idle(&self) -> bool {
        !self.is_finished() && self.admitted_streams() == 0
    }

    /// Closes admission and closes the connection with H3_NO_ERROR once its requests end. Returns
    /// whether this call started the drain.
    pub fn close_when_idle(&self) -> Result<bool, HttpError> {
        if self.is_finished() {
            return Ok(false);
        }
        let changed = !self.shared.draining.replace(true);
        self.shared.close(failure(
            HttpErrorCode::REFUSED_STREAM,
            b"owned upstream connection is draining",
        ));
        self.shared.work.wake();
        Ok(changed)
    }
}

/// One admission slot, returned exactly once if it is not committed.
pub struct OwnedH3UpstreamReservation {
    shared: Rc<Shared>,
    active: bool,
}

impl OwnedH3UpstreamReservation {
    /// Submits a request whose response resolves to an unread `HttpResponseSource`, once the
    /// session has opened its stream and encoded its head. Requests carry only a head, so the
    /// head must end the request.
    ///
    /// Cancelling `cancellation` or dropping the submission before the request is committed
    /// fails it. After commit, cancelling `cancellation`, dropping the submission before it
    /// resolves, or dropping or stopping the response source before the response ends resets
    /// the request's stream with H3_REQUEST_CANCELLED.
    ///
    /// The session does not deliver byte events: it cancels those registered on `headers` with
    /// `INVALID_STATE_TRANSITION` when it commits the request.
    pub fn submit_exclusive(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
    ) -> OwnedH3ExclusiveSubmission {
        let shared = Rc::clone(&self.shared);
        let cancellation_wake = cancellation.can_be_cancelled().then(|| {
            let mut registration = cancellation.wake_registration();
            registration.update_waker(&shared.submission_waker);
            registration
        });
        let status = Rc::new(RequestStatus::new(cancellation));
        let submission = Submission {
            reservation: self,
            headers,
            source: source.into(),
            status: Rc::clone(&status),
            cancellation_wake,
        };
        let closed = shared.closed.borrow().clone();
        if let Some(error) = closed {
            submission.refuse(error, shared.committed.get());
        } else if !submission.headers.eom() {
            submission.reject(failure(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"owned HTTP/3 requests do not carry a body",
            ));
        } else {
            shared.queued.borrow_mut().push_back(submission);
            shared.work.wake();
        }
        OwnedH3ExclusiveSubmission {
            shared,
            status,
            complete: false,
        }
    }
}

impl Drop for OwnedH3UpstreamReservation {
    fn drop(&mut self) {
        if self.active {
            self.shared.reserved.set(self.shared.reserved.get() - 1);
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
    /// The request was refused before commit because admission closed.
    unprocessed: Cell<bool>,
    /// The number of earlier commits on the connection, fixed at commit or at a refusal.
    pub(super) sequence: Cell<Option<u64>>,
}

impl RequestStatus {
    fn new(cancellation: CancellationToken) -> Self {
        Self {
            cancellation,
            error: RefCell::new(None),
            response: RefCell::new(Response::Pending),
            waiter: RefCell::new(None),
            unprocessed: Cell::new(false),
            sequence: Cell::new(None),
        }
    }

    fn cause_selected(&self) -> bool {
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

    fn is_pending(&self) -> bool {
        matches!(*self.response.borrow(), Response::Pending)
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
    pub(super) source: HttpBodySource,
    pub(super) status: Rc<RequestStatus>,
    pub(super) cancellation_wake: Option<CancellationWakeRegistration>,
}

impl Submission {
    /// Refuses the submission because admission closed before commit. Unless its consumer selected
    /// a cause, the request failed unprocessed, after `committed` earlier commits.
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

    /// Fails the request before it runs the head's and source's callbacks, which may panic.
    fn reject_selected(mut self, error: HttpError) {
        self.status.fail(error.clone());
        cancel_byte_events(&mut self.headers, &error);
        self.source.clear(Some(error.code()));
    }
}

/// A submission that is dropped before it is refused or committed, as when a callback panics,
/// fails its request, so that its submitter does not wait forever.
impl Drop for Submission {
    fn drop(&mut self) {
        if self.status.is_pending() {
            self.status.fail(failure(
                HttpErrorCode::DROPPED,
                b"request submission was dropped before commit",
            ));
        }
    }
}

/// Cancels the byte events registered on a request head; the session does not deliver them.
pub(super) fn cancel_byte_events(headers: &mut HttpHeaderEvent, error: &HttpError) {
    for mut registration in headers.take_byte_event_registrations() {
        registration.cancel(error, None);
    }
}

/// A pending submission that resolves to an [`OwnedH3ExclusiveResponse`] once its request is
/// committed.
pub struct OwnedH3ExclusiveSubmission {
    shared: Rc<Shared>,
    status: Rc<RequestStatus>,
    complete: bool,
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
        Poll::Ready(result.map(|(stream, source)| OwnedH3ExclusiveResponse {
            stream,
            source,
            control: OwnedH3UpstreamRequest(Rc::clone(&this.status)),
        }))
    }
}

impl Drop for OwnedH3ExclusiveSubmission {
    fn drop(&mut self) {
        if self.complete {
            return;
        }
        self.status.error.borrow_mut().get_or_insert_with(|| {
            failure(
                HttpErrorCode::CORO_CANCELLED,
                b"request submission was dropped",
            )
        });
        let queued = {
            let mut queued = self.shared.queued.borrow_mut();
            queued
                .iter()
                .position(|submission| Rc::ptr_eq(&submission.status, &self.status))
                .and_then(|position| queued.remove(position))
        };
        if let Some(submission) = queued {
            submission.reject(failure(
                HttpErrorCode::CORO_CANCELLED,
                b"request submission was dropped",
            ));
        }
        // A committed request's unread source goes with it, which cancels its stream.
        drop(self.status.take());
    }
}

/// A committed request's unread response source and its request control. `stream` is the Roxygen
/// ID of the request stream: its QUIC stream ID plus one.
pub struct OwnedH3ExclusiveResponse {
    pub stream: HttpStreamId,
    pub source: HttpResponseSource,
    pub control: OwnedH3UpstreamRequest,
}

/// The progress of a committed request.
#[derive(Clone)]
pub struct OwnedH3UpstreamRequest(Rc<RequestStatus>);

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
