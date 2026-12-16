/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Experimental owned HTTP/2 upstream session.
//!
//! This is the poll-driven HTTP/2 counterpart of
//! [`crate::owned_h1::OwnedH1UpstreamSession`], with the same admission contract: reserve a slot,
//! submit a head and its body source, and read the response from a source the caller owns. It
//! shares the driver of [`crate::owned_h2::OwnedH2Session`]. One driver future runs the
//! connection's `Http2Codec`, every request upload and every response source, and does not
//! spawn a task for each request.
//!
//! # Concurrency and admission
//!
//! Each request is a stream. Capacity is the lower of
//! `Http2SessionConfig::max_concurrent_outgoing_streams`, which must be nonzero, and the peer's
//! `MAX_CONCURRENT_STREAMS`, less the reservations and streams that hold a slot
//! (`OwnedH2UpstreamHandle::admitted_streams`). A reservation already taken survives a lower
//! peer limit. The driver commits submissions in the order they were made: it opens the stream
//! and queues its HEADERS. While the unwritten output is at `maximum_write_size` or more, it does
//! not commit a queued request. A stream's slot is released once its request's end is serialized
//! and its response's end has arrived, even if the reader has not consumed it yet. A stream that
//! ends any other way, such as a reset, releases its slot once its response source completes and
//! its writes are done.
//!
//! [`OwnedH2UpstreamReservation::submit`] and `submit_exclusive` resolve with the response's
//! source once the request's HEADERS are serialized, which is before they are written.
//! `submit_with_response_interest` resolves at the first response head instead, or when the
//! response ends before one. On a connection that has carried requests and is not waiting for a
//! response, the driver does not commit a queued request once the peer's FIN or RST is pending in
//! the transport. That request fails unprocessed.
//!
//! # Requests and flow control
//!
//! Cancelling an unfinished request after commit, with a `cancel` call, a dropped submission or
//! response, or its cancellation token, resets only its stream. A head that is not a request, or
//! a TRACE request whose head declares a body, is rejected before commit. The upload is read in
//! events of at most 65,535 bytes and sent as the stream and connection send windows allow. A
//! failed upload resets its stream and fails its response. A peer `NO_ERROR` reset after the
//! whole response only stops the upload. A request's transport-write and kernel-write byte events
//! fire once the bytes that carry them are written.
//!
//! The response source's window is the last `INITIAL_WINDOW_SIZE` in
//! `Http2SessionConfig::settings`, or `stream_receive_window` when the settings lack one, and the
//! driver returns credit with WINDOW_UPDATE as the reader consumes body bytes.
//! [`OwnedH2UpstreamSession::new`] rejects a `stream_receive_window` that conflicts with the
//! advertised window, SETTINGS that do not carry `ENABLE_PUSH=0`, and a transport with byte-event
//! capability.
//!
//! # Timeouts and shutdown
//!
//! If a read stays pending for `read_timeout`, the connection drains. `write_timeout` bounds a
//! stalled write and an upload's wait for credit. A wait for stream credit that outlasts it resets
//! each blocked stream with `FLOW_CONTROL_ERROR`, and a wait for connection credit fails the
//! connection with that code. `stream_read_timeout` starts once the request's end is serialized
//! and bounds each wait for response data. A response that stalls fails with `READ_TIMEOUT`, and
//! its stream is reset with `CANCEL`. `Http2SessionConfig::ping_probes` probes the peer with
//! PING frames and drops the connection with a reset when a probe goes unanswered; the
//! observer's `ping_timeout` reports that drop. The observer also carries
//! the stream and connection events a relay needs: peer resets and GOAWAYs, response heads,
//! ingress errors, request ends, the drain, the connection failure, EOF and destruction.
//!
//! `OwnedH2UpstreamHandle::close_when_idle` closes admission and sends one GOAWAY, unless
//! the peer's EOF came first, in which case the driver does not send one. The connection closes
//! once its streams finish either way. `cancel` fails the connection with
//! `CORO_CANCELLED` and resets the transport. To stop a session early, cancel it and poll its run
//! to completion. Dropping a run after its first poll and before it completes panics, outside a
//! forced worker teardown, because its native I/O has not joined. Dropping the session or its run
//! before that first poll does not panic.
//!
//! A peer GOAWAY closes admission, and `peer_goaway` returns its code. Streams above its
//! last-stream-id fail with `REFUSED_STREAM`, unless peer bytes already failed them, and a
//! GOAWAY that carries an error code fails the connection. Peer EOF closes admission. After
//! peer EOF, a stream whose pending body needs stream or connection credit fails with
//! `TRANSPORT_EOF`, in stream id order when several do. A submission still queued when
//! admission closes fails unprocessed (`OwnedRequestProgressExt::request_unprocessed`), as
//! does a request that the peer refuses before any response head.
//!
//! A submission's `ExchangeCompletion` is signalled when the driver removes its stream, or
//! refuses the submission before commit, after that cleanup. A panic that the driver observes
//! in the request's upload or retirement cleanup, or in a response observer that the driver
//! runs, leaves it unconfirmed; removal before the transport flushed still confirms it. When
//! `OwnedH2UpstreamRequest::observe_response` delivers an already-published result, the
//! observer runs in the caller's call: its panic reaches the caller and does not unconfirm a
//! completion that may already have been signalled.
//!
//! # Panic containment
//!
//! The driver contains panics from the code it runs and counts each in its worker's
//! `WorkerPollStats`. A panic in a request's upload or response observer fails only that request,
//! resets its stream if the stream is still open, and leaves the connection serving. A panic in
//! the connection's observer while the driver polls drains the connection, unless the peer's
//! EOF came first, after which the driver does not write a GOAWAY. An observer callback
//! that runs inside a caller's own call, such as dropping a reservation, raises its panic to that
//! caller. A panic while the driver commits a request, or any other panic in the driver's poll,
//! tears the connection down: its native read and writes are cancelled and joined, an operation
//! whose teardown polls panic three times in total is dropped unfinished, and the run returns
//! `Err(INTERNAL_ERROR)`. A run never resumes a panic.

use roxygen_core::body_event_queue::HttpBodySource;
use roxygen_core::body_event_queue::HttpBodyTransfer;
use roxygen_core::exchange::ExchangeCompletion;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_core::stream_source::DeferredReadTimeout;
use roxygen_core::stream_source::HttpStreamSourceOwner;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::cancellation::CancellationWakeRegistration;

use super::*;
use crate::experimental::OwnedRequestProgressExt;
use crate::experimental::PingProbeConfig;
pub use crate::owned::OwnedResponseObserver as OwnedH2ResponseObserver;
use crate::owned::OwnedResponseObserver;
use crate::owned::OwnedSubmissionRetirement;
use crate::owned::OwnedUpstreamDrain;
pub use crate::owned::OwnedUpstreamObserver as OwnedH2UpstreamObserver;
use crate::owned::OwnedUpstreamObserver;
use crate::owned::UpstreamCompletionState;
use crate::owned::upstream_completion;

const UPLOAD_BYTES: usize = 65_535;

/// The PING probes of one upstream session. The first transaction restarts the interval
/// unless a probe is outstanding, the last one ending cancels the interval and any
/// outstanding probe, ingress restarts the interval when `extend_interval_on_ingress` is
/// set, and only the acknowledgement carrying the outstanding probe's token clears that
/// probe. The driver owns the timer slot and syncs it to `deadline` each turn, since a
/// reservation can arm the interval outside its poll. A disabled configuration does not
/// build this state.
pub(super) struct PingProbes {
    pub(super) config: PingProbeConfig,
    pub(super) deadline: Cell<Option<Instant>>,
    pub(super) probe: Cell<Option<u64>>,
    pub(super) immediate: Cell<bool>,
}

impl PingProbes {
    fn new(config: Option<PingProbeConfig>) -> Option<Box<Self>> {
        let config = config.filter(|config| !config.interval.is_zero())?;
        Some(Box::new(Self {
            immediate: Cell::new(config.immediate),
            config,
            deadline: Cell::new(None),
            probe: Cell::new(None),
        }))
    }

    fn arm(&self, host: &Host, after: Duration) {
        self.deadline.set(Some(host.deadline_after(after)));
    }

    /// The deadline that restarts the interval at the first transaction, with whether
    /// the interval was unarmed, or `None` while a probe is outstanding. Only an unarmed
    /// interval needs a wake to schedule it: an earlier deadline's timer already wakes
    /// the driver, and that expiry is discarded for this deadline.
    fn first_transaction_deadline(&self, host: &Host) -> Option<(Instant, bool)> {
        if self.probe.get().is_some() {
            return None;
        }
        let unarmed = self.deadline.get().is_none();
        Some((host.deadline_after(self.config.interval), unarmed))
    }

    pub(super) fn cancel(&self) {
        self.deadline.set(None);
        self.probe.set(None);
    }

    pub(super) fn ingress(&self, host: &Host) {
        if self.config.extend_interval_on_ingress && self.probe.get().is_none() {
            self.arm(host, self.config.interval);
        }
    }

    pub(super) fn reply(&self, host: &Host, token: u64) {
        if self.probe.get() == Some(token) {
            self.probe.set(None);
            self.arm(host, self.config.interval);
        }
    }
}

pub(super) struct Admission {
    context: WorkerContext,
    ready: Arc<ReadyQueue>,
    submission_waker: Waker,
    maximum: u32,
    peer_maximum: Cell<u32>,
    pub(super) used: Cell<u32>,
    /// Committed exchanges the driver holds, including unread ones whose
    /// admission slot was already released.
    live_exchanges: Cell<u32>,
    /// The number of requests committed on the connection.
    committed: Cell<u64>,
    closed: RefCell<Option<HttpError>>,
    /// The code of the peer GOAWAY that closed admission, if it was the first to close it.
    peer_goaway: Cell<Option<HttpErrorCode>>,
    observer: RefCell<Option<Rc<dyn OwnedUpstreamObserver>>>,
    queued: RefCell<VecDeque<Submission>>,
    /// Set while the owning driver is polling. A callback that panics then is contained and
    /// reported. Otherwise its panic reaches the caller.
    pub(super) polling: Cell<bool>,
    /// A release inside the owning driver's poll, which the turn loop takes instead of a wake.
    release_pending: Cell<bool>,
    /// The observer panicked while the driver polled, which drains the session.
    escalate_drain: Cell<bool>,
    pub(super) probes: Option<Box<PingProbes>>,
    /// Reservations and committed exchanges, counted only while probes run: a reservation
    /// becomes its exchange at commit, so the count does not change there.
    transactions: Cell<u32>,
    destroyed: Cell<bool>,
}

impl Admission {
    pub(super) fn new(
        ready: Arc<ReadyQueue>,
        context: WorkerContext,
        maximum: u32,
        probes: Option<PingProbeConfig>,
    ) -> Self {
        let submission_waker = Waker::from(Arc::new(SubmissionWake(Arc::clone(&ready))));
        Self {
            context,
            ready,
            submission_waker,
            maximum,
            peer_maximum: Cell::new(u32::MAX),
            used: Cell::new(0),
            live_exchanges: Cell::new(0),
            committed: Cell::new(0),
            closed: RefCell::new(None),
            peer_goaway: Cell::new(None),
            observer: RefCell::new(None),
            queued: RefCell::new(VecDeque::new()),
            polling: Cell::new(false),
            release_pending: Cell::new(false),
            escalate_drain: Cell::new(false),
            probes: PingProbes::new(probes),
            transactions: Cell::new(0),
            destroyed: Cell::new(false),
        }
    }

    /// Counts a reservation's transaction and arms the probes for it. Returns whether
    /// the driver needs a wake to sync its timer slot to the new deadline in its next
    /// turn. The clock is read before the transaction is counted, and the caller counts
    /// the slot only after this returns, so a clock that panics does not change either count.
    /// The caller wakes the driver once the reservation owns both, so a waker that
    /// panics drops that reservation.
    fn transaction_started(&self) -> bool {
        let Some(probes) = &self.probes else {
            return false;
        };
        let armed = if self.transactions.get() == 0 {
            probes.first_transaction_deadline(self.context.host())
        } else {
            None
        };
        let transactions = self
            .transactions
            .get()
            .checked_add(1)
            .expect("bounded transaction count");
        self.transactions.set(transactions);
        match armed {
            Some((deadline, unarmed)) => {
                probes.deadline.set(Some(deadline));
                unarmed && !self.polling.get()
            }
            None => false,
        }
    }

    fn transaction_ended(&self) {
        let Some(probes) = &self.probes else {
            return;
        };
        let transactions = self
            .transactions
            .get()
            .checked_sub(1)
            .expect("one transaction is outstanding");
        self.transactions.set(transactions);
        if transactions == 0 {
            probes.cancel();
        }
    }

    /// Runs one admission callback at `site`. While the driver polls, a panic is reported and
    /// disposed of, and an observer panic also drains the session. Otherwise the first panic
    /// is kept in `first` for `finish_panic` to raise to the caller.
    #[inline(always)]
    fn contain_callback(
        &self,
        first: &mut Option<PanicPayload>,
        site: PanicSite,
        stream: Option<StreamId>,
        callback: impl FnOnce(),
    ) {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(callback)) {
            self.callback_panicked(first, site, stream, panic);
        }
    }

    #[cold]
    #[inline(never)]
    fn callback_panicked(
        &self,
        first: &mut Option<PanicPayload>,
        site: PanicSite,
        stream: Option<StreamId>,
        panic: PanicPayload,
    ) {
        if !self.polling.get() {
            retain_panic(first, panic);
            return;
        }
        report_panic(&self.context, site, stream, panic);
        if site == PanicSite::UpstreamObserver {
            self.escalate_drain.set(true);
        }
    }

    fn available(&self) -> u32 {
        if self.closed.borrow().is_some() || self.context.is_cancelled() {
            0
        } else {
            self.maximum
                .min(self.peer_maximum.get())
                .saturating_sub(self.used.get())
        }
    }

    fn release(&self, stream: Option<StreamId>, undelivered: Option<&Cell<bool>>) {
        self.used.set(
            self.used
                .get()
                .checked_sub(1)
                .expect("one outgoing reservation is owned"),
        );
        let observer = self.observer.borrow().clone();
        let mut panic = None;
        if let Some(observer) = observer {
            let site = PanicSite::UpstreamObserver;
            if let Some(undelivered) = undelivered {
                undelivered.set(true);
                self.contain_callback(&mut panic, site, stream, || {
                    observer.capacity_released_before_delivery(
                        stream.expect("a released submission has a stream"),
                    )
                });
            }
            if let Some(stream) = stream {
                self.contain_callback(&mut panic, site, Some(stream), || {
                    observer.capacity_released(stream)
                });
            }
            if self.available() != 0 {
                self.contain_callback(&mut panic, site, stream, || observer.capacity_available());
            }
        }
        if self.polling.get() {
            self.release_pending.set(true);
        } else {
            capture(&mut panic, || self.ready.wake());
        }
        finish_panic(panic);
    }

    pub(super) fn set_peer_limit(&self, maximum: u32) {
        let previous = self.available();
        self.peer_maximum.set(maximum);
        if self.available() > previous {
            let observer = self.observer.borrow().clone();
            let mut panic = None;
            if let Some(observer) = observer {
                self.contain_callback(&mut panic, PanicSite::UpstreamObserver, None, || {
                    observer.capacity_available()
                });
            }
            finish_panic(panic);
        }
    }

    /// Closes admission for a peer GOAWAY carrying `code`, which `peer_goaway` then reports
    /// if admission was open.
    pub(super) fn close_for_peer_goaway(&self, code: HttpErrorCode) {
        if self.closed.borrow().is_none() {
            self.peer_goaway.set(Some(code));
        }
        self.close(failure(
            HttpErrorCode::REFUSED_STREAM,
            b"peer GOAWAY closed admission",
        ));
    }

    /// Runs one observer event, contained as a capacity callback is.
    fn notify(&self, stream: Option<StreamId>, event: impl FnOnce(&dyn OwnedUpstreamObserver)) {
        let observer = self.observer.borrow().clone();
        let mut panic = None;
        if let Some(observer) = observer {
            self.contain_callback(&mut panic, PanicSite::UpstreamObserver, stream, || {
                event(observer.as_ref())
            });
        }
        finish_panic(panic);
    }

    pub(super) fn peer_reset(&self, stream: StreamId, code: HttpErrorCode) {
        self.notify(Some(stream), |observer| observer.peer_reset(stream, code));
    }

    pub(super) fn peer_goaway(&self, last_good_stream: StreamId) {
        self.notify(None, |observer| observer.peer_goaway(last_good_stream));
    }

    pub(super) fn ingress_message(&self, stream: StreamId) {
        self.notify(Some(stream), |observer| observer.ingress_message(stream));
    }

    pub(super) fn ingress_error(&self, stream: Option<StreamId>) {
        self.notify(stream, |observer| observer.ingress_error(stream));
    }

    pub(super) fn request_end(&self, stream: StreamId) {
        self.notify(Some(stream), |observer| observer.request_end(stream));
    }

    pub(super) fn stream_retired(&self, stream: StreamId) {
        self.notify(Some(stream), |observer| observer.stream_retired(stream));
    }

    pub(super) fn drain_started(&self, drain: OwnedUpstreamDrain) {
        self.notify(None, |observer| observer.drain_started(drain));
    }

    pub(super) fn connection_failed(&self) {
        self.notify(None, |observer| observer.connection_failed());
    }

    pub(super) fn transport_eof(&self) {
        self.notify(None, |observer| observer.transport_eof());
    }

    pub(super) fn ping_timeout(&self) {
        self.notify(None, |observer| observer.ping_timeout());
    }

    pub(super) fn session_destroyed(&self) {
        if !self.destroyed.replace(true) {
            self.notify(None, |observer| observer.session_destroyed());
        }
    }

    pub(super) fn close(&self, error: HttpError) {
        let changed = {
            let mut closed = self.closed.borrow_mut();
            if closed.is_none() {
                *closed = Some(error.clone());
                true
            } else {
                false
            }
        };
        let observer = changed.then(|| self.observer.borrow().clone()).flatten();
        let queued = std::mem::take(&mut *self.queued.borrow_mut());
        if !changed && queued.is_empty() {
            return;
        }
        let mut panic = None;
        for mut submission in queued {
            self.contain_callback(&mut panic, PanicSite::Submission, None, || {
                submission.refuse(error.clone())
            });
        }
        if let Some(observer) = observer {
            self.contain_callback(&mut panic, PanicSite::UpstreamObserver, None, || {
                observer.admission_closed()
            });
        }
        self.contain_callback(&mut panic, PanicSite::Transport, None, || self.ready.wake());
        finish_panic(panic);
    }
}

fn finish_panic(panic: Option<PanicPayload>) {
    if let Some(panic) = panic {
        if std::thread::panicking() {
            discard_panic(panic);
        } else {
            resume_unwind(panic);
        }
    }
}

/// Owner-local upstream admission and connection lifetime controls.
#[derive(Clone)]
pub struct OwnedH2UpstreamHandle {
    control: Rc<Control>,
    admission: Rc<Admission>,
}

impl OwnedH2UpstreamHandle {
    pub fn available_capacity(&self) -> u32 {
        if self.control.cancel.get() || self.control.complete.get() {
            0
        } else {
            self.admission.available()
        }
    }

    /// The code of the peer GOAWAY that closed admission, if admission was still open when it
    /// arrived. Set before the observer's `admission_closed` runs.
    pub fn peer_goaway(&self) -> Option<HttpErrorCode> {
        self.admission.peer_goaway.get()
    }

    /// Reservations and streams holding an admission slot. `available_capacity` subtracts this
    /// from the stream limit.
    pub fn admitted_streams(&self) -> u32 {
        self.admission.used.get()
    }

    /// Whether a reservation or a committed exchange is outstanding, whatever
    /// admission reports. An unread exchange counts until it retires, also
    /// after its admission slot was released or the connection started draining.
    pub fn has_outstanding_requests(&self) -> bool {
        self.admission.used.get() != 0 || self.admission.live_exchanges.get() != 0
    }

    pub fn reserve_request(&self) -> Result<OwnedH2UpstreamReservation, HttpError> {
        if self.available_capacity() == 0
            || self.control.complete.get()
            || self.control.cancel.get()
        {
            return Err(failure(
                HttpErrorCode::REFUSED_STREAM,
                b"owned upstream admission is unavailable",
            ));
        }
        let used = self
            .admission
            .used
            .get()
            .checked_add(1)
            .expect("bounded reservation count");
        let wake = self.admission.transaction_started();
        self.admission.used.set(used);
        self.control.idle.set(false);
        let reservation = OwnedH2UpstreamReservation {
            admission: Rc::clone(&self.admission),
            active: true,
        };
        if wake {
            self.admission.ready.wake();
        }
        Ok(reservation)
    }

    pub fn set_observer(&self, observer: Rc<dyn OwnedUpstreamObserver>) -> Result<(), HttpError> {
        if self.control.complete.get() || self.admission.observer.borrow().is_some() {
            return Err(failure(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"owned upstream observer is already installed or session finished",
            ));
        }
        *self.admission.observer.borrow_mut() = Some(Rc::clone(&observer));
        if self.admission.closed.borrow().is_some() {
            observer.admission_closed();
        }
        Ok(())
    }

    pub fn is_finished(&self) -> bool {
        self.control.complete.get()
    }

    /// Whether admission is closed: the connection is draining, cancelled or
    /// finished, the peer sent GOAWAY, or its worker is cancelled. A stream
    /// limit of zero is not a closure.
    pub fn is_admission_closed(&self) -> bool {
        self.control.complete.get()
            || self.control.cancel.get()
            || self.admission.closed.borrow().is_some()
            || self.admission.context.is_cancelled()
    }

    /// Whether the live session has no outstanding work. Response consumers, upload
    /// retirement and native writes count as work.
    pub fn is_idle(&self) -> bool {
        !self.is_finished() && self.control.idle.get() && self.admission.used.get() == 0
    }

    pub fn close_when_idle(&self) -> Result<bool, HttpError> {
        if self.is_finished() {
            return Ok(false);
        }
        let changed = !self.control.drain.replace(true);
        self.admission.close(failure(
            HttpErrorCode::REFUSED_STREAM,
            b"owned upstream connection is draining",
        ));
        self.control.ready.wake();
        Ok(changed)
    }

    pub fn cancel(&self) {
        self.control.cancel.set(true);
        self.control.idle.set(false);
        self.control.ready.wake();
    }
}

/// One bounded admission slot, returned exactly once if it is not committed.
pub struct OwnedH2UpstreamReservation {
    admission: Rc<Admission>,
    active: bool,
}

/// What releases a submission's waiter.
enum ResponseWait {
    Commitment,
    /// The first published head or the response's end, with the request producer's
    /// completion when the submitter's deadline observes it.
    FirstHead(Option<IngressCompletion>),
}

impl OwnedH2UpstreamReservation {
    /// Submits a request whose response resolves to an unread `HttpResponseSource`.
    pub fn submit_exclusive(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
    ) -> OwnedH2ExclusiveSubmission {
        OwnedH2ExclusiveSubmission(self.submit(headers, source, cancellation))
    }

    /// Submits a request as `submit_exclusive` does, but resolves only once its first response
    /// head is published.
    ///
    /// Codec commitment alone does not resolve it. An informational head also resolves it and
    /// stays queued in the original source for the caller to drain. A response that ends or is
    /// reset before any head also resolves it, with the same result, source outcome and wire
    /// behavior as an ordinary submission. Upload, source and transport-write retirement are
    /// independent of it. The caller remains responsible for timeouts while waiting, including
    /// any timeout that starts at the request producer's EOM.
    ///
    /// A caller whose deadline depends on the request producer's completion passes it as
    /// `producer_completion`, unless that producer has already succeeded. The outcome is
    /// first-wins, so a producer that succeeded cannot fail afterwards. Until the caller takes
    /// the response, or the response ends before the producer fails, an upload that fails after
    /// the producer failed selects the producer's error and resets with its cancellation code.
    /// That matches what the caller's deadline selects when it runs first. Otherwise a failed
    /// upload takes the session's upload-failure reset.
    ///
    /// Dropping the submission after commitment and before it resolves cancels the request
    /// with `CANCEL`, as dropping the response of an ordinary submission does. Before
    /// commitment, dropping it behaves as for an ordinary submission.
    pub fn submit_with_response_interest(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
        producer_completion: Option<IngressCompletion>,
    ) -> OwnedH2ExclusiveSubmission {
        OwnedH2ExclusiveSubmission(self.submit_impl(
            headers,
            source,
            cancellation,
            ResponseWait::FirstHead(producer_completion),
        ))
    }

    /// Takes the already-read request head and its original body-only source.
    /// The returned future acknowledges codec commitment, not a native write.
    pub fn submit(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
    ) -> OwnedH2UpstreamSubmission {
        self.submit_impl(headers, source, cancellation, ResponseWait::Commitment)
    }

    fn submit_impl(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
        wait: ResponseWait,
    ) -> OwnedH2UpstreamSubmission {
        let (response_interest, producer) = match wait {
            ResponseWait::Commitment => (false, None),
            ResponseWait::FirstHead(completion) => (true, completion),
        };
        let source = source.into();
        let admission = Rc::clone(&self.admission);
        let status = Rc::new(RequestStatus {
            admission: Rc::clone(&admission),
            stream: Cell::new(None),
            ingress: RefCell::new(None),
            counted: Cell::new(false),
            released: Cell::new(false),
            cancellation,
            error: RefCell::new(None),
            response: RefCell::new(None),
            response_ready: Cell::new(false),
            response_interest,
            response_published: Cell::new(false),
            response_observation_attached: Cell::new(false),
            response_observer: RefCell::new(None),
            delivered: Cell::new(false),
            awaiting_delivery: Cell::new(true),
            released_undelivered: Cell::new(false),
            waiter: RefCell::new(None),
            wake: RefCell::new(None),
            response_head: Cell::new(false),
            unprocessed: Cell::new(false),
            sequence: Cell::new(None),
            completion: UpstreamCompletionState::default(),
        });
        let cancellation_wake = if status.cancellation.can_be_cancelled() {
            let mut registration = status.cancellation.wake_registration();
            registration.update_waker(&admission.submission_waker);
            Some(registration)
        } else {
            None
        };
        let mut submission = Submission {
            cancellation_wake,
            reservation: Some(self),
            headers: Some(headers),
            source: Some(source),
            producer,
            status: Rc::clone(&status),
        };
        let result = OwnedH2UpstreamSubmission {
            status,
            complete: false,
        };
        let closed = admission.closed.borrow().clone();
        if let Some(error) = closed {
            submission.refuse(error);
        } else {
            admission.queued.borrow_mut().push_back(submission);
            admission.ready.wake();
        }
        result
    }
}

impl Drop for OwnedH2UpstreamReservation {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.admission.transaction_ended();
            let mut panic = None;
            capture(&mut panic, || self.admission.release(None, None));
            finish_panic(panic);
        }
    }
}

/// A cancellation-safe acknowledgment of the driver's request commitment.
pub struct OwnedH2UpstreamSubmission {
    status: Rc<RequestStatus>,
    complete: bool,
}

impl OwnedH2UpstreamSubmission {
    /// Cancels the request. Only the first explicit cause, such as a caller's route timeout,
    /// is kept.
    pub fn cancel(&self, error: HttpError) {
        self.status.cancel(error);
    }

    /// When the driver removes this request's stream, or refuses this submission before
    /// commit, after that cleanup. A panic that the driver observes in the request's upload
    /// or retirement cleanup, or in a response observer that the driver runs, leaves it
    /// unconfirmed; removal before the transport flushed still confirms it. An observer that
    /// is delivered an already-published result in a caller's call panics to that caller
    /// instead.
    pub fn completion(&self) -> ExchangeCompletion {
        RequestStatus::completion(&self.status)
    }

    fn poll_response(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<OwnedH2ExclusiveResponse, HttpError>> {
        if self.status.response_ready.get() {
            if let Some(error) = self.status.selected_error() {
                self.status.fail(error);
            }
            if !self.status.response_interest
                || self.status.response_published.get()
                || self.status.error.borrow().is_some()
            {
                let response = self
                    .status
                    .response
                    .borrow_mut()
                    .take()
                    .expect("submission acknowledgment is consumed once");
                self.status.delivered.set(true);
                self.complete = true;
                self.status.retire_delivery_wait(if response.is_ok() {
                    OwnedSubmissionRetirement::ResponseTaken
                } else {
                    OwnedSubmissionRetirement::ErrorTaken
                });
                return Poll::Ready(response.map(|(stream, source)| OwnedH2ExclusiveResponse {
                    stream,
                    source,
                    control: OwnedH2UpstreamRequest(Rc::clone(&self.status)),
                }));
            }
        }
        let previous = {
            let mut waiter = self.status.waiter.borrow_mut();
            if waiter
                .as_ref()
                .is_some_and(|waiter| waiter.will_wake(context.waker()))
            {
                None
            } else {
                waiter.replace(context.waker().clone())
            }
        };
        drop(previous);
        Poll::Pending
    }
}

impl Future for OwnedH2UpstreamSubmission {
    type Output = Result<OwnedH2UpstreamResponse, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().poll_response(context).map(|result| {
            result.map(|response| OwnedH2UpstreamResponse {
                stream: response.stream,
                source: response.source.into_source_owner(),
                control: response.control,
            })
        })
    }
}

/// A pending exclusive submission that resolves to an [`OwnedH2ExclusiveResponse`].
/// Ordinary submissions resolve at codec commitment. Response-interest
/// submissions also wait for the first published response head or the
/// response's end.
pub struct OwnedH2ExclusiveSubmission(OwnedH2UpstreamSubmission);

impl OwnedH2ExclusiveSubmission {
    /// Same as [`OwnedH2UpstreamSubmission::cancel`].
    pub fn cancel(&self, error: HttpError) {
        self.0.cancel(error);
    }

    /// The ordinary submission's completion.
    pub fn completion(&self) -> ExchangeCompletion {
        self.0.completion()
    }
}

impl Future for OwnedH2ExclusiveSubmission {
    type Output = Result<OwnedH2ExclusiveResponse, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().0.poll_response(context)
    }
}

/// A committed request's unread response source and its request control.
pub struct OwnedH2ExclusiveResponse {
    pub stream: StreamId,
    pub source: HttpResponseSource,
    pub control: OwnedH2UpstreamRequest,
}

impl OwnedH2UpstreamSubmission {
    #[cold]
    #[inline(never)]
    fn cancel_unresolved(&mut self) {
        let error = if self.status.response_interest && self.status.response_ready.get() {
            HttpError::new(HttpErrorCode::CANCEL)
        } else {
            failure(
                HttpErrorCode::CORO_CANCELLED,
                b"request submission was dropped",
            )
        };
        let mut panic = None;
        capture(&mut panic, || self.status.cancel(error.clone()));
        // A ready but unclaimed raw source must not hold its own cancellation fence.
        capture(&mut panic, || self.status.fail(error));
        capture(&mut panic, || {
            self.status
                .retire_delivery_wait(OwnedSubmissionRetirement::Dropped)
        });
        finish_panic(panic);
    }
}

impl Drop for OwnedH2UpstreamSubmission {
    fn drop(&mut self) {
        if !self.complete {
            self.cancel_unresolved();
        }
    }
}

/// A committed request's response source and its request control.
pub struct OwnedH2UpstreamResponse {
    pub stream: StreamId,
    pub source: HttpStreamSourceOwner,
    pub control: OwnedH2UpstreamRequest,
}

impl OwnedH2UpstreamResponse {
    /// Converts the original response to the generic source interface without reading it.
    pub fn into_source_parts(self) -> (StreamId, HttpSourceHolder, OwnedH2UpstreamRequest) {
        (self.stream, self.source.into_source_holder(), self.control)
    }
}

#[derive(Clone)]
pub struct OwnedH2UpstreamRequest(Rc<RequestStatus>);

impl OwnedH2UpstreamRequest {
    pub fn capacity_released(&self) -> bool {
        self.0.released.get()
    }

    /// Cancels and resets an unfinished request. Only the first explicit cause is kept. Has no
    /// effect once `capacity_released()` is true, because the exchange has ended.
    pub fn cancel(&self, error: HttpError) {
        if self.capacity_released() {
            return;
        }
        self.0.cancel(error);
    }

    /// The submission's completion: when the driver removes this request's stream.
    pub fn completion(&self) -> ExchangeCompletion {
        RequestStatus::completion(&self.0)
    }

    /// Attaches one response observer, or immediately delivers an already-published result.
    /// Callbacks run outside request-state borrows. Repeated attachment is rejected.
    pub fn observe_response(
        &self,
        observer: Box<dyn OwnedResponseObserver>,
    ) -> Result<(), HttpError> {
        if self.0.response_observation_attached.get() {
            return Err(failure(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"response observation is already attached",
            ));
        }
        let completed = self
            .0
            .ingress
            .borrow()
            .as_ref()
            .and_then(IngressCompletion::snapshot);
        if let Some(completed) = completed {
            self.0.response_observation_attached.set(true);
            observer.response_complete(completed);
            return Ok(());
        }
        let wake = self
            .0
            .wake
            .borrow()
            .clone()
            .filter(|wake| wake.live.load(Ordering::Acquire));
        let Some(wake) = wake else {
            return Err(failure(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"response observation requires a live stream",
            ));
        };
        self.0.response_observation_attached.set(true);
        *self.0.response_observer.borrow_mut() = Some(observer);
        wake.schedule();
        Ok(())
    }
}

impl OwnedRequestProgressExt for OwnedH2UpstreamSubmission {
    fn request_unprocessed(&self) -> bool {
        self.status.unprocessed.get()
    }

    fn sequence_number(&self) -> Option<u64> {
        self.status.sequence.get()
    }
}

impl OwnedRequestProgressExt for OwnedH2ExclusiveSubmission {
    fn request_unprocessed(&self) -> bool {
        self.0.request_unprocessed()
    }

    fn sequence_number(&self) -> Option<u64> {
        self.0.sequence_number()
    }
}

impl OwnedRequestProgressExt for OwnedH2UpstreamRequest {
    fn request_unprocessed(&self) -> bool {
        self.0.unprocessed.get()
    }

    fn sequence_number(&self) -> Option<u64> {
        self.0.sequence.get()
    }
}

pub(super) struct RequestStatus {
    admission: Rc<Admission>,
    stream: Cell<Option<StreamId>>,
    ingress: RefCell<Option<IngressCompletion>>,
    counted: Cell<bool>,
    released: Cell<bool>,
    cancellation: CancellationToken,
    error: RefCell<Option<HttpError>>,
    response: RefCell<Option<Result<(StreamId, HttpResponseSource), HttpError>>>,
    response_ready: Cell<bool>,
    response_interest: bool,
    response_published: Cell<bool>,
    response_observation_attached: Cell<bool>,
    response_observer: RefCell<Option<Box<dyn OwnedResponseObserver>>>,
    delivered: Cell<bool>,
    awaiting_delivery: Cell<bool>,
    released_undelivered: Cell<bool>,
    waiter: RefCell<Option<Waker>>,
    wake: RefCell<Option<Arc<StreamWake>>>,
    /// A response head arrived.
    response_head: Cell<bool>,
    /// The request was rejected before commit because its connection's admission closed, or
    /// the peer refused its stream before any response head.
    unprocessed: Cell<bool>,
    /// The number of earlier commits on the connection, fixed at commit or at a refusal
    /// before commit.
    sequence: Cell<Option<u64>>,
    pub(super) completion: UpstreamCompletionState,
}

impl RequestStatus {
    fn completion(status: &Rc<Self>) -> ExchangeCompletion {
        upstream_completion(Rc::clone(status), |status| &status.completion)
    }

    pub(super) fn ingress_succeeded(&self) -> bool {
        self.ingress
            .borrow()
            .as_ref()
            .is_some_and(|receipt| matches!(receipt.snapshot(), Some(Ok(_))))
    }

    pub(super) fn selected_error(&self) -> Option<HttpError> {
        if let Some(error) = &*self.error.borrow() {
            return Some(clone_selected_error(error));
        }
        self.cancellation.is_cancellation_requested().then(|| {
            failure(
                HttpErrorCode::CORO_CANCELLED,
                b"request body production cancelled",
            )
        })
    }

    /// Whether `selected_error` would return a cause, without cloning it.
    pub(super) fn cause_selected(&self) -> bool {
        self.error.borrow().is_some() || self.cancellation.is_cancellation_requested()
    }

    /// Whether the response's source already failed. A stream read timeout, for example, fails
    /// it before the driver applies that failure.
    fn response_failed(&self) -> bool {
        self.ingress
            .borrow()
            .as_ref()
            .is_some_and(|receipt| matches!(receipt.snapshot(), Some(Err(_))))
    }

    /// Returns the error that a peer reset of the request's stream applies, and whether the
    /// request failed unprocessed.
    ///
    /// The error is the request's selected cause, or else `reset`. `refusal` means the stream's
    /// first reset is the peer's `REFUSED_STREAM`, or a GOAWAY with a last-stream-id below the
    /// stream. A refusal before any response head, selected cause or response-source failure
    /// fails the request unprocessed and makes `reset` its selected cause, so a later cancel
    /// cannot replace it. The cause is sampled once for both results, because a cancellation can
    /// arrive from another thread.
    pub(super) fn peer_reset_error(
        &self,
        refusal: bool,
        reset: impl FnOnce() -> HttpError,
    ) -> (HttpError, bool) {
        let selected = self.selected_error();
        #[cfg(test)]
        if refusal {
            crate::experimental::refusal_cause_sampled();
        }
        if let Some(selected) = selected {
            return (selected, false);
        }
        let reset = reset();
        if !refusal || self.response_head.get() || self.response_failed() {
            return (reset, false);
        }
        self.unprocessed.set(true);
        (self.error.borrow_mut().get_or_insert(reset).clone(), true)
    }

    /// Records the arrival of a response head, which also publishes the response.
    pub(super) fn response_head_arrived(&self) {
        self.response_head.set(true);
        self.publish_response();
    }

    fn cancel(&self, error: HttpError) {
        self.error.borrow_mut().get_or_insert(error);
        let wake = self.wake.borrow().clone();
        if let Some(wake) = wake {
            wake.schedule();
        } else {
            self.admission.ready.wake();
        }
    }

    fn notify(&self) {
        let waiter = self.waiter.borrow_mut().take();
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    fn fail(&self, error: HttpError) {
        let error = {
            let mut selected = self.error.borrow_mut();
            selected.get_or_insert(error).clone()
        };
        if !self.delivered.get() {
            let old = self.response.borrow_mut().replace(Err(error));
            self.response_ready.set(true);
            let mut panic = None;
            capture(&mut panic, || drop(old));
            capture(&mut panic, || self.notify());
            finish_panic(panic);
        }
    }

    fn acknowledge(&self, stream: StreamId, source: HttpResponseSource) {
        assert!(!self.response_ready.get(), "request is acknowledged once");
        *self.response.borrow_mut() = Some(Ok((stream, source)));
        self.response_ready.set(true);
        if !self.response_interest || self.response_published.get() {
            self.notify();
        }
    }

    /// Releases a response-interest waiter once its source holds a first head or a
    /// terminal outcome, which the caller then reads from the source.
    pub(super) fn publish_response(&self) {
        if self.response_interest
            && !self.response_published.replace(true)
            && self.response_ready.get()
        {
            self.notify();
        }
    }

    pub(super) fn release(&self) {
        if self.counted.replace(false) {
            self.released.set(true);
            let undelivered = self
                .awaiting_delivery
                .get()
                .then_some(&self.released_undelivered);
            self.admission.release(self.stream.get(), undelivered);
        }
    }

    fn retire_delivery_wait(&self, retirement: OwnedSubmissionRetirement) {
        self.awaiting_delivery.set(false);
        if self.released_undelivered.replace(false) {
            let observer = self.admission.observer.borrow().clone();
            if let Some(observer) = observer {
                observer.released_submission_retired(
                    self.stream
                        .get()
                        .expect("a released submission has a stream"),
                    retirement,
                );
            }
        }
    }
}

struct SubmissionWake(Arc<ReadyQueue>);

impl Wake for SubmissionWake {
    fn wake(self: Arc<Self>) {
        self.0.wake();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.wake();
    }
}

struct Submission {
    cancellation_wake: Option<CancellationWakeRegistration>,
    reservation: Option<OwnedH2UpstreamReservation>,
    headers: Option<HttpHeaderEvent>,
    source: Option<HttpBodySource>,
    producer: Option<IngressCompletion>,
    status: Rc<RequestStatus>,
}

impl Submission {
    /// Rejects the submission because its connection's admission closed before commit. Unless
    /// its consumer selected a cause, the request failed unprocessed. The cause is sampled once
    /// for both, because a cancellation can arrive from another thread.
    fn refuse(&mut self, error: HttpError) {
        let selected = self.status.selected_error();
        #[cfg(test)]
        crate::experimental::refusal_cause_sampled();
        let error = selected.unwrap_or_else(|| {
            self.status.unprocessed.set(true);
            self.status
                .sequence
                .set(Some(self.status.admission.committed.get()));
            error
        });
        self.reject_selected(error);
    }

    fn reject(&mut self, error: HttpError) {
        let error = self.status.selected_error().unwrap_or(error);
        self.reject_selected(error);
    }

    fn reject_selected(&mut self, error: HttpError) {
        let mut panic = None;
        capture(&mut panic, || self.status.fail(error.clone()));
        if let Some(headers) = self.headers.as_mut() {
            for registration in headers.byte_event_registrations_slice_mut() {
                capture(&mut panic, || registration.cancel(&error, None));
            }
        }
        capture(&mut panic, || drop(self.headers.take()));
        if let Some(source) = self.source.as_mut() {
            capture(&mut panic, || source.clear(Some(error.code())));
        }
        capture(&mut panic, || drop(self.source.take()));
        capture(&mut panic, || drop(self.cancellation_wake.take()));
        capture(&mut panic, || drop(self.reservation.take()));
        self.status.completion.signal(&mut panic);
        finish_panic(panic);
    }
}

impl Drop for Submission {
    fn drop(&mut self) {
        if self.reservation.is_some() {
            self.reject(failure(
                HttpErrorCode::CORO_CANCELLED,
                b"request handoff retired before commitment",
            ));
        }
    }
}

#[cold]
#[inline(never)]
fn clone_selected_error(error: &HttpError) -> HttpError {
    error.clone()
}

#[cold]
#[inline(never)]
fn admission_closed_egress_error(error: &HttpError) -> (HttpError, H2ErrorCode) {
    let error = error.clone();
    let wire = http_error_code_to_h2_error_code(error.code(), false);
    (error, wire)
}

pub(super) fn cancellation_wire_code(code: HttpErrorCode) -> H2ErrorCode {
    let code = crate::session::source_complete_reset_code(code);
    let code = if code == HttpErrorCode::NO_ERROR {
        HttpErrorCode::CANCEL
    } else {
        code
    };
    http_error_code_to_h2_error_code(code, false)
}

pub(super) struct Exchange {
    pub(super) status: Rc<RequestStatus>,
    transfer: Option<HttpBodyTransfer>,
    unused_source: Option<HttpBodySource>,
    resume: Option<roxygen_core::events::ResumeFuture>,
    production_complete: bool,
    cancellation_wake: Option<CancellationWakeRegistration>,
    response_observer: Option<Box<dyn OwnedResponseObserver>>,
    /// The supplied request producer's completion while its failure can still be selected.
    producer: Option<IngressCompletion>,
}

impl Exchange {
    pub(super) fn poll_response_observer(&mut self, context: &mut Context<'_>) {
        if self.response_observer.is_none() {
            self.response_observer = self.status.response_observer.borrow_mut().take();
        }
        let Some(observer) = self.response_observer.as_mut() else {
            self.retire_producer_watch();
            return;
        };
        let completed = self
            .status
            .ingress
            .borrow()
            .as_ref()
            .and_then(IngressCompletion::snapshot);
        let completed = match completed {
            Some(completed) => completed,
            None => match observer.poll_deadline(context) {
                Poll::Ready(error) => Err(error),
                Poll::Pending => return,
            },
        };
        self.response_observer
            .take()
            .expect("a polled response observer is owned")
            .response_complete(completed);
    }

    /// Stops watching the supplied producer once it has succeeded, which is terminal, or
    /// once the response ended before the producer failed, which is when a caller's deadline
    /// observer would also finish.
    fn retire_producer_watch(&mut self) {
        let Some(producer) = &self.producer else {
            return;
        };
        let retire = match producer.snapshot() {
            Some(Ok(_)) => true,
            Some(Err(_)) => false,
            None => self
                .status
                .ingress
                .borrow()
                .as_ref()
                .is_some_and(|ingress| ingress.snapshot().is_some()),
        };
        if retire {
            self.producer = None;
        }
    }

    /// Selects the supplied request producer's failure for an upload that failed before
    /// the submitter took the response and before the response ended.
    fn select_producer_failure(&self) -> Option<HttpError> {
        if self.status.delivered.get() {
            return None;
        }
        let Some(Err(error)) = self.producer.as_ref().and_then(IngressCompletion::snapshot) else {
            return None;
        };
        Some(self.status.error.borrow_mut().get_or_insert(error).clone())
    }

    fn retire_response_observer(&mut self) {
        let observer = self
            .response_observer
            .take()
            .or_else(|| self.status.response_observer.borrow_mut().take());
        if let Some(observer) = observer {
            let completed = self
                .status
                .ingress
                .borrow()
                .as_ref()
                .and_then(IngressCompletion::snapshot);
            if let Some(completed) = completed {
                observer.response_complete(completed);
            }
        }
    }

    pub(super) fn egress_error(&self, headers_committed: bool) -> Option<(HttpError, H2ErrorCode)> {
        if let Some(error) = self.status.selected_error() {
            let wire = cancellation_wire_code(error.code());
            return Some((error, wire));
        }
        if headers_committed {
            return None;
        }
        self.status
            .admission
            .closed
            .borrow()
            .as_ref()
            .map(admission_closed_egress_error)
    }

    pub(super) fn cancel(&mut self, error: &HttpError) {
        let retirement = self
            .transfer
            .as_mut()
            .map(|transfer| transfer.prepare_stop_and_clear(error.clone()));
        let mut panic = None;
        if !self.status.response_ready.get() || self.status.selected_error().is_some() {
            capture(&mut panic, || self.status.fail(error.clone()));
        } else {
            capture(&mut panic, || self.status.publish_response());
        }
        if let Some(source) = self.unused_source.as_mut() {
            capture(&mut panic, || source.clear(Some(error.code())));
        }
        capture(&mut panic, || drop(self.unused_source.take()));
        if let Some(retirement) = retirement {
            if let Err(payload) = retirement.retire() {
                retain_panic(&mut panic, payload);
            }
        }
        if let Some(transfer) = self.transfer.as_mut() {
            capture(&mut panic, || transfer.drop_pending_read());
        }
        capture(&mut panic, || drop(self.resume.take()));
        capture(&mut panic, || drop(self.cancellation_wake.take()));
        capture(&mut panic, || drop(self.transfer.take()));
        self.production_complete = true;
        capture(&mut panic, || self.retire_response_observer());
        if panic.is_some() {
            self.status.completion.mark_unconfirmed();
        }
        finish_panic(panic);
    }

    fn poll_upload(
        &mut self,
        context: &mut Context<'_>,
        control: &Control,
    ) -> Result<Option<HttpBodyEvent>, HttpError> {
        if self.production_complete {
            return Ok(None);
        }
        if let Some(resume) = &mut self.resume {
            match resume.as_mut().poll(context) {
                Poll::Pending => return Ok(None),
                Poll::Ready(roxygen_core::events::ResumeStatus::Cancelled) => {
                    return Err(failure(
                        HttpErrorCode::CORO_CANCELLED,
                        b"request body resume cancelled",
                    ));
                }
                Poll::Ready(_) => {
                    self.resume.take();
                }
            }
            if control.cancel.get()
                || self.status.admission.context.is_cancelled()
                || self.status.selected_error().is_some()
            {
                return Ok(None);
            }
        }
        let transfer = self
            .transfer
            .as_mut()
            .expect("unfinished upload retains its transfer");
        match transfer.poll_resume(context) {
            Poll::Pending => return Ok(None),
            Poll::Ready(Some(roxygen_core::events::ResumeStatus::Cancelled)) => {
                return Err(failure(
                    HttpErrorCode::CORO_CANCELLED,
                    b"request body resume cancelled",
                ));
            }
            Poll::Ready(Some(_)) => {
                if control.cancel.get()
                    || self.status.admission.context.is_cancelled()
                    || self.status.selected_error().is_some()
                {
                    return Ok(None);
                }
            }
            Poll::Ready(None) => {}
        }
        let Poll::Ready(result) =
            transfer.poll_read_body_event(context, UPLOAD_BYTES as u32, &self.status.cancellation)
        else {
            return Ok(None);
        };
        let event = result?;
        self.production_complete = event.eom();
        Ok(Some(event))
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        let mut panic = None;
        if !self.production_complete {
            capture(&mut panic, || {
                self.cancel(&failure(
                    HttpErrorCode::CORO_CANCELLED,
                    b"upstream upload owner retired",
                ))
            });
        }
        if let Some(transfer) = self.transfer.as_mut() {
            capture(&mut panic, || transfer.drop_pending_read());
        }
        capture(&mut panic, || drop(self.resume.take()));
        capture(&mut panic, || drop(self.cancellation_wake.take()));
        capture(&mut panic, || drop(self.transfer.take()));
        capture(&mut panic, || drop(self.unused_source.take()));
        self.status.admission.live_exchanges.set(
            self.status
                .admission
                .live_exchanges
                .get()
                .checked_sub(1)
                .expect("one committed exchange is live"),
        );
        self.status.admission.transaction_ended();
        capture(&mut panic, || self.status.release());
        capture(&mut panic, || self.status.publish_response());
        capture(&mut panic, || self.retire_response_observer());
        if panic.is_some() {
            self.status.completion.mark_unconfirmed();
        }
        finish_panic(panic);
    }
}

struct UpstreamApplication;
enum NoExchange {}

impl OwnedApplication for UpstreamApplication {
    type Exchange = NoExchange;

    fn new_exchange(&self, _stream: StreamId, _ingress: IngressCompletion) -> NoExchange {
        unreachable!("upstream responses cannot admit downstream application exchanges")
    }
}

impl OwnedExchange for NoExchange {
    fn request(&mut self, _head: Box<HttpMessage>, _body: HttpStreamSourceOwner, _eom: bool) {
        match *self {}
    }
    fn poll_headers(
        &mut self,
        _context: &mut Context<'_>,
    ) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        match *self {}
    }
    fn poll_body(
        &mut self,
        _context: &mut Context<'_>,
        _maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        match *self {}
    }
    fn cancel(&mut self, _error: &HttpError, _peer: bool) {
        match *self {}
    }
    fn response_complete(&mut self) {
        match *self {}
    }
    fn complete(self) {
        match self {}
    }
}

/// An upstream (client) HTTP/2 session on the same owned driver as `OwnedH2Session`.
///
/// It supports `SessionConfig::deliver_ingress_before_abort`, which the downstream role
/// rejects. A response whose stream or connection fails keeps its received head and body
/// events for its reader, ahead of the error. A cancel by the request's consumer (a `cancel`
/// call, a dropped submission or the cancellation token) discards them, as
/// `UniplexStreamAbort` does.
pub struct OwnedH2UpstreamSession(Option<Driver<UpstreamApplication, true>>);

/// A session dropped unrun is abandoned as a run would be.
impl Drop for OwnedH2UpstreamSession {
    fn drop(&mut self) {
        if let Some(driver) = self.0.take() {
            driver.abandon(false);
        }
    }
}

impl OwnedH2UpstreamSession {
    /// Creates the upstream session.
    ///
    /// When `read_timeout` expires, the connection drains. `write_timeout` bounds a stalled
    /// transport write and an upload's wait for flow-control credit. `stream_read_timeout`
    /// bounds each wait for response data, starting at the request's EOM. Returns an error for
    /// options the upstream driver does not support, such as
    /// `Http2SessionConfig::abort_streams_on_eof`, `exact_method_tokens`,
    /// `verbatim_http2_header_values`, stats, or SETTINGS that leave push enabled.
    pub fn new(options: OwnedH2Options) -> Result<(Self, OwnedH2UpstreamHandle), HttpError> {
        let (session, handle) =
            Driver::<UpstreamApplication, true>::new(UpstreamApplication, options)?;
        let admission = Rc::clone(
            handle
                .0
                .upstream
                .as_ref()
                .expect("upstream session has admission"),
        );
        Ok((
            Self(Some(session)),
            OwnedH2UpstreamHandle {
                control: handle.0,
                admission,
            },
        ))
    }

    /// Runs the session to completion inside the caller's registered worker cleanup scope (see
    /// `WorkerContext::register_scope`).
    ///
    /// The run never resumes a callback panic. A panic that aborts the connection is counted in
    /// the worker's `WorkerPollStats`, and the run returns `Err` once native I/O has joined.
    ///
    /// Dropping the run after its first poll and before it completes panics, outside a forced
    /// worker teardown, because its native I/O has not joined. To stop early, call the handle's
    /// `cancel` and poll the run to completion. Dropping the session or its run before the first
    /// poll does not panic.
    pub fn run(mut self) -> impl Future<Output = Result<RunSummary, HttpError>> {
        self.0
            .take()
            .expect("an unrun session holds its driver")
            .run()
    }

    /// Replaces the per-session random stream-table seed with a fixed one.
    #[cfg(test)]
    pub(crate) fn with_stream_seed(mut self, seed: u64) -> Self {
        let driver = self.0.take().expect("an unrun session holds its driver");
        Self(Some(driver.with_stream_seed(seed)))
    }

    /// Whether the session built a flood-limit counter.
    #[cfg(test)]
    pub(crate) fn limits_rates(&self) -> bool {
        self.0.as_ref().is_some_and(Driver::limits_rates)
    }
}

impl<A, const UPSTREAM: bool> Driver<A, UPSTREAM>
where
    A: OwnedApplication,
    A::Exchange: ExchangeStorage<UPSTREAM>,
{
    /// `None` when admission stayed open and no queued submission was taken.
    #[inline]
    pub(super) fn poll_upstream_submission(&mut self) -> Option<bool> {
        let escalate = self
            .connection
            .state
            .control
            .upstream
            .as_ref()?
            .escalate_drain
            .get();
        if escalate {
            self.drain_after_observer_panic();
        }
        let admission = self.connection.state.control.upstream.as_ref()?;
        // A release inside this poll replaced its wake with this turn's progress.
        let released = admission.release_pending.replace(false);
        // A parse that stopped at a partial trailing frame leaves the EOF for the next
        // turn. Admission stays open until that turn reports it, and queued work does
        // not commit in between. A failure or a cancellation still closes it below.
        if self.eof && !self.eof_processed && self.failure.fatal.is_none() && !self.cancelled() {
            return Some(released);
        }
        if self.eof
            || self.connection.state.draining
            || self.cancelled()
            || self.failure.fatal.is_some()
        {
            self.close_upstream_admission(admission);
            return Some(released);
        }
        if admission.queued.borrow().is_empty() {
            return released.then_some(true);
        }
        (self.submit_upstream() || released).then_some(true)
    }

    /// Drains the session after its observer panicked inside the driver's poll, as a caller's
    /// drain does, but leaves the caller's `close_when_idle` request unset, so that call still
    /// reports a change.
    #[cold]
    #[inline(never)]
    fn drain_after_observer_panic(&mut self) {
        if let Some(admission) = &self.connection.state.control.upstream {
            admission.escalate_drain.set(false);
        }
        if !self.connection.state.draining && self.failure.fatal.is_none() && !self.eof {
            self.start_drain(DrainTrigger::Local);
        }
    }

    #[cold]
    pub(super) fn close_upstream_admission(&self, admission: &Admission) {
        let error = self.failure.fatal.clone().unwrap_or_else(|| {
            if self.cancelled() {
                failure(
                    HttpErrorCode::CORO_CANCELLED,
                    b"owned upstream connection cancelled",
                )
            } else if self.eof {
                failure(HttpErrorCode::TRANSPORT_EOF, b"transport EOF")
            } else {
                failure(
                    HttpErrorCode::REFUSED_STREAM,
                    b"owned upstream connection is draining",
                )
            }
        });
        admission.close(error);
    }

    // Out of line so the per-turn check above stays small enough to inline into `poll`.
    // Returns whether a queued submission was taken.
    #[inline(never)]
    fn submit_upstream(&mut self) -> bool {
        let Some(admission) = self.connection.state.control.upstream.as_ref() else {
            return false;
        };
        // Admission bounds retained headers and sources even while native writes are held.
        let submission =
            if self.egress.chain_length() >= self.connection.state.config.maximum_write_size {
                let mut queued = admission.queued.borrow_mut();
                let cancelled = queued
                    .iter()
                    .position(|submission| submission.status.selected_error().is_some());
                cancelled.and_then(|position| queued.remove(position))
            } else if self.connection.state.awaiting_ingress == 0
                && admission.committed.get() != 0
                && self.read.peer_closed()
            {
                // The read woken by the peer's close fails the request as unprocessed.
                return false;
            } else {
                admission.queued.borrow_mut().pop_front()
            };
        let Some(mut submission) = submission else {
            return false;
        };
        let result = catch_unwind(AssertUnwindSafe(|| self.commit_upstream(&mut submission)));
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => self.refuse_submission(submission, error),
            Err(panic) => self.commit_panicked(submission, panic),
        }
        true
    }

    /// Rejects a submission the driver did not commit. A panic in its callbacks is reported at
    /// `PanicSite::Submission`.
    #[cold]
    #[inline(never)]
    fn refuse_submission(&self, mut submission: Submission, error: HttpError) {
        if let Err(panic) = guarded(|| {
            submission.reject(error);
            drop(submission);
        }) {
            report_panic(&self.context, PanicSite::Submission, None, panic);
        }
    }

    /// A commit does not run user callbacks and can leave the connection's stream accounting
    /// half updated, so its panic tears down the whole session. The per-turn catch does that
    /// without reporting the panic a second time.
    #[cold]
    #[inline(never)]
    fn commit_panicked(&self, submission: Submission, panic: PanicPayload) -> ! {
        report_panic(&self.context, PanicSite::Commit, None, panic);
        self.refuse_submission(
            submission,
            failure(
                HttpErrorCode::INTERNAL_ERROR,
                b"upstream request commitment panicked",
            ),
        );
        resume_unwind(Box::new(ReportedPanic))
    }

    fn commit_upstream(&mut self, submission: &mut Submission) -> Result<(), HttpError> {
        if let Some(error) = submission.status.selected_error() {
            return Err(error);
        }
        let headers = submission
            .headers
            .as_mut()
            .expect("queued submission owns headers");
        if !headers.headers().is_request()
            || crate::driver::request_has_forbidden_body(headers.headers_mut())
        {
            return Err(failure(
                HttpErrorCode::HEADER_PARSE_ERROR,
                b"invalid upstream request head",
            ));
        }
        let head_response = headers.headers_mut().method().ok().flatten() == Some(HttpMethod::Head);
        let id = self.connection.codec.create_stream();
        let wake = Arc::new(StreamWake {
            id,
            queue: Arc::clone(&self.connection.state.control.ready),
            queued: AtomicBool::new(false),
            shared_queued: AtomicBool::new(false),
            headers_poll_ready: AtomicBool::new(true),
            live: AtomicBool::new(true),
        });
        let signals = Rc::new(IngressSignals {
            control: Rc::clone(&self.connection.state.control),
            active: Cell::new(true),
            source_complete: Cell::new(false),
            response_complete: Cell::new(false),
            upstream: true,
            ingress_complete: Cell::new(false),
            wake: Arc::clone(&wake),
            acknowledge: Cell::new(0),
            completed: Cell::new(None),
            deferred_stop: Cell::new(None),
            read_timed_out: Cell::new(false),
            wake_on_completion: Cell::new(false),
        });
        let source = HttpResponseSource::new_shared(
            id,
            signals.clone(),
            self.h2.stream_receive_window,
            self.context.host().clone(),
        )
        .map_err(|_| {
            failure(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"invalid upstream receive window",
            )
        })?;
        if head_response {
            source.skip_content_length_validation();
        }
        if self.connection.state.config.deliver_ingress_before_abort {
            source.deliver_ingress_before_abort();
        }
        let producer = source.producer();
        // Untimed until the request's EOM is serialized, as in `UniplexSession`'s HTTP/2
        // deferral.
        producer.defer_read_timeout(DeferredReadTimeout::DeferUpdates(
            self.connection.state.config.stream_read_timeout,
        ));
        let status = Rc::clone(&submission.status);
        status.stream.set(Some(id));
        let committed = status.admission.committed.get();
        status.sequence.set(Some(committed));
        status.admission.committed.set(committed + 1);
        *status.ingress.borrow_mut() = source.ingress_completion();
        *status.wake.borrow_mut() = Some(Arc::clone(&wake));
        #[cfg(test)]
        if COMMIT_FAULT.take() {
            panic!("owned H2 commit fault");
        }
        let headers = submission
            .headers
            .take()
            .expect("queued request headers are owned");
        let upload = submission
            .source
            .take()
            .expect("queued request source is owned");
        let exchange_status = Rc::clone(&status);
        let (transfer, unused_source) = if headers.eom() {
            (None, Some(upload))
        } else {
            (Some(HttpBodyTransfer::new(upload, id, UPLOAD_BYTES)), None)
        };
        let send_window = Window::new(self.connection.state.peer_initial_window)
            .expect("peer initial window was validated");
        status
            .admission
            .live_exchanges
            .set(status.admission.live_exchanges.get() + 1);
        // Allocating before the value is built lets it be written in place instead of copied.
        let stream = Box::write(
            Box::new_uninit(),
            Stream {
                application: Some(<A::Exchange as ExchangeStorage<UPSTREAM>>::store_upstream(
                    Exchange {
                        status: exchange_status,
                        transfer,
                        unused_source,
                        resume: None,
                        production_complete: headers.eom(),
                        cancellation_wake: submission.cancellation_wake.take(),
                        response_observer: None,
                        producer: submission.producer.take(),
                    },
                )),
                wake: Arc::clone(&wake),
                signals: Signals::Shared(signals),
                source: Some(IngressSource::Response(source)),
                producer,
                drain: None,
                retention: None,
                head: None,
                started: true,
                wire_ingress_complete: false,
                ingress_rejected: false,
                consumed: false,
                peer_reset: None,
                reset_after_response: false,
                resume: None,
                request_head: head_response,
                request_body_length: 0,
                request_body_events: false,
                expected_request_length: None,
                send_window,
                scheduling: PriorityEntry::default(),
                stalled: false,
                pending: Some(PendingEgress::Headers(headers)),
                response_headers: false,
                expects_408: false,
                response_complete: false,
                write_boundary: None,
                physically_complete: false,
                registered_byte_events: false,
                reset: false,
                stream_offset: 0,
                body_offset: 0,
                request: Some(Rc::clone(&status)),
            },
        );
        submission
            .reservation
            .as_mut()
            .expect("queued request owns a reservation")
            .active = false;
        submission.reservation.take();
        status.counted.set(true);
        self.connection
            .state
            .control
            .active_incoming
            .set(self.connection.state.control.active_incoming.get() + 1);
        self.connection.state.awaiting_ingress += 1;
        let stream = match self.streams.entry(id) {
            Entry::Vacant(entry) => entry.insert(stream),
            Entry::Occupied(mut entry) => {
                drop(entry.insert(stream));
                panic!("codec allocates each wire stream once");
            }
        };
        self.connection
            .state
            .scheduler
            .enqueue(id, &mut stream.scheduling);
        self.connection.state.control.enqueue(&wake);
        Ok(())
    }
}

impl<const UPSTREAM: bool> StreamConnection<'_, UPSTREAM> {
    pub(super) fn poll_upstream_stream<E: ExchangeStorage<UPSTREAM>>(
        &mut self,
        id: StreamId,
        stream: &mut Stream<E, UPSTREAM>,
    ) -> Result<(), HttpError> {
        let error = stream
            .upstream()
            .expect("upstream stream owns its exchange")
            .egress_error(stream.response_headers);
        if let Some((error, wire)) = error {
            self.egress_failed(id, stream, error, wire);
            return Ok(());
        }
        let exchange = stream
            .upstream_mut()
            .expect("upstream stream owns its exchange");
        // Without a source to drop, `egress_error` has just checked the selected error.
        if let Some(source) = exchange.unused_source.take() {
            // The unread source drops outside the upload boundary, so a panic tears the
            // connection down; the completion is unconfirmed before it propagates.
            exchange
                .status
                .completion
                .mark_unconfirmed_on_panic(|| drop(source));
            if let Some(error) = exchange.status.selected_error() {
                self.reset_selected(id, stream, error);
                return Ok(());
            }
        }
        if self.cancelled() {
            return Ok(());
        }
        let progress = {
            let waker = waker_ref(&stream.wake);
            let mut context = Context::from_waker(&waker);
            let Some(exchange) = stream
                .application
                .as_mut()
                .and_then(<E as ExchangeStorage<UPSTREAM>>::upstream_mut)
            else {
                unreachable!("upstream stream owns its exchange");
            };
            if exchange.cancellation_wake.is_none()
                && exchange.status.cancellation.can_be_cancelled()
            {
                exchange.cancellation_wake = Some(exchange.status.cancellation.wake_registration());
            }
            if let Some(registration) = &mut exchange.cancellation_wake {
                registration.update_waker(context.waker());
            }
            if !stream.response_headers || stream.pending.is_some() {
                return Ok(());
            }
            let control = &self.connection.state.control;
            guarded(|| exchange.poll_upload(&mut context, control)).unwrap_or_else(|panic| {
                exchange.status.completion.mark_unconfirmed();
                Err(exchange_panicked(
                    self.context,
                    PanicSite::UploadBody,
                    id,
                    panic,
                ))
            })
        };
        let progress = progress.map(|event| {
            let Some(event) = event else {
                return;
            };
            if matches!(event.kind(), HttpBodyEventKind::Suspend(_)) {
                let HttpBodyEventKind::Suspend(resume) = event.into_kind() else {
                    unreachable!("the upload event kind was checked");
                };
                stream
                    .upstream_mut()
                    .expect("upstream stream owns its exchange")
                    .resume = Some(resume);
                self.connection.state.control.enqueue(&stream.wake);
            } else {
                stream.pending = Some(PendingEgress::Body(event));
            }
        });
        if let Some(error) = stream
            .upstream()
            .expect("upstream stream owns its exchange")
            .status
            .selected_error()
        {
            self.reset_selected(id, stream, error);
            return Ok(());
        }
        if let Err(error) = progress {
            self.upload_failed(id, stream, error);
            return Ok(());
        }
        if stream.pending.is_some() {
            self.connection
                .state
                .scheduler
                .enqueue(id, &mut stream.scheduling);
        }
        Ok(())
    }

    /// Fails the request whose response observer panicked. The caller's error path resets the
    /// stream. A stream already closed both ways is cancelled without a reset, matching
    /// `egress_failed`.
    #[cold]
    #[inline(never)]
    pub(super) fn response_observer_panicked<E: ExchangeStorage<UPSTREAM>>(
        &mut self,
        id: StreamId,
        stream: &mut Stream<E, UPSTREAM>,
        panic: PanicPayload,
    ) -> Result<(), HttpError> {
        stream.mark_completion_unconfirmed();
        let error = exchange_panicked(self.context, PanicSite::ResponseObserver, id, panic);
        if stream.reset || !stream.response_complete || !stream.wire_ingress_complete {
            return Err(error);
        }
        self.cancel_owner(id, stream, &error, false);
        self.fence_reset(id, stream);
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn egress_failed<E: ExchangeStorage<UPSTREAM>>(
        &mut self,
        id: StreamId,
        stream: &mut Stream<E, UPSTREAM>,
        error: HttpError,
        wire: H2ErrorCode,
    ) {
        if !stream.response_complete || !stream.wire_ingress_complete {
            self.reset_owner(id, stream, &error, false, Some(wire));
        }
    }

    #[cold]
    #[inline(never)]
    fn reset_selected<E: ExchangeStorage<UPSTREAM>>(
        &mut self,
        id: StreamId,
        stream: &mut Stream<E, UPSTREAM>,
        error: HttpError,
    ) {
        self.reset_owner(
            id,
            stream,
            &error,
            false,
            Some(cancellation_wire_code(error.code())),
        );
    }

    #[cold]
    #[inline(never)]
    fn upload_failed<E: ExchangeStorage<UPSTREAM>>(
        &mut self,
        id: StreamId,
        stream: &mut Stream<E, UPSTREAM>,
        error: HttpError,
    ) {
        if let Some(error) = stream
            .upstream()
            .expect("upstream stream owns its exchange")
            .select_producer_failure()
        {
            self.reset_owner(
                id,
                stream,
                &error,
                false,
                Some(cancellation_wire_code(error.code())),
            );
            return;
        }
        stream.producer.abort_with_error(
            failure(HttpErrorCode::CORO_CANCELLED, b"egress source failed"),
            b"egress source failed",
        );
        self.reset_owner(
            id,
            stream,
            &error,
            false,
            Some(http_error_code_to_h2_error_code(error.code(), true)),
        );
    }

    pub(super) fn acknowledge_upstream<E: ExchangeStorage<UPSTREAM>>(
        &mut self,
        id: StreamId,
        stream: &mut Stream<E, UPSTREAM>,
    ) -> Result<(), HttpError> {
        let status = &stream
            .upstream()
            .expect("upstream stream owns its exchange")
            .status;
        if status.response_ready.get() {
            return Ok(());
        }
        let status = Rc::clone(status);
        if let Some(error) = status.selected_error() {
            self.reset_selected(id, stream, error);
            return Ok(());
        }
        if self.cancelled() {
            return Err(failure(
                HttpErrorCode::CORO_CANCELLED,
                b"request commitment cancelled the connection",
            ));
        }
        let source = stream
            .source
            .take()
            .expect("unacknowledged request retains its response source");
        let IngressSource::Response(source) = source else {
            unreachable!("upstream requests retain their response source");
        };
        status.acknowledge(id, source);
        Ok(())
    }
}
