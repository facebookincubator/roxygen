/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Protocol-neutral contracts for the owned (poll-driven) session drivers.

use std::any::Any;
use std::cell::Cell;
use std::cell::RefCell;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::rc::Weak;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::task::ready;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::exchange::ExchangeCompletion;
use roxygen_core::exchange::ExchangeCompletionError;
use roxygen_core::exchange::ExchangeCompletionObserver;
use roxygen_core::exchange::LocalExchangeCompletionFuture;
use roxygen_core::ids::StreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::message::HttpMessage;
use roxygen_core::stream_source::HttpIngressBody;
use roxygen_core::stream_source::HttpStreamSourceOwner;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::host::Host;
use roxygen_runtime::host::timer::Expiry;
use roxygen_runtime::host::timer::Timeout;
use roxygen_runtime::panic::discard_panic;
use roxygen_runtime::worker::ContainedPanicScope;
use roxygen_runtime::worker::WorkerContext;
use roxygen_transport::byte_stream::LocalTransportFuture;
use thiserror::Error;

use crate::driver::SessionRead;
use crate::driver::SessionReader;
use crate::driver::SessionTransport;

/// One application exchange served by an owned driver.
///
/// The exchange stays owned until its request ingress is consumed, its response body is
/// retired, and its writes have completed. The owned drivers make one exception. A downstream
/// exchange that has received its whole request and registered no byte event does not wait for
/// its writes if the write queue is not saturated when its end of message is serialized. On
/// HTTP/1.1 the write timeout must also be zero. On HTTP/2 the stream must also not be reset
/// and must have no trailing RST_STREAM pending.
pub trait OwnedExchange: 'static {
    /// Supplies a validated owned request head and its existing body source.
    /// `eom` implies the terminal empty-body read was consumed before handoff.
    fn request(&mut self, head: Box<HttpMessage>, body: HttpStreamSourceOwner, eom: bool);
    /// Supplies a fresh ingress body without exposing an independent reader.
    /// The default converts the body into a source and calls `request`.
    fn request_body(&mut self, head: Box<HttpMessage>, body: HttpIngressBody, eom: bool) {
        self.request(head, body.into_source_owner(), eom);
    }

    /// Produces the response head without packaging it into a source.
    /// After returning `Pending`, wake the supplied context when polling can progress.
    fn poll_headers(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<HttpHeaderEvent, HttpError>>;
    /// Produces at most `maximum` data bytes, the driver's allowance for one data event. On
    /// HTTP/2 the allowance is fixed at `min(SessionConfig::buffer_limit, 64 KiB)`, whatever the
    /// stream's flow-control credit or frame size: the driver sends the event's data as credit
    /// allows, and resets the stream if the event holds more data than the allowance. On
    /// HTTP/1.1 it is the driver's write allowance. Preserve source terminal handling,
    /// byte-event registrations, padding, and suspension events.
    fn poll_body(
        &mut self,
        context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>>;
    /// Receives the payload of one datagram for this exchange, such as an HTTP Datagram (RFC
    /// 9297), without the driver's own prefix. Datagrams are unreliable and unordered. A driver
    /// whose transport carries datagrams decides, when it delivers the request, whether the
    /// exchange can carry them. It calls this only for such an exchange, from its request's
    /// delivery until the exchange completes or its request stream's receive side closes, and
    /// drops the datagrams that arrive outside that span. A received datagram does not cause a
    /// datagram poll. The default drops the datagram.
    fn datagram_received(&mut self, _payload: Bytes) {}
    /// Pushes the datagrams this exchange sends into `sink`. A driver polls only an exchange
    /// that can carry datagrams, first right after its request is delivered and later whenever
    /// the supplied context's waker fires, and only while the peer takes datagrams.
    /// `Ready` means the exchange may have more to send: the driver polls it again without the
    /// context's waker firing, after the exchanges that were ready when it returned, whether or
    /// not it pushed. If the driver's pass over the ready exchanges did not push a datagram or
    /// find the sink full, the driver makes that poll after the transport's other work, so an
    /// exchange that keeps returning `Ready` without pushing does not hold up that work, but it
    /// keeps the driver from going idle. `Pending` means the exchange waits for the context's
    /// waker. After a push fails with [`DatagramPushError::Full`], the driver polls the exchange
    /// again once the sink has room, whatever the poll returned, so the exchange keeps the
    /// datagram that did not fit. The default does not send datagrams.
    fn poll_datagrams(
        &mut self,
        _context: &mut Context<'_>,
        _sink: &mut dyn OwnedDatagramSink,
    ) -> Poll<()> {
        Poll::Pending
    }
    /// Whether the exchange's handler is still running and has not returned its response.
    ///
    /// When a request body read times out before the final response head, the driver waits for
    /// a running handler and sends its final response if that is a 408. Any other final response
    /// becomes a bare 408. Without a running handler the driver sends a bare 408 immediately.
    fn handler_active(&self) -> bool {
        false
    }
    /// Returns `Some(n)` when the exchange holds its complete response, head and body, with a
    /// body of `n` bytes. Its next `poll_headers` and every `poll_body` up to the end of message
    /// then return `Ready` without registering a waker, so a driver may produce the whole
    /// response at once with a context whose waker does nothing. The default returns `None`.
    fn fixed_response_len(&self) -> Option<usize> {
        None
    }
    /// Cancels the owned policy/body operation with its selected cause. `peer_reset` is true
    /// when the peer reset the stream (HTTP/2 RST_STREAM) or closed the connection before the
    /// exchange finished (HTTP/1.1). All synchronous callback/destructor work runs outside
    /// connection-state borrows.
    fn cancel(&mut self, error: &HttpError, peer_reset: bool);
    /// Records codec-accepted response completion, independently of native write completion.
    fn response_complete(&mut self);
    /// Retires the exchange once the conditions in the trait docs hold, or without waiting for
    /// its writes under the early-retirement exception described there. The application
    /// determines success.
    fn complete(self);
}

/// The most parts of one datagram pushed into an [`OwnedDatagramSink`]. It is mvfstr's limit of
/// five less one, for the prefix that an HTTP/3 driver adds.
pub const MAX_DATAGRAM_PARTS: usize = 4;

/// Why an [`OwnedDatagramSink`] did not take a datagram.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum DatagramPushError {
    /// The sink does not have room for the datagram now. The driver polls the exchange again once it
    /// has room.
    #[error("the datagram sink is full")]
    Full,
    /// The datagram is longer than [`OwnedDatagramSink::max_size`], or has more than
    /// [`MAX_DATAGRAM_PARTS`] parts.
    #[error("the datagram is too large")]
    TooLarge,
    /// The connection does not send datagrams now, or is closing.
    #[error("the connection does not send datagrams")]
    Closed,
}

/// The sink an exchange's [`OwnedExchange::poll_datagrams`] pushes its datagrams into.
pub trait OwnedDatagramSink {
    /// Returns the longest datagram payload the sink takes, the driver's prefix already
    /// deducted, or 0 while the peer does not take datagrams.
    fn max_size(&self) -> usize;
    /// Queues one datagram whose payload is `parts` in order, without copying them. It queues
    /// the whole datagram or fails without queueing any of it.
    fn push_parts(&mut self, parts: &[Bytes]) -> Result<(), DatagramPushError>;
}

/// Creates the application's exchange for each admitted stream.
pub trait OwnedApplication: 'static {
    type Exchange: OwnedExchange;
    /// Creates the exchange for `stream`. It is called before the decoded head is validated, so
    /// accounting begins before a stream error can be reported.
    fn new_exchange(&self, stream: StreamId, ingress: IngressCompletion) -> Self::Exchange;
    /// Creates the exchange as `new_exchange` does. `ingress` returns the completion that
    /// `new_exchange` takes, and an application that does not use the completion can skip
    /// that call and the allocation of its handle. The default calls `ingress`, then
    /// `new_exchange`.
    fn new_exchange_with(
        &self,
        stream: StreamId,
        ingress: impl FnOnce() -> IngressCompletion,
    ) -> Self::Exchange
    where
        Self: Sized,
    {
        self.new_exchange(stream, ingress())
    }
}

/// Why an owned HTTP/2 upstream session started draining. A connection failure and the
/// peer's EOF are not drains: they have their own [`OwnedUpstreamObserver`] events.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnedUpstreamDrain {
    /// This side drained the session, as `close_when_idle` does.
    Local,
    /// The peer sent a `NO_ERROR` GOAWAY.
    PeerGoaway,
    /// A read stayed outstanding past the session's read timeout.
    IdleTimeout,
}

/// How a submission whose capacity was released before delivery ended. The
/// difference is whether a claim by stream id can still follow.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnedSubmissionRetirement {
    /// A poll delivered the response. The callback runs during that poll,
    /// before the caller can act on the stream the poll returns.
    ResponseTaken,
    /// A poll delivered an error, which does not name the stream to the
    /// caller, so the caller does not receive a stream to claim.
    ErrorTaken,
    /// The submitter dropped the submission without taking its result.
    Dropped,
}

/// Admission notifications run on the session owner, outside state borrows.
/// Capacity release precedes the notification that another reservation can start.
///
/// The stream and connection events after `admission_closed` are the narrow set a relay
/// on the session needs, and only the owned HTTP/2 upstream driver calls them, except
/// `peer_reset`, which HTTP/3 calls too. HTTP/1.1 does not call them. A stream event can
/// arrive before the submission that committed the stream is delivered, since the driver
/// commits and reads in its own poll. The HTTP/2 driver contains a callback that panics
/// in its poll, and drains the session unless it is already failing or ending. HTTP/3
/// runs `peer_reset` directly in a session callback, so a panic there unwinds to the
/// QUIC driver instead.
pub trait OwnedUpstreamObserver: 'static {
    fn capacity_released(&self, _stream: StreamId) {}
    /// Precedes `capacity_released` for `stream` when the submitter has not yet taken the
    /// submission's result. `released_submission_retired` for that stream follows exactly
    /// once, when the submitter takes the response or an error, or drops the submission.
    /// A submission the driver refuses before commit never had a stream, so it does not
    /// report either event.
    fn capacity_released_before_delivery(&self, _stream: StreamId) {}
    fn released_submission_retired(
        &self,
        _stream: StreamId,
        _retirement: OwnedSubmissionRetirement,
    ) {
    }
    fn capacity_available(&self) {}
    fn admission_closed(&self) {}
    /// The peer reset a live stream. On HTTP/2 an RST_STREAM carries `code`, and a GOAWAY
    /// whose last-stream-id excludes the stream is reported as `REFUSED_STREAM`, after
    /// `peer_goaway`. A `NO_ERROR` reset before the stream's whole response reads as
    /// `CANCEL`; one after it, which only stops the upload, keeps `NO_ERROR`. HTTP/2
    /// calls it at most once per stream, at its first peer reset, and not after this side
    /// reset the stream or rejected its ingress. HTTP/3 likewise reports a stream at most
    /// once, and not after this client reset it. It suppresses only a `NO_ERROR` reset
    /// once the response is complete or has failed; a reset with another code is reported
    /// even after the whole response.
    fn peer_reset(&self, _stream: StreamId, _code: HttpErrorCode) {}
    /// The HTTP/2 peer sent a GOAWAY whose last-stream-id is `last_good_stream`, whatever
    /// code it carried and whether or not the session was already draining. The refusals,
    /// drain or failure it causes follow.
    fn peer_goaway(&self, _last_good_stream: StreamId) {}
    /// A response head arrived for a live HTTP/2 stream, informational or final. It is
    /// reported before the response source takes the head, so a head the source rejects is
    /// followed by the stream's `ingress_error`. A head for an unknown or rejected stream
    /// is not reported.
    fn ingress_message(&self, _stream: StreamId) {}
    /// An HTTP/2 ingress failure named one stream, or the connection when `stream` is
    /// `None`. A stream is named only while the driver still holds it, has not reset it,
    /// and has not rejected its ingress, as a codec or source rejection of a live stream
    /// does. A malformed head for a stream this side never opened, or one that follows a
    /// peer reset, is not reported at all. `None` covers a connection protocol error, an
    /// error GOAWAY, and a local failure while parsing, such as the codec consuming
    /// beyond the supplied input or failing to generate an egress frame required by
    /// parsing. The driver reports each failure that meets that rule as the parse reaches it,
    /// including a stream failure that a connection failure later in the same parse
    /// clears from the queue. A connection error is followed by `connection_failed`.
    fn ingress_error(&self, _stream: Option<StreamId>) {}
    /// The request's END_STREAM was serialized, so flow control no longer holds its upload.
    /// The bytes may not be written yet. When that serialization releases the stream's
    /// capacity, the release precedes this in the same call:
    /// `capacity_released_before_delivery` when the submitter has not yet taken the
    /// response, then `capacity_released`, then `capacity_available` when capacity is
    /// available, then this.
    fn request_end(&self, _stream: StreamId) {}
    /// The HTTP/2 driver removed the stream from its table, after it released the stream's
    /// capacity, dropped the stream and signalled its exchange completion. The driver does
    /// not report another event for the stream, and every stream's retirement precedes
    /// `session_destroyed`, in a teardown or an abandon as in an ordinary run. A submission
    /// released before delivery can still retire after this, in its submitter's own call.
    fn stream_retired(&self, _stream: StreamId) {}
    /// The session started draining, once. Admission is already closed when this runs,
    /// whatever started the drain. Later drains, failures and EOF do not report another.
    fn drain_started(&self, _drain: OwnedUpstreamDrain) {}
    /// The connection failed, once, at its first failure: a transport, protocol or write
    /// error, a cancellation, or a PING probe timeout, whatever drain preceded it. This
    /// is not called for the peer's EOF alone. Admission closing is not a failure either,
    /// since a drain closes admission too.
    fn connection_failed(&self) {}
    /// The transport reached EOF, once, after the bytes it arrived with are parsed and
    /// in wire order with their events, before admission closes or an incomplete stream
    /// fails for the EOF. The PING probes stop there, even while a half-closed stream
    /// keeps the session live, since the peer cannot acknowledge one. If the connection
    /// had already failed before those bytes were parsed, or its ingress overflowed,
    /// `connection_failed` reports that end instead. A callback that cancels the session
    /// during that parse, this one included, still gets this event in wire order, and the
    /// cancellation then fails admission and every incomplete stream.
    fn transport_eof(&self) {}
    /// A PING probe went unanswered past its timeout. The connection is dropped with a
    /// reset next, so `connection_failed` follows unless the connection had already failed.
    fn ping_timeout(&self) {}
    /// The session is destroyed: its run ended or was abandoned. Called once, after every
    /// event the driver itself reports; a submission its submitter retires later can still
    /// report `released_submission_retired`.
    fn session_destroyed(&self) {}
}

/// An owner-local deadline observed independently of response-body consumption.
/// The sticky producer result takes precedence over polling the deadline.
/// Dropping an observer disarms it without selecting a response outcome.
pub trait OwnedResponseObserver: 'static {
    /// A pending deadline must arrange to wake the supplied stream waker.
    fn poll_deadline(&mut self, context: &mut Context<'_>) -> Poll<HttpError>;

    /// Consumes the observer before applying producer completion or deadline policy.
    fn response_complete(self: Box<Self>, completed: Result<Instant, HttpError>);
}

/// One upstream request's [`ExchangeCompletion`] state, held inline in its status so a
/// request that is not observed does not allocate for it. The driver signals it once, when it
/// removes the request's stream or refuses the submission before commit, after that
/// cleanup. A panic that the driver observes in the request's upload or retirement cleanup,
/// or in a response observer that the driver runs, or a removal during an unwind leaves it
/// unconfirmed, as the downstream bridge leaves a source or retirement cleanup panic;
/// removal before the transport flushed still confirms it. An observer that is delivered an
/// already-published result in a caller's call panics to that caller instead, and does not
/// unconfirm a completion that may already have been signalled.
#[derive(Default)]
pub(crate) struct UpstreamCompletionState {
    result: Cell<Option<Result<(), ExchangeCompletionError>>>,
    unconfirmed: Cell<bool>,
    /// The observer every completion of this request shares, while one is held. It is weak
    /// because the observer holds the request's status, which holds this state.
    observer: RefCell<Option<Weak<dyn ExchangeCompletionObserver>>>,
    /// One waker for each live wait, under that wait's registration.
    waiters: RefCell<Vec<(u64, Waker)>>,
    next_waiter: Cell<u64>,
}

impl UpstreamCompletionState {
    pub(crate) fn mark_unconfirmed(&self) {
        self.unconfirmed.set(true);
    }

    /// Runs `operation`, marking the completion unconfirmed if it unwinds. The panic
    /// propagates, so the caller's containment scope is unchanged.
    pub(crate) fn mark_unconfirmed_on_panic<T>(&self, operation: impl FnOnce() -> T) -> T {
        struct Guard<'a> {
            state: &'a UpstreamCompletionState,
            armed: bool,
        }

        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                if self.armed && std::thread::panicking() {
                    self.state.mark_unconfirmed();
                }
            }
        }

        let mut guard = Guard {
            state: self,
            armed: true,
        };
        let result = operation();
        guard.armed = false;
        result
    }

    /// Signals the completion, unconfirmed when so marked, when `panic` carries the
    /// cleanup's panic, or during an unwind. A waiter's waker that panics folds into
    /// `panic` as the cleanup's own panics do.
    pub(crate) fn signal(&self, panic: &mut Option<Box<dyn Any + Send>>) {
        if self.result.get().is_some() {
            return;
        }
        let unconfirmed = self.unconfirmed.get() || panic.is_some() || std::thread::panicking();
        self.result.set(Some(if unconfirmed {
            Err(ExchangeCompletionError::CleanupUnconfirmed)
        } else {
            Ok(())
        }));
        let waiters = std::mem::take(&mut *self.waiters.borrow_mut());
        for (_registration, waiter) in waiters {
            if let Err(caught) = catch_unwind(AssertUnwindSafe(|| waiter.wake())) {
                if panic.is_none() {
                    *panic = Some(caught);
                } else {
                    discard_panic(caught);
                }
            }
        }
    }

    fn poll(
        &self,
        registration: &mut Option<u64>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), ExchangeCompletionError>> {
        if let Some(result) = self.result.get() {
            return Poll::Ready(result);
        }
        let previous = {
            let mut waiters = self.waiters.borrow_mut();
            let registration = *registration.get_or_insert_with(|| {
                let registration = self.next_waiter.get();
                self.next_waiter.set(registration.wrapping_add(1));
                registration
            });
            if let Some((_registration, waiter)) = waiters
                .iter_mut()
                .find(|(waiter, _waker)| *waiter == registration)
            {
                if waiter.will_wake(context.waker()) {
                    None
                } else {
                    Some(std::mem::replace(waiter, context.waker().clone()))
                }
            } else {
                waiters.push((registration, context.waker().clone()));
                None
            }
        };
        drop(previous);
        Poll::Pending
    }

    fn remove_waiter(&self, registration: u64) {
        let waiter = {
            let mut waiters = self.waiters.borrow_mut();
            waiters
                .iter()
                .position(|(waiter, _waker)| *waiter == registration)
                .map(|position| waiters.swap_remove(position).1)
        };
        drop(waiter);
    }
}

struct UpstreamCompletionObserver<T> {
    owner: Rc<T>,
    state: fn(&T) -> &UpstreamCompletionState,
}

impl<T: 'static> ExchangeCompletionObserver for UpstreamCompletionObserver<T> {
    fn wait(&self) -> LocalExchangeCompletionFuture {
        Box::pin(UpstreamCompletionWait {
            owner: Rc::clone(&self.owner),
            state: self.state,
            registration: None,
        })
    }
}

/// One wait for an upstream completion. It registers one waker, replaces that waker when
/// it is polled with another, and removes it when the wait drops.
struct UpstreamCompletionWait<T> {
    owner: Rc<T>,
    state: fn(&T) -> &UpstreamCompletionState,
    registration: Option<u64>,
}

impl<T> Future for UpstreamCompletionWait<T> {
    type Output = Result<(), ExchangeCompletionError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let wait = self.get_mut();
        (wait.state)(&wait.owner).poll(&mut wait.registration, context)
    }
}

impl<T> Drop for UpstreamCompletionWait<T> {
    fn drop(&mut self) {
        if let Some(registration) = self.registration {
            (self.state)(&self.owner).remove_waiter(registration);
        }
    }
}

/// The [`ExchangeCompletion`] of the request whose status is `owner`. Every completion of
/// the request shares one observer while one is held, so they are the same exchange.
pub(crate) fn upstream_completion<T: 'static>(
    owner: Rc<T>,
    state: fn(&T) -> &UpstreamCompletionState,
) -> ExchangeCompletion {
    let cached = state(&owner)
        .observer
        .borrow()
        .as_ref()
        .and_then(Weak::upgrade);
    if let Some(observer) = cached {
        return ExchangeCompletion::new(observer);
    }
    let observer: Rc<dyn ExchangeCompletionObserver> = Rc::new(UpstreamCompletionObserver {
        owner: Rc::clone(&owner),
        state,
    });
    *state(&owner).observer.borrow_mut() = Some(Rc::downgrade(&observer));
    ExchangeCompletion::new(observer)
}

/// The connection deadlines an owned downstream driver applies: an absolute handshake deadline
/// and a restartable idle deadline. The default disables both, and a session with both disabled
/// allocates no timer for them.
///
/// Only the downstream drivers, `OwnedH1Session` and `OwnedH2Session`, apply them. A
/// deadline never fires before its instant.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct OwnedConnectionDeadlines {
    /// The most time from the session's first poll until its connection handshake completes:
    /// on HTTP/2 when the driver processes the peer's first SETTINGS frame, on HTTP/1.1 when it
    /// delivers the first request head to its exchange. Bytes the peer sends do not extend it.
    /// On HTTP/1.1 it also bounds each later wait for a request head, alongside the idle
    /// deadline, from the start of that wait: once no exchange is live and the previous response
    /// is written. An accepted upgrade or CONNECT tunnel is not such a wait. Zero disables it.
    pub handshake_timeout: Duration,
    /// The most time without progress once the handshake has completed. Each driver poll that
    /// reads bytes or takes a completed write restarts it. Zero disables it.
    pub idle_timeout: Duration,
    /// What the driver does when a deadline expires.
    pub on_expiry: DeadlineExpiry,
}

impl OwnedConnectionDeadlines {
    /// Deadlines of `handshake_timeout` and `idle_timeout`, each zero to disable it, that expire
    /// with `on_expiry`.
    pub fn new(
        handshake_timeout: Duration,
        idle_timeout: Duration,
        on_expiry: DeadlineExpiry,
    ) -> Self {
        Self {
            handshake_timeout,
            idle_timeout,
            on_expiry,
        }
    }

    /// Sets `handshake_timeout`.
    pub const fn with_handshake_timeout(mut self, handshake_timeout: Duration) -> Self {
        self.handshake_timeout = handshake_timeout;
        self
    }

    /// Sets `idle_timeout`.
    pub const fn with_idle_timeout(mut self, idle_timeout: Duration) -> Self {
        self.idle_timeout = idle_timeout;
        self
    }

    /// Sets `on_expiry`.
    pub const fn with_on_expiry(mut self, on_expiry: DeadlineExpiry) -> Self {
        self.on_expiry = on_expiry;
        self
    }

    /// Whether either deadline is set.
    pub(crate) fn is_enabled(&self) -> bool {
        !self.handshake_timeout.is_zero() || !self.idle_timeout.is_zero()
    }
}

/// What an owned driver does when a connection deadline expires.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DeadlineExpiry {
    /// Fails the connection with `READ_TIMEOUT`. The driver sends no GOAWAY, response or other
    /// closing bytes, cancels every live exchange with `READ_TIMEOUT` and resets the transport.
    #[default]
    HardClose,
    /// Closes the connection gracefully where it can. On HTTP/2 the driver starts the GOAWAY
    /// drain, as `OwnedH2Handle::initiate_drain` does. `Http2SessionConfig::goaway_timeout`
    /// later, a stream still live or output the transport has not completed fails the
    /// connection as `HardClose` does. Otherwise the drain sends its final GOAWAY, and if the
    /// connection is still open one more `goaway_timeout` later, it fails then. With a zero
    /// `goaway_timeout` the expiry fails the connection at once, as `HardClose` does.
    ///
    /// On HTTP/1.1, a connection that waits for a request head with no output pending closes at
    /// once, with no response, and the exchange of a head still arriving is cancelled with
    /// `READ_TIMEOUT`. A live exchange or tunnel, output still pending, or the staged close that
    /// follows a stopped upload fails the connection as `HardClose` does.
    Drain,
}

#[cfg(test)]
thread_local! {
    static DEADLINE_TIMERS: Cell<usize> = const { Cell::new(0) };
}

/// How many `DeadlineTimer`s the owned drivers on this thread have allocated.
#[cfg(test)]
pub(crate) fn deadline_timers() -> usize {
    DEADLINE_TIMERS.with(Cell::get)
}

/// Which deadline a [`DeadlineTimer`] enforces.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DeadlinePhase {
    /// Before the end of the session's first poll.
    Unstarted,
    /// Until the handshake completes: the absolute handshake deadline.
    Handshake,
    /// After the handshake: the idle deadline.
    Idle,
    /// After the handshake, while an HTTP/1.1 connection with its output written waits for its
    /// next request head: a head deadline of `handshake_timeout` from the start of the wait, and
    /// the idle deadline.
    HeadWait,
    /// A deadline expired with `DeadlineExpiry::Drain`: the drain's grace deadline.
    DrainGrace,
    /// The drain's grace passed with nothing left but its final GOAWAY: a last hard-close
    /// deadline for that GOAWAY's write.
    DrainFlush,
    /// The deadlines no longer apply.
    Finished,
}

/// An owned driver's connection deadlines on one timeout slot, allocated only when a deadline is
/// set. The driver records progress and phase changes as they happen, and the timer applies
/// them with one clock read when the driver's poll ends (`sync`) or when the slot fires
/// (`expire`).
pub(crate) struct DeadlineTimer<W> {
    /// Marked when the slot fires.
    pub(crate) wake: Arc<W>,
    waker: Waker,
    slot: Timeout,
    deadlines: OwnedConnectionDeadlines,
    phase: DeadlinePhase,
    /// The handshake deadline, the current head wait's deadline, or the drain's grace or last
    /// deadline.
    fixed: Option<Instant>,
    /// The idle deadline: the last applied progress plus `idle_timeout`.
    idle: Option<Instant>,
    /// The driver moved bytes since the last `sync` or `expire`.
    progressed: bool,
    /// A request head reached its exchange since the last `sync` or `expire`, so a head wait
    /// observed now is a new one.
    head_delivered: bool,
}

impl<W: Wake + Send + Sync + 'static> DeadlineTimer<W> {
    #[cold]
    #[inline(never)]
    pub(crate) fn new(host: &Host, wake: Arc<W>, deadlines: OwnedConnectionDeadlines) -> Box<Self> {
        #[cfg(test)]
        DEADLINE_TIMERS.with(|count| count.set(count.get() + 1));
        Box::new(Self {
            waker: Waker::from(Arc::clone(&wake)),
            wake,
            slot: Timeout::new(host),
            deadlines,
            phase: DeadlinePhase::Unstarted,
            fixed: None,
            idle: None,
            progressed: false,
            head_delivered: false,
        })
    }

    /// Records that the driver read bytes, or that the transport completed a write.
    #[inline]
    pub(crate) fn note_progress(&mut self) {
        self.progressed = true;
    }

    /// Records that a request head reached its exchange, which ends an HTTP/1.1 head wait.
    #[inline]
    pub(crate) fn note_head_delivered(&mut self) {
        self.head_delivered = true;
    }

    /// Whether `sync` would change anything for the driver's current phase, `observed`.
    #[inline]
    pub(crate) fn needs_sync(&self, observed: DeadlinePhase) -> bool {
        self.progressed || self.head_delivered || self.next_phase(observed) != self.phase
    }

    /// Applies the phase change since the last call at `now`, and arms the slot for the
    /// resulting deadline.
    pub(crate) fn sync(&mut self, observed: DeadlinePhase, now: Instant) {
        self.apply(observed, now);
        self.rearm();
    }

    /// Takes the slot's expiry and applies what `sync` would at `now`. Returns the phase whose
    /// deadline passed, or `None` if the slot had not fired or the deadline moved past `now`, in
    /// which case the slot is armed again.
    pub(crate) fn expire(
        &mut self,
        observed: DeadlinePhase,
        now: Instant,
    ) -> Option<DeadlinePhase> {
        match self.slot.take_expired()? {
            Expiry::Elapsed => {}
            // The worker stopped the wheel: a later schedule would complete at once.
            Expiry::Stopped => {
                self.finish();
                return None;
            }
        }
        self.apply(observed, now);
        if self.deadline().is_some_and(|deadline| deadline <= now) {
            return Some(self.phase);
        }
        self.rearm();
        None
    }

    /// What the driver does when a deadline expires.
    #[inline]
    pub(crate) fn on_expiry(&self) -> DeadlineExpiry {
        self.deadlines.on_expiry
    }

    /// Replaces the deadlines with the drain's grace deadline, `deadline`.
    pub(crate) fn start_grace(&mut self, deadline: Instant) {
        self.phase = DeadlinePhase::DrainGrace;
        self.fixed = Some(deadline);
        self.progressed = false;
        self.rearm();
    }

    /// Replaces the grace deadline with the drain's last deadline, `deadline`.
    pub(crate) fn start_flush(&mut self, deadline: Instant) {
        self.phase = DeadlinePhase::DrainFlush;
        self.fixed = Some(deadline);
        self.rearm();
    }

    /// Stops applying deadlines.
    pub(crate) fn finish(&mut self) {
        self.phase = DeadlinePhase::Finished;
        self.slot.cancel();
    }

    fn next_phase(&self, observed: DeadlinePhase) -> DeadlinePhase {
        match self.phase {
            DeadlinePhase::DrainGrace | DeadlinePhase::DrainFlush | DeadlinePhase::Finished => {
                self.phase
            }
            _ => observed,
        }
    }

    fn apply(&mut self, observed: DeadlinePhase, now: Instant) {
        let progressed = std::mem::take(&mut self.progressed);
        let head_delivered = std::mem::take(&mut self.head_delivered);
        let phase = self.next_phase(observed);
        let previous = std::mem::replace(&mut self.phase, phase);
        // A head wait that began in the same poll as the one before it is still a new wait.
        if phase != previous || (phase == DeadlinePhase::HeadWait && head_delivered) {
            match phase {
                DeadlinePhase::Handshake | DeadlinePhase::HeadWait => {
                    self.fixed = after(now, self.deadlines.handshake_timeout);
                }
                DeadlinePhase::Idle => self.fixed = None,
                DeadlinePhase::Unstarted
                | DeadlinePhase::DrainGrace
                | DeadlinePhase::DrainFlush
                | DeadlinePhase::Finished => {}
            }
        }
        // The idle deadline starts when the handshake completes, and progress restarts it.
        if matches!(phase, DeadlinePhase::Idle | DeadlinePhase::HeadWait)
            && (progressed
                || matches!(
                    previous,
                    DeadlinePhase::Unstarted | DeadlinePhase::Handshake
                ))
        {
            self.idle = after(now, self.deadlines.idle_timeout);
        }
    }

    fn deadline(&self) -> Option<Instant> {
        match self.phase {
            DeadlinePhase::Unstarted | DeadlinePhase::Finished => None,
            DeadlinePhase::Handshake | DeadlinePhase::DrainGrace | DeadlinePhase::DrainFlush => {
                self.fixed
            }
            DeadlinePhase::Idle => self.idle,
            DeadlinePhase::HeadWait => match (self.fixed, self.idle) {
                (Some(fixed), Some(idle)) => Some(fixed.min(idle)),
                (fixed, idle) => fixed.or(idle),
            },
        }
    }

    fn rearm(&mut self) {
        match self.deadline() {
            Some(deadline) => self.slot.schedule_at(deadline, &self.waker),
            None => self.slot.cancel(),
        }
    }
}

/// Request progress of an owned upstream request.
///
/// Implemented for the owned HTTP/1.1 and HTTP/2 upstream submissions and
/// request controls, such as `OwnedH1UpstreamSubmission` and
/// `OwnedH1UpstreamRequest`. A submission and its response's request control
/// read the same state, which stays readable after a failure.
pub trait OwnedRequestProgressExt {
    /// Whether the request failed unprocessed, meaning that resending it on
    /// another connection cannot repeat it.
    ///
    /// A request is unprocessed when its connection rejected it before the
    /// driver committed it, so it was never serialized. That happens once
    /// the connection stops admitting requests: on the peer's EOF or GOAWAY, a
    /// drain, a response that left the connection unusable, or the
    /// connection's failure or cancel. On HTTP/2 a request is also unprocessed
    /// when, before any response head arrived, the peer rejected its stream
    /// with RST_STREAM(`REFUSED_STREAM`) or with a GOAWAY whose last-stream-id
    /// is below the stream's ID, and that refusal was the stream's first
    /// reset. RFC 9113 defines such a request as not processed. hyper-util's
    /// `retry_canceled_requests` similarly resends a request that its
    /// dispatcher never took.
    ///
    /// It stays false while the request is pending, once it succeeds, and
    /// after any other failure of a committed request. It also stays false for
    /// a failure that the request or its consumer caused (a request the driver
    /// rejects, a cancel or a deadline), even when a refusal follows, because
    /// resending would repeat or override it. An unprocessed request fails
    /// with its refusal's error. A cancel, deadline or cancellation that
    /// follows the refusal does not replace it.
    fn request_unprocessed(&self) -> bool;

    /// How many requests the connection committed before this one.
    ///
    /// The value is fixed when the driver commits the request or the
    /// connection rejects it (see `request_unprocessed`). It is `None` before
    /// either and after any other failure before commit. A committed request
    /// keeps its value whatever follows. A nonzero value means the connection
    /// was reused: hyper-util resends an unprocessed request on a newly
    /// acquired connection only when its connection was reused.
    fn sequence_number(&self) -> Option<u64>;
}

#[cfg(test)]
thread_local! {
    static AFTER_REFUSAL_CAUSE_SAMPLE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs `hook` once, right after the next refusal on this thread (by a
/// connection or an HTTP/2 peer) samples its request's selected cause. Tests
/// use it to land another thread's cancellation in that window.
#[cfg(test)]
pub(crate) fn after_next_refusal_cause_sample(hook: impl FnOnce() + 'static) {
    AFTER_REFUSAL_CAUSE_SAMPLE.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(test)]
pub(crate) fn refusal_cause_sampled() {
    let hook = AFTER_REFUSAL_CAUSE_SAMPLE.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}

/// `now` plus `timeout`, or `None` for a zero `timeout`. An unrepresentable instant becomes
/// thirty years from `now`, as in `Host::deadline_after`.
fn after(now: Instant, timeout: Duration) -> Option<Instant> {
    (!timeout.is_zero()).then(|| {
        now.checked_add(timeout)
            .unwrap_or_else(|| now + Duration::from_secs(86_400 * 365 * 30))
    })
}

/// Where an owned driver contained a panic.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PanicSite {
    /// A driver turn, outside any narrower boundary.
    DriverTurn,
    /// An upstream session's admission callbacks: its `OwnedUpstreamObserver` and the
    /// refusals of queued submissions.
    UpstreamObserver,
    /// A retiring or cancelled exchange: its `complete`, `cancel` or destructor, its source's
    /// `stop_reading` or destructor, or a value it owned.
    ExchangeRetirement,
    /// A byte-event callback.
    ByteEvent,
    /// A request head's encoded-headers callback, or the head event's destructor.
    HeadersEncoded,
    /// A client request's upload: its source, resume or ingress-body callback.
    UploadBody,
    /// A client request's `OwnedResponseObserver`.
    ResponseObserver,
    /// The refusal of a client submission the driver has not committed: its source's
    /// `stop_reading` or destructor, its submitter's waker, or a value it owned.
    Submission,
    /// The transport's close or a cancellation waker.
    Transport,
    /// A client request's commitment, which runs no application code.
    Commit,
    /// A step of the teardown that follows a Driver-scope panic, or a field dropped as the
    /// driver is released.
    Teardown,
}

impl PanicSite {
    const fn scope(self) -> ContainedPanicScope {
        match self {
            Self::ExchangeRetirement
            | Self::ByteEvent
            | Self::HeadersEncoded
            | Self::UploadBody
            | Self::ResponseObserver
            | Self::Submission => ContainedPanicScope::Exchange,
            Self::UpstreamObserver => ContainedPanicScope::Connection,
            Self::DriverTurn | Self::Transport | Self::Commit | Self::Teardown => {
                ContainedPanicScope::Driver
            }
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::DriverTurn => "driver_turn",
            Self::UpstreamObserver => "upstream_observer",
            Self::ExchangeRetirement => "exchange_retirement",
            Self::ByteEvent => "byte_event",
            Self::HeadersEncoded => "headers_encoded",
            Self::UploadBody => "upload_body",
            Self::ResponseObserver => "response_observer",
            Self::Submission => "submission",
            Self::Transport => "transport",
            Self::Commit => "commit",
            Self::Teardown => "teardown",
        }
    }
}

/// Reports a contained panic to the worker: its `WorkerPollStats` count and, under the runtime's
/// `observability` feature, an error event. The caller still disposes of `payload`.
#[cold]
#[inline(never)]
pub(crate) fn report_contained_panic(
    context: &WorkerContext,
    site: PanicSite,
    stream: Option<StreamId>,
    payload: &(dyn Any + Send),
) {
    #[cfg(test)]
    CONTAINED_PANICS.with_borrow_mut(|reports| {
        let message = payload
            .downcast_ref::<&'static str>()
            .map(|text| (*text).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned());
        reports.push((site, stream, message));
    });
    context.record_contained_panic(
        site.scope(),
        site.name(),
        stream.map(StreamId::get),
        payload,
    );
}

#[cfg(test)]
thread_local! {
    static CONTAINED_PANICS: RefCell<Vec<(PanicSite, Option<StreamId>, Option<String>)>> =
        const { RefCell::new(Vec::new()) };
}

/// Takes the panics the owned drivers on this thread reported, in order, with each one's site,
/// stream and message.
#[cfg(test)]
pub(crate) fn take_contained_panics() -> Vec<(PanicSite, Option<StreamId>, Option<String>)> {
    CONTAINED_PANICS.take()
}

/// An owned driver's read: through the transport's [`SessionReader`] when it offers one, else
/// through one `SessionTransport::read` future per read. The path is chosen at each call site
/// and each path is out of line, so neither inlines the other's code.
pub(crate) struct ReadSlot {
    reader: Option<Box<dyn SessionReader>>,
    timeout: Duration,
    cancellation: CancellationToken,
    read: Option<SlotRead>,
    /// The read last returned drained the transport (`SessionReader::is_drained`): a read started
    /// before the waker of the poll that returned it fires would pend. Always false without a
    /// reader.
    drained: bool,
}

/// A started read.
enum SlotRead {
    /// A `SessionTransport::read` future.
    Future(LocalTransportFuture<Result<SessionRead, HttpError>>),
    /// The reader's started read.
    Reader,
}

impl ReadSlot {
    /// Acquires `transport`'s reader for reads with `timeout` and `cancellation`.
    pub(crate) fn new(
        transport: &dyn SessionTransport,
        context: &WorkerContext,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> Result<Self, HttpError> {
        Ok(Self {
            reader: transport.try_reader(context, timeout, cancellation.clone())?,
            timeout,
            cancellation,
            read: None,
            drained: false,
        })
    }

    /// Whether a started read has not yet been returned by `poll`.
    pub(crate) fn is_reading(&self) -> bool {
        self.read.is_some()
    }

    /// Whether reads go through the transport's [`SessionReader`] rather than one read future
    /// each.
    pub(crate) fn uses_reader(&self) -> bool {
        self.reader.is_some()
    }

    /// Whether the read last returned drained the transport. A driver then starts its next read
    /// only once its read waker fires.
    pub(crate) fn is_drained(&self) -> bool {
        self.drained
    }

    /// Whether the reader reports the peer's FIN or RST in the transport
    /// (`SessionReader::peer_closed`). Always false without a reader.
    pub(crate) fn peer_closed(&self) -> bool {
        self.reader
            .as_ref()
            .is_some_and(|reader| reader.peer_closed())
    }

    /// Starts a read of at most `maximum` bytes that first offers `allocation_size` bytes, and
    /// polls it immediately. A `Ready` result ends the started read.
    #[inline(always)]
    pub(crate) fn poll_start(
        &mut self,
        transport: &dyn SessionTransport,
        context: &WorkerContext,
        waker: &mut Context<'_>,
        maximum: usize,
        allocation_size: usize,
    ) -> Poll<Result<SessionRead, HttpError>> {
        debug_assert!(
            self.read.is_none(),
            "a driver starts a read only when none is started"
        );
        // The read counts as started before its first poll, so a poll that panics leaves it
        // started, as a read started and then polled does.
        if self.reader.is_some() {
            self.poll_start_reader(waker, maximum, allocation_size)
        } else {
            self.poll_start_future(transport, context, waker, maximum, allocation_size)
        }
    }

    /// Polls the started read. A `Ready` result ends it.
    #[inline(always)]
    pub(crate) fn poll(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<SessionRead, HttpError>> {
        if self.reader.is_some() {
            self.poll_reader(context)
        } else {
            self.poll_future(context)
        }
    }

    /// `poll_start` without a reader.
    #[inline(never)]
    fn poll_start_future(
        &mut self,
        transport: &dyn SessionTransport,
        context: &WorkerContext,
        waker: &mut Context<'_>,
        maximum: usize,
        allocation_size: usize,
    ) -> Poll<Result<SessionRead, HttpError>> {
        self.read = Some(SlotRead::Future(transport.read(
            context,
            maximum,
            allocation_size,
            self.timeout,
            self.cancellation.clone(),
        )));
        self.poll_started_future(waker)
    }

    /// `poll` without a reader.
    #[inline(never)]
    fn poll_future(&mut self, context: &mut Context<'_>) -> Poll<Result<SessionRead, HttpError>> {
        self.poll_started_future(context)
    }

    #[inline(always)]
    fn poll_started_future(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<SessionRead, HttpError>> {
        let Some(SlotRead::Future(future)) = &mut self.read else {
            panic!("a polled read was started");
        };
        let polled = future.as_mut().poll(context);
        if polled.is_pending() {
            return Poll::Pending;
        }
        self.read = None;
        polled
    }

    /// `poll_start` through the reader.
    #[inline(never)]
    fn poll_start_reader(
        &mut self,
        waker: &mut Context<'_>,
        maximum: usize,
        allocation_size: usize,
    ) -> Poll<Result<SessionRead, HttpError>> {
        let reader = self
            .reader
            .as_mut()
            .expect("a reader read keeps its reader");
        self.read = Some(SlotRead::Reader);
        let result = ready!(reader.poll_start_read(waker, maximum, allocation_size));
        self.read = None;
        self.note_drained(Poll::Ready(result))
    }

    /// `poll` through the reader.
    #[inline(never)]
    fn poll_reader(&mut self, context: &mut Context<'_>) -> Poll<Result<SessionRead, HttpError>> {
        assert!(self.read.is_some(), "a polled read was started");
        let result = ready!(
            self.reader
                .as_mut()
                .expect("a reader read keeps its reader")
                .poll_read(context)
        );
        self.read = None;
        self.note_drained(Poll::Ready(result))
    }

    /// Drops the started read unfinished after its polls panicked: its future, or the reader that
    /// holds it, so no later poll reaches it.
    pub(crate) fn abandon(&mut self) {
        self.read = None;
        drop(self.reader.take());
    }

    fn note_drained(
        &mut self,
        polled: Poll<Result<SessionRead, HttpError>>,
    ) -> Poll<Result<SessionRead, HttpError>> {
        self.drained = match &polled {
            Poll::Ready(Ok(_)) => self
                .reader
                .as_ref()
                .is_some_and(|reader| reader.is_drained()),
            Poll::Ready(Err(_)) | Poll::Pending => false,
        };
        polled
    }
}

#[cfg(test)]
#[path = "../tests/read_slot.rs"]
mod read_slot_tests;
