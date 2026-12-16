/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Owned client sessions and their pools.
//!
//! [`OwnedClientSession`] runs one client connection on an owned upstream driver,
//! `OwnedH1UpstreamSession` for HTTP/1.1 or `OwnedH2UpstreamSession` for HTTP/2. The driver
//! polls the codec, the request uploads and the response sources from one future per
//! connection, with no task per request. With the `http3` feature, on Linux,
//! `OwnedClientSession::connect_http3` runs an HTTP/3 connection as a session of `roxygen_h3`'s
//! client endpoint driver, which serves all of the worker's HTTP/3 connections. The session's
//! run waits for the connection to close, and worker quiescence drains the connection through
//! both the endpoint driver and the run.
//!
//! It takes `ClientSession`'s inputs ([`ConnectionParams`], [`SessionParams`],
//! [`ClientAttachOptions`]) and keeps its lifetime rules. The driver's run is rooted in a
//! worker scope rather than in the handle. The attachment's cancellation cancels the session,
//! and worker quiescence closes its admission. Both close admission immediately, before the
//! run observes them. The attachment's cancellation takes precedence over quiescence and is
//! observed until the run's cleanup completes. [`OwnedClientSession::wait_closed`] reports the
//! run's outcome.
//!
//! A panic in the quiescence drain cancels the session and fails it with `INTERNAL_ERROR`, as
//! for a `ClientSession`. A panic the driver contains fails only its request, drains the
//! session, or ends the session with `Err(INTERNAL_ERROR)`, which `wait_closed` reports. On
//! HTTP/1.1, which cannot drop half a message, a request-scoped panic also ends the session.
//! Both kinds are counted in the worker's `WorkerPollStats`, and the worker keeps serving.
//!
//! A reservation's submission resolves when the driver commits the request, or at the first
//! response head, with the response's fresh [`HttpResponseSource`]. A caller that holds a
//! whole request source submits it with [`OwnedClientReservation::submit_source`] or
//! [`OwnedClientSession::send_request`], which read its head under cancellation first.
//! Submissions and requests report progress through `OwnedRequestProgressExt`.
//!
//! Unlike with a `ClientSession`, dropping every handle does not drain the session, because a
//! drain would reject a submission the driver has not committed yet. The connection stays
//! open until `close_when_idle`, `cancel`, the peer or worker quiescence closes it.
//!
//! # Session parameters
//!
//! These are rejected with `INVALID_STATE_TRANSITION` and an error that names the field,
//! instead of being ignored, before any dial unless ALPN must select the protocol first:
//!
//! - `lifecycle_observer`, `session_stats` and `header_codec_stats`.
//! - On HTTP/2, an `ENABLE_PUSH` setting other than 0. A TLS dial checks it against the
//!   protocol ALPN selects, so an HTTP/1.1 session ignores the setting.
//! - On HTTP/1.1, `ping_probes` with a nonzero interval, since PING is an HTTP/2 frame. A
//!   TLS dial checks the interval against the protocol ALPN selects, so a dial that ALPN
//!   puts on HTTP/1.1 fails.
//! - `ping_probes` with a nonzero interval and a zero timeout, which the protocols a TLS
//!   dial can select both refuse, so a dial and a dialing pool refuse it before any
//!   connection is made.
//! - `non_abortive_close` on TLS, in a dial or an attachment, as for a `ClientSession`.
//!
//! These behave as they do on `ClientSession`:
//!
//! - On HTTP/2, `settings`, `max_concurrent_outgoing_streams`, `connection_flow_control`,
//!   `header_indexing_strategy` and `ping_probes`, whose timeout the upstream observer
//!   reports.
//! - On HTTP/1.1, `unframed_bodiless_http1_requests`.
//! - On both, all three session timers, `deliver_ingress_before_abort` and, on a plaintext
//!   transport, `non_abortive_close`. On HTTP/1.1 the read timeout drains the connection and
//!   bounds the pause behind an unread response body, and the stream read timeout bounds each
//!   response read, a pull-through body's included, once the request's end is serialized.
//!
//! `upstream_observer` is the owned drivers' alone, and a classic `ClientSession` rejects
//! it. It is installed before the session runs and composed with its pool's observer.
//! Only HTTP/2 calls its stream and connection events; HTTP/1.1 calls its admission
//! events. `connect_http3` does not take this field.
//!
//! The one difference in the parameters above is that an HTTP/2 session adds
//! `ENABLE_PUSH=0` to settings that lack it, where `ClientSession` advertises 1. HTTP/1.1
//! sessions ignore the other HTTP/2-only fields and reject a nonzero `ping_probes`
//! interval.
//! Like uniplex sessions, HTTP/1.1 sessions read before committing a request, fail an
//! unstarted request when the peer closes, and batch ready output.
//!
//! # Pull-through reads
//!
//! An HTTP/1.1 session's driver runs under `OwnedH1UpstreamSession::run_pull_through`, with
//! the same stop check, quiescence drain and idle report. Each exchange selects how its
//! response is read: [`OwnedClientReservation::submit`] as on any session, or
//! [`OwnedClientReservation::submit_pull_through`], which resolves to an
//! [`OwnedClientPullThroughBody`] whose reads drive the connection once the request is
//! written. On HTTP/2 and HTTP/3 a pull-through submission is rejected with
//! `INVALID_STATE_TRANSITION` before it reaches the driver, and is not reported unprocessed.
//!
//! # Pooling
//!
//! [`OwnedHttpSessionPool`] pools owned sessions with `HttpSessionPool`'s scheduler: sessions
//! it dials to one address under `PoolParams`, or attached sessions a factory creates under
//! `AttachedPoolParams`. [`OwnedClientConnectionCache`] keeps a dialing pool for each
//! destination. See [`OwnedSessionAcquisition`] for how acquisitions select, wait and dial. A
//! reservation taken on a pooled session's handle counts in the pool as one made by the pool's
//! acquisition. A session the pool retires or drains rejects the handle's reservations, as a
//! `ClientSession`'s draining flag does. A pool holds HTTP/1.1 and HTTP/2 sessions only.

use std::cell::Cell;
use std::cell::RefCell;
use std::future::Future;
use std::future::poll_fn;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::rc::Weak;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use roxygen_codec::CodecSetting;
use roxygen_core::body_event_queue::HttpBodySource;
use roxygen_core::connection::ConnectionContext;
use roxygen_core::connection::TransportSecurity;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::exchange::ExchangeCompletion;
use roxygen_core::http::CodecProtocol;
use roxygen_core::ids::StreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::message::SocketAddress;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_core::stream_source::HttpResponseSource;
#[cfg(all(target_os = "linux", feature = "http3"))]
use roxygen_h3::client::OwnedH3ExclusiveSubmission;
#[cfg(all(target_os = "linux", feature = "http3"))]
use roxygen_h3::client::OwnedH3UpstreamHandle;
#[cfg(all(target_os = "linux", feature = "http3"))]
use roxygen_h3::client::OwnedH3UpstreamRequest;
#[cfg(all(target_os = "linux", feature = "http3"))]
use roxygen_h3::client::OwnedH3UpstreamReservation;
use roxygen_runtime::cancellation::CancellationSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::cancellation::CancellationWakeRegistration;
use roxygen_runtime::panic::discard_panic;
use roxygen_runtime::worker::ContainedPanicScope;
use roxygen_runtime::worker::WorkerContext;
use roxygen_runtime::worker::WorkerHandle;
use roxygen_runtime::worker::WorkerId;
use roxygen_runtime::worker::WorkerQuiescing;
use roxygen_session::driver::RunSummary;
use roxygen_session::driver::SessionConfig;
use roxygen_session::driver::SessionTransport;
use roxygen_session::experimental::OwnedRequestProgressExt;
use roxygen_session::http2::Http2SessionConfig;
use roxygen_session::owned::OwnedSubmissionRetirement;
use roxygen_session::owned::OwnedUpstreamDrain;
use roxygen_session::owned::OwnedUpstreamObserver;
use roxygen_session::owned_h1::Http1DriverConfig;
use roxygen_session::owned_h1::OwnedH1ExclusiveSubmission;
use roxygen_session::owned_h1::OwnedH1Options;
use roxygen_session::owned_h1::OwnedH1PullThroughBody;
use roxygen_session::owned_h1::OwnedH1PullThroughSubmission;
use roxygen_session::owned_h1::OwnedH1UpstreamHandle;
use roxygen_session::owned_h1::OwnedH1UpstreamRequest;
use roxygen_session::owned_h1::OwnedH1UpstreamReservation;
use roxygen_session::owned_h1::OwnedH1UpstreamSession;
use roxygen_session::owned_h2::OwnedH2ExclusiveSubmission;
use roxygen_session::owned_h2::OwnedH2Options;
use roxygen_session::owned_h2::OwnedH2UpstreamHandle;
use roxygen_session::owned_h2::OwnedH2UpstreamRequest;
use roxygen_session::owned_h2::OwnedH2UpstreamReservation;
use roxygen_session::owned_h2::OwnedH2UpstreamSession;
use roxygen_transport::byte_stream::OwnedByteStream;
use roxygen_transport::byte_stream::TransportRetirement;

use crate::connector::ClientAttachOptions;
use crate::connector::ClientTransportOptions;
use crate::connector::ConnectionParams;
use crate::connector::LocalClientFuture;
use crate::connector::SessionCompletion;
use crate::connector::SessionCompletionPublisher;
use crate::connector::SessionParams;
use crate::connector::SessionRequestCancellation;
use crate::connector::check_attachment_admission;
use crate::connector::client_error;
use crate::connector::connection_context;
use crate::connector::dial;
use crate::connector::http2_session_config;
use crate::connector::non_abortive_close_with_tls;
#[cfg(all(target_os = "linux", feature = "http3"))]
use crate::connector::session_completed;
use crate::connector::session_config_for_params;
use crate::connector::wait_session_completion;
use crate::pool::PoolState;
use crate::pool::PooledSession;
use crate::pool::SessionSlot;
use crate::pool::count_pool_stats;
use crate::pool::notify_session_event;
use crate::pool::record_reservation;
use crate::pool::record_returning;

#[cfg(all(target_os = "linux", feature = "http3"))]
mod http3;
mod pool;
mod source;

#[cfg(all(target_os = "linux", feature = "http3"))]
pub use http3::Http3ConnectParams;
pub use pool::OwnedAttachedSessionFactory;
pub use pool::OwnedClientConnectionCache;
pub use pool::OwnedGetSessionResult;
pub use pool::OwnedHttpSessionPool;
pub use pool::OwnedPoolStats;
pub use pool::OwnedSessionAcquisition;
pub use pool::OwnedSessionSelection;
pub use source::OwnedClientSourceSubmission;

/// HTTP/2 `SETTINGS_ENABLE_PUSH`.
const ENABLE_PUSH: u16 = 2;

/// A cloneable owner-local handle for one client connection on an owned
/// upstream driver.
#[derive(Clone)]
pub struct OwnedClientSession {
    inner: Rc<SessionInner>,
}

/// `cancellation` is requested by `cancel`, so a request head read that has
/// not reached the driver fails as a `ClientSession`'s does.
struct SessionInner {
    upstream: Upstream,
    connection: Arc<ConnectionContext>,
    local_address: SocketAddress,
    peer_address: SocketAddress,
    tls_session_reused: bool,
    transport_retirement: Option<TransportRetirement>,
    completion: SessionCompletion,
    attachment: CancellationToken,
    cancellation: CancellationSource,
    worker: WorkerHandle,
    worker_id: WorkerId,
    started: Instant,
    pool: PoolBinding,
    observer: Rc<SessionObserver>,
}

/// A pooled session's link to its [`OwnedHttpSessionPool`].
struct PoolBinding {
    pool: RefCell<Option<Weak<RefCell<PoolState>>>>,
    /// The pool closed admission, or the driver reported that it closed.
    draining: Cell<bool>,
    /// The session had zero capacity when it was last reserved or reported.
    full: Cell<bool>,
    /// The session was idle at its last report to the pool, or it is not pooled.
    reported_idle: Cell<bool>,
    /// The session has taken a reservation since it was pooled. Until then the
    /// pool does not count it idle, as a `ClientSession` is not idle before its
    /// first `DeactivateConnection`.
    reserved: Cell<bool>,
    /// The waiter of the acquisition that waits for the slot the driver is
    /// about to return, instead of dialing.
    claimant: Cell<Option<u64>>,
    /// The slot of the session's entry in its pool's list, so that the pool
    /// can locate the entry without a search.
    slot: Cell<Option<SessionSlot>>,
    /// Set when the session stops taking requests without notifying its pool,
    /// so that the pool's selection index rechecks every session.
    unsettled: RefCell<Option<Rc<Cell<bool>>>>,
}

impl Default for PoolBinding {
    fn default() -> Self {
        Self {
            pool: RefCell::new(None),
            draining: Cell::new(false),
            full: Cell::new(false),
            reported_idle: Cell::new(true),
            reserved: Cell::new(false),
            claimant: Cell::new(None),
            slot: Cell::new(None),
            unsettled: RefCell::new(None),
        }
    }
}

impl SessionInner {
    /// Marks the session's pool, if any, to recheck every session, for a session
    /// that stops taking requests without notifying the pool, as on cancellation.
    fn unsettle_pool(&self) {
        if let Some(unsettled) = self.pool.unsettled.borrow().as_ref() {
            unsettled.set(true);
        }
    }
}

/// What a pooled session reports to its pool, as a `ClientSession`'s lifecycle
/// events report to an `HttpSessionPool`.
#[derive(Clone, Copy)]
enum PoolEvent {
    /// A released slot left capacity available (`TransactionDetached`,
    /// `OutgoingCapacityReleased`).
    CapacityAvailable,
    /// The driver closed admission (`OutgoingAdmissionClosed`).
    AdmissionClosed,
    /// The driver published the connection idle at the end of a turn
    /// (`DeactivateConnection`).
    Idle,
}

/// The driver's callbacks, which feed the pool's notifications and counters.
#[derive(Clone)]
struct PoolObserver {
    session: Weak<SessionInner>,
    /// Held apart from `session` because the driver still reports stream resets after the
    /// pool drops a closed session and its handles are gone.
    pool: Weak<RefCell<PoolState>>,
}

impl PoolObserver {
    /// Updates the pool's stats, if the pool is still alive.
    fn count(&self, count: impl FnOnce(&mut OwnedPoolStats)) {
        if let Some(pool) = self.pool.upgrade() {
            count_pool_stats(&pool, count);
        }
    }
}

impl OwnedUpstreamObserver for PoolObserver {
    fn capacity_available(&self) {
        if let Some(inner) = self.session.upgrade() {
            notify_pool(&inner, PoolEvent::CapacityAvailable);
        }
    }

    fn admission_closed(&self) {
        if let Some(inner) = self.session.upgrade() {
            let retired = inner.pool.draining.replace(true);
            let peer_goaway = match &inner.upstream {
                Upstream::Http2(handle) if !retired => handle.peer_goaway(),
                _ => None,
            };
            if retired || peer_goaway.is_some() {
                self.count(|stats| match peer_goaway {
                    None => stats.local_drains += 1,
                    Some(code) => {
                        stats.peer_goaways += 1;
                        if code != HttpErrorCode::NO_ERROR {
                            stats.peer_goaway_errors += 1;
                        }
                    }
                });
            }
            notify_pool(&inner, PoolEvent::AdmissionClosed);
        }
    }

    fn peer_reset(&self, _stream: StreamId, code: HttpErrorCode) {
        // A NO_ERROR reset only stopped an upload whose response arrived whole.
        if code == HttpErrorCode::NO_ERROR {
            return;
        }
        self.count(|stats| {
            if code == HttpErrorCode::REFUSED_STREAM {
                stats.refused_streams += 1;
            } else {
                stats.reset_streams += 1;
            }
        });
    }
}

/// The one observer a driver takes, composed of the caller's and its pool's. The caller's
/// runs first, so a relay's state is current before the pool wakes a waiter, and each runs
/// under its own unwind boundary: a caller that panics does not keep the pool's callback
/// from running, and the first panic then reaches the driver, which contains it and drains
/// the session.
struct SessionObserver {
    caller: Option<Rc<dyn OwnedUpstreamObserver>>,
    pool: RefCell<Option<PoolObserver>>,
    installed: Cell<bool>,
    admission_closed: Cell<bool>,
}

impl SessionObserver {
    fn new(caller: Option<Rc<dyn OwnedUpstreamObserver>>) -> Self {
        Self {
            caller,
            pool: RefCell::new(None),
            installed: Cell::new(false),
            admission_closed: Cell::new(false),
        }
    }

    fn both(&self, event: impl Fn(&dyn OwnedUpstreamObserver)) {
        let mut panic = None;
        if let Some(caller) = &self.caller
            && let Err(payload) = catch_unwind(AssertUnwindSafe(|| event(caller.as_ref())))
        {
            panic = Some(payload);
        }
        let pool = self.pool.borrow().clone();
        if let Some(pool) = pool
            && let Err(payload) = catch_unwind(AssertUnwindSafe(|| event(&pool)))
        {
            match panic {
                None => panic = Some(payload),
                Some(_) => discard_panic(payload),
            }
        }
        if let Some(payload) = panic {
            resume_unwind(payload);
        }
    }

    /// An event only the caller consumes, so a pooled session without a caller's observer
    /// takes only the driver's call.
    fn caller(&self, event: impl FnOnce(&dyn OwnedUpstreamObserver)) {
        if let Some(caller) = &self.caller {
            event(caller.as_ref());
        }
    }
}

impl OwnedUpstreamObserver for SessionObserver {
    fn capacity_released(&self, stream: StreamId) {
        self.caller(|observer| observer.capacity_released(stream));
    }

    fn capacity_released_before_delivery(&self, stream: StreamId) {
        self.caller(|observer| observer.capacity_released_before_delivery(stream));
    }

    fn released_submission_retired(&self, stream: StreamId, retirement: OwnedSubmissionRetirement) {
        self.caller(|observer| observer.released_submission_retired(stream, retirement));
    }

    fn capacity_available(&self) {
        self.both(|observer| observer.capacity_available());
    }

    fn admission_closed(&self) {
        self.admission_closed.set(true);
        self.both(|observer| observer.admission_closed());
    }

    fn peer_reset(&self, stream: StreamId, code: HttpErrorCode) {
        self.both(|observer| observer.peer_reset(stream, code));
    }

    fn peer_goaway(&self, last_good_stream: StreamId) {
        self.caller(|observer| observer.peer_goaway(last_good_stream));
    }

    fn ingress_message(&self, stream: StreamId) {
        self.caller(|observer| observer.ingress_message(stream));
    }

    fn ingress_error(&self, stream: Option<StreamId>) {
        self.caller(|observer| observer.ingress_error(stream));
    }

    fn request_end(&self, stream: StreamId) {
        self.caller(|observer| observer.request_end(stream));
    }

    fn stream_retired(&self, stream: StreamId) {
        self.caller(|observer| observer.stream_retired(stream));
    }

    fn drain_started(&self, drain: OwnedUpstreamDrain) {
        self.caller(|observer| observer.drain_started(drain));
    }

    fn connection_failed(&self) {
        self.caller(|observer| observer.connection_failed());
    }

    fn transport_eof(&self) {
        self.caller(|observer| observer.transport_eof());
    }

    fn ping_timeout(&self) {
        self.caller(|observer| observer.ping_timeout());
    }

    fn session_destroyed(&self) {
        self.caller(|observer| observer.session_destroyed());
    }
}

/// Reports `event` to the session's pool, if it is pooled. A session with
/// capacity again wakes as many waiters as it can serve, and one whose
/// admission closed wakes one, which dials its replacement. As for a
/// `ClientSession`, the wake count ignores the worker's admission state, which
/// the woken acquisitions check.
fn notify_pool(inner: &Rc<SessionInner>, event: PoolEvent) {
    let Some(pool) = inner.pool.pool.borrow().as_ref().and_then(Weak::upgrade) else {
        return;
    };
    let session = OwnedClientSession {
        inner: Rc::clone(inner),
    };
    let (enqueue_back, wake_count, release_idle) = match event {
        PoolEvent::CapacityAvailable => {
            let available = session.selectable_capacity();
            let was_full = inner.pool.full.replace(available == 0);
            (
                was_full && available != 0,
                usize::try_from(available).unwrap_or(usize::MAX),
                true,
            )
        }
        PoolEvent::AdmissionClosed => (false, 1, false),
        PoolEvent::Idle => {
            let available = session.selectable_capacity();
            inner.pool.full.set(available == 0);
            (
                available != 0,
                usize::try_from(available).unwrap_or(usize::MAX),
                true,
            )
        }
    };
    inner.pool.reported_idle.set(session.is_idle());
    notify_session_event(
        &pool,
        inner.worker_id,
        Some(&PooledSession::Owned(session)),
        enqueue_back,
        wake_count,
        release_idle,
    );
}

/// Records a pooled HTTP/1.1 session whose slot is returning, since a pool event does not
/// report that: it moves to the back of the pool's order, and an indexed pool lists it for
/// selection. If the pool is borrowed further up the stack, its index is marked unsettled
/// instead, so that its next pass includes the session; a pool that scans finds the session
/// where it is.
fn report_returning(inner: &Rc<SessionInner>) {
    let Some(pool) = inner.pool.pool.borrow().as_ref().and_then(Weak::upgrade) else {
        return;
    };
    let session = OwnedClientSession {
        inner: Rc::clone(inner),
    };
    if session.is_draining() || !session.is_returning() {
        return;
    }
    if !record_returning(&pool, &PooledSession::Owned(session)) {
        inner.unsettle_pool();
    }
}

#[derive(Clone)]
enum Upstream {
    Http1(OwnedH1UpstreamHandle),
    Http2(OwnedH2UpstreamHandle),
    #[cfg(all(target_os = "linux", feature = "http3"))]
    Http3(OwnedH3UpstreamHandle),
}

impl Upstream {
    fn protocol(&self) -> CodecProtocol {
        match self {
            Self::Http1(_) => CodecProtocol::Http11,
            Self::Http2(_) => CodecProtocol::Http2,
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Self::Http3(_) => CodecProtocol::Http3,
        }
    }

    fn available_capacity(&self) -> u32 {
        match self {
            Self::Http1(handle) => handle.available_capacity(),
            Self::Http2(handle) => handle.available_capacity(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Self::Http3(handle) => handle.available_capacity(),
        }
    }

    fn is_idle(&self) -> bool {
        match self {
            Self::Http1(handle) => handle.is_idle(),
            Self::Http2(handle) => handle.is_idle(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Self::Http3(handle) => handle.is_idle(),
        }
    }

    /// HTTP/1.1 only. An HTTP/2 or HTTP/3 stream's capacity returns immediately.
    fn returning_capacity(&self) -> u32 {
        match self {
            Self::Http1(handle) => handle.returning_capacity(),
            Self::Http2(_) => 0,
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Self::Http3(_) => 0,
        }
    }

    fn close_when_idle(&self) -> Result<bool, HttpError> {
        match self {
            Self::Http1(handle) => handle.close_when_idle(),
            Self::Http2(handle) => handle.close_when_idle(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Self::Http3(handle) => handle.close_when_idle(),
        }
    }

    fn cancel(&self) {
        match self {
            Self::Http1(handle) => handle.cancel(),
            Self::Http2(handle) => handle.cancel(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Self::Http3(handle) => handle.cancel(),
        }
    }

    fn is_finished(&self) -> bool {
        match self {
            Self::Http1(handle) => handle.is_finished(),
            Self::Http2(handle) => handle.is_finished(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Self::Http3(handle) => handle.is_finished(),
        }
    }

    /// Installs the session's composed observer, once. A finished session rejects it.
    fn install_observer(&self, observer: &Rc<SessionObserver>) {
        if observer.installed.replace(true) {
            return;
        }
        let observer = Rc::clone(observer) as Rc<dyn OwnedUpstreamObserver>;
        // A finished session rejects the observer, and its observer does not run.
        let _ = match self {
            Self::Http1(handle) => handle.set_observer(observer),
            Self::Http2(handle) => handle.set_observer(observer),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Self::Http3(handle) => handle.set_observer(observer),
        };
    }
}

impl OwnedClientSession {
    /// Dials `address` through the connector's dial, as `HttpConnector::connect` dials a
    /// `ClientSession`: TCP with `connection`'s TCP options, then TLS when `connection`
    /// selects it, with its identity validation and session caching. The owned driver runs
    /// `connection.plaintext_protocol`, or the protocol ALPN selects. Parameters the drivers
    /// cannot support are rejected before the dial, except `ENABLE_PUSH` and the
    /// `ping_probes` interval over TLS, which are checked against the protocol ALPN
    /// selects.
    pub fn connect(
        context: &WorkerContext,
        address: SocketAddress,
        timeout: Duration,
        connection: ConnectionParams,
        session: SessionParams,
        cancellation: CancellationToken,
    ) -> LocalClientFuture<Result<Self, HttpError>> {
        let context = context.clone();
        Box::pin(async move {
            check_attachment_admission(&context, &cancellation)?;
            let config = DriverConfig::before_dial(&connection, &session)?;
            let dialed = dial(
                &context,
                address,
                timeout,
                connection,
                session.non_abortive_close,
                cancellation.clone(),
            )
            .await?;
            check_attachment_admission(&context, &cancellation)?;
            let config = match config {
                Some(config) => config,
                None => DriverConfig::new(dialed.protocol, &session)?,
            };
            start(
                &context,
                dialed.transport,
                config,
                ConnectionMetadata {
                    connection: dialed.connection,
                    tls_session_reused: dialed.tls_session_reused,
                    transport_retirement: dialed.transport_retirement,
                },
                CancellationToken::never(),
                session.upstream_observer.clone(),
            )
        })
    }

    /// Starts the owned driver for `options.protocol` on an established transport, on its
    /// owner worker, as `ClientSession::attach_transport` does. Cancelling
    /// `options.cancellation` cancels the session.
    pub fn attach(
        worker: &WorkerContext,
        transport: OwnedByteStream,
        options: ClientAttachOptions,
    ) -> Result<Self, HttpError> {
        check_attachment_admission(worker, &options.cancellation)?;
        let mut config = DriverConfig::new(options.protocol, &options.session)?;
        if options.session.non_abortive_close {
            if options.security == TransportSecurity::Tls {
                return Err(non_abortive_close_with_tls());
            }
            transport.enable_non_abortive_close(worker)?;
        }
        let limits = transport.limits(worker)?;
        let metadata = ConnectionMetadata {
            connection: connection_context(
                worker,
                &transport,
                options.security,
                options.upstream_origin,
            )?,
            tls_session_reused: false,
            transport_retirement: transport.retirement(),
        };
        let io = config.io_mut();
        io.maximum_read_size = io.maximum_read_size.min(limits.maximum_read_size());
        io.read_allocation_size = io.read_allocation_size.min(limits.maximum_read_size());
        io.maximum_write_size = io.maximum_write_size.min(limits.maximum_write_size());
        start(
            worker,
            Rc::new(transport),
            config,
            metadata,
            options.cancellation,
            options.session.upstream_observer.clone(),
        )
    }

    /// The wire protocol of the session's driver.
    pub fn protocol(&self) -> CodecProtocol {
        self.inner.upstream.protocol()
    }

    /// Immutable connection metadata that can cross a thread boundary.
    pub fn connection_context(&self) -> &Arc<ConnectionContext> {
        &self.inner.connection
    }

    /// Whether the dial's TLS handshake resumed a session. Attached and HTTP/3
    /// sessions report false.
    pub fn tls_session_reused(&self) -> bool {
        self.inner.tls_session_reused
    }

    pub fn local_address(&self) -> &SocketAddress {
        &self.inner.local_address
    }

    pub fn peer_address(&self) -> &SocketAddress {
        &self.inner.peer_address
    }

    /// An observer that reports when the transport's I/O value and close scope
    /// are retired, as `ClientSession::transport_retirement` reports. HTTP/3
    /// sessions do not have one.
    pub fn transport_retirement(&self) -> Option<TransportRetirement> {
        self.inner.transport_retirement.clone()
    }

    /// The number of requests the connection can take now.
    ///
    /// This is 0 once the session or its attachment is cancelled, the worker
    /// stops accepting work or the session's pool closes its admission.
    /// Otherwise, on HTTP/1.1 it is 1 while the one slot is free or returning
    /// and the driver's admission is open. On HTTP/2 it is the lower of the
    /// local and the peer's `MAX_CONCURRENT_STREAMS`, less the reserved and
    /// active streams. On HTTP/3 it is the local limit less the active
    /// requests, or the request streams that the peer's limit lets the
    /// connection open if fewer, less the reservations.
    pub fn available_capacity(&self) -> u32 {
        if self.admission_closed() {
            return 0;
        }
        self.inner.upstream.available_capacity()
    }

    /// Whether the session has no outstanding reservation, exchange, upload or write.
    pub fn is_idle(&self) -> bool {
        self.inner.upstream.is_idle()
    }

    /// Whether the driver's run has completed. An HTTP/3 session's run completes once its
    /// connection has drained after its close, or its session is dropped.
    pub fn is_finished(&self) -> bool {
        match &self.inner.upstream {
            Upstream::Http1(handle) => handle.is_finished(),
            Upstream::Http2(handle) => handle.is_finished(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Upstream::Http3(_) => session_completed(&self.inner.completion),
        }
    }

    /// Takes one admission slot.
    ///
    /// Fails with `DROPPED`, as `ClientSession::reserve_request` does, once the session
    /// or its attachment is cancelled, the worker stops accepting work or the pool closes its
    /// admission, even before the run observes it. Otherwise fails with `REFUSED_STREAM`
    /// when no slot is available. A pooled session's pool records the reservation as if
    /// its own acquisition made it.
    pub fn reserve_request(&self) -> Result<OwnedClientReservation, HttpError> {
        if self.admission_closed() {
            return Err(admission_closed_error());
        }
        let pool = self
            .inner
            .pool
            .pool
            .borrow()
            .as_ref()
            .and_then(Weak::upgrade);
        match pool {
            Some(pool) => self.reserve_for_pool(&pool),
            None => self.reserve_upstream(),
        }
    }

    /// Reserves a slot and sends `source` on it, reading its head under
    /// `cancellation` first ([`OwnedClientSourceSubmission`]). A session that
    /// does not have a slot available, or whose admission is closed, fails the
    /// submission with `reserve_request`'s error and drops the source.
    pub fn send_request(
        &self,
        source: HttpSourceHolder,
        cancellation: CancellationToken,
    ) -> OwnedClientSourceSubmission {
        self.send_request_with_commit_timeout(source, cancellation, Duration::ZERO)
    }

    /// Like [`send_request`](Self::send_request), but a nonzero `commit_timeout`
    /// bounds the wait for the driver to commit the request, from the poll that
    /// submits its head. `HttpClient` passes its request timeout, so a request
    /// queued on a connection that cannot commit it fails as a response read
    /// that times out does.
    pub(crate) fn send_request_with_commit_timeout(
        &self,
        source: HttpSourceHolder,
        cancellation: CancellationToken,
        commit_timeout: Duration,
    ) -> OwnedClientSourceSubmission {
        match self.reserve_request() {
            Ok(reservation) => {
                reservation.submit_source_with_commit_timeout(source, cancellation, commit_timeout)
            }
            Err(error) => OwnedClientSourceSubmission::failed(error),
        }
    }

    /// Sends `source` on `reservation`, reading its head under
    /// `cancellation` first ([`OwnedClientSourceSubmission`]). A reservation
    /// of another session fails the submission with `INTERNAL_ERROR` and
    /// drops the source unpolled.
    pub fn send_reserved_request(
        &self,
        source: HttpSourceHolder,
        reservation: OwnedClientReservation,
        cancellation: CancellationToken,
    ) -> OwnedClientSourceSubmission {
        self.send_reserved_request_with_commit_timeout(
            source,
            reservation,
            cancellation,
            Duration::ZERO,
        )
    }

    /// Like [`send_reserved_request`](Self::send_reserved_request), with
    /// `send_request_with_commit_timeout`'s bound on the commit.
    pub(crate) fn send_reserved_request_with_commit_timeout(
        &self,
        source: HttpSourceHolder,
        reservation: OwnedClientReservation,
        cancellation: CancellationToken,
        commit_timeout: Duration,
    ) -> OwnedClientSourceSubmission {
        if !self.owns_reservation(&reservation) {
            return OwnedClientSourceSubmission::failed(client_error(
                HttpErrorCode::INTERNAL_ERROR,
                b"reservation does not belong to this session",
            ));
        }
        reservation.submit_source_with_commit_timeout(source, cancellation, commit_timeout)
    }

    pub(crate) fn owns_reservation(&self, reservation: &OwnedClientReservation) -> bool {
        Weak::ptr_eq(&reservation.session, &Rc::downgrade(&self.inner))
    }

    /// Like `reserve_request` on a session of `pool`, but skips the worker
    /// admission check, which the pool's acquisition step already made.
    pub(crate) fn reserve_pooled(
        &self,
        pool: &Rc<RefCell<PoolState>>,
    ) -> Result<OwnedClientReservation, HttpError> {
        if self.session_admission_closed() {
            return Err(admission_closed_error());
        }
        self.reserve_for_pool(pool)
    }

    /// Reserves a slot and records it with `pool`, as a `ClientSession`'s
    /// `TransactionAttached` event does. The session stops being idle, and
    /// moves to the back if it was idle or became full.
    fn reserve_for_pool(
        &self,
        pool: &Rc<RefCell<PoolState>>,
    ) -> Result<OwnedClientReservation, HttpError> {
        let was_idle = self.is_pooled_idle();
        let reservation = self.reserve_upstream()?;
        let full = self.selectable_capacity() == 0;
        self.inner.pool.full.set(full);
        self.inner.pool.reported_idle.set(false);
        self.inner.pool.reserved.set(true);
        record_reservation(
            pool,
            &PooledSession::Owned(self.clone()),
            was_idle,
            was_idle || full,
        );
        Ok(reservation)
    }

    fn reserve_upstream(&self) -> Result<OwnedClientReservation, HttpError> {
        Ok(OwnedClientReservation {
            upstream: match &self.inner.upstream {
                Upstream::Http1(handle) => Reservation::Http1(handle.reserve_request()?),
                Upstream::Http2(handle) => Reservation::Http2(handle.reserve_request()?),
                #[cfg(all(target_os = "linux", feature = "http3"))]
                Upstream::Http3(handle) => Reservation::Http3(handle.reserve_request()?),
            },
            dialed_for_acquisition: false,
            session_cancellation: self.request_cancellation(),
            session: Rc::downgrade(&self.inner),
        })
    }

    /// Closes admission and closes the connection once its exchanges retire.
    /// Returns whether this call changed the session's state.
    pub fn close_when_idle(&self) -> Result<bool, HttpError> {
        self.inner.upstream.close_when_idle()
    }

    /// Fails the connection with `CORO_CANCELLED`: admission closes, live
    /// exchanges fail and the transport resets, or on HTTP/3 the connection
    /// closes. A waker that a pending head read registered can panic when it
    /// is woken. The driver is cancelled either way, and the first panic then
    /// resumes.
    pub fn cancel(&self) {
        self.inner.unsettle_pool();
        let mut panic = catch_unwind(AssertUnwindSafe(|| {
            self.inner.cancellation.request_cancellation()
        }))
        .err();
        if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| self.inner.upstream.cancel())) {
            match panic {
                None => panic = Some(secondary),
                Some(_) => discard_panic(secondary),
            }
        }
        if let Some(panic) = panic {
            resume_unwind(panic);
        }
    }

    /// The tokens a request head read is gated on: this session's cancel and
    /// its attachment's.
    fn request_cancellation(&self) -> SessionRequestCancellation {
        SessionRequestCancellation::new(
            self.inner.cancellation.token(),
            self.inner.attachment.clone(),
        )
    }

    /// Waits for the driver's outcome once its run, including I/O cleanup, has
    /// completed. Dropping the future does not affect the session. An HTTP/3
    /// session's summary is empty.
    pub fn wait_closed(&self) -> LocalClientFuture<Result<RunSummary, HttpError>> {
        wait_session_completion(&self.inner.completion)
    }

    /// Like `ClientSession`'s admission check, before the run's next poll.
    fn admission_closed(&self) -> bool {
        self.session_admission_closed() || !worker_admits(&self.inner.worker)
    }

    /// `admission_closed` without the worker admission check. True when the
    /// session or its attachment is cancelled, or when the pool closed the
    /// session's admission or recorded that the driver closed it.
    fn session_admission_closed(&self) -> bool {
        self.is_draining()
            || self.inner.attachment.is_cancellation_requested()
            || self.inner.cancellation.is_cancellation_requested()
    }

    /// Whether the pool closed admission, or the driver reported that it closed.
    pub(crate) fn is_draining(&self) -> bool {
        self.inner.pool.draining.get()
    }

    /// Whether the driver closed admission, reported to a pool or not. An
    /// attached factory's session does not have a pool observer yet, so its
    /// draining flag does not record a drain or a GOAWAY that already happened.
    pub(crate) fn is_admission_closed(&self) -> bool {
        self.inner.attachment.is_cancellation_requested()
            || self.inner.cancellation.is_cancellation_requested()
            || match &self.inner.upstream {
                Upstream::Http1(handle) => handle.is_admission_closed(),
                Upstream::Http2(handle) => handle.is_admission_closed(),
                #[cfg(all(target_os = "linux", feature = "http3"))]
                Upstream::Http3(_) => false,
            }
    }

    /// Whether the session is idle and admitting after its first reservation, as
    /// a pool counts a `ClientSession` idle. Until then an acquisition selects a
    /// session the pool dialed as one that can take an exchange, so that the
    /// dialing acquisition takes it before the idle checkout can retire it.
    pub(crate) fn is_pooled_idle(&self) -> bool {
        !self.is_draining() && self.inner.pool.reserved.get() && self.is_idle()
    }

    /// Whether this is an HTTP/1.1 session whose slot is returning. The exchange's
    /// consumer completed it, and the driver's next turn retires it
    /// (`OwnedH1UpstreamHandle::returning_capacity`).
    pub(crate) fn is_returning(&self) -> bool {
        self.inner.upstream.returning_capacity() != 0
    }

    /// `available_capacity` without the worker admission check, which the
    /// pool's acquisition step makes once for all of its sessions.
    pub(crate) fn selectable_capacity(&self) -> u32 {
        if self.session_admission_closed() {
            0
        } else {
            self.inner.upstream.available_capacity()
        }
    }

    /// Whether an acquisition may wait for this session instead of dialing. That
    /// requires that another acquisition is not already waiting for it, that its
    /// admission is open, and that its driver, woken by the response's completion,
    /// returns a slot at its next turn (`OwnedH1UpstreamHandle::returning_capacity`).
    pub(crate) fn claimable(&self) -> bool {
        self.inner.pool.claimant.get().is_none()
            && !self.session_admission_closed()
            && self.inner.upstream.returning_capacity() != 0
    }

    /// Records that `waiter`'s acquisition waits for the returning slot.
    pub(crate) fn claim(&self, waiter: u64) {
        self.inner.pool.claimant.set(Some(waiter));
    }

    /// The waiter whose acquisition waits for the returning slot.
    pub(crate) fn claimant(&self) -> Option<u64> {
        self.inner.pool.claimant.get()
    }

    /// Ends `waiter`'s claim, if it still holds it.
    pub(crate) fn release_claim(&self, waiter: u64) {
        if self.inner.pool.claimant.get() == Some(waiter) {
            self.inner.pool.claimant.set(None);
        }
    }

    /// 0 while the session is idle, otherwise 1: an exchange, a reservation, an
    /// upload or a write is outstanding.
    #[inline]
    pub(crate) fn admitted_transactions(&self) -> u32 {
        u32::from(!self.is_idle())
    }

    /// Whether a reservation or an exchange is outstanding, as the driver
    /// tracks it. A driver that has not run yet, or has a write pending, is
    /// not idle, but it does not hold a request: an attached factory returns
    /// such a session.
    pub(crate) fn has_outstanding_requests(&self) -> bool {
        match &self.inner.upstream {
            Upstream::Http1(handle) => handle.has_outstanding_requests(),
            Upstream::Http2(handle) => handle.has_outstanding_requests(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Upstream::Http3(handle) => handle.admitted_streams() != 0,
        }
    }

    /// The exchanges in flight that a least-loaded pool compares. On HTTP/2 that is the
    /// streams the driver admitted, reserved or open. On HTTP/1.1 it is 0 for an idle or
    /// returning session and 1 otherwise. Ties go to the busy session, so a returning session
    /// is taken before an idle one, and both before one whose driver is not idle yet.
    pub(crate) fn in_flight(&self) -> u32 {
        match &self.inner.upstream {
            Upstream::Http1(_) => u32::from(!self.is_idle() && !self.is_returning()),
            Upstream::Http2(handle) => handle.admitted_streams(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Upstream::Http3(handle) => handle.admitted_streams(),
        }
    }

    /// Rejects further pool reservations before `initiate_drain` runs.
    pub(crate) fn close_admission(&self) {
        self.inner.pool.draining.set(true);
    }

    /// Closes admission and closes the connection once its exchanges retire.
    pub(crate) fn initiate_drain(&self) -> Result<bool, HttpError> {
        self.close_admission();
        self.close_when_idle()
    }

    pub(crate) fn is_same_session(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn age(&self) -> Duration {
        self.inner.started.elapsed()
    }

    /// When the session started, from which its age counts.
    pub(crate) fn started(&self) -> Instant {
        self.inner.started
    }

    pub(crate) fn worker_id(&self) -> WorkerId {
        self.inner.worker_id
    }

    /// Binds the session to its pool, so that the driver's capacity and
    /// admission callbacks notify the pool.
    pub(crate) fn bind_pool(
        &self,
        pool: Weak<RefCell<PoolState>>,
        unsettled: Option<Rc<Cell<bool>>>,
    ) {
        self.inner.pool.pool.replace(Some(Weak::clone(&pool)));
        self.inner.pool.unsettled.replace(unsettled);
        self.inner.pool.reported_idle.set(self.is_idle());
        *self.inner.observer.pool.borrow_mut() = Some(PoolObserver {
            session: Rc::downgrade(&self.inner),
            pool,
        });
        if self.inner.observer.installed.get() {
            // The caller's observer was installed first. Admission closing was reported to
            // it alone, so the pool takes that one event now, as installing its observer
            // would have replayed it. A finished session is dropped at the pool's next turn.
            if self.inner.observer.admission_closed.get() && !self.inner.upstream.is_finished() {
                let pool = self.inner.observer.pool.borrow().clone();
                if let Some(pool) = pool {
                    pool.admission_closed();
                }
            }
        } else {
            self.inner.upstream.install_observer(&self.inner.observer);
        }
        if let Upstream::Http1(handle) = &self.inner.upstream {
            let session = Rc::downgrade(&self.inner);
            handle.set_returning_hook(Rc::new(move || {
                if let Some(inner) = session.upgrade() {
                    report_returning(&inner);
                }
            }));
        }
    }

    pub(crate) fn is_bound_to_pool(&self) -> bool {
        self.inner.pool.pool.borrow().is_some()
    }

    /// The slot of the session's entry in its pool's list, while it has one.
    pub(crate) fn pool_slot(&self) -> Option<SessionSlot> {
        self.inner.pool.slot.get()
    }

    pub(crate) fn set_pool_slot(&self, slot: Option<SessionSlot>) {
        self.inner.pool.slot.set(slot);
    }
}

#[cfg(test)]
thread_local! {
    static WORKER_ADMISSION_CHECKS: Cell<u64> = const { Cell::new(0) };
}

/// The worker admission checks owned sessions and pools made on this thread.
#[cfg(test)]
pub(crate) fn worker_admission_checks_for_test() -> u64 {
    WORKER_ADMISSION_CHECKS.with(Cell::get)
}

/// Whether `worker` still accepts new work: one atomic load.
pub(crate) fn worker_admits(worker: &WorkerHandle) -> bool {
    #[cfg(test)]
    WORKER_ADMISSION_CHECKS.with(|checks| checks.set(checks.get() + 1));
    worker.is_accepting()
}

pub(crate) fn admission_closed_error() -> HttpError {
    client_error(HttpErrorCode::DROPPED, b"client session admission closed")
}

/// The driver configuration a session's parameters select.
enum DriverConfig {
    Http1(SessionConfig),
    Http2(SessionConfig, Http2SessionConfig),
}

impl DriverConfig {
    /// What a dial can check before it connects. A plaintext dial has its
    /// protocol, so its configuration is complete. A TLS dial checks the
    /// parameters that the two drivers both refuse, a zero probe timeout included,
    /// and leaves the rest to the protocol ALPN selects, so that an HTTP/1.1
    /// session ignores an `ENABLE_PUSH` setting that HTTP/2 refuses.
    fn before_dial(
        connection: &ConnectionParams,
        session: &SessionParams,
    ) -> Result<Option<Self>, HttpError> {
        match &connection.transport {
            ClientTransportOptions::Plaintext => {
                Ok(Some(Self::new(connection.plaintext_protocol, session)?))
            }
            ClientTransportOptions::Tls(_) => {
                if session.non_abortive_close {
                    return Err(non_abortive_close_with_tls());
                }
                Self::check_session_params(None, session)?;
                Ok(None)
            }
        }
    }

    /// Rejects the parameters the owned drivers cannot support, naming the field.
    fn new(protocol: CodecProtocol, session: &SessionParams) -> Result<Self, HttpError> {
        let http2 = match protocol {
            CodecProtocol::Http11 => false,
            CodecProtocol::Http2 => true,
            _ => {
                return Err(client_error(
                    HttpErrorCode::CONNECT_ERROR,
                    b"unsupported attachment protocol",
                ));
            }
        };
        Self::check_session_params(Some(protocol), session)?;
        let io = session_config_for_params(session);
        if !http2 {
            return Ok(Self::Http1(io));
        }
        let mut http2 = http2_session_config(session);
        match http2
            .settings
            .iter()
            .find(|setting| setting.identifier == ENABLE_PUSH)
        {
            None => http2.settings.push(CodecSetting {
                identifier: ENABLE_PUSH,
                value: 0,
            }),
            Some(setting) if setting.value == 0 => {}
            Some(_) => {
                return Err(refusal(
                    "owned HTTP/2 client sessions accept no server push: ENABLE_PUSH must be 0",
                ));
            }
        }
        Ok(Self::Http2(io, http2))
    }

    fn check_session_params(
        protocol: Option<CodecProtocol>,
        session: &SessionParams,
    ) -> Result<(), HttpError> {
        let unsupported = [
            ("lifecycle_observer", session.lifecycle_observer.is_some()),
            ("session_stats", session.session_stats.is_some()),
            ("header_codec_stats", session.header_codec_stats.is_some()),
            (
                "ping_probes",
                // PING is an HTTP/2 frame. A TLS dial leaves this to the protocol ALPN
                // selects, as it leaves ENABLE_PUSH.
                protocol == Some(CodecProtocol::Http11)
                    && session
                        .ping_probes
                        .is_some_and(|probes| !probes.interval.is_zero()),
            ),
        ];
        if let Some((field, _)) = unsupported.iter().find(|(_, refused)| *refused) {
            let name = match protocol {
                Some(CodecProtocol::Http11) => "HTTP/1.1 ",
                Some(CodecProtocol::Http2) => "HTTP/2 ",
                _ => "",
            };
            return Err(refusal(format!(
                "owned {name}client sessions do not support {field}"
            )));
        }
        // Before ALPN selects a protocol too: HTTP/1.1 refuses the interval and
        // HTTP/2 the zero timeout, so a TLS dial or pool does not honor either outcome.
        if protocol != Some(CodecProtocol::Http11)
            && session
                .ping_probes
                .is_some_and(|probes| !probes.interval.is_zero() && probes.timeout.is_zero())
        {
            return Err(refusal(
                "owned client sessions need a nonzero ping_probes timeout",
            ));
        }
        Ok(())
    }

    fn io_mut(&mut self) -> &mut SessionConfig {
        match self {
            Self::Http1(io) | Self::Http2(io, _) => io,
        }
    }
}

/// What a session reports about its connection, from its dial or attachment.
struct ConnectionMetadata {
    connection: Arc<ConnectionContext>,
    tls_session_reused: bool,
    transport_retirement: Option<TransportRetirement>,
}

fn refusal(message: impl AsRef<[u8]>) -> HttpError {
    client_error(HttpErrorCode::INVALID_STATE_TRANSITION, message)
}

/// Starts the driver of `config` on `transport`. Cancelling `attachment` cancels the session.
fn start(
    context: &WorkerContext,
    transport: Rc<dyn SessionTransport>,
    config: DriverConfig,
    connection: ConnectionMetadata,
    attachment: CancellationToken,
    observer: Option<Rc<dyn OwnedUpstreamObserver>>,
) -> Result<OwnedClientSession, HttpError> {
    match config {
        DriverConfig::Http1(io) => {
            let (session, handle) = OwnedH1UpstreamSession::new(OwnedH1Options {
                context: context.clone(),
                transport,
                io,
                http1: Http1DriverConfig::default(),
            })?;
            let run = session.run_pull_through();
            register(
                context,
                Upstream::Http1(handle),
                connection,
                attachment,
                observer,
                run,
            )
        }
        DriverConfig::Http2(io, http2) => {
            let (session, handle) = OwnedH2UpstreamSession::new(OwnedH2Options {
                context: context.clone(),
                transport,
                io,
                http2,
            })?;
            register(
                context,
                Upstream::Http2(handle),
                connection,
                attachment,
                observer,
                session.run(),
            )
        }
    }
}

/// Roots `run`, the run of `upstream`'s driver, in its own worker scope, which publishes the
/// run's outcome. Cancelling `attachment` cancels the session.
fn register(
    context: &WorkerContext,
    upstream: Upstream,
    connection: ConnectionMetadata,
    attachment: CancellationToken,
    observer: Option<Rc<dyn OwnedUpstreamObserver>>,
    run: impl Future<Output = Result<RunSummary, HttpError>> + 'static,
) -> Result<OwnedClientSession, HttpError> {
    let completion = SessionCompletion::default();
    let scope = RunScope {
        worker: context.clone(),
        attachment: attachment.wake_registration(),
        quiescing: context.quiescing(),
        completed: SessionCompletionPublisher::new(&completion),
        session: Weak::new(),
        aborting: false,
        draining: false,
        failure: None,
    };
    let ConnectionMetadata {
        connection,
        tls_session_reused,
        transport_retirement,
    } = connection;
    let inner = Rc::new(SessionInner {
        upstream,
        local_address: connection
            .local_endpoint()
            .socket_address()
            .cloned()
            .unwrap_or_default(),
        peer_address: connection
            .peer_endpoint()
            .socket_address()
            .cloned()
            .unwrap_or_default(),
        connection,
        tls_session_reused,
        transport_retirement,
        completion,
        attachment,
        cancellation: CancellationSource::new(),
        worker: context.handle().clone(),
        worker_id: context.worker_id(),
        started: Instant::now(),
        pool: PoolBinding::default(),
        observer: Rc::new(SessionObserver::new(observer)),
    });
    if inner.observer.caller.is_some() {
        inner.upstream.install_observer(&inner.observer);
    }
    let scope = RunScope {
        session: Rc::downgrade(&inner),
        ..scope
    };
    context
        .register_scope(scope.run(inner.upstream.clone(), run))
        .map_err(|error| client_error(HttpErrorCode::INVALID_STATE_TRANSITION, error.to_string()))?
        .activate()
        .map_err(|error| client_error(HttpErrorCode::DROPPED, error.to_string()))?
        .detach();
    Ok(OwnedClientSession { inner })
}

/// The session's worker scope, the counterpart of `ClientSession`'s run owner.
/// The attachment's cancellation cancels the session, and worker quiescence
/// closes its admission, so that the session closes once its exchanges retire.
struct RunScope {
    worker: WorkerContext,
    attachment: CancellationWakeRegistration,
    quiescing: WorkerQuiescing,
    completed: SessionCompletionPublisher,
    session: Weak<SessionInner>,
    aborting: bool,
    draining: bool,
    failure: Option<HttpError>,
}

impl RunScope {
    /// Runs the driver, then publishes its outcome. An attachment cancellation or a
    /// failure to close admission replaces the outcome. As for a `ClientSession`'s
    /// run owner, the stop requests are polled before each poll of the run and once
    /// after the run completes, so that a cancellation requested during the run's
    /// final poll, including the driver's destruction, is observed.
    async fn run(
        mut self,
        upstream: Upstream,
        run: impl Future<Output = Result<RunSummary, HttpError>>,
    ) {
        let mut run = pin!(run);
        let outcome = poll_fn(|context| {
            self.poll_stop(&upstream, context);
            let Poll::Ready(outcome) = run.as_mut().poll(context) else {
                self.report_idle();
                return Poll::Pending;
            };
            self.poll_stop(&upstream, context);
            Poll::Ready(outcome)
        })
        .await;
        self.completed.publish(self.failure.map_or(outcome, Err));
    }

    /// Reports a pooled session that became idle to its pool, as a
    /// `ClientSession`'s `DeactivateConnection` does. The driver publishes
    /// idleness at the end of a quiescent turn, after the callback that released
    /// the last slot, so that the pool can retire the session and reuse it in order.
    fn report_idle(&self) {
        if let Some(inner) = self.session.upgrade()
            && !inner.pool.reported_idle.get()
            && inner.upstream.is_idle()
        {
            notify_pool(&inner, PoolEvent::Idle);
        }
    }

    /// As in `ClientSessionOwner::poll_stop`, the attachment's cancellation takes
    /// precedence over quiescence, which does not drain a cancelled session.
    fn poll_stop(&mut self, upstream: &Upstream, context: &mut Context<'_>) {
        if !self.aborting && self.attachment.update_waker(context.waker()) {
            self.aborting = true;
            self.draining = true;
            self.failure = Some(client_error(
                HttpErrorCode::CORO_CANCELLED,
                b"attached session cancelled",
            ));
            self.unsettle_pool();
            upstream.cancel();
        }
        if !self.draining && Pin::new(&mut self.quiescing).poll(context).is_ready() {
            self.draining = true;
            if let Some(failure) = drain(&self.worker, upstream) {
                self.fail_drain(failure);
            }
        }
    }

    /// Records the failure of a quiescence drain, which cancelled the session.
    #[cold]
    #[inline(never)]
    fn fail_drain(&mut self, failure: HttpError) {
        self.failure = Some(failure);
        self.unsettle_pool();
    }

    fn unsettle_pool(&self) {
        if let Some(inner) = self.session.upgrade() {
            inner.unsettle_pool();
        }
    }
}

/// Closes admission for worker quiescence, as `ClientSessionOwner::stop` does.
/// A failure, or a panic in a callback the close runs (such as a rejected
/// request's source cleanup), cancels the session and is returned. The run then
/// completes its I/O cleanup. A panic is counted at connection scope on `worker`.
fn drain(worker: &WorkerContext, upstream: &Upstream) -> Option<HttpError> {
    let failure = match catch_unwind(AssertUnwindSafe(|| upstream.close_when_idle())) {
        Ok(Ok(_)) => return None,
        Ok(Err(error)) => error,
        Err(payload) => {
            worker.record_contained_panic(
                ContainedPanicScope::Connection,
                "session_drain",
                None,
                &*payload,
            );
            discard_panic(payload);
            client_error(
                HttpErrorCode::INTERNAL_ERROR,
                b"session drain callback panicked",
            )
        }
    };
    upstream.cancel();
    Some(failure)
}

/// One admission slot of an [`OwnedClientSession`], returned exactly once if
/// it is not submitted.
pub struct OwnedClientReservation {
    upstream: Reservation,
    dialed_for_acquisition: bool,
    session_cancellation: SessionRequestCancellation,
    session: Weak<SessionInner>,
}

enum Reservation {
    Http1(OwnedH1UpstreamReservation),
    Http2(OwnedH2UpstreamReservation),
    #[cfg(all(target_os = "linux", feature = "http3"))]
    Http3(OwnedH3UpstreamReservation),
}

impl OwnedClientReservation {
    /// Whether an [`OwnedHttpSessionPool`] dialed this reservation's connection for the
    /// acquisition that returned it, and reserved it when the dial completed.
    ///
    /// hyper-util's `legacy` pool treats such a connection as new, and every connection its
    /// checkout takes as reused, including one dialed for another request. It retries a
    /// request that failed before it was written only on a reused connection. This returns
    /// false for a reservation on a session the acquisition selected (idle, returning or
    /// dialed for another acquisition), and for one taken with
    /// [`OwnedClientSession::reserve_request`].
    pub fn dialed_for_acquisition(&self) -> bool {
        self.dialed_for_acquisition
    }

    pub(crate) fn mark_dialed_for_acquisition(&mut self) {
        self.dialed_for_acquisition = true;
    }

    /// Submits an already-read request head and its body source. The
    /// submission resolves when the driver commits the request, with the
    /// response's fresh source.
    pub fn submit(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
    ) -> OwnedClientSubmission {
        OwnedClientSubmission(match self.upstream {
            Reservation::Http1(reservation) => {
                Submission::Http1(reservation.submit_exclusive(headers, source, cancellation))
            }
            Reservation::Http2(reservation) => {
                Submission::Http2(reservation.submit_exclusive(headers, source, cancellation))
            }
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Reservation::Http3(reservation) => {
                Submission::Http3(reservation.submit_exclusive(headers, source, cancellation))
            }
        })
    }

    /// Reads `source`'s head under `cancellation` and submits its body on
    /// this reservation, for a caller that holds a request source rather
    /// than a head it already read. See [`OwnedClientSourceSubmission`] for
    /// the cancellation and unprocessed rules.
    pub fn submit_source(
        self,
        source: HttpSourceHolder,
        cancellation: CancellationToken,
    ) -> OwnedClientSourceSubmission {
        self.submit_source_with_commit_timeout(source, cancellation, Duration::ZERO)
    }

    pub(crate) fn submit_source_with_commit_timeout(
        self,
        source: HttpSourceHolder,
        cancellation: CancellationToken,
        commit_timeout: Duration,
    ) -> OwnedClientSourceSubmission {
        OwnedClientSourceSubmission::new(self, source, cancellation, commit_timeout)
    }

    /// Like [`submit`](Self::submit), but the submission resolves at the first
    /// response head, or when the response ends or fails before one. The owned
    /// upstreams' `submit_with_response_interest` documents `producer_completion`.
    pub fn submit_with_response_interest(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
        producer_completion: Option<IngressCompletion>,
    ) -> OwnedClientSubmission {
        OwnedClientSubmission(match self.upstream {
            Reservation::Http1(reservation) => {
                Submission::Http1(reservation.submit_with_response_interest(
                    headers,
                    source,
                    cancellation,
                    producer_completion,
                ))
            }
            Reservation::Http2(reservation) => {
                Submission::Http2(reservation.submit_with_response_interest(
                    headers,
                    source,
                    cancellation,
                    producer_completion,
                ))
            }
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Reservation::Http3(reservation) => {
                Submission::Http3(reservation.submit_with_response_interest(
                    headers,
                    source,
                    cancellation,
                    producer_completion,
                ))
            }
        })
    }

    /// Like [`submit`](Self::submit), but the response's [`OwnedClientPullThroughBody`]
    /// drives the HTTP/1.1 connection from inside its reads
    /// (`OwnedH1UpstreamReservation::submit_pull_through`). On HTTP/2 and HTTP/3 the request
    /// is rejected immediately with `INVALID_STATE_TRANSITION`, without reporting
    /// `request_unprocessed`.
    pub fn submit_pull_through(
        self,
        headers: HttpHeaderEvent,
        source: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
    ) -> OwnedClientPullThroughSubmission {
        OwnedClientPullThroughSubmission(match self.upstream {
            Reservation::Http1(reservation) => PullThroughSubmission::Http1(
                reservation.submit_pull_through(headers, source, cancellation),
            ),
            Reservation::Http2(_) => PullThroughSubmission::Refused(Some(refusal(
                "owned HTTP/2 client sessions have no pull-through exchanges",
            ))),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Reservation::Http3(_) => PullThroughSubmission::Refused(Some(refusal(
                "owned HTTP/3 client sessions have no pull-through exchanges",
            ))),
        })
    }
}

/// A submitted request: a future of its response. Dropping it before it
/// resolves cancels the request, as the owned upstreams' submissions do.
pub struct OwnedClientSubmission(Submission);

enum Submission {
    Http1(OwnedH1ExclusiveSubmission),
    Http2(OwnedH2ExclusiveSubmission),
    #[cfg(all(target_os = "linux", feature = "http3"))]
    Http3(OwnedH3ExclusiveSubmission),
}

impl OwnedClientSubmission {
    /// Selects `error` for the request. If selected before the response is
    /// claimed, it fails the submission.
    pub fn cancel(&self, error: HttpError) {
        match &self.0 {
            Submission::Http1(submission) => submission.cancel(error),
            Submission::Http2(submission) => submission.cancel(error),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Submission::Http3(submission) => submission.cancel(error),
        }
    }

    /// The request's exchange completion, signalled when the driver removes
    /// its stream or refuses the submission before commit. A panic that the
    /// driver observes in the request's upload or retirement cleanup, or in a
    /// response observer that the driver runs, leaves the cleanup
    /// unconfirmed. HTTP/3 sessions do not have one.
    pub fn completion(&self) -> Option<ExchangeCompletion> {
        match &self.0 {
            Submission::Http1(submission) => Some(submission.completion()),
            Submission::Http2(submission) => Some(submission.completion()),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Submission::Http3(_) => None,
        }
    }
}

impl OwnedRequestProgressExt for OwnedClientSubmission {
    fn request_unprocessed(&self) -> bool {
        match &self.0 {
            Submission::Http1(submission) => submission.request_unprocessed(),
            Submission::Http2(submission) => submission.request_unprocessed(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Submission::Http3(submission) => submission.request_unprocessed(),
        }
    }

    fn sequence_number(&self) -> Option<u64> {
        match &self.0 {
            Submission::Http1(submission) => submission.sequence_number(),
            Submission::Http2(submission) => submission.sequence_number(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Submission::Http3(submission) => submission.sequence_number(),
        }
    }
}

impl Future for OwnedClientSubmission {
    type Output = Result<OwnedClientResponse, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.get_mut().0 {
            Submission::Http1(submission) => Pin::new(submission).poll(context).map(|response| {
                response.map(|response| {
                    OwnedClientResponse::new(
                        response.stream,
                        response.source,
                        OwnedClientRequest(Request::Http1(response.control)),
                    )
                })
            }),
            Submission::Http2(submission) => Pin::new(submission).poll(context).map(|response| {
                response.map(|response| {
                    OwnedClientResponse::new(
                        response.stream,
                        response.source,
                        OwnedClientRequest(Request::Http2(response.control)),
                    )
                })
            }),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Submission::Http3(submission) => Pin::new(submission).poll(context).map(|response| {
                response.map(|response| {
                    OwnedClientResponse::new(
                        response.stream,
                        response.source,
                        OwnedClientRequest(Request::Http3(response.control)),
                    )
                })
            }),
        }
    }
}

/// A claimed response: its stream, its fresh source, its request's control,
/// and how many requests its connection committed before it.
pub struct OwnedClientResponse {
    pub stream: StreamId,
    pub source: HttpResponseSource,
    pub request: OwnedClientRequest,
    pub sequence: u64,
}

impl OwnedClientResponse {
    fn new(stream: StreamId, source: HttpResponseSource, request: OwnedClientRequest) -> Self {
        let sequence = request
            .sequence_number()
            .expect("should be fixed when the driver commits the request, before its response");
        Self {
            stream,
            source,
            request,
            sequence,
        }
    }
}

/// A submitted pull-through request: a future of its response, which resolves when the
/// driver commits the request. Dropping it before it resolves cancels the request, as
/// dropping an [`OwnedClientSubmission`] does.
pub struct OwnedClientPullThroughSubmission(PullThroughSubmission);

enum PullThroughSubmission {
    Http1(OwnedH1PullThroughSubmission),
    /// Rejected before it reached a driver, since HTTP/2 does not support pull-through.
    Refused(Option<HttpError>),
}

impl OwnedClientPullThroughSubmission {
    /// Selects `error` for the request. If selected before the response is
    /// claimed, it fails the submission.
    pub fn cancel(&self, error: HttpError) {
        if let PullThroughSubmission::Http1(submission) = &self.0 {
            submission.cancel(error);
        }
    }

    /// The request's exchange completion, as on an [`OwnedClientSubmission`].
    /// A submission refused before it reached a driver does not have one.
    pub fn completion(&self) -> Option<ExchangeCompletion> {
        match &self.0 {
            PullThroughSubmission::Http1(submission) => Some(submission.completion()),
            PullThroughSubmission::Refused(_) => None,
        }
    }
}

impl OwnedRequestProgressExt for OwnedClientPullThroughSubmission {
    fn request_unprocessed(&self) -> bool {
        match &self.0 {
            PullThroughSubmission::Http1(submission) => submission.request_unprocessed(),
            PullThroughSubmission::Refused(_) => false,
        }
    }

    fn sequence_number(&self) -> Option<u64> {
        match &self.0 {
            PullThroughSubmission::Http1(submission) => submission.sequence_number(),
            PullThroughSubmission::Refused(_) => None,
        }
    }
}

impl Future for OwnedClientPullThroughSubmission {
    type Output = Result<OwnedClientPullThroughResponse, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.get_mut().0 {
            PullThroughSubmission::Http1(submission) => {
                Pin::new(submission).poll(context).map(|response| {
                    response.map(|response| {
                        let request = OwnedClientRequest(Request::Http1(response.control));
                        let sequence = request.sequence_number().expect(
                            "should be fixed when the driver commits the request, before its response",
                        );
                        OwnedClientPullThroughResponse {
                            body: OwnedClientPullThroughBody(response.body),
                            request,
                            sequence,
                        }
                    })
                })
            }
            PullThroughSubmission::Refused(error) => Poll::Ready(Err(error
                .take()
                .expect("an owned pull-through submission was polled after it resolved"))),
        }
    }
}

/// A claimed pull-through response: its body, its request's control, and how many requests
/// its connection committed before it.
pub struct OwnedClientPullThroughResponse {
    pub body: OwnedClientPullThroughBody,
    pub request: OwnedClientRequest,
    pub sequence: u64,
}

/// A pull-through exchange's response body: the client handle of an `OwnedH1PullThroughBody`.
pub struct OwnedClientPullThroughBody(OwnedH1PullThroughBody);

impl OwnedClientPullThroughBody {
    /// Reads the next response head, 1xx heads included, as the response's reader does.
    pub fn poll_header(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        self.0.poll_header(context)
    }

    /// Reads the next body event, of at most `maximum` body bytes. It never returns
    /// `HttpBodyEvent::suspend`.
    #[inline]
    pub fn poll_body(
        &mut self,
        context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        self.0.poll_body(context, maximum)
    }

    /// Stops the response, as dropping the body does. Its read retires before its source is
    /// cleared with `error`, and the session's run resumes driving the connection.
    pub fn stop(&mut self, error: Option<HttpErrorCode>) {
        self.0.stop(error);
    }
}

/// The control and progress of a committed request.
#[derive(Clone)]
pub struct OwnedClientRequest(Request);

#[derive(Clone)]
enum Request {
    Http1(OwnedH1UpstreamRequest),
    Http2(OwnedH2UpstreamRequest),
    #[cfg(all(target_os = "linux", feature = "http3"))]
    Http3(OwnedH3UpstreamRequest),
}

impl OwnedClientRequest {
    /// Whether the request's admission slot has been released.
    pub fn capacity_released(&self) -> bool {
        match &self.0 {
            Request::Http1(request) => request.capacity_released(),
            Request::Http2(request) => request.capacity_released(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Request::Http3(request) => request.capacity_released(),
        }
    }

    /// Selects `error` for the request: its response fails with it. Before
    /// both messages end, HTTP/1.1 closes the connection, and HTTP/2 and
    /// HTTP/3 reset the stream.
    pub fn cancel(&self, error: HttpError) {
        match &self.0 {
            Request::Http1(request) => request.cancel(error),
            Request::Http2(request) => request.cancel(error),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Request::Http3(request) => request.cancel(error),
        }
    }

    /// The request's exchange completion, as on its submission. HTTP/3
    /// sessions do not have one.
    pub fn completion(&self) -> Option<ExchangeCompletion> {
        match &self.0 {
            Request::Http1(request) => Some(request.completion()),
            Request::Http2(request) => Some(request.completion()),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Request::Http3(_) => None,
        }
    }
}

impl OwnedRequestProgressExt for OwnedClientRequest {
    fn request_unprocessed(&self) -> bool {
        match &self.0 {
            Request::Http1(request) => request.request_unprocessed(),
            Request::Http2(request) => request.request_unprocessed(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Request::Http3(request) => request.request_unprocessed(),
        }
    }

    fn sequence_number(&self) -> Option<u64> {
        match &self.0 {
            Request::Http1(request) => request.sequence_number(),
            Request::Http2(request) => request.sequence_number(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            Request::Http3(request) => request.sequence_number(),
        }
    }
}
