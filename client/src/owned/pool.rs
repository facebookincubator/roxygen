/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The owned session pool and connection cache.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
#[cfg(test)]
use std::time::Instant;

use roxygen_core::connection::TransportSecurity;
use roxygen_core::error::HttpError;
use roxygen_core::message::SocketAddress;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::worker::WorkerContext;
use roxygen_runtime::worker::WorkerId;

use super::DriverConfig;
use super::OwnedClientReservation;
use super::OwnedClientSession;
use crate::connector::ConnectionParams;
use crate::connector::DnsResolver;
use crate::connector::LocalClientFuture;
use crate::connector::SessionParams;
use crate::pool::AcquisitionStart;
use crate::pool::AttachedConnectFailure;
use crate::pool::AttachedPoolParams;
use crate::pool::ClientConnectionCache;
use crate::pool::HttpSessionFactory;
use crate::pool::HttpSessionPool;
use crate::pool::PoolError;
use crate::pool::PoolObserver;
use crate::pool::PoolParams;
use crate::pool::PoolState;
use crate::pool::start_acquisition;

/// Creates one unbound owned session on the supplied worker, keeping the original
/// application error of a failure.
///
/// `cancellation` belongs to the pool, a nonzero `timeout` must be
/// enforced, and a cancelled future disposes of its resources and joins its work before
/// returning, or returns the session for the pool to drain and join. The session must be an
/// HTTP/1.1 or HTTP/2 session on that worker that is not bound to a pool, does not hold an
/// exchange or a reservation, still admits, and reports the pool's immediate-hop security.
/// A session that does not meet those terms is refused: an unbound one is drained, and a
/// bound one stays with the pool that holds it.
pub trait OwnedAttachedSessionFactory: 'static {
    fn create(
        &self,
        context: WorkerContext,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalClientFuture<Result<OwnedClientSession, AttachedConnectFailure>>;
}

/// A worker-local pool of [`OwnedClientSession`]s: sessions it dials to one address, or
/// attached sessions a factory creates.
///
/// A dialing pool takes [`PoolParams`], which bounds its connections and waiters and sets
/// its connect and acquisition timeouts, maximum age, idle timeout, reuse order and idle
/// sweep. A plaintext HTTP/1.1 pool keeps the sessions that can take an exchange in an
/// index, so that an acquisition that takes one, and a release, do not scan the pool's
/// sessions; a TLS pool, whose dials can land on either protocol, and an attached pool
/// scan. An attached pool takes [`AttachedPoolParams`] and keeps its admission, ownership
/// bounds, pending-connect credit and cleanup. The
/// scheduler selects the session unless [`OwnedHttpSessionPool::set_session_selection`]
/// switches to the least loaded one.
pub struct OwnedHttpSessionPool(Rc<HttpSessionPool>);

/// Which session an [`OwnedHttpSessionPool`]'s acquisition takes among its established
/// sessions that can take an exchange.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum OwnedSessionSelection {
    /// The pool's own order: the first session in the pool's order that has an exchange
    /// and can take another, else an idle session in `PoolParams::reuse_order`. Exchanges
    /// pack onto the first session with room.
    #[default]
    FirstAvailable,
    /// The session with the fewest exchanges in flight.
    ///
    /// On HTTP/2 that is the fewest streams reserved or open, so idle sessions come first.
    /// On HTTP/1.1, where a session takes one exchange, a session whose slot is returning
    /// comes first, then an idle session, then one whose driver is not idle yet. Equally
    /// loaded sessions are taken in `FirstAvailable`'s order: a busy one first, in the
    /// pool's order, then an idle one in `PoolParams::reuse_order`.
    LeastLoaded,
}

/// A snapshot of an [`OwnedHttpSessionPool`]'s counters.
///
/// The pool keeps them on its worker and updates them only on slow paths: connection
/// attempts, waits, admission closes, session completions and peer stream resets. Every
/// field but `waiters` only grows.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct OwnedPoolStats {
    /// Sessions the pool dialed or its factory created, and added to the pool.
    pub sessions_opened: u64,
    /// Of those, the sessions whose run has completed, cleanly or not.
    pub sessions_closed: u64,
    /// Dial or factory attempts, retries included.
    pub connect_attempts: u64,
    /// Attempts that failed, and attempts whose session the pool refused.
    pub connect_failures: u64,
    /// Sessions whose admission was closed by a peer GOAWAY, with `NO_ERROR` or an error
    /// code. Counted when admission closes, before the session's streams finish. A GOAWAY
    /// that arrives after admission closed for another reason is not counted.
    pub peer_goaways: u64,
    /// Of `peer_goaways`, those whose GOAWAY carried a code other than `NO_ERROR`.
    pub peer_goaway_errors: u64,
    /// Sessions the pool closed to new exchanges to retire them: at `max_age` or
    /// `idle_timeout`, on release when `max_connections` is zero, or when the pool
    /// drains or flushes.
    pub local_drains: u64,
    /// Streams the peer refused unprocessed, with an RST_STREAM carrying `REFUSED_STREAM`
    /// or a GOAWAY whose last stream ID is lower. Counted at the refusal, also on a session
    /// the pool has already removed, as after a GOAWAY.
    pub refused_streams: u64,
    /// Streams the peer reset with an RST_STREAM carrying any other code, counted like
    /// `refused_streams`. A `NO_ERROR` reset after the whole response arrived only stops
    /// the upload, and is not counted.
    pub reset_streams: u64,
    /// Acquisitions waiting now for a session, a stream slot or a dial.
    pub waiters: usize,
    /// The highest number of acquisitions waiting at the same time.
    pub peak_waiters: usize,
    /// Acquisitions that failed with [`PoolError::Timeout`].
    pub acquisition_timeouts: u64,
    /// Acquisitions rejected with [`PoolError::MaxWaiters`].
    pub max_waiters_rejections: u64,
}

/// One reservation on the session an acquisition selected.
pub struct OwnedGetSessionResult {
    pub reservation: OwnedClientReservation,
    pub session: OwnedClientSession,
}

impl OwnedGetSessionResult {
    pub(crate) fn reserve(
        state: &Rc<RefCell<PoolState>>,
        session: OwnedClientSession,
    ) -> Result<Self, PoolError> {
        let reservation = session
            .reserve_pooled(state)
            .map_err(|source| PoolError::ReservationFailed { source })?;
        Ok(Self {
            reservation,
            session,
        })
    }
}

/// A pending [`OwnedHttpSessionPool`] acquisition.
///
/// Its first poll runs the pool's first acquisition step in place. A selected session is
/// reserved and returned without allocating or reading the clock for the acquisition's
/// deadline. A nonzero `idle_timeout` or `max_age` still reads the clock for session
/// expiry. Only an acquisition that waits for a session or a dial
/// continues in a boxed future.
///
/// While the waiter queue is empty, an HTTP/1.1 session whose slot is returning is taken
/// immediately. In a dialing pool below `max_connections`, an acquisition that cannot take a
/// session waits for such a returning session instead of dialing, unless another acquisition
/// already waits for it. That session's next notification wakes it ahead of earlier waiters.
///
/// An acquisition that starts a dial and is still waiting when the dial ends takes its
/// outcome, as hyper-util sends a request on the connection it dialed for it. A new
/// session is reserved for it while the worker accepts reservations, so that a peer close
/// read before the acquisition runs fails its request unprocessed instead of causing
/// another dial. [`OwnedClientReservation::dialed_for_acquisition`] reports such a
/// reservation. In a pool that dials only HTTP/1.1 (plaintext, or TLS without ALPN `h2`)
/// a failed dial fails it with [`PoolError::ConnectFailed`], whatever other sessions or
/// dials the pool has, as hyper-util fails a request whose connect fails. In the other
/// dialing pools a failed dial fails waiters only when it was the last pending dial of a
/// pool without sessions, and then it fails all of them. An attached pool does not hand a
/// reservation over: a factory's session wakes the waiters it can serve and the waiters
/// its connect credited, and a failure fails waiters as in those dialing pools.
///
/// Dropping it before it resolves abandons the acquisition and leaves a returning session
/// it waited for to the next acquisition.
pub struct OwnedSessionAcquisition(Acquisition);

enum Acquisition {
    Start {
        state: Rc<RefCell<PoolState>>,
        cancellation: CancellationToken,
    },
    Waiting(LocalClientFuture<Result<OwnedGetSessionResult, PoolError>>),
    Done,
}

impl Future for OwnedSessionAcquisition {
    type Output = Result<OwnedGetSessionResult, PoolError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let acquisition = &mut self.get_mut().0;
        loop {
            match std::mem::replace(acquisition, Acquisition::Done) {
                Acquisition::Start {
                    state,
                    cancellation,
                } => match start_acquisition(state, cancellation) {
                    AcquisitionStart::Done(result) => return Poll::Ready(result),
                    AcquisitionStart::Waiting(waiting) => {
                        *acquisition = Acquisition::Waiting(waiting);
                    }
                },
                Acquisition::Waiting(mut waiting) => {
                    let Poll::Ready(result) = waiting.as_mut().poll(context) else {
                        *acquisition = Acquisition::Waiting(waiting);
                        return Poll::Pending;
                    };
                    return Poll::Ready(result);
                }
                Acquisition::Done => {
                    panic!("an owned pool acquisition was polled after it resolved")
                }
            }
        }
    }
}

impl OwnedHttpSessionPool {
    /// Creates a pool that dials `address`, as [`OwnedClientSession::connect`] does, with
    /// `connection` and `session`: plaintext TCP, or TLS, where each dial runs the protocol
    /// ALPN selects, so the pool can hold both. Parameters an owned session cannot support
    /// are rejected here, as `connect` rejects them before a dial; over TLS that leaves
    /// `ENABLE_PUSH` and the `ping_probes` interval, which each dial checks against the
    /// protocol ALPN selects.
    pub fn new(
        context: WorkerContext,
        address: SocketAddress,
        pool_params: PoolParams,
        connection: ConnectionParams,
        session: SessionParams,
    ) -> Result<Self, HttpError> {
        DriverConfig::before_dial(&connection, &session)?;
        Ok(Self(Rc::new(HttpSessionPool::owned(
            context,
            address,
            pool_params,
            connection,
            session,
        ))))
    }

    /// Creates a pool of attached sessions from `factory`. `security` describes the
    /// immediate hop, pending factories and retiring sessions count
    /// against the connection bounds, a failure keeps its application error, and construction
    /// fails with [`PoolError::Draining`] once the worker is quiescing.
    pub fn try_with_attached_factory(
        context: WorkerContext,
        params: AttachedPoolParams,
        security: TransportSecurity,
        factory: Rc<dyn OwnedAttachedSessionFactory>,
    ) -> Result<Self, PoolError> {
        Ok(Self(Rc::new(
            HttpSessionPool::try_with_owned_attached_factory(context, params, security, factory)?,
        )))
    }

    /// Acquires a reservation, on the fast path described at
    /// [`OwnedSessionAcquisition`].
    pub fn get_session_with_reservation(
        &self,
        cancellation: CancellationToken,
    ) -> OwnedSessionAcquisition {
        OwnedSessionAcquisition(Acquisition::Start {
            state: Rc::clone(self.0.state()),
            cancellation,
        })
    }

    /// Sets how acquisitions select among the pool's established sessions, from the next
    /// acquisition step on. The default is [`OwnedSessionSelection::FirstAvailable`].
    /// Fails with [`PoolError::Draining`] once the pool drains.
    pub fn set_session_selection(&self, selection: OwnedSessionSelection) -> Result<(), PoolError> {
        self.0.set_session_selection(selection)
    }

    /// Sets `max_connections` from the next acquisition step on. Zero disables reuse
    /// and retains one
    /// connection slot. Lowering the bound does not evict a session.
    pub fn set_max_connections(&self, maximum: u32) -> Result<(), PoolError> {
        self.0.set_max_connections(maximum)
    }

    /// Sets the observer of the pool's pending connects.
    pub fn set_observer(&self, observer: Option<Rc<dyn PoolObserver>>) -> Result<(), PoolError> {
        self.0.set_observer(observer)
    }

    pub fn session_count(&self) -> usize {
        self.0.session_count()
    }

    /// Returns a snapshot of the pool's counters.
    pub fn stats(&self) -> OwnedPoolStats {
        self.0.owned_stats()
    }

    /// Whether the pool has no session, waiter or pending connect.
    pub fn empty(&self) -> bool {
        self.0.empty()
    }

    /// Sets how many times one acquisition tries to connect, from the next
    /// attempt on. Zero counts as one.
    pub fn set_max_connection_attempts(&self, attempts: u8) -> Result<(), PoolError> {
        self.0.set_max_connection_attempts(attempts)
    }

    /// Whether the pool's connection bounds do not allow a further session.
    pub fn full(&self) -> bool {
        self.0.full()
    }

    /// Drains every session the pool holds and fails its waiters with
    /// [`PoolError::Draining`], without closing the pool. The pool stays open,
    /// so the next acquisition dials again.
    pub fn flush(&self) {
        self.0.flush();
    }

    /// Whether the pool holds more connections than [`full`](Self::full)
    /// allows, for example after `set_max_connections` lowered the limit.
    pub fn overflowed(&self) -> bool {
        self.0.overflowed()
    }

    /// Drains the pool.
    pub fn drain(&self) -> bool {
        self.0.drain()
    }

    /// Drains the pool and returns a future that resolves once its tasks and sessions are
    /// joined.
    pub fn drain_and_join(&self) -> LocalClientFuture<Result<(), PoolError>> {
        self.0.drain_and_join()
    }

    pub fn worker_id(&self) -> WorkerId {
        self.0.worker_id()
    }

    #[cfg(test)]
    pub(crate) fn task_count_for_test(&self) -> usize {
        self.0.task_count_for_test()
    }

    #[cfg(test)]
    pub(crate) fn waiter_count_for_test(&self) -> usize {
        self.0.waiter_count_for_test()
    }

    #[cfg(test)]
    pub(crate) fn idle_retirement_passes_for_test(&self) -> u64 {
        self.0.idle_retirement_passes_for_test()
    }

    #[cfg(test)]
    pub(crate) fn age_idle_sessions_for_test(&self, by: Duration) {
        self.0.age_idle_sessions_for_test(by);
    }

    #[cfg(test)]
    pub(crate) fn stamp_sessions_idle_for_test(&self, by: Duration) {
        self.0.stamp_sessions_idle_for_test(by);
    }

    #[cfg(test)]
    pub(crate) fn wake_waiters_for_test(&self, count: usize) {
        self.0.wake_waiters_for_test(count);
    }

    #[cfg(test)]
    pub(crate) fn state(&self) -> &Rc<std::cell::RefCell<crate::pool::PoolState>> {
        self.0.state()
    }

    #[cfg(test)]
    pub(crate) fn is_same_pool(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }

    #[cfg(test)]
    pub(crate) fn expire_sessions_for_test(&self) {
        self.0.expire_sessions_for_test();
    }

    #[cfg(test)]
    pub(crate) fn session_event_passes_for_test(&self) -> u64 {
        self.0.session_event_passes_for_test()
    }

    #[cfg(test)]
    pub(crate) fn connection_attempts_for_test(&self) -> u64 {
        self.0.connection_attempts_for_test()
    }

    #[cfg(test)]
    pub(crate) fn acquisition_step_for_test(&self, started: Instant) -> Result<(), PoolError> {
        self.0.acquisition_step_for_test(started)
    }

    #[cfg(test)]
    pub(crate) fn age_idle_session_for_test(&self, session: &OwnedClientSession, by: Duration) {
        self.0.age_idle_pooled_session_for_test(session, by);
    }

    #[cfg(test)]
    pub(crate) fn expire_session_for_test(&self, session: &OwnedClientSession) {
        self.0.expire_pooled_session_for_test(session);
    }

    #[cfg(test)]
    pub(crate) fn indexed_sessions_for_test(&self) -> (usize, usize) {
        self.0.indexed_sessions_for_test()
    }

    #[cfg(test)]
    pub(crate) fn pass_idle_time_for_test(&self, by: Duration) {
        self.0.pass_idle_time_for_test(by);
    }

    #[cfg(test)]
    pub(crate) fn index_settled_for_test(&self) -> bool {
        self.0.index_settled_for_test()
    }

    #[cfg(test)]
    pub(crate) fn force_pool_scans_for_test(&self, forced: bool) {
        self.0.force_pool_scans_for_test(forced);
    }

    #[cfg(test)]
    pub(crate) fn pending_connects_for_test(&self) -> u32 {
        self.0.pending_connects_for_test()
    }

    #[cfg(test)]
    pub(crate) fn pool_scans_for_test(&self) -> u64 {
        self.0.pool_scans_for_test()
    }

    #[cfg(test)]
    pub(crate) fn claim_scans_for_test(&self) -> u64 {
        self.0.claim_scans_for_test()
    }

    #[cfg(test)]
    pub(crate) fn claim_visits_for_test(&self) -> u64 {
        self.0.claim_visits_for_test()
    }

    #[cfg(test)]
    pub(crate) fn pool_task_spawns_for_test(&self) -> u64 {
        self.0.pool_task_spawns_for_test()
    }

    #[cfg(test)]
    pub(crate) fn idle_retirement_retiring_passes_for_test(&self) -> u64 {
        self.0.idle_retirement_retiring_passes_for_test()
    }
}

/// A worker-local cache of [`OwnedHttpSessionPool`]s, one for each destination.
///
/// DNS goes through the cache's
/// resolver or the worker's, a pool keyed by address, port, security and connection options,
/// the shared TLS session store of a destination without its own connection parameters, empty
/// pools reaped as destinations arrive, and the least recently used pool drained at the bound.
/// A pool dials with the cache's pool parameters and session parameters, which
/// start as the client's defaults, whose timers stay on. Dropping the cache drains its pools.
pub struct OwnedClientConnectionCache(ClientConnectionCache);

impl OwnedClientConnectionCache {
    pub fn new(context: WorkerContext, maximum_pools: usize) -> Self {
        Self(ClientConnectionCache::owned(context, maximum_pools))
    }

    /// Sets the parameters of the pools the cache creates from now on.
    pub fn set_pool_params(&self, params: PoolParams) -> Result<(), PoolError> {
        self.0.set_pool_params(params)
    }

    /// Sets the resolver of the destinations the cache resolves from now on. A resolution
    /// still running through the old resolver fails.
    pub fn set_dns_resolver(&self, resolver: Option<Rc<dyn DnsResolver>>) -> Result<(), PoolError> {
        self.0.set_dns_resolver(resolver)
    }

    /// Acquires a reservation on the destination's pool, resolving `host` within `timeout`
    /// unless `server_address` gives the address. `secure` selects TLS, and `connection`
    /// configures the dial and keys the pool among the destination's pools. Without it the
    /// dial takes the cache's configured default connection parameters, if it has them, and
    /// otherwise the default CA paths and certificate verifier and the cache's TLS session
    /// store.
    pub fn get_session_with_connection_params(
        &self,
        host: impl Into<Box<str>>,
        port: u16,
        secure: bool,
        timeout: Duration,
        server_address: Option<Box<str>>,
        connection: Option<ConnectionParams>,
        cancellation: CancellationToken,
    ) -> LocalClientFuture<Result<OwnedGetSessionResult, PoolError>> {
        let pool = self.0.pool_for_destination(
            host,
            port,
            secure,
            timeout,
            server_address,
            connection,
            cancellation.clone(),
        );
        Box::pin(async move {
            let pool = OwnedHttpSessionPool(pool.await?);
            pool.get_session_with_reservation(cancellation).await
        })
    }

    /// The pool for `host` at `address`, created within the cache's bound when the cache
    /// does not have one for it. The handle shares ownership with the cache, so dropping
    /// it while the cache holds the pool does not drain the pool, and reaping an empty
    /// pool only detaches it.
    pub fn pool_for_address(
        &self,
        host: impl AsRef<str>,
        address: impl AsRef<str>,
        port: u16,
        secure: bool,
        connection: Option<ConnectionParams>,
    ) -> Result<OwnedHttpSessionPool, PoolError> {
        Ok(OwnedHttpSessionPool(self.0.pool_for_address(
            host, address, port, secure, connection,
        )?))
    }

    /// How many pools the cache holds at most, as `new` took it. Zero counts
    /// as one when a destination arrives.
    pub fn maximum_pools(&self) -> usize {
        self.0.maximum_pools()
    }

    /// How many destination pools the cache holds now.
    pub fn pool_count(&self) -> usize {
        self.0.pool_count()
    }

    /// Sets the TLS connection parameters of the pools the cache creates from
    /// now on for destinations without their own. Plaintext parameters fail
    /// with [`PoolError::InvalidConnectionParams`].
    pub fn set_connection_params(&self, params: ConnectionParams) -> Result<(), PoolError> {
        self.0.set_connection_params(params)
    }

    /// Sets the session parameters of the pools the cache creates from now on. Parameters
    /// that the drivers would not honor, meaning enabled PING probes with a zero timeout, fail
    /// with [`PoolError::InvalidSessionParams`]; each destination's dial checks the rest.
    pub fn set_session_params(&self, params: SessionParams) -> Result<(), PoolError> {
        self.0.set_session_params(params)
    }

    /// Sets the certificate verification logger of the TLS pools the cache
    /// creates from now on, whenever the connection parameters chosen for a
    /// destination do not carry a logger of their own. `None` clears it.
    pub fn set_cert_verify_log_fn(
        &self,
        log: Option<crate::connector::CertVerifyLogFn>,
    ) -> Result<(), PoolError> {
        self.0.set_cert_verify_log_fn(log)
    }

    /// Acquires a reservation on `host`'s pool with the cache's default
    /// connection parameters, as `get_session_with_connection_params` does
    /// without parameters of its own.
    pub fn get_session_with_reservation(
        &self,
        host: impl Into<Box<str>>,
        port: u16,
        secure: bool,
        timeout: Duration,
        server_address: Option<Box<str>>,
        cancellation: CancellationToken,
    ) -> LocalClientFuture<Result<OwnedGetSessionResult, PoolError>> {
        self.get_session_with_connection_params(
            host,
            port,
            secure,
            timeout,
            server_address,
            None,
            cancellation,
        )
    }

    /// Acquires a reservation for `url`'s destination: its host and port,
    /// with TLS when its scheme is secure. A URL that does not parse, or that
    /// does not have a host, fails with [`PoolError::ConnectFailed`] before the cache
    /// resolves or dials anything.
    pub fn get_session_with_url(
        &self,
        url: impl AsRef<[u8]>,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalClientFuture<Result<OwnedGetSessionResult, PoolError>> {
        let url =
            roxygen_core::url::Url::parse(url, false, roxygen_core::url::UrlMode::StrictCompat);
        if !url.is_valid() || !url.has_host() {
            return Box::pin(std::future::ready(Err(PoolError::ConnectFailed {
                source: roxygen_core::error::HttpError::with_message(
                    roxygen_core::error::HttpErrorCode::INVALID_STATE_TRANSITION,
                    b"invalid URL",
                ),
            })));
        }
        self.get_session_with_reservation(
            String::from_utf8_lossy(url.host()).into_owned(),
            url.port(),
            url.is_secure(),
            timeout,
            None,
            cancellation,
        )
    }

    /// Whether the cache holds a pool for that destination. The key is the
    /// one a dial would use, so `address` is the resolved address rather
    /// than a host name, and explicit connection parameters select their
    /// own pool.
    pub fn pool_exists(
        &self,
        address: impl AsRef<str>,
        port: u16,
        secure: bool,
        connection: Option<&ConnectionParams>,
    ) -> bool {
        self.0.pool_exists(address, port, secure, connection)
    }

    /// Detaches the empty pools among at most `maximum_to_scan` of them,
    /// starting from the least recently used. A handle a caller still holds
    /// keeps its pool alive.
    pub fn reap_empty_pools(&self, maximum_to_scan: usize) {
        self.0.reap_empty_pools(maximum_to_scan);
    }

    /// Detaches every empty pool the cache holds, as `reap_empty_pools`
    /// over all of them.
    pub fn reap_all_empty_pools(&self) {
        self.0.reap_all_empty_pools();
    }

    /// Drains the cache and its pools. Returns whether this call changed its state.
    pub fn drain(&self) -> bool {
        self.0.drain()
    }
}

impl HttpSessionFactory for OwnedClientConnectionCache {
    fn get_session_with_reservation(
        &self,
        host: Box<str>,
        port: u16,
        secure: bool,
        connect_timeout: Duration,
        server_address: Option<Box<str>>,
        cancellation: CancellationToken,
    ) -> LocalClientFuture<Result<OwnedGetSessionResult, PoolError>> {
        self.get_session_with_connection_params(
            host,
            port,
            secure,
            connect_timeout,
            server_address,
            None,
            cancellation,
        )
    }
}
