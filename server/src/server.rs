/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Fixed-worker TCP/TLS HTTP server lifecycle.

use std::cell::Cell;
use std::cell::RefCell;
use std::io;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::num::NonZeroUsize;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
#[cfg(target_os = "linux")]
use std::os::fd::FromRawFd;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::SyncSender;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use roxygen_core::error::HttpError;
use roxygen_core::filter_factory::FilterFactory;
use roxygen_core::filter_factory::HttpFilterFactoryHandler;
use roxygen_core::handler::HttpHandlerRef;
use roxygen_core::http::CodecProtocol;
pub use roxygen_runtime::BlockingPoolLimits;
use roxygen_runtime::tokio_host::ManagedWorker;
use roxygen_runtime::tokio_host::ManagedWorkerError;
use roxygen_runtime::tokio_host::ManagedWorkerOptions;
use roxygen_runtime::worker::SubmitError;
use roxygen_runtime::worker::WorkerContext;
use roxygen_runtime::worker::WorkerHandle;
pub use roxygen_runtime::worker::WorkerPollStats;
#[cfg(test)]
use roxygen_session::uniplex::UniplexRunSummary;
#[cfg(test)]
use roxygen_transport::byte_stream::TransportRetirement;
use roxygen_transport::tls::TlsServerOptions;
use slab::Slab;
use socket2::Domain;
use socket2::Protocol;
use socket2::SockAddr;
use socket2::SockRef;
use socket2::Socket;
use socket2::Type;
use thiserror::Error;
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::acceptor::AcceptedConnectionObserver;
use crate::acceptor::AcceptorConfig;
use crate::acceptor::ConnectionId;
use crate::acceptor::ConnectionLifecycle;
use crate::acceptor::ConnectionLifecycleObserver;
use crate::acceptor::NewConnectionFilter;
use crate::acceptor::ServerSessionConfig;
use crate::acceptor::SessionControl;
use crate::acceptor::TlsHandshakeObserver;
use crate::acceptor::WorkerApp;
use crate::acceptor::WorkerEnv;
use crate::acceptor::accept_session;
use crate::acceptor::invoke_accept_callback;
pub use crate::connection::ServeTransportOptions;
pub use crate::connection::ServerConnection;
pub use crate::connection::serve_transport;
use crate::owned_application::OwnedApplicationFactory;
use crate::owned_application::OwnedConnectionFactory;
use crate::owned_application::StopAbandon;
use crate::owned_application::WorkerView;

const DEFAULT_COMMAND_CAPACITY: usize = 1_024;
const DEFAULT_BACKLOG: i32 = 1_024;
/// Pause before accepting again after a persistent accept error such as `EMFILE`.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_secs(1);

#[cfg(test)]
pub(crate) const ADMISSION_EVENT_LIMIT: usize = 8;

/// The size of the future of each connection's session task, as a worker last spawned it.
#[cfg(test)]
pub(crate) static SESSION_TASK_SIZE: AtomicUsize = AtomicUsize::new(0);

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AdmissionListenerKey {
    pub(crate) worker_index: usize,
    pub(crate) task_id: tokio::task::Id,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AdmissionAttempt {
    Enqueued,
    Full,
    Closed,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AdmissionSocket {
    pub(crate) worker_index: usize,
    pub(crate) local: Option<SocketAddr>,
    pub(crate) peer: SocketAddr,
    pub(crate) capacity: usize,
    pub(crate) max_capacity: usize,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AdmissionJoinOutcome {
    Returned,
    Cancelled,
    Panicked,
    OtherFailure,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AdmissionEvent {
    ListenerRegistered(AdmissionListenerKey),
    DequeueHeld {
        worker_index: usize,
    },
    Socket {
        key: AdmissionListenerKey,
        socket: AdmissionSocket,
        attempt: AdmissionAttempt,
    },
    ForceObserved {
        worker_index: usize,
        queued: usize,
        capacity: usize,
        max_capacity: usize,
        held: bool,
        sessions: usize,
        slots: usize,
    },
    ListenerReaped {
        key: AdmissionListenerKey,
        outcome: AdmissionJoinOutcome,
        remaining: usize,
    },
}

#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct AdmissionProgress {
    stage: usize,
    key: Option<AdmissionListenerKey>,
    first_socket: Option<AdmissionSocket>,
    failed: bool,
}

#[cfg(test)]
impl AdmissionProgress {
    pub(crate) fn observe(&mut self, event: AdmissionEvent) -> bool {
        let valid = match (self.stage, event) {
            (0, AdmissionEvent::ListenerRegistered(key)) => {
                self.key = Some(key);
                key.worker_index == 0
            }
            (1, AdmissionEvent::DequeueHeld { worker_index }) => worker_index == 0,
            (
                2,
                AdmissionEvent::Socket {
                    key,
                    socket,
                    attempt: AdmissionAttempt::Enqueued,
                },
            ) => {
                self.first_socket = Some(socket);
                self.key == Some(key)
                    && socket.worker_index == 0
                    && socket.local.is_some()
                    && socket.capacity == 0
                    && socket.max_capacity == 1
            }
            (
                3,
                AdmissionEvent::Socket {
                    key,
                    socket,
                    attempt: AdmissionAttempt::Full,
                },
            ) => {
                self.key == Some(key)
                    && socket.worker_index == 0
                    && socket.capacity == 0
                    && socket.max_capacity == 1
                    && self.first_socket.is_some_and(|first| {
                        first.local == socket.local && first.peer != socket.peer
                    })
            }
            (
                4,
                AdmissionEvent::ForceObserved {
                    worker_index: 0,
                    queued: 1,
                    capacity: 0,
                    max_capacity: 1,
                    held: true,
                    sessions: 0,
                    slots: 0,
                },
            ) => true,
            (
                5,
                AdmissionEvent::ListenerReaped {
                    key,
                    outcome,
                    remaining: 0,
                },
            ) => {
                self.key == Some(key)
                    && matches!(
                        outcome,
                        AdmissionJoinOutcome::Returned | AdmissionJoinOutcome::Cancelled
                    )
            }
            _ => false,
        };
        self.failed |= !valid;
        if !self.failed {
            self.stage += 1;
        }
        !self.failed
    }

    pub(crate) fn saturated(&self) -> bool {
        !self.failed && self.stage == 4
    }

    pub(crate) fn retired(&self) -> bool {
        !self.failed && self.stage == 6
    }
}

#[cfg(test)]
pub(crate) struct AdmissionProbe {
    sender: SyncSender<AdmissionEvent>,
    failed: AtomicBool,
    records: AtomicUsize,
    registrations: AtomicUsize,
    progress: Mutex<AdmissionProgress>,
    gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

#[cfg(test)]
impl AdmissionProbe {
    pub(crate) fn new() -> (
        Arc<Self>,
        Receiver<AdmissionEvent>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (sender, receiver) = std::sync::mpsc::sync_channel(ADMISSION_EVENT_LIMIT);
        let (release, gate) = tokio::sync::oneshot::channel();
        (
            Arc::new(Self {
                sender,
                failed: AtomicBool::new(false),
                records: AtomicUsize::new(0),
                registrations: AtomicUsize::new(0),
                progress: Mutex::new(AdmissionProgress::default()),
                gate: Mutex::new(Some(gate)),
            }),
            receiver,
            release,
        )
    }

    fn confirm(&self, valid: bool) -> bool {
        if !valid {
            self.failed.store(true, Ordering::Release);
        }
        valid
    }

    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(crate) fn registrations(&self) -> usize {
        self.registrations.load(Ordering::Acquire)
    }

    fn publish(&self, event: AdmissionEvent) {
        if !self.confirm(
            self.records
                .try_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                    count
                        .checked_add(1)
                        .filter(|count| *count <= ADMISSION_EVENT_LIMIT)
                })
                .is_ok(),
        ) {
            return;
        }
        let valid = match self.progress.try_lock() {
            Ok(mut progress) => progress.observe(event),
            Err(_) => false,
        };
        self.confirm(valid);
        self.confirm(self.sender.try_send(event).is_ok());
    }

    fn take_gate(&self) -> Option<tokio::sync::oneshot::Receiver<()>> {
        let gate = self.gate.try_lock().ok().and_then(|mut gate| gate.take());
        self.confirm(gate.is_some());
        gate
    }

    fn session_registered(&self) {
        let _ = self
            .registrations
            .try_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                count.checked_add(1)
            });
        self.confirm(false);
    }
}

#[cfg(test)]
async fn observe_accept_reaps(
    tasks: &mut JoinSet<()>,
    probe: &AdmissionProbe,
    worker_index: usize,
) {
    while let Some(result) = tasks.join_next_with_id().await {
        let (task_id, outcome) = match result {
            Ok((task_id, ())) => (task_id, AdmissionJoinOutcome::Returned),
            Err(error) => {
                let task_id = error.id();
                let outcome = if error.is_panic() {
                    AdmissionJoinOutcome::Panicked
                } else if error.is_cancelled() {
                    AdmissionJoinOutcome::Cancelled
                } else {
                    AdmissionJoinOutcome::OtherFailure
                };
                drop(error);
                (task_id, outcome)
            }
        };
        probe.publish(AdmissionEvent::ListenerReaped {
            key: AdmissionListenerKey {
                worker_index,
                task_id,
            },
            outcome,
            remaining: tasks.len(),
        });
    }
}

#[cfg(test)]
pub(crate) const SESSION_RETIREMENT_EVENT_LIMIT: usize = 8;

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SessionRetirementKey {
    pub(crate) worker_index: usize,
    pub(crate) session_id: u64,
    pub(crate) task_id: tokio::task::Id,
}

#[cfg(test)]
type SessionRunResult = Result<UniplexRunSummary, HttpError>;

#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) enum SessionRunOutcome {
    Returned(Result<UniplexRunSummary, HttpError>),
    JoinFailed { panic: bool, cancelled: bool },
}

#[cfg(test)]
pub(crate) struct SessionReaped {
    pub(crate) outcome: SessionRunOutcome,
    pub(crate) slot_freed: bool,
    pub(crate) remaining_tasks: usize,
    pub(crate) remaining_slots: usize,
}

#[cfg(test)]
pub(crate) enum SessionRetirementRecord {
    Registered,
    TransportBound(Option<TransportRetirement>),
    RunReturned,
    Reaped(SessionReaped),
}

#[cfg(test)]
pub(crate) struct SessionRetirementEvent {
    pub(crate) key: SessionRetirementKey,
    pub(crate) record: SessionRetirementRecord,
}

#[cfg(test)]
pub(crate) struct SessionRunGate {
    pub(crate) worker_index: usize,
    pub(crate) session_id: u64,
    pub(crate) release: tokio::sync::oneshot::Receiver<()>,
    pub(crate) timeout: std::time::Duration,
}

#[cfg(test)]
pub(crate) struct SessionRetirementProbe {
    sender: SyncSender<SessionRetirementEvent>,
    failed: AtomicBool,
    records: AtomicUsize,
    gate: Mutex<Option<SessionRunGate>>,
    unreaped: Mutex<Vec<(SessionRetirementKey, Option<SessionRunResult>)>>,
}

#[cfg(test)]
impl SessionRetirementProbe {
    pub(crate) fn new(
        gate: Option<SessionRunGate>,
    ) -> (Arc<Self>, Receiver<SessionRetirementEvent>) {
        let (sender, receiver) = std::sync::mpsc::sync_channel(SESSION_RETIREMENT_EVENT_LIMIT);
        (
            Arc::new(Self {
                sender,
                failed: AtomicBool::new(false),
                records: AtomicUsize::new(0),
                gate: Mutex::new(gate),
                unreaped: Mutex::new(Vec::new()),
            }),
            receiver,
        )
    }

    pub(crate) fn confirm(&self, valid: bool) -> bool {
        if !valid {
            self.failed.store(true, Ordering::Release);
        }
        valid
    }

    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    fn publish(&self, key: SessionRetirementKey, record: SessionRetirementRecord) {
        if !self.confirm(
            self.records
                .try_update(Ordering::AcqRel, Ordering::Acquire, |records| {
                    records
                        .checked_add(1)
                        .filter(|records| *records <= SESSION_RETIREMENT_EVENT_LIMIT)
                })
                .is_ok(),
        ) {
            return;
        }
        self.confirm(
            self.sender
                .try_send(SessionRetirementEvent { key, record })
                .is_ok(),
        );
    }

    fn register(&self, key: SessionRetirementKey) {
        let registered = self.unreaped.try_lock().is_ok_and(|mut unreaped| {
            let unique = unreaped.len() < SESSION_RETIREMENT_EVENT_LIMIT
                && unreaped.iter().all(|(other, _)| {
                    other.task_id != key.task_id && other.session_id != key.session_id
                });
            if unique {
                unreaped.push((key, None));
            }
            unique
        });
        self.confirm(registered);
        self.publish(key, SessionRetirementRecord::Registered);
    }

    fn run_returned(&self, key: SessionRetirementKey, result: &SessionRunResult) {
        let recorded = self.unreaped.try_lock().is_ok_and(|mut unreaped| {
            unreaped
                .iter_mut()
                .find(|(other, _)| *other == key)
                .is_some_and(|(_, returned)| returned.replace(result.clone()).is_none())
        });
        self.confirm(recorded);
        self.publish(key, SessionRetirementRecord::RunReturned);
    }

    /// Records the worker's reap of a registered session's task, with what is left in `slots`
    /// and in the worker's task set, `remaining_tasks`.
    fn reap(
        &self,
        completed: &Result<(tokio::task::Id, ()), tokio::task::JoinError>,
        slots: &Slab<SessionEntry>,
        remaining_tasks: usize,
    ) {
        let task_id = match completed {
            Ok((task_id, ())) => *task_id,
            Err(error) => error.id(),
        };
        let unreaped = self.unreaped.try_lock().ok().and_then(|mut unreaped| {
            let index = unreaped
                .iter()
                .position(|(key, _)| key.task_id == task_id)?;
            Some(unreaped.swap_remove(index))
        });
        let (key, outcome) = match (completed, unreaped) {
            (Ok(_), Some((key, Some(result)))) => (key, SessionRunOutcome::Returned(result)),
            (Err(error), Some((key, _))) => (
                key,
                SessionRunOutcome::JoinFailed {
                    panic: error.is_panic(),
                    cancelled: error.is_cancelled(),
                },
            ),
            _ => {
                self.confirm(false);
                return;
            }
        };
        let slot_freed = slots.iter().all(|(_, entry)| entry.id != key.session_id);
        self.confirm(slot_freed);
        self.publish(
            key,
            SessionRetirementRecord::Reaped(SessionReaped {
                outcome,
                slot_freed,
                remaining_tasks,
                remaining_slots: slots.len(),
            }),
        );
    }

    fn take_gate(&self, worker_index: usize, session_id: u64) -> Option<SessionRunGate> {
        match self.gate.try_lock() {
            Ok(mut gate) => {
                if gate.as_ref().is_some_and(|gate| {
                    gate.worker_index == worker_index && gate.session_id == session_id
                }) {
                    gate.take()
                } else {
                    None
                }
            }
            Err(_) => {
                self.confirm(false);
                None
            }
        }
    }
}

/// Holds every worker's dequeue of accepted sockets until released, so a test can fill the
/// accepted-socket queues.
#[cfg(test)]
pub(crate) struct DequeueHoldForTest {
    state: watch::Sender<DequeueHoldState>,
}

#[cfg(test)]
#[derive(Default)]
struct DequeueHoldState {
    released: bool,
    held: std::collections::BTreeSet<usize>,
}

#[cfg(test)]
impl DequeueHoldForTest {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: watch::Sender::new(DequeueHoldState::default()),
        })
    }

    /// Returns once worker `worker_index` is parked before a dequeue.
    pub(crate) async fn wait_held(&self, worker_index: usize) {
        let _ = self
            .state
            .subscribe()
            .wait_for(|state| state.held.contains(&worker_index))
            .await;
    }

    /// Lets every worker dequeue from now on. Idempotent.
    pub(crate) fn release(&self) {
        self.state.send_modify(|state| state.released = true);
    }

    /// Parks worker `worker_index` until `release`, recording that it is held.
    async fn hold(&self, worker_index: usize) {
        let mut state = self.state.subscribe();
        if state.borrow().released {
            return;
        }
        self.state
            .send_if_modified(|state| state.held.insert(worker_index));
        let _ = state.wait_for(|state| state.released).await;
    }
}

/// Runs on a worker right after it spawns a session task, before the worker polls anything
/// else, so a test can act while that task has not started.
#[cfg(test)]
pub(crate) type SessionSpawnedHookForTest = dyn Fn() + Send + Sync;

pub type HandlerFactory = Arc<dyn Fn(usize) -> HttpHandlerRef + Send + Sync>;

/// Constructs worker-local application state on the worker serving its requests.
/// The context can register asynchronous cleanup that is joined at worker exit.
pub type WorkerHandlerFactory = Arc<dyn Fn(WorkerContext, usize) -> HttpHandlerRef + Send + Sync>;

/// What each worker calls once, on itself, to build what it serves its connections with.
#[derive(Clone)]
enum WorkerAppFactory {
    Handler(WorkerHandlerFactory),
    Owned(OwnedApplicationFactory),
}

pub trait ServerFilterFactory: Send + Sync + 'static {
    fn make_filter_factory(&self) -> Rc<dyn FilterFactory>;

    fn on_server_start(&self, _worker_index: usize) {}

    fn on_server_stop(&self, _worker_index: usize) {}
}

pub trait ServerObserver: Send + Sync + 'static {
    fn on_thread_start(&self, _worker_index: usize) {}

    fn on_thread_stop(&self, _worker_index: usize) {}
}

pub trait TlsCredentialProvider: Send + Sync + 'static {
    fn load(&self) -> Result<TlsServerOptions, HttpError>;
}

pub struct StaticTlsCredentials {
    options: TlsServerOptions,
}

impl StaticTlsCredentials {
    pub fn new(options: TlsServerOptions) -> Self {
        Self { options }
    }
}

impl TlsCredentialProvider for StaticTlsCredentials {
    fn load(&self) -> Result<TlsServerOptions, HttpError> {
        Ok(self.options.clone())
    }
}

/// Which workers accept connections.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AcceptDistribution {
    /// Worker 0 accepts every connection and hands the sockets to the workers in turn. A socket
    /// whose worker's accepted-socket queue is full goes to the next worker with room, and one
    /// that every queue refuses is closed and counted in [`AcceptStats::handoff_dropped`].
    #[default]
    Worker0,
    /// Each worker binds its own `SO_REUSEPORT` listener for every address and serves the
    /// connections it accepts. A full accepted-socket queue pauses that worker's accepts and
    /// leaves new connections in the kernel backlog, so no socket is dropped. Requires
    /// `reuse_port` and no prebound listeners.
    PerWorkerReusePort,
}

pub struct ServerSocketConfig {
    pub bind_addresses: Vec<SocketAddr>,
    pub prebound_listeners: Vec<TcpListener>,
    pub backlog: i32,
    pub reuse_port: bool,
    pub tcp_max_segment: Option<u32>,
    pub use_zero_copy: bool,
    /// Which workers accept connections. Defaults to [`AcceptDistribution::Worker0`].
    pub accept_distribution: AcceptDistribution,
}

impl Default for ServerSocketConfig {
    fn default() -> Self {
        Self {
            bind_addresses: vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)],
            prebound_listeners: Vec::new(),
            backlog: DEFAULT_BACKLOG,
            reuse_port: false,
            tcp_max_segment: None,
            use_zero_copy: false,
            accept_distribution: AcceptDistribution::Worker0,
        }
    }
}

pub struct ServerConfig {
    pub socket: ServerSocketConfig,
    pub plaintext_protocol: CodecProtocol,
    pub session: ServerSessionConfig,
    pub num_io_threads: usize,
    pub command_capacity: usize,
    /// The capacity of each worker's queue of accepted sockets. `None` uses `command_capacity`.
    pub accepted_socket_capacity: Option<NonZeroUsize>,
    pub shutdown_on_signals: Vec<i32>,
    pub new_connection_filter: Option<Arc<dyn NewConnectionFilter>>,
    pub filter_factories: Vec<Arc<dyn ServerFilterFactory>>,
    pub tls_credentials: Option<Arc<dyn TlsCredentialProvider>>,
    pub tls_observer: Option<Arc<dyn TlsHandshakeObserver>>,
    pub connection_observer: Option<Arc<dyn AcceptedConnectionObserver>>,
    /// Observes every accepted connection, from the start of its session task on a worker to
    /// its close, under a `ConnectionId`. Unlike `ServerSessionConfig::stats_factory`, every
    /// session mode accepts it. `None`, the default, observes nothing.
    pub lifecycle_observer: Option<Arc<dyn ConnectionLifecycleObserver>>,
    pub zero_copy_enable_threshold: usize,
    /// Limits on each worker's blocking pool. The default keeps Tokio's,
    /// 512 threads with a 10 s keep-alive per worker.
    pub worker_blocking_pool: BlockingPoolLimits,
    /// The QUIC listener, which serves HTTP/3 beside the TCP listeners, on Linux with the `http3`
    /// feature. The server does not serve HTTP/3 with `None`, the default.
    #[cfg(all(target_os = "linux", feature = "http3"))]
    pub quic: Option<crate::quic::QuicListenerConfig>,
    #[cfg(test)]
    pub(crate) session_retirement_probe: Option<Arc<SessionRetirementProbe>>,
    #[cfg(test)]
    pub(crate) admission_probe: Option<Arc<AdmissionProbe>>,
    #[cfg(test)]
    pub(crate) dequeue_hold_for_test: Option<Arc<DequeueHoldForTest>>,
    #[cfg(test)]
    pub(crate) session_spawned_for_test: Option<Arc<SessionSpawnedHookForTest>>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            socket: ServerSocketConfig::default(),
            plaintext_protocol: CodecProtocol::Http11,
            session: ServerSessionConfig::default(),
            num_io_threads: 1,
            command_capacity: DEFAULT_COMMAND_CAPACITY,
            accepted_socket_capacity: None,
            shutdown_on_signals: vec![libc::SIGINT],
            new_connection_filter: None,
            filter_factories: Vec::new(),
            tls_credentials: None,
            tls_observer: None,
            connection_observer: None,
            lifecycle_observer: None,
            zero_copy_enable_threshold: 0,
            worker_blocking_pool: BlockingPoolLimits::default(),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            quic: None,
            #[cfg(test)]
            session_retirement_probe: None,
            #[cfg(test)]
            admission_probe: None,
            #[cfg(test)]
            dequeue_hold_for_test: None,
            #[cfg(test)]
            session_spawned_for_test: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum HttpServerState {
    Uninitialized,
    Running,
    Draining,
    ForceStopping,
    Stopped,
}

impl HttpServerState {
    fn from_raw(value: u8) -> Self {
        match value {
            1 => Self::Running,
            2 => Self::Draining,
            3 => Self::ForceStopping,
            4 => Self::Stopped,
            _ => Self::Uninitialized,
        }
    }
}

#[derive(Debug, Error)]
pub enum HttpServerError {
    #[error("server configuration is invalid: {0}")]
    InvalidConfig(&'static str),
    #[error("server socket setup failed: {0}")]
    Socket(#[from] io::Error),
    #[error("server worker setup failed: {0}")]
    Worker(#[from] ManagedWorkerError),
    #[error("server worker rejected its startup command: {0}")]
    Submit(#[from] SubmitError),
    #[error("server worker failed to initialize: {0}")]
    WorkerStartup(String),
    #[error("server TLS credential reload failed: {0}")]
    TlsReload(HttpError),
    #[error("server QUIC listener setup failed: {0}")]
    Quic(String),
    #[error("server {stage:?} callback panicked on worker {worker_index}")]
    CallbackPanic {
        worker_index: usize,
        stage: ServerCallbackStage,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ServerCallbackStage {
    HandlerFactory,
    FilterConstruction,
    TlsHandshakeObserver,
    AcceptedConnectionObserver,
    LifecycleObserverFactory,
    ObserverStart,
    FilterStart,
    SessionDrain,
    SessionForceStop,
    ObserverStop,
    FilterStop,
    ConnectionLifecycleObserver,
}

#[derive(Clone, Copy)]
pub(crate) struct CallbackFailure {
    worker_index: usize,
    stage: ServerCallbackStage,
}

enum WorkerCommand {
    Drain,
    ForceStop,
    StopAccepting(AcceptStopAck),
}

/// Acknowledges a [`StopAccepting`] when dropped. A worker that exits without handling the
/// command still acknowledges it, because its listeners closed with it.
struct AcceptStopAck(Option<oneshot::Sender<()>>);

impl Drop for AcceptStopAck {
    fn drop(&mut self) {
        if let Some(acknowledgement) = self.0.take() {
            let _ = acknowledgement.send(());
        }
    }
}

/// Resolves once every worker has closed its listeners after
/// [`HttpServerControl::stop_accepting`].
///
/// A worker acknowledges once every listener task it runs has exited, so its listeners are closed
/// and none of its accepted sockets waits outside its queue. A worker that has exited counts as
/// acknowledged. Dropping this future does not cancel the stop.
pub struct StopAccepting {
    acknowledgements: Vec<Option<oneshot::Receiver<()>>>,
}

impl StopAccepting {
    /// Indices of the workers whose acknowledgement has not arrived, so a caller that bounds the
    /// wait can name them.
    pub fn unacknowledged(&self) -> Vec<usize> {
        self.acknowledgements
            .iter()
            .enumerate()
            .filter(|(_, acknowledgement)| {
                acknowledgement
                    .as_ref()
                    .is_some_and(oneshot::Receiver::is_empty)
            })
            .map(|(index, _)| index)
            .collect()
    }
}

impl Future for StopAccepting {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let acknowledgements = &mut self.get_mut().acknowledgements;
        for acknowledgement in acknowledgements.iter_mut() {
            if let Some(receiver) = acknowledgement
                && Pin::new(receiver).poll(context).is_ready()
            {
                *acknowledgement = None;
            }
        }
        if acknowledgements.iter().all(Option::is_none) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

struct WorkerConfig {
    index: usize,
    acceptor: AcceptorConfig,
    app_factory: WorkerAppFactory,
    filter_factories: Vec<Arc<dyn ServerFilterFactory>>,
    observer: Option<Arc<dyn ServerObserver>>,
    draining: Arc<AtomicBool>,
    control: HttpServerControl,
    shutdown_on_signals: Vec<i32>,
    callback_failure: Arc<Mutex<Option<CallbackFailure>>>,
    lifecycle_started: Arc<AtomicBool>,
    accept_distribution: AcceptDistribution,
    accept_counters: Arc<[Arc<AcceptCounters>]>,
    lifecycle_observer: Option<Arc<dyn ConnectionLifecycleObserver>>,
    /// This worker's part of the QUIC listener, until the worker starts it.
    #[cfg(all(target_os = "linux", feature = "http3"))]
    quic: Option<crate::quic::WorkerQuicConfig>,
    #[cfg(test)]
    session_retirement_probe: Option<Arc<SessionRetirementProbe>>,
    #[cfg(test)]
    admission_probe: Option<Arc<AdmissionProbe>>,
    #[cfg(test)]
    dequeue_hold_for_test: Option<Arc<DequeueHoldForTest>>,
    #[cfg(test)]
    session_spawned_for_test: Option<Arc<SessionSpawnedHookForTest>>,
}

/// A snapshot of one worker's accept counters.
///
/// In [`AcceptDistribution::Worker0`] mode a socket counts toward the worker it is handed to,
/// not toward worker 0. A snapshot reads each value independently.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct AcceptStats {
    /// Sockets accepted for this worker.
    pub accepted: u64,
    /// Sockets that worker 0 handed to this worker and that were closed without a session: every
    /// worker's queue was full or closed, with this worker's tried last, or this worker stopped
    /// dequeuing for a drain. Only [`AcceptDistribution::Worker0`] mode drops sockets.
    pub handoff_dropped: u64,
    /// Gauge: sockets accepted but not yet turned into sessions (held by a listener task awaiting
    /// queue capacity, queued in the accepted-socket queue, or held by a session task that
    /// has not started).
    pub pending_handoff: u64,
    /// Sockets closed unsessionized by a forced stop, including one whose
    /// session task the stop cancelled before the task started.
    pub closed_at_force_stop: u64,
}

impl AcceptStats {
    /// All counters zero.
    pub const fn new() -> Self {
        Self {
            accepted: 0,
            handoff_dropped: 0,
            pending_handoff: 0,
            closed_at_force_stop: 0,
        }
    }

    /// Sets `accepted`.
    pub const fn with_accepted(mut self, accepted: u64) -> Self {
        self.accepted = accepted;
        self
    }

    /// Sets `handoff_dropped`.
    pub const fn with_handoff_dropped(mut self, handoff_dropped: u64) -> Self {
        self.handoff_dropped = handoff_dropped;
        self
    }

    /// Sets `pending_handoff`.
    pub const fn with_pending_handoff(mut self, pending_handoff: u64) -> Self {
        self.pending_handoff = pending_handoff;
        self
    }

    /// Sets `closed_at_force_stop`.
    pub const fn with_closed_at_force_stop(mut self, closed_at_force_stop: u64) -> Self {
        self.closed_at_force_stop = closed_at_force_stop;
        self
    }
}

/// One worker's live accept counters. Every accept writes them, so each worker's counters fill a
/// 128-byte block of their own: a pair of cache lines, which x86 prefetches together.
#[repr(align(128))]
#[derive(Default)]
struct AcceptCounters {
    accepted: AtomicU64,
    handoff_dropped: AtomicU64,
    pending_handoff: AtomicU64,
    closed_at_force_stop: AtomicU64,
}

const _: () = assert!(align_of::<AcceptCounters>() == 128);

impl AcceptCounters {
    fn snapshot(&self) -> AcceptStats {
        AcceptStats::new()
            .with_accepted(self.accepted.load(Ordering::Relaxed))
            .with_handoff_dropped(self.handoff_dropped.load(Ordering::Relaxed))
            .with_pending_handoff(self.pending_handoff.load(Ordering::Relaxed))
            .with_closed_at_force_stop(self.closed_at_force_stop.load(Ordering::Relaxed))
    }
}

/// An accepted socket that is not a session yet. It counts in its worker's `pending_handoff`
/// until its session task starts or it is closed. Dropping it any other way, such as with an
/// aborted listener task, a closed queue or a session task cancelled before it started, counts it
/// in `closed_at_force_stop`.
struct PendingSocket {
    stream: Option<TcpStream>,
    peer: SocketAddr,
    has_nodelay: bool,
    counters: Arc<AcceptCounters>,
}

impl PendingSocket {
    fn accepted(
        stream: TcpStream,
        peer: SocketAddr,
        has_nodelay: bool,
        counters: &Arc<AcceptCounters>,
    ) -> Self {
        counters.accepted.fetch_add(1, Ordering::Relaxed);
        counters.pending_handoff.fetch_add(1, Ordering::Relaxed);
        Self {
            stream: Some(stream),
            peer,
            has_nodelay,
            counters: Arc::clone(counters),
        }
    }

    #[cfg(test)]
    fn stream(&self) -> &TcpStream {
        self.stream
            .as_ref()
            .expect("a pending socket holds its stream until it leaves the count")
    }

    fn leave(&mut self) -> (TcpStream, SocketAddr) {
        self.counters
            .pending_handoff
            .fetch_sub(1, Ordering::Relaxed);
        let stream = self
            .stream
            .take()
            .expect("a pending socket leaves the count once");
        (stream, self.peer)
    }

    /// Moves the socket's `accepted` and `pending_handoff` counts to another worker after its
    /// worker's queue refused it.
    fn retarget(&mut self, counters: &Arc<AcceptCounters>) {
        self.counters.accepted.fetch_sub(1, Ordering::Relaxed);
        self.counters
            .pending_handoff
            .fetch_sub(1, Ordering::Relaxed);
        counters.accepted.fetch_add(1, Ordering::Relaxed);
        counters.pending_handoff.fetch_add(1, Ordering::Relaxed);
        self.counters = Arc::clone(counters);
    }

    /// Hands the socket, its peer's address and whether it already has `TCP_NODELAY` to the
    /// session task that has just started for it.
    fn into_session(mut self) -> (TcpStream, SocketAddr, bool) {
        let (stream, peer) = self.leave();
        (stream, peer, self.has_nodelay)
    }

    /// Closes the socket because its worker could not take it.
    fn drop_handoff(mut self) {
        self.counters
            .handoff_dropped
            .fetch_add(1, Ordering::Relaxed);
        drop(self.leave());
    }
}

impl Drop for PendingSocket {
    fn drop(&mut self) {
        if self.stream.is_some() {
            self.counters
                .closed_at_force_stop
                .fetch_add(1, Ordering::Relaxed);
            drop(self.leave());
        }
    }
}

#[derive(Clone)]
pub struct HttpServerControl {
    state: Arc<AtomicU8>,
    draining: Arc<AtomicBool>,
    commands: Vec<mpsc::UnboundedSender<WorkerCommand>>,
    worker_handles: Arc<[WorkerHandle]>,
    accept_counters: Arc<[Arc<AcceptCounters>]>,
    abandon: Arc<watch::Sender<bool>>,
}

impl HttpServerControl {
    pub fn state(&self) -> HttpServerState {
        HttpServerState::from_raw(self.state.load(Ordering::Acquire))
    }

    /// Each worker's driver poll counters, in worker index order, including
    /// after the workers have stopped.
    pub fn worker_poll_stats(&self) -> Vec<WorkerPollStats> {
        self.worker_handles
            .iter()
            .map(WorkerHandle::poll_stats)
            .collect()
    }

    /// A read-only view of each worker, in worker index order.
    pub fn workers(&self) -> Vec<WorkerView> {
        self.worker_handles
            .iter()
            .enumerate()
            .map(|(index, handle)| WorkerView::new(index, handle.clone()))
            .collect()
    }

    /// Each worker's accept counters, in worker index order, including after the workers have
    /// stopped.
    pub fn accept_stats(&self) -> Vec<AcceptStats> {
        self.accept_counters
            .iter()
            .map(|counters| counters.snapshot())
            .collect()
    }

    /// Closes every listener without draining sessions. The returned future resolves once every
    /// worker has dropped its listeners; sockets already accepted still become sessions.
    /// Idempotent; `drain()` still closes listeners if this was not called. Dropping the future
    /// does not cancel the stop.
    pub fn stop_accepting(&self) -> StopAccepting {
        StopAccepting {
            acknowledgements: self
                .commands
                .iter()
                .map(|commands| {
                    let (acknowledgement, acknowledged) = oneshot::channel();
                    let _ = commands.send(WorkerCommand::StopAccepting(AcceptStopAck(Some(
                        acknowledgement,
                    ))));
                    Some(acknowledged)
                })
                .collect(),
        }
    }

    pub fn drain(&self) -> bool {
        if self
            .state
            .compare_exchange(
                HttpServerState::Running as u8,
                HttpServerState::Draining as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return false;
        }
        self.draining.store(true, Ordering::Release);
        for sender in &self.commands {
            let _ = sender.send(WorkerCommand::Drain);
        }
        true
    }

    /// Fires every worker's `StopAbandon`: each worker of an owned application drops its
    /// pending `worker_stopping` future on its own thread and stops. Idempotent; non-blocking.
    pub fn abandon_stopping(&self) {
        self.abandon.send_replace(true);
    }

    /// Starts a forced stop without waiting for it: every worker aborts and joins its sessions.
    /// Returns false if a forced stop has already started or the server has stopped.
    ///
    /// This does not fire `abandon_stopping()`. A worker whose `worker_stopping` future never
    /// resolves stays in it; a caller holding only the control calls `abandon_stopping()` after
    /// its own bound, or wakes that future through its own signal.
    pub fn force_stop(&self) -> bool {
        let previous = self
            .state
            .swap(HttpServerState::ForceStopping as u8, Ordering::AcqRel);
        if matches!(
            HttpServerState::from_raw(previous),
            HttpServerState::ForceStopping | HttpServerState::Stopped
        ) {
            return false;
        }
        self.draining.store(true, Ordering::Release);
        for sender in &self.commands {
            let _ = sender.send(WorkerCommand::ForceStop);
        }
        true
    }
}

pub struct HttpServer {
    state: Arc<AtomicU8>,
    draining: Arc<AtomicBool>,
    addresses: Vec<SocketAddr>,
    #[cfg(all(target_os = "linux", feature = "http3"))]
    quic_addresses: Vec<SocketAddr>,
    tcp_max_segments: Vec<Option<u32>>,
    num_io_threads: usize,
    workers: RefCell<Vec<ManagedWorker>>,
    worker_handles: Arc<[WorkerHandle]>,
    accept_counters: Arc<[Arc<AcceptCounters>]>,
    commands: Vec<mpsc::UnboundedSender<WorkerCommand>>,
    abandon: Arc<watch::Sender<bool>>,
    tls_credentials: Option<Arc<dyn TlsCredentialProvider>>,
    tls: Option<Arc<ArcSwap<TlsServerOptions>>>,
    callback_failure: Arc<Mutex<Option<CallbackFailure>>>,
    exit_receivers: RefCell<Vec<Receiver<()>>>,
}

impl HttpServer {
    pub fn start(
        config: ServerConfig,
        handler_factory: HandlerFactory,
        observer: Option<Arc<dyn ServerObserver>>,
    ) -> Result<Self, HttpServerError> {
        Self::start_with_worker_factory(
            config,
            Arc::new(move |_, index| handler_factory(index)),
            observer,
        )
    }

    /// Starts a server whose handlers are constructed with their owning worker.
    /// Worker cleanup scopes release application resources before the workers are joined.
    pub fn start_with_worker_factory(
        config: ServerConfig,
        handler_factory: WorkerHandlerFactory,
        observer: Option<Arc<dyn ServerObserver>>,
    ) -> Result<Self, HttpServerError> {
        Self::start_workers(config, WorkerAppFactory::Handler(handler_factory), observer)
    }

    /// Starts the workers with the owned application. Returns the owner; keep it on this
    /// thread.
    ///
    /// `config` must enable `owned_http1` and `owned_http2`, and must set no filter factories,
    /// statistics factory or session lifecycle observer factory; the server-level
    /// `lifecycle_observer` is allowed.
    pub fn start_owned(
        config: ServerConfig,
        factory: OwnedApplicationFactory,
        observer: Option<Arc<dyn ServerObserver>>,
    ) -> Result<Self, HttpServerError> {
        check_owned_application(&config).map_err(HttpServerError::InvalidConfig)?;
        Self::start_workers(config, WorkerAppFactory::Owned(factory), observer)
    }

    fn start_workers(
        mut config: ServerConfig,
        app_factory: WorkerAppFactory,
        observer: Option<Arc<dyn ServerObserver>>,
    ) -> Result<Self, HttpServerError> {
        if config.command_capacity == 0 {
            return Err(HttpServerError::InvalidConfig(
                "command capacity must be nonzero",
            ));
        }
        config
            .session
            .check_owned()
            .map_err(HttpServerError::InvalidConfig)?;
        if config.socket.accept_distribution == AcceptDistribution::PerWorkerReusePort
            && (!config.socket.reuse_port || !config.socket.prebound_listeners.is_empty())
        {
            return Err(HttpServerError::InvalidConfig(
                "per-worker accept requires reuse_port and no prebound listeners",
            ));
        }
        let num_io_threads = if config.num_io_threads == 0 {
            std::thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1)
        } else {
            config.num_io_threads
        };
        let per_worker_accept =
            config.socket.accept_distribution == AcceptDistribution::PerWorkerReusePort;
        let mut worker_listeners = if per_worker_accept {
            bind_per_worker_listeners(&config.socket, num_io_threads)?
        } else {
            Vec::new()
        };
        let listeners = if per_worker_accept {
            worker_listeners.remove(0)
        } else if config.socket.prebound_listeners.is_empty() {
            bind_listeners(&config.socket)?
        } else {
            let listeners = std::mem::take(&mut config.socket.prebound_listeners);
            listeners
                .iter()
                .for_each(|listener| set_listener_nodelay(&SockRef::from(listener)));
            if config.socket.use_zero_copy {
                listeners.iter().for_each(enable_zero_copy_best_effort);
            }
            listeners
        };
        if listeners.is_empty() {
            return Err(HttpServerError::InvalidConfig(
                "at least one listening socket is required",
            ));
        }
        #[cfg(test)]
        if config.admission_probe.is_some()
            && (num_io_threads != 1
                || listeners.len() != 1
                || config.command_capacity != 1
                || !config.shutdown_on_signals.is_empty()
                || config.tls_credentials.is_some())
        {
            return Err(HttpServerError::InvalidConfig(
                "admission probe requires one worker/listener, capacity one, no signals or TLS",
            ));
        }
        for listener in listeners.iter().chain(worker_listeners.iter().flatten()) {
            listener.set_nonblocking(true)?;
            #[cfg(test)]
            if let Some(probe) = &config.session.nodelay_probe
                && probe.listeners_without_nodelay
            {
                SockRef::from(listener).set_tcp_nodelay(false)?;
            }
        }
        let addresses = listeners
            .iter()
            .map(TcpListener::local_addr)
            .collect::<Result<Vec<_>, _>>()?;
        let tcp_max_segments = listeners.iter().map(read_tcp_max_segment).collect();
        #[cfg(all(target_os = "linux", feature = "http3"))]
        let quic = config
            .quic
            .take()
            .map(|quic| crate::quic::QuicBinding::bind(quic, &addresses, num_io_threads))
            .transpose()?;
        #[cfg(all(target_os = "linux", feature = "http3"))]
        let quic_addresses = quic
            .as_ref()
            .map_or_else(Vec::new, |quic| quic.addresses().to_vec());
        #[cfg(all(target_os = "linux", feature = "http3"))]
        let mut worker_quic = quic
            .into_iter()
            .flat_map(crate::quic::QuicBinding::into_workers);
        let tls = match config.tls_credentials.as_ref() {
            Some(provider) => Some(Arc::new(ArcSwap::from_pointee(
                provider.load().map_err(HttpServerError::TlsReload)?,
            ))),
            None => None,
        };
        let acceptor = AcceptorConfig {
            plaintext_protocol: config.plaintext_protocol,
            session: config.session,
            connection_filter: config.new_connection_filter,
            tls: tls.clone(),
            tls_observer: config.tls_observer,
            connection_observer: config.connection_observer,
            zero_copy_threshold: config.zero_copy_enable_threshold,
        };
        let state = Arc::new(AtomicU8::new(HttpServerState::Uninitialized as u8));
        let draining = Arc::new(AtomicBool::new(false));
        let callback_failure = Arc::new(Mutex::new(None));
        let mut workers = Vec::with_capacity(num_io_threads);
        let mut commands = Vec::with_capacity(num_io_threads);
        let mut receivers = Vec::with_capacity(num_io_threads);
        let mut accepted_senders = Vec::with_capacity(num_io_threads);
        let mut accepted_receivers = Vec::with_capacity(num_io_threads);
        let mut lifecycle_started = Vec::with_capacity(num_io_threads);
        let mut exit_receivers = Vec::with_capacity(num_io_threads);
        for index in 0..num_io_threads {
            let (sender, receiver) = mpsc::unbounded_channel();
            commands.push(sender);
            receivers.push(Some(receiver));
            let (accepted_sender, accepted_receiver) = mpsc::channel(
                config
                    .accepted_socket_capacity
                    .map_or(config.command_capacity, NonZeroUsize::get),
            );
            accepted_senders.push(accepted_sender);
            accepted_receivers.push(Some(accepted_receiver));
            let started = Arc::new(AtomicBool::new(false));
            lifecycle_started.push(Arc::clone(&started));
            let callback_observer = observer.clone();
            let callback_factories = config.filter_factories.clone();
            let callback_failure = Arc::clone(&callback_failure);
            let (exit_sender, exit_receiver) = std::sync::mpsc::sync_channel(1);
            workers.push(ManagedWorker::new_with_options(
                ManagedWorkerOptions::new(config.command_capacity)
                    .with_blocking(config.worker_blocking_pool),
                move || {
                    if started.load(Ordering::Acquire) {
                        notify_worker_stop(
                            index,
                            callback_observer,
                            callback_factories,
                            &callback_failure,
                        );
                    }
                    let _ = exit_sender.send(());
                },
            )?);
            exit_receivers.push(exit_receiver);
        }

        let accept_round_robin = Arc::new(AtomicUsize::new(0));
        let worker_handles: Arc<[WorkerHandle]> =
            workers.iter().map(ManagedWorker::handle).collect();
        let accept_counters: Arc<[Arc<AcceptCounters>]> = (0..num_io_threads)
            .map(|_| Arc::new(AcceptCounters::default()))
            .collect();
        let abandon = Arc::new(watch::Sender::new(false));
        let control = HttpServerControl {
            state: Arc::clone(&state),
            draining: Arc::clone(&draining),
            commands: commands.clone(),
            worker_handles: Arc::clone(&worker_handles),
            accept_counters: Arc::clone(&accept_counters),
            abandon: Arc::clone(&abandon),
        };
        let mut startup_receivers = Vec::with_capacity(num_io_threads);
        let mut owned_listeners = Some(listeners);
        let mut worker_listeners = worker_listeners.into_iter();
        for index in 0..num_io_threads {
            let receiver = receivers[index]
                .take()
                .expect("each server worker owns one command receiver");
            let accepted_receiver = accepted_receivers[index]
                .take()
                .expect("each server worker owns one accepted-socket receiver");
            let worker_config = WorkerConfig {
                index,
                acceptor: acceptor.clone(),
                app_factory: app_factory.clone(),
                filter_factories: config.filter_factories.clone(),
                observer: observer.clone(),
                draining: Arc::clone(&draining),
                control: control.clone(),
                shutdown_on_signals: if index == 0 {
                    config.shutdown_on_signals.clone()
                } else {
                    Vec::new()
                },
                callback_failure: Arc::clone(&callback_failure),
                lifecycle_started: Arc::clone(&lifecycle_started[index]),
                accept_distribution: config.socket.accept_distribution,
                accept_counters: Arc::clone(&accept_counters),
                lifecycle_observer: config.lifecycle_observer.clone(),
                #[cfg(all(target_os = "linux", feature = "http3"))]
                quic: worker_quic.next(),
                #[cfg(test)]
                session_retirement_probe: config.session_retirement_probe.clone(),
                #[cfg(test)]
                admission_probe: config.admission_probe.clone(),
                #[cfg(test)]
                dequeue_hold_for_test: config.dequeue_hold_for_test.clone(),
                #[cfg(test)]
                session_spawned_for_test: config.session_spawned_for_test.clone(),
            };
            let worker_accepted = if per_worker_accept {
                vec![accepted_senders[index].clone()]
            } else {
                accepted_senders.clone()
            };
            let round_robin = Arc::clone(&accept_round_robin);
            let listeners = if index == 0 {
                owned_listeners.take().unwrap_or_default()
            } else if per_worker_accept {
                worker_listeners.next().unwrap_or_default()
            } else {
                Vec::new()
            };
            let (started_tx, started_rx) = std::sync::mpsc::sync_channel(1);
            workers[index].handle().spawn_local(move |context| {
                worker_loop(
                    context,
                    receiver,
                    accepted_receiver,
                    worker_accepted,
                    round_robin,
                    listeners,
                    worker_config,
                    started_tx,
                )
            })?;
            startup_receivers.push(started_rx);
        }
        for receiver in startup_receivers {
            match receiver.recv() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(HttpServerError::WorkerStartup(error)),
                Err(error) => return Err(HttpServerError::WorkerStartup(error.to_string())),
            }
        }
        state.store(HttpServerState::Running as u8, Ordering::Release);
        Ok(Self {
            state,
            draining,
            addresses,
            #[cfg(all(target_os = "linux", feature = "http3"))]
            quic_addresses,
            tcp_max_segments,
            num_io_threads,
            workers: RefCell::new(workers),
            worker_handles,
            accept_counters,
            commands,
            abandon,
            tls_credentials: config.tls_credentials,
            tls,
            callback_failure,
            exit_receivers: RefCell::new(exit_receivers),
        })
    }

    pub fn state(&self) -> HttpServerState {
        HttpServerState::from_raw(self.state.load(Ordering::Acquire))
    }

    pub fn control(&self) -> HttpServerControl {
        HttpServerControl {
            state: Arc::clone(&self.state),
            draining: Arc::clone(&self.draining),
            commands: self.commands.clone(),
            worker_handles: Arc::clone(&self.worker_handles),
            accept_counters: Arc::clone(&self.accept_counters),
            abandon: Arc::clone(&self.abandon),
        }
    }

    /// Each worker's driver poll counters, in worker index order, including
    /// after the workers have stopped.
    pub fn worker_poll_stats(&self) -> Vec<WorkerPollStats> {
        self.worker_handles
            .iter()
            .map(WorkerHandle::poll_stats)
            .collect()
    }

    pub fn address(&self) -> Option<SocketAddr> {
        (self.addresses.len() == 1).then(|| self.addresses[0])
    }

    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    /// Returns the UDP addresses the QUIC listener bound, in the order of its configured
    /// addresses or of the TCP listeners, or an empty slice without a QUIC listener. Available on
    /// Linux with the `http3` feature only.
    #[cfg(all(target_os = "linux", feature = "http3"))]
    pub fn quic_addresses(&self) -> &[SocketAddr] {
        &self.quic_addresses
    }

    pub fn tcp_max_segment(&self, listener_index: usize) -> Option<u32> {
        self.tcp_max_segments.get(listener_index).copied().flatten()
    }

    pub const fn num_io_threads(&self) -> usize {
        self.num_io_threads
    }

    /// The strong counts of the server-wide drain flag and callback failure slot.
    #[cfg(test)]
    pub(crate) fn shared_state_strong_counts(&self) -> (usize, usize) {
        (
            Arc::strong_count(&self.draining),
            Arc::strong_count(&self.callback_failure),
        )
    }

    pub fn drain(&self) -> bool {
        self.control().drain()
    }

    /// Abandons graceful worker stop (as `HttpServerControl::abandon_stopping` does), so no
    /// worker waits on a `worker_stopping` future, then force-stops and joins every worker.
    pub fn force_stop(&self) -> Result<bool, HttpServerError> {
        if self.state() == HttpServerState::Stopped && self.workers.borrow().is_empty() {
            return Ok(false);
        }
        self.abandon.send_replace(true);
        let previous = self.state();
        if !matches!(previous, HttpServerState::ForceStopping) {
            let _ = self.drain();
        }
        self.state
            .store(HttpServerState::ForceStopping as u8, Ordering::Release);
        for sender in &self.commands {
            let _ = sender.send(WorkerCommand::ForceStop);
        }
        self.finish_workers()?;
        Ok(true)
    }

    /// Waits for a previously requested graceful drain and joins every worker. With an owned
    /// application, it also waits for every worker's `worker_stopping` future; a caller that
    /// needs a bound calls `HttpServerControl::abandon_stopping` first.
    pub fn wait_for_stop(&self) -> Result<bool, HttpServerError> {
        match self.state() {
            HttpServerState::Stopped => return Ok(false),
            HttpServerState::Draining => {}
            _ => {
                return Err(HttpServerError::InvalidConfig(
                    "wait_for_stop requires a draining server",
                ));
            }
        }
        self.finish_workers()?;
        Ok(true)
    }

    /// Joins every worker thread. It does not stop the workers: call it after they have closed
    /// (`WorkerView::closed()`), or after `HttpServerControl::abandon_stopping` once their stop
    /// has started. It never detaches a thread.
    pub fn join(self) -> Result<(), HttpServerError> {
        self.finish_workers()
    }

    fn finish_workers(&self) -> Result<(), HttpServerError> {
        std::mem::take(&mut *self.exit_receivers.borrow_mut())
            .into_iter()
            .for_each(|receiver| {
                let _ = receiver.recv();
            });
        let workers = std::mem::take(&mut *self.workers.borrow_mut());
        let mut worker_error = None;
        for worker in workers {
            if let Err(error) = worker.shutdown()
                && worker_error.is_none()
            {
                worker_error = Some(error);
            }
        }
        self.state
            .store(HttpServerState::Stopped as u8, Ordering::Release);
        if let Some(failure) = self
            .callback_failure
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            return Err(HttpServerError::CallbackPanic {
                worker_index: failure.worker_index,
                stage: failure.stage,
            });
        }
        if let Some(error) = worker_error {
            return Err(HttpServerError::Worker(error));
        }
        Ok(())
    }

    pub fn update_tls_credentials(&self) -> Result<(), HttpServerError> {
        let Some(provider) = self.tls_credentials.as_ref() else {
            return Err(HttpServerError::InvalidConfig(
                "TLS credentials are not configured",
            ));
        };
        let Some(tls) = self.tls.as_ref() else {
            return Err(HttpServerError::InvalidConfig(
                "TLS runtime state is not configured",
            ));
        };
        let replacement = provider.load().map_err(HttpServerError::TlsReload)?;
        tls.store(Arc::new(replacement));
        Ok(())
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        let _ = self.force_stop();
    }
}

/// A TCP session on its worker: its serial and, once its session starts, its control.
pub(crate) struct SessionEntry<C = SessionControl> {
    pub(crate) id: u64,
    pub(crate) control: Option<C>,
}

/// A worker's TCP sessions, each under the key of the [`SessionSlot`] that its task owns.
pub(crate) type SessionSlots<C = SessionControl> = Rc<RefCell<Slab<SessionEntry<C>>>>;

/// A session's entry in its worker's [`SessionSlots`]. Dropping it removes the entry, so the
/// entry goes when the session's task returns, panics or is aborted.
pub(crate) struct SessionSlot<C = SessionControl> {
    slots: SessionSlots<C>,
    key: usize,
}

impl<C> SessionSlot<C> {
    pub(crate) fn insert(slots: &SessionSlots<C>, id: u64) -> Self {
        let key = slots
            .borrow_mut()
            .insert(SessionEntry { id, control: None });
        Self {
            slots: Rc::clone(slots),
            key,
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.slots.borrow()[self.key].id
    }

    pub(crate) fn set_control(&self, control: C) {
        self.slots.borrow_mut()[self.key].control = Some(control);
    }

    pub(crate) fn take_control(&self) -> Option<C> {
        self.slots.borrow_mut()[self.key].control.take()
    }
}

impl<C: Clone> SessionSlot<C> {
    pub(crate) fn control(&self) -> Option<C> {
        self.slots.borrow()[self.key].control.clone()
    }
}

impl<C> Drop for SessionSlot<C> {
    fn drop(&mut self) {
        let entry = self.slots.borrow_mut().try_remove(self.key);
        // The entry, with the session's control, drops after the borrow ends.
        drop(entry);
    }
}

/// The ids and controls of the started sessions in `slots`, in ascending id order.
pub(crate) fn sessions_by_id<C: Clone>(slots: &Slab<SessionEntry<C>>) -> Vec<(u64, C)> {
    let mut sessions: Vec<_> = slots
        .iter()
        .filter_map(|(_, entry)| Some((entry.id, entry.control.clone()?)))
        .collect();
    sessions.sort_unstable_by_key(|&(id, _)| id);
    sessions
}

async fn worker_loop(
    context: WorkerContext,
    mut receiver: mpsc::UnboundedReceiver<WorkerCommand>,
    mut accepted_receiver: mpsc::Receiver<PendingSocket>,
    accepted_senders: Vec<mpsc::Sender<PendingSocket>>,
    round_robin: Arc<AtomicUsize>,
    listeners: Vec<TcpListener>,
    #[cfg_attr(
        not(all(target_os = "linux", feature = "http3")),
        expect(unused_mut, reason = "only the QUIC listener is taken from the config")
    )]
    mut config: WorkerConfig,
    started: SyncSender<Result<(), String>>,
) {
    let app = match &config.app_factory {
        WorkerAppFactory::Handler(handler_factory) => {
            let user_handler = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                handler_factory(context.clone(), config.index)
            })) {
                Ok(handler) => handler,
                Err(_) => {
                    record_callback_failure(
                        &config.callback_failure,
                        config.index,
                        ServerCallbackStage::HandlerFactory,
                    );
                    let _ = started.send(Err("handler factory panicked".to_owned()));
                    context.handle().begin_shutdown();
                    return;
                }
            };
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                build_handler(user_handler, &config.filter_factories)
            })) {
                Ok(handler) => WorkerApp::Handler(handler),
                Err(_) => {
                    record_callback_failure(
                        &config.callback_failure,
                        config.index,
                        ServerCallbackStage::FilterConstruction,
                    );
                    let _ = started.send(Err("filter factory panicked".to_owned()));
                    context.handle().begin_shutdown();
                    return;
                }
            }
        }
        WorkerAppFactory::Owned(factory) => {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                factory(context.clone(), config.index)
            })) {
                Ok(Ok(factory)) => WorkerApp::Owned(factory),
                Ok(Err(error)) => {
                    let _ = started.send(Err(error.to_string()));
                    context.handle().begin_shutdown();
                    return;
                }
                Err(payload) => {
                    record_callback_failure(
                        &config.callback_failure,
                        config.index,
                        ServerCallbackStage::HandlerFactory,
                    );
                    discard_panicking_value(payload);
                    let _ = started.send(Err("owned application factory panicked".to_owned()));
                    context.handle().begin_shutdown();
                    return;
                }
            }
        }
    };
    if let Some(observer) = config.observer.as_ref() {
        invoke_callback(&config, ServerCallbackStage::ObserverStart, || {
            observer.on_thread_start(config.index);
        });
    }
    for factory in &config.filter_factories {
        invoke_callback(&config, ServerCallbackStage::FilterStart, || {
            factory.on_server_start(config.index);
        });
    }
    config.lifecycle_started.store(true, Ordering::Release);
    let env = Rc::new(WorkerEnv {
        context,
        index: config.index,
        app,
        acceptor: config.acceptor.clone(),
        draining: Arc::clone(&config.draining),
        callback_failure: Arc::clone(&config.callback_failure),
        lifecycle_observer: config.lifecycle_observer.clone(),
    });
    // Connection serial numbers, shared by the worker's TCP and QUIC connections.
    let next_session = Rc::new(Cell::new(1_u64));
    #[cfg(all(target_os = "linux", feature = "http3"))]
    let quic = match config.quic.take() {
        Some(quic) => match crate::quic::WorkerQuic::start(
            quic,
            crate::quic::WorkerQuicInputs {
                env: &env,
                serial: Rc::clone(&next_session),
            },
        ) {
            Ok(quic) => Some(quic),
            Err(error) => {
                let _ = started.send(Err(error));
                env.context.handle().begin_shutdown();
                return;
            }
        },
        None => None,
    };
    #[cfg(not(all(target_os = "linux", feature = "http3")))]
    let quic: Option<no_quic::WorkerQuic> = None;
    // True until every QUIC driver has ended.
    let mut quic_running = quic.is_some();
    #[cfg(test)]
    let mut admission_gate = config
        .admission_probe
        .as_ref()
        .and_then(|probe| probe.take_gate());
    #[cfg(test)]
    let mut dequeue_held = false;

    let (stop_accepting, accept_stop) = watch::channel(false);
    let mut listener_tasks = JoinSet::new();
    for listener in listeners {
        // SAFETY: `listener` owns its descriptor, and the `AsyncFd` owns `listener` and never
        // replaces it, so the descriptor stays open and the same until the `AsyncFd` drops.
        let registered = unsafe { AsyncFd::register_with_interest(listener, Interest::READABLE) };
        let listener = match registered {
            Ok(listener) => listener,
            Err(error) => {
                let _ = started.send(Err(error.to_string()));
                env.context.handle().begin_shutdown();
                return;
            }
        };
        let stop = AcceptStop {
            draining: Arc::clone(&env.draining),
            requested: accept_stop.clone(),
        };
        let nodelay = InheritedNodelay {
            inherited: None,
            #[cfg(test)]
            probe: env.acceptor.session.nodelay_probe.clone(),
        };
        let task = match config.accept_distribution {
            AcceptDistribution::Worker0 => listener_tasks.spawn_local(round_robin_accept_loop(
                listener,
                RoundRobinHandoff {
                    senders: accepted_senders.clone(),
                    next: Arc::clone(&round_robin),
                    counters: Arc::clone(&config.accept_counters),
                },
                nodelay,
                stop,
                #[cfg(test)]
                config.admission_probe.clone(),
                #[cfg(test)]
                config.index,
            )),
            AcceptDistribution::PerWorkerReusePort => {
                listener_tasks.spawn_local(per_worker_accept_loop(
                    listener,
                    accepted_senders[0].clone(),
                    Arc::clone(&config.accept_counters[config.index]),
                    nodelay,
                    stop,
                ))
            }
        };
        #[cfg(test)]
        if let Some(probe) = &config.admission_probe {
            probe.publish(AdmissionEvent::ListenerRegistered(AdmissionListenerKey {
                worker_index: config.index,
                task_id: task.id(),
            }));
        }
        drop(task);
    }
    let mut signal_tasks: JoinSet<()> = JoinSet::new();
    #[cfg(unix)]
    for signal in &config.shutdown_on_signals {
        let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::from_raw(*signal))
        else {
            continue;
        };
        let control = config.control.clone();
        signal_tasks.spawn_local(async move {
            signal.recv().await;
            control.drain();
        });
    }
    let _ = started.send(Ok(()));

    let worker_id = u32::try_from(config.index).unwrap_or(u32::MAX);
    let slots: SessionSlots = Rc::default();
    let mut sessions: JoinSet<()> = JoinSet::new();
    let mut drain_requested = false;
    let mut stop_acknowledgements = Vec::new();
    let per_worker_accept = config.accept_distribution == AcceptDistribution::PerWorkerReusePort;
    // Until the accepted-socket queue is closed and empty.
    let mut receiving = true;
    loop {
        tokio::select! {
            biased;
            command = receiver.recv() => {
                match command {
                    Some(WorkerCommand::Drain) => {
                        drain_requested = true;
                        if let Some(quic) = &quic {
                            quic.drain();
                        }
                        if per_worker_accept {
                            // Each listener task drops its listener, queues the socket it holds and
                            // exits; the queue is closed once they all have, and every socket in
                            // it becomes a draining session.
                            stop_accepting.send_replace(true);
                            if listener_tasks.is_empty() {
                                accepted_receiver.close();
                            }
                        } else {
                            listener_tasks.abort_all();
                        }
                        signal_tasks.abort_all();
                        let live = sessions_by_id(&slots.borrow());
                        for (_, control) in &live {
                            invoke_callback(&config, ServerCallbackStage::SessionDrain, || {
                                control.drain();
                            });
                        }
                    }
                    Some(WorkerCommand::ForceStop) => {
                        #[cfg(test)]
                        if let Some(probe) = &config.admission_probe {
                            probe.publish(AdmissionEvent::ForceObserved {
                                worker_index: config.index,
                                queued: accepted_receiver.len(),
                                capacity: accepted_receiver.capacity(),
                                max_capacity: accepted_receiver.max_capacity(),
                                held: dequeue_held && admission_gate.is_some(),
                                sessions: sessions.len(),
                                slots: slots.borrow().len(),
                            });
                        }
                        #[cfg(test)]
                        if let Some(probe) = &config.session_retirement_probe {
                            probe.confirm(sessions.is_empty() && slots.borrow().is_empty());
                        }
                        listener_tasks.abort_all();
                        signal_tasks.abort_all();
                        let live = sessions_by_id(&slots.borrow());
                        for (_, control) in &live {
                            invoke_callback(&config, ServerCallbackStage::SessionForceStop, || {
                                control.force_stop();
                            });
                        }
                        drop(live);
                        sessions.abort_all();
                        while sessions.join_next().await.is_some() {}
                        debug_assert!(slots.borrow().is_empty());
                        #[cfg(test)]
                        if let Some(probe) = &config.admission_probe {
                            observe_accept_reaps(&mut listener_tasks, probe, config.index).await;
                        }
                        while listener_tasks.join_next().await.is_some() {}
                        while signal_tasks.join_next().await.is_some() {}
                        // Closes the queued sockets, each counted in `closed_at_force_stop`.
                        accepted_receiver.close();
                        while let Ok(socket) = accepted_receiver.try_recv() {
                            drop(socket);
                        }
                        break;
                    }
                    Some(WorkerCommand::StopAccepting(acknowledgement)) => {
                        stop_accepting.send_replace(true);
                        stop_acknowledgements.push(acknowledgement);
                        if listener_tasks.is_empty() {
                            stop_acknowledgements.clear();
                        }
                    }
                    None => break,
                }
            }
            Some(_) = listener_tasks.join_next(), if !listener_tasks.is_empty() => {
                if listener_tasks.is_empty() {
                    stop_acknowledgements.clear();
                    if per_worker_accept && drain_requested {
                        accepted_receiver.close();
                    }
                }
            }
            accepted = async {
                #[cfg(test)]
                if let Some(hold) = &config.dequeue_hold_for_test {
                    hold.hold(config.index).await;
                }
                #[cfg(test)]
                if let Some(gate) = admission_gate.as_mut() {
                    if !dequeue_held {
                        dequeue_held = true;
                        if let Some(probe) = &config.admission_probe {
                            probe.publish(AdmissionEvent::DequeueHeld { worker_index: config.index });
                        }
                    }
                    let _ = gate.await;
                    if let Some(probe) = &config.admission_probe {
                        probe.confirm(false);
                    }
                    std::future::pending::<()>().await;
                }
                accepted_receiver.recv().await
            }, if receiving && (per_worker_accept || !drain_requested) => {
                if let Some(socket) = accepted {
                    let id = next_session.get();
                    next_session.set(id.wrapping_add(1));
                    #[cfg(test)]
                    if let Some(probe) = &config.session_retirement_probe {
                        let fresh = slots.borrow().iter().all(|(_, entry)| entry.id != id);
                        probe.confirm(id != 0 && fresh);
                    }
                    let slot = SessionSlot::insert(&slots, id);
                    let env = Rc::clone(&env);
                    #[cfg(test)]
                    let probe = config.session_retirement_probe.clone();
                    #[cfg(test)]
                    let gate = probe.as_ref().and_then(|probe| probe.take_gate(config.index, id));
                    let session = async move {
                        let (socket, peer, has_nodelay) = socket.into_session();
                        // Read from the slot, so the task does not hold a second copy.
                        let connection_id = ConnectionId {
                            worker: worker_id,
                            serial: slot.id(),
                        };
                        let lifecycle = ConnectionLifecycle::accepted(&env, connection_id);
                        #[cfg(test)]
                        let key = SessionRetirementKey {
                            worker_index: env.index,
                            session_id: connection_id.serial,
                            task_id: tokio::task::id(),
                        };
                        #[cfg(test)]
                        let mut run_returned = false;
                        // Boxed so that the accept's state, which is freed once it completes,
                        // does not size the task for the connection's whole life.
                        let result = match Box::pin(accept_session(
                            &env,
                            socket,
                            peer,
                            has_nodelay,
                            connection_id,
                        ))
                        .await
                        {
                            Ok(accepted) => {
                                #[cfg(test)]
                                if let Some(probe) = &probe {
                                    probe.publish(
                                        key,
                                        SessionRetirementRecord::TransportBound(accepted.retirement),
                                    );
                                }
                                let mut lifecycle = lifecycle.map(|lifecycle| {
                                    lifecycle.admitted(accepted.protocol, &accepted.control)
                                });
                                slot.set_control(accepted.control);
                                let notification = env.acceptor.connection_observer.as_ref().map_or(Ok(()), |observer| {
                                    invoke_accept_callback(
                                        &env.callback_failure,
                                        env.index,
                                        ServerCallbackStage::AcceptedConnectionObserver,
                                        || observer.on_registered(),
                                    )
                                });
                                if notification.is_err()
                                    && let Some(control) = slot.control()
                                {
                                    discard_panicking_value(invoke_accept_callback(
                                        &env.callback_failure,
                                        env.index,
                                        ServerCallbackStage::SessionForceStop,
                                        || control.force_stop(),
                                    ));
                                }
                                drop(env);
                                let result = match lifecycle.as_mut() {
                                    Some(lifecycle) => lifecycle.run(accepted.run).await,
                                    None => accepted.run.await,
                                };
                                slot.take_control();
                                #[cfg(test)]
                                {
                                    run_returned = true;
                                }
                                let result = if let Err(error) = notification {
                                    discard_panicking_value(result);
                                    Err(error)
                                } else {
                                    result
                                };
                                if let Some(lifecycle) = lifecycle {
                                    lifecycle.close(&result);
                                }
                                result
                            }
                            Err(failure) => {
                                if let Some(lifecycle) = lifecycle {
                                    lifecycle.close(&failure.outcome());
                                }
                                Err(failure.into_error())
                            }
                        };
                        #[cfg(test)]
                        if let Some(probe) = &probe
                            && probe.confirm(run_returned)
                        {
                            probe.run_returned(key, &result);
                            if let Some(gate) = gate {
                                // Boxed so that this wait does not size the task that
                                // `SESSION_TASK_SIZE` measures.
                                let release =
                                    Box::pin(tokio::time::timeout(gate.timeout, gate.release));
                                probe.confirm(matches!(release.await, Ok(Ok(()))));
                            }
                        }
                        drop(result);
                    };
                    #[cfg(test)]
                    SESSION_TASK_SIZE.store(std::mem::size_of_val(&session), Ordering::Relaxed);
                    let task = sessions.spawn_local(session);
                    #[cfg(test)]
                    if let Some(probe) = &config.admission_probe {
                        probe.session_registered();
                    }
                    #[cfg(test)]
                    if let Some(probe) = &config.session_retirement_probe {
                        probe.register(SessionRetirementKey {
                            worker_index: config.index,
                            session_id: id,
                            task_id: task.id(),
                        });
                    }
                    drop(task);
                    #[cfg(test)]
                    if let Some(hook) = &config.session_spawned_for_test {
                        hook();
                    }
                } else {
                    receiving = false;
                }
            }
            () = async {
                match &quic {
                    Some(quic) => quic.finished().await,
                    None => std::future::pending().await,
                }
            }, if quic_running => {
                quic_running = false;
            }
            completed = sessions.join_next_with_id(), if !sessions.is_empty() => {
                #[cfg(test)]
                if let Some(probe) = &config.session_retirement_probe
                    && let Some(completed) = &completed
                {
                    probe.reap(completed, &slots.borrow(), sessions.len());
                }
                drop(completed);
            }
        }
        if drain_requested
            && sessions.is_empty()
            && !quic_running
            && (!per_worker_accept || (listener_tasks.is_empty() && !receiving))
        {
            break;
        }
    }
    // A drained `Worker0`-mode worker stops dequeuing, so the sockets still queued are dropped. A
    // drained per-worker queue is already closed and empty here.
    accepted_receiver.close();
    while let Ok(socket) = accepted_receiver.try_recv() {
        socket.drop_handoff();
    }
    listener_tasks.abort_all();
    #[cfg(test)]
    if let Some(probe) = &config.admission_probe {
        observe_accept_reaps(&mut listener_tasks, probe, config.index).await;
    }
    while listener_tasks.join_next().await.is_some() {}
    stop_acknowledgements.clear();
    signal_tasks.abort_all();
    while signal_tasks.join_next().await.is_some() {}
    #[cfg(test)]
    if let Some(probe) = &config.session_retirement_probe {
        probe.confirm(sessions.is_empty() && slots.borrow().is_empty());
    }
    sessions.abort_all();
    while sessions.join_next().await.is_some() {}
    debug_assert!(slots.borrow().is_empty());
    if let Some(quic) = &quic {
        quic.abort();
        quic.finished().await;
    }
    if let WorkerApp::Owned(factory) = &env.app {
        await_worker_stopping(factory.as_ref(), &config).await;
    }
    env.context.handle().begin_shutdown();
}

#[cfg(not(all(target_os = "linux", feature = "http3")))]
mod no_quic {
    /// A worker's QUIC drivers in a build without HTTP/3: an empty type that cannot be constructed.
    pub(super) enum WorkerQuic {}

    impl WorkerQuic {
        pub(super) fn drain(&self) {
            match *self {}
        }

        pub(super) fn abort(&self) {
            match *self {}
        }

        pub(super) async fn finished(&self) {
            match *self {}
        }
    }
}

/// Runs the owned application's `worker_stopping` and waits for its future, or for the owner to
/// abandon graceful stop: an abandon that has fired before the first poll drops the future
/// unpolled, and the abandon is checked before each poll. The future is dropped on this thread.
/// A panic in the call, a poll or the drop is recorded as the worker's callback failure.
async fn await_worker_stopping(factory: &dyn OwnedConnectionFactory, config: &WorkerConfig) {
    let abandon = StopAbandon::new(config.control.abandon.subscribe());
    let mut stopping = None;
    invoke_callback(config, ServerCallbackStage::HandlerFactory, || {
        stopping = factory.worker_stopping(abandon.clone());
    });
    let Some(mut stopping) = stopping else {
        return;
    };
    if !abandon.is_abandoned() {
        let mut abandoned = std::pin::pin!(abandon.abandoned());
        std::future::poll_fn(|context| {
            if abandoned.as_mut().poll(context).is_ready() {
                return Poll::Ready(());
            }
            let mut poll = Poll::Ready(());
            invoke_callback(config, ServerCallbackStage::HandlerFactory, || {
                poll = stopping.as_mut().poll(context);
            });
            poll
        })
        .await;
    }
    invoke_callback(config, ServerCallbackStage::HandlerFactory, || {
        drop(stopping);
    });
}

/// Every worker's accepted-socket queue and counters, which worker 0 hands sockets to in turn.
struct RoundRobinHandoff {
    senders: Vec<mpsc::Sender<PendingSocket>>,
    next: Arc<AtomicUsize>,
    counters: Arc<[Arc<AcceptCounters>]>,
}

/// Tells an accept loop to stop accepting: a drain started, or a stop was requested.
struct AcceptStop {
    draining: Arc<AtomicBool>,
    requested: watch::Receiver<bool>,
}

impl AcceptStop {
    /// Returns the drain flag and a future that resolves once a stop is requested, or once the
    /// worker loop that requests it is gone.
    fn split(self) -> (Arc<AtomicBool>, impl Future<Output = ()>) {
        let Self {
            draining,
            mut requested,
        } = self;
        (draining, async move {
            let _ = requested.wait_for(|stop| *stop).await;
        })
    }
}

/// Accepts one connection on `listener` as a nonblocking, close-on-exec socket, with the address
/// of its peer. Each accept charges the task's coop budget, as Tokio's own accept does, so a full
/// backlog makes the accept loop yield to the worker's other tasks.
async fn accept(listener: &AsyncFd<TcpListener>) -> io::Result<(TcpStream, SocketAddr)> {
    loop {
        let mut ready = listener.readable().await?;
        let budget = std::future::poll_fn(tokio::task::coop::poll_proceed).await;
        if let Ok(accepted) = ready.try_io(|listener| accept_nonblocking(listener.get_ref())) {
            budget.made_progress();
            return accepted;
        }
    }
}

#[cfg(target_os = "linux")]
fn accept_nonblocking(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    // SAFETY: `listener` holds its descriptor open for this call. `try_init` passes `accept4` a
    // zeroed address buffer and its length, which `accept4` fills and updates. A descriptor that
    // `accept4` returns is new, so the `TcpStream` is its only owner.
    let (stream, peer) = unsafe {
        SockAddr::try_init(|address, length| {
            match libc::accept4(
                listener.as_raw_fd(),
                address.cast(),
                length,
                libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            ) {
                -1 => Err(io::Error::last_os_error()),
                descriptor => Ok(TcpStream::from_raw_fd(descriptor)),
            }
        })
    }?;
    let peer = peer.as_socket().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "the accepted peer address is not an IP address",
        )
    })?;
    Ok((stream, peer))
}

#[cfg(not(target_os = "linux"))]
fn accept_nonblocking(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    let (stream, peer) = listener.accept()?;
    stream.set_nonblocking(true)?;
    Ok((stream, peer))
}

/// Sets `TCP_NODELAY` on a listening socket. Linux copies it into each connection that the
/// listener creates. When the listener's first accepted socket lacks it, it is set on each socket
/// that the listener accepts.
fn set_listener_nodelay(socket: &Socket) {
    let _ = socket.set_tcp_nodelay(true);
}

/// Whether the sockets that one listener accepts inherit its `TCP_NODELAY`. The first accepted
/// socket is read, since a prebound listener can hold connections from before it had the option,
/// and the rest are taken to match it.
struct InheritedNodelay {
    inherited: Option<bool>,
    #[cfg(test)]
    probe: Option<Arc<crate::acceptor::NodelayProbe>>,
}

impl InheritedNodelay {
    /// Returns whether `stream`, which this listener accepted, already has `TCP_NODELAY`.
    fn has_nodelay(&mut self, stream: &TcpStream) -> bool {
        *self.inherited.get_or_insert_with(|| {
            #[cfg(test)]
            if let Some(probe) = &self.probe {
                probe.reads.fetch_add(1, Ordering::Relaxed);
            }
            stream.nodelay().unwrap_or(false)
        })
    }
}

/// Accepts on worker 0's `listener` and hands each socket to the next worker in turn. When that
/// worker's queue is full or closed, it tries each following worker's queue, advancing the turn
/// once per try as folly's `AsyncServerSocket::dispatchSocket` does, and drops the socket, which
/// closes it, once every queue has refused it.
async fn round_robin_accept_loop(
    listener: AsyncFd<TcpListener>,
    handoff: RoundRobinHandoff,
    mut nodelay: InheritedNodelay,
    stop: AcceptStop,
    #[cfg(test)] admission_probe: Option<Arc<AdmissionProbe>>,
    #[cfg(test)] worker_index: usize,
) {
    let (draining, requested) = stop.split();
    tokio::pin!(requested);
    while !draining.load(Ordering::Acquire) {
        let accepted = tokio::select! {
            biased;
            () = &mut requested => break,
            accepted = accept(&listener) => accepted,
        };
        match accepted {
            Ok((stream, peer)) => {
                let worker_accepted = &handoff.senders;
                let mut index =
                    handoff.next.fetch_add(1, Ordering::Relaxed) % worker_accepted.len();
                let has_nodelay = nodelay.has_nodelay(&stream);
                let mut socket =
                    PendingSocket::accepted(stream, peer, has_nodelay, &handoff.counters[index]);
                #[cfg(test)]
                let local = socket.stream().local_addr().ok();
                let mut untried = worker_accepted.len();
                loop {
                    let sent = worker_accepted[index].try_send(socket);
                    #[cfg(test)]
                    if let Some(probe) = &admission_probe {
                        probe.publish(AdmissionEvent::Socket {
                            key: AdmissionListenerKey {
                                worker_index,
                                task_id: tokio::task::id(),
                            },
                            socket: AdmissionSocket {
                                worker_index: index,
                                local,
                                peer,
                                capacity: worker_accepted[index].capacity(),
                                max_capacity: worker_accepted[index].max_capacity(),
                            },
                            attempt: match &sent {
                                Ok(()) => AdmissionAttempt::Enqueued,
                                Err(mpsc::error::TrySendError::Full(_)) => AdmissionAttempt::Full,
                                Err(mpsc::error::TrySendError::Closed(_)) => {
                                    AdmissionAttempt::Closed
                                }
                            },
                        });
                    }
                    socket = match sent {
                        Ok(()) => break,
                        Err(error) => error.into_inner(),
                    };
                    untried -= 1;
                    if untried == 0 {
                        socket.drop_handoff();
                        break;
                    }
                    index = handoff.next.fetch_add(1, Ordering::Relaxed) % worker_accepted.len();
                    socket.retarget(&handoff.counters[index]);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                tokio::task::yield_now().await;
            }
            Err(error) => match accept_retry_delay(&error) {
                Some(delay) => tokio::select! {
                    biased;
                    () = &mut requested => break,
                    () = tokio::time::sleep(delay) => {}
                },
                None => tokio::task::yield_now().await,
            },
        }
    }
}

/// Accepts on one of this worker's own `listener`s and queues each socket for this worker's
/// session loop. A full queue pauses the accepts, which leaves new connections in the kernel
/// backlog.
async fn per_worker_accept_loop(
    listener: AsyncFd<TcpListener>,
    queue: mpsc::Sender<PendingSocket>,
    counters: Arc<AcceptCounters>,
    mut nodelay: InheritedNodelay,
    stop: AcceptStop,
) {
    let (draining, requested) = stop.split();
    tokio::pin!(requested);
    while !draining.load(Ordering::Acquire) {
        let accepted = tokio::select! {
            biased;
            () = &mut requested => break,
            accepted = accept(&listener) => accepted,
        };
        match accepted {
            Ok((stream, peer)) => {
                let has_nodelay = nodelay.has_nodelay(&stream);
                let send = queue.send(PendingSocket::accepted(
                    stream,
                    peer,
                    has_nodelay,
                    &counters,
                ));
                tokio::pin!(send);
                let sent = tokio::select! {
                    biased;
                    sent = &mut send => sent,
                    () = &mut requested => {
                        // Closes the listener at once. The session loop keeps dequeuing until
                        // this task exits, so the send still completes.
                        drop(listener);
                        let _ = send.await;
                        return;
                    }
                };
                if sent.is_err() {
                    break;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                tokio::task::yield_now().await;
            }
            Err(error) => match accept_retry_delay(&error) {
                Some(delay) => tokio::select! {
                    biased;
                    () = &mut requested => break,
                    () = tokio::time::sleep(delay) => {}
                },
                None => tokio::task::yield_now().await,
            },
        }
    }
}

/// Returns how long the acceptor waits before accepting again after `error`,
/// or `None` to retry immediately.
///
/// accept(2) reports some errors of a single pending connection (the peer
/// aborted, a firewall refused it, a network error was already pending), and
/// the listener stays healthy. Any other error, such as descriptor exhaustion
/// (`EMFILE`, `ENFILE`) or memory pressure, persists until something else
/// changes, so the acceptor pauses instead of spinning on it.
pub(crate) fn accept_retry_delay(error: &io::Error) -> Option<Duration> {
    let per_connection = match error.raw_os_error() {
        Some(
            libc::ECONNABORTED
            | libc::EINTR
            | libc::EPERM
            | libc::EPROTO
            | libc::ENOPROTOOPT
            | libc::ENETDOWN
            | libc::ENETUNREACH
            | libc::EHOSTDOWN
            | libc::EHOSTUNREACH
            | libc::EOPNOTSUPP,
        ) => true,
        #[cfg(target_os = "linux")]
        Some(libc::ENONET) => true,
        _ => false,
    };
    (!per_connection).then_some(ACCEPT_ERROR_BACKOFF)
}

/// Rejects a configuration that `HttpServer::start_owned` does not support: an owned
/// application serves both protocols on the owned drivers, and the classic per-session hooks
/// apply only to the built-in sessions around a handler.
fn check_owned_application(config: &ServerConfig) -> Result<(), &'static str> {
    if !config.session.owned_http1 {
        return Err("start_owned requires owned_http1");
    }
    if !config.session.owned_http2 {
        return Err("start_owned requires owned_http2");
    }
    if !config.filter_factories.is_empty() {
        return Err("start_owned does not support filter_factories");
    }
    if config.session.stats_factory.is_some() {
        return Err("start_owned does not support stats_factory");
    }
    if config.session.lifecycle_observer_factory.is_some() {
        return Err("start_owned does not support lifecycle_observer_factory");
    }
    Ok(())
}

fn build_handler(
    user_handler: HttpHandlerRef,
    filter_factories: &[Arc<dyn ServerFilterFactory>],
) -> HttpHandlerRef {
    if filter_factories.is_empty() {
        return user_handler;
    }
    let mut filters = HttpFilterFactoryHandler::new();
    for factory in filter_factories {
        filters.add_filter_factory(Some(factory.make_filter_factory()));
    }
    let chain = Rc::new(filters.into_chain_handler());
    chain.set_next_handler(Some(user_handler));
    chain as HttpHandlerRef
}

fn notify_worker_stop(
    worker_index: usize,
    observer: Option<Arc<dyn ServerObserver>>,
    filter_factories: Vec<Arc<dyn ServerFilterFactory>>,
    callback_failure: &Arc<Mutex<Option<CallbackFailure>>>,
) {
    if let Some(observer) = observer {
        invoke_lifecycle_callback(
            callback_failure,
            worker_index,
            ServerCallbackStage::ObserverStop,
            || {
                observer.on_thread_stop(worker_index);
            },
        );
        discard_panicking_value(observer);
    }
    for factory in filter_factories {
        invoke_lifecycle_callback(
            callback_failure,
            worker_index,
            ServerCallbackStage::FilterStop,
            || {
                factory.on_server_stop(worker_index);
            },
        );
        discard_panicking_value(factory);
    }
}

fn invoke_lifecycle_callback(
    callback_failure: &Arc<Mutex<Option<CallbackFailure>>>,
    worker_index: usize,
    stage: ServerCallbackStage,
    callback: impl FnOnce(),
) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(callback)) {
        record_callback_failure(callback_failure, worker_index, stage);
        discard_panicking_value(payload);
    }
}

pub(crate) fn discard_panicking_value<T>(value: T) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(value)));
}

fn invoke_callback(config: &WorkerConfig, stage: ServerCallbackStage, callback: impl FnOnce()) {
    invoke_lifecycle_callback(&config.callback_failure, config.index, stage, callback);
}

pub(crate) fn record_callback_failure(
    callback_failure: &Arc<Mutex<Option<CallbackFailure>>>,
    worker_index: usize,
    stage: ServerCallbackStage,
) {
    let mut failure = callback_failure
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    failure.get_or_insert(CallbackFailure {
        worker_index,
        stage,
    });
}

fn bind_listeners(config: &ServerSocketConfig) -> Result<Vec<TcpListener>, io::Error> {
    if config.bind_addresses.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "server has no bind addresses",
        ));
    }
    config
        .bind_addresses
        .iter()
        .copied()
        .map(|address| bind_listener(address, config))
        .collect()
}

/// Binds every worker's listeners for per-worker accept. Worker 0 binds first, and the other
/// workers bind the addresses it was assigned, so a port 0 resolves to one shared port.
fn bind_per_worker_listeners(
    config: &ServerSocketConfig,
    workers: usize,
) -> Result<Vec<Vec<TcpListener>>, io::Error> {
    let first = bind_listeners(config)?;
    let assigned = first
        .iter()
        .map(TcpListener::local_addr)
        .collect::<Result<Vec<_>, _>>()?;
    std::iter::once(Ok(first))
        .chain((1..workers).map(|_| {
            assigned
                .iter()
                .map(|&address| bind_listener(address, config))
                .collect()
        }))
        .collect()
}

fn bind_listener(
    address: SocketAddr,
    config: &ServerSocketConfig,
) -> Result<TcpListener, io::Error> {
    let domain = if address.is_ipv4() {
        Domain::IPV4
    } else {
        Domain::IPV6
    };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    if config.reuse_port {
        set_reuse_port(&socket)?;
    }
    if let Some(max_segment) = config.tcp_max_segment {
        set_tcp_max_segment(&socket, max_segment)?;
    }
    set_listener_nodelay(&socket);
    if config.use_zero_copy {
        enable_zero_copy_best_effort(&socket);
    }
    socket.bind(&SockAddr::from(address))?;
    socket.listen(config.backlog)?;
    let listener: TcpListener = socket.into();
    Ok(listener)
}

#[cfg(target_os = "linux")]
fn enable_zero_copy_best_effort(socket: &impl AsRawFd) {
    let value: libc::c_int = 1;
    // SAFETY: `socket` owns a valid fd for this call, and `value` is an initialized
    // `c_int` whose pointer and reported length match.
    unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_ZEROCOPY,
            (&raw const value).cast(),
            std::mem::size_of_val(&value) as libc::socklen_t,
        );
    }
}

#[cfg(not(target_os = "linux"))]
fn enable_zero_copy_best_effort<T>(_socket: &T) {}

#[cfg(unix)]
fn set_socket_option(
    socket: &Socket,
    level: libc::c_int,
    option: libc::c_int,
    value: libc::c_int,
) -> Result<(), io::Error> {
    use std::os::fd::AsRawFd;

    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            option,
            (&raw const value).cast(),
            std::mem::size_of_val(&value) as libc::socklen_t,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(unix)]
fn set_reuse_port(socket: &Socket) -> Result<(), io::Error> {
    set_socket_option(socket, libc::SOL_SOCKET, libc::SO_REUSEPORT, 1)
}

#[cfg(not(unix))]
fn set_reuse_port(_socket: &Socket) -> Result<(), io::Error> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "SO_REUSEPORT is unavailable on this platform",
    ))
}

#[cfg(unix)]
fn set_tcp_max_segment(socket: &Socket, maximum: u32) -> Result<(), io::Error> {
    let maximum = libc::c_int::try_from(maximum)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "TCP_MAXSEG exceeds c_int"))?;
    set_socket_option(socket, libc::IPPROTO_TCP, libc::TCP_MAXSEG, maximum)
}

#[cfg(not(unix))]
fn set_tcp_max_segment(_socket: &Socket, _maximum: u32) -> Result<(), io::Error> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "TCP_MAXSEG is unavailable on this platform",
    ))
}

#[cfg(unix)]
fn read_tcp_max_segment(listener: &TcpListener) -> Option<u32> {
    use std::os::fd::AsRawFd;

    let mut value: libc::c_int = 0;
    let mut length = std::mem::size_of_val(&value) as libc::socklen_t;
    let result = unsafe {
        libc::getsockopt(
            listener.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_MAXSEG,
            (&raw mut value).cast(),
            &raw mut length,
        )
    };
    (result == 0 && value >= 0).then_some(value as u32)
}

#[cfg(not(unix))]
fn read_tcp_max_segment(_listener: &TcpListener) -> Option<u32> {
    None
}
use arc_swap::ArcSwap;
