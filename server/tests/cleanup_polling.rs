/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpStream;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::task::Poll;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use roxygen_core::buf_queue::BufQueue;
use roxygen_core::connection::TransportEndpoint;
use roxygen_core::connection::TransportSecurity;
use roxygen_core::fixed_source::HttpFixedSource;
use roxygen_core::handler::HandlerSessionContext;
use roxygen_core::handler::HttpHandler;
use roxygen_core::handler::HttpHandlerRef;
use roxygen_core::handler::LocalHandlerFuture;
use roxygen_core::http::CodecProtocol;
use roxygen_core::message::SocketAddress;
use roxygen_core::source::HttpSource;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::tokio_host::ManagedWorker;
use roxygen_runtime::worker::WorkerHandle;
use roxygen_transport::byte_stream::ByteStreamLimits;
use roxygen_transport::established::EstablishedIo;
use roxygen_transport::established::adopt_local;
use roxygen_transport::tls::TlsServerOptions;
use roxygen_transport::tls::TlsTransport;
use roxygen_transport::tls::builtin_crypto_provider;
use rustls::ClientConfig;
use rustls::ClientConnection;
use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::ServerName;

use crate::ConnectionId;
use crate::ConnectionLifecycleObserver;
use crate::ConnectionOutcome;
use crate::acceptor::ServerSessionConfig;
use crate::connection::ServeTransportOptions;
use crate::connection::serve_transport;
use crate::scoped_server::ScopedHttpServer;
use crate::server::HandlerFactory;
use crate::server::HttpServerState;
use crate::server::ServerConfig;
use crate::server::ServerObserver;
use crate::server::WorkerPollStats;

const TIMEOUT: Duration = Duration::from_secs(10);

/// Reads each request to its end and responds with `200 OK`.
struct OkHandler;

impl HttpHandler for OkHandler {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        mut request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        Box::pin(async move {
            let head = request.read_header_event().await?;
            if !head.eom() {
                loop {
                    let body = request.read_body_event(u32::MAX).await?;
                    if body.eom() {
                        break;
                    }
                }
            }
            let body = BufQueue::from_bytes(Bytes::from_static(b"OK"), 2)
                .expect("fixed response body is bounded");
            Ok(HttpSourceHolder::new(Box::new(
                HttpFixedSource::make_fixed_response(200, Some(body))
                    .expect("status and body are valid"),
            )))
        })
    }
}

fn ok_factory() -> HandlerFactory {
    Arc::new(|_| Rc::new(OkHandler) as HttpHandlerRef)
}

/// [`OkHandler`], counting the requests each worker serves.
struct CountingOkHandler {
    requests: Arc<[AtomicUsize; 2]>,
    worker: usize,
}

impl HttpHandler for CountingOkHandler {
    fn handle_request(
        &self,
        context: HandlerSessionContext,
        request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        self.requests[self.worker].fetch_add(1, Ordering::AcqRel);
        OkHandler.handle_request(context, request)
    }
}

fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&address, TIMEOUT).expect("client connects");
    stream
        .set_read_timeout(Some(TIMEOUT))
        .expect("read timeout");
    stream
        .set_write_timeout(Some(TIMEOUT))
        .expect("write timeout");
    stream
}

/// Waits until `condition` holds, as counters published at the end of each
/// driver poll eventually do.
fn eventually(what: &str, condition: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + TIMEOUT;
    while !condition() {
        assert!(std::time::Instant::now() < deadline, "{what}");
        thread::sleep(Duration::from_millis(1));
    }
}

fn closing_request(address: SocketAddr) {
    closing_request_to(address, "/");
}

fn closing_request_to(address: SocketAddr, target: &str) {
    let mut stream = connect(address);
    stream
        .write_all(
            format!("GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .expect("request written");
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .expect("response read to EOF");
    assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert!(response.ends_with(b"\r\n\r\nOK"));
}

#[test]
fn worker_poll_stats_cover_each_worker_and_outlive_the_workers() {
    let config = ServerConfig {
        num_io_threads: 2,
        ..ServerConfig::default()
    };
    let requests = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let factory: HandlerFactory = {
        let requests = Arc::clone(&requests);
        Arc::new(move |worker| {
            Rc::new(CountingOkHandler {
                requests: Arc::clone(&requests),
                worker,
            }) as HttpHandlerRef
        })
    };
    let server = ScopedHttpServer::start(config, factory, None).expect("server starts");
    let control = server.control();
    let started = server.worker_poll_stats();
    assert_eq!(started.len(), 2);
    for stats in &started {
        assert!(stats.driver_polls > 0, "{stats:?}");
    }
    // A driver poll publishes its other counts when it returns.
    eventually("the worker loop is a command", || {
        server
            .worker_poll_stats()
            .iter()
            .all(|stats| stats.command_polls > 0)
    });

    let baseline = server.worker_poll_stats();
    let address = server.address().expect("one listener");
    for _ in 0..4 {
        closing_request(address);
    }
    assert!(
        requests
            .iter()
            .all(|count| count.load(Ordering::Acquire) > 0),
        "each worker served a request: {:?}",
        requests
            .iter()
            .map(|count| count.load(Ordering::Acquire))
            .collect::<Vec<_>>()
    );
    eventually("each worker polled commands for its sessions", || {
        server
            .worker_poll_stats()
            .iter()
            .zip(&baseline)
            .all(|(served, before)| served.since(before).command_polls > 0)
    });

    assert!(server.drain());
    assert!(server.wait_for_stop().expect("workers join"));
    assert_eq!(server.state(), HttpServerState::Stopped);
    let stopped = server.worker_poll_stats();
    assert_eq!(stopped.len(), 2, "stats outlive the joined workers");
    assert_eq!(control.worker_poll_stats(), stopped);
    for stats in &stopped {
        assert_eq!(
            (stats.cleanups_registered, stats.cleanups_active),
            (0, 0),
            "{stats:?}"
        );
    }
    let mut total = WorkerPollStats::default();
    stopped.iter().for_each(|stats| total.merge(stats));
    assert_eq!(
        total.driver_polls,
        stopped[0].driver_polls + stopped[1].driver_polls
    );
    assert_eq!(server.worker_poll_stats(), stopped);
}

fn socket_address(address: SocketAddr) -> SocketAddress {
    SocketAddress::new(address.ip().to_string(), address.port())
}

/// Reads one `Content-Length` framed response.
fn read_framed_response(stream: &mut TcpStream) -> Vec<u8> {
    let mut response = Vec::new();
    let mut chunk = [0_u8; 4096];
    loop {
        if let Some(end) = response.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = std::str::from_utf8(&response[..end]).expect("ASCII response head");
            let length = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
            if response.len() >= end + 4 + length {
                return response;
            }
        }
        let count = stream.read(&mut chunk).expect("response bytes");
        assert_ne!(count, 0, "the response completes before EOF");
        response.extend_from_slice(&chunk[..count]);
    }
}

fn keep_alive_request(stream: &mut TcpStream) {
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .expect("request written");
    let response = read_framed_response(stream);
    assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert!(response.ends_with(b"\r\n\r\nOK"));
}

fn read_to_eof(stream: &mut TcpStream) -> Vec<u8> {
    let mut rest = Vec::new();
    stream
        .read_to_end(&mut rest)
        .expect("the server closes the connection");
    rest
}

/// The roles of the sessions that one worker serves concurrently.
const KEEP_ALIVE: usize = 0;
const IDLE: std::ops::RangeInclusive<usize> = 1..=8;
const TIMED_OUT: usize = 9;
const ABORTED: usize = 10;
const SESSIONS: usize = ABORTED + 1;

/// Many sessions on one worker, whose cleanups wake each other only
/// through their own wakers: keep-alive exchanges before and after sibling
/// sessions end, an idle timeout, a peer abort mid-request, and a drain.
#[test]
fn woken_worker_serves_keep_alive_timed_out_aborted_and_drained_sessions() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener binds");
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    let address = listener.local_addr().expect("listener address");
    let worker = ManagedWorker::new(4).expect("worker starts");
    let handle = worker.handle();
    let (drain_tx, drain_rx) = tokio::sync::oneshot::channel::<()>();
    let served = handle
        .call_local(move |context| async move {
            let listener = tokio::net::TcpListener::from_std(listener).expect("worker reactor");
            let mut connections = Vec::new();
            for index in 0..SESSIONS {
                let (io, remote) = listener.accept().await.expect("worker accepts");
                let transport = adopt_local(
                    &context,
                    EstablishedIo::new(
                        io,
                        TransportEndpoint::Socket(socket_address(address)),
                        TransportEndpoint::Socket(socket_address(remote)),
                        None,
                    ),
                    ByteStreamLimits::new(4096, 4096, 8).expect("bounded transport"),
                )
                .expect("accepted I/O adopted");
                let mut options =
                    ServeTransportOptions::new(CodecProtocol::Http11, TransportSecurity::Plaintext);
                if index == TIMED_OUT {
                    options.session.connection_idle_timeout = Duration::from_millis(200);
                }
                connections.push(
                    serve_transport(&context, transport, Rc::new(OkHandler), options)
                        .expect("session attached"),
                );
            }
            let _ = drain_rx.await;
            for connection in &connections {
                let _ = connection.initiate_drain();
            }
            let mut closed = Vec::new();
            for connection in &connections {
                closed.push(connection.wait_closed().await.is_ok());
            }
            closed
        })
        .expect("server command admitted");

    let mut streams: Vec<_> = (0..TIMED_OUT)
        .map(|index| {
            let mut stream = connect(address);
            keep_alive_request(&mut stream);
            if index == KEEP_ALIVE {
                keep_alive_request(&mut stream);
                keep_alive_request(&mut stream);
            }
            stream
        })
        .collect();
    let mut timed_out = connect(address);
    keep_alive_request(&mut timed_out);
    assert!(
        read_to_eof(&mut timed_out).is_empty(),
        "the idle timeout closes its session"
    );
    let mut aborted = connect(address);
    aborted
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n")
        .expect("partial request written");
    drop(aborted);

    keep_alive_request(&mut streams[KEEP_ALIVE]);
    for index in IDLE.step_by(3) {
        keep_alive_request(&mut streams[index]);
    }
    drain_tx
        .send(())
        .expect("server command waits for the drain");
    for (index, stream) in streams.iter_mut().enumerate() {
        assert!(
            read_to_eof(stream).is_empty(),
            "the drain closes idle session {index}"
        );
    }
    let closed = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime")
        .block_on(async { tokio::time::timeout(TIMEOUT, served).await })
        .expect("every session closes")
        .expect("server command completes");
    assert_eq!(closed.len(), SESSIONS);
    assert!(
        closed[..=TIMED_OUT].iter().all(|closed| *closed),
        "{closed:?}"
    );
    worker.shutdown().expect("worker shuts down");
    let stats = handle.poll_stats();
    assert_eq!(
        (stats.cleanups_registered, stats.cleanups_active),
        (0, 0),
        "{stats:?}"
    );
    assert!(stats.ready_entries > 0, "{stats:?}");
}

/// Starts a one-worker server whose sessions keep idle connections open for
/// the whole test.
fn start_one_worker() -> ScopedHttpServer {
    let config = ServerConfig {
        session: ServerSessionConfig {
            stream_read_timeout: Duration::from_secs(60),
            connection_idle_timeout: Duration::from_secs(60),
            ..ServerSessionConfig::default()
        },
        ..ServerConfig::default()
    };
    ScopedHttpServer::start(config, ok_factory(), None).expect("server starts")
}

/// Opens `idle` keep-alive connections that each finish one exchange, then
/// runs `requests` exchanges on one more connection, and returns what the
/// worker counted during those exchanges.
fn active_exchanges_beside_idle_connections(idle: usize, requests: usize) -> WorkerPollStats {
    let server = start_one_worker();
    let address = server.address().expect("one listener");
    let _idle: Vec<_> = (0..idle)
        .map(|_| {
            let mut stream = connect(address);
            keep_alive_request(&mut stream);
            stream
        })
        .collect();
    let mut active = connect(address);
    keep_alive_request(&mut active);
    let before = server.worker_poll_stats()[0];
    for _ in 0..requests {
        keep_alive_request(&mut active);
    }
    let after = server.worker_poll_stats()[0];
    assert!(
        after.cleanups_registered > idle as u64 && after.cleanups_active == 0,
        "every connection registered a cleanup that stays dormant while it runs: {after:?}"
    );
    after.since(&before)
}

#[test]
fn woken_exchanges_do_not_poll_idle_connections() {
    const IDLE: usize = 64;
    const REQUESTS: u64 = 20;
    let woken = active_exchanges_beside_idle_connections(IDLE, REQUESTS as usize);
    assert_eq!(
        woken.cleanup_polls, 0,
        "exchanges poll no cleanup, however many connections idle: {woken:?}"
    );
    let few_idle = active_exchanges_beside_idle_connections(2, REQUESTS as usize);
    assert_eq!(few_idle.cleanup_polls, 0, "{few_idle:?}");
}

/// Reports the id of each connection that closes.
struct ClosedConnections(mpsc::Sender<ConnectionId>);

impl ConnectionLifecycleObserver for ClosedConnections {
    fn on_socket_closed(&self, id: ConnectionId, _outcome: &ConnectionOutcome<'_>) {
        let _ = self.0.send(id);
    }
}

/// Starts a one-worker owned HTTP/1.1 server whose lifecycle observer reports each closed
/// connection on the returned receiver.
fn owned_http1_server(factory: HandlerFactory) -> (ScopedHttpServer, mpsc::Receiver<ConnectionId>) {
    let (closed_tx, closed_rx) = mpsc::channel();
    let config = ServerConfig {
        session: ServerSessionConfig {
            stream_read_timeout: Duration::ZERO,
            connection_idle_timeout: Duration::ZERO,
            write_timeout: Duration::ZERO,
            ..ServerSessionConfig::default()
        },
        lifecycle_observer: Some(Arc::new(ClosedConnections(closed_tx))),
        ..ServerConfig::default()
    };
    let server = ScopedHttpServer::start(config, factory, None).expect("server starts");
    (server, closed_rx)
}

/// An owned connection whose contexts are all released when its run ends is finalized in the
/// run's last poll, without activating its worker cleanup. The server resets this connection
/// after its error response, so a transport close drain does not poll a cleanup either.
#[test]
fn owned_close_without_held_contexts_polls_no_cleanup() {
    let (server, closed) = owned_http1_server(ok_factory());
    let mut stream = connect(server.address().expect("one listener"));
    stream
        .write_all(b"NOT HTTP\r\n\r\n")
        .expect("request written");
    let mut response = Vec::new();
    let _ = stream.read_to_end(&mut response);
    assert!(response.starts_with(b"HTTP/1.1 400 "), "{response:?}");
    closed.recv_timeout(TIMEOUT).expect("the connection closes");

    let stats = server.worker_poll_stats()[0];
    assert_eq!(
        (stats.cleanup_polls, stats.ready_entries),
        (0, 0),
        "{stats:?}"
    );
    assert_eq!(
        (stats.cleanups_registered, stats.cleanups_active),
        (0, 0),
        "{stats:?}"
    );
}

/// Keeps the context of a `/hold` request until the next request, as an application that keeps
/// a request's context past its connection does.
struct HoldingHandler {
    held: Rc<RefCell<Option<HandlerSessionContext>>>,
}

impl HttpHandler for HoldingHandler {
    fn handle_request(
        &self,
        context: HandlerSessionContext,
        mut request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        let held = Rc::clone(&self.held);
        Box::pin(async move {
            let head = request.read_header_event().await?;
            let hold = head.headers().request_url() == Some(b"/hold".as_slice());
            drop(held.replace(hold.then_some(context)));
            let body = BufQueue::from_bytes(Bytes::from_static(b"OK"), 2)
                .expect("fixed response body is bounded");
            Ok(HttpSourceHolder::new(Box::new(
                HttpFixedSource::make_fixed_response(200, Some(body))
                    .expect("status and body are valid"),
            )))
        })
    }
}

/// A context that a handler keeps after its connection's run ends still delays that
/// connection's finalization, and so its close, until the handler releases it.
#[test]
fn held_handler_context_still_delays_finalization() {
    let factory: HandlerFactory = Arc::new(|_| {
        Rc::new(HoldingHandler {
            held: Rc::default(),
        }) as HttpHandlerRef
    });
    let (server, closed) = owned_http1_server(factory);
    let address = server.address().expect("one listener");
    closing_request_to(address, "/hold");
    assert_eq!(
        closed.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout),
        "the held context delays the close"
    );
    eventually("only the held connection's cleanup stays active", || {
        server.worker_poll_stats()[0].cleanups_active == 1
    });

    closing_request(address);
    let first = closed.recv_timeout(TIMEOUT).expect("a connection closes");
    let second = closed
        .recv_timeout(TIMEOUT)
        .expect("both connections close");
    assert_ne!(first, second);
    eventually("every cleanup finishes", || {
        let stats = server.worker_poll_stats()[0];
        (stats.cleanups_registered, stats.cleanups_active) == (0, 0)
    });
}

struct DropOrderHandler {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Drop for DropOrderHandler {
    fn drop(&mut self) {
        self.events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push("handler-drop");
    }
}

impl HttpHandler for DropOrderHandler {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        _request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        unreachable!("the stop-order oracle does not issue a request")
    }
}

struct StopOrderObserver {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl ServerObserver for StopOrderObserver {
    fn on_thread_stop(&self, _worker_index: usize) {
        self.events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push("observer-stop");
    }
}

#[test]
fn woken_worker_resources_drop_before_thread_stop_callback() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory: HandlerFactory = Arc::new({
        let events = Arc::clone(&events);
        move |_| {
            Rc::new(DropOrderHandler {
                events: Arc::clone(&events),
            }) as HttpHandlerRef
        }
    });
    let config = ServerConfig::default();
    let server = ScopedHttpServer::start(
        config,
        factory,
        Some(Arc::new(StopOrderObserver {
            events: Arc::clone(&events),
        })),
    )
    .expect("server starts");
    server.force_stop().expect("server stops");
    assert_eq!(
        *events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        ["handler-drop", "observer-stop"]
    );
}

/// Responds to `/gated` only once released, and to every other request
/// immediately.
struct GatedHandler {
    started: mpsc::SyncSender<()>,
    release: Arc<tokio::sync::Notify>,
}

impl HttpHandler for GatedHandler {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        mut request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        let started = self.started.clone();
        let release = Arc::clone(&self.release);
        Box::pin(async move {
            let head = request.read_header_event().await?;
            if head.headers().request_url() == Some(b"/gated".as_slice()) {
                let _ = started.send(());
                release.notified().await;
            }
            let body = BufQueue::from_bytes(Bytes::from_static(b"OK"), 2)
                .expect("fixed response body is bounded");
            Ok(HttpSourceHolder::new(Box::new(
                HttpFixedSource::make_fixed_response(200, Some(body))
                    .expect("status and body are valid"),
            )))
        })
    }
}

/// A server with one idle keep-alive connection, its first response
/// read, and one connection whose `/gated` request is in its handler. Each
/// client thread returns what it reads until the server closes it.
struct IdleAndInflight {
    server: ScopedHttpServer,
    release: Arc<tokio::sync::Notify>,
    idle: thread::JoinHandle<std::io::Result<Vec<u8>>>,
    inflight: thread::JoinHandle<std::io::Result<Vec<u8>>>,
}

fn woken_server_with_idle_and_inflight() -> IdleAndInflight {
    let (started_tx, started_rx) = mpsc::sync_channel(1);
    let release = Arc::new(tokio::sync::Notify::new());
    let factory: HandlerFactory = Arc::new({
        let release = Arc::clone(&release);
        move |_| {
            Rc::new(GatedHandler {
                started: started_tx.clone(),
                release: Arc::clone(&release),
            }) as HttpHandlerRef
        }
    });
    let config = ServerConfig {
        session: ServerSessionConfig {
            stream_read_timeout: Duration::ZERO,
            connection_idle_timeout: Duration::ZERO,
            write_timeout: Duration::ZERO,
            ..ServerSessionConfig::default()
        },
        ..ServerConfig::default()
    };
    let server = ScopedHttpServer::start(config, factory, None).expect("server starts");
    let address = server.address().expect("one listener");
    let (idle_tx, idle_rx) = mpsc::sync_channel(1);
    let mut idle_stream = connect(address);
    let idle = thread::spawn(move || {
        keep_alive_request(&mut idle_stream);
        idle_tx.send(()).expect("test waits for the first response");
        let mut rest = Vec::new();
        idle_stream.read_to_end(&mut rest)?;
        Ok(rest)
    });
    idle_rx
        .recv_timeout(TIMEOUT)
        .expect("the idle connection's first response");
    let mut inflight_stream = connect(address);
    let inflight = thread::spawn(move || {
        inflight_stream.write_all(b"GET /gated HTTP/1.1\r\nHost: localhost\r\n\r\n")?;
        let mut response = Vec::new();
        inflight_stream.read_to_end(&mut response)?;
        Ok(response)
    });
    started_rx
        .recv_timeout(TIMEOUT)
        .expect("the gated request reaches its handler");
    IdleAndInflight {
        server,
        release,
        idle,
        inflight,
    }
}

fn assert_closed_by_shutdown(client: thread::JoinHandle<std::io::Result<Vec<u8>>>) {
    if let Err(error) = client.join().expect("client thread joins") {
        assert!(
            !matches!(
                error.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ),
            "shutdown closes live connections: {error}"
        );
    }
}

#[test]
fn woken_drain_finishes_the_inflight_exchange_and_closes_the_idle_connection() {
    let IdleAndInflight {
        server,
        release,
        idle,
        inflight,
    } = woken_server_with_idle_and_inflight();
    assert!(server.drain());
    let rest = idle
        .join()
        .expect("idle client joins")
        .expect("drain closes the idle connection");
    assert!(rest.is_empty());
    release.notify_one();
    let response = inflight
        .join()
        .expect("in-flight client joins")
        .expect("drain finishes the in-flight request, then closes");
    assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert!(
        response
            .windows(b"Connection: close\r\n".len())
            .any(|window| window == b"Connection: close\r\n")
    );
    assert!(response.ends_with(b"\r\n\r\nOK"));
    assert!(server.wait_for_stop().expect("workers join"));
    assert_eq!(server.state(), HttpServerState::Stopped);
    let stats = server.worker_poll_stats();
    assert!(
        stats
            .iter()
            .all(|stats| (stats.cleanups_registered, stats.cleanups_active) == (0, 0)),
        "{stats:?}"
    );
}

#[test]
fn woken_force_stop_and_drop_close_idle_and_inflight_connections() {
    let IdleAndInflight {
        server,
        release: _release,
        idle,
        inflight,
    } = woken_server_with_idle_and_inflight();
    assert!(server.force_stop().expect("server stops"));
    assert_eq!(server.state(), HttpServerState::Stopped);
    assert_closed_by_shutdown(idle);
    assert_closed_by_shutdown(inflight);

    let IdleAndInflight {
        server,
        release: _release,
        idle,
        inflight,
    } = woken_server_with_idle_and_inflight();
    let control = server.control();
    drop(server);
    assert_eq!(control.state(), HttpServerState::Stopped);
    assert_closed_by_shutdown(idle);
    assert_closed_by_shutdown(inflight);
    let stats = control.worker_poll_stats();
    assert_eq!(
        (stats[0].cleanups_registered, stats[0].cleanups_active),
        (0, 0),
        "{stats:?}"
    );
}

/// A self-signed `localhost` server identity, and a TLS 1.3 client
/// configuration that trusts only it.
fn tls_identity() -> (TlsServerOptions, Arc<ClientConfig>) {
    let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate = generated.cert.der().to_vec();
    let options = TlsServerOptions::new(
        vec![certificate.clone().into_boxed_slice()],
        generated
            .signing_key
            .serialized_der()
            .to_vec()
            .into_boxed_slice(),
        Vec::new(),
    )
    .unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(certificate)).unwrap();
    let config = ClientConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (options, Arc::new(config))
}

/// Completes a client TLS handshake on `socket` and returns the connection,
/// which then stays idle.
fn tls_handshake(
    mut socket: TcpStream,
    config: &Arc<ClientConfig>,
) -> std::io::Result<(ClientConnection, TcpStream)> {
    let mut connection = ClientConnection::new(
        Arc::clone(config),
        ServerName::try_from("localhost").unwrap(),
    )
    .map_err(std::io::Error::other)?;
    while connection.is_handshaking() {
        connection.complete_io(&mut socket)?;
    }
    while connection.wants_write() {
        connection.write_tls(&mut socket)?;
    }
    Ok((connection, socket))
}

/// Starts a command on `handle` that accepts `connections` TCP connections on
/// a loopback listener, then polls a `TlsTransport::accept` for each of them
/// together, so that every accept starts in the same driver pass. It reports
/// each accept's failure, if any, and holds the accepted connections until the
/// worker shuts down.
fn accept_tls_together(
    handle: &WorkerHandle,
    connections: usize,
    options: TlsServerOptions,
) -> (SocketAddr, mpsc::Receiver<Vec<Option<String>>>) {
    let (bound_tx, bound_rx) = mpsc::sync_channel(1);
    let (accepted_tx, accepted_rx) = mpsc::sync_channel(1);
    handle
        .spawn_local(move |context| async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("listener binds");
            bound_tx
                .send(listener.local_addr().expect("listener address"))
                .expect("test waits for the address");
            let mut accepts = Vec::with_capacity(connections);
            for _ in 0..connections {
                let (stream, _) = listener.accept().await.expect("worker accepts");
                accepts.push(Some(TlsTransport::accept(
                    &context,
                    stream.into_std().expect("accepted socket"),
                    options.clone(),
                    ByteStreamLimits::new(4096, 4096, 8).expect("bounded transport"),
                    TIMEOUT,
                    CancellationToken::never(),
                )));
            }
            let mut results: Vec<Option<Result<TlsTransport, _>>> =
                (0..connections).map(|_| None).collect();
            std::future::poll_fn(|task_context| {
                for (accept, result) in accepts.iter_mut().zip(&mut results) {
                    if let Some(future) = accept
                        && let Poll::Ready(outcome) = future.as_mut().poll(task_context)
                    {
                        *result = Some(outcome);
                        *accept = None;
                    }
                }
                if results.iter().all(Option::is_some) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            let mut held = Vec::with_capacity(connections);
            let failures = results
                .into_iter()
                .map(|result| match result.expect("every accept finished") {
                    Ok(transport) => {
                        held.push(transport);
                        None
                    }
                    Err(error) => Some(format!("{error:?}")),
                })
                .collect();
            accepted_tx
                .send(failures)
                .expect("test waits for the accepts");
            // The worker drops this command, and with it the connections,
            // when it shuts down.
            std::future::pending::<()>().await;
        })
        .expect("listener command admitted");
    let address = bound_rx.recv_timeout(TIMEOUT).expect("listener bound");
    (address, accepted_rx)
}

/// Connects `connections` clients to `address`, then completes each one's TLS
/// handshake. The clients stay connected and idle while they are held.
fn idle_tls_clients(
    address: SocketAddr,
    connections: usize,
    config: &Arc<ClientConfig>,
) -> Vec<std::io::Result<(ClientConnection, TcpStream)>> {
    let sockets: Vec<_> = (0..connections).map(|_| connect(address)).collect();
    sockets
        .into_iter()
        .map(|socket| tls_handshake(socket, config))
        .collect()
}

/// Reads `handle`'s poll stats once two reads 10 ms apart agree, so that a
/// driver pass still publishing its counters is not split across a window's
/// edge.
fn settled_poll_stats(handle: &WorkerHandle) -> WorkerPollStats {
    let deadline = std::time::Instant::now() + TIMEOUT;
    let mut last = handle.poll_stats();
    loop {
        thread::sleep(Duration::from_millis(10));
        let current = handle.poll_stats();
        if current == last {
            return current;
        }
        assert!(std::time::Instant::now() < deadline, "{current:?}");
        last = current;
    }
}

#[test]
fn tls_idle_connections_add_no_driver_command_polls() {
    const IDLE: usize = 64;
    const SUBMITS: u64 = 1_000;
    let (options, config) = tls_identity();
    let worker = ManagedWorker::new(2 * IDLE).expect("worker starts");
    let handle = worker.handle();
    let (address, accepted) = accept_tls_together(&handle, IDLE, options);
    let clients = idle_tls_clients(address, IDLE, &config);
    let failures = accepted.recv_timeout(TIMEOUT).expect("accepts finish");
    assert!(failures.iter().all(Option::is_none), "{failures:?}");
    assert!(clients.iter().all(Result::is_ok), "{clients:?}");

    let before = settled_poll_stats(&handle);
    for _ in 0..SUBMITS {
        let (ran_tx, ran_rx) = mpsc::sync_channel(1);
        handle
            .submit(move |_| {
                let _ = ran_tx.send(());
            })
            .expect("no-op admitted");
        ran_rx.recv_timeout(TIMEOUT).expect("no-op runs");
    }
    let delta = settled_poll_stats(&handle).since(&before);
    assert!(
        delta.driver_polls >= SUBMITS,
        "each awaited submit runs in its own driver pass: {delta:?}"
    );
    // Each pass polls the submit and the listener command, about 2,000 polls
    // in all. Polling every idle connection's writer would add 64 per pass.
    assert!(
        delta.command_polls <= 3_000,
        "idle TLS connections add no command polls: {delta:?}"
    );
    assert!(
        delta.cleanup_polls <= IDLE as u64 + SUBMITS,
        "an idle connection's writer is polled only when woken: {delta:?}"
    );
    drop(clients);
    worker.shutdown().expect("worker shuts down");
}

#[test]
fn tls_accept_does_not_consume_command_capacity() {
    const ACCEPTS: usize = 16;
    let (options, config) = tls_identity();
    let worker = ManagedWorker::new(2).expect("worker starts");
    let handle = worker.handle();
    let (address, accepted) = accept_tls_together(&handle, ACCEPTS, options);
    let clients = idle_tls_clients(address, ACCEPTS, &config);
    let failures = accepted.recv_timeout(TIMEOUT).expect("accepts finish");
    assert!(
        failures.iter().all(Option::is_none),
        "16 TLS accepts started in one pass succeed beside a command capacity of 2: {failures:?}"
    );
    assert!(clients.iter().all(Result::is_ok), "{clients:?}");
    drop(clients);
    worker.shutdown().expect("worker shuts down");
}
