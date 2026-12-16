/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! PING probe plumbing through `SessionParams` and `ClientAttachOptions`.
use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use roxygen_core::connection::TransportEndpoint;
use roxygen_core::connection::TransportSecurity;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::fixed_source::HttpFixedSource;
use roxygen_core::handler::HandlerSessionContext;
use roxygen_core::handler::HttpHandler;
use roxygen_core::handler::HttpHandlerRef;
use roxygen_core::handler::LocalHandlerFuture;
use roxygen_core::http::CodecProtocol;
use roxygen_core::http::HttpMethod;
use roxygen_core::ids::StreamId;
use roxygen_core::message::SocketAddress;
use roxygen_core::source::HttpSource;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::managed::RuntimeConfig;
use roxygen_runtime::managed::RuntimeOwner;
use roxygen_runtime::worker::WorkerContext;
use roxygen_server::scoped_server::ScopedHttpServer;
use roxygen_server::server::ServerConfig;
use roxygen_server::server::StaticTlsCredentials;
use roxygen_session::experimental::PingProbeConfig;
use roxygen_session::experimental::is_ping_probe_timeout;
use roxygen_session::http2::stats::Http2SessionStats;
use roxygen_session::owned::OwnedSubmissionRetirement;
use roxygen_session::owned::OwnedUpstreamDrain;
use roxygen_session::owned::OwnedUpstreamObserver;
use roxygen_session::session::LifecycleEvent;
use roxygen_session::session::LifecycleObserver;
use roxygen_session::uniplex::UniplexResponse;
use roxygen_transport::byte_stream::ByteStreamLimits;
use roxygen_transport::established::EstablishedIo;
use roxygen_transport::established::adopt_local;
use roxygen_transport::tls::TlsClientOptions;
use roxygen_transport::tls::TlsServerOptions;
use roxygen_transport::tls::builtin_crypto_provider;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::io::DuplexStream;

use crate::connector::ClientAttachOptions;
use crate::connector::ClientSession;
use crate::connector::ClientTransportOptions;
use crate::connector::ConnectionParams;
use crate::connector::HttpConnector;
use crate::connector::LocalClientFuture;
use crate::connector::SessionParams;
use crate::owned::OwnedAttachedSessionFactory;
use crate::owned::OwnedClientSession;
use crate::owned::OwnedHttpSessionPool;
use crate::pool::AttachedConnectFailure;
use crate::pool::AttachedPoolParams;
use crate::pool::AttachedSessionFactory;
use crate::pool::HttpSessionPool;
use crate::pool::PoolError;
use crate::pool::PoolParams;

const DEADLINE: Duration = Duration::from_secs(10);
const INTERVAL: Duration = Duration::from_millis(50);
/// The probe timeout for tests that expect a drop.
const TIMEOUT: Duration = Duration::from_millis(50);
/// The probe interval for tests that expect a drop after an exchange, long
/// enough that the exchange completes before the first probe.
const DROP_INTERVAL: Duration = Duration::from_millis(500);
/// The probe timeout for tests that expect acknowledged probes to keep the
/// session, long enough that a scheduling stall does not drop it.
const ACK_TIMEOUT: Duration = Duration::from_secs(5);

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const HEADERS: u8 = 1;
const SETTINGS: u8 = 4;
const PING: u8 = 6;
const GOAWAY: u8 = 7;
const ACK: u8 = 1;
const END_STREAM: u8 = 1;
const END_HEADERS: u8 = 4;
/// HPACK's static-table entry for `:status: 200`.
const STATUS_200: u8 = 0x88;

fn probes(timeout: Duration) -> PingProbeConfig {
    PingProbeConfig {
        interval: INTERVAL,
        timeout,
        ..PingProbeConfig::default()
    }
}

fn dropping_probes() -> PingProbeConfig {
    PingProbeConfig {
        interval: DROP_INTERVAL,
        ..probes(TIMEOUT)
    }
}

fn wait<Work: Future>(work: Work) -> Work::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("application runtime")
        .block_on(async {
            tokio::time::timeout(DEADLINE, work)
                .await
                .expect("bounded scenario")
        })
}

fn run_on_worker<Factory, Work>(factory: Factory)
where
    Factory: FnOnce(WorkerContext) -> Work + Send + 'static,
    Work: Future<Output = ()> + 'static,
{
    let mut owner = RuntimeOwner::start(RuntimeConfig {
        workers: 1,
        command_capacity: 4,
    })
    .expect("owner starts");
    let runtime = owner.handle();
    let worker = runtime.worker(0).expect("worker exists");
    wait(worker.call_local(factory).expect("scenario admitted")).expect("scenario finishes");
    wait(runtime.quiesce(DEADLINE)).expect("all scopes joined");
    assert_eq!(owner.join().expect("physical join").workers_forced, 0);
}

async fn until(what: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(DEADLINE, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

#[derive(Default)]
struct Stats {
    ping_timeouts: Cell<usize>,
}

impl Http2SessionStats for Stats {
    fn record_ping_timeout(&self) {
        self.ping_timeouts.set(self.ping_timeouts.get() + 1);
    }
}

/// What a raw peer received: each PING request, and every byte.
#[derive(Default)]
struct PeerLog {
    pings: Vec<Instant>,
    received: Vec<u8>,
}

type Log = Rc<RefCell<PeerLog>>;

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let length = u32::try_from(payload.len()).expect("small frame");
    let mut bytes = length.to_be_bytes()[1..].to_vec();
    bytes.extend([kind, flags]);
    bytes.extend(stream.to_be_bytes());
    bytes.extend(payload);
    bytes
}

async fn raw_h2_peer<Stream: AsyncRead + AsyncWrite + Unpin>(
    io: Stream,
    acks: usize,
    end_responses: bool,
    log: Log,
) {
    raw_h2_peer_frames(io, acks, end_responses, false, log).await;
}

/// An HTTP/2 server written in raw frames, independent of Roxygen's codec. It
/// acknowledges SETTINGS, replies to each request with a `200` head (ending the
/// stream when `end_responses`, and following the head with a `NO_ERROR` GOAWAY
/// for that stream when `goaway`), and acknowledges only the first `acks` PINGs.
/// It returns when the client closes or resets the connection.
async fn raw_h2_peer_frames<Stream: AsyncRead + AsyncWrite + Unpin>(
    mut io: Stream,
    acks: usize,
    end_responses: bool,
    goaway: bool,
    log: Log,
) {
    let mut preface = [0; PREFACE.len()];
    if io.read_exact(&mut preface).await.is_err() {
        return;
    }
    assert_eq!(preface, PREFACE);
    if io.write_all(&frame(SETTINGS, 0, 0, &[])).await.is_err() {
        return;
    }
    let mut acked = 0;
    loop {
        let mut header = [0; 9];
        if io.read_exact(&mut header).await.is_err() {
            return;
        }
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        let (kind, flags) = (header[3], header[4]);
        let stream = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & !(1 << 31);
        let mut payload = vec![0; length as usize];
        if io.read_exact(&mut payload).await.is_err() {
            return;
        }
        let reply = match kind {
            SETTINGS if flags & ACK == 0 => Some(frame(SETTINGS, ACK, 0, &[])),
            HEADERS => {
                let flags = if end_responses {
                    END_HEADERS | END_STREAM
                } else {
                    END_HEADERS
                };
                let mut reply = frame(HEADERS, flags, stream, &[STATUS_200]);
                if goaway {
                    let mut payload = stream.to_be_bytes().to_vec();
                    payload.extend(0u32.to_be_bytes());
                    reply.extend(frame(GOAWAY, 0, 0, &payload));
                }
                Some(reply)
            }
            PING if flags & ACK == 0 => {
                log.borrow_mut().pings.push(Instant::now());
                (acked < acks).then(|| {
                    acked += 1;
                    frame(PING, ACK, 0, &payload)
                })
            }
            _ => None,
        };
        if let Some(reply) = reply
            && io.write_all(&reply).await.is_err()
        {
            return;
        }
    }
}

/// An HTTP/1.1 server that replies to each request with an empty `200` and
/// records every byte it receives.
async fn raw_h1_peer(mut io: DuplexStream, log: Log) {
    let mut buffer = [0; 4096];
    let mut pending = Vec::<u8>::new();
    loop {
        let Ok(read) = io.read(&mut buffer).await else {
            return;
        };
        if read == 0 {
            return;
        }
        log.borrow_mut().received.extend(&buffer[..read]);
        pending.extend(&buffer[..read]);
        while let Some(end) = pending.windows(4).position(|window| window == b"\r\n\r\n") {
            pending.drain(..end + 4);
            if io
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

fn limits() -> ByteStreamLimits {
    ByteStreamLimits::new(16 * 1024, 16 * 1024, 8).expect("bounded transport")
}

/// Attaches a client session to one end of an in-memory connection and
/// returns the peer's end.
fn attach(
    context: &WorkerContext,
    protocol: CodecProtocol,
    session: SessionParams,
) -> (ClientSession, DuplexStream) {
    let (client, server) = tokio::io::duplex(64 * 1024);
    let transport = adopt_local(
        context,
        EstablishedIo::new(
            client,
            TransportEndpoint::Unknown,
            TransportEndpoint::Unknown,
            None,
        ),
        limits(),
    )
    .expect("I/O adopted");
    let mut options = ClientAttachOptions::new(protocol, TransportSecurity::Plaintext);
    options.session = session;
    let session = ClientSession::attach_transport(context, transport, options).expect("attached");
    (session, server)
}

fn get() -> HttpSourceHolder {
    HttpSourceHolder::new(Box::new(
        HttpFixedSource::make_fixed_request("/", HttpMethod::Get, None).expect("request"),
    ))
}

/// Sends a GET and reads its `200` head.
async fn open_exchange(session: &ClientSession) -> UniplexResponse {
    let mut response = session
        .send_request(get(), CancellationToken::never())
        .await
        .expect("the request is committed");
    let mut head = response
        .source
        .read_header_event()
        .await
        .expect("the response head");
    assert_eq!(head.headers_mut().status_code().expect("status"), 200);
    response
}

/// Sends a GET and reads its `200` response to the end.
async fn exchange(session: &ClientSession) {
    let mut response = session
        .send_request(get(), CancellationToken::never())
        .await
        .expect("the request is committed");
    let mut head = response
        .source
        .read_header_event()
        .await
        .expect("the response head");
    assert_eq!(head.headers_mut().status_code().expect("status"), 200);
    let mut eom = head.eom();
    while !eom {
        eom = response
            .source
            .read_body_event(u32::MAX)
            .await
            .expect("the response body")
            .eom();
    }
}

async fn read_error(response: &mut UniplexResponse) -> HttpError {
    loop {
        match response.source.read_body_event(u32::MAX).await {
            Ok(event) if event.as_body().is_none() && !event.eom() => {}
            Ok(_) => panic!("the response ended instead of failing"),
            Err(error) => return error,
        }
    }
}

fn assert_probe_timeout(error: &HttpError) {
    assert_eq!(error.code(), HttpErrorCode::DROPPED, "{error:?}");
    assert!(is_ping_probe_timeout(error), "{error:?}");
}

/// Counts the PING acknowledgements a client session received.
struct PingsAnswered(Arc<AtomicUsize>);

impl LifecycleObserver for PingsAnswered {
    fn on_event(&self, event: LifecycleEvent) {
        if matches!(event, LifecycleEvent::Http2PingReplyReceived) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

struct Ok200;

impl HttpHandler for Ok200 {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        _request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        Box::pin(async {
            Ok(HttpSourceHolder::new(Box::new(
                HttpFixedSource::make_fixed_response(200, None).expect("response"),
            )))
        })
    }
}

/// Starts a Roxygen server, over TLS with ALPN h2 or over h2c. Returns the
/// server and the certificate it presents.
fn start_server(tls: bool) -> (ScopedHttpServer, Option<Vec<u8>>) {
    start_server_with_alpn(tls, b"h2")
}

fn start_server_with_alpn(tls: bool, alpn: &[u8]) -> (ScopedHttpServer, Option<Vec<u8>>) {
    let mut config = ServerConfig {
        plaintext_protocol: CodecProtocol::Http2,
        shutdown_on_signals: Vec::new(),
        ..ServerConfig::default()
    };
    let certificate = tls.then(|| {
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
            .expect("test certificate");
        let certificate = generated.cert.der().to_vec();
        let options = TlsServerOptions::new(
            vec![certificate.clone().into_boxed_slice()],
            generated
                .signing_key
                .serialized_der()
                .to_vec()
                .into_boxed_slice(),
            vec![alpn.to_vec().into_boxed_slice()],
        )
        .expect("TLS options");
        config.tls_credentials = Some(Arc::new(StaticTlsCredentials::new(options)));
        certificate
    });
    let server =
        ScopedHttpServer::start(config, Arc::new(|_| Rc::new(Ok200) as HttpHandlerRef), None)
            .expect("server starts");
    (server, certificate)
}

fn pings_answered(pings: &Arc<AtomicUsize>) -> Option<Rc<dyn LifecycleObserver>> {
    Some(Rc::new(PingsAnswered(Arc::clone(pings))))
}

fn connection_params(certificate: Option<Vec<u8>>) -> ConnectionParams {
    match certificate {
        Some(certificate) => {
            let mut tls = TlsClientOptions::new("localhost");
            tls.add_root_certificate(certificate);
            tls.set_alpn_protocols([b"h2".as_slice()]);
            ConnectionParams {
                transport: ClientTransportOptions::Tls(tls),
                ..ConnectionParams::default()
            }
        }
        None => ConnectionParams {
            plaintext_protocol: CodecProtocol::Http2,
            ..ConnectionParams::default()
        },
    }
}

fn socket_address(address: SocketAddr) -> SocketAddress {
    SocketAddress::new(address.ip().to_string(), address.port())
}

#[test]
fn attach_options_enable_probes_on_an_http2_session() {
    run_on_worker(|context| async move {
        let mut options =
            ClientAttachOptions::new(CodecProtocol::Http2, TransportSecurity::Plaintext);
        options.session.ping_probes = Some(probes(ACK_TIMEOUT));
        let (client, server) = tokio::io::duplex(64 * 1024);
        let transport = adopt_local(
            &context,
            EstablishedIo::new(
                client,
                TransportEndpoint::Unknown,
                TransportEndpoint::Unknown,
                None,
            ),
            limits(),
        )
        .expect("I/O adopted");
        let session =
            ClientSession::attach_transport(&context, transport, options).expect("attached");
        let log = Log::default();
        let script = async {
            until("two probes", || log.borrow().pings.len() >= 2).await;
            let pings = log.borrow().pings.clone();
            assert!(pings[1] - pings[0] >= INTERVAL, "{pings:?}");
            session.close_when_idle().expect("close");
            session
                .wait_closed()
                .await
                .expect("the session closes cleanly");
        };
        tokio::join!(
            raw_h2_peer(server, usize::MAX, true, Rc::clone(&log)),
            script
        );
    });
}

#[test]
fn connector_session_params_enable_probes() {
    for tls in [true, false] {
        let pings = Arc::new(AtomicUsize::new(0));
        let (server, certificate) = start_server(tls);
        let address = server.address().expect("server address");
        run_on_worker(move |context| async move {
            let session_params = SessionParams {
                ping_probes: Some(probes(ACK_TIMEOUT)),
                lifecycle_observer: pings_answered(&pings),
                ..SessionParams::default()
            };
            let session = HttpConnector::connect(
                &context,
                socket_address(address),
                DEADLINE,
                connection_params(certificate.clone()),
                session_params.clone(),
                CancellationToken::never(),
            )
            .await
            .expect("the connector builds an HTTP/2 session");
            assert_eq!(session.protocol(), CodecProtocol::Http2);
            until("two answered probes", || pings.load(Ordering::SeqCst) >= 2).await;
            assert!(!session.is_finished(), "answered probes keep the session");
            session.close_when_idle().expect("close");
            session
                .wait_closed()
                .await
                .expect("the session closes cleanly");

            // A native pool's sessions carry the same parameters.
            let answered = pings.load(Ordering::SeqCst);
            let pool = HttpSessionPool::new(
                context.clone(),
                socket_address(address),
                PoolParams::default(),
                connection_params(certificate),
                session_params,
            );
            let pooled = pool
                .get_session_with_reservation(CancellationToken::never())
                .await
                .expect("a pooled session");
            until("two answered pooled probes", || {
                pings.load(Ordering::SeqCst) >= answered + 2
            })
            .await;
            assert!(!pooled.session.is_finished());
            drop(pooled);
            pool.drain_and_join()
                .await
                .expect("the pool drains cleanly");
        });
    }
}

#[test]
fn peer_that_stops_acking_fails_the_session_and_records_the_timeout() {
    run_on_worker(|context| async move {
        let stats = Rc::new(Stats::default());
        let attached = Instant::now();
        let (session, server) = attach(
            &context,
            CodecProtocol::Http2,
            SessionParams {
                ping_probes: Some(dropping_probes()),
                connection_read_timeout: Some(Duration::ZERO),
                session_stats: Some(Rc::clone(&stats) as _),
                ..SessionParams::default()
            },
        );
        let log = Log::default();
        let script = async {
            let mut response = open_exchange(&session).await;
            assert_probe_timeout(&read_error(&mut response).await);
            let error = session.wait_closed().await.expect_err("the session fails");
            assert_probe_timeout(&error);
            assert_eq!(error.message(), b"Ping probe timed out");
            assert!(attached.elapsed() >= DROP_INTERVAL + TIMEOUT);
            assert_eq!(stats.ping_timeouts.get(), 1);
        };
        tokio::join!(raw_h2_peer(server, 0, false, Rc::clone(&log)), script);
        // The peer read everything the session wrote before the reset.
        assert_eq!(log.borrow().pings.len(), 1, "one unanswered probe");
    });
}

#[test]
fn acking_peer_keeps_the_session() {
    run_on_worker(|context| async move {
        let stats = Rc::new(Stats::default());
        let (session, server) = attach(
            &context,
            CodecProtocol::Http2,
            SessionParams {
                ping_probes: Some(probes(ACK_TIMEOUT)),
                connection_read_timeout: Some(Duration::ZERO),
                session_stats: Some(Rc::clone(&stats) as _),
                ..SessionParams::default()
            },
        );
        let log = Log::default();
        let script = async {
            // Each probe after the first needs the previous one acknowledged.
            until("three probes", || log.borrow().pings.len() >= 3).await;
            tokio::time::sleep(INTERVAL * 2).await;
            assert!(
                !session.is_finished(),
                "acknowledged probes keep the session"
            );
            exchange(&session).await;
            assert_eq!(stats.ping_timeouts.get(), 0);
            session.close_when_idle().expect("close");
            session
                .wait_closed()
                .await
                .expect("the session closes cleanly");
        };
        tokio::join!(
            raw_h2_peer(server, usize::MAX, true, Rc::clone(&log)),
            script
        );
    });
}

#[test]
fn http1_session_ignores_ping_probe_params() {
    run_on_worker(|context| async move {
        let stats = Rc::new(Stats::default());
        let (session, server) = attach(
            &context,
            CodecProtocol::Http11,
            SessionParams {
                ping_probes: Some(probes(TIMEOUT)),
                connection_read_timeout: Some(Duration::ZERO),
                session_stats: Some(Rc::clone(&stats) as _),
                ..SessionParams::default()
            },
        );
        let log = Log::default();
        let script = async {
            exchange(&session).await;
            let request = log.borrow().received.len();
            tokio::time::sleep((INTERVAL + TIMEOUT) * 3).await;
            assert!(
                !session.is_finished(),
                "an idle HTTP/1.1 session stays open"
            );
            assert_eq!(log.borrow().received.len(), request, "no probe bytes");
            exchange(&session).await;
            assert!(!log.borrow().received.starts_with(PREFACE));
            assert_eq!(stats.ping_timeouts.get(), 0);
            session.close_when_idle().expect("close");
            session
                .wait_closed()
                .await
                .expect("the session closes cleanly");
        };
        tokio::join!(raw_h1_peer(server, Rc::clone(&log)), script);
    });
}

#[test]
fn default_session_params_send_no_probe() {
    assert!(SessionParams::default().ping_probes.is_none());
    run_on_worker(|context| async move {
        let (session, server) = attach(&context, CodecProtocol::Http2, SessionParams::default());
        let log = Log::default();
        let script = async {
            exchange(&session).await;
            tokio::time::sleep((INTERVAL + TIMEOUT) * 3).await;
            assert!(log.borrow().pings.is_empty(), "no probe");
            session.close_when_idle().expect("close");
            session
                .wait_closed()
                .await
                .expect("the session closes cleanly");
        };
        tokio::join!(
            raw_h2_peer(server, usize::MAX, true, Rc::clone(&log)),
            script
        );
    });

    let pings = Arc::new(AtomicUsize::new(0));
    let (server, _) = start_server(false);
    let address = server.address().expect("server address");
    run_on_worker(move |context| async move {
        let session = HttpConnector::connect(
            &context,
            socket_address(address),
            DEADLINE,
            connection_params(None),
            SessionParams {
                lifecycle_observer: pings_answered(&pings),
                ..SessionParams::default()
            },
            CancellationToken::never(),
        )
        .await
        .expect("h2c session");
        tokio::time::sleep((INTERVAL + TIMEOUT) * 3).await;
        assert_eq!(pings.load(Ordering::SeqCst), 0);
        session.close_when_idle().expect("close");
        session
            .wait_closed()
            .await
            .expect("the session closes cleanly");
    });
}

struct Factory {
    calls: Rc<Cell<usize>>,
    peers: Rc<RefCell<VecDeque<DuplexStream>>>,
}

impl AttachedSessionFactory for Factory {
    fn create(
        &self,
        context: WorkerContext,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> LocalClientFuture<Result<ClientSession, HttpError>> {
        self.calls.set(self.calls.get() + 1);
        // Only the first session's peer stops acknowledging.
        let ping_probes = if self.calls.get() == 1 {
            dropping_probes()
        } else {
            probes(ACK_TIMEOUT)
        };
        let (session, server) = attach(
            &context,
            CodecProtocol::Http2,
            SessionParams {
                ping_probes: Some(ping_probes),
                connection_read_timeout: Some(Duration::ZERO),
                ..SessionParams::default()
            },
        );
        self.peers.borrow_mut().push_back(server);
        Box::pin(async move { Ok(session) })
    }
}

#[test]
fn attached_pool_replaces_a_session_dropped_by_a_probe_timeout() {
    run_on_worker(|context| async move {
        let calls = Rc::new(Cell::new(0));
        let peers = Rc::new(RefCell::new(VecDeque::new()));
        let pool = HttpSessionPool::try_with_attached_factory(
            context.clone(),
            AttachedPoolParams {
                max_connections: 1,
                max_connection_attempts: 1,
                connect_timeout: DEADLINE,
                max_age: Duration::ZERO,
                max_waiters: 1,
                max_retiring: None,
                pending_connect_credit: 1,
            },
            TransportSecurity::Plaintext,
            Rc::new(Factory {
                calls: Rc::clone(&calls),
                peers: Rc::clone(&peers),
            }),
        )
        .expect("attached pool");
        let first = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("first session");
        // The first peer leaves its response open and never acknowledges a probe.
        let silent = peers.borrow_mut().pop_front().expect("first peer");
        let dropped = async {
            let session = first.session.clone();
            let mut response = session
                .send_reserved_request(get(), first.reservation, CancellationToken::never())
                .await
                .expect("the request is committed");
            let head = response.source.read_header_event().await.expect("head");
            assert!(!head.eom());
            assert_probe_timeout(&read_error(&mut response).await);
            drop(response);
            assert_probe_timeout(&session.wait_closed().await.expect_err("the probe drops it"));
            session
        };
        let (session, ()) = tokio::join!(dropped, raw_h2_peer(silent, 0, false, Log::default()));

        let replacement = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("a replacement session");
        assert!(!replacement.session.is_same_session(&session));
        assert_eq!(calls.get(), 2);
        let acking = peers.borrow_mut().pop_front().expect("second peer");
        let replaced = async {
            let mut response = replacement
                .session
                .send_reserved_request(get(), replacement.reservation, CancellationToken::never())
                .await
                .expect("the request is committed");
            assert!(
                response
                    .source
                    .read_header_event()
                    .await
                    .expect("head")
                    .eom()
            );
            drop(response);
            // The pool joins the dropped session and reports its failure.
            match pool.drain_and_join().await {
                Err(PoolError::SessionJoin { source }) => assert_probe_timeout(&source),
                other => panic!("the pool reports the probe drop: {other:?}"),
            }
        };
        tokio::join!(
            replaced,
            raw_h2_peer(acking, usize::MAX, true, Log::default())
        );
    });
}

/// Every upstream observer callback of one owned session, in order, so a
/// test that asserts a protocol calls only some of them can fail.
#[derive(Default)]
struct Events {
    events: RefCell<Vec<String>>,
    panic_on_admission_closed: Cell<bool>,
}

impl Events {
    fn push(&self, event: String) {
        self.events.borrow_mut().push(event);
    }

    fn count(&self, event: &str) -> usize {
        self.events
            .borrow()
            .iter()
            .filter(|seen| *seen == event)
            .count()
    }
}

impl OwnedUpstreamObserver for Events {
    fn capacity_released(&self, stream: StreamId) {
        self.push(format!("capacity_released({})", stream.get()));
    }

    fn capacity_released_before_delivery(&self, stream: StreamId) {
        self.push(format!(
            "capacity_released_before_delivery({})",
            stream.get()
        ));
    }

    fn released_submission_retired(&self, stream: StreamId, retirement: OwnedSubmissionRetirement) {
        self.push(format!(
            "released_submission_retired({},{retirement:?})",
            stream.get()
        ));
    }

    fn capacity_available(&self) {
        self.push("capacity_available".to_owned());
    }

    fn admission_closed(&self) {
        self.push("admission_closed".to_owned());
        if self.panic_on_admission_closed.replace(false) {
            panic!("observer panic on admission closed");
        }
    }

    fn peer_reset(&self, stream: StreamId, code: HttpErrorCode) {
        self.push(format!("peer_reset({},{code:?})", stream.get()));
    }

    fn peer_goaway(&self, last_good_stream: StreamId) {
        self.push(format!("peer_goaway({})", last_good_stream.get()));
    }

    fn ingress_message(&self, stream: StreamId) {
        self.push(format!("ingress_message({})", stream.get()));
    }

    fn ingress_error(&self, stream: Option<StreamId>) {
        self.push(match stream {
            Some(stream) => format!("ingress_error({})", stream.get()),
            None => "ingress_error(connection)".to_owned(),
        });
    }

    fn request_end(&self, stream: StreamId) {
        self.push(format!("request_end({})", stream.get()));
    }

    fn stream_retired(&self, stream: StreamId) {
        self.push(format!("stream_retired({})", stream.get()));
    }

    fn drain_started(&self, drain: OwnedUpstreamDrain) {
        self.push(format!("drain_started({drain:?})"));
    }

    fn connection_failed(&self) {
        self.push("connection_failed".to_owned());
    }

    fn transport_eof(&self) {
        self.push("transport_eof".to_owned());
    }

    fn ping_timeout(&self) {
        self.push("ping_timeout".to_owned());
    }

    fn session_destroyed(&self) {
        self.push("session_destroyed".to_owned());
    }
}

fn attach_owned(
    context: &WorkerContext,
    protocol: CodecProtocol,
    session: SessionParams,
) -> (OwnedClientSession, DuplexStream) {
    let (client, server) = tokio::io::duplex(64 * 1024);
    let transport = adopt_local(
        context,
        EstablishedIo::new(
            client,
            TransportEndpoint::Unknown,
            TransportEndpoint::Unknown,
            None,
        ),
        limits(),
    )
    .expect("I/O adopted");
    let mut options = ClientAttachOptions::new(protocol, TransportSecurity::Plaintext);
    options.session = session;
    let session = OwnedClientSession::attach(context, transport, options).expect("attached");
    (session, server)
}

fn owned_params(events: &Rc<Events>, ping_probes: PingProbeConfig) -> SessionParams {
    SessionParams {
        ping_probes: Some(ping_probes),
        connection_read_timeout: Some(Duration::ZERO),
        stream_read_timeout: Some(Duration::ZERO),
        write_timeout: Some(Duration::ZERO),
        upstream_observer: Some(Rc::clone(events) as _),
        ..SessionParams::default()
    }
}

/// An owned HTTP/2 session probes its peer and reports the exchange and the drop to the
/// observer its parameters carried, installed before it ran.
#[test]
fn owned_peer_that_stops_acking_fails_the_session_and_reports_the_timeout() {
    run_on_worker(|context| async move {
        let events = Rc::new(Events::default());
        let (session, server) = attach_owned(
            &context,
            CodecProtocol::Http2,
            owned_params(&events, dropping_probes()),
        );
        let log = Log::default();
        let script = async {
            let response = session
                .send_request(get(), CancellationToken::never())
                .await
                .expect("the request is committed");
            let mut source = response.source.into_source_owner().into_source_holder();
            let mut head = source.read_header_event().await.expect("head");
            assert_eq!(head.headers_mut().status_code().expect("status"), 200);
            let error = loop {
                match source.read_body_event(u32::MAX).await {
                    Ok(event) if event.as_body().is_none() && !event.eom() => {}
                    Ok(_) => panic!("the response ended instead of failing"),
                    Err(error) => break error,
                }
            };
            assert_probe_timeout(&error);
            assert_probe_timeout(&session.wait_closed().await.expect_err("the session fails"));
        };
        tokio::join!(raw_h2_peer(server, 0, false, Rc::clone(&log)), script);
        assert_eq!(log.borrow().pings.len(), 1, "one unanswered probe");
        let seen = events.events.borrow().clone();
        assert_eq!(events.count("ping_timeout"), 1, "{seen:?}");
        let mut rest = seen.iter();
        for wanted in [
            "request_end(1)",
            "ingress_message(1)",
            "ping_timeout",
            "connection_failed",
            "session_destroyed",
        ] {
            assert!(rest.any(|event| event == wanted), "{wanted} in {seen:?}");
        }
    });
}

struct OwnedFactory {
    events: Rc<Events>,
    peers: Rc<RefCell<VecDeque<DuplexStream>>>,
}

impl OwnedAttachedSessionFactory for OwnedFactory {
    fn create(
        &self,
        context: WorkerContext,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> LocalClientFuture<Result<OwnedClientSession, AttachedConnectFailure>> {
        let (session, server) = attach_owned(
            &context,
            CodecProtocol::Http2,
            owned_params(&self.events, probes(ACK_TIMEOUT)),
        );
        self.peers.borrow_mut().push_back(server);
        Box::pin(async move { Ok(session) })
    }
}

/// A pooled session reports to its caller's observer and its pool's: the caller sees the
/// exchange, the pool reuses the session, and a caller that panics when admission closes
/// does not keep the pool from counting its drain.
#[test]
fn owned_pool_composes_the_caller_and_pool_observers() {
    run_on_worker(|context| async move {
        let events = Rc::new(Events::default());
        let peers = Rc::new(RefCell::new(VecDeque::new()));
        let pool = OwnedHttpSessionPool::try_with_attached_factory(
            context.clone(),
            AttachedPoolParams {
                max_connections: 1,
                max_connection_attempts: 1,
                connect_timeout: DEADLINE,
                max_age: Duration::ZERO,
                max_waiters: 1,
                max_retiring: None,
                pending_connect_credit: 1,
            },
            TransportSecurity::Plaintext,
            Rc::new(OwnedFactory {
                events: Rc::clone(&events),
                peers: Rc::clone(&peers),
            }),
        )
        .expect("attached pool");
        let first = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("first session");
        let peer = peers.borrow_mut().pop_front().expect("peer");
        let script = async {
            for reservation in [Some(first.reservation), None] {
                let reservation = match reservation {
                    Some(reservation) => reservation,
                    None => {
                        pool.get_session_with_reservation(CancellationToken::never())
                            .await
                            .expect("the pool reuses the session")
                            .reservation
                    }
                };
                let response = first
                    .session
                    .send_reserved_request(get(), reservation, CancellationToken::never())
                    .await
                    .expect("the request is committed");
                let mut source = response.source.into_source_owner().into_source_holder();
                assert!(source.read_header_event().await.expect("head").eom());
            }
            assert_eq!(events.count("ingress_message(1)"), 1);
            assert_eq!(events.count("ingress_message(3)"), 1);
            assert_eq!(events.count("capacity_released(1)"), 1);
            // The composed observer forwards the terminal event too, so a
            // caller's relay map can drop each stream.
            until("both streams retired", || {
                events.count("stream_retired(1)") == 1 && events.count("stream_retired(3)") == 1
            })
            .await;
            events.panic_on_admission_closed.set(true);
            pool.drain_and_join().await.expect("the pool drains");
            assert_eq!(pool.stats().local_drains, 1, "the pool counted its drain");
            assert_eq!(events.count("drain_started(Local)"), 1);
            assert_eq!(events.count("session_destroyed"), 1);
        };
        tokio::join!(raw_h2_peer(peer, usize::MAX, true, Log::default()), script);
    });
}

/// The caller's observer is installed first and a peer GOAWAY closes admission while
/// its stream is live, before any pool is bound. Binding the pool replays that one
/// event to the pool alone: the pool counts the GOAWAY and marks the session
/// draining, and the caller is not called again.
#[test]
fn binding_a_pool_after_admission_closed_replays_it_to_the_pool() {
    run_on_worker(|context| async move {
        let events = Rc::new(Events::default());
        let (session, server) = attach_owned(
            &context,
            CodecProtocol::Http2,
            owned_params(&events, PingProbeConfig::default()),
        );
        let pool = HttpSessionPool::owned(
            context.clone(),
            SocketAddress::new("127.0.0.1", 9),
            PoolParams::default(),
            ConnectionParams::default(),
            SessionParams::default(),
        );
        let script = async {
            let response = session
                .send_request(get(), CancellationToken::never())
                .await
                .expect("the request is committed");
            let mut source = response.source.into_source_owner().into_source_holder();
            let mut head = source.read_header_event().await.expect("head");
            assert_eq!(head.headers_mut().status_code().expect("status"), 200);
            until("admission closed", || events.count("admission_closed") == 1).await;
            assert_eq!(events.count("drain_started(PeerGoaway)"), 1);
            assert!(!session.is_finished(), "its stream is still live");
            assert!(
                !session.is_draining(),
                "the GOAWAY has not reached the pool"
            );
            assert_eq!(pool.owned_stats().peer_goaways, 0);
            session.bind_pool(Rc::downgrade(pool.state()), None);
            assert!(session.is_draining(), "the replay marked it draining");
            let stats = pool.owned_stats();
            assert_eq!(stats.peer_goaways, 1, "the pool counted the GOAWAY");
            assert_eq!(stats.peer_goaway_errors, 0);
            assert_eq!(stats.local_drains, 0);
            assert_eq!(
                events.count("admission_closed"),
                1,
                "the caller received it once"
            );
            drop(source);
            session.cancel();
            let _ = session.wait_closed().await;
            pool.drain_and_join().await.expect("the pool drains");
        };
        tokio::join!(
            raw_h2_peer_frames(server, usize::MAX, false, true, Log::default()),
            script
        );
    });
}

/// An owned HTTP/1.1 session with the probes disabled installs the observer its
/// parameters carried before it runs. One exchange and its close report the
/// admission events HTTP/1.1 calls, in order. It does not call the stream and
/// connection events only HTTP/2 calls.
#[test]
fn owned_http1_session_reports_admission_events_to_the_caller_observer() {
    run_on_worker(|context| async move {
        let events = Rc::new(Events::default());
        let (session, server) = attach_owned(
            &context,
            CodecProtocol::Http11,
            owned_params(&events, PingProbeConfig::default()),
        );
        let script = async {
            let response = session
                .send_request(get(), CancellationToken::never())
                .await
                .expect("the request is committed");
            let mut source = response.source.into_source_owner().into_source_holder();
            let mut head = source.read_header_event().await.expect("head");
            assert_eq!(head.headers_mut().status_code().expect("status"), 200);
            let mut eom = head.eom();
            while !eom {
                eom = source
                    .read_body_event(u32::MAX)
                    .await
                    .expect("the response body")
                    .eom();
            }
            drop(source);
            drop(response.request);
            until("capacity available", || {
                events.count("capacity_available") == 1
            })
            .await;
            session.close_when_idle().expect("close");
            session
                .wait_closed()
                .await
                .expect("the session closes cleanly");
        };
        tokio::join!(raw_h1_peer(server, Log::default()), script);
        let seen = events.events.borrow().clone();
        let released = seen
            .iter()
            .position(|event| event.starts_with("capacity_released("))
            .unwrap_or_else(|| panic!("capacity released in {seen:?}"));
        assert_eq!(
            seen.iter()
                .filter(|event| event.starts_with("capacity_released("))
                .count(),
            1,
            "{seen:?}"
        );
        assert_eq!(events.count("capacity_available"), 1, "{seen:?}");
        assert_eq!(events.count("admission_closed"), 1, "{seen:?}");
        let mut rest = seen[released + 1..].iter();
        for wanted in ["capacity_available", "admission_closed"] {
            assert!(rest.any(|event| event == wanted), "{wanted} in {seen:?}");
        }
        assert!(
            seen.iter().all(|event| {
                event.starts_with("capacity_released(")
                    || event == "capacity_available"
                    || event == "admission_closed"
            }),
            "HTTP/1.1 calls admission events alone: {seen:?}"
        );
    });
}

/// Over TLS the probes wait for ALPN: a raw HTTP/2 peer records the PINGs an
/// HTTP/2 dial sends, the second only after it acknowledged the first, and a dial
/// ALPN puts on HTTP/1.1 fails naming `ping_probes`.
#[test]
fn owned_tls_probes_follow_the_protocol_alpn_selects() {
    run_on_worker(move |context| async move {
        let generated =
            rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("certificate");
        let certificate = generated.cert.der().to_vec();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(
            generated.signing_key.serialized_der().to_vec(),
        );
        let mut config =
            rustls::ServerConfig::builder_with_provider(Arc::new(builtin_crypto_provider()))
                .with_safe_default_protocol_versions()
                .expect("protocol versions")
                .with_no_client_auth()
                .with_single_cert(vec![generated.cert.der().clone()], key.into())
                .expect("TLS peer certificate");
        config.alpn_protocols = vec![b"h2".to_vec()];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("TLS peer binds");
        let address = listener.local_addr().expect("TLS peer address");
        let log = Log::default();
        let peer_log = Rc::clone(&log);
        let peer = async move {
            let (socket, _) = listener.accept().await.expect("TLS peer accepts");
            let stream = tokio_rustls::TlsAcceptor::from(Arc::new(config))
                .accept(socket)
                .await
                .expect("TLS peer handshake");
            assert_eq!(stream.get_ref().1.alpn_protocol(), Some(b"h2".as_slice()));
            raw_h2_peer(stream, usize::MAX, true, peer_log).await;
        };
        let events = Rc::new(Events::default());
        let script_log = Rc::clone(&log);
        let script = async move {
            let session = OwnedClientSession::connect(
                &context,
                socket_address(address),
                DEADLINE,
                connection_params(Some(certificate)),
                owned_params(&events, probes(ACK_TIMEOUT)),
                CancellationToken::never(),
            )
            .await
            .expect("an HTTP/2 session with probes");
            assert_eq!(session.protocol(), CodecProtocol::Http2);
            until("two probes over TLS", || {
                script_log.borrow().pings.len() >= 2
            })
            .await;
            assert!(!session.is_finished(), "acknowledged probes keep it");
            session.close_when_idle().expect("close");
            session.wait_closed().await.expect("closes cleanly");
            assert_eq!(events.count("ping_timeout"), 0);
        };
        tokio::join!(peer, script);
        assert!(
            log.borrow().pings.len() >= 2,
            "the peer recorded the probes"
        );
    });

    let (server, certificate) = start_server_with_alpn(true, b"http/1.1");
    let address = server.address().expect("server address");
    let certificate = certificate.expect("certificate");
    run_on_worker(move |context| async move {
        let mut tls = TlsClientOptions::new("localhost");
        tls.add_root_certificate(certificate);
        tls.set_alpn_protocols([b"http/1.1".as_slice()]);
        let error = OwnedClientSession::connect(
            &context,
            socket_address(address),
            DEADLINE,
            ConnectionParams {
                transport: ClientTransportOptions::Tls(tls),
                ..ConnectionParams::default()
            },
            SessionParams {
                ping_probes: Some(probes(ACK_TIMEOUT)),
                ..SessionParams::default()
            },
            CancellationToken::never(),
        )
        .await
        .err()
        .expect("HTTP/1.1 refuses the probes");
        assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
        assert!(
            String::from_utf8_lossy(error.message()).contains("ping_probes"),
            "{error:?}"
        );
    });
}

/// A classic session does not run an owned driver that reports to the observer, in
/// an attachment or a dial, and the dial refuses it before connecting.
#[test]
fn classic_sessions_refuse_the_upstream_observer() {
    run_on_worker(|context| async move {
        let events = Rc::new(Events::default());
        let params = SessionParams {
            upstream_observer: Some(Rc::clone(&events) as _),
            ..SessionParams::default()
        };
        let (client, _server) = tokio::io::duplex(64 * 1024);
        let transport = adopt_local(
            &context,
            EstablishedIo::new(
                client,
                TransportEndpoint::Unknown,
                TransportEndpoint::Unknown,
                None,
            ),
            limits(),
        )
        .expect("I/O adopted");
        let mut options =
            ClientAttachOptions::new(CodecProtocol::Http2, TransportSecurity::Plaintext);
        options.session = params.clone();
        let error = ClientSession::attach_transport(&context, transport, options)
            .err()
            .expect("the attachment refuses the observer");
        assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
        // The address is not listening: a dial would fail to connect instead.
        let error = HttpConnector::connect(
            &context,
            SocketAddress::new("127.0.0.1", 9),
            DEADLINE,
            ConnectionParams::default(),
            params,
            CancellationToken::never(),
        )
        .await
        .err()
        .expect("the dial refuses the observer");
        assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
        assert!(
            String::from_utf8_lossy(error.message()).contains("upstream_observer"),
            "{error:?}"
        );
    });
}
