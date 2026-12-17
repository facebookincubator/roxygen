/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The owned HTTP/3 client of `roxygen_h3::client` against `HttpServer`'s QUIC listener, over
//! loopback.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::future::poll_fn;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::net::UdpSocket;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use mvfstr_proto::ClientConfig;
use mvfstr_proto::Initiator;
use mvfstr_tls::ServerVerification;
use roxygen_core::buf_queue::BufQueue;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpBodyEventKind;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::fixed_source::HttpFixedSource;
use roxygen_core::handler::HandlerSessionContext;
use roxygen_core::handler::HttpHandler;
use roxygen_core::handler::HttpHandlerRef;
use roxygen_core::handler::LocalHandlerFuture;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::ids::StreamId;
use roxygen_core::message::HttpMessage;
use roxygen_core::source::HttpSource;
use roxygen_core::source::LocalSourceFuture;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_core::stream_source::HttpIngressBody;
use roxygen_core::stream_source::HttpStreamSourceCallback;
use roxygen_core::stream_source::HttpStreamSourceProducer;
use roxygen_h3::H3ApplicationBuilder;
use roxygen_h3::client::H3ClientEndpoint;
use roxygen_h3::client::H3ClientSettings;
use roxygen_h3::client::H3Failure;
use roxygen_h3::client::H3FailureKind;
use roxygen_h3::client::H3FailureScope;
use roxygen_h3::client::OwnedH3DatagramHooks;
use roxygen_h3::client::OwnedH3ExclusiveResponse;
use roxygen_h3::client::OwnedH3UpstreamHandle;
use roxygen_h3::client::StatsDelta;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::host::Host;
use roxygen_runtime::managed::RuntimeConfig;
use roxygen_runtime::managed::RuntimeError;
use roxygen_runtime::managed::RuntimeOwner;
use roxygen_runtime::tokio_host::ManagedWorker;
use roxygen_runtime::worker::WorkerContext;
use roxygen_runtime::worker::WorkerHandle;
use roxygen_session::owned::DatagramPushError;
use roxygen_session::owned::OwnedDatagramSink;
use roxygen_session::owned::OwnedRequestProgressExt;
use roxygen_session::owned::OwnedUpstreamObserver;
use roxygen_transport::tls::builtin_crypto_provider;
use rustls::DigitallySignedStruct;
use rustls::NamedGroup;
use rustls::RootCertStore;
use rustls::SignatureScheme;
use rustls::client::danger::HandshakeSignatureValid;
use rustls::client::danger::ServerCertVerified;
use rustls::client::danger::ServerCertVerifier;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::ServerName;
use rustls::pki_types::UnixTime;
use rustls::time_provider::DefaultTimeProvider;
use tokio::sync::watch;

use crate::OwnedApplicationFactory;
use crate::OwnedConnectionFactory;
use crate::acceptor::AcceptedConnectionObserver;
use crate::acceptor::ConnectionInfo;
use crate::acceptor::ServerSessionConfig;
use crate::h3_client::WAIT;
use crate::h3_client::localhost_certificate;
use crate::http3_tests::DatagramEcho;
use crate::http3_tests::HoldingRelay;
use crate::http3_tests::echo_handlers;
use crate::http3_tests::free_udp_address;
use crate::http3_tests::h2_fetch;
use crate::http3_tests::held_handlers;
use crate::http3_tests::quic_listener;
use crate::http3_tests::start;
use crate::http3_tests::tls_and_quic;
use crate::http3_tests::wait_until;
use crate::quic::QuicListenerConfig;
use crate::quic::QuicTls;
use crate::server::HttpServer;
use crate::server::ServerConfig;

/// A response as the client read it, with the request's sequence number on its connection.
#[derive(Debug, PartialEq)]
struct Fetched {
    status: u16,
    body: Vec<u8>,
    sequence: Option<u64>,
}

fn provider() -> CryptoProvider {
    let mut provider = builtin_crypto_provider();
    provider
        .kx_groups
        .retain(|group| group.name() == NamedGroup::X25519);
    provider
}

fn tls_config_with_alpn(alpn: &[&[u8]]) -> rustls::ClientConfig {
    mvfstr_tls::client_config(
        provider(),
        Arc::new(DefaultTimeProvider),
        ServerVerification::AcceptAnyCertificate,
        alpn,
    )
    .expect("a client TLS config")
}

fn tls_config() -> rustls::ClientConfig {
    tls_config_with_alpn(&[b"h3"])
}

fn client_config_from(tls: rustls::ClientConfig) -> Arc<ClientConfig> {
    ClientConfig::builder(Arc::new(tls))
        .build()
        .expect("a client config")
}

fn client_config() -> Arc<ClientConfig> {
    client_config_from(tls_config())
}

fn internal(error: impl std::fmt::Debug) -> HttpError {
    HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, format!("{error:?}"))
}

fn localhost() -> ServerName<'static> {
    ServerName::try_from("localhost").expect("a DNS name")
}

/// The callbacks of an upload that the client writes whole.
struct NoCallback;

impl HttpStreamSourceCallback for NoCallback {}

/// Returns the head of a `method` request for `path`.
fn request(method: &str, path: &str, eom: bool) -> HttpHeaderEvent {
    let mut message = HttpMessage::new();
    message.set_method(method).expect("a method");
    message.set_url(path, false).expect("a path");
    message.headers_mut().add(HttpHeaderCode::Host, "localhost");
    HttpHeaderEvent::new(message, eom).expect("a request head")
}

/// Reads a committed request's whole response.
async fn read(response: OwnedH3ExclusiveResponse) -> Result<Fetched, HttpError> {
    let sequence = response.control.sequence_number();
    let mut source = response.source.into_source_owner().into_source_holder();
    let mut head = source.read_header_event_unboxed().await?;
    let status = head.headers_mut().status_code().map_err(internal)?;
    let body = if head.eom() {
        Vec::new()
    } else {
        read_body(&mut source).await?
    };
    Ok(Fetched {
        status,
        body,
        sequence,
    })
}

/// Reads the rest of a response's body, after its head.
async fn read_body(source: &mut HttpSourceHolder) -> Result<Vec<u8>, HttpError> {
    let mut body = Vec::new();
    loop {
        let event = source.read_body_event_unboxed(u32::MAX).await?;
        let eom = event.eom();
        if let HttpBodyEventKind::Body(data) = event.into_kind() {
            body.extend(data.segments().flatten());
        }
        if eom {
            return Ok(body);
        }
    }
}

/// Returns an upload for `head` whose producer has written `body`, and ended it if `eom`.
fn upload_with(
    head: &mut HttpHeaderEvent,
    body: Vec<u8>,
    eom: bool,
) -> Result<(HttpIngressBody, HttpStreamSourceProducer), HttpError> {
    let upload = HttpIngressBody::new(StreamId::new(1), NoCallback, 1 << 20, Host::tokio())
        .map_err(internal)?;
    assert!(upload.initialize_body_only(head.headers_mut(), false));
    let producer = upload.producer();
    let body = BufQueue::from_vec(body, usize::MAX).map_err(internal)?;
    producer.body(body, 0, eom);
    Ok((upload, producer))
}

/// Sends `method` for `path` on the connection, with `body` if any, and reads the whole response.
async fn send(
    handle: &OwnedH3UpstreamHandle,
    method: &str,
    path: &str,
    body: Option<Vec<u8>>,
) -> Result<Fetched, HttpError> {
    let mut head = request(method, path, body.is_none());
    let upload = match body {
        Some(body) => upload_with(&mut head, body, true)?.0,
        None => HttpIngressBody::header_only(),
    };
    let response = handle
        .reserve_request()?
        .submit_exclusive(head, upload, CancellationToken::never())
        .await?;
    read(response).await
}

/// Sends a GET for `path` on the connection and reads its whole response.
async fn fetch(handle: &OwnedH3UpstreamHandle, path: &str) -> Result<Fetched, HttpError> {
    send(handle, "GET", path, None).await
}

/// Runs `job` on `worker` and returns what it returns, which must come within `WAIT`.
fn run<T, F, Fut>(worker: &WorkerHandle, job: F) -> T
where
    T: Send + 'static,
    F: FnOnce(WorkerContext) -> Fut + Send + 'static,
    Fut: Future<Output = T> + 'static,
{
    let (tx, rx) = mpsc::channel();
    worker
        .spawn_local(move |context| async move {
            let _ = tx.send(job(context).await);
        })
        .expect("the client worker takes commands");
    rx.recv_timeout(WAIT).expect("the client job finishes")
}

/// Opens one connection to `addr` from a client worker, fetches each of `paths` on it in turn,
/// closes it when idle, and returns the responses and how the connection ended.
fn fetch_all(addr: SocketAddr, paths: &[&str]) -> (Vec<Fetched>, Result<(), HttpError>) {
    let worker = ManagedWorker::new(64).expect("a client worker");
    let paths: Vec<String> = paths.iter().map(|path| path.to_string()).collect();
    let result = run(&worker.handle(), move |context| async move {
        let config = client_config();
        let endpoint = H3ClientEndpoint::spawn(&context, config.tls().secure_random())?;
        let handle = endpoint.connect(addr, localhost(), config, &H3ClientSettings::default())?;
        handle.connected().await?;
        let mut fetched = Vec::new();
        for path in &paths {
            fetched.push(fetch(&handle, path).await?);
        }
        handle.close_when_idle()?;
        Ok::<_, HttpError>((fetched, handle.closed().await))
    })
    .expect("every request succeeds");
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    result
}

fn ok(path: &str, sequence: u64) -> Fetched {
    Fetched {
        status: 200,
        body: format!("GET {path} ").into_bytes(),
        sequence: Some(sequence),
    }
}

#[test]
fn gets_over_ipv4_reach_the_handler_on_one_connection() {
    let server = start(
        quic_listener(vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 0))]),
        1,
    );
    let &[addr] = server.quic_addresses() else {
        panic!("one QUIC address: {:?}", server.quic_addresses());
    };
    let (fetched, closed) = fetch_all(addr, &["/first", "/second?q=1"]);
    // The handler echoes the path without its query.
    assert_eq!(fetched, vec![ok("/first", 0), ok("/second", 1)]);
    assert!(closed.is_ok(), "the connection closes cleanly: {closed:?}");
    server.force_stop().expect("the server stops");
}

#[test]
fn a_get_over_ipv6_loopback_reaches_the_handler() {
    let server = start(
        quic_listener(vec![SocketAddr::from((Ipv6Addr::LOCALHOST, 0))]),
        1,
    );
    let &[addr] = server.quic_addresses() else {
        panic!("one QUIC address: {:?}", server.quic_addresses());
    };
    let (fetched, closed) = fetch_all(addr, &["/over-ipv6"]);
    assert_eq!(fetched, vec![ok("/over-ipv6", 0)]);
    assert!(closed.is_ok(), "the connection closes cleanly: {closed:?}");
    server.force_stop().expect("the server stops");
}

#[test]
fn a_tls_config_that_enables_early_data_is_refused() {
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (tx, rx) = mpsc::channel();
    worker
        .handle()
        .spawn_local(move |context| async move {
            let mut tls = tls_config();
            tls.enable_early_data = true;
            let config = ClientConfig::builder(Arc::new(tls))
                .build()
                .expect("a client config");
            let endpoint = H3ClientEndpoint::spawn(&context, config.tls().secure_random())
                .expect("the endpoint starts");
            let remote = SocketAddr::from((Ipv4Addr::LOCALHOST, 443));
            let refused = endpoint
                .connect(remote, localhost(), config, &H3ClientSettings::default())
                .err()
                .map(|error| error.code());
            let _ = tx.send(refused);
        })
        .expect("the client worker takes commands");
    assert_eq!(
        rx.recv_timeout(WAIT).expect("the client answers"),
        Some(HttpErrorCode::CONNECT_ERROR)
    );
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
}

/// Starts a server on an IPv4 loopback port whose handlers echo each request, and returns it with
/// its QUIC address.
fn echo_server() -> (HttpServer, SocketAddr) {
    let server = start(
        quic_listener(vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 0))]),
        1,
    );
    let addr = server.quic_addresses()[0];
    (server, addr)
}

/// Runs one GET against a server of its own, so that the process's one-time TLS RNG seeding stays
/// out of the RTT samples that set how long a timed connection's close takes.
fn warm_tls() {
    let (server, addr) = echo_server();
    let (_, closed) = fetch_all(addr, &["/warm-up"]);
    closed.expect("the warm-up connection closes cleanly");
    server.force_stop().expect("the warm-up server stops");
}

/// Connects to `addr` from a fresh endpoint on the job's worker with `config` and `settings`.
async fn connect_with(
    context: &WorkerContext,
    addr: SocketAddr,
    config: Arc<ClientConfig>,
    settings: &H3ClientSettings,
) -> Result<(H3ClientEndpoint, OwnedH3UpstreamHandle), HttpError> {
    let endpoint = H3ClientEndpoint::spawn(context, config.tls().secure_random())?;
    let handle = endpoint.connect(addr, localhost(), config, settings)?;
    Ok((endpoint, handle))
}

fn kind_of(error: &HttpError) -> Option<H3FailureKind> {
    H3Failure::of(error).map(H3Failure::kind)
}

/// An Extended CONNECT submitted before the handshake completes goes out on its own once the
/// server's SETTINGS offer it: the caller does not wait for the control stream, and the request
/// behind the tunnel follows it in submission order. When the server's SETTINGS do not offer
/// Extended CONNECT, the client refuses the tunnel locally and does not open a stream for it,
/// and the ordinary request behind it still succeeds.
#[test]
fn an_extended_connect_goes_out_when_the_server_settings_offer_it() {
    for offered in [true, false] {
        let mut quic = quic_listener(vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 0))]);
        quic.h3 = H3ApplicationBuilder::new().enable_extended_connect(offered);
        let server = start(quic, 1);
        let addr = server.quic_addresses()[0];
        let worker = ManagedWorker::new(64).expect("a client worker");
        let (tunnel, unprocessed, fetched) = run(&worker.handle(), move |context| async move {
            let settings = H3ClientSettings::default();
            let (_endpoint, handle) =
                connect_with(&context, addr, client_config(), &settings).await?;
            // Both requests go in before the handshake, so only the session orders the tunnel
            // against the server's control stream.
            let mut head = request("CONNECT", "/.well-known/masque/udp/192.0.2.6/443/", false);
            head.headers_mut().set_upgrade_protocol(b"connect-udp");
            head.headers_mut().set_secure(true);
            head.headers_mut()
                .headers_mut()
                .add("capsule-protocol", "?1");
            let (upload, _producer) = upload_with(&mut head, b"capsule".to_vec(), true)?;
            let mut tunnel = std::pin::pin!(handle.reserve_request()?.submit_exclusive(
                head,
                upload,
                CancellationToken::never(),
            ));
            let get = handle.reserve_request()?.submit_exclusive(
                request("GET", "/after", true),
                HttpIngressBody::header_only(),
                CancellationToken::never(),
            );
            let result = match tunnel.as_mut().await {
                Ok(response) => Ok(read(response).await?),
                Err(error) => Err(error),
            };
            let unprocessed = tunnel.request_unprocessed();
            let fetched = read(get.await?).await?;
            handle.close_when_idle()?;
            handle.closed().await?;
            Ok::<_, HttpError>((result, unprocessed, fetched))
        })
        .expect("the connection finishes");
        if offered {
            let tunnel = tunnel.expect("the tunnel succeeds");
            assert_eq!(tunnel.status, 200);
            assert_eq!(
                tunnel.body,
                b"CONNECT /.well-known/masque/udp/192.0.2.6/443/ capsule"
            );
            assert_eq!(tunnel.sequence, Some(0));
            assert_eq!(fetched.sequence, Some(1), "the GET followed the tunnel");
        } else {
            let error = tunnel.expect_err("the tunnel is refused");
            assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
            assert_eq!(
                kind_of(&error),
                Some(H3FailureKind::ExtendedConnectNotOffered)
            );
            assert!(unprocessed, "the server did not process the tunnel");
            assert_eq!(fetched.sequence, Some(0), "only the GET committed");
        }
        assert_eq!(fetched.status, 200, "offered: {offered}");
        assert_eq!(fetched.body, b"GET /after ");
        worker
            .shutdown()
            .expect("the client worker shuts down cleanly");
        server.force_stop().expect("the server stops");
    }
}

#[test]
fn a_post_carries_a_large_body_each_way() {
    let (server, addr) = echo_server();
    // Several stream windows each way, so that the upload and the response wait for credit.
    let body: Vec<u8> = (0..300_000).map(|i| (i % 251) as u8).collect();
    let upload = body.clone();
    let worker = ManagedWorker::new(64).expect("a client worker");
    let fetched = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::default();
        let (_endpoint, handle) = connect_with(&context, addr, client_config(), &settings).await?;
        handle.connected().await?;
        send(&handle, "POST", "/upload", Some(upload)).await
    })
    .expect("the upload succeeds");
    let mut expected = b"POST /upload ".to_vec();
    expected.extend_from_slice(&body);
    assert_eq!(fetched.status, 200);
    assert!(fetched.body == expected, "the echo matches the upload");
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    server.force_stop().expect("the server stops");
}

/// The response's body stays unread, so its stream does not reach its `Closed` edge, and only the
/// peer's acknowledgment of the request's body and FIN lets the draining connection close.
#[test]
fn close_when_idle_after_a_post_closes_once_the_peer_acknowledges_the_body() {
    let (server, addr) = echo_server();
    warm_tls();
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (status, closed, elapsed, body) = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::default();
        let (_endpoint, handle) = connect_with(&context, addr, client_config(), &settings).await?;
        handle.connected().await?;
        let mut head = request("POST", "/upload", false);
        let (upload, _) = upload_with(&mut head, b"posted".to_vec(), true)?;
        let response = handle
            .reserve_request()?
            .submit_exclusive(head, upload, CancellationToken::never())
            .await?;
        let mut source = response.source.into_source_owner().into_source_holder();
        let mut head = source.read_header_event_unboxed().await?;
        let status = head.headers_mut().status_code().map_err(internal)?;
        let draining = Instant::now();
        handle.close_when_idle()?;
        let closed = handle.closed().await;
        let elapsed = draining.elapsed();
        Ok::<_, HttpError>((status, closed, elapsed, read_body(&mut source).await?))
    })
    .expect("the POST succeeds");
    assert_eq!(
        (status, body.as_slice()),
        (200, &b"POST /upload posted"[..]),
        "the response reached its source whole before the close"
    );
    assert!(closed.is_ok(), "the connection closes cleanly: {closed:?}");
    assert!(
        elapsed < Duration::from_secs(1),
        "the connection closed after {elapsed:?}"
    );
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    server.force_stop().expect("the server stops");
}

/// A handler that answers at once without reading the request's body.
struct AnswersEarly;

impl HttpHandler for AnswersEarly {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        mut request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        Box::pin(async move {
            request.read_header_event().await?;
            let body = BufQueue::from_vec(b"early".to_vec(), usize::MAX).map_err(internal)?;
            let response =
                HttpFixedSource::make_fixed_response(200, Some(body)).map_err(internal)?;
            Ok(HttpSourceHolder::new(Box::new(response)))
        })
    }
}

/// The server answers a request whose body has not ended, then stops the rest of the body with
/// STOP_SENDING(H3_NO_ERROR). The response's body stays unread, so its stream does not reach its
/// `Closed` edge, and only the end of the upload lets the draining connection close.
#[test]
fn a_post_that_the_server_answers_before_its_body_ends_completes_cleanly() {
    let addr = free_udp_address();
    let config = ServerConfig {
        shutdown_on_signals: Vec::new(),
        quic: Some(quic_listener(vec![addr])),
        ..ServerConfig::default()
    };
    let handlers: crate::server::HandlerFactory =
        Arc::new(|_| Rc::new(AnswersEarly) as HttpHandlerRef);
    let server = HttpServer::start(config, handlers, None).expect("the server starts");
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (status, body, stopped, closed) = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::default();
        let (_endpoint, handle) = connect_with(&context, addr, client_config(), &settings).await?;
        handle.connected().await?;
        let mut head = request("POST", "/early", false);
        let (upload, producer) = upload_with(&mut head, b"part".to_vec(), false)?;
        let response = handle
            .reserve_request()?
            .submit_exclusive(head, upload, CancellationToken::never())
            .await?;
        let mut source = response.source.into_source_owner().into_source_holder();
        let mut head = source.read_header_event_unboxed().await?;
        let status = head.headers_mut().status_code().map_err(internal)?;
        handle.close_when_idle()?;
        let closed = tokio::time::timeout(WAIT / 2, handle.closed()).await;
        let body = read_body(&mut source).await?;
        Ok::<_, HttpError>((status, body, !producer.is_live(), closed))
    })
    .expect("the POST succeeds");
    assert_eq!((status, body.as_slice()), (200, &b"early"[..]));
    assert!(stopped, "the server's STOP_SENDING ended the upload");
    let closed = closed.expect("the connection closes once the upload ends");
    assert!(closed.is_ok(), "the connection closes cleanly: {closed:?}");
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    server.force_stop().expect("the server stops");
}

#[test]
fn a_goaway_lets_the_request_in_flight_finish_and_then_closes_the_connection() {
    let addr = free_udp_address();
    let started = Arc::new(AtomicUsize::new(0));
    let (release, released) = watch::channel(false);
    let config = ServerConfig {
        shutdown_on_signals: Vec::new(),
        quic: Some(quic_listener(vec![addr])),
        ..ServerConfig::default()
    };
    let server = HttpServer::start(config, held_handlers(&started, &released), None)
        .expect("the server starts");
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (goaway_tx, goaway_rx) = mpsc::channel();
    let (tx, rx) = mpsc::channel();
    worker
        .handle()
        .spawn_local(move |context| async move {
            let result = async {
                let settings = H3ClientSettings::default();
                let (_endpoint, handle) =
                    connect_with(&context, addr, client_config(), &settings).await?;
                handle.connected().await?;
                let response = handle
                    .reserve_request()?
                    .submit_exclusive(
                        request("GET", "/held", true),
                        HttpIngressBody::header_only(),
                        CancellationToken::never(),
                    )
                    .await?;
                while handle.peer_goaway().is_none() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let refused = handle.reserve_request().err().map(|error| error.code());
                let _ = goaway_tx.send((refused, handle.available_capacity()));
                let fetched = read(response).await?;
                Ok::<_, HttpError>((fetched, handle.closed().await))
            }
            .await;
            let _ = tx.send(result);
        })
        .expect("the client worker takes commands");
    wait_until("the handler holds the request", || {
        started.load(Ordering::SeqCst) == 1
    });
    assert!(server.drain());
    assert_eq!(
        goaway_rx.recv_timeout(WAIT).expect("the GOAWAY arrives"),
        (Some(HttpErrorCode::REFUSED_STREAM), 0),
        "the GOAWAY closed admission"
    );
    release.send_replace(true);
    let (fetched, closed) = rx
        .recv_timeout(WAIT)
        .expect("the client finishes")
        .expect("the request in flight succeeds");
    assert_eq!(
        (fetched.status, fetched.body.as_slice()),
        (200, &b"released"[..])
    );
    assert!(closed.is_ok(), "the connection closes cleanly: {closed:?}");
    server.wait_for_stop().expect("the drain finishes");
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
}

/// A response that sends its head and part of its body, then fails once `fail` is sent `true`,
/// which makes the server reset its stream.
struct FailsMidBody {
    fail: watch::Receiver<bool>,
    sent: bool,
}

impl HttpSource for FailsMidBody {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(async {
            let mut message = HttpMessage::new();
            message.set_status_code(200).map_err(internal)?;
            HttpHeaderEvent::new(message, false).map_err(internal)
        })
    }

    fn read_body_event(
        &mut self,
        _maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        if !std::mem::replace(&mut self.sent, true) {
            return Box::pin(async {
                let body = BufQueue::from_vec(b"partial".to_vec(), usize::MAX).map_err(internal)?;
                Ok(HttpBodyEvent::body(body, false))
            });
        }
        let mut fail = self.fail.clone();
        Box::pin(async move {
            let _ = fail.wait_for(|fail| *fail).await;
            Err(HttpError::with_message(
                HttpErrorCode::INTERNAL_ERROR,
                b"the response failed",
            ))
        })
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {}
}

struct FailsMidBodyHandler(watch::Receiver<bool>);

impl HttpHandler for FailsMidBodyHandler {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        _request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        let fail = self.0.clone();
        Box::pin(async move {
            Ok(HttpSourceHolder::new(Box::new(FailsMidBody {
                fail,
                sent: false,
            })))
        })
    }
}

#[test]
fn a_reset_in_the_middle_of_a_body_fails_the_response_with_the_peers_code() {
    let addr = free_udp_address();
    let (fail, failing) = watch::channel(false);
    let config = ServerConfig {
        shutdown_on_signals: Vec::new(),
        quic: Some(quic_listener(vec![addr])),
        ..ServerConfig::default()
    };
    let handlers: crate::server::HandlerFactory =
        Arc::new(move |_| Rc::new(FailsMidBodyHandler(failing.clone())) as HttpHandlerRef);
    let server = HttpServer::start(config, handlers, None).expect("the server starts");
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (status, partial, error) = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::default();
        let (_endpoint, handle) = connect_with(&context, addr, client_config(), &settings)
            .await
            .expect("the connect starts");
        handle.connected().await.expect("the handshake completes");
        let response = handle
            .reserve_request()
            .expect("a slot")
            .submit_exclusive(
                request("GET", "/partial", true),
                HttpIngressBody::header_only(),
                CancellationToken::never(),
            )
            .await
            .expect("the request is committed");
        let mut source = response.source.into_source_owner().into_source_holder();
        let mut head = source
            .read_header_event_unboxed()
            .await
            .expect("the head arrives");
        let status = head.headers_mut().status_code().expect("a status");
        let partial = match source.read_body_event_unboxed(u32::MAX).await {
            Ok(event) => match event.into_kind() {
                HttpBodyEventKind::Body(data) => data.segments().flatten().copied().collect(),
                _ => Vec::new(),
            },
            Err(_) => Vec::new(),
        };
        fail.send_replace(true);
        let error = loop {
            match source.read_body_event_unboxed(u32::MAX).await {
                Ok(event) if event.eom() => break None,
                Ok(_) => {}
                Err(error) => break Some(error),
            }
        };
        (status, partial, error)
    });
    assert_eq!((status, partial.as_slice()), (200, &b"partial"[..]));
    let error = error.expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::CANCEL);
    let failure = H3Failure::of(&error).expect("the error carries its failure");
    assert_eq!(
        (
            failure.kind(),
            failure.scope(),
            failure.initiator(),
            failure.code()
        ),
        (
            H3FailureKind::Stream,
            H3FailureScope::Stream,
            Initiator::Peer,
            Some(0x10c)
        ),
        "the server reset the stream with H3_REQUEST_CANCELLED"
    );
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    server.force_stop().expect("the server stops");
}

#[test]
fn a_handshake_that_a_relay_holds_fails_as_a_timeout_at_the_connect_timeout() {
    let (server, addr) = echo_server();
    let relay = HoldingRelay::new(addr);
    // A ClientHello that spans two datagrams: the relay passes the first and holds the second.
    let padding = [b'x'; 200];
    let mut alpn: Vec<&[u8]> = vec![b"h3"];
    alpn.extend(std::iter::repeat_n(&padding[..], 8));
    let tls = tls_config_with_alpn(&alpn);
    let relay_addr = relay.addr;
    let timeout = Duration::from_millis(300);
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (error, elapsed) = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::builder()
            .connect_timeout(timeout)
            .build()
            .expect("valid settings");
        let started = Instant::now();
        let (_endpoint, handle) =
            connect_with(&context, relay_addr, client_config_from(tls), &settings)
                .await
                .expect("the connect starts");
        let error = handle
            .connected()
            .await
            .expect_err("the handshake times out");
        (error, started.elapsed())
    });
    assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
    let failure = H3Failure::of(&error).expect("the error carries its failure");
    assert_eq!(
        (failure.kind(), failure.initiator()),
        (H3FailureKind::Timeout, Initiator::Local)
    );
    assert!(
        elapsed >= timeout && elapsed < timeout + Duration::from_secs(1),
        "the handshake failed after {elapsed:?}"
    );
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    drop(relay);
    server.force_stop().expect("the server stops");
}

#[test]
fn a_response_that_a_relay_stalls_times_out_and_the_connection_recovers() {
    let (server, addr) = echo_server();
    let relay = Arc::new(HoldingRelay::new(addr));
    relay.release();
    let worker = ManagedWorker::new(64).expect("a client worker");
    let held = Arc::clone(&relay);
    let (stalled, after) = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::default();
        let (_endpoint, handle) = connect_with(&context, held.addr, client_config(), &settings)
            .await
            .expect("the connect starts");
        handle.connected().await.expect("the handshake completes");
        fetch(&handle, "/before")
            .await
            .expect("the first request succeeds");
        // The relay holds the request, so its response stalls.
        held.hold();
        let response = handle
            .reserve_request()
            .expect("a slot")
            .submit_exclusive(
                request("GET", "/stalled", true),
                HttpIngressBody::header_only(),
                CancellationToken::never(),
            )
            .await
            .expect("the request is committed");
        let mut source = response.source.into_source_owner().into_source_holder();
        source.set_read_timeout(Duration::from_millis(200));
        let stalled = source.read_header_event_unboxed().await.err();
        drop(source);
        held.release();
        (stalled, fetch(&handle, "/after").await)
    });
    assert_eq!(
        stalled.map(|error| error.code()),
        Some(HttpErrorCode::READ_TIMEOUT)
    );
    let after = after.expect("the request after the stall succeeds");
    assert_eq!(
        (after.status, after.body.as_slice(), after.sequence),
        (200, &b"GET /after "[..], Some(2))
    );
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    server.force_stop().expect("the server stops");
}

#[test]
fn a_server_that_rejects_the_client_certificate_fails_the_connection_as_tls() {
    let (chain, key) = localhost_certificate();
    // The server trusts only its own certificate, so it rejects the client's.
    let mut client_roots = RootCertStore::empty();
    client_roots
        .add(chain[0].clone())
        .expect("the certificate is a root");
    let tls = mvfstr_tls::server_config_with_client_auth(
        provider(),
        Arc::new(DefaultTimeProvider),
        chain,
        key,
        &[b"h3"],
        Arc::new(client_roots),
    )
    .expect("a server TLS config");
    let addr = free_udp_address();
    let config = ServerConfig {
        shutdown_on_signals: Vec::new(),
        quic: Some(QuicListenerConfig {
            bind_addresses: vec![addr],
            ..QuicListenerConfig::new(QuicTls::Config(Arc::new(tls)))
        }),
        ..ServerConfig::default()
    };
    let server = HttpServer::start(config, echo_handlers(), None).expect("the server starts");
    let (client_chain, client_key) = localhost_certificate();
    let client_tls = mvfstr_tls::client_config_with_cert(
        provider(),
        Arc::new(DefaultTimeProvider),
        ServerVerification::AcceptAnyCertificate,
        &[b"h3"],
        client_chain,
        client_key,
    )
    .expect("a client TLS config");
    let worker = ManagedWorker::new(64).expect("a client worker");
    let error = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::default();
        let (_endpoint, handle) =
            connect_with(&context, addr, client_config_from(client_tls), &settings)
                .await
                .expect("the connect starts");
        // The client's handshake may complete before the server reads its certificate.
        let _ = handle.connected().await;
        handle
            .closed()
            .await
            .expect_err("the server rejects the client")
    });
    let failure = H3Failure::of(&error).expect("the error carries its failure");
    assert_eq!(failure.kind(), H3FailureKind::Tls, "{failure:?}");
    assert_eq!(failure.initiator(), Initiator::Peer);
    assert!(
        failure
            .code()
            .is_some_and(|code| (0x100..=0x1ff).contains(&code)),
        "a CRYPTO_ERROR close: {failure:?}"
    );
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    server.force_stop().expect("the server stops");
}

#[test]
fn a_worker_with_open_connections_joins_well_inside_the_drivers_quiesce_grace() {
    const CONNECTIONS: usize = 4;
    let addr = free_udp_address();
    let started = Arc::new(AtomicUsize::new(0));
    let (_release, released) = watch::channel(false);
    let config = ServerConfig {
        shutdown_on_signals: Vec::new(),
        quic: Some(quic_listener(vec![addr])),
        ..ServerConfig::default()
    };
    let server = HttpServer::start(config, held_handlers(&started, &released), None)
        .expect("the server starts");
    warm_tls();
    let mut owner = RuntimeOwner::start(RuntimeConfig {
        workers: 1,
        command_capacity: 64,
    })
    .expect("a client runtime");
    let worker = owner.handle().worker(0).expect("one worker");
    let (ready_tx, ready_rx) = mpsc::channel();
    worker
        .spawn_local(move |context| async move {
            let config = client_config();
            let settings = H3ClientSettings::default();
            let endpoint = H3ClientEndpoint::spawn(&context, config.tls().secure_random())
                .expect("the endpoint starts");
            let mut handles = Vec::new();
            for _ in 0..CONNECTIONS {
                let handle = endpoint
                    .connect(addr, localhost(), Arc::clone(&config), &settings)
                    .expect("the connect starts");
                handle.connected().await.expect("the handshake completes");
                handles.push(handle);
            }
            let response = handles[0]
                .reserve_request()
                .expect("a slot")
                .submit_exclusive(
                    request("GET", "/held", true),
                    HttpIngressBody::header_only(),
                    CancellationToken::never(),
                )
                .await
                .expect("the request is committed");
            let _ = ready_tx.send(());
            // The connections stay open without their handles, and the request stays in flight
            // until the worker quiesces and its owner drops it.
            drop(handles);
            context.quiescing().await;
            drop(response);
        })
        .expect("the client worker takes commands");
    ready_rx
        .recv_timeout(WAIT)
        .expect("the connections are open");
    wait_until("the handler holds the request", || {
        started.load(Ordering::SeqCst) == 1
    });
    let quiesced = Instant::now();
    drop(owner.handle().quiesce(Duration::from_secs(30)));
    let report = loop {
        match owner.join() {
            Err(RuntimeError::NotQuiesced) => {
                assert!(quiesced.elapsed() < WAIT, "the client worker joins");
                std::thread::sleep(Duration::from_millis(5));
            }
            joined => break joined.expect("the client worker joins cleanly"),
        }
    };
    let elapsed = quiesced.elapsed();
    assert_eq!(report.workers_forced, 0);
    // Each connection closes at once and drains for three PTOs, about 0.1 s over loopback. A
    // client that held the driver's quiesce grace would keep the worker for over 5 s.
    assert!(
        elapsed < Duration::from_secs(1),
        "the worker joined after {elapsed:?}"
    );
    server.force_stop().expect("the server stops");
}

/// Returns a response head's fields as lowercase names and values, sorted, without the
/// connection-specific fields that HTTP/2 and HTTP/3 do not carry, and without `date`, which the
/// HTTP/2 server adds to a response that lacks one and the HTTP/3 server does not.
fn end_to_end(fields: impl IntoIterator<Item = (String, String)>) -> Vec<(String, String)> {
    const SKIPPED: [&str; 7] = [
        "connection",
        "date",
        "keep-alive",
        "proxy-connection",
        "te",
        "transfer-encoding",
        "upgrade",
    ];
    let mut fields: Vec<(String, String)> = fields
        .into_iter()
        .map(|(name, value)| (name.to_ascii_lowercase(), value))
        .filter(|(name, _)| !SKIPPED.contains(&name.as_str()))
        .collect();
    fields.sort();
    fields
}

#[test]
fn an_http3_response_equals_the_http2_response_of_the_same_handler() {
    let (config, roots) = tls_and_quic();
    let server = HttpServer::start(config, echo_handlers(), None).expect("the server starts");
    let addr = server.address().expect("one TCP listener");
    let (status, fields, body) = h2_fetch(addr, roots, "/same?q=1");
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (fetched, h3_fields) = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::default();
        let (_endpoint, handle) = connect_with(&context, addr, client_config(), &settings).await?;
        handle.connected().await?;
        let response = handle
            .reserve_request()?
            .submit_exclusive(
                request("GET", "/same?q=1", true),
                HttpIngressBody::header_only(),
                CancellationToken::never(),
            )
            .await?;
        let mut source = response.source.into_source_owner().into_source_holder();
        let mut head = source.read_header_event_unboxed().await?;
        let status = head.headers_mut().status_code().map_err(internal)?;
        let mut fields = Vec::new();
        head.headers_mut().headers().for_each(|name, value| {
            fields.push((
                String::from_utf8_lossy(name).into_owned(),
                String::from_utf8_lossy(value).into_owned(),
            ));
        });
        let mut body = Vec::new();
        let mut eom = head.eom();
        while !eom {
            let event = source.read_body_event_unboxed(u32::MAX).await?;
            eom = event.eom();
            if let HttpBodyEventKind::Body(data) = event.into_kind() {
                body.extend(data.segments().flatten());
            }
        }
        Ok::<_, HttpError>(((status, body), fields))
    })
    .expect("the HTTP/3 request succeeds");
    assert_eq!(fetched, (status, body));
    assert_eq!(end_to_end(h3_fields), end_to_end(fields));
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    server.force_stop().expect("the server stops");
}

// Panics in code that the driver runs for a connection lose only that connection's session. The
// session's Drop gives every waiter a typed failure, the worker stays open, and the endpoint opens
// the next connection.

/// Runs `first` on a connection from a client worker's endpoint, then fetches on a second
/// connection from the same endpoint. Returns what `first` returned, the second fetch's status,
/// and whether the worker still accepts work.
fn after_a_panic<T, F, Fut>(
    addr: SocketAddr,
    config: Arc<ClientConfig>,
    first: F,
) -> (T, Result<u16, HttpError>, bool)
where
    T: Send + 'static,
    F: FnOnce(OwnedH3UpstreamHandle) -> Fut + Send + 'static,
    Fut: Future<Output = T> + 'static,
{
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (first, second) = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::default();
        let endpoint = H3ClientEndpoint::spawn(&context, config.tls().secure_random())
            .expect("the endpoint starts");
        let handle = endpoint
            .connect(addr, localhost(), config, &settings)
            .expect("the connect starts");
        let first = first(handle).await;
        let second = async {
            let handle = endpoint.connect(addr, localhost(), client_config(), &settings)?;
            handle.connected().await?;
            fetch(&handle, "/after").await.map(|fetched| fetched.status)
        }
        .await;
        (first, second)
    });
    let accepting = worker.handle().is_accepting();
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    (first, second, accepting)
}

#[test]
fn a_request_callback_that_panics_loses_only_its_session() {
    let (server, addr) = echo_server();
    let ((submitted, closed), second, accepting) =
        after_a_panic(addr, client_config(), |handle| async move {
            handle.connected().await.expect("the handshake completes");
            let mut head = request("GET", "/panics", true);
            head.set_egress_headers_callback(|_| panic!("the request's head callback panics"));
            let submitted = handle
                .reserve_request()
                .expect("a slot")
                .submit_exclusive(
                    head,
                    HttpIngressBody::header_only(),
                    CancellationToken::never(),
                )
                .await
                .err()
                .map(|error| (error.code(), kind_of(&error)));
            (submitted, handle.closed().await.err())
        });
    assert_eq!(
        submitted,
        Some((HttpErrorCode::DROPPED, Some(H3FailureKind::SessionLost)))
    );
    assert_eq!(
        closed.as_ref().and_then(kind_of),
        Some(H3FailureKind::SessionLost)
    );
    assert_eq!(second.expect("the next connection works"), 200);
    assert!(accepting, "the worker stays open");
    server.force_stop().expect("the server stops");
}

/// An observer whose `capacity_released`, which runs from the driver's stream callback, panics.
struct PanicsOnRelease;

impl OwnedUpstreamObserver for PanicsOnRelease {
    fn capacity_released(&self, _stream: StreamId) {
        panic!("the observer panics");
    }
}

#[test]
fn an_observer_that_panics_in_a_driver_callback_loses_only_its_session() {
    let (server, addr) = echo_server();
    let ((fetched, closed), second, accepting) =
        after_a_panic(addr, client_config(), |handle| async move {
            handle.connected().await.expect("the handshake completes");
            handle
                .set_observer(Rc::new(PanicsOnRelease))
                .expect("the observer installs");
            let fetched = fetch(&handle, "/first").await.map(|fetched| fetched.status);
            (fetched, handle.closed().await.err())
        });
    assert_eq!(
        fetched.expect("the response arrives before its stream closes"),
        200
    );
    assert_eq!(
        closed.as_ref().and_then(kind_of),
        Some(H3FailureKind::SessionLost)
    );
    assert_eq!(second.expect("the next connection works"), 200);
    assert!(accepting, "the worker stays open");
    server.force_stop().expect("the server stops");
}

/// A certificate verifier that panics when it verifies the server's certificate.
#[derive(Debug)]
struct PanickingVerifier(CryptoProvider);

impl ServerCertVerifier for PanickingVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        panic!("the certificate verifier panics");
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// A request body whose first read panics, in the session's pull step.
struct PanicsOnRead;

impl HttpSource for PanicsOnRead {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(async { Err(HttpError::new(HttpErrorCode::INVALID_STATE_TRANSITION)) })
    }

    fn read_body_event(
        &mut self,
        _maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        panic!("the request body panics");
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {}
}

#[test]
fn an_upload_source_that_panics_loses_only_its_session() {
    let (server, addr) = echo_server();
    let ((failed, closed), second, accepting) =
        after_a_panic(addr, client_config(), |handle| async move {
            handle.connected().await.expect("the handshake completes");
            let submitted = handle
                .reserve_request()
                .expect("a slot")
                .submit_exclusive(
                    request("POST", "/panics", false),
                    HttpSourceHolder::new(Box::new(PanicsOnRead)),
                    CancellationToken::never(),
                )
                .await;
            let failed = match submitted {
                Ok(response) => read(response).await.err(),
                Err(error) => Some(error),
            };
            (failed, handle.closed().await.err())
        });
    let failed = failed.expect("the request fails");
    assert_eq!(failed.code(), HttpErrorCode::DROPPED);
    assert_eq!(kind_of(&failed), Some(H3FailureKind::SessionLost));
    assert_eq!(
        closed.as_ref().and_then(kind_of),
        Some(H3FailureKind::SessionLost)
    );
    assert_eq!(second.expect("the next connection works"), 200);
    assert!(accepting, "the worker stays open");
    server.force_stop().expect("the server stops");
}

#[test]
fn a_certificate_verifier_that_panics_fails_the_connect_as_a_lost_session() {
    let (server, addr) = echo_server();
    let mut tls = tls_config();
    tls.dangerous()
        .set_certificate_verifier(Arc::new(PanickingVerifier(provider())));
    let (connected, second, accepting) =
        after_a_panic(addr, client_config_from(tls), |handle| async move {
            handle.connected().await.err()
        });
    let error = connected.expect("the handshake fails");
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    assert_eq!(kind_of(&error), Some(H3FailureKind::SessionLost));
    assert_eq!(second.expect("the next connection works"), 200);
    assert!(accepting, "the worker stays open");
    server.force_stop().expect("the server stops");
}

/// A handler that answers each request with a 64 KiB body.
struct Answers64KiB;

impl HttpHandler for Answers64KiB {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        mut request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        Box::pin(async move {
            request.read_header_event().await?;
            let body = BufQueue::from_vec(vec![b'x'; 64 << 10], usize::MAX).map_err(internal)?;
            let response =
                HttpFixedSource::make_fixed_response(200, Some(body)).map_err(internal)?;
            Ok(HttpSourceHolder::new(Box::new(response)))
        })
    }
}

/// A UDP relay between one client and a server that forwards each datagram `delay` after it
/// arrives, so that the path's round trip is twice `delay`.
struct DelayRelay {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl DelayRelay {
    fn new(server: SocketAddr, delay: Duration) -> Self {
        let front = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a relay socket");
        let back = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a relay socket");
        back.connect(server)
            .expect("the relay addresses the server");
        for socket in [&front, &back] {
            socket
                .set_read_timeout(Some(Duration::from_millis(5)))
                .expect("a read timeout");
        }
        let addr = front.local_addr().expect("the relay's address");
        let (front, back) = (Arc::new(front), Arc::new(back));
        let client = Arc::new(Mutex::new(None));
        let stop = Arc::new(AtomicBool::new(false));
        let mut threads = {
            let (front, back, client) =
                (Arc::clone(&front), Arc::clone(&back), Arc::clone(&client));
            Self::delay_line(
                &stop,
                delay,
                move |buffer| {
                    let (len, from) = front.recv_from(buffer).ok()?;
                    *client.lock().expect("the client lock is sound") = Some(from);
                    Some(len)
                },
                move |datagram| {
                    let _ = back.send(datagram);
                },
            )
        };
        threads.extend(Self::delay_line(
            &stop,
            delay,
            move |buffer| back.recv(buffer).ok(),
            move |datagram| {
                let to = *client.lock().expect("the client lock is sound");
                if let Some(to) = to {
                    let _ = front.send_to(datagram, to);
                }
            },
        ));
        Self {
            addr,
            stop,
            threads,
        }
    }

    /// Starts a thread that takes datagrams from `receive` until `stop`, and one that hands each
    /// to `send` `delay` after it arrived, so that a burst keeps its spacing.
    fn delay_line(
        stop: &Arc<AtomicBool>,
        delay: Duration,
        mut receive: impl FnMut(&mut [u8]) -> Option<usize> + Send + 'static,
        send: impl Fn(&[u8]) + Send + 'static,
    ) -> Vec<std::thread::JoinHandle<()>> {
        let (tx, rx) = mpsc::channel::<(Instant, Vec<u8>)>();
        let stop = Arc::clone(stop);
        let receiver = std::thread::spawn(move || {
            let mut buffer = vec![0; 65536];
            while !stop.load(Ordering::SeqCst) {
                if let Some(len) = receive(&mut buffer) {
                    let _ = tx.send((Instant::now() + delay, buffer[..len].to_vec()));
                }
            }
        });
        let sender = std::thread::spawn(move || {
            for (due, datagram) in rx {
                std::thread::sleep(due.saturating_duration_since(Instant::now()));
                send(&datagram);
            }
        });
        vec![receiver, sender]
    }
}

impl Drop for DelayRelay {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// With the default settings, a 64 KiB response on a connection whose congestion window has
/// opened arrives in one round trip, although its HEADERS and DATA framing take the stream past
/// 64 KiB: the response's receive window holds the whole stream, so the server does not stop at
/// the window and wait a round trip for MAX_STREAM_DATA.
#[test]
fn a_64_kib_response_on_a_warm_connection_arrives_in_one_round_trip() {
    let listen = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let config = ServerConfig {
        shutdown_on_signals: Vec::new(),
        quic: Some(quic_listener(vec![listen])),
        ..ServerConfig::default()
    };
    let handlers: crate::server::HandlerFactory =
        Arc::new(|_| Rc::new(Answers64KiB) as HttpHandlerRef);
    let server = HttpServer::start(config, handlers, None).expect("the server starts");
    let delay = Duration::from_millis(50);
    let relay = DelayRelay::new(server.quic_addresses()[0], delay);
    let relay_addr = relay.addr;
    let worker = ManagedWorker::new(64).expect("a client worker");
    let warm = run(&worker.handle(), move |context| async move {
        let settings = H3ClientSettings::default();
        let (_endpoint, handle) =
            connect_with(&context, relay_addr, client_config(), &settings).await?;
        handle.connected().await?;
        // The first responses open the server's congestion window past one response.
        for _ in 0..3 {
            fetch(&handle, "/").await?;
        }
        let mut warm = Vec::new();
        for _ in 0..3 {
            let started = Instant::now();
            let fetched = fetch(&handle, "/").await?;
            warm.push((started.elapsed(), fetched.status, fetched.body.len()));
        }
        Ok::<_, HttpError>(warm)
    })
    .expect("every request succeeds");
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    drop(relay);
    server.force_stop().expect("the server stops");
    assert!(
        warm.iter()
            .all(|&(_, status, len)| (status, len) == (200, 64 << 10)),
        "every response is whole: {warm:?}"
    );
    // A response that waits for MAX_STREAM_DATA crosses the relay four times in turn (request,
    // first window, credit, tail), each crossing at least `delay` long, so it takes at least two
    // round trips; the threshold sits just under that floor. The fastest of three rides out a
    // one-off stall, not a host slowed throughout.
    let rtt = 2 * delay;
    let fastest = warm.iter().map(|&(elapsed, ..)| elapsed).min();
    assert!(
        fastest.expect("three responses") < rtt * 19 / 10,
        "warm 64 KiB responses took {warm:?} on a {rtt:?} round trip"
    );
}

/// The queues a tunnel's hooks and its task share on the worker. The session owns neither,
/// and each side wakes the other through the waker its last poll left.
#[derive(Default)]
struct TunnelQueues {
    outgoing: VecDeque<Bytes>,
    received: Vec<Bytes>,
    datagram_waker: Option<Waker>,
    task_waker: Option<Waker>,
    max_size: usize,
    refused: usize,
}

struct TunnelHooks(Rc<RefCell<TunnelQueues>>);

impl OwnedH3DatagramHooks for TunnelHooks {
    fn datagram_received(&mut self, payload: Bytes) {
        let waker = {
            let mut queues = self.0.borrow_mut();
            queues.received.push(payload);
            queues.task_waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn poll_datagrams(
        &mut self,
        context: &mut Context<'_>,
        sink: &mut dyn OwnedDatagramSink,
    ) -> Poll<()> {
        let mut queues = self.0.borrow_mut();
        queues.max_size = sink.max_size();
        while let Some(payload) = queues.outgoing.front().cloned() {
            // Context ID 0 rides as a part of its own, so the payload is not copied.
            match sink.push_parts(&[Bytes::from_static(b"\x00"), payload]) {
                Ok(()) => {}
                Err(DatagramPushError::Full) => return Poll::Pending,
                Err(_) => queues.refused += 1,
            }
            queues.outgoing.pop_front();
        }
        queues.datagram_waker = Some(context.waker().clone());
        Poll::Pending
    }
}

/// An observer that records the peer address of each accepted connection.
struct PeerLog(Arc<Mutex<Vec<String>>>);

impl AcceptedConnectionObserver for PeerLog {
    fn on_accepted(&self, connection: &ConnectionInfo) {
        self.0
            .lock()
            .expect("the log lock is sound")
            .push(String::from_utf8_lossy(connection.peer_address.host()).into_owned());
    }
}

/// The owned client carries a CONNECT-UDP tunnel's datagrams against the server's echo
/// application over real UDP, from a bound source address. The tunnel goes in before the
/// handshake, the task holds its datagrams until it has read the 200, and several of them
/// come back while the tunnel stays open. Cancelling the request ends both datagram sides,
/// and the endpoint's stats delta covers the connection.
#[test]
fn a_bound_client_echoes_datagrams_through_a_tunnel_over_udp() {
    let addr = free_udp_address();
    let factory: OwnedApplicationFactory =
        Arc::new(|_, _| Ok(Rc::new(DatagramEcho) as Rc<dyn OwnedConnectionFactory>));
    let mut quic = quic_listener(vec![addr]);
    quic.h3 = H3ApplicationBuilder::new()
        .enable_extended_connect(true)
        .enable_datagrams(true);
    let peers = Arc::new(Mutex::new(Vec::new()));
    let config = ServerConfig {
        session: ServerSessionConfig {
            stream_read_timeout: Duration::ZERO,
            connection_idle_timeout: Duration::ZERO,
            write_timeout: Duration::ZERO,
            ..ServerSessionConfig::default()
        },
        shutdown_on_signals: Vec::new(),
        quic: Some(quic),
        connection_observer: Some(Arc::new(PeerLog(Arc::clone(&peers)))),
        ..ServerConfig::default()
    };
    let server = HttpServer::start_owned(config, factory, None).expect("the server starts");
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (status, received, max_size, refused, ends, stats) =
        run(&worker.handle(), move |context| async move {
            let settings = H3ClientSettings::builder()
                .enable_datagrams(true)
                .build()
                .map_err(internal)?;
            let config = client_config();
            let endpoint = H3ClientEndpoint::spawn(&context, config.tls().secure_random())?;
            // A source in the wrong family fails at the socket, before any connection.
            let mismatched = endpoint.connect_from(
                Some(IpAddr::from(Ipv6Addr::LOCALHOST)),
                addr,
                localhost(),
                Arc::clone(&config),
                &settings,
            );
            assert_eq!(
                mismatched.map(|_| ()).map_err(|error| error.code()),
                Err(HttpErrorCode::CONNECT_ERROR)
            );
            // 127.0.0.2 is a loopback source the server can tell from its own address.
            let handle = endpoint.connect_from(
                Some(IpAddr::from([127, 0, 0, 2])),
                addr,
                localhost(),
                config,
                &settings,
            )?;
            let queues = Rc::new(RefCell::new(TunnelQueues::default()));
            let mut head = request("CONNECT", "/.well-known/masque/udp/192.0.2.6/443/", false);
            head.headers_mut().set_upgrade_protocol(b"connect-udp");
            head.headers_mut().set_secure(true);
            head.headers_mut()
                .headers_mut()
                .add("capsule-protocol", "?1");
            let (upload, _producer) = upload_with(&mut head, Vec::new(), false)?;
            let tunnel = handle.reserve_request()?.submit_with_datagrams(
                head,
                upload,
                CancellationToken::never(),
                TunnelHooks(Rc::clone(&queues)),
            );
            let response = tunnel.submission.await?;
            let control = response.control.clone();
            let mut source = response.source.into_source_owner().into_source_holder();
            let mut head = source.read_header_event_unboxed().await?;
            let status = head.headers_mut().status_code().map_err(internal)?;

            // The tunnel's datagrams wait for the 2xx, then go through the hooks' queue.
            let payloads = [
                Bytes::from_static(b"ping"),
                Bytes::from(vec![7u8; 512]),
                Bytes::from_static(b"last"),
            ];
            let waker = {
                let mut queues = queues.borrow_mut();
                queues.outgoing.extend(payloads.iter().cloned());
                queues.datagram_waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
            let wanted = payloads.len();
            let waiting = Rc::clone(&queues);
            poll_fn(move |context| {
                let mut queues = waiting.borrow_mut();
                if queues.received.len() >= wanted {
                    Poll::Ready(())
                } else {
                    queues.task_waker = Some(context.waker().clone());
                    Poll::Pending
                }
            })
            .await;
            let (received, max_size, refused) = {
                let queues = queues.borrow();
                (queues.received.clone(), queues.max_size, queues.refused)
            };

            control.cancel(HttpError::with_message(
                HttpErrorCode::CANCEL,
                b"the tunnel is done",
            ));
            let ends = (
                tunnel.ends.send_ended().await.map_err(|e| e.code()),
                tunnel.ends.receive_ended().await.map_err(|e| e.code()),
            );
            handle.close_when_idle()?;
            handle.closed().await?;
            let mut delta = StatsDelta::default();
            endpoint.take_stats(&mut delta);
            let stats = (
                delta.counters.connections_opened,
                delta.counters.packets_sent,
                delta.counters.datagrams_received,
                delta.counters.conn.datagram_send_dropped,
                delta.counters.conn.datagram_recv_dropped,
                delta.counters.contained_panics,
            );
            Ok::<_, HttpError>((status, received, max_size, refused, ends, stats))
        })
        .expect("the tunnel finishes");
    assert_eq!(status, 200);
    assert_eq!(
        received,
        [
            Bytes::from_static(b"\x00ping"),
            Bytes::from([&[0u8][..], &vec![7u8; 512]].concat()),
            Bytes::from_static(b"\x00last"),
        ],
        "each datagram came back whole, context first"
    );
    assert!(max_size > 512, "the sink offered {max_size} bytes");
    assert_eq!(refused, 0);
    assert_eq!(
        ends,
        (Err(HttpErrorCode::CANCEL), Err(HttpErrorCode::CANCEL)),
        "the cancellation ended both sides"
    );
    let (opened, sent, datagrams, send_dropped, recv_dropped, panics) = stats;
    assert_eq!(
        opened, 1,
        "the refused source did not leave a connection behind"
    );
    assert!(sent > 0 && datagrams > 0, "the delta covers the traffic");
    assert_eq!((send_dropped, recv_dropped, panics), (0, 0, 0));
    assert_eq!(
        *peers.lock().expect("the log lock is sound"),
        ["127.0.0.2"],
        "the server saw the bound source"
    );
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    server.force_stop().expect("the server stops");
}
