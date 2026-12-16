/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The owned client session, over loopback TCP and
//! adopted transports, against a hyper origin and scripted peers, on a
//! `RuntimeOwner` worker that must quiesce without forcing.

use std::cell::Cell;
use std::convert::Infallible;
use std::future::Future;
use std::future::poll_fn;
use std::io::ErrorKind;
use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
#[cfg(panic = "unwind")]
use std::panic::AssertUnwindSafe;
#[cfg(panic = "unwind")]
use std::panic::catch_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::rc::Weak;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt;
use http_body_util::Full;
use http_body_util::StreamBody;
use http_body_util::combinators::BoxBody;
use hyper::body::Frame;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::TokioIo;
use roxygen_codec::CodecSetting;
use roxygen_core::buf_queue::BufQueue;
use roxygen_core::connection::TransportEndpoint;
use roxygen_core::connection::TransportSecurity;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpBodyEventKind;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::fixed_source::HttpFixedSource;
use roxygen_core::http::CodecProtocol;
use roxygen_core::http::HttpHeaderSize;
use roxygen_core::http::HttpMethod;
use roxygen_core::message::SocketAddress;
use roxygen_core::source::HttpSource;
use roxygen_core::source::LocalSourceFuture;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_http2::hpack::HeaderCodecStats;
use roxygen_http2::hpack::HeaderIndexingStrategy;
use roxygen_http2::hpack::HeaderName;
use roxygen_runtime::cancellation::CancellationSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::managed::RuntimeConfig;
use roxygen_runtime::managed::RuntimeHandle;
use roxygen_runtime::managed::RuntimeOwner;
use roxygen_runtime::worker::WorkerContext;
use roxygen_runtime::worker::WorkerHandle;
use roxygen_runtime::worker::WorkerPollStats;
use roxygen_session::experimental::OwnedRequestProgressExt;
use roxygen_session::experimental::PingProbeConfig;
use roxygen_session::http2::stats::Http2SessionStats;
use roxygen_session::session::LifecycleObserver;
use roxygen_session::session::RequestReservation;
use roxygen_transport::byte_stream::ByteStreamLimits;
use roxygen_transport::established::EstablishedIo;
use roxygen_transport::established::adopt_local;
use roxygen_transport::tcp::TcpTransport;
use roxygen_transport::tls::TlsClientOptions;

use crate::connector::ClientAttachOptions;
use crate::connector::ClientSession;
use crate::connector::ClientTransportOptions;
use crate::connector::ConnectionParams;
use crate::connector::HttpConnector;
use crate::connector::IdentityValidation;
use crate::connector::SessionParams;
use crate::integration_tests::start_tls_server;
use crate::owned::OwnedClientPullThroughBody;
use crate::owned::OwnedClientReservation;
use crate::owned::OwnedClientSession;
use crate::owned::OwnedHttpSessionPool;
use crate::pool::PoolParams;

const TIMEOUT: Duration = Duration::from_secs(10);
const UPLOAD: usize = 128 * 1024;
const LARGE: usize = 300_000;
const ENABLE_PUSH: u16 = 2;
const MAX_CONCURRENT_STREAMS: u16 = 3;
/// The protocols of the sessions that `OwnedClientSession` dials.
const DIALED: &[CodecProtocol] = &[
    CodecProtocol::Http11,
    CodecProtocol::Http2,
    #[cfg(all(target_os = "linux", feature = "http3"))]
    CodecProtocol::Http3,
];
/// `/slow` streams `SLOW_CHUNKS` chunks of `chunk` this far apart.
const CHUNK_GAP: Duration = Duration::from_millis(40);
const SLOW_CHUNKS: usize = 10;

fn wait<Work: Future>(work: Work) -> Work::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime")
        .block_on(async {
            tokio::time::timeout(TIMEOUT, work)
                .await
                .expect("bounded scenario")
        })
}

/// Runs `factory` on a one-worker runtime, then quiesces it: every session
/// the scenario left must close without a forced worker.
fn run_on_worker<Output, Factory, Work>(factory: Factory) -> Output
where
    Output: Send + 'static,
    Factory: FnOnce(WorkerContext) -> Work + Send + 'static,
    Work: Future<Output = Output> + 'static,
{
    let mut owner = RuntimeOwner::start(RuntimeConfig {
        workers: 1,
        command_capacity: 4,
    })
    .expect("owner starts");
    let runtime = owner.handle();
    let worker = runtime.worker(0).expect("worker exists");
    let result =
        wait(worker.call_local(factory).expect("scenario admitted")).expect("scenario ends");
    wait(runtime.quiesce(TIMEOUT)).expect("all scopes joined");
    assert_eq!(owner.join().expect("physical join").workers_forced, 0);
    result
}

/// Every session timer disabled explicitly.
fn untimed() -> SessionParams {
    SessionParams {
        stream_read_timeout: Some(Duration::ZERO),
        connection_read_timeout: Some(Duration::ZERO),
        write_timeout: Some(Duration::ZERO),
        ..SessionParams::default()
    }
}

fn plaintext(protocol: CodecProtocol) -> ConnectionParams {
    ConnectionParams {
        plaintext_protocol: protocol,
        ..ConnectionParams::default()
    }
}

fn socket_address(address: SocketAddr) -> SocketAddress {
    SocketAddress::new(address.ip().to_string(), address.port())
}

fn endpoint(address: SocketAddr) -> TransportEndpoint {
    TransportEndpoint::Socket(socket_address(address))
}

/// Polls `ready` every millisecond until it holds.
async fn until(mut ready: impl FnMut() -> bool) {
    while !ready() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Waits for a message from a peer thread.
async fn received<T>(channel: &mpsc::Receiver<T>) -> T {
    loop {
        match channel.try_recv() {
            Ok(value) => return value,
            Err(mpsc::TryRecvError::Empty) => tokio::time::sleep(Duration::from_millis(1)).await,
            Err(mpsc::TryRecvError::Disconnected) => panic!("the peer thread ended early"),
        }
    }
}

type OriginBody = BoxBody<Bytes, Infallible>;

fn full(body: impl Into<Bytes>) -> OriginBody {
    Full::new(body.into()).boxed()
}

fn large_body() -> Vec<u8> {
    (0..LARGE).map(|index| (index % 251) as u8).collect()
}

/// The origin's routes for the `Exchange` requests.
async fn respond(
    request: hyper::Request<Incoming>,
) -> Result<hyper::Response<OriginBody>, Infallible> {
    let response = hyper::Response::builder();
    let response = match request.uri().path() {
        // hyper's HTTP/2 server would send a HEAD response's body.
        "/fixed" if request.method() == hyper::Method::HEAD => response
            .status(200)
            .header("x-route", "fixed")
            .header("content-length", "10")
            .body(full(Bytes::new())),
        "/fixed" => response
            .status(200)
            .header("x-route", "fixed")
            .body(full("fixed body")),
        "/echo" => {
            let method = request.method().to_string();
            let body = request
                .into_body()
                .collect()
                .await
                .expect("the upload arrives")
                .to_bytes();
            response
                .status(201)
                .header("x-method", method)
                .header("x-request-bytes", body.len().to_string())
                .body(full(body))
        }
        "/stream" => {
            let mut trailers = hyper::HeaderMap::new();
            trailers.insert("x-trailer", hyper::header::HeaderValue::from_static("done"));
            let frames: Vec<Result<Frame<Bytes>, Infallible>> = vec![
                Ok(Frame::data(Bytes::from_static(b"one"))),
                Ok(Frame::data(Bytes::from_static(b"two"))),
                Ok(Frame::data(Bytes::from_static(b"three"))),
                Ok(Frame::trailers(trailers)),
            ];
            // hyper's HTTP/1.1 server sends only the trailers `Trailer` names.
            response
                .status(200)
                .header("trailer", "x-trailer")
                .body(StreamBody::new(futures::stream::iter(frames)).boxed())
        }
        "/empty" => response.status(204).body(full(Bytes::new())),
        "/large" => response.status(200).body(full(large_body())),
        "/slow" => {
            let chunks = futures::stream::unfold(0, |sent| async move {
                if sent == SLOW_CHUNKS {
                    return None;
                }
                tokio::time::sleep(CHUNK_GAP).await;
                Some((
                    Ok::<_, Infallible>(Frame::data(Bytes::from_static(b"chunk"))),
                    sent + 1,
                ))
            });
            response.status(200).body(StreamBody::new(chunks).boxed())
        }
        "/hang" => return std::future::pending().await,
        _ => response.status(404).body(full(Bytes::new())),
    };
    Ok(response.expect("valid origin response"))
}

async fn serve(stream: tokio::net::TcpStream, protocol: CodecProtocol) {
    let io = TokioIo::new(stream);
    // The tests ignore the error that ends a connection that the client resets.
    if protocol == CodecProtocol::Http2 {
        let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(io, service_fn(respond))
            .await;
    } else {
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(io, service_fn(respond))
            .await;
    }
}

/// A hyper origin on its own thread, serving `protocol` (HTTP/2 with prior
/// knowledge) on loopback until dropped. For HTTP/3 it is an `HttpServer`
/// that serves `/fixed` and `/hang` on its QUIC listener.
struct Origin {
    address: SocketAddr,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    #[cfg(all(target_os = "linux", feature = "http3"))]
    http3: Option<roxygen_server::server::HttpServer>,
}

impl Origin {
    fn start(protocol: CodecProtocol) -> Self {
        #[cfg(all(target_os = "linux", feature = "http3"))]
        if protocol == CodecProtocol::Http3 {
            let server = http3::origin();
            return Self {
                address: server.quic_addresses()[0],
                stop: None,
                thread: None,
                http3: Some(server),
            };
        }
        let listener = TcpListener::bind("127.0.0.1:0").expect("origin binds");
        listener.set_nonblocking(true).expect("nonblocking origin");
        let address = listener.local_addr().expect("origin address");
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("origin runtime")
                .block_on(async move {
                    let listener =
                        tokio::net::TcpListener::from_std(listener).expect("origin listener");
                    let mut connections = tokio::task::JoinSet::new();
                    tokio::pin!(stopped);
                    loop {
                        tokio::select! {
                            _ = &mut stopped => break,
                            accepted = listener.accept() => {
                                let (stream, _) = accepted.expect("origin accepts");
                                connections.spawn(serve(stream, protocol));
                            }
                        }
                    }
                    connections.shutdown().await;
                });
        });
        Self {
            address,
            stop: Some(stop),
            thread: Some(thread),
            #[cfg(all(target_os = "linux", feature = "http3"))]
            http3: None,
        }
    }
}

impl Drop for Origin {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// One exchange with the origin. `TABLE` holds the ones compared between
/// session types.
#[derive(Clone, Copy, Debug)]
enum Exchange {
    Fixed,
    Echo,
    Stream,
    Empty,
    Head,
    Large,
    Hang,
    Slow,
}

impl Exchange {
    const TABLE: [Self; 6] = [
        Self::Fixed,
        Self::Echo,
        Self::Stream,
        Self::Empty,
        Self::Head,
        Self::Large,
    ];

    /// The request's head, with `Host` (and `TE: trailers` for the trailered
    /// route), and the rest of its source.
    async fn request(self) -> (HttpHeaderEvent, HttpSourceHolder) {
        let (method, path, body) = match self {
            Self::Fixed => (HttpMethod::Get, "/fixed", None),
            Self::Echo => (HttpMethod::Post, "/echo", Some(vec![0x5a; UPLOAD])),
            Self::Stream => (HttpMethod::Get, "/stream", None),
            Self::Empty => (HttpMethod::Get, "/empty", None),
            Self::Head => (HttpMethod::Head, "/fixed", None),
            Self::Large => (HttpMethod::Get, "/large", None),
            Self::Hang => (HttpMethod::Get, "/hang", None),
            Self::Slow => (HttpMethod::Get, "/slow", None),
        };
        let body = body.map(|bytes: Vec<u8>| {
            BufQueue::copy_from_slice(&bytes, bytes.len()).expect("bounded upload")
        });
        let mut source = HttpSourceHolder::new(Box::new(
            HttpFixedSource::make_fixed_request(path, method, body).expect("valid request"),
        ));
        let mut head = source.read_header_event().await.expect("request head");
        let headers = head.headers_mut().headers_mut();
        headers.add("host", "origin.example");
        if matches!(self, Self::Stream) {
            headers.add("te", "trailers");
        }
        let body = if head.eom() {
            HttpSourceHolder::empty()
        } else {
            source
        };
        (head, body)
    }
}

/// A response as its reader received it, without the origin's `Date`.
#[derive(Debug, Default, PartialEq)]
struct Received {
    status: Option<u16>,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
    body: Vec<u8>,
    trailers: Vec<(Vec<u8>, Vec<u8>)>,
    error: Option<HttpErrorCode>,
    sequence: u64,
}

impl Received {
    /// Records a response head's status and headers, without the origin's
    /// `Date`.
    fn head(&mut self, head: &HttpHeaderEvent) {
        self.status = head.headers().response_status();
        head.headers().headers().for_each(|name, value| {
            if !name.eq_ignore_ascii_case(b"date") {
                self.headers.push((name.to_vec(), value.to_vec()));
            }
        });
    }

    /// Records a body event's bytes and trailers.
    fn body_event(&mut self, event: &HttpBodyEvent) {
        if let Some(bytes) = event.as_body() {
            self.body
                .extend_from_slice(&bytes.coalesce(bytes.chain_length()).expect("bounded body"));
        }
        if let HttpBodyEventKind::Trailers(trailers) = event.kind() {
            trailers.for_each(|name, value| {
                self.trailers.push((name.to_vec(), value.to_vec()));
            });
        }
    }
}

async fn read(source: &mut HttpSourceHolder) -> Received {
    let mut received = Received::default();
    let head = match source.read_header_event().await {
        Ok(head) => head,
        Err(error) => {
            received.error = Some(error.code());
            return received;
        }
    };
    received.head(&head);
    let mut eom = head.eom();
    while !eom {
        match source.read_body_event(u32::MAX).await {
            Ok(event) => {
                received.body_event(&event);
                eom = event.eom();
            }
            Err(error) => {
                received.error = Some(error.code());
                break;
            }
        }
    }
    received
}

async fn reserve_uniplex(session: &ClientSession) -> RequestReservation {
    loop {
        if let Ok(reservation) = session.reserve_request() {
            return reservation;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn reserve_owned(session: &OwnedClientSession) -> OwnedClientReservation {
    loop {
        if let Ok(reservation) = session.reserve_request() {
            return reservation;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Connects an owned session for `protocol`. An HTTP/3 session has default
/// settings and ignores `session`.
async fn connect_owned(
    context: &WorkerContext,
    address: SocketAddr,
    protocol: CodecProtocol,
    session: SessionParams,
) -> OwnedClientSession {
    #[cfg(all(target_os = "linux", feature = "http3"))]
    if protocol == CodecProtocol::Http3 {
        return http3::connect(context, address, http3::Dial::default())
            .await
            .expect("owned session connects");
    }
    OwnedClientSession::connect(
        context,
        socket_address(address),
        TIMEOUT,
        plaintext(protocol),
        session,
        CancellationToken::never(),
    )
    .await
    .expect("owned session connects")
}

/// One exchange on an owned session, read to its end.
async fn exchange(session: &OwnedClientSession, exchange: Exchange) -> Received {
    let (head, body) = exchange.request().await;
    let response = reserve_owned(session)
        .await
        .submit(head, body, CancellationToken::never())
        .await
        .expect("request is committed");
    let mut source = response.source.into_source_owner().into_source_holder();
    let mut received = read(&mut source).await;
    received.sequence = response.sequence;
    received
}

async fn close(session: &OwnedClientSession) {
    session.close_when_idle().expect("owned session drains");
    session.wait_closed().await.expect("owned session closes");
}

/// Every exchange of the table, in order, on one uniplex `ClientSession`.
async fn through_client_session(
    context: &WorkerContext,
    address: SocketAddr,
    protocol: CodecProtocol,
) -> Vec<Received> {
    let session = HttpConnector::connect(
        context,
        socket_address(address),
        TIMEOUT,
        plaintext(protocol),
        untimed(),
        CancellationToken::never(),
    )
    .await
    .expect("client session connects");
    let mut table = Vec::new();
    for exchange in Exchange::TABLE {
        let (head, body) = exchange.request().await;
        let reservation = reserve_uniplex(&session).await;
        let mut response = session
            .send_reserved_request_with_headers(head, body, reservation, CancellationToken::never())
            .expect("request is committed");
        let mut received = read(&mut response.source).await;
        received.sequence = response.sequence_number;
        table.push(received);
    }
    session.close_when_idle().expect("client session drains");
    session.wait_closed().await.expect("client session closes");
    table
}

/// The same exchanges on one owned session.
async fn through_owned_session(
    context: &WorkerContext,
    address: SocketAddr,
    protocol: CodecProtocol,
) -> Vec<Received> {
    let session = connect_owned(context, address, protocol, untimed()).await;
    let mut table = Vec::new();
    for entry in Exchange::TABLE {
        table.push(exchange(&session, entry).await);
    }
    close(&session).await;
    table
}

#[test]
fn responses_equal_the_uniplex_client_session_s_over_http1_and_http2() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let (uniplex, owned) = run_on_worker(move |context| async move {
            (
                through_client_session(&context, address, protocol).await,
                through_owned_session(&context, address, protocol).await,
            )
        });
        assert_eq!(owned, uniplex, "{protocol:?}");
        assert_eq!(
            owned
                .iter()
                .map(|received| (
                    received.status,
                    received.body.len(),
                    received.trailers.len(),
                    received.error,
                    received.sequence,
                ))
                .collect::<Vec<_>>(),
            [
                (Some(200), 10, 0, None, 0),
                (Some(201), UPLOAD, 0, None, 1),
                (Some(200), 11, 1, None, 2),
                (Some(204), 0, 0, None, 3),
                (Some(200), 0, 0, None, 4),
                (Some(200), LARGE, 0, None, 5),
            ],
            "{protocol:?}: every exchange of the table is served"
        );
    }
}

#[test]
fn an_attached_transport_serves_exchanges_and_reports_its_connection() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let stream = tokio::net::TcpStream::connect(address)
                .await
                .expect("application connector");
            let local = endpoint(stream.local_addr().expect("local address"));
            let transport = adopt_local(
                &context,
                EstablishedIo::new(stream, local.clone(), endpoint(address), None),
                ByteStreamLimits::new(4096, 4096, 8).expect("bounded transport"),
            )
            .expect("I/O adopted");
            let mut options = ClientAttachOptions::new(protocol, TransportSecurity::Plaintext);
            options.session = untimed();
            let session = OwnedClientSession::attach(&context, transport, options)
                .expect("owned session attaches");
            let metadata = session.connection_context();
            let received = exchange(&session, Exchange::Large).await;
            let observed = (
                session.protocol(),
                metadata.local_endpoint() == &local,
                metadata.peer_endpoint() == &endpoint(address),
                metadata.security(),
                received.status,
                received.body == large_body(),
            );
            close(&session).await;
            observed
        });
        assert_eq!(
            observed,
            (
                protocol,
                true,
                true,
                TransportSecurity::Plaintext,
                Some(200),
                true
            )
        );
    }
}

#[test]
fn owned_http2_accepts_default_and_explicit_session_timers() {
    let origin = Origin::start(CodecProtocol::Http2);
    let address = origin.address;
    run_on_worker(move |context| async move {
        for params in [
            SessionParams::default(),
            SessionParams {
                stream_read_timeout: Some(TIMEOUT),
                connection_read_timeout: Some(TIMEOUT),
                write_timeout: Some(TIMEOUT),
                ..SessionParams::default()
            },
        ] {
            for attached in [false, true] {
                let session = if attached {
                    attach_to_origin(
                        &context,
                        address,
                        CodecProtocol::Http2,
                        params.clone(),
                        CancellationToken::never(),
                    )
                    .await
                } else {
                    connect_owned(&context, address, CodecProtocol::Http2, params.clone()).await
                };
                let response = exchange(&session, Exchange::Fixed).await;
                assert_eq!(response.status, Some(200));
                assert_eq!(response.body, b"fixed body");
                assert_eq!(response.error, None);
                close(&session).await;
            }
        }
    });
}

#[test]
fn owned_http2_times_out_a_response_head_and_keeps_the_connection_usable() {
    let origin = Origin::start(CodecProtocol::Http2);
    let address = origin.address;
    run_on_worker(move |context| async move {
        for attached in [false, true] {
            let params = SessionParams {
                stream_read_timeout: Some(Duration::from_secs(1)),
                connection_read_timeout: Some(TIMEOUT),
                write_timeout: Some(TIMEOUT),
                ..SessionParams::default()
            };
            let session = if attached {
                attach_to_origin(
                    &context,
                    address,
                    CodecProtocol::Http2,
                    params,
                    CancellationToken::never(),
                )
                .await
            } else {
                connect_owned(&context, address, CodecProtocol::Http2, params).await
            };
            let stalled = exchange(&session, Exchange::Hang).await;
            assert_eq!(stalled.status, None);
            assert_eq!(stalled.error, Some(HttpErrorCode::READ_TIMEOUT));
            let next = exchange(&session, Exchange::Fixed).await;
            assert_eq!(next.status, Some(200));
            assert_eq!(next.body, b"fixed body");
            assert_eq!(next.error, None);
            close(&session).await;
        }
    });
}

#[test]
fn owned_http1_accepts_session_timers_and_times_out_a_response_head() {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    run_on_worker(move |context| async move {
        for params in [
            SessionParams::default(),
            SessionParams {
                stream_read_timeout: Some(TIMEOUT),
                connection_read_timeout: Some(TIMEOUT),
                write_timeout: Some(TIMEOUT),
                ..SessionParams::default()
            },
        ] {
            let session = connect_owned(&context, address, CodecProtocol::Http11, params).await;
            let response = exchange(&session, Exchange::Fixed).await;
            assert_eq!(response.status, Some(200));
            assert_eq!(response.body, b"fixed body");
            assert_eq!(response.error, None);
            close(&session).await;
        }
        // A stalled response fails with READ_TIMEOUT and ends the session, since an
        // HTTP/1.1 exchange cannot be reset alone.
        let params = SessionParams {
            stream_read_timeout: Some(Duration::from_secs(1)),
            connection_read_timeout: Some(TIMEOUT),
            write_timeout: Some(TIMEOUT),
            ..SessionParams::default()
        };
        let session = connect_owned(&context, address, CodecProtocol::Http11, params).await;
        let stalled = exchange(&session, Exchange::Hang).await;
        assert_eq!(stalled.status, None);
        assert_eq!(stalled.error, Some(HttpErrorCode::READ_TIMEOUT));
        assert_eq!(
            session.wait_closed().await.err().map(|error| error.code()),
            Some(HttpErrorCode::READ_TIMEOUT)
        );
    });
}

#[test]
fn http1_capacity_is_one() {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    let observed = run_on_worker(move |context| async move {
        let session = connect_owned(&context, address, CodecProtocol::Http11, untimed()).await;
        let mut capacities = vec![session.available_capacity()];
        let mut idle = vec![session.is_idle()];
        let reservation = session.reserve_request().expect("the slot is free");
        capacities.push(session.available_capacity());
        idle.push(session.is_idle());
        let refused = session.reserve_request().err().map(|error| error.code());
        let (head, body) = Exchange::Fixed.request().await;
        let response = reservation
            .submit(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let status = read(&mut response.source.into_source_owner().into_source_holder())
            .await
            .status;
        until(|| session.is_idle()).await;
        capacities.push(session.available_capacity());
        close(&session).await;
        (capacities, idle, refused, status)
    });
    assert_eq!(
        observed,
        (
            vec![1, 0, 1],
            vec![true, false],
            Some(HttpErrorCode::REFUSED_STREAM),
            Some(200)
        ),
        "the slot is taken while reserved and returned once the exchange ends"
    );
}

fn frame(kind: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
    let length = u32::try_from(payload.len())
        .expect("small frame")
        .to_be_bytes();
    let mut frame = vec![length[1], length[2], length[3], kind, flags, 0, 0, 0, 0];
    frame.extend_from_slice(payload);
    frame
}

/// Reads one frame: its type, flags and payload; `None` at EOF or a reset.
fn read_frame(stream: &mut TcpStream) -> Option<(u8, u8, Vec<u8>)> {
    let mut header = [0; 9];
    stream.read_exact(&mut header).ok()?;
    let length = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
    let mut payload = vec![0; length];
    stream.read_exact(&mut payload).ok()?;
    Some((header[3], header[4], payload))
}

const SETTINGS: u8 = 4;
const GOAWAY: u8 = 7;
const ACK: u8 = 1;

fn settings_list(payload: &[u8]) -> Vec<(u16, u32)> {
    payload
        .as_chunks::<6>()
        .0
        .iter()
        .map(|setting| {
            (
                u16::from_be_bytes([setting[0], setting[1]]),
                u32::from_be_bytes([setting[2], setting[3], setting[4], setting[5]]),
            )
        })
        .collect()
}

/// A raw HTTP/2 peer that reads the client's preface and SETTINGS. For each
/// limit received on `advertise`, it sends SETTINGS with that
/// `MAX_CONCURRENT_STREAMS` and reports when the client has acknowledged it.
/// Once `advertise` closes, it reads until the client's GOAWAY or EOF.
fn settings_peer() -> (SocketAddr, mpsc::Sender<u32>, mpsc::Receiver<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("peer binds");
    let address = listener.local_addr().expect("peer address");
    let (advertise, limits) = mpsc::channel::<u32>();
    let (acknowledged, acknowledgments) = mpsc::channel();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("peer accepts");
        let mut preface = [0; 24];
        stream.read_exact(&mut preface).expect("client preface");
        while read_frame(&mut stream).expect("client SETTINGS").0 != SETTINGS {}
        stream
            .write_all(&frame(SETTINGS, ACK, &[]))
            .expect("peer acknowledges");
        for limit in limits {
            let mut payload = MAX_CONCURRENT_STREAMS.to_be_bytes().to_vec();
            payload.extend_from_slice(&limit.to_be_bytes());
            stream
                .write_all(&frame(SETTINGS, 0, &payload))
                .expect("peer advertises");
            while read_frame(&mut stream).expect("client acknowledgment")
                != (SETTINGS, ACK, Vec::new())
            {}
            acknowledged.send(()).expect("the client waits");
        }
        while let Some((kind, _, _)) = read_frame(&mut stream) {
            if kind == GOAWAY {
                break;
            }
        }
    });
    (address, advertise, acknowledgments)
}

/// The owned HTTP/2 session's capacity, with `local` as its own outgoing
/// limit, before the peer's SETTINGS, after SETTINGS of 3 and of 5, with every
/// slot reserved, and once those reservations drop, plus the error for one
/// reservation too many.
fn http2_capacities(local: Option<u32>) -> (Vec<u32>, Option<HttpErrorCode>) {
    let (address, advertise, acknowledgments) = settings_peer();
    run_on_worker(move |context| async move {
        let session = connect_owned(
            &context,
            address,
            CodecProtocol::Http2,
            SessionParams {
                max_concurrent_outgoing_streams: local,
                ..untimed()
            },
        )
        .await;
        let mut capacities = vec![session.available_capacity()];
        for limit in [3, 5] {
            advertise.send(limit).expect("the peer listens");
            received(&acknowledgments).await;
            capacities.push(session.available_capacity());
        }
        let reservations: Vec<_> = (0..session.available_capacity())
            .map(|_| session.reserve_request().expect("a slot is free"))
            .collect();
        capacities.push(session.available_capacity());
        let refused = session.reserve_request().err().map(|error| error.code());
        drop(reservations);
        capacities.push(session.available_capacity());
        drop(advertise);
        close(&session).await;
        (capacities, refused)
    })
}

#[test]
fn http2_capacity_follows_the_peer_s_settings() {
    assert_eq!(
        [None, Some(4)].map(http2_capacities),
        [
            (vec![100, 3, 5, 0, 5], Some(HttpErrorCode::REFUSED_STREAM)),
            (vec![4, 3, 4, 0, 4], Some(HttpErrorCode::REFUSED_STREAM)),
        ]
    );
}

/// Reads one request head from `stream`; `None` at EOF first.
fn read_head(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut input = Vec::new();
    let mut buffer = [0; 1024];
    while !input.windows(4).any(|window| window == b"\r\n\r\n") {
        match stream.read(&mut buffer) {
            Ok(0) | Err(_) => return None,
            Ok(read) => input.extend_from_slice(&buffer[..read]),
        }
    }
    Some(input)
}

#[test]
fn a_connection_close_response_finishes_the_session() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("engine binds");
    let address = listener.local_addr().expect("engine address");
    let engine = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("engine accepts");
        read_head(&mut stream).expect("request head");
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .expect("engine answers");
        let mut rest = Vec::new();
        stream.read_to_end(&mut rest).expect("the client closes");
        rest
    });
    let observed = run_on_worker(move |context| async move {
        let session = connect_owned(&context, address, CodecProtocol::Http11, untimed()).await;
        let received = exchange(&session, Exchange::Fixed).await;
        let summary = session.wait_closed().await.expect("the session finishes");
        (
            received.status,
            received.body,
            summary.reset,
            session.is_finished(),
            session.available_capacity(),
        )
    });
    assert_eq!(observed, (Some(200), b"ok".to_vec(), false, true, 0));
    assert_eq!(
        engine.join().expect("engine ends"),
        b"",
        "no request follows"
    );
}

#[test]
fn cancelling_the_session_fails_its_exchange_and_closes_it() {
    for &protocol in DIALED {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let (head, body) = Exchange::Hang.request().await;
            let response = reserve_owned(&session)
                .await
                .submit(head, body, CancellationToken::never())
                .await
                .expect("request is committed");
            let closed = session.wait_closed();
            session.cancel();
            let head_error = read(&mut response.source.into_source_owner().into_source_holder())
                .await
                .error;
            let outcome = closed.await.err().map(|error| error.code());
            (head_error, outcome, session.is_finished())
        });
        assert_eq!(
            observed,
            (
                Some(HttpErrorCode::CORO_CANCELLED),
                Some(HttpErrorCode::CORO_CANCELLED),
                true
            ),
            "{protocol:?}"
        );
    }
}

/// The first SETTINGS that a client's HTTP/2 connection sends, read by a peer
/// that does not respond. The client then cancels.
fn first_settings(owned: bool) -> Vec<(u16, u32)> {
    let listener = TcpListener::bind("127.0.0.1:0").expect("peer binds");
    let address = listener.local_addr().expect("peer address");
    let (report, reports) = mpsc::channel();
    let peer = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("peer accepts");
        let mut preface = [0; 24];
        stream.read_exact(&mut preface).expect("client preface");
        let (kind, flags, payload) = read_frame(&mut stream).expect("client SETTINGS");
        assert_eq!((kind, flags), (SETTINGS, 0), "the preface's SETTINGS");
        report
            .send(settings_list(&payload))
            .expect("the client waits");
        while read_frame(&mut stream).is_some() {}
    });
    let settings = run_on_worker(move |context| async move {
        if owned {
            let session = connect_owned(&context, address, CodecProtocol::Http2, untimed()).await;
            let settings = received(&reports).await;
            session.cancel();
            let _ = session.wait_closed().await;
            settings
        } else {
            let session = HttpConnector::connect(
                &context,
                socket_address(address),
                TIMEOUT,
                plaintext(CodecProtocol::Http2),
                untimed(),
                CancellationToken::never(),
            )
            .await
            .expect("client session connects");
            let settings = received(&reports).await;
            session.cancel();
            let _ = session.wait_closed().await;
            settings
        }
    });
    peer.join().expect("peer ends");
    settings
}

#[test]
fn the_owned_http2_session_disables_push_where_the_client_session_enables_it() {
    let uniplex = first_settings(false);
    let owned = first_settings(true);
    assert!(uniplex.contains(&(ENABLE_PUSH, 1)), "{uniplex:?}");
    assert!(owned.contains(&(ENABLE_PUSH, 0)), "{owned:?}");
    let without_push = uniplex
        .iter()
        .map(|&(identifier, value)| {
            if identifier == ENABLE_PUSH {
                (identifier, 0)
            } else {
                (identifier, value)
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(owned, without_push, "nothing else differs");
}

/// How the engine's read ends when an owned session with or without
/// `non_abortive_close` is cancelled while its request waits for a response.
/// The session dialed, or attached a TCP transport that its caller dialed.
fn engine_read_after_cancel((attached, non_abortive_close): (bool, bool)) -> &'static str {
    let listener = TcpListener::bind("127.0.0.1:0").expect("engine binds");
    let address = listener.local_addr().expect("engine address");
    let (report, reports) = mpsc::channel();
    let engine = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("engine accepts");
        read_head(&mut stream).expect("request head");
        report.send(()).expect("the client waits");
        let mut buffer = [0; 64];
        match stream.read(&mut buffer) {
            Ok(0) => "fin",
            Err(error) if error.kind() == ErrorKind::ConnectionReset => "reset",
            other => panic!("unexpected engine read: {other:?}"),
        }
    });
    run_on_worker(move |context| async move {
        let session = SessionParams {
            non_abortive_close,
            ..untimed()
        };
        let session = if attached {
            let transport = TcpTransport::connect(
                &context,
                socket_address(address),
                ByteStreamLimits::new(64 * 1024, 64 * 1024, 8).expect("bounded transport"),
                TIMEOUT,
                CancellationToken::never(),
            )
            .await
            .expect("caller dials");
            let mut options =
                ClientAttachOptions::new(CodecProtocol::Http11, TransportSecurity::Plaintext);
            options.session = session;
            OwnedClientSession::attach(&context, transport, options)
                .expect("owned session attaches")
        } else {
            connect_owned(&context, address, CodecProtocol::Http11, session).await
        };
        let (head, body) = Exchange::Hang.request().await;
        let submission =
            reserve_owned(&session)
                .await
                .submit(head, body, CancellationToken::never());
        received(&reports).await;
        session.cancel();
        let _ = session.wait_closed().await;
        drop(submission);
    });
    engine.join().expect("engine ends")
}

#[test]
fn a_cancelled_session_resets_its_connection_by_default_and_ends_it_with_fin_when_non_abortive() {
    assert_eq!(
        [(false, false), (false, true), (true, false), (true, true)].map(engine_read_after_cancel),
        ["reset", "fin", "reset", "fin"],
        "connected, then attached; each without and with non_abortive_close"
    );
}

/// A submission's progress before the driver runs, its response's progress
/// once claimed, and the release of the response's capacity once read.
#[test]
fn submissions_and_responses_report_request_progress() {
    for &protocol in DIALED {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let mut observed = Vec::new();
            for _ in 0..2 {
                let (head, body) = Exchange::Fixed.request().await;
                let submission =
                    reserve_owned(&session)
                        .await
                        .submit(head, body, CancellationToken::never());
                let before = (
                    submission.request_unprocessed(),
                    submission.sequence_number(),
                );
                let response = submission.await.expect("request is committed");
                let claimed = (
                    response.request.request_unprocessed(),
                    response.request.sequence_number(),
                    response.sequence,
                );
                let status = read(&mut response.source.into_source_owner().into_source_holder())
                    .await
                    .status;
                until(|| response.request.capacity_released()).await;
                observed.push((before, claimed, status));
            }
            close(&session).await;
            observed
        });
        assert_eq!(
            observed,
            [
                ((false, None), (false, Some(0), 0), Some(200)),
                ((false, None), (false, Some(1), 1), Some(200)),
            ],
            "{protocol:?}"
        );
    }
}

/// A request reserved before `close_when_idle` is refused unprocessed when
/// submitted, and the drained session closes.
#[test]
fn a_drained_session_refuses_a_reserved_request_unprocessed() {
    for &protocol in DIALED {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let reservation = reserve_owned(&session).await;
            session.close_when_idle().expect("owned session drains");
            let (head, body) = Exchange::Fixed.request().await;
            let submission = reservation.submit(head, body, CancellationToken::never());
            let progress = (
                submission.request_unprocessed(),
                submission.sequence_number(),
            );
            let refused = submission.await.err().map(|error| error.code());
            let closed = session.wait_closed().await.is_ok();
            (progress, refused, closed)
        });
        assert_eq!(
            observed,
            ((true, Some(0)), Some(HttpErrorCode::REFUSED_STREAM), true),
            "{protocol:?}"
        );
    }
}

/// A request source whose head read a test scripts: ready, failing, or
/// pending until released, with the polls, stops and drops it saw.
#[derive(Clone, Copy)]
enum HeadMode {
    Ready,
    Failing,
    Pending,
}

#[derive(Default)]
struct HeadProbe {
    polls: Cell<usize>,
    stops: Cell<usize>,
    drops: Cell<usize>,
    released: Cell<bool>,
    waker: std::cell::RefCell<Option<std::task::Waker>>,
    on_poll: std::cell::RefCell<Option<Box<dyn FnOnce()>>>,
}

impl HeadProbe {
    fn release(&self) {
        self.released.set(true);
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }
}

struct ScriptedHead {
    probe: Rc<HeadProbe>,
    mode: HeadMode,
    head: Option<HttpHeaderEvent>,
    body: HttpFixedSource,
}

fn request_head(method: HttpMethod, path: &str, body: Option<usize>) -> HttpHeaderEvent {
    let mut message = roxygen_core::message::HttpMessage::new();
    message.set_method(method).expect("method");
    message.set_url(path, false).expect("path");
    message.set_http_version(1, 1);
    message.headers_mut().add("host", "origin.example");
    if let Some(length) = body {
        message
            .headers_mut()
            .add("content-length", length.to_string());
    }
    HttpHeaderEvent::new(message, body.is_none()).expect("head")
}

fn scripted_source(
    mode: HeadMode,
    method: HttpMethod,
    path: &str,
    body: Option<Vec<u8>>,
) -> (HttpSourceHolder, Rc<HeadProbe>) {
    let probe = Rc::new(HeadProbe::default());
    let head = request_head(method, path, body.as_ref().map(Vec::len));
    let bytes = body.unwrap_or_default();
    let source = ScriptedHead {
        probe: Rc::clone(&probe),
        mode,
        head: Some(head),
        body: HttpFixedSource::make_fixed_body(
            BufQueue::copy_from_slice(&bytes, bytes.len()).expect("bounded body"),
        ),
    };
    (HttpSourceHolder::new(Box::new(source)), probe)
}

fn get_source(mode: HeadMode) -> (HttpSourceHolder, Rc<HeadProbe>) {
    scripted_source(mode, HttpMethod::Get, "/fixed", None)
}

impl HttpSource for ScriptedHead {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        let probe = Rc::clone(&self.probe);
        let mode = self.mode;
        let mut head = self.head.take();
        Box::pin(poll_fn(move |context| {
            probe.polls.set(probe.polls.get() + 1);
            if let Some(hook) = probe.on_poll.borrow_mut().take() {
                hook();
            }
            match mode {
                HeadMode::Ready => Poll::Ready(Ok(head.take().expect("one head"))),
                HeadMode::Failing => Poll::Ready(Err(HttpError::with_message(
                    HttpErrorCode::TRANSPORT_READ_ERROR,
                    b"scripted head failure",
                ))),
                HeadMode::Pending if probe.released.get() => {
                    Poll::Ready(Ok(head.take().expect("one head")))
                }
                HeadMode::Pending => {
                    *probe.waker.borrow_mut() = Some(context.waker().clone());
                    Poll::Pending
                }
            }
        }))
    }

    fn read_body_event(
        &mut self,
        maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        self.body.read_body_event(maximum)
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {
        self.probe.stops.set(self.probe.stops.get() + 1);
    }
}

impl Drop for ScriptedHead {
    fn drop(&mut self) {
        self.probe.drops.set(self.probe.drops.get() + 1);
    }
}

/// Polls a submission once, outside the worker task that awaits it.
fn poll_once<Work: Future + Unpin>(work: &mut Work) -> Poll<Work::Output> {
    Pin::new(work).poll(&mut Context::from_waker(Waker::noop()))
}

/// A waker a test polls a submission with, apart from the task that runs the
/// scenario: it counts its wakes, and it can panic when woken.
struct HeadWake {
    wakes: AtomicUsize,
    panics: bool,
}

impl HeadWake {
    fn counting() -> Arc<Self> {
        Arc::new(Self {
            wakes: AtomicUsize::new(0),
            panics: false,
        })
    }

    #[cfg(panic = "unwind")]
    fn panicking() -> Arc<Self> {
        Arc::new(Self {
            wakes: AtomicUsize::new(0),
            panics: true,
        })
    }

    fn wakes(&self) -> usize {
        self.wakes.load(Ordering::SeqCst)
    }

    fn woke(&self) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        if self.panics {
            panic!("the head waker panics");
        }
    }
}

impl Wake for HeadWake {
    fn wake(self: Arc<Self>) {
        self.woke();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woke();
    }
}

/// Polls a submission with `wake`, so that a later wake is the submission's.
fn poll_with<Work: Future + Unpin>(work: &mut Work, wake: &Arc<HeadWake>) -> Poll<Work::Output> {
    Pin::new(work).poll(&mut Context::from_waker(&Waker::from(Arc::clone(wake))))
}

#[test]
fn a_source_submission_reads_its_head_and_submits_its_body() {
    for &protocol in DIALED {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let (source, probe) = get_source(HeadMode::Ready);
            let waits = crate::connector::head_wait_probe::snapshot();
            let mut submission = reserve_owned(&session)
                .await
                .submit_source(source, CancellationToken::never());
            let before = (
                submission.request_unprocessed(),
                submission.sequence_number(),
                submission.completion().is_some(),
                probe.polls.get(),
            );
            let response = (&mut submission).await.expect("request is committed");
            assert_eq!(
                submission.completion().is_some(),
                response.request.completion().is_some(),
                "the submission carries the exchange completion once submitted"
            );
            let built = crate::connector::head_wait_probe::snapshot().built - waits.built;
            let received =
                read(&mut response.source.into_source_owner().into_source_holder()).await;
            let completion = response.request.completion();
            if let Some(completion) = &completion {
                completion.wait().await.expect("the exchange is cleaned up");
            }
            // The session's own entry point reserves the slot itself.
            let (source, _) = get_source(HeadMode::Ready);
            let second = session
                .send_request(source, CancellationToken::never())
                .await
                .expect("the second request is committed");
            let second_sequence = second.sequence;
            let second_status = read(&mut second.source.into_source_owner().into_source_holder())
                .await
                .status;
            close(&session).await;
            (
                before,
                built,
                received.status,
                received.body,
                response.sequence,
                second_sequence,
                second_status,
                completion.is_some(),
            )
        });
        assert_eq!(
            observed,
            (
                (false, None, false, 0),
                0,
                Some(200),
                b"fixed body".to_vec(),
                0,
                1,
                Some(200),
                protocol != CodecProtocol::Http3
            ),
            "{protocol:?}: a ready head's first poll does not build a cancellation wait"
        );
    }
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let received = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let (source, probe) = scripted_source(
                HeadMode::Pending,
                HttpMethod::Post,
                "/echo",
                Some(vec![0x5a; UPLOAD]),
            );
            let mut submission = reserve_owned(&session)
                .await
                .submit_source(source, CancellationToken::never());
            assert!(poll_once(&mut submission).is_pending());
            probe.release();
            let response = submission.await.expect("the released head is submitted");
            let received =
                read(&mut response.source.into_source_owner().into_source_holder()).await;
            close(&session).await;
            (received.status, received.body.len(), probe.polls.get())
        });
        assert_eq!(received, (Some(201), UPLOAD, 2), "{protocol:?}");
    }
}

/// A caller cancellation while the head is pending, a head that fails, and a
/// cancellation requested inside the head's own poll, ready or failing: they
/// do not reach the driver, so they are not unprocessed, the source is
/// retired and the session serves the next request at the sequence the
/// failed one would have taken.
#[test]
fn a_source_head_that_fails_or_is_cancelled_was_never_submitted() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let mut observed = Vec::new();
            // The caller's token, while the head is pending.
            let cancellation = CancellationSource::new();
            let (source, probe) = get_source(HeadMode::Pending);
            let mut submission = reserve_owned(&session)
                .await
                .submit_source(source, cancellation.token());
            assert!(poll_once(&mut submission).is_pending());
            cancellation.request_cancellation();
            let error = (&mut submission)
                .await
                .err()
                .expect("the head is cancelled");
            observed.push((
                error.code(),
                error.message().to_vec(),
                submission.request_unprocessed(),
                submission.sequence_number(),
                probe.polls.get(),
                probe.stops.get(),
                probe.drops.get(),
            ));
            // A head that fails, returned unchanged.
            let (source, probe) = get_source(HeadMode::Failing);
            let mut submission = reserve_owned(&session)
                .await
                .submit_source(source, CancellationToken::never());
            let error = (&mut submission).await.err().expect("the head fails");
            observed.push((
                error.code(),
                error.message().to_vec(),
                submission.request_unprocessed(),
                submission.sequence_number(),
                probe.polls.get(),
                probe.stops.get(),
                probe.drops.get(),
            ));
            // The caller's token requested inside the head's poll wins over a
            // head that arrives and over one that fails.
            for mode in [HeadMode::Ready, HeadMode::Failing] {
                let cancellation = Rc::new(CancellationSource::new());
                let (source, probe) = get_source(mode);
                let cancel = Rc::clone(&cancellation);
                *probe.on_poll.borrow_mut() = Some(Box::new(move || {
                    cancel.request_cancellation();
                }));
                let mut submission = reserve_owned(&session)
                    .await
                    .submit_source(source, cancellation.token());
                let error = (&mut submission)
                    .await
                    .err()
                    .expect("the cancellation in the poll wins");
                observed.push((
                    error.code(),
                    error.message().to_vec(),
                    submission.request_unprocessed(),
                    submission.sequence_number(),
                    probe.polls.get(),
                    probe.stops.get(),
                    probe.drops.get(),
                ));
            }
            // A head abandoned while pending.
            let (source, probe) = get_source(HeadMode::Pending);
            let mut submission = reserve_owned(&session)
                .await
                .submit_source(source, CancellationToken::never());
            assert!(poll_once(&mut submission).is_pending());
            drop(submission);
            let abandoned = (probe.polls.get(), probe.stops.get(), probe.drops.get());
            let next = exchange(&session, Exchange::Fixed).await;
            close(&session).await;
            (observed, abandoned, next.status, next.sequence)
        });
        // A pending head is polled once more before the caller's wait
        // reports the cancellation, as a classic send polls it. A head that
        // arrived or failed has already retired its source in the holder, so
        // it is not stopped again.
        let cancelled = |polls, stops| {
            (
                HttpErrorCode::CORO_CANCELLED,
                b"request header read cancelled".to_vec(),
                false,
                None,
                polls,
                stops,
                1,
            )
        };
        assert_eq!(
            observed,
            (
                vec![
                    cancelled(2, 1),
                    (
                        HttpErrorCode::TRANSPORT_READ_ERROR,
                        b"scripted head failure".to_vec(),
                        false,
                        None,
                        1,
                        0,
                        1
                    ),
                    cancelled(1, 0),
                    cancelled(1, 0),
                ],
                (1, 1, 1),
                Some(200),
                0
            ),
            "{protocol:?}"
        );
    }
}

/// A pending head polled with a waker of its own is woken by the caller's
/// cancellation and by the session's cancel, without the head arriving and
/// before the test polls it again. Its first poll builds the session's two
/// cancellation waits and the caller's.
#[test]
fn a_pending_source_head_wakes_for_cancellation() {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    let codes = run_on_worker(move |context| async move {
        let session = connect_owned(&context, address, CodecProtocol::Http11, untimed()).await;
        let cancellation = CancellationSource::new();
        let (source, _probe) = get_source(HeadMode::Pending);
        let mut submission = reserve_owned(&session)
            .await
            .submit_source(source, cancellation.token());
        let waits = crate::connector::head_wait_probe::snapshot();
        let wake = HeadWake::counting();
        assert!(poll_with(&mut submission, &wake).is_pending());
        assert_eq!(wake.wakes(), 0);
        assert_eq!(
            crate::connector::head_wait_probe::snapshot().built - waits.built,
            3,
            "the session's two waits and the caller's"
        );
        cancellation.request_cancellation();
        assert!(wake.wakes() > 0, "the caller's cancellation wakes the head");
        let Poll::Ready(caller) = poll_with(&mut submission, &wake) else {
            panic!("the cancelled head resolves");
        };
        let (source, _probe) = get_source(HeadMode::Pending);
        let mut submission = reserve_owned(&session)
            .await
            .submit_source(source, CancellationToken::never());
        let wake = HeadWake::counting();
        assert!(poll_with(&mut submission, &wake).is_pending());
        assert_eq!(wake.wakes(), 0);
        session.cancel();
        assert!(wake.wakes() > 0, "the session's cancel wakes the head");
        assert_eq!(
            (
                session.available_capacity(),
                session.reserve_request().err().map(|error| error.code())
            ),
            (0, Some(HttpErrorCode::DROPPED)),
            "the cancel closes admission before any yield to the driver"
        );
        let Poll::Ready(session_result) = poll_with(&mut submission, &wake) else {
            panic!("the cancelled head resolves");
        };
        let _ = session.wait_closed().await;
        [caller, session_result].map(|result| {
            result
                .err()
                .map(|error| (error.code(), error.message().to_vec()))
        })
    });
    assert_eq!(
        codes,
        [
            Some((
                HttpErrorCode::CORO_CANCELLED,
                b"request header read cancelled".to_vec()
            )),
            Some((
                HttpErrorCode::CORO_CANCELLED,
                b"client session cancelled".to_vec()
            )),
        ]
    );
}

/// A pending head read registers its caller's waker on the session's token,
/// and that waker panics when the session is cancelled. The panic leaves
/// `cancel`, but the driver is cancelled first: admission is closed at once,
/// the live exchange fails and the session closes, with every timer disabled
/// so that a timeout cannot end it instead. The pooled HTTP/2 session holds
/// the live exchange and the pending head at once.
#[cfg(panic = "unwind")]
#[test]
fn a_panicking_head_waker_does_not_skip_the_driver_cancel() {
    let origin = Origin::start(CodecProtocol::Http2);
    let address = origin.address;
    let observed = run_on_worker(move |context| async move {
        let pool = OwnedHttpSessionPool::new(
            context.clone(),
            socket_address(address),
            one_connection(),
            plaintext(CodecProtocol::Http2),
            untimed(),
        )
        .expect("the pool accepts its parameters");
        let first = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("first acquisition");
        let session = first.session.clone();
        let (head, body) = Exchange::Hang.request().await;
        let response = first
            .reservation
            .submit(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let (source, _probe) = get_source(HeadMode::Pending);
        let mut submission = reserve_owned(&session)
            .await
            .submit_source(source, CancellationToken::never());
        let wake = HeadWake::panicking();
        assert!(poll_with(&mut submission, &wake).is_pending());
        assert_eq!(wake.wakes(), 0);
        let payload = catch_unwind(AssertUnwindSafe(|| session.cancel()))
            .expect_err("the head waker's panic leaves the cancel");
        assert_eq!(
            payload.downcast_ref::<&str>(),
            Some(&"the head waker panics")
        );
        // Before any await can yield to the driver.
        let immediate = (
            session.available_capacity(),
            session.selectable_capacity(),
            session.is_admission_closed(),
            session.reserve_request().err().map(|error| error.code()),
        );
        let head_error = (&mut submission)
            .await
            .err()
            .map(|error| (error.code(), error.message().to_vec()));
        let live_error = read(&mut response.source.into_source_owner().into_source_holder())
            .await
            .error;
        let outcome = session.wait_closed().await.err().map(|error| error.code());
        (
            wake.wakes(),
            immediate,
            head_error,
            live_error,
            outcome,
            session.is_finished(),
        )
    });
    assert_eq!(
        observed,
        (
            1,
            (0, 0, true, Some(HttpErrorCode::DROPPED)),
            Some((
                HttpErrorCode::CORO_CANCELLED,
                b"client session cancelled".to_vec()
            )),
            Some(HttpErrorCode::CORO_CANCELLED),
            Some(HttpErrorCode::CORO_CANCELLED),
            true
        )
    );
}

/// The session's cancel and its attachment's cancellation fail a head read
/// that has not reached the driver, pending or not yet polled, with the
/// source unpolled in the second case.
#[test]
fn a_cancelled_session_fails_its_source_head_read() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let mut observed = Vec::new();
            for polled in [true, false] {
                let session = connect_owned(&context, address, protocol, untimed()).await;
                let (source, probe) = get_source(HeadMode::Pending);
                let mut submission = reserve_owned(&session)
                    .await
                    .submit_source(source, CancellationToken::never());
                if polled {
                    assert!(poll_once(&mut submission).is_pending());
                }
                session.cancel();
                let error = (&mut submission)
                    .await
                    .err()
                    .expect("the session is cancelled");
                observed.push((
                    error.code(),
                    error.message().to_vec(),
                    submission.request_unprocessed(),
                    submission.sequence_number(),
                    probe.polls.get(),
                    probe.drops.get(),
                ));
                let _ = session.wait_closed().await;
            }
            // A reservation submitted after the session's cancel: the source
            // is dropped by the send itself, before any poll.
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let reservation = reserve_owned(&session).await;
            session.cancel();
            let (source, probe) = get_source(HeadMode::Ready);
            let mut submission = reservation.submit_source(source, CancellationToken::never());
            assert_eq!(probe.drops.get(), 1, "the send dropped the source");
            let error = (&mut submission)
                .await
                .err()
                .expect("the session is cancelled");
            observed.push((
                error.code(),
                error.message().to_vec(),
                submission.request_unprocessed(),
                submission.sequence_number(),
                probe.polls.get(),
                probe.drops.get(),
            ));
            let _ = session.wait_closed().await;
            // An attached session's attachment, while the head is pending.
            let stream = tokio::net::TcpStream::connect(address)
                .await
                .expect("application connector");
            let local = endpoint(stream.local_addr().expect("local address"));
            let transport = adopt_local(
                &context,
                EstablishedIo::new(stream, local, endpoint(address), None),
                ByteStreamLimits::new(64 * 1024, 64 * 1024, 8).expect("bounded transport"),
            )
            .expect("I/O adopted");
            let attachment = CancellationSource::new();
            let mut options = ClientAttachOptions::new(protocol, TransportSecurity::Plaintext);
            options.session = untimed();
            options.cancellation = attachment.token();
            let session =
                OwnedClientSession::attach(&context, transport, options).expect("attached");
            let (source, probe) = get_source(HeadMode::Pending);
            let mut submission = reserve_owned(&session)
                .await
                .submit_source(source, CancellationToken::never());
            assert!(poll_once(&mut submission).is_pending());
            attachment.request_cancellation();
            let error = (&mut submission)
                .await
                .err()
                .expect("the attachment is cancelled");
            observed.push((
                error.code(),
                error.message().to_vec(),
                submission.request_unprocessed(),
                submission.sequence_number(),
                probe.polls.get(),
                probe.drops.get(),
            ));
            let _ = session.wait_closed().await;
            observed
        });
        let cancelled = |polls| {
            (
                HttpErrorCode::CORO_CANCELLED,
                b"client session cancelled".to_vec(),
                false,
                None,
                polls,
                1,
            )
        };
        assert_eq!(
            observed,
            vec![cancelled(1), cancelled(0), cancelled(0), cancelled(1)],
            "{protocol:?}"
        );
    }
}

/// A connection that drains while the head is being read refuses the request
/// when the head arrives, unprocessed at the sequence its earlier requests
/// fix, and a caller cancellation after that refusal does not replace it. A
/// caller cancellation requested in the released head's poll wins over the
/// refusal instead, because the request was never submitted.
#[test]
fn a_drain_during_the_source_head_refuses_the_request_unprocessed() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let mut observed = Vec::new();
            for cancel_in_poll in [false, true] {
                let session = connect_owned(&context, address, protocol, untimed()).await;
                assert_eq!(exchange(&session, Exchange::Fixed).await.status, Some(200));
                let cancellation = Rc::new(CancellationSource::new());
                let (source, probe) = get_source(HeadMode::Pending);
                let mut submission = reserve_owned(&session)
                    .await
                    .submit_source(source, cancellation.token());
                assert!(poll_once(&mut submission).is_pending());
                session.close_when_idle().expect("owned session drains");
                if cancel_in_poll {
                    let cancel = Rc::clone(&cancellation);
                    *probe.on_poll.borrow_mut() = Some(Box::new(move || {
                        cancel.request_cancellation();
                    }));
                }
                probe.release();
                let error = (&mut submission)
                    .await
                    .err()
                    .expect("the request is refused");
                // A cancellation that follows the refusal does not replace it.
                cancellation.request_cancellation();
                let completion = submission.completion();
                if let Some(completion) = &completion {
                    completion
                        .wait()
                        .await
                        .expect("the refused exchange is cleaned up");
                }
                observed.push((
                    error.code(),
                    submission.request_unprocessed(),
                    submission.sequence_number(),
                    completion.is_some(),
                    probe.drops.get(),
                ));
                session
                    .wait_closed()
                    .await
                    .expect("the drained session closes");
            }
            observed
        });
        assert_eq!(
            observed,
            vec![
                (HttpErrorCode::REFUSED_STREAM, true, Some(1), true, 1),
                (HttpErrorCode::CORO_CANCELLED, false, None, false, 1),
            ],
            "{protocol:?}"
        );
    }
}

/// A peer that closes the connection while the head is being read refuses
/// the request unprocessed when the head arrives.
#[test]
fn a_peer_close_during_the_source_head_refuses_the_request_unprocessed() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let listener = TcpListener::bind("127.0.0.1:0").expect("peer binds");
        let address = listener.local_addr().expect("peer address");
        let (close_now, closes) = mpsc::channel::<()>();
        let peer = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("peer accepts");
            closes.recv().expect("the test signals the close");
            // Closing with the HTTP/2 preface unread would reset the
            // connection, so end the write side and drain what the client
            // sent. That leaves the clean close this test is about.
            stream
                .shutdown(std::net::Shutdown::Write)
                .expect("the peer ends its write side");
            let _ = stream.read_to_end(&mut Vec::new());
        });
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let (source, probe) = get_source(HeadMode::Pending);
            let mut submission = reserve_owned(&session)
                .await
                .submit_source(source, CancellationToken::never());
            assert!(poll_once(&mut submission).is_pending());
            close_now.send(()).expect("the peer listens");
            until(|| session.is_finished()).await;
            probe.release();
            let error = (&mut submission)
                .await
                .err()
                .expect("the request is refused");
            let completion = submission.completion();
            if let Some(completion) = &completion {
                completion
                    .wait()
                    .await
                    .expect("the refused exchange is cleaned up");
            }
            (
                error.code(),
                submission.request_unprocessed(),
                submission.sequence_number(),
                completion.is_some(),
            )
        });
        peer.join().expect("peer finishes");
        assert_eq!(
            observed,
            (HttpErrorCode::TRANSPORT_EOF, true, Some(0), true),
            "{protocol:?}"
        );
    }
}

/// A peer GOAWAY while the head is being read closes admission, and the
/// request is refused unprocessed when the head arrives. The driver does not
/// open a stream for it.
#[test]
fn a_peer_goaway_during_the_source_head_refuses_the_request_unprocessed() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("peer binds");
    let address = listener.local_addr().expect("peer address");
    let (goaway_now, goaways) = mpsc::channel::<()>();
    let peer = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("peer accepts");
        let mut preface = [0; 24];
        stream.read_exact(&mut preface).expect("client preface");
        while read_frame(&mut stream).expect("client SETTINGS").0 != SETTINGS {}
        stream
            .write_all(&frame(SETTINGS, ACK, &[]))
            .expect("peer acknowledges");
        goaways.recv().expect("the test signals the GOAWAY");
        // Last stream 0, NO_ERROR: the client has not opened a stream.
        stream
            .write_all(&frame(GOAWAY, 0, &[0; 8]))
            .expect("peer sends GOAWAY");
        while let Some((kind, _, _)) = read_frame(&mut stream) {
            assert_ne!(kind, 1, "the refused request did not open a HEADERS stream");
            if kind == GOAWAY {
                break;
            }
        }
    });
    let observed = run_on_worker(move |context| async move {
        let session = connect_owned(&context, address, CodecProtocol::Http2, untimed()).await;
        let (source, probe) = get_source(HeadMode::Pending);
        let mut submission = reserve_owned(&session)
            .await
            .submit_source(source, CancellationToken::never());
        assert!(poll_once(&mut submission).is_pending());
        goaway_now.send(()).expect("the peer listens");
        until(|| session.available_capacity() == 0).await;
        probe.release();
        let error = (&mut submission)
            .await
            .err()
            .expect("the request is refused");
        let completion = submission.completion();
        if let Some(completion) = &completion {
            completion
                .wait()
                .await
                .expect("the refused exchange is cleaned up");
        }
        let observed = (
            error.code(),
            submission.request_unprocessed(),
            submission.sequence_number(),
            completion.is_some(),
            probe.drops.get(),
        );
        let _ = session.close_when_idle();
        let _ = session.wait_closed().await;
        observed
    });
    peer.join().expect("peer finishes");
    assert_eq!(
        observed,
        (HttpErrorCode::REFUSED_STREAM, true, Some(0), true, 1)
    );
}

/// The caller's token stays attached after the head is submitted: cancelling
/// it before the driver commits the request fails the request, not
/// unprocessed.
#[test]
fn a_caller_cancellation_after_the_source_head_fails_the_request() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let cancellation = CancellationSource::new();
            let (source, _probe) = get_source(HeadMode::Ready);
            let mut submission = reserve_owned(&session)
                .await
                .submit_source(source, cancellation.token());
            // The head is read and the body submitted in this poll. The driver
            // runs on its own scope, which this task has not yielded to.
            assert!(poll_once(&mut submission).is_pending());
            cancellation.request_cancellation();
            let error = (&mut submission)
                .await
                .err()
                .expect("the request is cancelled");
            let progress = (
                error.code(),
                submission.request_unprocessed(),
                submission.sequence_number(),
            );
            session.cancel();
            let _ = session.wait_closed().await;
            progress
        });
        assert_eq!(
            observed,
            (HttpErrorCode::CORO_CANCELLED, false, None),
            "{protocol:?}"
        );
    }
}

/// A request timeout bounds the wait for the driver to commit a source
/// request whose head is ready. The peer stops reading a bounded transport,
/// so an upload fills the HTTP/2 driver's output on a stalled write, with
/// every session timer disabled, and the next request stays queued. It fails
/// with the response read timeout's error, and it does not commit once the
/// peer drains the connection.
#[test]
fn a_request_timeout_bounds_a_queued_source_submission() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    const DATA: u8 = 0;
    const HEADERS: u8 = 1;
    const END_STREAM: u8 = 1;
    const END_HEADERS: u8 = 4;
    const UPLOADED: usize = 48 * 1024;

    /// One frame from the client: its type, flags, stream and payload.
    async fn peer_frame(peer: &mut tokio::io::DuplexStream) -> (u8, u8, u32, Vec<u8>) {
        let mut header = [0; 9];
        peer.read_exact(&mut header).await.expect("frame header");
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        let mut payload = vec![0; length];
        peer.read_exact(&mut payload).await.expect("frame payload");
        (
            header[3],
            header[4],
            u32::from_be_bytes([header[5], header[6], header[7], header[8]]),
            payload,
        )
    }

    let observed = run_on_worker(move |context| async move {
        let (client, mut peer) = tokio::io::duplex(2048);
        let transport = adopt_local(
            &context,
            EstablishedIo::new(
                client,
                TransportEndpoint::Socket(SocketAddress::new("127.0.0.1", 1)),
                TransportEndpoint::Socket(SocketAddress::new("127.0.0.1", 2)),
                None,
            ),
            ByteStreamLimits::new(4096, 4096, 8).expect("bounded transport"),
        )
        .expect("I/O adopted");
        let mut options =
            ClientAttachOptions::new(CodecProtocol::Http2, TransportSecurity::Plaintext);
        options.session = untimed();
        let session = OwnedClientSession::attach(&context, transport, options)
            .expect("owned session attaches");
        let mut preface = [0; 24];
        peer.read_exact(&mut preface).await.expect("client preface");
        while peer_frame(&mut peer).await.0 != SETTINGS {}
        peer.write_all(&frame(SETTINGS, 0, &[]))
            .await
            .expect("peer settings");

        // The peer does not read again until the timed request has failed, so
        // the upload's write stalls and the output behind it stays full.
        let (source, _probe) = scripted_source(
            HeadMode::Ready,
            HttpMethod::Post,
            "/upload",
            Some(vec![0x5a; UPLOADED]),
        );
        let response = session
            .send_request(source, CancellationToken::never())
            .await
            .expect("the upload is committed");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (source, _probe) = get_source(HeadMode::Ready);
        let mut request = crate::SourceRequest::new(source);
        request.timeout = Duration::from_millis(250);
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            crate::HttpClient::request_source(&session, request),
        )
        .await
        .expect("the request timeout bounds the queued submission")
        .err()
        .map(|error| (error.code(), error.message().to_vec()));

        // Draining the upload unblocks the output. The frames through the
        // session's GOAWAY show whether the timed request committed then.
        let mut headers = Vec::new();
        let mut uploaded = 0;
        loop {
            let (kind, flags, stream, payload) = peer_frame(&mut peer).await;
            if kind == HEADERS {
                headers.push(stream);
            }
            if kind == DATA && stream == 1 {
                uploaded += payload.len();
                if flags & END_STREAM != 0 {
                    break;
                }
            }
        }
        // `:status: 200` as HPACK static index 8.
        peer.write_all(&stream_frame(HEADERS, END_HEADERS | END_STREAM, 1, &[0x88]))
            .await
            .expect("peer replies");
        let status = read(&mut response.source.into_source_owner().into_source_holder())
            .await
            .status;
        session.close_when_idle().expect("owned session drains");
        loop {
            let (kind, _flags, stream, _payload) = peer_frame(&mut peer).await;
            if kind == GOAWAY {
                break;
            }
            if kind == HEADERS {
                headers.push(stream);
                peer.write_all(&stream_frame(
                    HEADERS,
                    END_HEADERS | END_STREAM,
                    stream,
                    &[0x88],
                ))
                .await
                .expect("peer replies");
            }
        }
        session.wait_closed().await.expect("the session closes");
        (error, uploaded, status, headers)
    });
    assert_eq!(
        observed,
        (
            Some((
                HttpErrorCode::READ_TIMEOUT,
                b"Read timeout after 250".to_vec()
            )),
            UPLOADED,
            Some(200),
            vec![1]
        ),
        "the queued request times out and only the upload reaches the peer"
    );
}

/// A session that does not have a slot available, one whose admission is
/// closed, and a reservation of another session fail a source request and
/// drop the source unpolled.
#[test]
fn a_source_request_with_no_slot_or_a_foreign_reservation_drops_its_source() {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    let observed = run_on_worker(move |context| async move {
        let session = connect_owned(&context, address, CodecProtocol::Http11, untimed()).await;
        let held = reserve_owned(&session).await;
        let (source, probe) = get_source(HeadMode::Ready);
        let mut submission = session.send_request(source, CancellationToken::never());
        let full = (
            (&mut submission).await.err().map(|error| error.code()),
            submission.request_unprocessed(),
            probe.polls.get(),
            probe.drops.get(),
        );
        drop(held);
        let other = connect_owned(&context, address, CodecProtocol::Http11, untimed()).await;
        let (source, probe) = get_source(HeadMode::Ready);
        let mut submission = other.send_reserved_request(
            source,
            reserve_owned(&session).await,
            CancellationToken::never(),
        );
        let foreign = (
            (&mut submission).await.err().map(|error| error.code()),
            submission.request_unprocessed(),
            probe.polls.get(),
            probe.drops.get(),
        );
        close(&other).await;
        session.close_when_idle().expect("owned session drains");
        let (source, probe) = get_source(HeadMode::Ready);
        let mut submission = session.send_request(source, CancellationToken::never());
        let drained = (
            (&mut submission).await.err().map(|error| error.code()),
            submission.request_unprocessed(),
            probe.polls.get(),
            probe.drops.get(),
        );
        session
            .wait_closed()
            .await
            .expect("the drained session closes");
        (full, foreign, drained)
    });
    assert_eq!(
        observed,
        (
            (Some(HttpErrorCode::REFUSED_STREAM), false, 0, 1),
            (Some(HttpErrorCode::INTERNAL_ERROR), false, 0, 1),
            (Some(HttpErrorCode::REFUSED_STREAM), false, 0, 1)
        )
    );
}

/// A response-interest submission stays pending while the origin holds the
/// response head, and fails with the submission's cancel. On another session,
/// it resolves when the origin sends the head.
#[test]
fn a_response_interest_submission_waits_for_the_response_head() {
    for &protocol in DIALED {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let (head, body) = Exchange::Hang.request().await;
            let mut held = reserve_owned(&session).await.submit_with_response_interest(
                head,
                body,
                CancellationToken::never(),
                None,
            );
            let pending = tokio::time::timeout(Duration::from_millis(100), &mut held)
                .await
                .is_err();
            held.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
            let cancelled = held.await.err().map(|error| error.code());
            session.cancel();
            let _ = session.wait_closed().await;

            let session = connect_owned(&context, address, protocol, untimed()).await;
            let (head, body) = Exchange::Fixed.request().await;
            let response = reserve_owned(&session)
                .await
                .submit_with_response_interest(head, body, CancellationToken::never(), None)
                .await
                .expect("the response head arrives");
            let status = read(&mut response.source.into_source_owner().into_source_holder())
                .await
                .status;
            close(&session).await;
            (pending, cancelled, status)
        });
        assert_eq!(
            observed,
            (true, Some(HttpErrorCode::READ_TIMEOUT), Some(200)),
            "{protocol:?}"
        );
    }
}

/// Cancelling a claimed request fails its response with the cancel's error.
#[test]
fn cancelling_a_claimed_request_fails_its_response() {
    for &protocol in DIALED {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let (head, body) = Exchange::Hang.request().await;
            let response = reserve_owned(&session)
                .await
                .submit(head, body, CancellationToken::never())
                .await
                .expect("request is committed");
            response
                .request
                .cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
            let error = read(&mut response.source.into_source_owner().into_source_holder())
                .await
                .error;
            let _ = session.close_when_idle();
            let _ = session.wait_closed().await;
            error
        });
        assert_eq!(observed, Some(HttpErrorCode::READ_TIMEOUT), "{protocol:?}");
    }
}

struct QuietObserver;

impl LifecycleObserver for QuietObserver {}

struct QuietStats;

impl Http2SessionStats for QuietStats {}

impl HeaderCodecStats for QuietStats {
    fn record_encode(&self, _size: HttpHeaderSize) {}

    fn record_decode(&self, _size: HttpHeaderSize) {}

    fn record_decode_error(&self) {}

    fn record_decode_too_large(&self) {}
}

/// A parameter that the owned client rejects on `protocol`, and the field
/// named in its error.
struct Refused {
    protocol: CodecProtocol,
    session: SessionParams,
    field: &'static str,
}

fn refused() -> Vec<Refused> {
    let probes = PingProbeConfig {
        interval: Duration::from_secs(1),
        timeout: Duration::from_secs(1),
        ..PingProbeConfig::default()
    };
    let mut table = Vec::new();
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let cases = [
            (
                SessionParams {
                    lifecycle_observer: Some(Rc::new(QuietObserver)),
                    ..untimed()
                },
                "lifecycle_observer",
            ),
            (
                SessionParams {
                    session_stats: Some(Rc::new(QuietStats)),
                    ..untimed()
                },
                "session_stats",
            ),
            (
                SessionParams {
                    header_codec_stats: Some(Rc::new(QuietStats)),
                    ..untimed()
                },
                "header_codec_stats",
            ),
        ];
        table.extend(cases.map(|(session, field)| Refused {
            protocol,
            session,
            field,
        }));
    }
    // PING is an HTTP/2 frame, and an HTTP/2 probe needs a timeout.
    table.push(Refused {
        protocol: CodecProtocol::Http11,
        session: SessionParams {
            ping_probes: Some(probes),
            ..untimed()
        },
        field: "ping_probes",
    });
    table.push(Refused {
        protocol: CodecProtocol::Http2,
        session: SessionParams {
            ping_probes: Some(PingProbeConfig {
                timeout: Duration::ZERO,
                ..probes
            }),
            ..untimed()
        },
        field: "ping_probes",
    });
    table.push(Refused {
        protocol: CodecProtocol::Http2,
        session: SessionParams {
            settings: vec![CodecSetting {
                identifier: ENABLE_PUSH,
                value: 1,
            }],
            ..untimed()
        },
        field: "ENABLE_PUSH",
    });
    table
}

/// A rejection as observed: the case, then the error's code and whether its
/// message contains the field name, or `None` when the session started.
type Refusal = (CodecProtocol, &'static str, Option<(HttpErrorCode, bool)>);

fn refusal(
    protocol: CodecProtocol,
    field: &'static str,
    result: Result<OwnedClientSession, HttpError>,
) -> Refusal {
    match result {
        Ok(session) => {
            session.cancel();
            (protocol, field, None)
        }
        Err(error) => (
            protocol,
            field,
            Some((
                error.code(),
                String::from_utf8_lossy(error.message()).contains(field),
            )),
        ),
    }
}

fn refused_as(code: HttpErrorCode, observed: &[Refusal]) -> Vec<Refusal> {
    observed
        .iter()
        .map(|&(protocol, field, _)| (protocol, field, Some((code, true))))
        .collect()
}

#[test]
fn connect_refuses_what_the_owned_drivers_cannot_honor_before_dialing() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener binds");
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    let address = listener.local_addr().expect("listener address");
    let observed = run_on_worker(move |context| async move {
        let mut observed = Vec::new();
        for case in refused() {
            let result = OwnedClientSession::connect(
                &context,
                socket_address(address),
                TIMEOUT,
                plaintext(case.protocol),
                case.session,
                CancellationToken::never(),
            )
            .await;
            observed.push(refusal(case.protocol, case.field, result));
        }
        // Over TLS the dial itself refuses a non-abortive close, so the lifecycle
        // observer and the zero probe timeout are the cases that only the check
        // before the dial can refuse before a connection is made. Which protocol
        // the probes run on waits for ALPN; a timeout the two protocols both
        // refuse does not.
        let tls = || ConnectionParams {
            transport: ClientTransportOptions::Tls(TlsClientOptions::new("origin.example")),
            ..plaintext(CodecProtocol::Http11)
        };
        for (session, field) in [
            (
                SessionParams {
                    non_abortive_close: true,
                    ..untimed()
                },
                "non_abortive_close",
            ),
            (
                SessionParams {
                    lifecycle_observer: Some(Rc::new(QuietObserver)),
                    ..untimed()
                },
                "lifecycle_observer",
            ),
            (
                SessionParams {
                    ping_probes: Some(PingProbeConfig {
                        interval: Duration::from_secs(1),
                        timeout: Duration::ZERO,
                        ..PingProbeConfig::default()
                    }),
                    ..untimed()
                },
                "ping_probes",
            ),
        ] {
            let result = OwnedClientSession::connect(
                &context,
                socket_address(address),
                TIMEOUT,
                tls(),
                session,
                CancellationToken::never(),
            )
            .await;
            observed.push(refusal(CodecProtocol::Http11, field, result));
        }
        observed
    });
    assert_eq!(observed.len(), 12, "every case ran");
    assert_eq!(
        observed,
        refused_as(HttpErrorCode::INVALID_STATE_TRANSITION, &observed)
    );
    assert_eq!(
        listener.accept().map(|_| ()).map_err(|error| error.kind()),
        Err(ErrorKind::WouldBlock),
        "no refused session dialed"
    );
}

/// A dialing pool refuses enabled probes with a zero timeout when it is built,
/// over TLS too, where the protocols ALPN can select both refuse them.
#[test]
fn a_dialing_pool_refuses_enabled_probes_with_a_zero_timeout() {
    run_on_worker(move |context| async move {
        let error = OwnedHttpSessionPool::new(
            context.clone(),
            SocketAddress::new("127.0.0.1", 9),
            PoolParams::default(),
            ConnectionParams {
                transport: ClientTransportOptions::Tls(TlsClientOptions::new("origin.example")),
                ..plaintext(CodecProtocol::Http11)
            },
            SessionParams {
                ping_probes: Some(PingProbeConfig {
                    interval: Duration::from_secs(1),
                    timeout: Duration::ZERO,
                    ..PingProbeConfig::default()
                }),
                ..untimed()
            },
        )
        .err()
        .expect("the pool refuses the probes");
        assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
        assert!(
            String::from_utf8_lossy(error.message()).contains("ping_probes"),
            "{error:?}"
        );
    });
}

#[test]
fn attach_refuses_what_the_owned_drivers_cannot_honor() {
    let (observed, unsupported) = run_on_worker(move |context| async move {
        let attach = |protocol, security, session| {
            let (client, _peer) = tokio::io::duplex(4096);
            let transport = adopt_local(
                &context,
                EstablishedIo::new(
                    client,
                    TransportEndpoint::Socket(SocketAddress::new("127.0.0.1", 1)),
                    TransportEndpoint::Socket(SocketAddress::new("127.0.0.1", 2)),
                    None,
                ),
                ByteStreamLimits::new(4096, 4096, 8).expect("bounded transport"),
            )
            .expect("I/O adopted");
            let mut options = ClientAttachOptions::new(protocol, security);
            options.session = session;
            OwnedClientSession::attach(&context, transport, options)
        };
        let mut observed: Vec<_> = refused()
            .into_iter()
            .map(|case| {
                let result = attach(case.protocol, TransportSecurity::Plaintext, case.session);
                refusal(case.protocol, case.field, result)
            })
            .collect();
        let result = attach(
            CodecProtocol::Http11,
            TransportSecurity::Tls,
            SessionParams {
                non_abortive_close: true,
                ..untimed()
            },
        );
        observed.push(refusal(CodecProtocol::Http11, "TLS", result));
        let unsupported = attach(CodecProtocol::Hq, TransportSecurity::Plaintext, untimed())
            .err()
            .map(|error| error.code());
        (observed, unsupported)
    });
    assert_eq!(observed.len(), 10, "every case ran");
    assert_eq!(
        observed,
        refused_as(HttpErrorCode::INVALID_STATE_TRANSITION, &observed)
    );
    assert_eq!(unsupported, Some(HttpErrorCode::CONNECT_ERROR));
}

/// TLS to the test server's `localhost` certificate, offering `alpn` alone
/// when it is set and the connector's `h2` and `http/1.1` otherwise.
fn tls_connection(certificate: Vec<u8>, alpn: Option<&[u8]>) -> ConnectionParams {
    let mut tls = TlsClientOptions::new("localhost");
    tls.add_root_certificate(certificate);
    if let Some(alpn) = alpn {
        tls.set_alpn_protocols([alpn]);
    }
    ConnectionParams {
        transport: ClientTransportOptions::Tls(tls),
        identity_validation: IdentityValidation::Enforcing,
        ..ConnectionParams::default()
    }
}

async fn connect_tls(
    context: &WorkerContext,
    address: SocketAddr,
    connection: ConnectionParams,
    session: SessionParams,
) -> Result<OwnedClientSession, HttpError> {
    OwnedClientSession::connect(
        context,
        socket_address(address),
        TIMEOUT,
        connection,
        session,
        CancellationToken::never(),
    )
    .await
}

/// The dial runs TLS and starts the driver that ALPN selects: HTTP/2 for
/// `h2`, and HTTP/1.1 for `http/1.1` or a protocol that neither side maps to
/// HTTP/2. The session parameters keep their default timers, so the HTTP/1.1
/// exchange runs timed.
#[test]
fn connect_dials_tls_and_alpn_selects_the_driver() {
    let cases: [(Vec<&[u8]>, Option<&[u8]>, CodecProtocol); 3] = [
        (vec![b"h2", b"http/1.1"], None, CodecProtocol::Http2),
        (vec![b"http/1.1"], None, CodecProtocol::Http11),
        (vec![b"spdy/3"], Some(b"spdy/3"), CodecProtocol::Http11),
    ];
    for (protocols, alpn, expected) in cases {
        let (server, certificate) = start_tls_server(&protocols);
        let address = server.address().expect("server address");
        let alpn = alpn.map(<[u8]>::to_vec);
        let observed = run_on_worker(move |context| async move {
            let session = connect_tls(
                &context,
                address,
                tls_connection(certificate, alpn.as_deref()),
                SessionParams::default(),
            )
            .await
            .expect("owned TLS session connects");
            let received = exchange(&session, Exchange::Fixed).await;
            let observed = (
                session.protocol(),
                session.connection_context().security(),
                session.peer_address().port(),
                session.tls_session_reused(),
                session.transport_retirement().is_some(),
                received.status,
                received.error,
            );
            close(&session).await;
            observed
        });
        assert_eq!(
            observed,
            (
                expected,
                TransportSecurity::Tls,
                address.port(),
                false,
                true,
                Some(200),
                None
            ),
            "{protocols:?}"
        );
    }
}

#[test]
fn a_second_tls_dial_with_the_same_options_reuses_the_session() {
    let (server, certificate) = start_tls_server(&[b"http/1.1"]);
    let address = server.address().expect("server address");
    let reused = run_on_worker(move |context| async move {
        let connection = tls_connection(certificate, None);
        let first = connect_tls(&context, address, connection.clone(), untimed())
            .await
            .expect("first TLS session");
        assert_eq!(exchange(&first, Exchange::Fixed).await.status, Some(200));
        // The ticket arrives after the handshake, as in the classic connector's test.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let second = connect_tls(&context, address, connection, untimed())
            .await
            .expect("second TLS session");
        let reused = second.tls_session_reused();
        close(&first).await;
        close(&second).await;
        reused
    });
    assert!(reused, "the dial keeps the TLS options' resumption state");
}

/// `ENABLE_PUSH` is checked against the protocol ALPN selects, so a setting
/// that HTTP/2 refuses does not refuse the HTTP/1.1 session that ignores it.
#[test]
fn enable_push_is_checked_after_alpn() {
    let push = || SessionParams {
        settings: vec![CodecSetting {
            identifier: ENABLE_PUSH,
            value: 1,
        }],
        ..untimed()
    };
    let (http1, certificate) = start_tls_server(&[b"http/1.1"]);
    let http1_address = http1.address().expect("server address");
    let served = run_on_worker(move |context| async move {
        let session = connect_tls(
            &context,
            http1_address,
            tls_connection(certificate, None),
            push(),
        )
        .await
        .expect("HTTP/1.1 ignores the HTTP/2 setting");
        let status = exchange(&session, Exchange::Fixed).await.status;
        close(&session).await;
        status
    });
    assert_eq!(served, Some(200));

    let (http2, certificate) = start_tls_server(&[b"h2"]);
    let http2_address = http2.address().expect("server address");
    let refused = run_on_worker(move |context| async move {
        connect_tls(
            &context,
            http2_address,
            tls_connection(certificate, None),
            push(),
        )
        .await
        .err()
        .map(|error| {
            (
                error.code(),
                String::from_utf8_lossy(error.message()).contains("ENABLE_PUSH"),
            )
        })
    });
    assert_eq!(
        refused,
        Some((HttpErrorCode::INVALID_STATE_TRANSITION, true))
    );
}

/// Counts the HPACK encoder's indexing queries and returns `false` for each.
#[derive(Clone)]
struct CountingStrategy(Rc<Cell<usize>>);

impl HeaderIndexingStrategy for CountingStrategy {
    fn index_header(&self, _name: &HeaderName, _value: &[u8], _name_exists: bool) -> bool {
        self.0.set(self.0.get() + 1);
        false
    }

    fn clone_box(&self) -> Box<dyn HeaderIndexingStrategy> {
        Box::new(self.clone())
    }
}

/// An inference router's session parameters. Timers are off and
/// `deliver_ingress_before_abort` is on for both protocols. HTTP/1.1 also gets
/// the other hyper-parity options. HTTP/2 gets hyper's SETTINGS and connection
/// window and an unlimited local stream count, plus the HTTP/1.1-only options,
/// which HTTP/2 sessions ignore.
fn router_session(protocol: CodecProtocol, strategy: &CountingStrategy) -> SessionParams {
    let http2 = protocol == CodecProtocol::Http2;
    let setting = |identifier, value| CodecSetting { identifier, value };
    SessionParams {
        settings: if http2 {
            vec![
                setting(ENABLE_PUSH, 0),
                setting(4, 2 << 20),
                setting(5, 16_384),
                setting(6, 16_384),
            ]
        } else {
            Vec::new()
        },
        max_concurrent_outgoing_streams: http2.then_some(u32::MAX),
        connection_flow_control: http2.then_some(5 << 20),
        header_indexing_strategy: Some(Rc::new(strategy.clone())),
        deliver_ingress_before_abort: true,
        unframed_bodiless_http1_requests: true,
        non_abortive_close: true,
        ..untimed()
    }
}

/// The statuses of two exchanges and the number of indexing queries they made.
type Served = (Vec<Option<u16>>, usize);

/// What a uniplex `ClientSession` and an owned session serve with the router's
/// parameters, or the owned session's error code if it rejects them.
fn router_exchanges(protocol: CodecProtocol) -> (Served, Result<Served, HttpErrorCode>) {
    let origin = Origin::start(protocol);
    let address = origin.address;
    run_on_worker(move |context| async move {
        let uniplex = {
            let strategy = CountingStrategy(Rc::default());
            let session = HttpConnector::connect(
                &context,
                socket_address(address),
                TIMEOUT,
                plaintext(protocol),
                router_session(protocol, &strategy),
                CancellationToken::never(),
            )
            .await
            .expect("client session connects");
            let mut statuses = Vec::new();
            for exchange in [Exchange::Fixed, Exchange::Echo] {
                let (head, body) = exchange.request().await;
                let reservation = reserve_uniplex(&session).await;
                let mut response = session
                    .send_reserved_request_with_headers(
                        head,
                        body,
                        reservation,
                        CancellationToken::never(),
                    )
                    .expect("request is committed");
                statuses.push(read(&mut response.source).await.status);
            }
            session.close_when_idle().expect("client session drains");
            session.wait_closed().await.expect("client session closes");
            (statuses, strategy.0.get())
        };
        let strategy = CountingStrategy(Rc::default());
        let result = OwnedClientSession::connect(
            &context,
            socket_address(address),
            TIMEOUT,
            plaintext(protocol),
            router_session(protocol, &strategy),
            CancellationToken::never(),
        )
        .await;
        let owned = match result {
            Ok(session) => {
                let mut statuses = Vec::new();
                for entry in [Exchange::Fixed, Exchange::Echo] {
                    statuses.push(exchange(&session, entry).await.status);
                }
                close(&session).await;
                Ok((statuses, strategy.0.get()))
            }
            Err(error) => Err(error.code()),
        };
        (uniplex, owned)
    })
}

#[test]
fn the_router_s_session_parameters_are_accepted_and_honored() {
    let (uniplex, owned) = router_exchanges(CodecProtocol::Http11);
    assert_eq!(owned, Ok(uniplex), "HTTP/1.1");
    assert_eq!(
        owned,
        Ok((vec![Some(200), Some(201)], 0)),
        "HTTP/1.1 asks for no HPACK decision"
    );
    let (uniplex, owned) = router_exchanges(CodecProtocol::Http2);
    assert_eq!(owned, Ok(uniplex.clone()), "HTTP/2");
    assert_eq!(uniplex.0, [Some(200), Some(201)]);
    assert_ne!(uniplex.1, 0, "the indexing strategy is consulted");
}

/// One HTTP/2 frame on `stream`.
fn stream_frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut frame = frame(kind, flags, payload);
    frame[5..9].copy_from_slice(&stream.to_be_bytes());
    frame
}

/// An h2c peer that responds on stream 1 with a 200 head and `first`, then
/// resets it with `CANCEL`, in one write, and reads until the client's GOAWAY
/// or EOF.
fn reset_after_data_peer() -> (SocketAddr, std::thread::JoinHandle<()>) {
    const HEADERS: u8 = 1;
    const DATA: u8 = 0;
    const RST_STREAM: u8 = 3;
    const END_HEADERS: u8 = 4;
    let listener = TcpListener::bind("127.0.0.1:0").expect("peer binds");
    let address = listener.local_addr().expect("peer address");
    let peer = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("peer accepts");
        let mut preface = [0; 24];
        stream.read_exact(&mut preface).expect("client preface");
        stream
            .write_all(&frame(SETTINGS, 0, &[]))
            .expect("peer settings");
        while read_frame(&mut stream).expect("client request").0 != HEADERS {}
        let mut reply = frame(SETTINGS, ACK, &[]);
        // `:status: 200` as HPACK static index 8.
        reply.extend(stream_frame(HEADERS, END_HEADERS, 1, &[0x88]));
        reply.extend(stream_frame(DATA, 0, 1, b"first"));
        reply.extend(stream_frame(RST_STREAM, 0, 1, &8_u32.to_be_bytes()));
        stream.write_all(&reply).expect("peer replies");
        while let Some((kind, _, _)) = read_frame(&mut stream) {
            if kind == GOAWAY {
                break;
            }
        }
    });
    (address, peer)
}

/// Reads `source` once its response's ingress has ended, as a proxy reads an
/// upstream body only after it has sent its own client the head.
async fn read_after_ingress_ends(mut source: HttpSourceHolder) -> Received {
    let receipt = source
        .ingress_completion()
        .expect("a fresh response has an ingress receipt");
    let _ = receipt.wait().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    read(&mut source).await
}

/// A GET to `reset_after_data_peer` with `deliver_ingress_before_abort` set to
/// `enabled`, through a uniplex `ClientSession` and through an owned session.
fn reset_after_data_reads(enabled: bool) -> (Received, Received) {
    let (uniplex, owned, peers) = run_on_worker(move |context| async move {
        let session = SessionParams {
            deliver_ingress_before_abort: enabled,
            ..untimed()
        };
        let (address, peer) = reset_after_data_peer();
        let client = HttpConnector::connect(
            &context,
            socket_address(address),
            TIMEOUT,
            plaintext(CodecProtocol::Http2),
            session.clone(),
            CancellationToken::never(),
        )
        .await
        .expect("client session connects");
        let (head, body) = Exchange::Fixed.request().await;
        let reservation = reserve_uniplex(&client).await;
        let response = client
            .send_reserved_request_with_headers(head, body, reservation, CancellationToken::never())
            .expect("request is committed");
        let uniplex = read_after_ingress_ends(response.source).await;
        client.close_when_idle().expect("client session drains");
        client.wait_closed().await.expect("client session closes");

        let (address, owned_peer) = reset_after_data_peer();
        let owned = connect_owned(&context, address, CodecProtocol::Http2, session).await;
        let (head, body) = Exchange::Fixed.request().await;
        let response = reserve_owned(&owned)
            .await
            .submit(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let owned_read =
            read_after_ingress_ends(response.source.into_source_owner().into_source_holder()).await;
        close(&owned).await;
        (uniplex, owned_read, [peer, owned_peer])
    });
    for peer in peers {
        peer.join().expect("peer finishes");
    }
    (uniplex, owned)
}

/// `deliver_ingress_before_abort` on an owned HTTP/2 session. With the option
/// on, a response reset after part of it arrived yields the head and bytes
/// received, then the reset's error, as through a `ClientSession`. With it off,
/// both sessions drop them.
#[test]
fn an_owned_http2_reset_after_data_yields_the_data_first_when_enabled() {
    let (uniplex, owned) = reset_after_data_reads(true);
    assert_eq!(
        owned,
        Received {
            status: Some(200),
            body: b"first".to_vec(),
            error: Some(HttpErrorCode::CANCEL),
            ..Received::default()
        },
        "enabled: the head and `first`, then CANCEL"
    );
    assert_eq!(owned, uniplex, "enabled: as through a ClientSession");
    let (uniplex, owned) = reset_after_data_reads(false);
    assert_eq!(
        owned,
        Received {
            error: Some(HttpErrorCode::CANCEL),
            ..Received::default()
        },
        "disabled: only CANCEL"
    );
    assert_eq!(owned, uniplex, "disabled: as through a ClientSession");
}

/// Cancelling an attachment's token cancels the attached session: its pending
/// exchange and `wait_closed` fail `CORO_CANCELLED`.
#[test]
fn cancelling_the_attachment_cancels_the_session() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let stream = tokio::net::TcpStream::connect(address)
                .await
                .expect("application connector");
            let local = endpoint(stream.local_addr().expect("local address"));
            let transport = adopt_local(
                &context,
                EstablishedIo::new(stream, local, endpoint(address), None),
                ByteStreamLimits::new(64 * 1024, 64 * 1024, 8).expect("bounded transport"),
            )
            .expect("I/O adopted");
            let attachment = CancellationSource::new();
            let mut options = ClientAttachOptions::new(protocol, TransportSecurity::Plaintext);
            options.session = untimed();
            options.cancellation = attachment.token();
            let session = OwnedClientSession::attach(&context, transport, options)
                .expect("owned session attaches");
            let served = exchange(&session, Exchange::Fixed).await.status;
            let (head, body) = Exchange::Hang.request().await;
            let response = reserve_owned(&session)
                .await
                .submit(head, body, CancellationToken::never())
                .await
                .expect("request is committed");
            attachment.request_cancellation();
            let head_error = read(&mut response.source.into_source_owner().into_source_holder())
                .await
                .error;
            let closed = session.wait_closed().await.err().map(|error| error.code());
            (served, head_error, closed, session.is_finished())
        });
        assert_eq!(
            observed,
            (
                Some(200),
                Some(HttpErrorCode::CORO_CANCELLED),
                Some(HttpErrorCode::CORO_CANCELLED),
                true
            ),
            "{protocol:?}"
        );
    }
}

/// Quiesces the worker of an idle owned session. Returns the scenario's result
/// (the exchange's status, whether `wait_closed` resolved `Ok`, and
/// `is_finished`), whether the quiesce completed in time, and how many workers
/// were forced.
fn quiesce_with_an_idle_session(
    protocol: CodecProtocol,
) -> (Option<(Option<u16>, bool, bool)>, bool, usize) {
    let origin = Origin::start(protocol);
    let address = origin.address;
    if protocol == CodecProtocol::Http3 {
        // One exchange on a connection of its own first, so that the TLS
        // stack's one-time RNG seeding stays out of the RTT samples that set
        // how long the measured session's close takes.
        run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            exchange(&session, Exchange::Fixed).await;
            close(&session).await;
        });
    }
    let (ready, readiness) = mpsc::channel();
    let mut owner = RuntimeOwner::start(RuntimeConfig {
        workers: 1,
        command_capacity: 4,
    })
    .expect("owner starts");
    let runtime = owner.handle();
    let worker = runtime.worker(0).expect("worker exists");
    let scenario = worker
        .call_local(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let status = exchange(&session, Exchange::Fixed).await.status;
            until(|| session.is_idle()).await;
            ready.send(()).expect("the test waits");
            let closed = session.wait_closed().await.is_ok();
            (status, closed, session.is_finished())
        })
        .expect("scenario admitted");
    readiness
        .recv_timeout(TIMEOUT)
        .expect("the session is idle");
    let (outcome, quiesced) =
        wait(async { tokio::join!(scenario, runtime.quiesce(Duration::from_secs(2))) });
    let forced = owner.join().map_or(usize::MAX, |join| join.workers_forced);
    (outcome.ok(), quiesced.is_ok(), forced)
}

/// On HTTP/3 the endpoint's driver and the session's run both drain the
/// connection, and it closes once, without error.
#[test]
fn worker_quiescence_closes_an_idle_session() {
    for &protocol in DIALED {
        assert_eq!(
            quiesce_with_an_idle_session(protocol),
            (Some((Some(200), true, true)), true, 0),
            "{protocol:?}"
        );
    }
}

/// Runs `factory` on a one-worker runtime, with a handle to that runtime so
/// the scenario can begin quiescence itself, then quiesces it: every session
/// the scenario left must close without a forced worker.
fn run_on_quiescing_worker<Output, Factory, Work>(factory: Factory) -> Output
where
    Output: Send + 'static,
    Factory: FnOnce(WorkerContext, RuntimeHandle) -> Work + Send + 'static,
    Work: Future<Output = Output> + 'static,
{
    let mut owner = RuntimeOwner::start(RuntimeConfig {
        workers: 1,
        command_capacity: 4,
    })
    .expect("owner starts");
    let runtime = owner.handle();
    let worker = runtime.worker(0).expect("worker exists");
    let scenario_runtime = runtime.clone();
    let result = wait(
        worker
            .call_local(move |context| factory(context, scenario_runtime))
            .expect("scenario admitted"),
    )
    .expect("scenario ends");
    wait(runtime.quiesce(TIMEOUT)).expect("all scopes joined");
    assert_eq!(owner.join().expect("physical join").workers_forced, 0);
    result
}

/// Attaches an owned session to a loopback connection to `address`, with
/// `cancellation` as the attachment's token.
async fn attach_to_origin(
    context: &WorkerContext,
    address: SocketAddr,
    protocol: CodecProtocol,
    session: SessionParams,
    cancellation: CancellationToken,
) -> OwnedClientSession {
    let stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("application connector");
    let local = endpoint(stream.local_addr().expect("local address"));
    let transport = adopt_local(
        context,
        EstablishedIo::new(stream, local, endpoint(address), None),
        ByteStreamLimits::new(64 * 1024, 64 * 1024, 8).expect("bounded transport"),
    )
    .expect("I/O adopted");
    let mut options = ClientAttachOptions::new(protocol, TransportSecurity::Plaintext);
    options.session = session;
    options.cancellation = cancellation;
    OwnedClientSession::attach(context, transport, options).expect("owned session attaches")
}

/// Cancelling the attachment closes the session's admission immediately,
/// before its run observes the cancellation, so a reservation fails with
/// `DROPPED` as `ClientSession::reserve_request` does.
#[test]
fn attachment_cancellation_closes_admission_before_the_run_observes_it() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let attachment = CancellationSource::new();
            let session =
                attach_to_origin(&context, address, protocol, untimed(), attachment.token()).await;
            let open = session.available_capacity() > 0;
            attachment.request_cancellation();
            let capacity = session.available_capacity();
            let reserved = session.reserve_request().err().map(|error| error.code());
            let closed = session.wait_closed().await.err().map(|error| error.code());
            (open, capacity, reserved, closed)
        });
        assert_eq!(
            observed,
            (
                true,
                0,
                Some(HttpErrorCode::DROPPED),
                Some(HttpErrorCode::CORO_CANCELLED)
            ),
            "{protocol:?}"
        );
    }
}

/// Worker quiescence closes an idle session's admission immediately, before
/// its run observes it, so a reservation fails with `DROPPED` as
/// `ClientSession::reserve_request` does. The session then closes.
#[test]
fn worker_quiescence_closes_admission_before_the_run_observes_it() {
    for &protocol in DIALED {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_quiescing_worker(move |context, runtime| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let status = exchange(&session, Exchange::Fixed).await.status;
            until(|| session.is_idle()).await;
            let open = session.available_capacity() > 0;
            drop(runtime.quiesce(TIMEOUT));
            assert!(!context.handle().is_accepting(), "quiescence has begun");
            let capacity = session.available_capacity();
            let reserved = session.reserve_request().err().map(|error| error.code());
            let closed = session.wait_closed().await.is_ok();
            (status, open, capacity, reserved, closed)
        });
        assert_eq!(
            observed,
            (Some(200), true, 0, Some(HttpErrorCode::DROPPED), true),
            "{protocol:?}"
        );
    }
}

/// The contained panics `worker` counted since `start`, by scope: exchange,
/// connection, driver.
fn contained_panic_counts(worker: &WorkerHandle, start: &WorkerPollStats) -> (u64, u64, u64) {
    let delta = worker.poll_stats().since(start);
    (
        delta.contained_exchange_panics,
        delta.contained_connection_panics,
        delta.contained_driver_panics,
    )
}

/// A request body that panics when dropped, after requesting `cancel`'s
/// cancellation when it has one.
struct PanicOnDrop {
    body: HttpSourceHolder,
    cancel: Option<CancellationSource>,
}

impl HttpSource for PanicOnDrop {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        HttpSource::read_header_event(&mut self.body)
    }

    fn read_body_event(
        &mut self,
        maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        HttpSource::read_body_event(&mut self.body, maximum)
    }

    fn stop_reading(&mut self, error: Option<HttpErrorCode>) {
        HttpSource::stop_reading(&mut self.body, error);
    }
}

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel.request_cancellation();
        }
        if !std::thread::panicking() {
            panic!("the refused request's body panics when dropped");
        }
    }
}

fn panicking_body(body: HttpSourceHolder, cancel: Option<CancellationSource>) -> HttpSourceHolder {
    HttpSourceHolder::new(Box::new(PanicOnDrop { body, cancel }))
}

/// Queues an upload whose body panics when dropped on an idle `session`, then
/// begins its worker's quiescence before the run polls again, so the
/// quiescence drain refuses the queued request and drops that body. Returns
/// the refused submission's error code.
async fn queue_a_panicking_upload_then_quiesce(
    session: &OwnedClientSession,
    runtime: &RuntimeHandle,
    cancel: Option<CancellationSource>,
) -> Option<HttpErrorCode> {
    until(|| session.is_idle()).await;
    let (head, body) = Exchange::Echo.request().await;
    let submission = reserve_owned(session).await.submit(
        head,
        panicking_body(body, cancel),
        CancellationToken::never(),
    );
    drop(runtime.quiesce(TIMEOUT));
    submission.await.err().map(|error| error.code())
}

/// A body that panics while worker quiescence's drain refuses its queued
/// request is contained as `ClientSession` contains a drain callback's panic.
/// The session is cancelled, its run's I/O cleanup completes without a forced
/// worker, and `wait_closed` fails `INTERNAL_ERROR`. The run scope counts the
/// panic at connection scope.
#[test]
fn a_panic_in_the_quiescence_drain_cancels_the_session_and_completes_its_cleanup() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_quiescing_worker(move |context, runtime| async move {
            let worker = context.handle().clone();
            let start = worker.poll_stats();
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let status = exchange(&session, Exchange::Fixed).await.status;
            let refused = queue_a_panicking_upload_then_quiesce(&session, &runtime, None).await;
            let closed = session
                .wait_closed()
                .await
                .err()
                .map(|error| (error.code(), error.message().to_vec()));
            (
                status,
                refused,
                closed,
                session.is_finished(),
                contained_panic_counts(&worker, &start),
            )
        });
        assert_eq!(
            observed,
            (
                Some(200),
                Some(HttpErrorCode::REFUSED_STREAM),
                Some((
                    HttpErrorCode::INTERNAL_ERROR,
                    b"session drain callback panicked".to_vec()
                )),
                true,
                (0, 1, 0)
            ),
            "{protocol:?}"
        );
    }
}

/// A failed quiescence drain cancels the session without notifying its pool, so the session
/// sets the selection-index flag that its pool passed to `bind_pool`, as its cancellation does.
/// A drain that closes admission leaves the flag alone. The pool is already gone, so only the
/// session can set the flag.
#[test]
fn a_failed_quiescence_drain_unsettles_its_pool_s_index() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let observed = [false, true].map(|fail| {
            let origin = Origin::start(protocol);
            let address = origin.address;
            run_on_quiescing_worker(move |context, runtime| async move {
                let session = connect_owned(&context, address, protocol, untimed()).await;
                let unsettled = Rc::new(Cell::new(false));
                session.bind_pool(Weak::new(), Some(Rc::clone(&unsettled)));
                let status = exchange(&session, Exchange::Fixed).await.status;
                if fail {
                    queue_a_panicking_upload_then_quiesce(&session, &runtime, None).await;
                } else {
                    until(|| session.is_idle()).await;
                    drop(runtime.quiesce(TIMEOUT));
                }
                let _ = session.wait_closed().await;
                (status, unsettled.get())
            })
        });
        assert_eq!(
            observed,
            [(Some(200), false), (Some(200), true)],
            "{protocol:?}: (status, unsettled) after a clean drain, then a failed one"
        );
    }
}

/// An attachment cancellation requested inside worker quiescence's drain wins
/// over the drain's failure, as `ClientSession`'s attachment cancellation
/// wins over its quiescence.
#[test]
fn an_attachment_cancellation_wins_over_a_failed_quiescence_drain() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_quiescing_worker(move |context, runtime| async move {
            let attachment = CancellationSource::new();
            let token = attachment.token();
            let session = attach_to_origin(&context, address, protocol, untimed(), token).await;
            let status = exchange(&session, Exchange::Fixed).await.status;
            let refused =
                queue_a_panicking_upload_then_quiesce(&session, &runtime, Some(attachment)).await;
            let closed = session.wait_closed().await.err().map(|error| error.code());
            (status, refused, closed)
        });
        assert_eq!(
            observed,
            (
                Some(200),
                Some(HttpErrorCode::REFUSED_STREAM),
                Some(HttpErrorCode::CORO_CANCELLED)
            ),
            "{protocol:?}"
        );
    }
}

/// Worker quiescence after an attachment cancellation leaves the session to
/// the cancellation, as `ClientSession`'s owner does not drain a cancelled
/// session. A queued request fails `CORO_CANCELLED` rather than being refused
/// as drained.
#[test]
fn quiescence_after_an_attachment_cancellation_does_not_drain_the_session() {
    for protocol in [CodecProtocol::Http11, CodecProtocol::Http2] {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_quiescing_worker(move |context, runtime| async move {
            let attachment = CancellationSource::new();
            let session =
                attach_to_origin(&context, address, protocol, untimed(), attachment.token()).await;
            let status = exchange(&session, Exchange::Fixed).await.status;
            until(|| session.is_idle()).await;
            let (head, body) = Exchange::Fixed.request().await;
            let submission =
                reserve_owned(&session)
                    .await
                    .submit(head, body, CancellationToken::never());
            attachment.request_cancellation();
            drop(runtime.quiesce(TIMEOUT));
            let refused = submission.await.err().map(|error| error.code());
            let closed = session.wait_closed().await.err().map(|error| error.code());
            (status, refused, closed)
        });
        assert_eq!(
            observed,
            (
                Some(200),
                Some(HttpErrorCode::CORO_CANCELLED),
                Some(HttpErrorCode::CORO_CANCELLED)
            ),
            "{protocol:?}"
        );
    }
}

/// Requests its canceller's cancellation when its last clone drops, which is
/// when the owned HTTP/2 driver holding it is destroyed in its run's final
/// poll.
#[derive(Clone)]
struct CancelOnLastDrop {
    _canceller: Rc<Canceller>,
}

struct Canceller(CancellationSource);

impl Drop for Canceller {
    fn drop(&mut self) {
        self.0.request_cancellation();
    }
}

impl HeaderIndexingStrategy for CancelOnLastDrop {
    fn index_header(&self, _name: &HeaderName, _value: &[u8], _name_exists: bool) -> bool {
        false
    }

    fn clone_box(&self) -> Box<dyn HeaderIndexingStrategy> {
        Box::new(self.clone())
    }
}

/// An attachment cancellation requested during the run's final poll, while the
/// owned HTTP/2 driver destroys its header indexing strategy, fails
/// `wait_closed` with `CORO_CANCELLED`. `ClientSession`'s owner does the same
/// because it rechecks its attachment after its run's cleanup.
#[test]
fn an_attachment_cancellation_during_the_run_s_final_poll_fails_wait_closed() {
    let origin = Origin::start(CodecProtocol::Http2);
    let address = origin.address;
    let observed = run_on_worker(move |context| async move {
        let attachment = CancellationSource::new();
        let token = attachment.token();
        let session = SessionParams {
            header_indexing_strategy: Some(Rc::new(CancelOnLastDrop {
                _canceller: Rc::new(Canceller(attachment)),
            })),
            ..untimed()
        };
        let session = attach_to_origin(
            &context,
            address,
            CodecProtocol::Http2,
            session,
            token.clone(),
        )
        .await;
        let status = exchange(&session, Exchange::Fixed).await.status;
        let before = token.is_cancellation_requested();
        session.close_when_idle().expect("owned session drains");
        let closed = session.wait_closed().await.err().map(|error| error.code());
        (status, before, token.is_cancellation_requested(), closed)
    });
    assert_eq!(
        observed,
        (Some(200), false, true, Some(HttpErrorCode::CORO_CANCELLED))
    );
}

/// The request header that makes [`PanicsOnHeader`] panic.
#[cfg(panic = "unwind")]
const PANIC_HEADER: &str = "x-panic";

/// A header indexing strategy that panics when the owned HTTP/2 driver's
/// encoder queries [`PANIC_HEADER`]. Only the driver's turn catches the panic,
/// not a narrower boundary.
#[cfg(panic = "unwind")]
#[derive(Clone)]
struct PanicsOnHeader;

#[cfg(panic = "unwind")]
impl HeaderIndexingStrategy for PanicsOnHeader {
    fn index_header(&self, name: &HeaderName, _value: &[u8], _name_exists: bool) -> bool {
        if name.as_bytes() == PANIC_HEADER.as_bytes() {
            panic!("the header indexing strategy panics");
        }
        false
    }

    fn clone_box(&self) -> Box<dyn HeaderIndexingStrategy> {
        Box::new(self.clone())
    }
}

/// A panic in an owned HTTP/2 session's driver, outside any narrower boundary,
/// ends only that session. Its run returns `Err(INTERNAL_ERROR)` once its
/// teardown has joined native I/O, the run scope publishes that to
/// `wait_closed` without panicking, and the panic is counted at driver scope.
/// The worker then serves a second session and quiesces without forcing.
#[cfg(panic = "unwind")]
#[test]
fn owned_client_session_driver_panic_does_not_fail_the_worker() {
    let origin = Origin::start(CodecProtocol::Http2);
    let address = origin.address;
    let observed = run_on_worker(move |context| async move {
        let worker = context.handle().clone();
        let start = worker.poll_stats();
        let params = SessionParams {
            header_indexing_strategy: Some(Rc::new(PanicsOnHeader)),
            ..untimed()
        };
        let session = connect_owned(&context, address, CodecProtocol::Http2, params).await;
        let status = exchange(&session, Exchange::Fixed).await.status;
        let (mut head, body) = Exchange::Fixed.request().await;
        head.headers_mut().headers_mut().add(PANIC_HEADER, "1");
        let failed = reserve_owned(&session)
            .await
            .submit(head, body, CancellationToken::never())
            .await
            .err()
            .map(|error| error.code());
        let closed = session
            .wait_closed()
            .await
            .err()
            .map(|error| (error.code(), error.message().to_vec()));
        let counts = contained_panic_counts(&worker, &start);
        let next = connect_owned(&context, address, CodecProtocol::Http2, untimed()).await;
        let served = exchange(&next, Exchange::Fixed).await.status;
        close(&next).await;
        (
            status,
            failed,
            closed,
            session.is_finished(),
            counts,
            served,
        )
    });
    assert_eq!(
        observed,
        (
            Some(200),
            Some(HttpErrorCode::INTERNAL_ERROR),
            Some((
                HttpErrorCode::INTERNAL_ERROR,
                b"owned H2 callback panicked".to_vec()
            )),
            true,
            (0, 0, 1),
            Some(200)
        )
    );
}

/// An upload whose first body read panics, counting its `stop_reading` calls
/// and drops.
#[cfg(panic = "unwind")]
struct PanickingUpload {
    stops: Rc<Cell<u32>>,
    drops: Rc<Cell<u32>>,
}

#[cfg(panic = "unwind")]
impl HttpSource for PanickingUpload {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(std::future::ready(Err(HttpError::with_message(
            HttpErrorCode::INTERNAL_ERROR,
            "an upload's head is submitted apart from it",
        ))))
    }

    fn read_body_event(
        &mut self,
        _maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        panic!("the upload read panics");
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {
        self.stops.set(self.stops.get() + 1);
    }
}

#[cfg(panic = "unwind")]
impl Drop for PanickingUpload {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

/// A pooled owned HTTP/2 session outlives a request whose upload panics. The
/// request is written, then its upload's first read panics. Its response fails
/// `CORO_CANCELLED` as for a failed upload, its source is dropped without
/// `stop_reading`, the panic is counted at exchange scope, and the pool's next
/// acquisition takes the same session, which serves it without another dial.
/// `/hang` never responds, so only the upload's failure ends the first
/// response.
#[cfg(panic = "unwind")]
#[test]
fn owned_pool_keeps_a_session_after_an_h2_upload_panic() {
    let origin = Origin::start(CodecProtocol::Http2);
    let address = origin.address;
    let observed = run_on_worker(move |context| async move {
        let worker = context.handle().clone();
        let start = worker.poll_stats();
        let pool = OwnedHttpSessionPool::new(
            context.clone(),
            socket_address(address),
            PoolParams {
                max_connections: 4,
                ..one_connection()
            },
            plaintext(CodecProtocol::Http2),
            untimed(),
        )
        .expect("the pool accepts its parameters");
        let first = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("first acquisition");
        let upload = BufQueue::copy_from_slice(b"upload", 6).expect("bounded upload");
        let mut request = HttpSourceHolder::new(Box::new(
            HttpFixedSource::make_fixed_request("/hang", HttpMethod::Post, Some(upload))
                .expect("valid request"),
        ));
        let mut head = request.read_header_event().await.expect("request head");
        head.headers_mut()
            .headers_mut()
            .add("host", "origin.example");
        assert!(!head.eom(), "the request has an upload");
        let stops = Rc::new(Cell::new(0));
        let drops = Rc::new(Cell::new(0));
        let upload = HttpSourceHolder::new(Box::new(PanickingUpload {
            stops: Rc::clone(&stops),
            drops: Rc::clone(&drops),
        }));
        let response = first
            .reservation
            .submit(head, upload, CancellationToken::never())
            .await
            .expect("the request head is written before its upload is read");
        let mut source = response.source.into_source_owner().into_source_holder();
        let failed = read(&mut source).await.error;
        until(|| first.session.is_idle() || first.session.is_finished()).await;
        let finished = first.session.is_finished();
        let second = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("second acquisition");
        let same = second.session.connection_context().local_endpoint()
            == first.session.connection_context().local_endpoint();
        let (head, body) = Exchange::Fixed.request().await;
        let response = second
            .reservation
            .submit(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let mut source = response.source.into_source_owner().into_source_holder();
        let served = read(&mut source).await.status;
        let stats = pool.stats();
        (
            failed,
            (stops.get(), drops.get()),
            finished,
            same,
            served,
            (
                pool.session_count(),
                stats.connect_attempts,
                stats.sessions_closed,
            ),
            contained_panic_counts(&worker, &start),
        )
    });
    assert_eq!(
        observed,
        (
            Some(HttpErrorCode::CORO_CANCELLED),
            (0, 1),
            false,
            true,
            Some(200),
            (1, 1, 0),
            (1, 0, 0)
        )
    );
}

/// A pooled owned HTTP/1.1 session ends with its request when that request's
/// upload panics. HTTP/1.1 cannot drop half a message, so the request fails as
/// a failed upload does, its source is dropped without `stop_reading`, and its
/// connection resets with `Err(INTERNAL_ERROR)` instead of the panic failing
/// the worker. The panic is counted at exchange scope, and the pool's next
/// acquisition dials a new session, which serves it. `/hang` never responds, so
/// only the upload's failure ends the first response.
#[cfg(panic = "unwind")]
#[test]
fn owned_pool_replaces_a_session_after_an_h1_upload_panic() {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    let observed = run_on_worker(move |context| async move {
        let worker = context.handle().clone();
        let start = worker.poll_stats();
        let pool = OwnedHttpSessionPool::new(
            context.clone(),
            socket_address(address),
            PoolParams {
                max_connections: 4,
                ..one_connection()
            },
            plaintext(CodecProtocol::Http11),
            untimed(),
        )
        .expect("the pool accepts its parameters");
        let first = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("first acquisition");
        let upload = BufQueue::copy_from_slice(b"upload", 6).expect("bounded upload");
        let mut request = HttpSourceHolder::new(Box::new(
            HttpFixedSource::make_fixed_request("/hang", HttpMethod::Post, Some(upload))
                .expect("valid request"),
        ));
        let mut head = request.read_header_event().await.expect("request head");
        head.headers_mut()
            .headers_mut()
            .add("host", "origin.example");
        assert!(!head.eom(), "the request has an upload");
        let stops = Rc::new(Cell::new(0));
        let drops = Rc::new(Cell::new(0));
        let upload = HttpSourceHolder::new(Box::new(PanickingUpload {
            stops: Rc::clone(&stops),
            drops: Rc::clone(&drops),
        }));
        let response = first
            .reservation
            .submit(head, upload, CancellationToken::never())
            .await
            .expect("the request is committed before its upload is read");
        let mut source = response.source.into_source_owner().into_source_holder();
        let failed = read(&mut source).await.error;
        until(|| first.session.is_finished()).await;
        let second = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("second acquisition");
        let other = second.session.connection_context().local_endpoint()
            != first.session.connection_context().local_endpoint();
        let (head, body) = Exchange::Fixed.request().await;
        let response = second
            .reservation
            .submit(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let mut source = response.source.into_source_owner().into_source_holder();
        let served = read(&mut source).await.status;
        let stats = pool.stats();
        (
            failed,
            (stops.get(), drops.get()),
            first.session.is_finished(),
            other,
            served,
            (
                pool.session_count(),
                stats.connect_attempts,
                stats.sessions_closed,
            ),
            contained_panic_counts(&worker, &start),
        )
    });
    assert_eq!(
        observed,
        (
            Some(HttpErrorCode::CORO_CANCELLED),
            (0, 1),
            true,
            true,
            Some(200),
            (1, 2, 1),
            (1, 0, 0)
        )
    );
}

/// On HTTP/2 and HTTP/3, which have no pull-through exchanges, a pull-through
/// submission is refused with `INVALID_STATE_TRANSITION` before it reaches the
/// driver. It does not report `request_unprocessed`, so a stale-connection
/// retry would not repeat it. The session then serves a plain exchange as its
/// first committed request.
#[test]
fn submit_pull_through_is_refused_on_multiplexed_sessions() {
    for &protocol in DIALED
        .iter()
        .filter(|&&protocol| protocol != CodecProtocol::Http11)
    {
        let origin = Origin::start(protocol);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, protocol, untimed()).await;
            let (head, body) = Exchange::Fixed.request().await;
            let mut submission = reserve_owned(&session).await.submit_pull_through(
                head,
                body,
                CancellationToken::never(),
            );
            let refused = (&mut submission).await.err().map(|error| error.code());
            let progress = (
                submission.request_unprocessed(),
                submission.sequence_number(),
            );
            let next = exchange(&session, Exchange::Fixed).await;
            close(&session).await;
            (refused, progress, next.status, next.sequence)
        });
        assert_eq!(
            observed,
            (
                Some(HttpErrorCode::INVALID_STATE_TRANSITION),
                (false, None),
                Some(200),
                0
            ),
            "{protocol:?}"
        );
    }
}

/// Every owned HTTP/1.1 session runs with `run_pull_through`, so each exchange
/// selects how its response is read, without a session option. A pull-through
/// exchange, then a plain one, then another pull-through one share one
/// connection.
#[test]
fn every_owned_http1_session_takes_pull_through_and_plain_exchanges() {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    let observed = run_on_worker(move |context| async move {
        let session = connect_owned(&context, address, CodecProtocol::Http11, untimed()).await;
        let mut observed = Vec::new();
        for pull_through in [true, false, true] {
            if pull_through {
                let (head, body) = Exchange::Fixed.request().await;
                let mut response = reserve_owned(&session)
                    .await
                    .submit_pull_through(head, body, CancellationToken::never())
                    .await
                    .expect("a pull-through request is committed");
                let received = read_pull_through(&mut response.body).await;
                observed.push((received.status, received.body.len(), response.sequence));
            } else {
                let received = exchange(&session, Exchange::Fixed).await;
                observed.push((received.status, received.body.len(), received.sequence));
            }
        }
        close(&session).await;
        observed
    });
    let fixed = observed[1].1;
    assert_eq!(
        observed,
        [
            (Some(200), fixed, 0),
            (Some(200), fixed, 1),
            (Some(200), fixed, 2)
        ]
    );
}

/// Connects an owned HTTP/1.1 session, which takes pull-through exchanges.
async fn connect_pull_through(context: &WorkerContext, address: SocketAddr) -> OwnedClientSession {
    connect_owned(context, address, CodecProtocol::Http11, untimed()).await
}

/// Reads a pull-through response through its body, as `read` reads a source.
async fn read_pull_through(body: &mut OwnedClientPullThroughBody) -> Received {
    let head = match poll_fn(|context| body.poll_header(context)).await {
        Ok(head) => head,
        Err(error) => {
            return Received {
                error: Some(error.code()),
                ..Received::default()
            };
        }
    };
    if head.eom() {
        let mut received = Received::default();
        received.head(&head);
        return received;
    }
    let mut received = read_pull_through_body(body).await;
    received.head(&head);
    received
}

/// Reads a pull-through response's remaining body events to its end or error.
async fn read_pull_through_body(body: &mut OwnedClientPullThroughBody) -> Received {
    let mut received = Received::default();
    loop {
        match poll_fn(|context| body.poll_body(context, u32::MAX)).await {
            Ok(event) => {
                received.body_event(&event);
                if event.eom() {
                    return received;
                }
            }
            Err(error) => {
                received.error = Some(error.code());
                return received;
            }
        }
    }
}

/// One pull-through exchange on `session`, read to its end through its body.
async fn pull_through_exchange(session: &OwnedClientSession, exchange: Exchange) -> Received {
    let (head, body) = exchange.request().await;
    let mut response = reserve_owned(session)
        .await
        .submit_pull_through(head, body, CancellationToken::never())
        .await
        .expect("request is committed");
    let mut received = read_pull_through(&mut response.body).await;
    received.sequence = response.sequence;
    received
}

/// A pull-through session's responses, read through their bodies, equal an
/// owned session's for the `Exchange::TABLE` exchanges on one HTTP/1.1
/// connection: a fixed body, a 128 KiB upload echoed (the body takes the drive
/// only once the upload is written), a streamed body with trailers, a 204,
/// HEAD and a 300 000-byte body.
#[test]
fn pull_through_responses_equal_owned_responses_over_http1() {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    let (owned, pulled) = run_on_worker(move |context| async move {
        let owned = through_owned_session(&context, address, CodecProtocol::Http11).await;
        let session = connect_pull_through(&context, address).await;
        let mut pulled = Vec::new();
        for entry in Exchange::TABLE {
            pulled.push(pull_through_exchange(&session, entry).await);
        }
        close(&session).await;
        (owned, pulled)
    });
    assert_eq!(pulled, owned);
    assert_eq!(
        pulled
            .iter()
            .map(|received| (
                received.status,
                received.body.len(),
                received.trailers.len(),
                received.error,
                received.sequence,
            ))
            .collect::<Vec<_>>(),
        [
            (Some(200), 10, 0, None, 0),
            (Some(201), UPLOAD, 0, None, 1),
            (Some(200), 11, 1, None, 2),
            (Some(204), 0, 0, None, 3),
            (Some(200), 0, 0, None, 4),
            (Some(200), LARGE, 0, None, 5),
        ],
        "every exchange of the table is served through its pull-through body"
    );
}

/// Reads a slow response's head and its body events through `body` until one
/// carries bytes. Returns the head's status and that event's bytes, which are
/// empty if the response ended first.
async fn pull_through_head_and_first_chunk(
    body: &mut OwnedClientPullThroughBody,
) -> (Option<u16>, Vec<u8>) {
    let head = poll_fn(|context| body.poll_header(context))
        .await
        .expect("response head");
    let mut received = Received::default();
    received.head(&head);
    let mut eom = head.eom();
    while !eom && received.body.is_empty() {
        let event = poll_fn(|context| body.poll_body(context, u32::MAX))
            .await
            .expect("response body");
        received.body_event(&event);
        eom = event.eom();
    }
    (received.status, received.body)
}

/// What `wait_closed` reports, within 2 s, once the consumer of a slow
/// response stops after its first chunk. On a pull-through session it stops
/// its body, which stays alive until then. On an owned session it drops its
/// response's source. Returns the status, whether a chunk was read first, and
/// whether the run reset its transport or the error's code.
fn closed_after_retiring_a_slow_response(
    pull_through: bool,
) -> (Option<u16>, bool, Result<bool, HttpErrorCode>) {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    run_on_worker(move |context| async move {
        let (head, body) = Exchange::Slow.request().await;
        let within = |session: &OwnedClientSession| {
            tokio::time::timeout(Duration::from_secs(2), session.wait_closed())
        };
        if pull_through {
            let session = connect_pull_through(&context, address).await;
            let mut response = reserve_owned(&session)
                .await
                .submit_pull_through(head, body, CancellationToken::never())
                .await
                .expect("request is committed");
            let (status, chunk) = pull_through_head_and_first_chunk(&mut response.body).await;
            let chunk = !chunk.is_empty();
            response.body.stop(None);
            let closed = within(&session)
                .await
                .expect("the connection closes while its stopped body lives");
            drop(response);
            (
                status,
                chunk,
                closed
                    .map(|summary| summary.reset)
                    .map_err(|error| error.code()),
            )
        } else {
            let session = connect_owned(&context, address, CodecProtocol::Http11, untimed()).await;
            let response = reserve_owned(&session)
                .await
                .submit(head, body, CancellationToken::never())
                .await
                .expect("request is committed");
            let mut source = response.source.into_source_owner().into_source_holder();
            let head = source.read_header_event().await.expect("response head");
            let mut observed = (head.headers().response_status(), false);
            let mut eom = head.eom();
            while !eom && !observed.1 {
                let event = source
                    .read_body_event(u32::MAX)
                    .await
                    .expect("response body");
                observed.1 = event.as_body().is_some();
                eom = event.eom();
            }
            drop(source);
            let closed = within(&session).await.expect("the connection closes");
            (
                observed.0,
                observed.1,
                closed
                    .map(|summary| summary.reset)
                    .map_err(|error| error.code()),
            )
        }
    })
}

/// Stopping a pull-through body mid-response closes its connection as
/// dropping an owned response's source does, even while the body is still
/// alive. The stop retires the read, clears the source and returns the drive
/// to the run.
#[test]
fn a_stopped_pull_through_body_closes_its_connection_as_a_dropped_owned_source_does() {
    let pulled = closed_after_retiring_a_slow_response(true);
    assert_eq!(pulled, closed_after_retiring_a_slow_response(false));
    assert_eq!((pulled.0, pulled.1), (Some(200), true));
}

/// An attachment cancellation while a pull-through body holds the drive and is
/// not being read cancels the session. The scope's stop check cancels the
/// connection, which takes the drive back, so the run fails the exchange and
/// completes, and `wait_closed` fails `CORO_CANCELLED` before the body is read
/// again. The body's next read returns that error.
#[test]
fn pull_through_attachment_cancellation_while_held_cancels_the_session() {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    let observed = run_on_worker(move |context| async move {
        let attachment = CancellationSource::new();
        let session = attach_to_origin(
            &context,
            address,
            CodecProtocol::Http11,
            untimed(),
            attachment.token(),
        )
        .await;
        let (head, body) = Exchange::Slow.request().await;
        let mut response = reserve_owned(&session)
            .await
            .submit_pull_through(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let (status, chunk) = pull_through_head_and_first_chunk(&mut response.body).await;
        let chunk = !chunk.is_empty();
        attachment.request_cancellation();
        let closed = tokio::time::timeout(Duration::from_secs(2), session.wait_closed())
            .await
            .map(|closed| closed.err().map(|error| error.code()));
        let next = poll_fn(|context| response.body.poll_body(context, u32::MAX))
            .await
            .err()
            .map(|error| error.code());
        (status, chunk, closed, next, session.is_finished())
    });
    assert_eq!(
        observed,
        (
            Some(200),
            true,
            Ok(Some(HttpErrorCode::CORO_CANCELLED)),
            Some(HttpErrorCode::CORO_CANCELLED),
            true
        )
    );
}

/// Worker quiescence while a pull-through body holds the drive closes the
/// session's admission immediately and drains it without taking the drive
/// back. The body reads the rest of its response, then the session closes and
/// the worker quiesces without forcing.
#[test]
fn pull_through_worker_quiescence_while_held_drains_after_the_exchange() {
    let origin = Origin::start(CodecProtocol::Http11);
    let address = origin.address;
    let observed = run_on_quiescing_worker(move |context, runtime| async move {
        let session = connect_pull_through(&context, address).await;
        let (head, body) = Exchange::Slow.request().await;
        let mut response = reserve_owned(&session)
            .await
            .submit_pull_through(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let (status, mut body) = pull_through_head_and_first_chunk(&mut response.body).await;
        assert!(!body.is_empty(), "the body holds the drive mid-response");
        drop(runtime.quiesce(TIMEOUT));
        assert!(!context.handle().is_accepting(), "quiescence has begun");
        let reserved = session.reserve_request().err().map(|error| error.code());
        let mut rest = read_pull_through_body(&mut response.body).await;
        body.append(&mut rest.body);
        let closed = session.wait_closed().await.is_ok();
        (
            status,
            body,
            rest.error,
            reserved,
            closed,
            session.is_finished(),
        )
    });
    assert_eq!(
        observed,
        (
            Some(200),
            b"chunk".repeat(SLOW_CHUNKS),
            None,
            Some(HttpErrorCode::DROPPED),
            true,
            true
        )
    );
}

/// A loopback origin that responds on its first connection with a
/// `Content-Length: 100` head and 10 body bytes. When the client sends on the
/// returned sender, it closes the connection and acknowledges on the returned
/// receiver. With `replace`, it then serves an `ok` response on a second
/// connection, which it reads until the client closes it.
fn eof_mid_response_origin(
    replace: bool,
) -> (
    SocketAddr,
    mpsc::Sender<()>,
    mpsc::Receiver<()>,
    std::thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("origin binds");
    let address = listener.local_addr().expect("origin address");
    let (close, closing) = mpsc::channel();
    let (closed, closures) = mpsc::channel();
    let origin = std::thread::spawn(move || {
        let (mut first, _) = listener.accept().expect("origin accepts");
        read_head(&mut first).expect("request head");
        first
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n0123456789")
            .expect("origin answers in part");
        closing.recv().expect("the client asks for the close");
        drop(first);
        closed.send(()).expect("the client waits");
        if replace {
            let (mut second, _) = listener.accept().expect("origin accepts the replacement");
            read_head(&mut second).expect("replacement request head");
            second
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .expect("origin answers");
            let mut rest = Vec::new();
            let _ = second.read_to_end(&mut rest);
        }
    });
    (address, close, closures, origin)
}

/// Pool parameters with one connection, a 1 s connect timeout and no maximum
/// age.
fn one_connection() -> PoolParams {
    PoolParams {
        max_connections: 1,
        connect_timeout: Duration::from_secs(1),
        max_age: Duration::ZERO,
        ..PoolParams::default()
    }
}

/// While a pull-through body holds the drive and is not read, an upstream EOF
/// inside its response is not applied, so its pool still counts the session
/// open. The body's next read applies it, and the driver's `admission_closed`,
/// which runs inside that read, reaches the pool there. The session is
/// draining when the read returns, and the waiter it wakes dials a
/// replacement and is served on it. An owned session's run, the control,
/// applies the EOF immediately.
#[test]
fn admission_closed_during_an_inline_drive_reaches_the_pool() {
    let (address, close, closures, origin) = eof_mid_response_origin(true);
    let pulled = run_on_worker(move |context| async move {
        let pool = OwnedHttpSessionPool::new(
            context.clone(),
            socket_address(address),
            one_connection(),
            plaintext(CodecProtocol::Http11),
            untimed(),
        )
        .expect("the pool accepts its parameters");
        let first = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("first acquisition");
        let waiter = pool.get_session_with_reservation(CancellationToken::never());
        tokio::pin!(waiter);
        let waiting = tokio::select! {
            _ = &mut waiter => false,
            () = tokio::time::sleep(Duration::from_millis(20)) => true,
        };
        assert!(waiting, "the only session is reserved");
        let (head, body) = Exchange::Fixed.request().await;
        let mut response = first
            .reservation
            .submit_pull_through(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let (status, chunk) = pull_through_head_and_first_chunk(&mut response.body).await;
        close.send(()).expect("the origin waits");
        received(&closures).await;
        // Time for a run that polls its own driver to apply the EOF.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let draining_before = first.session.is_draining();
        let early = tokio::select! {
            served = &mut waiter => Some(served),
            () = tokio::time::sleep(Duration::from_millis(10)) => None,
        };
        let pending_before = early.is_none();
        let error = poll_fn(|context| response.body.poll_body(context, u32::MAX))
            .await
            .err()
            .map(|error| error.code());
        let draining_after = first.session.is_draining();
        let second = match early {
            Some(served) => served,
            None => waiter.await,
        }
        .expect("the waiter is served");
        let replaced = second.session.connection_context().local_endpoint()
            != first.session.connection_context().local_endpoint();
        let (head, body) = Exchange::Fixed.request().await;
        let mut replacement = second
            .reservation
            .submit_pull_through(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let served = read_pull_through(&mut replacement.body).await;
        (
            status,
            chunk,
            draining_before,
            pending_before,
            error,
            draining_after,
            (served.status, served.body, replaced),
        )
    });
    origin.join().expect("origin ends");

    let (address, close, closures, origin) = eof_mid_response_origin(false);
    let owned = run_on_worker(move |context| async move {
        let pool = OwnedHttpSessionPool::new(
            context.clone(),
            socket_address(address),
            one_connection(),
            plaintext(CodecProtocol::Http11),
            untimed(),
        )
        .expect("the pool accepts its parameters");
        let first = pool
            .get_session_with_reservation(CancellationToken::never())
            .await
            .expect("first acquisition");
        let (head, body) = Exchange::Fixed.request().await;
        let response = first
            .reservation
            .submit(head, body, CancellationToken::never())
            .await
            .expect("request is committed");
        let mut source = response.source.into_source_owner().into_source_holder();
        let head = source.read_header_event().await.expect("response head");
        let mut chunk = Received::default();
        chunk.head(&head);
        while chunk.body.is_empty() {
            let event = source
                .read_body_event(u32::MAX)
                .await
                .expect("response body");
            chunk.body_event(&event);
        }
        close.send(()).expect("the origin waits");
        received(&closures).await;
        until(|| first.session.is_draining()).await;
        let error = loop {
            match source.read_body_event(u32::MAX).await {
                Ok(event) => chunk.body_event(&event),
                Err(error) => break Some(error.code()),
            }
        };
        (chunk.status, chunk.body, error)
    });
    origin.join().expect("origin ends");

    let error = owned.2;
    assert!(error.is_some(), "the EOF fails the owned response");
    assert_eq!(
        owned,
        (Some(200), b"0123456789".to_vec(), error),
        "the control's run applied the EOF without a read"
    );
    assert_eq!(
        pulled,
        (
            Some(200),
            b"0123456789".to_vec(),
            false,
            true,
            error,
            true,
            (Some(200), b"ok".to_vec(), true)
        )
    );
}

/// HTTP/3 sessions against `HttpServer`'s QUIC listener.
#[cfg(all(target_os = "linux", feature = "http3"))]
mod http3 {
    use std::net::Ipv4Addr;
    use std::net::UdpSocket;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::LazyLock;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Waker;
    use std::time::Instant;

    use mvfstr_proto::ClientConfig;
    use mvfstr_proto::TransportConfig;
    use roxygen_core::handler::HandlerSessionContext;
    use roxygen_core::handler::HttpHandler;
    use roxygen_core::handler::HttpHandlerRef;
    use roxygen_core::handler::LocalHandlerFuture;
    use roxygen_h3::client::H3ClientEndpoint;
    use roxygen_h3::client::H3ClientSettings;
    use roxygen_h3::client::H3ClientSettingsBuilder;
    use roxygen_h3::client::H3Failure;
    use roxygen_h3::client::H3FailureKind;
    use roxygen_server::quic::QuicListenerConfig;
    use roxygen_server::quic::QuicTls;
    use roxygen_server::server::HttpServer;
    use roxygen_server::server::ServerConfig;
    use roxygen_transport::tls::builtin_crypto_provider;
    use rustls::NamedGroup;
    use rustls::RootCertStore;
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use rustls::pki_types::ServerName;

    use super::*;
    use crate::owned::Http3ConnectParams;

    /// How soon a silent peer must receive a connection's close: well before the client would
    /// resend its Initial, three times the default 333 ms initial RTT after sending it.
    const CLOSE_BOUND: Duration = Duration::from_millis(500);

    /// The DER certificate and key of `localhost`, which the origin presents and the client
    /// trusts.
    static LOCALHOST: LazyLock<(Vec<u8>, Vec<u8>)> = LazyLock::new(|| {
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
            .expect("a certificate");
        (
            generated.cert.der().to_vec(),
            generated.signing_key.serialized_der().to_vec(),
        )
    });

    /// Serves `/fixed` as the hyper origin does, without its `x-route` field, and never answers
    /// `/hang`.
    struct Routes;

    impl HttpHandler for Routes {
        fn handle_request(
            &self,
            _context: HandlerSessionContext,
            mut request: HttpSourceHolder,
        ) -> LocalHandlerFuture {
            Box::pin(async move {
                let mut head = request.read_header_event().await?;
                let (status, body) = match head.headers_mut().path() {
                    Ok(b"/fixed") => (200, &b"fixed body"[..]),
                    Ok(b"/hang") => std::future::pending().await,
                    _ => (404, &b""[..]),
                };
                let body = BufQueue::copy_from_slice(body, body.len()).expect("a bounded body");
                let response = HttpFixedSource::make_fixed_response(status, Some(body))
                    .expect("a valid response");
                Ok(HttpSourceHolder::new(Box::new(response)))
            })
        }
    }

    /// Starts an `HttpServer` that serves the routes over HTTP/3 on an IPv4 loopback port.
    pub(super) fn origin() -> HttpServer {
        let (certificate, key) = &*LOCALHOST;
        let tls = QuicTls::Certificate {
            chain: vec![CertificateDer::from(certificate.clone())],
            key: PrivatePkcs8KeyDer::from(key.clone()).into(),
        };
        let config = ServerConfig {
            shutdown_on_signals: Vec::new(),
            quic: Some(QuicListenerConfig {
                bind_addresses: vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 0))],
                ..QuicListenerConfig::new(tls)
            }),
            ..ServerConfig::default()
        };
        HttpServer::start(
            config,
            Arc::new(|_| Rc::new(Routes) as HttpHandlerRef),
            None,
        )
        .expect("the HTTP/3 origin starts")
    }

    /// A QUIC client config with `transport` that trusts the origin and offers ALPN `h3`, with
    /// `tweak` applied to its rustls config. It offers X25519 alone, so that its first Initial
    /// fits in one datagram.
    fn client_config(
        transport: Arc<TransportConfig>,
        tweak: fn(&mut rustls::ClientConfig),
    ) -> Arc<ClientConfig> {
        let mut provider = builtin_crypto_provider();
        provider
            .kx_groups
            .retain(|group| group.name() == NamedGroup::X25519);
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(LOCALHOST.0.clone()))
            .expect("the origin's certificate is a root");
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("TLS 1.3")
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![b"h3".to_vec()];
        tweak(&mut tls);
        ClientConfig::builder(Arc::new(tls))
            .transport(transport)
            .build()
            .expect("a QUIC client config")
    }

    /// How `connect` dials.
    pub(super) struct Dial {
        transport: Arc<TransportConfig>,
        tls: fn(&mut rustls::ClientConfig),
        settings: H3ClientSettingsBuilder,
        connect_timeout: Duration,
        cancellation: CancellationToken,
    }

    impl Default for Dial {
        fn default() -> Self {
            Self {
                transport: Arc::new(TransportConfig::default()),
                tls: |_| {},
                settings: H3ClientSettings::builder(),
                connect_timeout: TIMEOUT,
                cancellation: CancellationToken::never(),
            }
        }
    }

    /// Builds the endpoint and the parameters that a dial to `localhost` at `address` needs.
    /// The first call in a process also generates `LOCALHOST`, so a test that times a dial
    /// calls this before it starts its clock.
    fn prepared(
        context: &WorkerContext,
        address: SocketAddr,
        dial: Dial,
    ) -> Result<(H3ClientEndpoint, Http3ConnectParams, CancellationToken), HttpError> {
        let config = client_config(dial.transport, dial.tls);
        let endpoint = H3ClientEndpoint::spawn(context, config.tls().secure_random())?;
        let params = Http3ConnectParams {
            remote: address,
            server_name: ServerName::try_from("localhost").expect("a DNS name"),
            config,
            settings: dial.settings,
            connect_timeout: dial.connect_timeout,
        };
        Ok((endpoint, params, dial.cancellation))
    }

    /// Connects an HTTP/3 session to `localhost` at `address` from a new endpoint on the worker.
    pub(super) async fn connect(
        context: &WorkerContext,
        address: SocketAddr,
        dial: Dial,
    ) -> Result<OwnedClientSession, HttpError> {
        let (endpoint, params, cancellation) = prepared(context, address, dial)?;
        OwnedClientSession::connect_http3(context, &endpoint, params, cancellation).await
    }

    fn limited_to(max_concurrent_requests: u32) -> Dial {
        Dial {
            settings: H3ClientSettings::builder().max_concurrent_requests(max_concurrent_requests),
            ..Dial::default()
        }
    }

    /// Binds a UDP socket on an IPv4 loopback port: a server that never answers.
    fn silent_peer() -> (UdpSocket, SocketAddr) {
        let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a silent peer");
        peer.set_nonblocking(true).expect("a nonblocking peer");
        let address = peer.local_addr().expect("the peer's address");
        (peer, address)
    }

    /// Whether `peer` receives a datagram within `bound`.
    async fn receives_within(peer: &tokio::net::UdpSocket, bound: Duration) -> bool {
        let mut buffer = [0; 2048];
        tokio::time::timeout(bound, peer.recv(&mut buffer))
            .await
            .is_ok_and(|received| received.is_ok())
    }

    /// An HTTP/3 session serves an exchange and reports its protocol and its connection, whose
    /// local endpoint is unknown. Cancelling the dial's token after the session connected does not
    /// affect it.
    #[test]
    fn an_http3_session_serves_exchanges_and_reports_its_connection() {
        let origin = Origin::start(CodecProtocol::Http3);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let dial = CancellationSource::new();
            let session = connect(
                &context,
                address,
                Dial {
                    cancellation: dial.token(),
                    ..Dial::default()
                },
            )
            .await
            .expect("the session connects");
            dial.request_cancellation();
            let received = exchange(&session, Exchange::Fixed).await;
            let metadata = session.connection_context();
            let observed = (
                session.protocol(),
                metadata.http_protocol(),
                metadata.local_endpoint().clone(),
                metadata.peer_endpoint() == &endpoint(address),
                metadata.security(),
                received.status,
                received.body,
            );
            close(&session).await;
            observed
        });
        assert_eq!(
            observed,
            (
                CodecProtocol::Http3,
                Some(CodecProtocol::Http3),
                TransportEndpoint::Unknown,
                true,
                TransportSecurity::Tls,
                Some(200),
                b"fixed body".to_vec()
            )
        );
    }

    /// Cancelling the dial's token while the handshake is unfinished fails the dial with
    /// `CORO_CANCELLED` and closes the connection, whose close reaches the peer long before the
    /// client would resend its Initial (three times the 333 ms initial RTT).
    #[test]
    fn cancelling_the_dial_closes_the_unfinished_connection() {
        let (peer, address) = silent_peer();
        let observed = run_on_worker(move |context| async move {
            let peer = tokio::net::UdpSocket::from_std(peer).expect("the peer's socket");
            let dial = CancellationSource::new();
            let mut connecting = pin!(connect(
                &context,
                address,
                Dial {
                    cancellation: dial.token(),
                    ..Dial::default()
                },
            ));
            let initial = tokio::select! {
                initial = receives_within(&peer, TIMEOUT) => initial,
                dialed = &mut connecting => panic!("the dial ended: {:?}", dialed.err()),
            };
            dial.request_cancellation();
            let failed = connecting.await.err().map(|error| error.code());
            (initial, failed, receives_within(&peer, CLOSE_BOUND).await)
        });
        assert_eq!(
            observed,
            (true, Some(HttpErrorCode::CORO_CANCELLED), true),
            "(the Initial arrived, the dial's error, the close arrived)"
        );
    }

    /// Dropping the dial's future while the handshake is unfinished closes the connection, also
    /// when the dial's token was cancelled just before.
    #[test]
    fn dropping_the_dial_closes_the_unfinished_connection() {
        for cancelled in [false, true] {
            let (peer, address) = silent_peer();
            let observed = run_on_worker(move |context| async move {
                let peer = tokio::net::UdpSocket::from_std(peer).expect("the peer's socket");
                let dial = CancellationSource::new();
                let mut connecting = Box::pin(connect(
                    &context,
                    address,
                    Dial {
                        cancellation: dial.token(),
                        ..Dial::default()
                    },
                ));
                let initial = tokio::select! {
                    initial = receives_within(&peer, TIMEOUT) => initial,
                    dialed = &mut connecting => panic!("the dial ended: {:?}", dialed.err()),
                };
                if cancelled {
                    dial.request_cancellation();
                }
                drop(connecting);
                (initial, receives_within(&peer, CLOSE_BOUND).await)
            });
            assert_eq!(
                observed,
                (true, true),
                "token cancelled: {cancelled}; (the Initial arrived, the close arrived)"
            );
        }
    }

    /// A dial to a silent peer fails with `CONNECT_ERROR` and a `Timeout` cause once its connect
    /// timeout passes, and its close reaches the peer after the Initial.
    #[test]
    fn the_connect_timeout_bounds_the_dial() {
        let (peer, address) = silent_peer();
        let timeout = Duration::from_millis(200);
        let (failed, elapsed, datagrams) = run_on_worker(move |context| async move {
            let peer = tokio::net::UdpSocket::from_std(peer).expect("the peer's socket");
            // The connect timeout bounds the handshake from the start of the connection.
            // Building the config and the endpoint first keeps the certificate that the
            // process generates once, and the rest of the caller's setup, out of that bound.
            let (endpoint, params, cancellation) = prepared(
                &context,
                address,
                Dial {
                    connect_timeout: timeout,
                    ..Dial::default()
                },
            )
            .expect("the endpoint starts");
            let started = Instant::now();
            let failed =
                OwnedClientSession::connect_http3(&context, &endpoint, params, cancellation)
                    .await
                    .err()
                    .map(|error| (error.code(), H3Failure::of(&error).map(H3Failure::kind)));
            let elapsed = started.elapsed();
            let initial = receives_within(&peer, CLOSE_BOUND).await;
            (
                failed,
                elapsed,
                (initial, receives_within(&peer, CLOSE_BOUND).await),
            )
        });
        assert_eq!(
            failed,
            Some((HttpErrorCode::CONNECT_ERROR, Some(H3FailureKind::Timeout)))
        );
        assert!(
            (timeout..timeout + CLOSE_BOUND).contains(&elapsed),
            "the dial failed after {elapsed:?}"
        );
        assert_eq!(datagrams, (true, true), "(the Initial, the close)");
    }

    /// `connect_http3` refuses settings that HTTP/3 cannot use, and a TLS config that enables
    /// early data or does not offer ALPN `h3`, with `INVALID_STATE_TRANSITION`, and does not send
    /// a datagram to the server.
    #[test]
    fn connect_http3_refuses_what_http3_cannot_use_before_dialing() {
        let cases: [(&str, fn() -> Dial); 3] = [
            ("settings", || Dial {
                settings: H3ClientSettings::builder().max_concurrent_requests(0),
                ..Dial::default()
            }),
            ("early data", || Dial {
                tls: |tls| tls.enable_early_data = true,
                ..Dial::default()
            }),
            ("no h3", || Dial {
                tls: |tls| tls.alpn_protocols = vec![b"h2".to_vec()],
                ..Dial::default()
            }),
        ];
        for (case, dial) in cases {
            let (peer, address) = silent_peer();
            let observed = run_on_worker(move |context| async move {
                let peer = tokio::net::UdpSocket::from_std(peer).expect("the peer's socket");
                let dial = Dial {
                    connect_timeout: Duration::from_millis(200),
                    ..dial()
                };
                let refused = connect(&context, address, dial)
                    .await
                    .err()
                    .map(|error| error.code());
                let sent = receives_within(&peer, Duration::from_millis(100)).await;
                (refused, sent)
            });
            assert_eq!(
                observed,
                (Some(HttpErrorCode::INVALID_STATE_TRANSITION), false),
                "{case}: (the error, whether the peer received a datagram)"
            );
        }
    }

    /// An HTTP/3 session is finished once its run completes, when its connection has drained
    /// after its close, not when the close starts.
    #[test]
    fn an_http3_session_finishes_once_its_connection_drains() {
        let origin = Origin::start(CodecProtocol::Http3);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect(&context, address, Dial::default())
                .await
                .expect("the session connects");
            let open = session.is_finished();
            session.close_when_idle().expect("the session drains");
            // The connection stops being idle once its close starts.
            until(|| !session.is_idle()).await;
            let closing = session.is_finished();
            let closed = session.wait_closed().await.is_ok();
            (open, closing, closed, session.is_finished())
        });
        assert_eq!(
            observed,
            (false, false, true, true),
            "(open, closing, closed, then finished)"
        );
    }

    /// A session dialed at the origin's IPv4-mapped IPv6 address connects to the IPv4 address and
    /// records it, as `HttpServer` records a QUIC connection's peer.
    #[test]
    fn a_v4_mapped_server_address_is_dialed_as_ipv4() {
        let origin = Origin::start(CodecProtocol::Http3);
        let address = origin.address;
        let mapped = SocketAddr::from((Ipv4Addr::LOCALHOST.to_ipv6_mapped(), address.port()));
        let peer = run_on_worker(move |context| async move {
            let session = connect(&context, mapped, Dial::default())
                .await
                .expect("the session connects");
            let peer = session.connection_context().peer_endpoint().clone();
            close(&session).await;
            peer
        });
        assert_eq!(peer, endpoint(address));
    }

    /// The capacity of a session with a limit of 2 requests, before and after each of two
    /// reservations, and after each is dropped, plus the error for a third. A dropped
    /// reservation returns its slot once.
    #[test]
    fn a_dropped_http3_reservation_returns_its_slot_once() {
        let origin = Origin::start(CodecProtocol::Http3);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect(&context, address, limited_to(2))
                .await
                .expect("the session connects");
            let mut capacities = vec![session.available_capacity()];
            let first = session.reserve_request().expect("a slot is free");
            capacities.push(session.available_capacity());
            let second = session.reserve_request().expect("a slot is free");
            capacities.push(session.available_capacity());
            let refused = session.reserve_request().err().map(|error| error.code());
            drop(first);
            capacities.push(session.available_capacity());
            drop(second);
            capacities.push(session.available_capacity());
            close(&session).await;
            (capacities, refused)
        });
        assert_eq!(
            observed,
            (vec![2, 1, 0, 1, 2], Some(HttpErrorCode::REFUSED_STREAM))
        );
    }

    /// Dropping a committed request's submission before it is polled cancels the request's
    /// stream, which returns its slot, and the connection serves the next request.
    #[test]
    fn dropping_an_http3_submission_cancels_its_request() {
        let origin = Origin::start(CodecProtocol::Http3);
        let address = origin.address;
        let observed = run_on_worker(move |context| async move {
            let session = connect(&context, address, limited_to(2))
                .await
                .expect("the session connects");
            let before = session.available_capacity();
            let (head, body) = Exchange::Hang.request().await;
            let submission =
                reserve_owned(&session)
                    .await
                    .submit(head, body, CancellationToken::never());
            until(|| submission.sequence_number().is_some()).await;
            let committed = session.available_capacity();
            drop(submission);
            until(|| session.is_idle()).await;
            let after = session.available_capacity();
            let next = exchange(&session, Exchange::Fixed).await;
            close(&session).await;
            (before, committed, after, next.status, next.sequence)
        });
        assert_eq!(observed, (2, 1, 2, Some(200), 1));
    }

    /// A peer GOAWAY closes admission. A request reserved before it is refused unprocessed with
    /// `REFUSED_STREAM` and a `Goaway` cause. The connection closes cleanly once the request in
    /// flight is dropped.
    #[test]
    fn a_peer_goaway_refuses_a_reserved_http3_request_unprocessed() {
        let origin = Origin::start(CodecProtocol::Http3);
        let address = origin.address;
        let server = origin.http3.as_ref().expect("an HTTP/3 origin").control();
        let observed = run_on_worker(move |context| async move {
            let session = connect_owned(&context, address, CodecProtocol::Http3, untimed()).await;
            let (head, body) = Exchange::Hang.request().await;
            let held = reserve_owned(&session)
                .await
                .submit(head, body, CancellationToken::never())
                .await
                .expect("request is committed");
            let reservation = reserve_owned(&session).await;
            assert!(server.drain(), "the origin drains");
            until(|| session.available_capacity() == 0).await;
            let (head, body) = Exchange::Fixed.request().await;
            let submission = reservation.submit(head, body, CancellationToken::never());
            let progress = (
                submission.request_unprocessed(),
                submission.sequence_number(),
            );
            let refused = submission
                .await
                .err()
                .map(|error| (error.code(), H3Failure::of(&error).map(H3Failure::kind)));
            drop(held);
            let closed = session.wait_closed().await.is_ok();
            (progress, refused, closed)
        });
        assert_eq!(
            observed,
            (
                (true, Some(1)),
                Some((HttpErrorCode::REFUSED_STREAM, Some(H3FailureKind::Goaway))),
                true
            )
        );
    }

    /// A UDP relay between one client and `server` that drops the client's first datagram, its
    /// first Initial, and forwards everything else after a delay.
    struct InitialDroppingRelay {
        address: SocketAddr,
        stop: Arc<AtomicBool>,
        threads: Vec<std::thread::JoinHandle<()>>,
    }

    impl InitialDroppingRelay {
        /// Starts a relay that forwards each datagram `delay` after it arrives, one at a time.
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
            let address = front.local_addr().expect("the relay's address");
            let (front, back) = (Arc::new(front), Arc::new(back));
            let client = Arc::new(Mutex::new(None));
            let stop = Arc::new(AtomicBool::new(false));
            let upstream = {
                let (front, back, client, stop) = (
                    Arc::clone(&front),
                    Arc::clone(&back),
                    Arc::clone(&client),
                    Arc::clone(&stop),
                );
                std::thread::spawn(move || {
                    let mut buffer = vec![0; 65536];
                    let mut dropped = false;
                    while !stop.load(Ordering::SeqCst) {
                        let Ok((len, from)) = front.recv_from(&mut buffer) else {
                            continue;
                        };
                        *client.lock().expect("the client lock is sound") = Some(from);
                        if dropped {
                            std::thread::sleep(delay);
                            let _ = back.send(&buffer[..len]);
                        }
                        dropped = true;
                    }
                })
            };
            let downstream = {
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    let mut buffer = vec![0; 65536];
                    while !stop.load(Ordering::SeqCst) {
                        let Ok(len) = back.recv(&mut buffer) else {
                            continue;
                        };
                        let to = *client.lock().expect("the client lock is sound");
                        if let Some(to) = to {
                            std::thread::sleep(delay);
                            let _ = front.send_to(&buffer[..len], to);
                        }
                    }
                })
            };
            Self {
                address,
                stop,
                threads: vec![upstream, downstream],
            }
        }
    }

    impl Drop for InitialDroppingRelay {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            for thread in self.threads.drain(..) {
                let _ = thread.join();
            }
        }
    }

    /// Connects within a 1 s connect timeout through a relay that drops the first Initial and
    /// delays every other datagram by 50 ms each way, with `initial_rtt` in the config's transport
    /// settings. Returns the dial's error code and cause kind if it fails.
    fn connect_after_a_lost_initial(
        initial_rtt: Duration,
    ) -> Result<(), (HttpErrorCode, Option<H3FailureKind>)> {
        let origin = Origin::start(CodecProtocol::Http3);
        let relay = InitialDroppingRelay::new(origin.address, Duration::from_millis(50));
        let address = relay.address;
        run_on_worker(move |context| async move {
            let transport = TransportConfig::builder()
                .initial_rtt(initial_rtt)
                .build()
                .expect("valid transport settings");
            let dial = Dial {
                transport,
                connect_timeout: Duration::from_secs(1),
                ..Dial::default()
            };
            let session = connect(&context, address, dial)
                .await
                .map_err(|error| (error.code(), H3Failure::of(&error).map(H3Failure::kind)))?;
            close(&session).await;
            Ok(())
        })
    }

    /// The session keeps its config's initial RTT, which sets when a lost first Initial is
    /// resent: after the first probe timeout, three initial RTTs. With 50 ms, as mvfst has, the
    /// session connects well within a 1 s connect timeout. With mvfstr's default 333 ms, the
    /// resend leaves at 999 ms, so the relay's 100 ms round trip ends the handshake past the
    /// timeout.
    #[test]
    fn the_config_s_initial_rtt_bounds_the_handshake_after_a_lost_initial() {
        assert_eq!(
            connect_after_a_lost_initial(Duration::from_millis(50)),
            Ok(()),
            "50 ms"
        );
        assert_eq!(
            connect_after_a_lost_initial(Duration::from_millis(333)),
            Err((HttpErrorCode::CONNECT_ERROR, Some(H3FailureKind::Timeout))),
            "333 ms"
        );
    }

    /// Lends a worker's context and an endpoint to another thread for one call.
    struct Lent(WorkerContext, H3ClientEndpoint);

    // SAFETY: both are `!Send` because they hold `Rc`s and cells that one thread may use at a
    // time. The worker's thread blocks in `join` while the other thread holds them, and the other
    // thread only reaches the owner check, which reads the worker handle's owner thread.
    unsafe impl Send for Lent {}

    /// `connect_http3` called off its worker's owner thread is refused with
    /// `INVALID_STATE_TRANSITION` before it uses the endpoint.
    #[test]
    fn connect_http3_off_the_owner_thread_is_refused() {
        let origin = Origin::start(CodecProtocol::Http3);
        let address = origin.address;
        let refused = run_on_worker(move |context| async move {
            let config = client_config(Arc::new(TransportConfig::default()), |_| {});
            let endpoint = H3ClientEndpoint::spawn(&context, config.tls().secure_random())
                .expect("the endpoint starts");
            let lent = Lent(context, endpoint);
            let (_lent, refused) = std::thread::spawn(move || {
                let params = Http3ConnectParams {
                    remote: address,
                    server_name: ServerName::try_from("localhost").expect("a DNS name"),
                    config,
                    settings: H3ClientSettings::builder(),
                    connect_timeout: TIMEOUT,
                };
                let refused = {
                    let connecting = pin!(OwnedClientSession::connect_http3(
                        &lent.0,
                        &lent.1,
                        params,
                        CancellationToken::never(),
                    ));
                    match connecting.poll(&mut Context::from_waker(Waker::noop())) {
                        Poll::Ready(result) => result.err().map(|error| error.code()),
                        Poll::Pending => None,
                    }
                };
                (lent, refused)
            })
            .join()
            .expect("the other thread ends");
            refused
        });
        assert_eq!(refused, Some(HttpErrorCode::INVALID_STATE_TRANSITION));
    }
}
