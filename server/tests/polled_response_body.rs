/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Response sources that poll their body events in place, and handlers that
//! read request bodies, served over loopback TCP, with the worker thread's heap
//! allocations counted (`crate::allocation_count`).

use std::cell::Cell;
use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use roxygen_core::buf_queue::BufQueue;
use roxygen_core::connection::TransportSecurity;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::fixed_source::HttpFixedSource;
use roxygen_core::handler::HandlerSessionContext;
use roxygen_core::handler::HttpHandler;
use roxygen_core::handler::LocalHandlerFuture;
use roxygen_core::http::CodecProtocol;
use roxygen_core::hybrid_source::HttpHybridSource;
use roxygen_core::message::HttpMessage;
use roxygen_core::source::HttpSource;
use roxygen_core::source::LocalSourceFuture;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::tokio_host::HostedWorker;
use roxygen_runtime::tokio_host::HostedWorkerOptions;
use roxygen_transport::tcp::TcpTransport;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use crate::acceptor::ServerSessionConfig;
use crate::allocation_count::COUNTS_EVERY_CRATE;
use crate::allocation_count::allocations;
use crate::allocation_count::start_counting;
use crate::allocation_count::stop_counting;
use crate::connection::ServeTransportOptions;
use crate::connection::serve_transport;
use crate::eof_abort_tests::h2_request;
use crate::http1_egress_batching_tests::Feed;
use crate::http1_egress_batching_tests::fed_response;
use crate::http1_egress_batching_tests::fed_token_costs_per_event;
use crate::http1_egress_batching_tests::timers_off;

static TOKEN: [u8; 16] = [b't'; 16];
const REQUEST: &[u8] = b"GET /stream HTTP/1.1\r\nHost: localhost\r\n\r\n";

/// A streamed response of `remaining` 16-byte events, each produced after one
/// `Pending`, as a token stream produces them. With `polling`, it serves them
/// only through `poll_body_event`.
struct TokenBody {
    header: Option<HttpHeaderEvent>,
    remaining: usize,
    polling: bool,
    /// The next poll yields an event.
    primed: Rc<Cell<bool>>,
}

impl TokenBody {
    fn poll_token(
        primed: &Cell<bool>,
        context: &mut Context<'_>,
        eom: bool,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        if !primed.replace(false) {
            primed.set(true);
            context.waker().wake_by_ref();
            return Poll::Pending;
        }
        let token = BufQueue::from_bytes(Bytes::from_static(&TOKEN), TOKEN.len())
            .expect("a token fits its queue");
        Poll::Ready(Ok(HttpBodyEvent::body(token, eom)))
    }
}

impl HttpSource for TokenBody {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(std::future::ready(self.header.take().ok_or_else(|| {
            HttpError::with_message(HttpErrorCode::DROPPED, b"response header exhausted")
        })))
    }

    fn read_body_event(
        &mut self,
        _maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        assert!(
            !self.polling,
            "a polling source is never read through a future"
        );
        self.remaining -= 1;
        let eom = self.remaining == 0;
        let primed = Rc::clone(&self.primed);
        Box::pin(std::future::poll_fn(move |context| {
            Self::poll_token(&primed, context, eom)
        }))
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {}

    fn polls_body_events(&self) -> bool {
        self.polling
    }

    fn poll_body_event(
        &mut self,
        context: &mut Context<'_>,
        _maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        let poll = Self::poll_token(&self.primed, context, self.remaining == 1);
        if poll.is_ready() {
            self.remaining -= 1;
        }
        poll
    }
}

struct TokenHandler {
    events: usize,
    polling: bool,
}

impl HttpHandler for TokenHandler {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        _request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        let mut message = HttpMessage::new();
        message.set_status_code(200).expect("status");
        message.set_http_version(1, 1);
        let source = TokenBody {
            header: Some(HttpHeaderEvent::new(message, false).expect("response head")),
            remaining: self.events,
            polling: self.polling,
            primed: Rc::new(Cell::new(false)),
        };
        Box::pin(std::future::ready(Ok(HttpSourceHolder::new(Box::new(
            source,
        )))))
    }
}

/// Serves one `events`-token response on a `HostedWorker` and returns the
/// heap allocations its worker thread made between the request and the
/// response's end, with the body the client received. `router_settings` adds
/// `abort_exchanges_on_eof` and `non_abortive_close`, as `router_session` does.
fn serve_tokens(events: usize, polling: bool, router_settings: bool) -> (usize, Vec<u8>) {
    serve_tokens_on(events, polling, router_settings, Serving::Uniplex)
}

/// The session that serves a [`serve_tokens_on`] connection.
#[derive(Clone, Copy, PartialEq)]
enum Serving {
    /// `UniplexSession`, over HTTP/1.1.
    Uniplex,
    /// The owned HTTP/1.1 driver (`owned_http1`).
    OwnedHttp1,
    /// The owned HTTP/2 driver (`owned_http2`), over h2c with prior knowledge.
    OwnedHttp2,
}

/// [`serve_tokens`], on the session `serving` names. Over HTTP/2 the body
/// returned is the DATA on stream 1.
fn serve_tokens_on(
    events: usize,
    polling: bool,
    router_settings: bool,
    serving: Serving,
) -> (usize, Vec<u8>) {
    let http2 = serving == Serving::OwnedHttp2;
    let worker = HostedWorker::spawn(HostedWorkerOptions {
        command_capacity: NonZeroUsize::new(4).expect("nonzero capacity"),
        thread_name: "polled-body".to_owned(),
        on_owner_thread_stop: None,
    })
    .expect("hosted worker starts");
    let served = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("application runtime")
        .block_on(async {
            let call = worker
                .handle()
                .call_local(move |context| async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
                    let connect = TcpStream::connect(listener.local_addr().expect("address"));
                    let (client, accepted) = tokio::join!(connect, listener.accept());
                    let mut client = client.expect("client connects");
                    let (accepted, _) = accepted.expect("connection accepted");
                    let session = ServerSessionConfig {
                        stream_read_timeout: Duration::ZERO,
                        connection_idle_timeout: Duration::ZERO,
                        write_timeout: Duration::ZERO,
                        abort_exchanges_on_eof: router_settings,
                        non_abortive_close: router_settings,
                        owned_http1: serving == Serving::OwnedHttp1,
                        owned_http2: http2,
                        ..ServerSessionConfig::default()
                    };
                    let transport = TcpTransport::from_accepted(
                        &context,
                        accepted.into_std().expect("standard stream"),
                        session.byte_stream_limits,
                    )
                    .expect("transport adopted");
                    let mut options = ServeTransportOptions::new(
                        if http2 {
                            CodecProtocol::Http2
                        } else {
                            CodecProtocol::Http11
                        },
                        TransportSecurity::Plaintext,
                    );
                    options.session = session;
                    let _connection = serve_transport(
                        &context,
                        transport,
                        Rc::new(TokenHandler { events, polling }),
                        options,
                    )
                    .expect("attached");
                    let request = if http2 {
                        h2_request()
                    } else {
                        REQUEST.to_vec()
                    };
                    client.write_all(&request).await.expect("request written");
                    let mut wire = Vec::with_capacity(1 << 20);
                    let mut buffer = vec![0; 1 << 16];
                    start_counting();
                    while !(if http2 {
                        h2_stream_one_data(&wire).1
                    } else {
                        wire.ends_with(b"\r\n0\r\n\r\n")
                    }) {
                        let read = client.read(&mut buffer).await.expect("response read");
                        assert_ne!(read, 0, "the response ends before the connection");
                        wire.extend_from_slice(&buffer[..read]);
                    }
                    (stop_counting(), wire)
                })
                .expect("test admitted");
            tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .expect("bounded response")
                .expect("test finishes")
        });
    drop(worker);
    let (allocations, wire) = served;
    if http2 {
        return (allocations, h2_stream_one_data(&wire).0);
    }
    let head_end = wire
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("a response head");
    (allocations, wire[head_end + 4..].to_vec())
}

/// The DATA payloads on stream 1 in `wire`, the server's frames from the start,
/// and whether one of them ended the stream. A trailing partial frame is left
/// unread.
fn h2_stream_one_data(mut wire: &[u8]) -> (Vec<u8>, bool) {
    let mut data = Vec::new();
    while let Some(header) = wire.get(..9) {
        let length =
            usize::from(header[0]) << 16 | usize::from(header[1]) << 8 | usize::from(header[2]);
        let Some(payload) = wire.get(9..9 + length) else {
            break;
        };
        let stream = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
        // A DATA frame on stream 1; the END_STREAM flag ends the response.
        if stream == 1 && header[3] == 0x0 {
            data.extend_from_slice(payload);
            if header[4] & 0x1 != 0 {
                return (data, true);
            }
        }
        wire = &wire[9 + length..];
    }
    (data, false)
}

/// The chunked body of `events` tokens, one 16-byte (0x10) chunk each.
fn token_chunks(events: usize) -> Vec<u8> {
    let mut expected = [b"10\r\n".as_slice(), &TOKEN, b"\r\n"]
        .concat()
        .repeat(events);
    expected.extend_from_slice(b"0\r\n\r\n");
    expected
}

#[test]
fn a_polling_response_source_streams_without_read_futures() {
    for router_settings in [false, true] {
        let (_, body) = serve_tokens(50, true, router_settings);
        assert_eq!(body, token_chunks(50), "router settings {router_settings}");
    }
}

/// Allocations per body event, from the difference between two response
/// lengths, so that per-request costs cancel.
fn allocations_per_event(polling: bool, router_settings: bool) -> usize {
    allocations_per_event_on(polling, router_settings, Serving::Uniplex)
}

fn allocations_per_event_on(polling: bool, router_settings: bool, serving: Serving) -> usize {
    let (short, short_body) = serve_tokens_on(200, polling, router_settings, serving);
    let (long, long_body) = serve_tokens_on(400, polling, router_settings, serving);
    assert_eq!(short_body, token_chunks(200));
    assert_eq!(long_body, token_chunks(400));
    assert_eq!(
        (long - short) % 200,
        0,
        "polling {polling}, router settings {router_settings}: a whole number of \
         allocations per event ({short}, {long})"
    );
    (long - short) / 200
}

/// Polling saves the source's boxed read future and the session's boxed
/// exchange wrapper around it, two heap allocations per body event.
#[test]
#[cfg_attr(
    fbcode_build,
    ignore = "allocation counts cover only the test crate in Buck's shared-library test builds"
)]
fn a_polling_response_source_saves_two_allocations_per_body_event() {
    let boxed = allocations_per_event(false, false);
    let polled = allocations_per_event(true, false);
    assert_eq!(
        boxed - polled,
        2,
        "{boxed} allocations per body event with read futures, {polled} polled"
    );
}

#[test]
fn a_polling_response_source_streams_over_owned_http1() {
    for polling in [false, true] {
        let (_, body) = serve_tokens_on(50, polling, false, Serving::OwnedHttp1);
        assert_eq!(body, token_chunks(50), "polling {polling}");
    }
}

/// On the owned HTTP/1.1 driver, polling in place
/// (`HttpSourceHolder::poll_body_event_exclusive`) saves the source's boxed
/// read future, one heap allocation per body event. For a source read through
/// futures, the exchange already holds the holder's read inline, so the driver
/// does not allocate the boxed wrapper that polling saves under
/// `UniplexSession`. The driver's own allocations are not a whole number per
/// event, so the two modes are compared at two lengths and the saving
/// differenced. The saved allocation is made by code compiled into this test
/// crate, so shared-library test builds count it too.
#[test]
fn a_polling_response_source_saves_one_allocation_per_body_event_over_owned_http1() {
    let saved = |events| {
        let (boxed, boxed_body) = serve_tokens_on(events, false, false, Serving::OwnedHttp1);
        let (polled, polled_body) = serve_tokens_on(events, true, false, Serving::OwnedHttp1);
        assert_eq!(boxed_body, token_chunks(events));
        assert_eq!(polled_body, token_chunks(events));
        boxed - polled
    };
    let (short, long) = (saved(200), saved(400));
    assert_eq!(
        long - short,
        200,
        "{short} allocations saved over 200 body events, {long} over 400"
    );
}

/// The owned HTTP/2 driver shares the owned HTTP/1.1 exchange, which also holds
/// the holder's read inline, so polling saves the same one heap allocation per
/// body event, counted as in the owned HTTP/1.1 test. A first connection takes
/// the HTTP/2 path's one-time allocations (about 100 per process) before
/// counting.
#[test]
fn a_polling_response_source_streams_over_owned_http2_without_read_futures() {
    serve_tokens_on(1, false, false, Serving::OwnedHttp2);
    let saved = |events| {
        let (boxed, boxed_body) = serve_tokens_on(events, false, false, Serving::OwnedHttp2);
        let (polled, polled_body) = serve_tokens_on(events, true, false, Serving::OwnedHttp2);
        assert_eq!(boxed_body, TOKEN.repeat(events), "with read futures");
        assert_eq!(polled_body, TOKEN.repeat(events), "polled");
        boxed - polled
    };
    let (short, long) = (saved(200), saved(400));
    assert_eq!(
        long - short,
        200,
        "{short} allocations saved over 200 body events, {long} over 400"
    );
}

/// HTTP/1.1 egress batching polls a token stream's source once without waiting
/// before each flush. With `router_session`'s settings that poll must not
/// allocate for a polling source, so polling keeps its saving.
#[test]
#[cfg_attr(
    fbcode_build,
    ignore = "allocation counts cover only the test crate in Buck's shared-library test builds"
)]
fn a_polling_response_source_allocates_no_more_per_body_event_with_the_router_settings() {
    let plain = allocations_per_event(true, false);
    let router = allocations_per_event(true, true);
    assert!(
        router <= plain,
        "{router} allocations per body event with the router's settings, {plain} without"
    );
}

/// A fed token response (`crate::http1_egress_batching_tests::Feed`) served
/// only through `poll_body_event`: every poll is `Pending` until the producer
/// pushes.
struct PolledFedBody {
    header: Option<HttpHeaderEvent>,
    feed: Rc<RefCell<Feed>>,
}

impl HttpSource for PolledFedBody {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(std::future::ready(self.header.take().ok_or_else(|| {
            HttpError::with_message(HttpErrorCode::DROPPED, b"response header exhausted")
        })))
    }

    fn read_body_event(
        &mut self,
        _maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        panic!("a polling source is never read through a future");
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {}

    fn polls_body_events(&self) -> bool {
        true
    }

    fn poll_body_event(
        &mut self,
        context: &mut Context<'_>,
        _maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        self.feed.borrow_mut().poll_token(context)
    }
}

fn polled_fed_body(header: HttpHeaderEvent, feed: Rc<RefCell<Feed>>) -> Box<dyn HttpSource> {
    Box::new(PolledFedBody {
        header: Some(header),
        feed,
    })
}

/// Server settings for a streaming router: `abort_exchanges_on_eof`,
/// `non_abortive_close`, and timers off.
fn router_session() -> ServerSessionConfig {
    ServerSessionConfig {
        abort_exchanges_on_eof: true,
        non_abortive_close: true,
        ..timers_off()
    }
}

/// With `router_session`'s settings, a polling source fed token by token is
/// polled once pending before each flush and once ready after its wake.
#[test]
fn a_polling_fed_token_stream_polls_its_source_twice_per_body_event() {
    let (polls, _) = fed_token_costs_per_event(router_session(), polled_fed_body);
    assert_eq!(
        polls, 2,
        "one pending poll before the flush and one ready poll after the wake"
    );
}

/// With `router_session`'s settings, a fed token stream polled in place makes
/// two fewer heap allocations per body event than the same stream read through
/// futures (the source's read future and the session's exchange wrapper), with
/// the same number of source polls.
#[test]
fn a_polling_fed_token_stream_saves_two_allocations_per_body_event_with_the_router_settings() {
    let (boxed_polls, boxed_allocations) =
        fed_token_costs_per_event(router_session(), fed_response);
    let (polled_polls, polled_allocations) =
        fed_token_costs_per_event(router_session(), polled_fed_body);
    assert_eq!(
        (boxed_polls, polled_polls),
        (2, 2),
        "source polls per body event with read futures and polled"
    );
    if COUNTS_EVERY_CRATE {
        assert_eq!(
            boxed_allocations - polled_allocations,
            2,
            "{boxed_allocations} allocations per body event with read futures, {polled_allocations} polled"
        );
    }
}

/// How a [`BodyHandler`] uses a request body of 16-byte events.
#[derive(Clone, Copy, Debug, PartialEq)]
enum BodyUse {
    /// Waits for the whole body, reads it with one 16-byte holder read
    /// (`read_body_event_unboxed`) per event, then answers with a fixed 200.
    /// The handler records the allocations its reads made.
    Upload,
    /// Answers at once with the request body behind a 200 head, through a
    /// hybrid source over the request holder, as an echo server does.
    Echo,
}

struct BodyHandler {
    body_use: BodyUse,
    read_allocations: Rc<Cell<usize>>,
}

impl HttpHandler for BodyHandler {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        mut request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        let body_use = self.body_use;
        let read_allocations = Rc::clone(&self.read_allocations);
        Box::pin(async move {
            request.read_header_event_unboxed().await?;
            let mut head = HttpMessage::new();
            head.set_status_code(200).expect("status");
            head.set_http_version(1, 1);
            if body_use == BodyUse::Echo {
                let echo = HttpHybridSource::new(head, Some(request)).expect("an echo response");
                return Ok(HttpSourceHolder::new(Box::new(echo)));
            }
            let completion = request
                .ingress_completion()
                .expect("a request body reports its completion");
            completion.wait().await?;
            let before = allocations();
            while !request.read_body_event_unboxed(16).await?.eom() {}
            read_allocations.set(allocations() - before);
            let done = BufQueue::from_bytes(Bytes::from_static(b"done"), 4).expect("body fits");
            Ok(HttpSourceHolder::new(Box::new(HttpFixedSource::new(
                head,
                Some(done),
            ))))
        })
    }
}

/// A frame of `kind` with `flags` on `stream`.
fn h2_frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let length = u32::try_from(payload.len()).expect("small frame");
    let mut frame = length.to_be_bytes()[1..].to_vec();
    frame.extend_from_slice(&[kind, flags]);
    frame.extend_from_slice(&stream.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// The DATA bytes on stream 1 among the server's whole frames in `wire`, and
/// whether a frame ended the stream.
fn h2_stream_one_progress(mut wire: &[u8]) -> (usize, bool) {
    let mut data = 0;
    while let Some(header) = wire.get(..9) {
        let length =
            usize::from(header[0]) << 16 | usize::from(header[1]) << 8 | usize::from(header[2]);
        if wire.len() < 9 + length {
            break;
        }
        let stream = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
        if stream == 1 {
            // DATA is type 0, and END_STREAM is flag 1 on DATA and HEADERS.
            if header[3] == 0x0 {
                data += length;
            }
            if header[4] & 0x1 != 0 && matches!(header[3], 0x0 | 0x1) {
                return (data, true);
            }
        }
        wire = &wire[9 + length..];
    }
    (data, false)
}

/// The payload bytes of the chunks in a chunked HTTP/1.1 response `wire`, and
/// whether the last chunk arrived.
fn chunked_progress(wire: &[u8]) -> (usize, bool) {
    let Some(head_end) = wire.windows(4).position(|window| window == b"\r\n\r\n") else {
        return (0, false);
    };
    let mut body = &wire[head_end + 4..];
    let mut payload = 0;
    while let Some(line_end) = body.windows(2).position(|window| window == b"\r\n") {
        let size = std::str::from_utf8(&body[..line_end])
            .ok()
            .and_then(|size| usize::from_str_radix(size, 16).ok())
            .expect("a chunk size line");
        if size == 0 {
            return (payload, body.len() >= line_end + 4);
        }
        if body.len() < line_end + 2 + size + 2 {
            break;
        }
        payload += size;
        body = &body[line_end + 2 + size + 2..];
    }
    (payload, false)
}

/// The client of one request whose body has `events` 16-byte events.
struct BodyClient {
    stream: TcpStream,
    wire: Vec<u8>,
    buffer: Vec<u8>,
}

impl BodyClient {
    async fn write(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.expect("request written");
    }

    /// Reads until `done` holds for the response received so far.
    async fn read_until(&mut self, done: impl Fn(&[u8]) -> bool) {
        while !done(&self.wire) {
            let read = self
                .stream
                .read(&mut self.buffer)
                .await
                .expect("response read");
            assert_ne!(read, 0, "the response ends before the connection");
            self.wire.extend_from_slice(&self.buffer[..read]);
        }
    }

    /// The echoed body bytes received so far, and whether the response ended.
    fn progress(http2: bool, wire: &[u8]) -> (usize, bool) {
        if http2 {
            h2_stream_one_progress(wire)
        } else {
            chunked_progress(wire)
        }
    }
}

/// The client preface, empty SETTINGS, and the head of a POST to `path` on
/// stream 1 that a body follows.
fn h2_post_head(path: &[u8]) -> Vec<u8> {
    let mut wire = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    wire.extend(h2_frame(0x4, 0, 0, &[]));
    // :method POST, :scheme http, then :path and :authority as literals.
    let mut block = vec![
        0x83,
        0x86,
        0x04,
        u8::try_from(path.len()).expect("short path"),
    ];
    block.extend_from_slice(path);
    block.extend_from_slice(&[0x01, 9]);
    block.extend_from_slice(b"localhost");
    // HEADERS with END_HEADERS only.
    wire.extend(h2_frame(0x1, 0x4, 1, &block));
    wire
}

/// Serves one request whose body has `events` 16-byte events on `serving`,
/// to a handler that uses the body as `body_use` says. Returns the heap
/// allocations of an upload's reads, or those that the worker thread made from
/// an echo's request to its response's end. An upload's body is sent in one
/// write; an echo's events are paced, each sent once the previous one came
/// back.
fn serve_request_body(events: usize, body_use: BodyUse, serving: Serving) -> usize {
    let http2 = serving == Serving::OwnedHttp2;
    let worker = HostedWorker::spawn(HostedWorkerOptions {
        command_capacity: NonZeroUsize::new(4).expect("nonzero capacity"),
        thread_name: "polled-request".to_owned(),
        on_owner_thread_stop: None,
    })
    .expect("hosted worker starts");
    let counted = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("application runtime")
        .block_on(async {
            let call = worker
                .handle()
                .call_local(move |context| async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
                    let connect = TcpStream::connect(listener.local_addr().expect("address"));
                    let (client, accepted) = tokio::join!(connect, listener.accept());
                    let (accepted, _) = accepted.expect("connection accepted");
                    let session = ServerSessionConfig {
                        owned_http1: serving == Serving::OwnedHttp1,
                        owned_http2: http2,
                        ..timers_off()
                    };
                    let transport = TcpTransport::from_accepted(
                        &context,
                        accepted.into_std().expect("standard stream"),
                        session.byte_stream_limits,
                    )
                    .expect("transport adopted");
                    let mut options = ServeTransportOptions::new(
                        if http2 {
                            CodecProtocol::Http2
                        } else {
                            CodecProtocol::Http11
                        },
                        TransportSecurity::Plaintext,
                    );
                    options.session = session;
                    let read_allocations = Rc::new(Cell::new(0));
                    let handler = BodyHandler {
                        body_use,
                        read_allocations: Rc::clone(&read_allocations),
                    };
                    let _connection =
                        serve_transport(&context, transport, Rc::new(handler), options)
                            .expect("attached");
                    let mut client = BodyClient {
                        stream: client.expect("client connects"),
                        wire: Vec::with_capacity(1 << 20),
                        buffer: vec![0; 1 << 16],
                    };
                    let body = vec![b'u'; 16 * events];
                    let (head, events_wire) = if http2 {
                        let path: &[u8] = if body_use == BodyUse::Echo {
                            b"/echo"
                        } else {
                            b"/upload"
                        };
                        let frames = match body_use {
                            BodyUse::Upload => vec![h2_frame(0x0, 0x1, 1, &body)],
                            BodyUse::Echo => (0..events)
                                .map(|event| {
                                    let end = u8::from(event + 1 == events);
                                    h2_frame(0x0, end, 1, &TOKEN)
                                })
                                .collect(),
                        };
                        (h2_post_head(path), frames)
                    } else {
                        let head = format!(
                            "POST /{body_use:?} HTTP/1.1\r\nHost: localhost\r\n\
                             Content-Length: {}\r\n\r\n",
                            body.len()
                        );
                        let events_wire = match body_use {
                            BodyUse::Upload => vec![body.clone()],
                            BodyUse::Echo => vec![TOKEN.to_vec(); events],
                        };
                        (head.into_bytes(), events_wire)
                    };
                    client.write(&head).await;
                    start_counting();
                    match body_use {
                        BodyUse::Upload => {
                            client.write(&events_wire[0]).await;
                            client
                                .read_until(|wire| {
                                    if http2 {
                                        h2_stream_one_progress(wire).1
                                    } else {
                                        wire.ends_with(b"done") || wire.ends_with(b"\r\n0\r\n\r\n")
                                    }
                                })
                                .await;
                        }
                        BodyUse::Echo => {
                            for (event, bytes) in events_wire.iter().enumerate() {
                                client.write(bytes).await;
                                let echoed = 16 * (event + 1);
                                client
                                    .read_until(|wire| {
                                        BodyClient::progress(http2, wire).0 >= echoed
                                    })
                                    .await;
                            }
                            client
                                .read_until(|wire| BodyClient::progress(http2, wire).1)
                                .await;
                            assert_eq!(
                                BodyClient::progress(http2, &client.wire),
                                (16 * events, true),
                                "the whole body came back"
                            );
                        }
                    }
                    let served = stop_counting();
                    match body_use {
                        BodyUse::Upload => read_allocations.get(),
                        BodyUse::Echo => served,
                    }
                })
                .expect("test admitted");
            tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .expect("bounded response")
                .expect("test finishes")
        });
    drop(worker);
    counted
}

/// The heap allocations of 200 request body events on `serving`, from the
/// difference between two body lengths, so that per-request costs cancel.
fn request_body_allocations_per_200_events(body_use: BodyUse, serving: Serving) -> usize {
    // A first connection takes the path's one-time allocations.
    serve_request_body(1, body_use, serving);
    let short = serve_request_body(200, body_use, serving);
    let long = serve_request_body(400, body_use, serving);
    long - short
}

/// On the owned drivers, a handler's holder reads of a request body read its
/// source's state directly, through the handler's hybrid source and both
/// holders, so they make no read futures.
#[test]
#[cfg_attr(
    fbcode_build,
    ignore = "allocation counts cover only the test crate in Buck's shared-library test builds"
)]
fn owned_request_body_reads_allocate_nothing_per_event() {
    let allocations = [Serving::OwnedHttp1, Serving::OwnedHttp2]
        .map(|serving| request_body_allocations_per_200_events(BodyUse::Upload, serving));
    assert_eq!(allocations, [0, 0], "owned HTTP/1.1 and HTTP/2");
}

/// An echo response, a hybrid source over the request holder, reads the request
/// body source's state directly through every holder on the owned drivers, so
/// its reads make no read futures. What is left is not the reads': the empty
/// read after a read that waited returns a suspend, whose resume is boxed, which
/// is one allocation every other event, and the owned HTTP/2 driver allocates
/// once more per event.
#[test]
#[cfg_attr(
    fbcode_build,
    ignore = "allocation counts cover only the test crate in Buck's shared-library test builds"
)]
fn owned_echo_responses_read_the_request_body_without_read_futures() {
    let allocations = [Serving::OwnedHttp1, Serving::OwnedHttp2]
        .map(|serving| request_body_allocations_per_200_events(BodyUse::Echo, serving));
    assert_eq!(allocations, [100, 300], "owned HTTP/1.1 and HTTP/2");
}
