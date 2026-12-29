/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The HTTP/3 client session driven through the in-memory transport: a test server writes the
//! peer's streams and parses what the session sends.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::future::poll_fn;
use std::io;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::pin::pin;
use std::process::Command;
use std::process::Stdio;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use bytes::BytesMut;
use mvfstr_driver::DriverConnectError;
use mvfstr_driver::QuicSession;
use mvfstr_proto::AppCode;
use mvfstr_proto::CloseReason;
use mvfstr_proto::ConnEvent;
use mvfstr_proto::ConnectError;
use mvfstr_proto::DatagramError;
use mvfstr_proto::Dir;
use mvfstr_proto::Initiator;
use mvfstr_proto::Side;
use mvfstr_proto::StreamId;
use mvfstr_proto::StreamReady;
use mvfstr_proto::TlsFailure;
use mvfstr_proto::TransportConfig;
use mvfstr_proto::TransportErrorCode;
use mvfstr_proto::config::TransportConfigBuilder;
use roxygen_core::body_event_queue::HttpBodySource;
use roxygen_core::buf_queue::BufQueue;
use roxygen_core::byte_event::ByteEventType;
use roxygen_core::byte_event::HttpByteEvent;
use roxygen_core::byte_event::HttpByteEventCallback;
use roxygen_core::byte_event::HttpByteEventRegistration;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpBodyEventKind;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::events::ResumeFuture;
use roxygen_core::events::ResumeStatus;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::headers::HttpHeaders;
use roxygen_core::ids::StreamId as HttpStreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::message::HttpMessage;
use roxygen_core::source::HttpSource;
use roxygen_core::source::LocalSourceFuture;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_core::stream_source::HttpIngressBody;
use roxygen_core::stream_source::HttpStreamBodyRead;
use roxygen_core::stream_source::HttpStreamHeaderRead;
use roxygen_core::stream_source::HttpStreamSourceCallback;
use roxygen_core::stream_source::HttpStreamSourceOwner;
use roxygen_core::stream_source::HttpStreamSourceProducer;
use roxygen_qpack::FieldLine;
use roxygen_runtime::cancellation::CancellationSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::host::Host;
use roxygen_session::owned::DatagramPushError;
use roxygen_session::owned::OwnedDatagramSink;
use roxygen_session::owned::OwnedRequestProgressExt;
use roxygen_session::owned::OwnedSubmissionRetirement;
use roxygen_session::owned::OwnedUpstreamObserver;
use rustls::CertificateError;

use crate::client::H3ClientSettings;
use crate::client::H3Failure;
use crate::client::H3FailureKind;
use crate::client::H3FailureScope;
use crate::client::H3HandshakeTimes;
use crate::client::OwnedH3DatagramEnds;
use crate::client::OwnedH3DatagramHooks;
use crate::client::OwnedH3DatagramSubmission;
use crate::client::OwnedH3ExclusiveResponse;
use crate::client::OwnedH3ExclusiveSubmission;
use crate::client::OwnedH3UpstreamHandle;
use crate::client::OwnedH3UpstreamSession;
use crate::client::connect_error;
use crate::codec::Frame;
use crate::codec::FrameDecoder;
use crate::codec::FrameLimits;
use crate::codec::FrameType;
use crate::codec::H3ErrorCode;
use crate::codec::Role;
use crate::codec::SettingId;
use crate::codec::Settings;
use crate::codec::StreamKind;
use crate::codec::StreamType;
use crate::codec::UniStreamHeader;
use crate::codec::UniStreamHeaderDecoder;
use crate::codec::encode_frame_header;
use crate::fake::DataEdges;
use crate::fake::FakeConn;
use crate::fake::FakeDatagramSink;
use crate::fake::FakeSink;
use crate::fields;
use crate::fields::RequestHead;
use crate::session::read_slices;

// ---------------------------------------------------------------------------------------------
// The test server.

fn client_bidi(index: u64) -> StreamId {
    StreamId::new(Side::Client, Dir::Bi, index).unwrap()
}

fn client_uni(index: u64) -> StreamId {
    StreamId::new(Side::Client, Dir::Uni, index).unwrap()
}

fn server_uni(index: u64) -> StreamId {
    StreamId::new(Side::Server, Dir::Uni, index).unwrap()
}

fn server_bidi(index: u64) -> StreamId {
    StreamId::new(Side::Server, Dir::Bi, index).unwrap()
}

fn frame(frame_type: FrameType, payload: &[u8]) -> Vec<u8> {
    let mut out = BytesMut::new();
    encode_frame_header(&mut out, frame_type, payload.len() as u64).unwrap();
    out.extend_from_slice(payload);
    out.to_vec()
}

fn headers_frame(fields: &[(&str, &str)]) -> Vec<u8> {
    let mut block = BytesMut::new();
    roxygen_qpack::Encoder::new().encode_field_section(
        fields
            .iter()
            .map(|(name, value)| FieldLine::new(name.as_bytes(), value.as_bytes())),
        &mut block,
    );
    frame(FrameType::HEADERS, &block)
}

fn data_frame(payload: &[u8]) -> Vec<u8> {
    frame(FrameType::DATA, payload)
}

fn encoded(frame: Frame) -> Vec<u8> {
    let mut out = BytesMut::new();
    frame.encode(&mut out).unwrap();
    out.to_vec()
}

fn control_stream(settings: &Settings) -> Vec<u8> {
    let mut out = BytesMut::new();
    UniStreamHeader::Control.encode(&mut out).unwrap();
    Frame::Settings(settings.clone()).encode(&mut out).unwrap();
    out.to_vec()
}

const OK: &[(&str, &str)] = &[(":status", "200")];

fn get(path: &str) -> HttpMessage {
    let mut message = HttpMessage::new();
    message.set_method("GET").unwrap();
    message.set_url(path, false).unwrap();
    message
        .headers_mut()
        .add(HttpHeaderCode::Host, "example.com");
    message
}

fn head(path: &str) -> HttpMessage {
    let mut message = get(path);
    message.set_method("HEAD").unwrap();
    message
}

fn post(path: &str) -> HttpMessage {
    let mut message = get(path);
    message.set_method("POST").unwrap();
    message
}

/// A plain CONNECT to `example.com:443`.
fn plain_connect() -> HttpMessage {
    let mut message = HttpMessage::new();
    message.set_method("CONNECT").unwrap();
    message.set_url("example.com:443", false).unwrap();
    message
        .headers_mut()
        .add(HttpHeaderCode::Host, "example.com:443");
    message
}

/// A secure Extended CONNECT for the `websocket` protocol, whose authority does not carry
/// a port.
fn extended_connect() -> HttpMessage {
    let mut message = get("/chat");
    message.set_method("CONNECT").unwrap();
    message.set_upgrade_protocol(b"websocket");
    message.set_secure(true);
    message
}

/// Peer SETTINGS that offer Extended CONNECT.
fn offering_settings() -> Settings {
    let mut settings = Settings::new();
    settings.set(SettingId::ENABLE_CONNECT_PROTOCOL, 1).unwrap();
    settings
}

fn bytes(data: &[u8]) -> BufQueue {
    BufQueue::from_vec(data.to_vec(), usize::MAX).unwrap()
}

/// The callbacks of an upload source that the tests write.
struct NoCallback;

impl HttpStreamSourceCallback for NoCallback {}

fn app(code: H3ErrorCode) -> AppCode {
    AppCode::from_u32(code.as_u64() as u32)
}

fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn ready<T>(poll: Poll<T>) -> T {
    match poll {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the future is still pending"),
    }
}

#[derive(Default)]
struct CountWake(AtomicUsize);

impl CountWake {
    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

// ---------------------------------------------------------------------------------------------
// The harness: one client session on a fake connection.

struct Harness {
    conn: FakeConn,
    session: Option<OwnedH3UpstreamSession>,
    handle: OwnedH3UpstreamHandle,
    session_waker: Arc<CountWake>,
}

impl Harness {
    fn new() -> Self {
        Self::with(H3ClientSettings::default())
    }

    fn with(settings: H3ClientSettings) -> Self {
        let (session, handle) = OwnedH3UpstreamSession::new(&settings, Host::tokio());
        let mut conn = FakeConn::new();
        conn.side = Side::Client;
        Self {
            conn,
            session: Some(session),
            handle,
            session_waker: Arc::default(),
        }
    }

    /// Builds a harness whose handshake completed and whose peer opened its control stream with
    /// SETTINGS.
    fn connected() -> Self {
        Self::connected_with(H3ClientSettings::default())
    }

    fn connected_with(settings: H3ClientSettings) -> Self {
        let mut harness = Self::with(settings);
        harness.event(ConnEvent::Connected);
        harness.receive(server_uni(0), &control_stream(&Settings::new()), false);
        harness
    }

    /// Builds a harness whose peer offered Extended CONNECT.
    fn offering_extended_connect() -> Self {
        let mut harness = Self::new();
        harness.event(ConnEvent::Connected);
        harness.receive(server_uni(0), &control_stream(&offering_settings()), false);
        harness
    }

    fn session(&mut self) -> &mut OwnedH3UpstreamSession {
        self.session.as_mut().expect("the session is live")
    }

    fn event(&mut self, event: ConnEvent) {
        let Self { conn, session, .. } = self;
        session
            .as_mut()
            .expect("the session is live")
            .core
            .on_event(conn, event);
    }

    fn ready_edge(&mut self, id: StreamId, ready: StreamReady) {
        let Self { conn, session, .. } = self;
        session
            .as_mut()
            .expect("the session is live")
            .core
            .on_stream(conn, id, ready);
    }

    /// Delivers peer bytes on `id`, opening it first if new, and the FIN if `fin`, with the edges
    /// of the connection's data edge mode.
    fn receive(&mut self, id: StreamId, bytes: &[u8], fin: bool) {
        let new = !self.conn.streams.contains_key(&id);
        self.conn.receive(id, bytes);
        self.conn.get(id).peer_finished |= fin;
        let edges = [
            new.then_some(StreamReady::Opened),
            (!bytes.is_empty()).then_some(StreamReady::Readable),
            fin.then_some(StreamReady::Finished),
        ];
        let delivered = match self.conn.data_edges {
            DataEdges::Separate => edges.len(),
            DataEdges::Coalesced => 1,
        };
        for ready in edges.into_iter().flatten().take(delivered) {
            self.ready_edge(id, ready);
        }
    }

    fn quiesce(&mut self) {
        let Self { conn, session, .. } = self;
        session
            .as_mut()
            .expect("the session is live")
            .core
            .on_quiesce(conn);
    }

    fn poll_session(&mut self) {
        let waker = Waker::from(Arc::clone(&self.session_waker));
        let Self { conn, session, .. } = self;
        let _ = session
            .as_mut()
            .expect("the session is live")
            .core
            .poll_session(&mut Context::from_waker(&waker), conn);
    }

    /// Calls `poll_send` on `id` until it returns `Pending`, records what it pushed as sent, and
    /// returns the number of `Ready` calls.
    fn pull(&mut self, id: StreamId) -> usize {
        self.pull_within(id, usize::MAX)
    }

    /// Pulls as `pull` does, with a sink that takes at most `allowance` bytes on each call.
    fn pull_within(&mut self, id: StreamId, allowance: usize) -> usize {
        let mut ready = 0;
        loop {
            let mut sink = FakeSink::new(allowance);
            let waker = self.conn.stream_waker_for(id);
            let poll =
                self.session()
                    .core
                    .poll_send(&mut Context::from_waker(&waker), id, &mut sink);
            assert!(sink.pushed.len() <= allowance);
            let stream = self.conn.get(id);
            stream.sent.extend_from_slice(&sink.pushed);
            stream.finished |= sink.finished;
            if poll.is_pending() {
                return ready;
            }
            ready += 1;
        }
    }

    fn submit(&mut self, message: HttpMessage) -> OwnedH3ExclusiveSubmission {
        self.submit_head(
            HttpHeaderEvent::new(message, true).unwrap(),
            CancellationToken::never(),
        )
    }

    fn submit_head(
        &mut self,
        head: HttpHeaderEvent,
        cancellation: CancellationToken,
    ) -> OwnedH3ExclusiveSubmission {
        self.handle
            .reserve_request()
            .expect("the session has capacity")
            .submit_exclusive(head, HttpIngressBody::header_only(), cancellation)
    }

    /// Submits `message`, lets the session commit it, and returns its stream and response.
    fn commit(&mut self, message: HttpMessage) -> (StreamId, OwnedH3ExclusiveResponse) {
        self.commit_with(message, CancellationToken::never())
    }

    fn commit_with(
        &mut self,
        message: HttpMessage,
        cancellation: CancellationToken,
    ) -> (StreamId, OwnedH3ExclusiveResponse) {
        let head = HttpHeaderEvent::new(message, true).unwrap();
        let mut submission = pin!(self.submit_head(head, cancellation));
        self.poll_session();
        let response = ready(poll(submission.as_mut())).expect("the request is committed");
        // A Roxygen stream ID is the QUIC stream ID plus one.
        let id = client_bidi((response.stream.get() - 1) / 4);
        (id, response)
    }

    /// Submits `message` with a body that the returned producer writes, and lets the session
    /// commit it.
    fn commit_upload(
        &mut self,
        message: HttpMessage,
    ) -> (StreamId, OwnedH3ExclusiveResponse, HttpStreamSourceProducer) {
        self.commit_upload_with(message, CancellationToken::never())
    }

    fn commit_upload_with(
        &mut self,
        message: HttpMessage,
        cancellation: CancellationToken,
    ) -> (StreamId, OwnedH3ExclusiveResponse, HttpStreamSourceProducer) {
        let mut head = HttpHeaderEvent::new(message, false).unwrap();
        let body =
            HttpIngressBody::new(HttpStreamId::new(1), NoCallback, 1 << 20, Host::tokio()).unwrap();
        assert!(body.initialize_body_only(head.headers_mut(), false));
        let producer = body.producer();
        let (id, response) = self.commit_body(head, body, cancellation);
        (id, response, producer)
    }

    /// Submits `head` with `body`, and lets the session commit it.
    fn commit_body(
        &mut self,
        head: HttpHeaderEvent,
        body: impl Into<HttpBodySource>,
        cancellation: CancellationToken,
    ) -> (StreamId, OwnedH3ExclusiveResponse) {
        let mut submission = pin!(self.handle.reserve_request().unwrap().submit_exclusive(
            head,
            body,
            cancellation
        ));
        self.poll_session();
        let response = ready(poll(submission.as_mut())).expect("the request is committed");
        let id = client_bidi((response.stream.get() - 1) / 4);
        (id, response)
    }

    /// Parses what the client sent on request stream `id` into frames.
    fn sent_frames(&mut self, id: StreamId) -> Vec<Frame> {
        let mut input = Bytes::copy_from_slice(&self.conn.get(id).sent);
        let mut decoder =
            FrameDecoder::new(StreamKind::Request, Role::Server, FrameLimits::default());
        let mut frames = Vec::new();
        while let Some(frame) = decoder.decode(&mut input).unwrap() {
            frames.push(frame);
        }
        assert!(input.is_empty(), "the stream holds whole frames");
        frames
    }

    /// Parses the client's control stream into its header and frames.
    fn control(&mut self) -> (UniStreamHeader, Vec<Frame>) {
        let mut input = Bytes::copy_from_slice(&self.conn.get(client_uni(0)).sent);
        let header = UniStreamHeaderDecoder::new(Role::Server)
            .decode(&mut input)
            .unwrap()
            .expect("the stream header is complete");
        let mut decoder =
            FrameDecoder::new(StreamKind::Control, Role::Server, FrameLimits::default());
        let mut frames = Vec::new();
        while let Some(frame) = decoder.decode(&mut input).unwrap() {
            frames.push(frame);
        }
        (header, frames)
    }

    /// Decodes the request on stream `id` with the server's own rules.
    fn request(&mut self, id: StreamId) -> RequestHead {
        let mut input = Bytes::copy_from_slice(&self.conn.get(id).sent);
        let mut decoder =
            FrameDecoder::new(StreamKind::Request, Role::Server, FrameLimits::default());
        let Some(Frame::Headers(block)) = decoder.decode(&mut input).unwrap() else {
            panic!("the request stream starts with HEADERS");
        };
        assert!(input.is_empty(), "the request is one HEADERS frame");
        fields::decode_request(
            &mut roxygen_qpack::Decoder::new(),
            id.into_inner(),
            &block,
            u64::MAX,
            Instant::now(),
            fields::ConnectForms::default(),
        )
        .expect("the server accepts the request head")
    }

    /// Decodes the head of a request that carries a body on stream `id`.
    fn request_head(&mut self, id: StreamId) -> RequestHead {
        self.request_head_with(id, fields::ConnectForms::default())
    }

    /// Decodes the head of an Extended CONNECT on stream `id`, as a server that offered it does.
    fn extended_request_head(&mut self, id: StreamId) -> RequestHead {
        self.request_head_with(
            id,
            fields::ConnectForms {
                extended: true,
                scheme_and_path: false,
            },
        )
    }

    fn request_head_with(&mut self, id: StreamId, forms: fields::ConnectForms) -> RequestHead {
        let Some(Frame::Headers(block)) = self.sent_frames(id).into_iter().next() else {
            panic!("the request stream starts with HEADERS");
        };
        fields::decode_request(
            &mut roxygen_qpack::Decoder::new(),
            id.into_inner(),
            &block,
            u64::MAX,
            Instant::now(),
            forms,
        )
        .expect("the server accepts the request head")
    }

    fn closed(&self) -> Option<u64> {
        self.conn.closed
    }

    fn requests_opened(&self) -> usize {
        self.conn
            .streams
            .keys()
            .filter(|id| id.initiator() == Side::Client && id.dir() == Dir::Bi)
            .count()
    }
}

/// Reads a response source as its consumer would.
struct Reader {
    owner: HttpStreamSourceOwner,
    head: Option<HttpStreamHeaderRead>,
    body: Option<HttpStreamBodyRead>,
}

impl Reader {
    fn new(response: OwnedH3ExclusiveResponse) -> Self {
        Self {
            owner: response.source.into_source_owner(),
            head: None,
            body: None,
        }
    }

    fn head(&mut self) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        let source = self.owner.source().expect("the source is owned");
        let read = self
            .head
            .get_or_insert_with(|| source.read_header_event_unboxed(CancellationToken::never()));
        let poll = poll(Pin::new(read));
        if poll.is_ready() {
            self.head = None;
        }
        poll
    }

    fn status(&mut self) -> u16 {
        let mut head = ready(self.head()).expect("a head arrives");
        head.headers_mut().status_code().unwrap()
    }

    /// Reads the next head and checks that the delivered head does not carry a content-length.
    fn tunnel_head(&mut self) -> HttpHeaderEvent {
        let mut head = ready(self.head()).expect("a tunnel head arrives");
        assert_eq!(
            head.headers_mut()
                .headers()
                .number_of_values(HttpHeaderCode::ContentLength),
            0,
            "the delivered tunnel head does not carry a content-length"
        );
        head
    }

    fn body(&mut self, maximum: u32) -> Poll<Result<HttpBodyEvent, HttpError>> {
        let source = self.owner.source().expect("the source is owned");
        let read = self.body.get_or_insert_with(|| {
            source.read_body_event_unboxed(maximum, CancellationToken::never())
        });
        let poll = poll(Pin::new(read));
        if poll.is_ready() {
            self.body = None;
        }
        poll
    }

    /// Reads body events until the response ends, and returns the error it ended with, or
    /// `None` if it ended with EOM.
    fn body_failure(&mut self) -> Option<HttpError> {
        loop {
            match ready(self.body(u32::MAX)) {
                Ok(event) if event.eom() => return None,
                Ok(event) if matches!(event.kind(), HttpBodyEventKind::Suspend(_)) => {
                    panic!("the response has not ended")
                }
                Ok(_) => {}
                Err(error) => return Some(error),
            }
        }
    }

    /// Reads the next head, then the body if the head did not end the message, and returns
    /// whether the response failed.
    fn failed(&mut self) -> bool {
        match ready(self.head()) {
            Err(_) => true,
            Ok(head) => !head.eom() && self.body_failure().is_some(),
        }
    }

    /// Reads one body event and returns its bytes and whether it ended the message.
    fn chunk(&mut self, maximum: u32) -> (Vec<u8>, bool) {
        let event = ready(self.body(maximum)).expect("the body reads");
        let eom = event.eom();
        let bytes = match event.into_kind() {
            HttpBodyEventKind::Body(body) => body.segments().flatten().copied().collect(),
            _ => Vec::new(),
        };
        (bytes, eom)
    }
}

/// Runs `test` once with separate and once with coalesced data edges, and names the modes it
/// failed in.
fn in_each_edge_mode(test: impl Fn(DataEdges)) {
    let failed: Vec<DataEdges> = [DataEdges::Separate, DataEdges::Coalesced]
        .into_iter()
        .filter(|&edges| panic::catch_unwind(AssertUnwindSafe(|| test(edges))).is_err())
        .collect();
    assert!(failed.is_empty(), "failed with {failed:?} data edges");
}

// ---------------------------------------------------------------------------------------------
// Settings and the connection's streams.

#[test]
fn the_transport_settings_refuse_server_streams_and_carry_the_response_window() {
    let options = H3ClientSettings::default().conn_options();
    let transport = options.transport.expect("the settings set the transport");
    assert_eq!(transport.max_streams_bidi(), 0);
    assert!(transport.max_streams_uni() >= 3);
    // 65 KiB, the window that mvfst and proxygen-ligen advertise.
    assert_eq!(transport.max_stream_data_bidi_local(), 65 << 10);
}

/// The settings report what a connection runs with: the request count the caller set, and the
/// same transport settings that the connection options carry, after the builder has derived the
/// ones HTTP/3 needs.
#[test]
fn built_settings_carry_the_request_count_and_derived_transport() {
    let settings = H3ClientSettings::builder()
        .max_concurrent_requests(4)
        .transport_base(
            TransportConfig::builder()
                .initial_rtt(Duration::from_millis(50))
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    assert_eq!(settings.max_concurrent_requests(), 4);
    let carried = settings
        .conn_options()
        .transport
        .expect("the settings set the transport");
    assert!(Arc::ptr_eq(settings.transport(), &carried));
    assert_eq!(settings.transport().max_streams_bidi(), 0);
    assert_eq!(
        settings.transport().initial_rtt(),
        Duration::from_millis(50)
    );
}

#[test]
fn settings_that_http3_cannot_use_are_refused() {
    let refused = [
        (
            "max_field_section_size",
            H3ClientSettings::builder().max_field_section_size(0),
        ),
        (
            "max_concurrent_requests",
            H3ClientSettings::builder().max_concurrent_requests(0),
        ),
        (
            "connect_timeout",
            H3ClientSettings::builder().connect_timeout(Duration::ZERO),
        ),
        (
            "transport.max_streams_uni",
            H3ClientSettings::builder().transport(
                TransportConfig::builder()
                    .max_streams_bidi(0)
                    .max_streams_uni(2)
                    .build()
                    .unwrap(),
            ),
        ),
        (
            "transport.max_streams_bidi",
            H3ClientSettings::builder().transport(
                TransportConfig::builder()
                    .max_streams_bidi(1)
                    .build()
                    .unwrap(),
            ),
        ),
        (
            "transport.max_udp_payload_size",
            H3ClientSettings::builder().transport(
                TransportConfig::builder()
                    .max_streams_bidi(0)
                    .max_udp_payload_size(4096)
                    .build()
                    .unwrap(),
            ),
        ),
        (
            "transport.max_stream_data_bidi_local",
            H3ClientSettings::builder().transport(
                TransportConfig::builder()
                    .max_streams_bidi(0)
                    .max_stream_data_bidi_local(1 << 31)
                    .build()
                    .unwrap(),
            ),
        ),
        (
            "transport.max_stream_data_bidi_local",
            H3ClientSettings::builder().transport_base(
                TransportConfig::builder()
                    .max_stream_data_bidi_local(1 << 31)
                    .build()
                    .unwrap(),
            ),
        ),
        (
            "transport.stream_ack_progress",
            H3ClientSettings::builder().transport(
                TransportConfig::builder()
                    .max_streams_bidi(0)
                    .max_data(16 << 20)
                    .stream_ack_progress(true)
                    .build()
                    .unwrap(),
            ),
        ),
    ];
    for (field, builder) in refused {
        assert_eq!(
            builder.build().err(),
            Some(crate::H3ConfigError::OutOfRange { field }),
            "{field}"
        );
    }
}

#[test]
fn the_default_connection_window_holds_every_response_window() {
    let transport = |settings: H3ClientSettings| {
        settings
            .conn_options()
            .transport
            .expect("the settings set the transport")
    };
    // 100 response windows of 65 KiB, the window that mvfst and proxygen-ligen advertise.
    assert_eq!(
        transport(H3ClientSettings::default()).max_data(),
        100 * (65 << 10)
    );
    let few = H3ClientSettings::builder()
        .max_concurrent_requests(4)
        .build()
        .unwrap();
    assert_eq!(
        transport(few).max_data(),
        1 << 20,
        "never below the transport's default"
    );
}

/// A transport base keeps its own settings, here a client's initial RTT and idle timeout, under
/// the ones that HTTP/3 needs, and replaces an exact transport set before it. The connections do
/// not queue the acknowledgment progress that the session does not poll, and the connection
/// window's autotune ceiling rises to the connection window.
#[test]
fn a_transport_base_keeps_its_settings_under_the_http3_ones() {
    let base = || {
        TransportConfig::builder()
            .initial_rtt(Duration::from_millis(50))
            .idle_timeout(Some(Duration::from_secs(60)))
    };
    let overlaid = |requests, base: TransportConfigBuilder| {
        let refused = TransportConfig::builder()
            .max_streams_bidi(1)
            .build()
            .unwrap();
        H3ClientSettings::builder()
            .max_concurrent_requests(requests)
            .transport(refused)
            .transport_base(base.build().unwrap())
            .build()
            .unwrap()
            .conn_options()
            .transport
            .expect("the settings set the transport")
    };
    // 4 of the base's 65 KiB response windows stay below its 1 MiB connection window.
    let expected = base()
        .max_streams_bidi(0)
        .max_streams_uni(8)
        .max_data(1 << 20)
        .build()
        .unwrap();
    assert_eq!(*overlaid(4, base()), *expected);
    assert!(!overlaid(4, base().stream_ack_progress(true)).stream_ack_progress());
    // 40 response windows of 65 KiB exceed the base's 2 MiB ceiling.
    let autotuned = overlaid(40, base().max_data_autotune(Some(2 << 20)));
    assert_eq!(
        (autotuned.max_data(), autotuned.max_data_autotune()),
        (40 * (65 << 10), Some(40 * (65 << 10)))
    );
}

/// A transport base keeps a response window larger than 64 KiB, such as mvfstr's default of
/// 65 KiB, and a smaller one rises to 64 KiB. The connection window holds the default 100 of it.
#[test]
fn a_transport_base_keeps_a_response_window_above_64_kib() {
    let overlaid = |base_window| {
        let base = TransportConfig::builder()
            .max_stream_data_bidi_local(base_window)
            .build()
            .unwrap();
        let transport = H3ClientSettings::builder()
            .transport_base(base)
            .build()
            .unwrap()
            .conn_options()
            .transport
            .expect("the settings set the transport");
        (transport.max_stream_data_bidi_local(), transport.max_data())
    };
    assert_eq!(
        [16 << 10, 65 << 10, 1 << 20].map(overlaid),
        [
            (64 << 10, 100 * (64 << 10)),
            (65 << 10, 100 * (65 << 10)),
            (1 << 20, 100 << 20),
        ]
    );
}

/// A peer's unidirectional streams get at least 8 KiB of credit, room for its control stream's
/// type, SETTINGS and GOAWAY: a transport base with less is raised to it, and an exact transport
/// with less is refused.
#[test]
fn the_peer_s_unidirectional_streams_get_credit_for_its_control_stream() {
    let zero = || {
        TransportConfig::builder()
            .max_streams_bidi(0)
            .max_stream_data_uni(0)
            .max_data(16 << 20)
            .build()
            .unwrap()
    };
    let raised = H3ClientSettings::builder()
        .transport_base(zero())
        .build()
        .unwrap()
        .conn_options()
        .transport
        .expect("the settings set the transport");
    let exact = H3ClientSettings::builder().transport(zero()).build().err();
    assert_eq!(
        (raised.max_stream_data_uni(), exact),
        (
            8 << 10,
            Some(crate::H3ConfigError::OutOfRange {
                field: "transport.max_stream_data_uni"
            })
        )
    );
}

#[test]
fn a_transport_base_s_autotuned_stream_window_counts_at_its_ceiling() {
    let base = TransportConfig::builder()
        .max_stream_data_autotune(Some(128 << 10))
        .build()
        .unwrap();
    let settings = H3ClientSettings::builder()
        .max_concurrent_requests(16)
        .transport_base(base)
        .build()
        .expect("the connection window holds 16 autotuned windows");
    let transport = settings
        .conn_options()
        .transport
        .expect("the settings set the transport");
    assert_eq!(transport.max_data(), 16 * (128 << 10));
}

#[test]
fn a_connection_window_that_unread_responses_could_fill_is_refused() {
    let transport = |autotune| {
        TransportConfig::builder()
            .max_streams_bidi(0)
            .max_stream_data_bidi_local(64 << 10)
            .max_stream_data_autotune(autotune)
            .max_data(1 << 20)
            .build()
            .unwrap()
    };
    let build = |requests, transport| {
        H3ClientSettings::builder()
            .max_concurrent_requests(requests)
            .transport(transport)
            .build()
            .err()
    };
    let refused = Some(crate::H3ConfigError::OutOfRange {
        field: "transport.max_data",
    });
    // 16 windows of 64 KiB fill the 1 MiB connection window exactly.
    assert_eq!(build(16, transport(None)), None);
    assert_eq!(build(17, transport(None)), refused);
    assert_eq!(
        build(16, transport(Some(128 << 10))),
        refused,
        "an autotuned stream window counts at its ceiling"
    );
}

#[test]
fn a_failed_connect_is_typed_by_its_cause() {
    let remote = "127.0.0.1:0".parse().unwrap();
    let cases = [
        (
            DriverConnectError::Io(io::Error::new(io::ErrorKind::NotConnected, "stopped")),
            HttpErrorCode::DROPPED,
            H3FailureKind::WorkerLost,
        ),
        (
            DriverConnectError::Io(io::Error::other("no socket")),
            HttpErrorCode::CONNECT_ERROR,
            H3FailureKind::Io,
        ),
        (
            DriverConnectError::Endpoint(ConnectError::InvalidRemoteAddress(remote)),
            HttpErrorCode::CONNECT_ERROR,
            H3FailureKind::Io,
        ),
        (
            DriverConnectError::Endpoint(ConnectError::Tls(TlsFailure::General(
                "no session".to_owned(),
            ))),
            HttpErrorCode::CONNECT_ERROR,
            H3FailureKind::Tls,
        ),
    ];
    for (cause, code, kind) in cases {
        let error = connect_error(cause);
        assert_eq!(error.code(), code);
        assert_eq!(H3Failure::of(&error).map(H3Failure::kind), Some(kind));
    }
}

#[test]
fn settings_go_first_on_the_control_stream_once_the_handshake_completes() {
    let settings = H3ClientSettings::builder()
        .max_field_section_size(16 << 10)
        .build()
        .unwrap();
    let mut h = Harness::with(settings);
    h.poll_session();
    assert!(
        h.conn.streams.is_empty(),
        "the session does not open a stream before Connected"
    );

    h.event(ConnEvent::Connected);
    let (header, frames) = h.control();
    assert_eq!(header, UniStreamHeader::Control);
    let [Frame::Settings(settings)] = frames.as_slice() else {
        panic!("the control stream holds SETTINGS: {frames:?}");
    };
    assert_eq!(settings.get(SettingId::QPACK_MAX_TABLE_CAPACITY), Some(0));
    assert_eq!(settings.get(SettingId::QPACK_BLOCKED_STREAMS), Some(0));
    assert_eq!(
        settings.get(SettingId::MAX_FIELD_SECTION_SIZE),
        Some(16 << 10)
    );
    assert_eq!(settings.iter().filter(|(id, _)| id.is_grease()).count(), 1);
    // The client does not accept requests, so it does not advertise Extended CONNECT.
    assert_eq!(settings.get(SettingId::ENABLE_CONNECT_PROTOCOL), None);
    assert_eq!(settings.len(), 4);
    let order = h.conn.get(client_uni(0)).order.unwrap();
    assert_eq!((order.class, order.urgency), (0, 0));
    assert_eq!(
        h.conn.streams.len(),
        1,
        "the client does not open a QPACK stream"
    );
}

#[test]
fn the_control_stream_waits_for_the_peer_unidirectional_limit() {
    let mut h = Harness::new();
    h.conn.uni_limit = 0;
    h.event(ConnEvent::Connected);
    assert!(h.conn.streams.is_empty());
    h.conn.uni_limit = 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Uni });
    let (_, frames) = h.control();
    assert!(matches!(frames.as_slice(), [Frame::Settings(_)]));
}

#[test]
fn the_connected_future_resolves_at_the_handshake() {
    let mut h = Harness::new();
    let mut connected = pin!(h.handle.connected());
    assert!(poll(connected.as_mut()).is_pending());
    h.event(ConnEvent::Connected);
    assert!(ready(poll(connected.as_mut())).is_ok());
    assert!(ready(poll(pin!(h.handle.connected()))).is_ok());
}

#[test]
fn a_close_before_the_handshake_fails_the_connected_future() {
    let mut h = Harness::new();
    let mut connected = pin!(h.handle.connected());
    h.event(ConnEvent::Closed {
        reason: CloseReason::Transport {
            code: TransportErrorCode::crypto(42),
            frame_type: None,
            reason: Bytes::new(),
        },
        initiator: Initiator::Peer,
    });
    assert!(ready(poll(connected.as_mut())).is_err());
}

#[test]
fn a_server_push_stream_closes_the_connection_with_an_id_error() {
    let mut h = Harness::connected();
    h.receive(server_uni(1), &[StreamType::PUSH.as_u64() as u8, 0], false);
    assert_eq!(h.closed(), Some(H3ErrorCode::ID_ERROR.as_u64()));
}

#[test]
fn cancel_push_closes_the_connection_with_an_id_error() {
    let mut h = Harness::connected();
    h.receive(server_uni(0), &encoded(Frame::CancelPush(0)), false);
    assert_eq!(h.closed(), Some(H3ErrorCode::ID_ERROR.as_u64()));
}

#[test]
fn push_promise_closes_the_connection_with_an_id_error() {
    let mut h = Harness::connected();
    let (id, _response) = h.commit(get("/"));
    let promise = encoded(Frame::PushPromise {
        push_id: 0,
        field_section: Bytes::from_static(&[0, 0, 0xd1]),
    });
    h.receive(id, &promise, false);
    assert_eq!(h.closed(), Some(H3ErrorCode::ID_ERROR.as_u64()));
}

#[test]
fn a_server_initiated_bidirectional_stream_is_a_stream_creation_error() {
    let mut h = Harness::connected();
    h.receive(server_bidi(0), b"x", false);
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::STREAM_CREATION_ERROR.as_u64())
    );
}

#[test]
fn unknown_streams_frames_and_settings_are_ignored() {
    let mut h = Harness::new();
    h.event(ConnEvent::Connected);
    let mut settings = Settings::new();
    settings.set(SettingId::grease(3), 7).unwrap();
    let mut control = control_stream(&settings);
    control.extend(encoded(Frame::Grease {
        frame_type: FrameType::grease(2),
        payload: Bytes::from_static(b"ignored"),
    }));
    h.receive(server_uni(0), &control, false);
    let mut unknown = BytesMut::new();
    UniStreamHeader::Unknown(StreamType::grease(5))
        .encode(&mut unknown)
        .unwrap();
    unknown.extend_from_slice(b"payload");
    h.receive(server_uni(1), &unknown, false);
    assert_eq!(h.closed(), None);
    let stream = h.conn.get(server_uni(1));
    assert_eq!(
        stream.stop_sending,
        Some(H3ErrorCode::STREAM_CREATION_ERROR.as_u64())
    );
    assert!(stream.readable.is_empty());

    let (id, response) = h.commit(get("/"));
    let mut bytes = encoded(Frame::Grease {
        frame_type: FrameType::grease(9),
        payload: Bytes::from_static(b"x"),
    });
    bytes.extend(headers_frame(OK));
    h.receive(id, &bytes, true);
    assert_eq!(h.closed(), None);
    assert_eq!(Reader::new(response).status(), 200);
}

#[test]
fn a_webtransport_stream_is_discarded_once_its_session_id_arrives() {
    // The client does not offer WebTransport, so a WebTransport stream is one of an unknown type
    // to it, stopped once its whole header has arrived.
    let mut h = Harness::connected();
    let mut header = BytesMut::new();
    UniStreamHeader::WebTransport { session_id: 0 }
        .encode(&mut header)
        .unwrap();
    let (stream_type, session_id) = header.split_at(header.len() - 1);
    h.receive(server_uni(1), stream_type, false);
    assert_eq!(h.conn.get(server_uni(1)).stop_sending, None);
    let mut rest = session_id.to_vec();
    rest.extend_from_slice(b"payload");
    h.receive(server_uni(1), &rest, false);
    assert_eq!(h.closed(), None);
    let stream = h.conn.get(server_uni(1));
    assert_eq!(
        stream.stop_sending,
        Some(H3ErrorCode::STREAM_CREATION_ERROR.as_u64())
    );
    assert!(stream.readable.is_empty());
}

#[test]
fn a_connection_that_did_not_negotiate_h3_fails_before_sending_anything() {
    for alpn in [Some(b"hq-interop".to_vec()), None] {
        let mut h = Harness::new();
        h.conn.alpn = alpn.clone();
        let mut connected = pin!(h.handle.connected());
        let mut queued = pin!(h.submit(get("/")));
        h.event(ConnEvent::Connected);
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::GENERAL_PROTOCOL_ERROR.as_u64()),
            "{alpn:?}"
        );
        assert!(h.conn.streams.is_empty(), "a stream opened: {alpn:?}");
        let error = ready(poll(connected.as_mut())).expect_err("connected fails");
        assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
        let error = ready(poll(queued.as_mut()))
            .err()
            .expect("the request fails");
        assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
        assert!(queued.request_unprocessed());
        assert!(h.handle.is_finished());
    }
}

#[test]
fn a_second_control_or_qpack_stream_is_a_stream_creation_error() {
    for header in [
        UniStreamHeader::Control,
        UniStreamHeader::QpackEncoder,
        UniStreamHeader::QpackDecoder,
    ] {
        let mut h = Harness::connected();
        let mut bytes = BytesMut::new();
        header.encode(&mut bytes).unwrap();
        h.receive(server_uni(1), &bytes, false);
        if header != UniStreamHeader::Control {
            assert_eq!(h.closed(), None, "the first {header:?} stream is accepted");
            h.receive(server_uni(2), &bytes, false);
        }
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::STREAM_CREATION_ERROR.as_u64()),
            "{header:?}"
        );
    }
}

#[test]
fn an_encoder_instruction_that_needs_a_dynamic_table_is_an_encoder_stream_error() {
    let mut h = Harness::connected();
    let mut bytes = BytesMut::new();
    UniStreamHeader::QpackEncoder.encode(&mut bytes).unwrap();
    // Set Dynamic Table Capacity to 1, above the advertised capacity of 0.
    bytes.extend_from_slice(&[0x21]);
    h.receive(server_uni(1), &bytes, false);
    assert_eq!(h.closed(), Some(roxygen_qpack::QPACK_ENCODER_STREAM_ERROR));
}

#[test]
fn a_closed_control_stream_of_either_side_closes_the_connection() {
    let mut h = Harness::connected();
    h.ready_edge(
        client_uni(0),
        StreamReady::Stopped {
            code: app(H3ErrorCode::NO_ERROR),
        },
    );
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64())
    );
    let mut h = Harness::connected();
    h.receive(server_uni(0), &[], true);
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64())
    );
}

// ---------------------------------------------------------------------------------------------
// Requests and responses.

#[test]
fn a_get_goes_out_as_one_headers_frame_and_a_fin() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/index.html"));
    assert_eq!(id, client_bidi(0));
    assert_eq!(response.control.sequence_number(), Some(0));
    h.pull(id);
    let mut head = h.request(id);
    assert_eq!(head.message.request_method(), Some("GET"));
    assert_eq!(head.message.url().unwrap(), b"/index.html");
    assert!(h.conn.get(id).finished);
    let order = h.conn.get(id).order.unwrap();
    assert_eq!(order.class, 1);
}

#[test]
fn a_request_before_the_handshake_waits_for_it() {
    let mut h = Harness::new();
    let mut submission = pin!(h.submit(get("/")));
    h.poll_session();
    assert!(poll(submission.as_mut()).is_pending());
    assert_eq!(h.requests_opened(), 0);
    h.event(ConnEvent::Connected);
    assert!(ready(poll(submission.as_mut())).is_ok());
    assert_eq!(h.requests_opened(), 1);
}

#[test]
fn a_request_cancelled_before_the_handshake_fails_at_the_next_session_poll() {
    let mut h = Harness::new();
    let available = h.handle.available_capacity();
    let cancellation = CancellationSource::new();
    let head = HttpHeaderEvent::new(get("/"), true).unwrap();
    let mut submission = pin!(h.submit_head(head, cancellation.token()));
    cancellation.request_cancellation();
    h.poll_session();
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    assert!(!submission.request_unprocessed());
    assert_eq!(h.handle.available_capacity(), available);
    h.event(ConnEvent::Connected);
    assert_eq!(h.requests_opened(), 0);
}

#[test]
fn cancelling_a_request_that_waits_for_stream_credit_wakes_the_session() {
    let mut h = Harness::connected();
    h.conn.bi_limit = 0;
    let cancellation = CancellationSource::new();
    let head = HttpHeaderEvent::new(get("/"), true).unwrap();
    let mut submission = pin!(h.submit_head(head, cancellation.token()));
    h.poll_session();
    assert!(poll(submission.as_mut()).is_pending());
    let wakes = h.session_waker.count();
    cancellation.request_cancellation();
    assert!(
        h.session_waker.count() > wakes,
        "the cancellation wakes the session"
    );
    h.poll_session();
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    assert_eq!(h.handle.admitted_streams(), 0);
    assert_eq!(h.conn.open_refusals, 1);
}

#[test]
fn cancelling_a_committed_request_resets_its_stream() {
    let mut h = Harness::connected();
    let cancellation = CancellationSource::new();
    let (id, response) = h.commit_with(get("/"), cancellation.token());
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    cancellation.request_cancellation();
    h.poll_session();
    let stream = h.conn.get(id);
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
    let error = reader.body_failure().expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    assert_eq!(h.handle.admitted_streams(), 1);
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.handle.admitted_streams(), 0);
}

#[test]
fn a_submission_dropped_after_its_commit_cancels_its_stream() {
    let mut h = Harness::connected();
    let submission = h.submit(get("/"));
    h.poll_session();
    assert_eq!(h.requests_opened(), 1);
    drop(submission);
    h.poll_session();
    let stream = h.conn.get(client_bidi(0));
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
}

#[test]
fn a_request_waits_for_the_peer_bidirectional_limit() {
    let mut h = Harness::connected();
    h.conn.bi_limit = 0;
    let mut submission = pin!(h.submit(get("/")));
    h.poll_session();
    assert!(poll(submission.as_mut()).is_pending());
    h.poll_session();
    h.receive(server_uni(3), b"", false);
    assert_eq!(
        h.conn.open_refusals, 1,
        "the session does not retry before the limit rises"
    );
    h.conn.bi_limit = 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    assert!(ready(poll(submission.as_mut())).is_ok());
    assert_eq!(h.requests_opened(), 1);
}

#[test]
fn a_response_with_interim_heads_reaches_the_source() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::connected();
        h.conn.data_edges = edges;
        let (id, response) = h.commit(get("/"));
        let mut bytes = headers_frame(&[(":status", "103"), ("link", "</a.css>")]);
        bytes.extend(headers_frame(&[
            (":status", "200"),
            ("content-length", "5"),
        ]));
        bytes.extend(data_frame(b"hello"));
        h.receive(id, &bytes, true);
        let mut reader = Reader::new(response);
        assert_eq!(reader.status(), 103);
        assert_eq!(reader.status(), 200);
        assert_eq!(reader.chunk(100), (b"hello".to_vec(), true));
    });
}

/// A response with a two-byte body and a trailer, without its FIN.
fn response_with_trailers() -> Vec<u8> {
    let mut bytes = headers_frame(OK);
    bytes.extend(data_frame(b"ab"));
    bytes.extend(headers_frame(&[("x-checksum", "1")]));
    bytes
}

#[test]
fn trailers_end_the_response_at_the_fin() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::connected();
        h.conn.data_edges = edges;
        let (id, response) = h.commit(get("/"));
        h.receive(id, &response_with_trailers(), false);
        let mut reader = Reader::new(response);
        assert_eq!(reader.status(), 200);
        assert_eq!(reader.chunk(100), (b"ab".to_vec(), false));
        let event = ready(reader.body(100)).unwrap();
        assert!(
            matches!(event.kind(), HttpBodyEventKind::Suspend(_)),
            "the trailers wait for the FIN"
        );
        drop(event);
        h.receive(id, b"", true);
        let event = ready(reader.body(100)).unwrap();
        assert!(event.eom(), "the trailers end the message");
        let HttpBodyEventKind::Trailers(trailers) = event.into_kind() else {
            panic!("the trailers come last");
        };
        assert_eq!(trailers.get_single_or_empty("x-checksum"), b"1");
    });
}

#[test]
fn a_reset_after_the_trailers_fails_the_response() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.receive(id, &response_with_trailers(), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::INTERNAL_ERROR),
            final_size: 0,
        },
    );
    assert!(reader.body_failure().is_some(), "the response fails");
}

#[test]
fn a_frame_after_the_trailers_closes_the_connection() {
    for late in [headers_frame(OK), data_frame(b"late")] {
        let mut h = Harness::connected();
        let (id, response) = h.commit(get("/"));
        let mut bytes = response_with_trailers();
        bytes.extend(late);
        h.receive(id, &bytes, true);
        assert_eq!(h.closed(), Some(H3ErrorCode::FRAME_UNEXPECTED.as_u64()));
        assert!(Reader::new(response).failed(), "the response fails");
    }
}

#[test]
fn a_truncated_frame_at_the_fin_closes_the_connection() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    let mut bytes = headers_frame(OK);
    // A DATA frame header for 5 bytes, then only 1 of them.
    bytes.extend_from_slice(&[0x00, 0x05, b'a']);
    h.receive(id, &bytes, true);
    assert_eq!(h.closed(), Some(H3ErrorCode::FRAME_ERROR.as_u64()));
    assert!(Reader::new(response).failed(), "the response fails");
}

#[test]
fn trailers_and_a_fin_together_end_the_response() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.receive(id, &response_with_trailers(), true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"ab".to_vec(), false));
    let event = ready(reader.body(100)).unwrap();
    assert!(event.eom(), "the trailers end the message");
    let HttpBodyEventKind::Trailers(trailers) = event.into_kind() else {
        panic!("the trailers come last");
    };
    assert_eq!(trailers.get_single_or_empty("x-checksum"), b"1");
}

#[test]
fn response_credit_is_returned_only_as_the_reader_drains() {
    in_each_edge_mode(|edges| {
        // A 16-byte window: the body reaches the source 16 bytes at a time.
        let transport = TransportConfig::builder()
            .max_streams_bidi(0)
            .max_stream_data_bidi_local(16)
            .build()
            .unwrap();
        let settings = H3ClientSettings::builder()
            .transport(transport)
            .build()
            .unwrap();
        let mut h = Harness::connected_with(settings);
        h.conn.data_edges = edges;
        let (id, response) = h.commit(get("/"));
        // HEADERS is 5 bytes and the DATA header 2, before 40 body bytes.
        let mut bytes = headers_frame(OK);
        bytes.extend(data_frame(&[7; 40]));
        h.receive(id, &bytes, true);
        assert_eq!(h.conn.get(id).consumed, 7, "only the frame overhead");

        let mut reader = Reader::new(response);
        assert_eq!(reader.status(), 200);
        assert_eq!(reader.chunk(10), (vec![7; 10], false));
        assert_eq!(h.conn.get(id).consumed, 7, "credit waits for the session");
        h.poll_session();
        assert_eq!(h.conn.get(id).consumed, 17);

        let (rest, eom) = reader.chunk(100);
        assert_eq!((rest.len(), eom), (16, false));
        h.poll_session();
        assert_eq!(h.conn.get(id).consumed, 33);
        let (last, eom) = reader.chunk(100);
        assert_eq!((last.len(), eom), (14, true));
        h.poll_session();
        assert_eq!(h.conn.get(id).consumed, 47);
    });
}

/// Returns a connected harness whose response window is 16 bytes.
fn with_16_byte_window() -> Harness {
    let transport = TransportConfig::builder()
        .max_streams_bidi(0)
        .max_stream_data_bidi_local(16)
        .build()
        .unwrap();
    let settings = H3ClientSettings::builder()
        .transport(transport)
        .build()
        .unwrap();
    Harness::connected_with(settings)
}

/// A FIN that arrives on its own while the body the reader left unread fills the response
/// window ends the response at once: the reader's first read carries the end.
#[test]
fn a_lone_fin_ends_a_response_that_fills_its_window() {
    in_each_edge_mode(|edges| {
        let mut h = with_16_byte_window();
        h.conn.data_edges = edges;
        let (id, response) = h.commit(get("/"));
        let mut bytes = headers_frame(OK);
        bytes.extend(data_frame(&[1; 16]));
        h.receive(id, &bytes, false);
        h.receive(id, &[], true);
        let mut reader = Reader::new(response);
        assert_eq!(reader.status(), 200);
        assert_eq!(reader.chunk(100), (vec![1; 16], true));
    });
}

/// A FIN that arrives on its own while a body short of its content-length fills the response
/// window resets the stream at once, before the reader reads.
#[test]
fn a_lone_fin_resets_a_full_response_short_of_its_content_length() {
    in_each_edge_mode(|edges| {
        let mut h = with_16_byte_window();
        h.conn.data_edges = edges;
        let (id, response) = h.commit(get("/"));
        let mut bytes = headers_frame(&[(":status", "200"), ("content-length", "20")]);
        bytes.extend(data_frame(&[1; 16]));
        h.receive(id, &bytes, false);
        let mut reader = Reader::new(response);
        assert_eq!(reader.status(), 200);
        h.receive(id, &[], true);
        assert_reset_after_fin(&mut h, id, H3ErrorCode::MESSAGE_ERROR);
        let error = reader.body_failure().expect("the response fails");
        assert_eq!(error.code(), HttpErrorCode::CONTENT_LENGTH_MISMATCH);
    });
}

/// A FIN that arrives on its own inside a DATA frame whose first bytes fill the response window
/// closes the connection at once, before the reader reads.
#[test]
fn a_lone_fin_inside_a_frame_that_fills_the_window_closes_the_connection() {
    in_each_edge_mode(|edges| {
        let mut h = with_16_byte_window();
        h.conn.data_edges = edges;
        let (id, response) = h.commit(get("/"));
        let mut bytes = headers_frame(OK);
        // A DATA frame header for 20 bytes, then only 16 of them.
        bytes.extend_from_slice(&[0x00, 0x14]);
        bytes.extend_from_slice(&[1; 16]);
        h.receive(id, &bytes, false);
        h.receive(id, &[], true);
        assert_eq!(h.closed(), Some(H3ErrorCode::FRAME_ERROR.as_u64()));
        assert!(Reader::new(response).failed(), "the response fails");
    });
}

/// While the body the reader left unread fills the response window, the session does not slice
/// what arrives on the stream: with every read of the stream walking all the bytes not yet
/// parsed, M stalled packets would take M(M+1)/2 slices. The last bytes, which come with the FIN,
/// still end the response once the reader reads.
#[test]
fn a_full_response_window_leaves_arrivals_unsliced() {
    let mut h = with_16_byte_window();
    let (id, response) = h.commit(get("/"));
    let mut bytes = headers_frame(OK);
    bytes.extend(data_frame(&[1; 16]));
    h.receive(id, &bytes, false);
    let before = read_slices();
    for _ in 0..8 {
        h.receive(id, &data_frame(&[2]), false);
    }
    let stalled = read_slices() - before;
    let before = read_slices();
    h.receive(id, &data_frame(&[3]), true);
    assert_eq!(
        (stalled, read_slices() - before),
        (0, 0),
        "slices taken over 8 packets, then over the last bytes and the FIN"
    );

    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (vec![1; 16], false));
    h.poll_session();
    assert_eq!(reader.chunk(100), (vec![2, 2, 2, 2, 2, 2, 2, 2, 3], true));
}

#[test]
fn a_dropped_response_source_cancels_its_stream() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    let mut bytes = headers_frame(OK);
    bytes.extend(data_frame(b"partial"));
    h.receive(id, &bytes, false);
    drop(response);
    h.poll_session();
    let stream = h.conn.get(id);
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
    assert_eq!(
        h.handle.admitted_streams(),
        1,
        "the stream holds its slot until it closes"
    );
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.handle.admitted_streams(), 0);
}

#[test]
fn a_reader_that_stops_reading_cancels_its_stream() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    let mut bytes = headers_frame(OK);
    bytes.extend(data_frame(b"partial"));
    h.receive(id, &bytes, false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    let source = reader.owner.source().expect("the source is owned");
    source.producer().stop_reading(Some(HttpErrorCode::CANCEL));
    h.poll_session();
    let stream = h.conn.get(id);
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
}

#[test]
fn a_cancelled_stream_lets_a_draining_connection_close_at_once() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.handle.close_when_idle().unwrap();
    drop(response);
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::NO_ERROR.as_u64()),
        "the cancelled request left the connection without work"
    );
}

#[test]
fn a_peer_reset_fails_the_response_with_its_mapped_code() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_REJECTED),
            final_size: 0,
        },
    );
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert_eq!(h.handle.admitted_streams(), 1);
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.handle.admitted_streams(), 0);
}

#[test]
fn a_body_longer_than_its_content_length_resets_the_stream() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.receive(
        id,
        &headers_frame(&[(":status", "200"), ("content-length", "3")]),
        false,
    );
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    h.receive(id, &data_frame(b"hello"), false);
    let stream = h.conn.get(id);
    let message_error = Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
    assert_eq!(
        (stream.reset, stream.stop_sending),
        (message_error, message_error)
    );
    let error = reader.body_failure().expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::CONTENT_LENGTH_MISMATCH);
}

#[test]
fn a_body_shorter_than_its_content_length_fails_the_response() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    let head = headers_frame(&[(":status", "200"), ("content-length", "10")]);
    h.receive(id, &head, false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    let body = data_frame(b"hello");
    h.receive(id, &body, true);
    assert_reset_after_fin(&mut h, id, H3ErrorCode::MESSAGE_ERROR);
    let error = reader.body_failure().expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::CONTENT_LENGTH_MISMATCH);
    assert_eq!(h.closed(), None);
    assert_drained_until_closed(&mut h, id, head.len() + body.len());
}

#[test]
fn content_in_a_response_that_cannot_carry_it_resets_the_stream() {
    for (request, status) in [(head("/"), "200"), (get("/"), "204"), (get("/"), "304")] {
        let mut h = Harness::connected();
        let (id, response) = h.commit(request);
        let mut bytes = headers_frame(&[(":status", status), ("content-length", "5")]);
        bytes.extend(data_frame(b"hello"));
        h.receive(id, &bytes, false);
        let message_error = Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
        assert_eq!(h.conn.get(id).reset, message_error, "{status}");
        assert!(Reader::new(response).failed(), "{status}");
    }
}

#[test]
fn a_response_without_content_may_advertise_a_length() {
    for (request, status) in [(head("/"), "200"), (get("/"), "304"), (get("/"), "204")] {
        let mut h = Harness::connected();
        let (id, response) = h.commit(request);
        let length = if status == "204" { "0" } else { "5" };
        let mut bytes = headers_frame(&[(":status", status), ("content-length", length)]);
        bytes.extend(data_frame(b""));
        h.receive(id, &bytes, true);
        assert!(!Reader::new(response).failed(), "{status}");
        assert_eq!(h.conn.get(id).reset, None, "{status}");
        assert_eq!(h.closed(), None, "{status}");
    }
}

#[test]
fn interim_heads_over_the_field_section_limit_reset_the_stream() {
    // Each `:status: 103` head counts 42 bytes: 7 + 3, plus 32 for the field line.
    let settings = H3ClientSettings::builder()
        .max_field_section_size(100)
        .build()
        .unwrap();
    let mut h = Harness::connected_with(settings);
    let (id, response) = h.commit(get("/"));
    let interim = headers_frame(&[(":status", "103")]);
    h.receive(id, &[interim.clone(), interim.clone()].concat(), false);
    assert_eq!(h.conn.get(id).reset, None, "84 bytes fit");
    h.receive(id, &interim, false);
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::EXCESSIVE_LOAD.as_u64())
    );
    let mut reader = Reader::new(response);
    let failed = (0..3).any(|_| ready(reader.head()).is_err());
    assert!(failed, "the response fails");
}

#[test]
fn a_stream_closed_after_its_whole_response_returns_its_capacity() {
    // A local limit below the peer's credit, which each opened stream spends.
    let settings = H3ClientSettings::builder()
        .max_concurrent_requests(2)
        .build()
        .unwrap();
    let mut h = Harness::connected_with(settings);
    let available = h.handle.available_capacity();
    let (id, response) = h.commit(get("/"));
    assert_eq!(h.handle.available_capacity(), available - 1);
    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(h.handle.available_capacity(), available - 1);
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.handle.available_capacity(), available);
    assert!(h.handle.is_idle());
}

/// The session drops its slices of the bytes it read before consuming them, so that the transport
/// can free or reuse their memory as it consumes them: the stream's handle to what the peer sent
/// on the control stream, and then on a request stream, is the only one left at the consume that
/// takes the last of those bytes.
#[test]
fn the_session_keeps_no_slice_of_consumed_bytes() {
    let mut h = Harness::new();
    h.event(ConnEvent::Connected);
    let control = server_uni(0);
    let settings = Bytes::from(control_stream(&Settings::new()));
    let settings_len = settings.len() as u64;
    h.conn.receive_bytes(control, settings);
    h.ready_edge(control, StreamReady::Opened);
    assert_eq!(h.conn.get(control).consumed, settings_len);

    let (id, response) = h.commit(get("/"));
    h.pull(id);
    let head = Bytes::from(headers_frame(OK));
    let head_len = head.len() as u64;
    h.conn.receive_bytes(id, head);
    h.conn.get(id).peer_finished = true;
    h.ready_edge(id, StreamReady::Readable);
    assert_eq!(h.conn.get(id).consumed, head_len);
    assert_eq!(
        (
            h.conn.get(control).unique_at_consume.clone(),
            h.conn.get(id).unique_at_consume.clone()
        ),
        (vec![true], vec![true]),
        "whether the control and response bytes were free of other handles at each consume"
    );
    assert_eq!(Reader::new(response).status(), 200);
}

#[test]
fn a_request_over_the_peer_field_section_limit_is_refused() {
    let mut h = Harness::new();
    h.event(ConnEvent::Connected);
    let mut settings = Settings::new();
    settings
        .set(SettingId::MAX_FIELD_SECTION_SIZE, 200)
        .unwrap();
    h.receive(server_uni(0), &control_stream(&settings), false);

    let mut large = get("/");
    large.headers_mut().add("x-pad", "a".repeat(200));
    let mut submission = pin!(h.submit(large));
    h.poll_session();
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(error.code(), HttpErrorCode::HEADER_PARSE_ERROR);
    assert!(!submission.request_unprocessed());
    assert_eq!(h.requests_opened(), 0);
    assert_eq!(h.commit(get("/")).1.control.sequence_number(), Some(0));
}

#[test]
fn a_malformed_response_head_resets_its_stream() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.receive(
        id,
        &headers_frame(&[(":status", "200"), ("Server", "x")]),
        false,
    );
    let stream = h.conn.get(id);
    let message_error = Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
    assert_eq!(
        (stream.reset, stream.stop_sending),
        (message_error, message_error)
    );
    assert_eq!(h.closed(), None);
    assert!(ready(Reader::new(response).head()).is_err());
}

#[test]
fn data_before_the_final_head_closes_the_connection() {
    let mut h = Harness::connected();
    let (id, _response) = h.commit(get("/"));
    let mut bytes = headers_frame(&[(":status", "100")]);
    bytes.extend(data_frame(b"early"));
    h.receive(id, &bytes, false);
    assert_eq!(h.closed(), Some(H3ErrorCode::FRAME_UNEXPECTED.as_u64()));
}

#[test]
fn a_response_that_ends_before_its_final_head_fails() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    let interim = headers_frame(&[(":status", "100")]);
    h.receive(id, &interim, true);
    assert!(ready(Reader::new(response).head()).is_err());
    assert_eq!(h.closed(), None);
    assert_drained_until_closed(&mut h, id, interim.len());
}

/// Checks that the session consumed all `received` bytes of stream `id`, which ends a receive
/// half whose FIN arrived, and that the stream keeps its slot until its `Closed` edge.
fn assert_drained_until_closed(h: &mut Harness, id: StreamId, received: usize) {
    let stream = h.conn.get(id);
    assert_eq!(stream.readable.chain_length(), 0, "every byte is consumed");
    assert_eq!(stream.consumed, received as u64);
    assert_eq!(
        h.handle.admitted_streams(),
        1,
        "the stream keeps its slot until Closed"
    );
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.handle.admitted_streams(), 0, "Closed returns the slot");
    assert!(h.handle.is_idle());
}

/// Commits `request`, stages it, and delivers `bytes` with the FIN as its response. Returns the
/// stream and the response's reader.
fn respond_with_fin(h: &mut Harness, request: HttpMessage, bytes: &[u8]) -> (StreamId, Reader) {
    let (id, response) = h.commit(request);
    h.pull(id);
    assert!(h.conn.get(id).finished);
    h.receive(id, bytes, true);
    (id, Reader::new(response))
}

/// Checks that stream `id` was reset with `code`, and that its STOP_SENDING was refused because
/// the FIN had arrived.
fn assert_reset_after_fin(h: &mut Harness, id: StreamId, code: H3ErrorCode) {
    let stream = h.conn.get(id);
    assert_eq!(
        (stream.reset, stream.stop_sending),
        (Some(code.as_u64()), None)
    );
}

#[test]
fn a_malformed_head_before_more_frames_and_the_fin_is_consumed() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::connected();
        h.conn.data_edges = edges;
        let mut bytes = headers_frame(&[(":status", "200"), ("Server", "x")]);
        bytes.extend(data_frame(b"hello"));
        let (id, mut reader) = respond_with_fin(&mut h, get("/"), &bytes);
        assert_reset_after_fin(&mut h, id, H3ErrorCode::MESSAGE_ERROR);
        assert!(reader.failed());
        assert_drained_until_closed(&mut h, id, bytes.len());
    });
}

#[test]
fn a_body_over_its_content_length_before_the_fin_is_consumed() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::connected();
        h.conn.data_edges = edges;
        let mut bytes = headers_frame(&[(":status", "200"), ("content-length", "3")]);
        bytes.extend(data_frame(b"hello"));
        bytes.extend(data_frame(b"more"));
        let (id, mut reader) = respond_with_fin(&mut h, get("/"), &bytes);
        assert_reset_after_fin(&mut h, id, H3ErrorCode::MESSAGE_ERROR);
        assert!(reader.failed());
        assert_drained_until_closed(&mut h, id, bytes.len());
    });
}

#[test]
fn content_that_a_response_cannot_carry_before_the_fin_is_consumed() {
    for (request, status) in [(head("/"), "200"), (get("/"), "204"), (get("/"), "304")] {
        let mut h = Harness::connected();
        let mut bytes = headers_frame(&[(":status", status)]);
        bytes.extend(data_frame(b"hello"));
        let (id, mut reader) = respond_with_fin(&mut h, request, &bytes);
        assert_reset_after_fin(&mut h, id, H3ErrorCode::MESSAGE_ERROR);
        assert!(reader.failed(), "{status}");
        assert_drained_until_closed(&mut h, id, bytes.len());
    }
}

#[test]
fn interim_heads_over_the_limit_before_more_frames_and_the_fin_are_consumed() {
    let settings = H3ClientSettings::builder()
        .max_field_section_size(100)
        .build()
        .unwrap();
    let mut h = Harness::connected_with(settings);
    let interim = headers_frame(&[(":status", "103")]);
    let mut bytes = [interim.clone(), interim.clone(), interim].concat();
    bytes.extend(headers_frame(OK));
    bytes.extend(data_frame(b"hello"));
    let (id, _reader) = respond_with_fin(&mut h, get("/"), &bytes);
    assert_reset_after_fin(&mut h, id, H3ErrorCode::EXCESSIVE_LOAD);
    assert_drained_until_closed(&mut h, id, bytes.len());
}

#[test]
fn malformed_trailers_before_the_fin_are_consumed() {
    let mut h = Harness::connected();
    let mut bytes = headers_frame(OK);
    bytes.extend(data_frame(b"ab"));
    bytes.extend(headers_frame(&[("X-Checksum", "1")]));
    let (id, mut reader) = respond_with_fin(&mut h, get("/"), &bytes);
    assert_reset_after_fin(&mut h, id, H3ErrorCode::MESSAGE_ERROR);
    assert!(reader.failed());
    assert_drained_until_closed(&mut h, id, bytes.len());
}

/// A whole response: a head, a five-byte body and trailers.
fn whole_response() -> Vec<u8> {
    let mut bytes = headers_frame(OK);
    bytes.extend(data_frame(b"hello"));
    bytes.extend(headers_frame(&[("x-checksum", "1")]));
    bytes
}

#[test]
fn a_cancellation_in_the_turn_of_the_fin_consumes_the_response() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::connected();
        h.conn.data_edges = edges;
        let cancellation = CancellationSource::new();
        let (id, response) = h.commit_with(get("/"), cancellation.token());
        h.pull(id);
        cancellation.request_cancellation();
        let bytes = whole_response();
        h.receive(id, &bytes, true);
        h.poll_session();
        assert_reset_after_fin(&mut h, id, H3ErrorCode::REQUEST_CANCELLED);
        assert!(Reader::new(response).failed());
        assert_drained_until_closed(&mut h, id, bytes.len());
    });
}

#[test]
fn a_source_dropped_in_the_turn_of_the_fin_consumes_the_response() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::connected();
        h.conn.data_edges = edges;
        let (id, response) = h.commit(get("/"));
        h.pull(id);
        drop(response);
        let bytes = whole_response();
        h.receive(id, &bytes, true);
        h.poll_session();
        assert_reset_after_fin(&mut h, id, H3ErrorCode::REQUEST_CANCELLED);
        assert_drained_until_closed(&mut h, id, bytes.len());
    });
}

#[test]
fn a_source_dropped_with_trailers_unparsed_at_the_fin_consumes_the_response() {
    // A 16-byte window: the source takes 16 of the 40 body bytes, and the trailers stay unparsed.
    let transport = TransportConfig::builder()
        .max_streams_bidi(0)
        .max_stream_data_bidi_local(16)
        .build()
        .unwrap();
    let settings = H3ClientSettings::builder()
        .transport(transport)
        .build()
        .unwrap();
    let mut h = Harness::connected_with(settings);
    let mut bytes = headers_frame(OK);
    bytes.extend(data_frame(&[7; 40]));
    bytes.extend(headers_frame(&[("x-checksum", "1")]));
    let (id, mut reader) = respond_with_fin(&mut h, get("/"), &bytes);
    assert_eq!(reader.status(), 200);
    assert_eq!(h.conn.get(id).consumed, 7, "only the frame overhead");
    drop(reader);
    h.poll_session();
    assert_reset_after_fin(&mut h, id, H3ErrorCode::REQUEST_CANCELLED);
    assert_drained_until_closed(&mut h, id, bytes.len());
}

#[test]
fn a_whole_response_whose_reader_drops_it_unread_is_consumed() {
    let mut h = Harness::connected();
    let bytes = whole_response();
    let (id, reader) = respond_with_fin(&mut h, get("/"), &bytes);
    assert_eq!(h.conn.get(id).reset, None);
    drop(reader);
    h.poll_session();
    assert_eq!(h.conn.get(id).reset, None, "the response was whole");
    assert_drained_until_closed(&mut h, id, bytes.len());
}

// ---------------------------------------------------------------------------------------------
// Admission and the connection's end.

#[test]
fn reservations_and_requests_hold_capacity_until_they_end() {
    let settings = H3ClientSettings::builder()
        .max_concurrent_requests(2)
        .build()
        .unwrap();
    let mut h = Harness::connected_with(settings);
    assert!(h.handle.is_idle());
    let first = h.handle.reserve_request().unwrap();
    let second = h.handle.reserve_request().unwrap();
    assert_eq!(
        (h.handle.available_capacity(), h.handle.admitted_streams()),
        (0, 2)
    );
    let error = h
        .handle
        .reserve_request()
        .err()
        .expect("the slots are taken");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    drop(first);
    assert_eq!(h.handle.available_capacity(), 1);
    drop(second);
    assert!(h.handle.is_idle());

    let mut queued = h.submit(get("/"));
    assert_eq!(h.handle.available_capacity(), 1);
    assert!(poll(Pin::new(&mut queued)).is_pending());
    drop(queued);
    assert_eq!(
        h.handle.available_capacity(),
        2,
        "a dropped submission returns its slot"
    );
}

#[test]
fn close_when_idle_closes_with_no_error_once_the_last_response_ends() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    assert_eq!(h.handle.close_when_idle().ok(), Some(true));
    assert_eq!(h.handle.close_when_idle().ok(), Some(false));
    assert_eq!(h.handle.available_capacity(), 0);
    h.poll_session();
    assert_eq!(h.closed(), None, "a live request keeps the connection open");

    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::NO_ERROR.as_u64()),
        "the close does not wait for the stream's Closed edge"
    );
    assert_eq!(Reader::new(response).status(), 200);
    h.ready_edge(id, StreamReady::Closed);

    let mut closed = pin!(h.handle.closed());
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::NO_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Local,
    });
    assert!(h.handle.is_finished());
    assert!(
        poll(closed.as_mut()).is_pending(),
        "closed waits for Drained"
    );
    h.event(ConnEvent::Drained);
    assert!(ready(poll(closed.as_mut())).is_ok());
}

#[test]
fn a_peer_close_fails_live_responses_and_queued_requests_unprocessed() {
    let mut h = Harness::connected();
    h.conn.bi_limit = 1;
    let mut first = pin!(h.submit(get("/a")));
    let mut queued = pin!(h.submit(get("/b")));
    h.poll_session();
    let response = ready(poll(first.as_mut())).expect("the first request is committed");
    assert!(poll(queued.as_mut()).is_pending());

    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::INTERNAL_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Peer,
    });
    assert!(ready(poll(queued.as_mut())).is_err());
    assert!(queued.request_unprocessed());
    assert!(ready(Reader::new(response).head()).is_err());
    h.event(ConnEvent::Drained);
    assert!(ready(poll(pin!(h.handle.closed()))).is_err());
}

#[test]
fn dropping_the_session_resolves_every_future_and_producer() {
    let mut h = Harness::connected();
    h.conn.bi_limit = 1;
    let mut first = pin!(h.submit(get("/a")));
    let mut queued = pin!(h.submit(get("/b")));
    h.poll_session();
    let response = ready(poll(first.as_mut())).expect("the first request is committed");
    let mut closed = pin!(h.handle.closed());
    assert!(poll(closed.as_mut()).is_pending());

    drop(h.session.take());
    let errors = [
        ready(poll(closed.as_mut())).expect_err("closed fails"),
        ready(Reader::new(response).head())
            .err()
            .expect("the response fails"),
    ];
    for error in errors {
        assert_eq!(error.code(), HttpErrorCode::DROPPED);
        assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
    }
    assert!(ready(poll(queued.as_mut())).is_err());
    assert!(queued.request_unprocessed());
    assert!(h.handle.is_finished());
    assert!(h.handle.reserve_request().is_err());
}

#[test]
fn dropping_the_session_before_the_handshake_fails_the_connected_future() {
    let mut h = Harness::new();
    let mut connected = pin!(h.handle.connected());
    let mut queued = pin!(h.submit(get("/")));
    drop(h.session.take());
    let error = ready(poll(connected.as_mut())).expect_err("connected fails");
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    assert!(ready(poll(queued.as_mut())).is_err());
    assert!(queued.request_unprocessed());
}

#[test]
fn a_closing_connection_refuses_every_queued_request_and_closes_admission() {
    let mut h = Harness::connected();
    h.conn.shutdown = true;
    let mut first = pin!(h.submit(get("/a")));
    let mut second = pin!(h.submit(get("/b")));
    h.poll_session();
    for submission in [first.as_mut(), second.as_mut()] {
        let error = ready(poll(submission)).err().expect("the request fails");
        assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
        assert_eq!(failure_of(&error).kind(), H3FailureKind::Closed);
    }
    assert!(first.request_unprocessed() && second.request_unprocessed());
    assert_eq!(h.handle.available_capacity(), 0);
}

#[test]
fn close_when_idle_before_the_handshake_closes_at_once() {
    let mut h = Harness::new();
    let mut connected = pin!(h.handle.connected());
    assert_eq!(h.handle.close_when_idle().ok(), Some(true));
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::NO_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Local,
    });
    let error = ready(poll(connected.as_mut())).expect_err("connected fails");
    assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
    h.event(ConnEvent::Drained);
    assert!(ready(poll(pin!(h.handle.closed()))).is_ok());
}

#[test]
fn an_idle_timeout_ends_only_an_idle_connection_cleanly() {
    for busy in [false, true] {
        let mut h = Harness::connected();
        let _response = busy.then(|| h.commit(get("/")));
        h.event(ConnEvent::Closed {
            reason: CloseReason::Silent,
            initiator: Initiator::IdleTimeout,
        });
        h.event(ConnEvent::Drained);
        let closed = ready(poll(pin!(h.handle.closed())));
        assert_eq!(closed.is_err(), busy, "busy: {busy}");
    }
}

#[test]
fn an_idle_timeout_before_the_handshake_fails_the_closed_future() {
    let mut h = Harness::new();
    h.event(ConnEvent::Closed {
        reason: CloseReason::Silent,
        initiator: Initiator::IdleTimeout,
    });
    h.event(ConnEvent::Drained);
    let error = ready(poll(pin!(h.handle.connected()))).expect_err("connected fails");
    assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
    assert!(ready(poll(pin!(h.handle.closed()))).is_err());
}

/// A byte-event callback whose cancellation panics.
struct PanicOnCancel;

impl HttpByteEventCallback for PanicOnCancel {
    fn on_byte_event(&self, _event: HttpByteEvent) {}

    fn on_byte_event_cancelled(&self, _event: HttpByteEvent, _error: HttpError) {
        panic!("the byte-event callback panics");
    }
}

#[test]
fn a_panicking_callback_while_refusing_still_resolves_every_queued_request() {
    let mut h = Harness::connected();
    h.conn.bi_limit = 0;
    let callback = Rc::new(PanicOnCancel);
    let mut head = HttpHeaderEvent::new(get("/a"), true).unwrap();
    head.byte_event_registrations_mut()
        .push(HttpByteEventRegistration::new(
            None,
            ByteEventType::TransportWrite.bit(),
            &callback,
        ));
    let mut first = pin!(h.submit_head(head, CancellationToken::never()));
    let mut second = pin!(h.submit(get("/b")));
    h.poll_session();
    let handle = h.handle.clone();
    assert!(panic::catch_unwind(AssertUnwindSafe(|| handle.close_when_idle())).is_err());
    assert!(ready(poll(first.as_mut())).is_err());
    assert!(ready(poll(second.as_mut())).is_err());
}

#[test]
fn a_panicking_head_callback_at_commit_still_resolves_the_submission() {
    let mut h = Harness::connected();
    let mut head = HttpHeaderEvent::new(get("/"), true).unwrap();
    head.set_egress_headers_callback(|_| panic!("the head callback panics"));
    let mut submission = pin!(h.submit_head(head, CancellationToken::never()));
    assert!(panic::catch_unwind(AssertUnwindSafe(|| h.poll_session())).is_err());
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
    assert_eq!(h.handle.admitted_streams(), 0, "the slot is returned");
    // The driver drops a session whose callback panicked.
    drop(h.session.take());
    assert!(h.handle.is_finished());
    assert_eq!(h.handle.admitted_streams(), 0);
}

/// A waker that panics when it wakes.
struct PanicsOnWake;

impl Wake for PanicsOnWake {
    fn wake(self: Arc<Self>) {
        panic!("the waker panics");
    }
}

/// An observer whose `capacity_available` panics.
struct PanicsOnCapacity;

impl OwnedUpstreamObserver for PanicsOnCapacity {
    fn capacity_available(&self) {
        panic!("the observer panics");
    }
}

/// An observer whose `released_submission_retired` panics.
struct PanicsOnRetire;

impl OwnedUpstreamObserver for PanicsOnRetire {
    fn released_submission_retired(
        &self,
        _stream: HttpStreamId,
        _retirement: OwnedSubmissionRetirement,
    ) {
        panic!("the observer panics");
    }
}

/// The environment variable that runs one case of the destructor panic test in a child process.
const DESTRUCTOR_PANIC_CASE: &str = "ROXYGEN_H3_DESTRUCTOR_PANIC_CASE";

/// Runs one case of the destructor panic test. In `waker` and `observer`, a head callback panics
/// at commit, and while it unwinds, the dropped submission wakes a submitter whose waker panics,
/// or returns its reservation to an observer that panics. In `retired`, the owner of a submission
/// whose slot was released before delivery panics, and while it unwinds, the dropped submission
/// notifies an observer that panics.
fn unwind_past_a_panicking(case: &str) {
    let mut h = Harness::connected();
    if case == "retired" {
        h.handle
            .set_observer(Rc::new(PanicsOnRetire))
            .expect("the observer installs");
        let submission = h.submit(get("/"));
        h.poll_session();
        h.pull(client_bidi(0));
        h.receive(client_bidi(0), &headers_frame(OK), true);
        h.ready_edge(client_bidi(0), StreamReady::Closed);
        let owner = AssertUnwindSafe(move || {
            let _owned = submission;
            panic!("the submission's owner panics");
        });
        assert!(panic::catch_unwind(owner).is_err());
        assert_eq!(h.handle.admitted_streams(), 0);
        return;
    }
    let mut head = HttpHeaderEvent::new(get("/"), true).unwrap();
    head.set_egress_headers_callback(|_| panic!("the head callback panics"));
    let mut submission = pin!(h.submit_head(head, CancellationToken::never()));
    match case {
        "waker" => {
            let waker = Waker::from(Arc::new(PanicsOnWake));
            let mut cx = Context::from_waker(&waker);
            assert!(submission.as_mut().poll(&mut cx).is_pending());
        }
        "observer" => h
            .handle
            .set_observer(Rc::new(PanicsOnCapacity))
            .expect("the observer installs"),
        _ => panic!("an unknown case: {case}"),
    }
    assert!(panic::catch_unwind(AssertUnwindSafe(|| h.poll_session())).is_err());
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
    assert_eq!(h.handle.admitted_streams(), 0, "the slot is returned");
}

/// A panic in a destructor while the thread unwinds aborts the process, so each case runs in a
/// child test process.
#[test]
fn destructor_callbacks_that_panic_while_the_thread_unwinds_do_not_abort() {
    if let Ok(case) = std::env::var(DESTRUCTOR_PANIC_CASE) {
        return unwind_past_a_panicking(&case);
    }
    let (_, module) = module_path!()
        .split_once("::")
        .expect("a crate-qualified module path");
    let test =
        format!("{module}::destructor_callbacks_that_panic_while_the_thread_unwinds_do_not_abort");
    let asan = std::env::var("ASAN_OPTIONS").map_or_else(|_| String::new(), |asan| asan + ":");
    for case in ["waker", "observer", "retired"] {
        let child = Command::new(std::env::current_exe().expect("the test binary's path"))
            .args([test.as_str(), "--exact", "--test-threads=1"])
            .env(DESTRUCTOR_PANIC_CASE, case)
            .env("ASAN_OPTIONS", format!("{asan}detect_leaks=0"))
            .stdin(Stdio::null())
            .output()
            .expect("the child test process runs");
        let stdout = String::from_utf8_lossy(&child.stdout);
        assert!(
            child.status.success() && stdout.contains("1 passed"),
            "{case}: {}\nstdout:\n{stdout}\nstderr:\n{}",
            child.status,
            String::from_utf8_lossy(&child.stderr)
        );
    }
}

thread_local! {
    static ON_WAKER_DROP: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

/// A waker whose drop runs the hook in `ON_WAKER_DROP`.
struct HookOnDrop;

#[expect(
    clippy::manual_noop_waker,
    reason = "the waker exists for its drop, which runs the hook"
)]
impl Wake for HookOnDrop {
    fn wake(self: Arc<Self>) {}
}

impl Drop for HookOnDrop {
    fn drop(&mut self) {
        if let Some(hook) = ON_WAKER_DROP.with(|slot| slot.borrow_mut().take()) {
            hook();
        }
    }
}

/// Polls `future` with a waker that runs `hook` when it is dropped, then with a counting waker,
/// which drops the first. Returns the second poll and the wakes of the counting waker.
fn replace_waker<F: Future>(
    mut future: Pin<&mut F>,
    hook: impl FnOnce() + 'static,
) -> (Poll<F::Output>, usize) {
    ON_WAKER_DROP.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    let first = Waker::from(Arc::new(HookOnDrop));
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(&first))
            .is_pending()
    );
    drop(first);
    let counter = Arc::new(CountWake::default());
    let second = Waker::from(Arc::clone(&counter));
    let poll = future.poll(&mut Context::from_waker(&second));
    (poll, counter.count())
}

#[test]
fn a_submission_waker_whose_drop_refuses_the_request_is_replaced_safely() {
    let mut h = Harness::connected();
    h.conn.bi_limit = 0;
    let mut submission = pin!(h.submit(get("/")));
    h.poll_session();
    let handle = h.handle.clone();
    let (second, wakes) = replace_waker(submission.as_mut(), move || {
        let _ = handle.close_when_idle();
    });
    assert!(second.is_pending());
    assert_eq!(wakes, 1, "the refusal wakes the new waker");
    assert!(ready(poll(submission.as_mut())).is_err());
}

#[test]
fn an_outcome_waker_whose_drop_drops_the_session_is_replaced_safely() {
    let mut h = Harness::connected();
    let session = h.session.take();
    let mut closed = pin!(h.handle.closed());
    let (second, wakes) = replace_waker(closed.as_mut(), move || drop(session));
    assert!(second.is_pending());
    assert_eq!(wakes, 1, "the outcome wakes the new waker");
    let error = ready(poll(closed.as_mut())).expect_err("closed fails");
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
}

#[test]
fn an_outcome_waker_that_panics_leaves_the_later_waiters_woken() {
    let mut h = Harness::new();
    let panics = Waker::from(Arc::new(PanicsOnWake));
    let counter = Arc::new(CountWake::default());
    let counts = Waker::from(Arc::clone(&counter));
    // A waiter registers when its future is created, so each outcome wakes the panicking waker
    // first.
    let mut futures: Vec<Pin<Box<dyn Future<Output = Result<(), HttpError>>>>> = vec![
        Box::pin(h.handle.connected()),
        Box::pin(h.handle.connected()),
        Box::pin(h.handle.closed()),
        Box::pin(h.handle.closed()),
    ];
    for (index, future) in futures.iter_mut().enumerate() {
        let waker = if index % 2 == 0 { &panics } else { &counts };
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(waker))
                .is_pending()
        );
    }
    let session = h.session.take();
    assert!(
        panic::catch_unwind(AssertUnwindSafe(|| drop(session))).is_err(),
        "the first waker's panic propagates"
    );
    assert_eq!(counter.count(), 2, "each later waiter is woken");
    for future in &mut futures {
        let outcome = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        let error = ready(outcome).expect_err("the outcome is a failure");
        assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
    }
}

// ---------------------------------------------------------------------------------------------
// Uploads.

#[test]
fn a_request_body_goes_out_as_data_frames_then_a_fin() {
    let mut h = Harness::connected();
    let (id, _response, producer) = h.commit_upload(post("/upload"));
    producer.body(bytes(b"hello"), 0, false);
    h.pull(id);
    assert!(!h.conn.get(id).finished, "the body has not ended");
    producer.body(bytes(b" world"), 0, true);
    h.pull(id);
    let frames = h.sent_frames(id);
    let [Frame::Headers(_), Frame::Data(first), Frame::Data(second)] = frames.as_slice() else {
        panic!("HEADERS then two DATA frames: {frames:?}");
    };
    assert_eq!((&first[..], &second[..]), (&b"hello"[..], &b" world"[..]));
    assert!(h.conn.get(id).finished);
    let head = h.request_head(id);
    assert_eq!(head.message.request_method(), Some("POST"));
}

#[test]
fn the_call_that_stages_the_head_of_a_pending_upload_returns_pending() {
    let mut h = Harness::connected();
    let (id, _response, producer) = h.commit_upload(post("/upload"));
    h.conn.take_stream_wakes();
    // The call that stages the head returns Pending: the waiting body read registered the waker.
    assert_eq!(h.pull(id), 0, "Ready calls before Pending");
    let frames = h.sent_frames(id);
    assert!(
        matches!(frames.as_slice(), [Frame::Headers(_)]),
        "{frames:?}"
    );
    let wakes = h.conn.take_stream_wakes();
    assert!(
        wakes.is_empty(),
        "the stream waits for the body without a wake: {wakes:?}"
    );

    producer.body(bytes(b"hello"), 0, true);
    assert_eq!(h.conn.take_stream_wakes(), vec![id]);
    h.pull(id);
    assert_eq!(sent_data(&mut h, id), b"hello");
    assert!(h.conn.get(id).finished);
}

#[test]
fn an_upload_goes_out_within_the_stream_allowance() {
    let mut h = Harness::connected();
    let (id, _response, producer) = h.commit_upload(post("/upload"));
    let body: Vec<u8> = (0..100).collect();
    producer.body(bytes(&body), 0, true);
    h.pull_within(id, 16);
    let data: Vec<u8> = h
        .sent_frames(id)
        .into_iter()
        .filter_map(|frame| match frame {
            Frame::Data(data) => Some(data.to_vec()),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(data, body);
    assert!(h.conn.get(id).finished);
}

#[test]
fn request_trailers_follow_the_body_and_end_the_request() {
    let mut h = Harness::connected();
    let (id, _response, producer) = h.commit_upload(post("/upload"));
    producer.body(bytes(b"ab"), 0, false);
    let mut trailers = HttpHeaders::new();
    trailers.add("x-checksum", "1");
    assert!(producer.trailers(trailers));
    assert!(producer.eom());
    h.pull(id);
    let frames = h.sent_frames(id);
    let [Frame::Headers(_), Frame::Data(data), Frame::Headers(block)] = frames.as_slice() else {
        panic!("HEADERS, DATA and the trailers: {frames:?}");
    };
    assert_eq!(&data[..], b"ab");
    let trailers =
        fields::decode_trailers(&mut roxygen_qpack::Decoder::new(), 0, block, u64::MAX).unwrap();
    assert_eq!(trailers.get_single_or_empty("x-checksum"), b"1");
    assert!(h.conn.get(id).finished);
}

#[test]
fn a_failed_upload_resets_its_stream_and_fails_its_response() {
    let mut h = Harness::connected();
    let (id, response, producer) = h.commit_upload(post("/upload"));
    producer.body(bytes(b"part"), 0, false);
    h.pull(id);
    producer.abort(HttpErrorCode::READ_TIMEOUT, b"the upload stalled");
    h.pull(id);
    h.poll_session();
    let stream = h.conn.get(id);
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
}

#[test]
fn an_upload_that_fails_after_the_whole_response_consumes_the_stream() {
    let mut h = Harness::connected();
    let (id, response, producer) = h.commit_upload(post("/upload"));
    producer.body(bytes(b"part"), 0, false);
    h.pull(id);
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"done"));
    h.receive(id, &wire, true);
    producer.abort(HttpErrorCode::READ_TIMEOUT, b"the upload stalled");
    h.pull(id);
    h.poll_session();
    assert_reset_after_fin(&mut h, id, H3ErrorCode::REQUEST_CANCELLED);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"done".to_vec(), true));
    assert_drained_until_closed(&mut h, id, wire.len());
}

#[test]
fn an_early_whole_response_with_stop_sending_no_error_stops_only_the_upload() {
    let mut h = Harness::connected();
    let (id, response, producer) = h.commit_upload(post("/upload"));
    producer.body(bytes(b"part"), 0, false);
    h.pull(id);
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"done"));
    h.receive(id, &wire, true);
    h.conn.get(id).peer_stopped = Some(H3ErrorCode::NO_ERROR.as_u64());
    h.ready_edge(
        id,
        StreamReady::Stopped {
            code: app(H3ErrorCode::NO_ERROR),
        },
    );
    assert!(!producer.is_live(), "the upload's source is cleared");
    let sent = h.conn.get(id).sent.len();
    h.pull(id);
    assert_eq!(h.conn.get(id).sent.len(), sent, "the upload stopped");
    assert_eq!(h.conn.get(id).reset, None);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"done".to_vec(), true));
    assert_eq!(h.closed(), None);
}

// ---------------------------------------------------------------------------------------------
// Capacity against the peer's stream credit.

#[test]
fn capacity_is_the_lower_of_the_local_limit_and_the_peers_stream_credit() {
    let settings = H3ClientSettings::builder()
        .max_concurrent_requests(10)
        .build()
        .unwrap();
    let mut h = Harness::with(settings);
    h.conn.bi_limit = 3;
    assert_eq!(
        h.handle.available_capacity(),
        10,
        "the peer's credit is unknown before the handshake"
    );
    h.event(ConnEvent::Connected);
    assert_eq!(h.handle.available_capacity(), 3);
    let _request = h.commit(get("/"));
    let reservation = h.handle.reserve_request().unwrap();
    // Local 10 - 1 active, peer 3 - 1 opened, less the reservation.
    assert_eq!(h.handle.available_capacity(), 1);
    h.conn.bi_limit = 8;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    // Local 9, peer 8 - 1, less the reservation.
    assert_eq!(h.handle.available_capacity(), 6);
    drop(reservation);
    assert_eq!(h.handle.available_capacity(), 7);
}

#[test]
fn a_connection_out_of_stream_credit_probes_the_peers_limit_once() {
    let mut h = Harness::new();
    h.conn.bi_limit = 1;
    h.event(ConnEvent::Connected);
    let _request = h.commit(get("/"));
    assert_eq!(h.handle.available_capacity(), 0);
    assert_eq!(
        h.conn.open_refusals, 1,
        "a refused open makes the transport report the peer's next raise"
    );
    h.poll_session();
    h.receive(server_uni(3), b"", false);
    assert_eq!(h.conn.open_refusals, 1);
    h.conn.bi_limit = 2;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    assert_eq!(h.handle.available_capacity(), 1);
}

#[test]
fn every_reservation_within_the_capacity_commits() {
    let mut h = Harness::new();
    h.conn.bi_limit = 2;
    h.event(ConnEvent::Connected);
    let mut first = pin!(h.submit(get("/a")));
    let mut second = pin!(h.submit(get("/b")));
    assert!(
        h.handle.reserve_request().is_err(),
        "the peer's credit is spent"
    );
    h.poll_session();
    assert!(ready(poll(first.as_mut())).is_ok());
    assert!(ready(poll(second.as_mut())).is_ok());
}

// ---------------------------------------------------------------------------------------------
// GOAWAY and requests the peer did not process.

#[test]
fn a_goaway_lets_earlier_requests_finish_and_fails_later_ones_unprocessed() {
    let mut h = Harness::connected();
    let (first, first_response) = h.commit(get("/a"));
    let (second, second_response) = h.commit(get("/b"));
    h.pull(first);
    h.pull(second);
    h.conn.bi_limit = 2;
    let mut queued = pin!(h.submit(get("/c")));
    h.poll_session();
    // The peer processes stream 0 and not stream 4.
    h.receive(server_uni(0), &encoded(Frame::Goaway(4)), false);
    assert_eq!(h.handle.available_capacity(), 0);

    let refused = second_response.control.clone();
    let error = ready(Reader::new(second_response).head())
        .err()
        .expect("the excluded request fails");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    let failure = failure_of(&error);
    assert_eq!(
        (failure.kind(), failure.scope(), failure.initiator()),
        (
            H3FailureKind::Goaway,
            H3FailureScope::Stream,
            Initiator::Peer
        )
    );
    assert!(refused.request_unprocessed());
    assert_eq!(
        h.conn.get(second).stop_sending,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    let error = ready(poll(queued.as_mut()))
        .err()
        .expect("the queued request fails");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    assert!(queued.request_unprocessed());

    assert_eq!(h.closed(), None, "the earlier request is in flight");
    h.receive(first, &headers_frame(OK), true);
    assert_eq!(Reader::new(first_response).status(), 200);
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::NO_ERROR.as_u64()),
        "the connection closes once its requests end"
    );
}

#[test]
fn a_stream_that_a_goaway_excludes_after_its_fin_is_consumed() {
    // A 16-byte window keeps the excluded response open with most of its body unparsed.
    let transport = TransportConfig::builder()
        .max_streams_bidi(0)
        .max_stream_data_bidi_local(16)
        .build()
        .unwrap();
    let settings = H3ClientSettings::builder()
        .transport(transport)
        .build()
        .unwrap();
    let mut h = Harness::connected_with(settings);
    let (first, _first_response) = h.commit(get("/a"));
    h.pull(first);
    let mut bytes = headers_frame(OK);
    bytes.extend(data_frame(&[7; 40]));
    let (second, mut reader) = respond_with_fin(&mut h, get("/b"), &bytes);
    assert_eq!(reader.status(), 200);
    h.receive(
        server_uni(0),
        &encoded(Frame::Goaway(second.into_inner())),
        false,
    );
    assert_reset_after_fin(&mut h, second, H3ErrorCode::REQUEST_CANCELLED);
    let error = reader.body_failure().expect("the excluded response fails");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    let stream = h.conn.get(second);
    assert_eq!(stream.readable.chain_length(), 0, "every byte is consumed");
    assert_eq!(stream.consumed, bytes.len() as u64);
    assert_eq!(h.handle.admitted_streams(), 2);
    h.ready_edge(second, StreamReady::Closed);
    assert_eq!(h.handle.admitted_streams(), 1, "Closed returns the slot");
    assert_eq!(h.closed(), None, "the earlier request is in flight");
}

#[test]
fn stop_sending_request_rejected_before_any_head_fails_the_request_unprocessed() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    let control = response.control.clone();
    h.ready_edge(
        id,
        StreamReady::Stopped {
            code: app(H3ErrorCode::REQUEST_REJECTED),
        },
    );
    assert!(control.request_unprocessed());
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the request fails");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    assert_eq!(
        h.conn.get(id).stop_sending,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
}

#[test]
fn a_peer_rejection_leaves_a_request_unprocessed_only_before_any_head() {
    for interim in [false, true] {
        let mut h = Harness::connected();
        let (id, response) = h.commit(get("/"));
        if interim {
            h.receive(id, &headers_frame(&[(":status", "103")]), false);
        }
        h.ready_edge(
            id,
            StreamReady::Reset {
                code: app(H3ErrorCode::REQUEST_REJECTED),
                final_size: 0,
            },
        );
        assert_eq!(
            response.control.request_unprocessed(),
            !interim,
            "interim: {interim}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Extended CONNECT and tunnels.

/// SETTINGS_ENABLE_CONNECT_PROTOCOL and SETTINGS_H3_DATAGRAM may only be 0 or 1, whether or not
/// the connection uses either. A larger value closes a bare connection, and it also fails a
/// held tunnel unprocessed rather than leaving the tunnel pending.
#[test]
fn a_peer_setting_above_one_is_a_settings_error() {
    for id in [SettingId::ENABLE_CONNECT_PROTOCOL, SettingId::H3_DATAGRAM] {
        for value in [0, 1] {
            let mut h = Harness::new();
            h.event(ConnEvent::Connected);
            let mut settings = Settings::new();
            settings.set(id, value).unwrap();
            h.receive(server_uni(0), &control_stream(&settings), false);
            assert_eq!(h.closed(), None, "{id:?} = {value}");
        }

        let mut h = Harness::new();
        h.event(ConnEvent::Connected);
        let mut settings = Settings::new();
        settings.set(id, 2).unwrap();
        h.receive(server_uni(0), &control_stream(&settings), false);
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::SETTINGS_ERROR.as_u64()),
            "{id:?} = 2 on a bare connection"
        );
        assert_eq!(h.requests_opened(), 0, "{id:?}");

        let mut h = Harness::new();
        let mut tunnel = pin!(h.submit(extended_connect()));
        h.event(ConnEvent::Connected);
        assert!(poll(tunnel.as_mut()).is_pending(), "{id:?}");
        let mut settings = offering_settings();
        settings.set(id, 2).unwrap();
        h.receive(server_uni(0), &control_stream(&settings), false);
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::SETTINGS_ERROR.as_u64()),
            "{id:?} = 2"
        );
        assert_eq!(h.requests_opened(), 0, "{id:?}");
        let error = ready(poll(tunnel.as_mut()))
            .err()
            .expect("the held tunnel fails");
        assert_eq!(error.code(), HttpErrorCode::PROTOCOL_ERROR, "{id:?}");
        assert!(tunnel.request_unprocessed(), "{id:?}");
    }
}

/// The session holds an Extended CONNECT at the front of the queue until the peer's SETTINGS
/// arrive whole. A request submitted before it commits at the handshake, and one submitted
/// after it waits too, so the three keep their submission order and sequence numbers.
#[test]
fn an_extended_connect_waits_for_the_peer_settings_and_holds_what_follows_it() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::new();
        h.conn.data_edges = edges;
        let mut first = pin!(h.submit(get("/a")));
        let mut tunnel = pin!(h.submit(extended_connect()));
        let mut last = pin!(h.submit(get("/b")));
        h.event(ConnEvent::Connected);
        let first = ready(poll(first.as_mut())).expect("the earlier request is committed");
        assert_eq!(first.control.sequence_number(), Some(0));
        assert!(poll(tunnel.as_mut()).is_pending(), "the tunnel waits");
        assert!(
            poll(last.as_mut()).is_pending(),
            "the later request waits too"
        );
        assert_eq!(h.requests_opened(), 1);
        h.poll_session();
        assert_eq!(
            h.requests_opened(),
            1,
            "a session poll does not send it early"
        );

        let control = control_stream(&offering_settings());
        let (part, rest) = control.split_at(control.len() - 1);
        h.receive(server_uni(0), part, false);
        assert_eq!(h.requests_opened(), 1, "the SETTINGS frame is not whole");
        h.receive(server_uni(0), rest, false);

        let tunnel = ready(poll(tunnel.as_mut())).expect("the tunnel is committed");
        let last = ready(poll(last.as_mut())).expect("the later request is committed");
        assert_eq!(h.requests_opened(), 3);
        assert_eq!(tunnel.control.sequence_number(), Some(1));
        assert_eq!(last.control.sequence_number(), Some(2));
        assert_eq!(h.closed(), None);
        let id = client_bidi(1);
        h.pull(id);
        let head = h.extended_request_head(id);
        assert!(head.connect);
        assert_eq!(head.message.upgrade_protocol(), Some(&b"websocket"[..]));
        assert!(head.message.is_secure());
        assert_eq!(head.message.request_url(), Some(&b"/chat"[..]));
        assert_eq!(
            head.message
                .headers()
                .get_single_or_empty(HttpHeaderCode::Host),
            b"example.com"
        );
    });
}

/// SETTINGS that do not offer Extended CONNECT, with the setting absent or 0, refuse a held
/// tunnel unprocessed and let the request behind it commit on the first stream. A tunnel
/// submitted once the SETTINGS are in fails the same way, without a stream.
#[test]
fn an_extended_connect_the_peer_did_not_offer_is_refused_unprocessed() {
    for settings in [Settings::new(), {
        let mut settings = Settings::new();
        settings.set(SettingId::ENABLE_CONNECT_PROTOCOL, 0).unwrap();
        settings
    }] {
        let mut h = Harness::new();
        let mut tunnel = pin!(h.submit(extended_connect()));
        let mut last = pin!(h.submit(get("/b")));
        h.event(ConnEvent::Connected);
        assert_eq!(h.requests_opened(), 0);
        h.receive(server_uni(0), &control_stream(&settings), false);

        let error = ready(poll(tunnel.as_mut()))
            .err()
            .expect("the tunnel is refused");
        assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
        let failure = failure_of(&error);
        assert_eq!(
            (
                failure.kind(),
                failure.scope(),
                failure.initiator(),
                failure.code()
            ),
            (
                H3FailureKind::ExtendedConnectNotOffered,
                H3FailureScope::Stream,
                Initiator::Local,
                None
            )
        );
        assert!(tunnel.request_unprocessed());
        assert_eq!(tunnel.sequence_number(), Some(0));
        let last = ready(poll(last.as_mut())).expect("the later request is committed");
        assert_eq!(last.control.sequence_number(), Some(0));
        assert_eq!(
            h.requests_opened(),
            1,
            "only the ordinary request opened a stream"
        );
        assert_eq!(
            h.handle.admitted_streams(),
            1,
            "the tunnel's slot came back"
        );
        assert_eq!(h.closed(), None);

        let mut late = pin!(h.submit(extended_connect()));
        h.poll_session();
        let error = ready(poll(late.as_mut()))
            .err()
            .expect("a later tunnel is refused too");
        assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
        assert_eq!(
            failure_of(&error).kind(),
            H3FailureKind::ExtendedConnectNotOffered
        );
        assert!(late.request_unprocessed());
        assert_eq!(late.sequence_number(), Some(1));
        assert_eq!(h.requests_opened(), 1);
    }
}

/// Only `:protocol` waits for the peer's offer: a plain CONNECT commits at the handshake, and a
/// head that HTTP/3 cannot carry fails at once, so neither holds the request behind it.
#[test]
fn a_plain_connect_and_a_head_http3_cannot_carry_do_not_wait_for_settings() {
    let mut h = Harness::new();
    let mut plain = pin!(h.submit(plain_connect()));
    h.event(ConnEvent::Connected);
    assert!(
        ready(poll(plain.as_mut())).is_ok(),
        "the plain CONNECT commits"
    );
    assert_eq!(h.requests_opened(), 1);

    let mut h = Harness::new();
    let mut malformed = extended_connect();
    malformed.set_upgrade_protocol(b"web socket");
    let mut malformed = pin!(h.submit(malformed));
    let mut last = pin!(h.submit(get("/b")));
    h.event(ConnEvent::Connected);
    let error = ready(poll(malformed.as_mut()))
        .err()
        .expect("the malformed head fails");
    assert_eq!(error.code(), HttpErrorCode::HEADER_PARSE_ERROR);
    assert!(!malformed.request_unprocessed());
    assert!(
        ready(poll(last.as_mut())).is_ok(),
        "the later request commits"
    );
    assert_eq!(h.requests_opened(), 1);
}

/// The SETTINGS that offer a held tunnel also bring the peer's field section limit, and a head
/// over that limit fails as any other request's does, on the encoding that
/// happens once that limit is in.
#[test]
fn a_held_extended_connect_over_the_peer_field_section_limit_is_refused() {
    let mut h = Harness::new();
    let mut large = extended_connect();
    large.headers_mut().add("x-pad", "a".repeat(200));
    let mut tunnel = pin!(h.submit(large));
    let mut last = pin!(h.submit(get("/b")));
    h.event(ConnEvent::Connected);
    assert_eq!(h.requests_opened(), 0);
    let mut settings = offering_settings();
    settings
        .set(SettingId::MAX_FIELD_SECTION_SIZE, 200)
        .unwrap();
    h.receive(server_uni(0), &control_stream(&settings), false);
    let error = ready(poll(tunnel.as_mut()))
        .err()
        .expect("the tunnel fails");
    assert_eq!(error.code(), HttpErrorCode::HEADER_PARSE_ERROR);
    assert!(!tunnel.request_unprocessed());
    assert!(
        ready(poll(last.as_mut())).is_ok(),
        "the later request commits"
    );
    assert_eq!(h.requests_opened(), 1);
}

/// A caller with a deadline cancels a held tunnel, which lets the request behind it commit
/// while the peer's SETTINGS still have not arrived.
#[test]
fn cancelling_a_held_extended_connect_lets_the_request_behind_it_commit() {
    let mut h = Harness::new();
    let cancellation = CancellationSource::new();
    let head = HttpHeaderEvent::new(extended_connect(), true).unwrap();
    let mut tunnel = pin!(h.submit_head(head, cancellation.token()));
    let mut last = pin!(h.submit(get("/b")));
    h.event(ConnEvent::Connected);
    assert_eq!(h.requests_opened(), 0);
    cancellation.request_cancellation();
    h.poll_session();
    let error = ready(poll(tunnel.as_mut()))
        .err()
        .expect("the tunnel is cancelled");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    assert!(!tunnel.request_unprocessed());
    assert!(
        ready(poll(last.as_mut())).is_ok(),
        "the later request commits"
    );
    assert_eq!(h.requests_opened(), 1);
}

/// SETTINGS that arrive before the handshake event, or while the peer's stream limit blocks the
/// queue, take effect when the queue can run. A GOAWAY in the same control-stream read still
/// closes admission first.
#[test]
fn settings_take_effect_when_stream_credit_rises_and_a_goaway_wins() {
    let mut h = Harness::new();
    let mut tunnel = pin!(h.submit(extended_connect()));
    h.receive(server_uni(0), &control_stream(&offering_settings()), false);
    assert_eq!(h.requests_opened(), 0, "the handshake has not completed");
    h.event(ConnEvent::Connected);
    assert!(ready(poll(tunnel.as_mut())).is_ok(), "the tunnel commits");
    assert_eq!(h.requests_opened(), 1);

    let mut h = Harness::new();
    h.conn.bi_limit = 0;
    let mut tunnel = pin!(h.submit(extended_connect()));
    h.event(ConnEvent::Connected);
    h.receive(server_uni(0), &control_stream(&offering_settings()), false);
    assert!(
        poll(tunnel.as_mut()).is_pending(),
        "the stream limit still blocks it"
    );
    h.poll_session();
    h.receive(server_uni(3), b"", false);
    assert_eq!(
        h.conn.open_refusals, 1,
        "the session does not retry the refused open before the limit rises"
    );
    h.conn.bi_limit = 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    assert!(ready(poll(tunnel.as_mut())).is_ok(), "the tunnel commits");
    assert_eq!(h.requests_opened(), 1);

    let mut h = Harness::new();
    let mut tunnel = pin!(h.submit(extended_connect()));
    let mut last = pin!(h.submit(get("/b")));
    h.event(ConnEvent::Connected);
    let mut control = control_stream(&offering_settings());
    control.extend(encoded(Frame::Goaway(0)));
    h.receive(server_uni(0), &control, false);
    for submission in [&mut tunnel, &mut last] {
        let error = ready(poll(submission.as_mut()))
            .err()
            .expect("admission closed before the queue ran");
        assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
        assert_eq!(failure_of(&error).kind(), H3FailureKind::Goaway);
    }
    assert!(tunnel.request_unprocessed() && last.request_unprocessed());
    assert_eq!(h.requests_opened(), 0);
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));

    // The same GOAWAY wins without stream credit, where refusing the tunnel on its
    // own would have left the ordinary request behind it pending.
    let mut h = Harness::new();
    h.conn.bi_limit = 0;
    let mut tunnel = pin!(h.submit(extended_connect()));
    let mut last = pin!(h.submit(get("/b")));
    h.event(ConnEvent::Connected);
    let mut control = control_stream(&Settings::new());
    control.extend(encoded(Frame::Goaway(0)));
    h.receive(server_uni(0), &control, false);
    for submission in [&mut tunnel, &mut last] {
        let error = ready(poll(submission.as_mut()))
            .err()
            .expect("admission closed before the queue ran");
        assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
        assert_eq!(failure_of(&error).kind(), H3FailureKind::Goaway);
    }
    assert!(tunnel.request_unprocessed() && last.request_unprocessed());
    assert_eq!(h.requests_opened(), 0);
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
}

/// Stream credit does not delay the refusal of a tunnel the peer did not offer,
/// with the setting absent or 0. Consecutive tunnels refuse in turn and return
/// their slots, while the ordinary request behind them waits for credit and then
/// commits in order.
#[test]
fn an_extended_connect_the_peer_did_not_offer_is_refused_without_stream_credit() {
    for settings in [Settings::new(), {
        let mut settings = Settings::new();
        settings.set(SettingId::ENABLE_CONNECT_PROTOCOL, 0).unwrap();
        settings
    }] {
        let mut h = Harness::new();
        h.conn.bi_limit = 0;
        let mut first = pin!(h.submit(extended_connect()));
        let mut second = pin!(h.submit(extended_connect()));
        let mut last = pin!(h.submit(get("/b")));
        h.event(ConnEvent::Connected);
        assert!(poll(first.as_mut()).is_pending(), "the tunnel waits");
        assert_eq!(h.conn.open_refusals, 1);
        h.receive(server_uni(0), &control_stream(&settings), false);

        for tunnel in [&mut first, &mut second] {
            let error = ready(poll(tunnel.as_mut()))
                .err()
                .expect("the tunnel is refused");
            assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
            assert!(tunnel.request_unprocessed());
            assert_eq!(tunnel.sequence_number(), Some(0));
        }
        assert!(
            poll(last.as_mut()).is_pending(),
            "the ordinary request still waits for credit"
        );
        assert_eq!(h.requests_opened(), 0);
        assert_eq!(
            h.handle.admitted_streams(),
            1,
            "both tunnels' slots came back"
        );
        h.poll_session();
        h.receive(server_uni(3), b"", false);
        assert_eq!(
            h.conn.open_refusals, 1,
            "repeated service passes do not retry the refused open"
        );

        h.conn.bi_limit = 1;
        h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
        let last = ready(poll(last.as_mut())).expect("the later request is committed");
        assert_eq!(last.control.sequence_number(), Some(0));
        assert_eq!(h.requests_opened(), 1);
        h.pull(client_bidi(0));
        assert_eq!(
            h.request(client_bidi(0)).message.request_url(),
            Some(&b"/b"[..])
        );
        assert_eq!(h.closed(), None);
    }
}

/// The refusal is not tied to the arrival of SETTINGS. A blocked queue does not
/// reach past an ordinary request, but it refuses a tunnel that cancelling that
/// request promotes, or one that the caller submits later from an earlier
/// reservation.
#[test]
fn a_tunnel_that_reaches_the_front_of_a_blocked_queue_is_refused() {
    let mut h = Harness::new();
    h.conn.bi_limit = 0;
    let cancellation = CancellationSource::new();
    let head = HttpHeaderEvent::new(get("/a"), true).unwrap();
    let mut first = pin!(h.submit_head(head, cancellation.token()));
    let mut tunnel = pin!(h.submit(extended_connect()));
    let mut last = pin!(h.submit(get("/b")));
    h.event(ConnEvent::Connected);
    h.receive(server_uni(0), &control_stream(&Settings::new()), false);
    assert!(
        poll(tunnel.as_mut()).is_pending(),
        "the blocked ordinary request keeps its place"
    );
    assert_eq!(h.conn.open_refusals, 1);

    cancellation.request_cancellation();
    h.poll_session();
    let error = ready(poll(first.as_mut()))
        .err()
        .expect("the earlier request is cancelled");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    let error = ready(poll(tunnel.as_mut()))
        .err()
        .expect("the promoted tunnel is refused");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    assert!(tunnel.request_unprocessed());
    assert_eq!(tunnel.sequence_number(), Some(0));
    assert!(poll(last.as_mut()).is_pending());
    assert_eq!(h.handle.admitted_streams(), 1);
    assert_eq!(h.conn.open_refusals, 1);
    h.conn.bi_limit = 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    let last = ready(poll(last.as_mut())).expect("the later request is committed");
    assert_eq!(last.control.sequence_number(), Some(0));

    let mut h = Harness::new();
    h.conn.bi_limit = 0;
    let tunnel_reservation = h.handle.reserve_request().unwrap();
    let last_reservation = h.handle.reserve_request().unwrap();
    h.event(ConnEvent::Connected);
    h.receive(server_uni(0), &control_stream(&Settings::new()), false);
    assert_eq!(h.conn.open_refusals, 1);
    let mut tunnel = pin!(tunnel_reservation.submit_exclusive(
        HttpHeaderEvent::new(extended_connect(), true).unwrap(),
        HttpIngressBody::header_only(),
        CancellationToken::never(),
    ));
    let mut last = pin!(last_reservation.submit_exclusive(
        HttpHeaderEvent::new(get("/b"), true).unwrap(),
        HttpIngressBody::header_only(),
        CancellationToken::never(),
    ));
    h.poll_session();
    let error = ready(poll(tunnel.as_mut()))
        .err()
        .expect("the later tunnel is refused");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    assert!(tunnel.request_unprocessed());
    assert_eq!(tunnel.sequence_number(), Some(0));
    assert!(poll(last.as_mut()).is_pending());
    assert_eq!(h.handle.admitted_streams(), 1);
    assert_eq!(h.conn.open_refusals, 1);
}

/// Encoding still comes first on a blocked queue, so a head HTTP/3 cannot carry
/// is not marked unprocessed. The field section limit that arrives with SETTINGS
/// also still applies to a tunnel the session checked before those SETTINGS.
#[test]
fn encoding_and_the_field_section_limit_still_gate_a_blocked_tunnel() {
    let mut h = Harness::new();
    h.conn.bi_limit = 0;
    let tunnel_reservation = h.handle.reserve_request().unwrap();
    let last_reservation = h.handle.reserve_request().unwrap();
    h.event(ConnEvent::Connected);
    h.receive(server_uni(0), &control_stream(&Settings::new()), false);
    let mut malformed = extended_connect();
    malformed.set_upgrade_protocol(b"web socket");
    let mut malformed = pin!(tunnel_reservation.submit_exclusive(
        HttpHeaderEvent::new(malformed, true).unwrap(),
        HttpIngressBody::header_only(),
        CancellationToken::never(),
    ));
    let mut last = pin!(last_reservation.submit_exclusive(
        HttpHeaderEvent::new(get("/b"), true).unwrap(),
        HttpIngressBody::header_only(),
        CancellationToken::never(),
    ));
    h.poll_session();
    let error = ready(poll(malformed.as_mut()))
        .err()
        .expect("the malformed head fails");
    assert_eq!(error.code(), HttpErrorCode::HEADER_PARSE_ERROR);
    assert!(!malformed.request_unprocessed());
    assert_eq!(malformed.sequence_number(), None);
    assert!(poll(last.as_mut()).is_pending());
    assert_eq!(h.conn.open_refusals, 1);

    let mut h = Harness::new();
    h.conn.bi_limit = 0;
    let mut large = extended_connect();
    large.headers_mut().add("x-pad", "a".repeat(200));
    let mut tunnel = pin!(h.submit(large));
    let mut last = pin!(h.submit(get("/b")));
    h.event(ConnEvent::Connected);
    assert!(poll(tunnel.as_mut()).is_pending(), "the tunnel is held");
    let mut settings = offering_settings();
    settings
        .set(SettingId::MAX_FIELD_SECTION_SIZE, 200)
        .unwrap();
    h.receive(server_uni(0), &control_stream(&settings), false);
    let error = ready(poll(tunnel.as_mut()))
        .err()
        .expect("the tunnel fails");
    assert_eq!(error.code(), HttpErrorCode::HEADER_PARSE_ERROR);
    assert!(!tunnel.request_unprocessed());
    assert!(
        poll(last.as_mut()).is_pending(),
        "the ordinary request still waits for credit"
    );
    assert_eq!(h.requests_opened(), 0);
    assert_eq!(h.conn.open_refusals, 1);
    h.conn.bi_limit = 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    assert!(
        ready(poll(last.as_mut())).is_ok(),
        "the later request commits"
    );
}

/// A 2xx makes the stream a tunnel, and the session drops the head's content-length, so more
/// or fewer bytes than the head declared arrive whole, a 204 carries bytes too, and a FIN at
/// the head ends the tunnel empty. The rule covers a plain CONNECT as it covers an extended
/// one, and an unknown frame in the tunnel stays ignored.
#[test]
fn a_2xx_tunnel_is_not_bound_by_its_content_length() {
    let cases: &[(&str, &[(&str, &str)], &[u8])] = &[
        (
            "more than declared",
            &[(":status", "200"), ("content-length", "3")],
            b"hello",
        ),
        (
            "fewer than declared",
            &[(":status", "200"), ("content-length", "10")],
            b"ab",
        ),
        (
            "a 204",
            &[(":status", "204"), ("content-length", "0")],
            b"tunnel",
        ),
        ("a 299", &[(":status", "299")], b"tunnel"),
    ];
    for &(what, head, body) in cases {
        let mut h = Harness::offering_extended_connect();
        let (id, response, _producer) = h.commit_upload(extended_connect());
        h.pull(id);
        let mut wire = headers_frame(&[(":status", "103")]);
        wire.extend(headers_frame(head));
        wire.extend(encoded(Frame::Grease {
            frame_type: FrameType::grease(9),
            payload: Bytes::from_static(b"x"),
        }));
        wire.extend(data_frame(body));
        h.receive(id, &wire, true);
        let mut reader = Reader::new(response);
        assert_eq!(reader.status(), 103, "{what}");
        let mut delivered = reader.tunnel_head();
        assert_eq!(
            delivered.headers_mut().status_code().ok(),
            Some(head[0].1.parse::<u16>().unwrap()),
            "{what}"
        );
        assert_eq!(reader.chunk(100), (body.to_vec(), true), "{what}");
        assert_eq!(h.closed(), None, "{what}");
        assert_eq!(h.conn.get(id).reset, None, "{what}");
    }

    let mut h = Harness::connected();
    let (id, response, _producer) = h.commit_upload(plain_connect());
    h.pull(id);
    let mut wire = headers_frame(&[(":status", "200"), ("content-length", "3")]);
    wire.extend(data_frame(b"hello"));
    h.receive(id, &wire, true);
    let mut reader = Reader::new(response);
    assert_eq!(
        reader.tunnel_head().headers_mut().status_code().ok(),
        Some(200)
    );
    assert_eq!(
        reader.chunk(100),
        (b"hello".to_vec(), true),
        "a plain CONNECT"
    );

    // The FIN follows the head at once, so the head itself ends the message whatever length it
    // declared.
    let mut h = Harness::offering_extended_connect();
    let (id, response, _producer) = h.commit_upload(extended_connect());
    h.receive(
        id,
        &headers_frame(&[(":status", "200"), ("content-length", "5")]),
        true,
    );
    let head = Reader::new(response).tunnel_head();
    assert!(head.eom(), "the tunnel ended at its head");
    assert_eq!(h.closed(), None);
    assert_eq!(h.conn.get(id).reset, None);
}

/// The session ignores a content-length in a successful CONNECT head. A length that does not
/// fit a `u64`, lengths that differ, and a value that is not digits all drop from the delivered
/// head, for a plain CONNECT as for an extended one. Bytes longer than the small declared
/// lengths arrive whole, every tunnel ends cleanly at its FIN, and a FIN at a head with a
/// bad length ends the tunnel there.
#[test]
fn a_2xx_tunnel_ignores_and_drops_a_bad_content_length() {
    let cases: &[(&str, &[(&str, &str)])] = &[
        (
            "a length that does not fit a u64",
            &[
                (":status", "200"),
                ("content-length", "18446744073709551616"),
            ],
        ),
        (
            "lengths that differ",
            &[
                (":status", "200"),
                ("content-length", "3"),
                ("content-length", "5"),
            ],
        ),
        (
            "a length that is not digits",
            &[(":status", "204"), ("content-length", "abc")],
        ),
    ];
    for extended in [false, true] {
        for &(what, head) in cases {
            let what = format!(
                "{what} on a {} CONNECT",
                if extended { "extended" } else { "plain" }
            );
            let (mut h, request) = if extended {
                (Harness::offering_extended_connect(), extended_connect())
            } else {
                (Harness::connected(), plain_connect())
            };
            let (id, response, _producer) = h.commit_upload(request);
            h.pull(id);
            let mut wire = headers_frame(head);
            wire.extend(data_frame(b"tunnel bytes"));
            h.receive(id, &wire, true);
            let mut reader = Reader::new(response);
            let mut delivered = reader.tunnel_head();
            assert_eq!(
                delivered.headers_mut().status_code().ok(),
                Some(head[0].1.parse::<u16>().unwrap()),
                "{what}"
            );
            assert_eq!(
                reader.chunk(100),
                (b"tunnel bytes".to_vec(), true),
                "{what}"
            );
            assert_eq!(h.closed(), None, "{what}");
            assert_eq!(h.conn.get(id).reset, None, "{what}");
        }
    }

    let mut h = Harness::offering_extended_connect();
    let (id, response, _producer) = h.commit_upload(extended_connect());
    h.pull(id);
    h.receive(
        id,
        &headers_frame(&[
            (":status", "200"),
            ("content-length", "3"),
            ("content-length", "5"),
        ]),
        true,
    );
    let head = Reader::new(response).tunnel_head();
    assert!(head.eom(), "the tunnel ended at its head");
    assert_eq!(h.closed(), None);
    assert_eq!(h.conn.get(id).reset, None);
}

/// The decoder keeps its length checks outside a successful CONNECT head. Lengths that differ
/// reset the stream of a non-2xx answer to CONNECT, of an interim head for a CONNECT, and of
/// an ordinary response, while the connection stays up in each case.
#[test]
fn content_lengths_that_differ_still_reset_a_response_that_is_not_a_tunnel() {
    let cases: &[(&str, bool, &[(&str, &str)])] = &[
        (
            "a non-2xx answer to CONNECT",
            true,
            &[
                (":status", "403"),
                ("content-length", "3"),
                ("content-length", "5"),
            ],
        ),
        (
            "an interim head for a CONNECT",
            true,
            &[
                (":status", "103"),
                ("content-length", "3"),
                ("content-length", "5"),
            ],
        ),
        (
            "an ordinary response",
            false,
            &[
                (":status", "200"),
                ("content-length", "3"),
                ("content-length", "5"),
            ],
        ),
    ];
    for &(what, connect, head) in cases {
        let (mut h, id, response, _producer) = if connect {
            let mut h = Harness::offering_extended_connect();
            let (id, response, producer) = h.commit_upload(extended_connect());
            (h, id, response, Some(producer))
        } else {
            let mut h = Harness::connected();
            let (id, response) = h.commit(get("/"));
            (h, id, response, None)
        };
        h.pull(id);
        h.receive(id, &headers_frame(head), false);
        assert_eq!(
            h.conn.get(id).reset,
            Some(H3ErrorCode::MESSAGE_ERROR.as_u64()),
            "{what}"
        );
        assert_eq!(h.closed(), None, "{what}");
        assert!(Reader::new(response).failed(), "{what}");
    }
}

/// HEADERS after a tunnel's final head is a connection error, with or without DATA before it,
/// because the stream carries only DATA from then on.
#[test]
fn headers_in_a_tunnel_close_the_connection() {
    for body in [&b""[..], b"tunnel"] {
        let mut h = Harness::offering_extended_connect();
        let (id, _response, _producer) = h.commit_upload(extended_connect());
        h.pull(id);
        let mut wire = headers_frame(OK);
        if !body.is_empty() {
            wire.extend(data_frame(body));
        }
        wire.extend(headers_frame(&[("x-trailer", "1")]));
        h.receive(id, &wire, false);
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::FRAME_UNEXPECTED.as_u64()),
            "body {body:?}"
        );
    }
}

/// A non-2xx answer to CONNECT is an ordinary response: its content-length bounds it, its
/// trailers reach the reader, and too many bytes reset only its stream.
#[test]
fn a_non_2xx_answer_to_connect_is_an_ordinary_response() {
    let mut h = Harness::offering_extended_connect();
    let (id, response, _producer) = h.commit_upload(extended_connect());
    h.pull(id);
    let mut wire = headers_frame(&[(":status", "403"), ("content-length", "2")]);
    wire.extend(data_frame(b"ab"));
    wire.extend(headers_frame(&[("x-checksum", "1")]));
    h.receive(id, &wire, true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 403);
    assert_eq!(reader.chunk(100), (b"ab".to_vec(), false));
    let event = ready(reader.body(100)).expect("the trailers arrive");
    let HttpBodyEventKind::Trailers(trailers) = event.into_kind() else {
        panic!("the response ends with trailers");
    };
    assert_eq!(trailers.get_single_or_empty("x-checksum"), b"1");
    assert_eq!(h.closed(), None);

    for (status, length) in [("503", "3"), ("304", "0")] {
        let mut h = Harness::offering_extended_connect();
        let (id, response, _producer) = h.commit_upload(extended_connect());
        let mut wire = headers_frame(&[(":status", status), ("content-length", length)]);
        wire.extend(data_frame(b"hello"));
        h.receive(id, &wire, false);
        assert_eq!(
            h.conn.get(id).reset,
            Some(H3ErrorCode::MESSAGE_ERROR.as_u64()),
            "{status}"
        );
        assert_eq!(h.closed(), None, "{status}");
        assert!(Reader::new(response).failed(), "{status}");
    }
}

/// The request stream of a CONNECT carries only DATA after its head, so the session drops the
/// trailers of its upload and sends only the FIN that ends it. The trailers may come before the
/// response, in a tunnel, or after an ordinary error response, and a section over the peer's
/// field section limit does not fail a stream that the section never reaches.
#[test]
fn a_connect_upload_sends_no_trailers() {
    for (what, response) in [
        ("before the response", None),
        ("in a tunnel", Some("200")),
        ("after an error", Some("403")),
    ] {
        let mut h = Harness::new();
        h.event(ConnEvent::Connected);
        let mut settings = offering_settings();
        settings
            .set(SettingId::MAX_FIELD_SECTION_SIZE, 300)
            .unwrap();
        h.receive(server_uni(0), &control_stream(&settings), false);
        let (id, _response, producer) = h.commit_upload(extended_connect());
        if let Some(status) = response {
            h.receive(id, &headers_frame(&[(":status", status)]), false);
        }
        producer.body(bytes(b"up"), 0, false);
        let mut trailers = HttpHeaders::new();
        trailers.add("x-big", "a".repeat(400));
        assert!(producer.trailers(trailers), "{what}");
        assert!(producer.eom(), "{what}");
        h.pull(id);
        h.poll_session();
        let frames = h.sent_frames(id);
        let [Frame::Headers(_), Frame::Data(data)] = frames.as_slice() else {
            panic!("HEADERS and DATA only, {what}: {frames:?}");
        };
        assert_eq!(&data[..], b"up", "{what}");
        assert!(h.conn.get(id).finished, "{what}");
        assert_eq!(h.conn.get(id).reset, None, "{what}");
    }

    let mut h = Harness::connected();
    let (id, _response, producer) = h.commit_upload(plain_connect());
    producer.body(bytes(b"up"), 0, false);
    let mut trailers = HttpHeaders::new();
    trailers.add("x-checksum", "1");
    assert!(producer.trailers(trailers));
    assert!(producer.eom());
    h.pull(id);
    assert!(
        matches!(
            h.sent_frames(id).as_slice(),
            [Frame::Headers(_), Frame::Data(_)]
        ),
        "a plain CONNECT sends no trailers either"
    );
    assert!(h.conn.get(id).finished);
}

/// The halves of a tunnel end on their own: the upload goes on after the peer's FIN, and the
/// response goes on after the upload's FIN.
#[test]
fn a_tunnels_halves_end_independently() {
    let mut h = Harness::offering_extended_connect();
    let (id, response, producer) = h.commit_upload(extended_connect());
    h.pull(id);
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"down"));
    h.receive(id, &wire, true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"down".to_vec(), true));
    assert_eq!(h.conn.get(id).stop_sending, None);
    producer.body(bytes(b"still up"), 0, true);
    h.pull(id);
    assert_eq!(sent_data(&mut h, id), b"still up");
    assert!(h.conn.get(id).finished);
    assert_eq!(h.conn.get(id).reset, None);

    let mut h = Harness::offering_extended_connect();
    let (id, response, producer) = h.commit_upload(extended_connect());
    producer.body(bytes(b"up"), 0, true);
    h.pull(id);
    assert!(h.conn.get(id).finished, "the upload ended");
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"still down"));
    h.receive(id, &wire, true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"still down".to_vec(), true));
}

/// A GOAWAY keeps a tunnel on a stream it includes, exactly as it keeps a live exchange: bytes
/// go both ways on the draining connection, which closes only once the tunnel has ended and the
/// peer has acknowledged its upload. The later request the GOAWAY excludes still fails
/// unprocessed.
#[test]
fn a_goaway_keeps_an_included_tunnel_open_until_it_ends() {
    let mut h = Harness::offering_extended_connect();
    let (id, response, producer) = h.commit_upload(extended_connect());
    let (later, later_response) = h.commit(get("/b"));
    let later_control = later_response.control.clone();
    h.pull(id);
    h.pull(later);
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"down"));
    h.receive(id, &wire, false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"down".to_vec(), false));

    // The peer processes stream 0, the tunnel, and not stream 4.
    h.receive(server_uni(0), &encoded(Frame::Goaway(4)), false);
    assert!(later_control.request_unprocessed());
    assert_eq!(h.conn.get(id).reset, None);
    assert_eq!(h.conn.get(id).stop_sending, None);
    assert_eq!(
        h.closed(),
        None,
        "the tunnel keeps the draining connection open"
    );
    assert_eq!(h.handle.available_capacity(), 0, "admission is closed");

    producer.body(bytes(b"up"), 0, false);
    h.pull(id);
    assert_eq!(sent_data(&mut h, id), b"up");
    h.receive(id, &data_frame(b"more"), true);
    assert_eq!(reader.chunk(100), (b"more".to_vec(), true));
    assert_eq!(h.closed(), None, "the upload has not ended");
    producer.body(bytes(b""), 0, true);
    h.pull(id);
    assert!(h.conn.get(id).finished);
    h.poll_session();
    assert_eq!(h.closed(), None, "the peer has not acknowledged the upload");
    h.ready_edge(id, StreamReady::Progress);
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::NO_ERROR.as_u64()),
        "the tunnel ended, so the draining connection closes"
    );
}

/// An upload that fails with CONNECT_ERROR in a tunnel resets the stream with H3_CONNECT_ERROR,
/// as the server resets a tunnel whose TCP connection failed. The same failure before a 2xx, or
/// with another code, keeps H3_REQUEST_CANCELLED.
#[test]
fn a_tunnel_upload_failure_resets_with_connect_error() {
    for (what, status, code, reset) in [
        (
            "in a tunnel",
            Some("200"),
            HttpErrorCode::CONNECT_ERROR,
            H3ErrorCode::CONNECT_ERROR,
        ),
        (
            "before the response",
            None,
            HttpErrorCode::CONNECT_ERROR,
            H3ErrorCode::REQUEST_CANCELLED,
        ),
        (
            "after an error",
            Some("403"),
            HttpErrorCode::CONNECT_ERROR,
            H3ErrorCode::REQUEST_CANCELLED,
        ),
        (
            "another failure",
            Some("200"),
            HttpErrorCode::READ_TIMEOUT,
            H3ErrorCode::REQUEST_CANCELLED,
        ),
    ] {
        let mut h = Harness::offering_extended_connect();
        let (id, _response, producer) = h.commit_upload(extended_connect());
        h.pull(id);
        if let Some(status) = status {
            h.receive(id, &headers_frame(&[(":status", status)]), false);
        }
        producer.abort(code, b"the tunnel failed");
        h.pull(id);
        h.poll_session();
        let stream = h.conn.get(id);
        assert_eq!(
            (stream.reset, stream.stop_sending),
            (Some(reset.as_u64()), Some(reset.as_u64())),
            "{what}"
        );
    }
}

/// A peer reset ends a tunnel's upload also after its response reached its FIN, and the whole
/// response stays readable.
#[test]
fn a_peer_reset_of_a_tunnel_after_its_fin_ends_the_upload() {
    let mut h = Harness::offering_extended_connect();
    let (id, response, producer) = h.commit_upload(extended_connect());
    h.pull(id);
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"down"));
    h.receive(id, &wire, true);
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::CONNECT_ERROR),
            final_size: wire.len() as u64,
        },
    );
    assert!(!producer.is_live(), "the upload's source is cleared");
    let sent = h.conn.get(id).sent.len();
    h.pull(id);
    assert_eq!(h.conn.get(id).sent.len(), sent, "the upload does not go on");
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"down".to_vec(), true));
}

// ---------------------------------------------------------------------------------------------
// A close before the last stream edges.

#[test]
fn a_close_before_the_last_stream_edges_still_finishes_whole_responses() {
    let mut h = Harness::connected();
    let (whole, whole_response) = h.commit(get("/whole"));
    let (partial, partial_response) = h.commit(get("/partial"));
    // The responses and the peer's close arrive in one packet, and the connection delivers the
    // close before the streams' edges.
    let mut wire = headers_frame(&[(":status", "200"), ("content-length", "4")]);
    wire.extend(data_frame(b"body"));
    h.conn.receive(whole, &wire);
    h.conn.get(whole).peer_finished = true;
    h.conn.receive(partial, &headers_frame(OK));
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::NO_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Peer,
    });
    let mut reader = Reader::new(whole_response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"body".to_vec(), true));
    assert!(Reader::new(partial_response).failed());
}

#[test]
fn a_close_before_the_stream_edges_fails_a_cancelled_request_with_its_cause() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.pull(id);
    let control = response.control.clone();
    h.conn.receive(id, &whole_response());
    h.conn.get(id).peer_finished = true;
    control.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::NO_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Peer,
    });
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the cancelled response fails");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
}

// ---------------------------------------------------------------------------------------------
// Typed failures.

fn failure_of(error: &HttpError) -> &H3Failure {
    H3Failure::of(error).expect("the error carries its failure")
}

#[test]
fn a_peer_reset_carries_its_raw_code_in_the_failure() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::EXCESSIVE_LOAD),
            final_size: 0,
        },
    );
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::ENHANCE_YOUR_CALM);
    let failure = failure_of(&error);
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
            Some(0x107)
        )
    );
}

#[test]
fn a_stream_error_of_this_client_carries_its_code_in_the_failure() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.receive(id, &headers_frame(&[(":status", "2000")]), false);
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::MESSAGE_ERROR);
    let failure = failure_of(&error);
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
            Initiator::Local,
            Some(0x10e)
        )
    );
}

#[test]
fn a_connection_error_of_this_client_fails_live_requests_with_its_code() {
    let mut h = Harness::connected();
    let (_, response) = h.commit(get("/"));
    h.receive(server_uni(1), &[StreamType::PUSH.as_u64() as u8, 0], false);
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    let failure = failure_of(&error);
    assert_eq!(
        (
            failure.kind(),
            failure.scope(),
            failure.initiator(),
            failure.code()
        ),
        (
            H3FailureKind::Closed,
            H3FailureScope::Connection,
            Initiator::Local,
            Some(0x108)
        )
    );
}

/// Closes a connection, after its handshake if `connected`, with `reason` by `initiator`, and
/// returns the failure that `closed()` reports. A close before the handshake fails `connected()`
/// with the same failure.
fn close_failure(
    reason: CloseReason,
    initiator: Initiator,
    connected: bool,
    local_tls: Option<TlsFailure>,
) -> H3Failure {
    let mut h = if connected {
        Harness::connected()
    } else {
        Harness::new()
    };
    h.conn.local_tls_error = local_tls;
    h.event(ConnEvent::Closed { reason, initiator });
    h.event(ConnEvent::Drained);
    let error = ready(poll(pin!(h.handle.closed()))).expect_err("closed fails");
    let failure = failure_of(&error).clone();
    if !connected {
        let error = ready(poll(pin!(h.handle.connected()))).expect_err("connected fails");
        assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
        assert_eq!(failure_of(&error), &failure);
    }
    failure
}

fn transport(code: TransportErrorCode) -> CloseReason {
    CloseReason::Transport {
        code,
        frame_type: None,
        reason: Bytes::new(),
    }
}

#[test]
fn connection_closes_are_typed_by_their_cause() {
    let unverified = TlsFailure::Rustls(rustls::Error::InvalidCertificate(
        CertificateError::UnknownIssuer,
    ));
    let cases = [
        // A server that rejects the client's certificate closes after the client's handshake.
        (
            transport(TransportErrorCode::crypto(42)),
            Initiator::Peer,
            true,
            None,
            H3FailureKind::Tls,
        ),
        (
            transport(TransportErrorCode::crypto(48)),
            Initiator::Local,
            false,
            Some(unverified),
            H3FailureKind::TlsVerification,
        ),
        (
            transport(TransportErrorCode::crypto(40)),
            Initiator::Local,
            false,
            Some(TlsFailure::General("handshake".to_owned())),
            H3FailureKind::Tls,
        ),
        (
            transport(TransportErrorCode::CONNECTION_REFUSED),
            Initiator::Peer,
            false,
            None,
            H3FailureKind::Refused,
        ),
        (
            CloseReason::NoCommonVersion,
            Initiator::Local,
            false,
            None,
            H3FailureKind::Version,
        ),
        (
            CloseReason::Silent,
            Initiator::IdleTimeout,
            false,
            None,
            H3FailureKind::Timeout,
        ),
        (
            CloseReason::Silent,
            Initiator::PtoLimit,
            false,
            None,
            H3FailureKind::Timeout,
        ),
        (
            CloseReason::Application {
                code: app(H3ErrorCode::INTERNAL_ERROR),
                reason: Bytes::new(),
            },
            Initiator::Peer,
            true,
            None,
            H3FailureKind::Closed,
        ),
        (
            CloseReason::Silent,
            Initiator::StatelessReset,
            true,
            None,
            H3FailureKind::Closed,
        ),
    ];
    for (reason, initiator, connected, tls, kind) in cases {
        let label = format!("{reason:?} by {initiator:?}");
        assert_eq!(
            close_failure(reason, initiator, connected, tls).kind(),
            kind,
            "{label}"
        );
    }
    let reason = transport(TransportErrorCode::crypto(42));
    let failure = close_failure(reason.clone(), Initiator::Peer, true, None);
    assert_eq!(
        (
            failure.scope(),
            failure.initiator(),
            failure.code(),
            failure.close_reason()
        ),
        (
            H3FailureScope::Connection,
            Initiator::Peer,
            Some(0x12a),
            Some(&reason)
        )
    );
}

// ---------------------------------------------------------------------------------------------
// The handshake: deadline and times.

#[test]
fn a_handshake_that_outlasts_the_connect_timeout_closes_and_fails_as_a_timeout() {
    let settings = H3ClientSettings::builder()
        .connect_timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let mut h = Harness::with(settings);
    let start = h.conn.now;
    let mut connected = pin!(h.handle.connected());
    let mut queued = pin!(h.submit(get("/")));
    h.poll_session();
    assert_eq!(h.session().deadline(), Some(start + Duration::from_secs(1)));
    h.conn.now = start + Duration::from_millis(999);
    h.poll_session();
    assert_eq!(h.closed(), None);
    h.conn.now = start + Duration::from_secs(1);
    h.poll_session();
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::NO_ERROR.as_u64()),
        "an application close, not a silent abort"
    );
    assert_eq!(h.session().deadline(), None);
    let errors = [
        ready(poll(connected.as_mut())).expect_err("connected fails"),
        ready(poll(queued.as_mut()))
            .err()
            .expect("the request fails"),
    ];
    for error in &errors {
        assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
        let failure = failure_of(error);
        assert_eq!(
            (failure.kind(), failure.initiator()),
            (H3FailureKind::Timeout, Initiator::Local)
        );
    }
    assert!(queued.request_unprocessed());
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::NO_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Local,
    });
    h.event(ConnEvent::Drained);
    let error = ready(poll(pin!(h.handle.closed()))).expect_err("closed fails");
    assert_eq!(failure_of(&error).kind(), H3FailureKind::Timeout);
}

#[test]
fn a_session_dropped_after_its_own_close_keeps_the_close_failure() {
    let settings = H3ClientSettings::builder()
        .connect_timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let mut h = Harness::with(settings);
    h.poll_session();
    h.conn.now += Duration::from_secs(1);
    h.poll_session();
    drop(h.session.take());
    let error = ready(poll(pin!(h.handle.closed()))).expect_err("closed fails");
    assert_eq!(failure_of(&error).kind(), H3FailureKind::Timeout);
}

#[test]
fn a_handshake_within_the_connect_timeout_clears_the_deadline() {
    let settings = H3ClientSettings::builder()
        .connect_timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let mut h = Harness::with(settings);
    h.poll_session();
    h.event(ConnEvent::Connected);
    assert_eq!(h.session().deadline(), None);
    h.conn.now += Duration::from_secs(2);
    h.poll_session();
    assert_eq!(h.closed(), None);
}

#[test]
fn the_handshake_times_are_recorded() {
    let mut h = Harness::new();
    let start = h.conn.now;
    h.poll_session();
    h.conn.now = start + Duration::from_millis(10);
    h.event(ConnEvent::Connected);
    h.conn.now = start + Duration::from_millis(25);
    h.event(ConnEvent::Confirmed);
    assert_eq!(
        h.handle.handshake_times(),
        H3HandshakeTimes {
            started: Some(start),
            connected: Some(start + Duration::from_millis(10)),
            confirmed: Some(start + Duration::from_millis(25)),
        }
    );
}

// ---------------------------------------------------------------------------------------------
// Cancels.

#[test]
fn cancelling_an_idle_connection_closes_it_with_no_error() {
    let mut h = Harness::connected();
    h.handle.cancel();
    assert_eq!(h.handle.available_capacity(), 0);
    assert_eq!(h.closed(), None, "the session closes it");
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::NO_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Local,
    });
    h.event(ConnEvent::Drained);
    let error = ready(poll(pin!(h.handle.closed()))).expect_err("closed fails");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
}

#[test]
fn cancelling_a_busy_connection_closes_it_with_request_cancelled() {
    let mut h = Harness::connected();
    h.conn.bi_limit = 1;
    let mut first = pin!(h.submit(get("/a")));
    let mut queued = pin!(h.submit(get("/b")));
    h.poll_session();
    let response = ready(poll(first.as_mut())).expect("the first request is committed");
    h.handle.cancel();
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()));
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    let failure = failure_of(&error);
    assert_eq!(
        (failure.kind(), failure.initiator(), failure.code()),
        (H3FailureKind::Closed, Initiator::Local, Some(0x10c))
    );
    assert!(ready(poll(queued.as_mut())).is_err());
    assert!(queued.request_unprocessed());
}

#[test]
fn cancelling_a_connection_with_only_queued_requests_closes_it_with_no_error() {
    let mut h = Harness::connected();
    h.conn.bi_limit = 0;
    let mut queued = pin!(h.submit(get("/")));
    h.poll_session();
    assert_eq!(h.requests_opened(), 0);
    h.handle.cancel();
    h.poll_session();
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::NO_ERROR.as_u64()),
        "the server has not seen a request"
    );
    assert!(ready(poll(queued.as_mut())).is_err());
    assert!(queued.request_unprocessed());
}

#[test]
fn cancelling_a_connection_whose_upload_awaits_acknowledgment_closes_it_with_request_cancelled() {
    let mut h = Harness::connected();
    let (id, response, producer) = h.commit_upload(post("/upload"));
    producer.body(bytes(b"whole"), 0, true);
    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    assert_eq!(Reader::new(response).status(), 200);
    h.handle.cancel();
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()));
}

#[test]
fn repeated_cancels_of_a_request_queue_its_stream_once() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    let control = response.control.clone();
    let _reader = Reader::new(response);
    let wakes = h.session_waker.count();
    for _ in 0..3 {
        control.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    }
    assert_eq!(
        h.session_waker.count() - wakes,
        1,
        "only the cancel that selected the cause queued the stream"
    );
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
}

#[test]
fn cancelling_a_committed_request_resets_its_stream_with_its_cause() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    let control = response.control.clone();
    let mut reader = Reader::new(response);
    control.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    h.poll_session();
    let stream = h.conn.get(id);
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
    let error = ready(reader.head()).err().expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
    assert!(!control.capacity_released());
    h.ready_edge(id, StreamReady::Closed);
    assert!(control.capacity_released());
}

#[test]
fn cancelling_a_submission_before_its_response_is_claimed_fails_it() {
    let mut h = Harness::new();
    let mut queued = pin!(h.submit(get("/a")));
    queued.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    h.poll_session();
    let error = ready(poll(queued.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
    assert!(!queued.request_unprocessed());

    h.event(ConnEvent::Connected);
    let mut committed = pin!(h.submit(get("/b")));
    h.poll_session();
    assert_eq!(h.requests_opened(), 1);
    committed.cancel(HttpError::new(HttpErrorCode::WRITE_TIMEOUT));
    let error = ready(poll(committed.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(error.code(), HttpErrorCode::WRITE_TIMEOUT);
    h.poll_session();
    assert_eq!(
        h.conn.get(client_bidi(0)).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
}

// ---------------------------------------------------------------------------------------------
// Submissions with response interest.

impl Harness {
    fn submit_with_interest(
        &mut self,
        message: HttpMessage,
        producer: Option<IngressCompletion>,
    ) -> OwnedH3ExclusiveSubmission {
        self.handle
            .reserve_request()
            .unwrap()
            .submit_with_response_interest(
                HttpHeaderEvent::new(message, true).unwrap(),
                HttpIngressBody::header_only(),
                CancellationToken::never(),
                producer,
            )
    }
}

#[test]
fn a_submission_with_response_interest_resolves_at_the_first_head() {
    let mut h = Harness::connected();
    let mut submission = pin!(h.submit_with_interest(get("/"), None));
    h.poll_session();
    assert_eq!(h.requests_opened(), 1);
    assert!(
        poll(submission.as_mut()).is_pending(),
        "the commit does not resolve it"
    );
    h.receive(client_bidi(0), &headers_frame(&[(":status", "103")]), false);
    let response = ready(poll(submission.as_mut())).expect("the first head resolves it");
    h.receive(client_bidi(0), &headers_frame(OK), true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 103);
    assert_eq!(reader.status(), 200);
}

#[test]
fn a_submission_with_response_interest_resolves_when_its_response_fails_first() {
    let mut h = Harness::connected();
    let mut submission = pin!(h.submit_with_interest(get("/"), None));
    h.poll_session();
    h.ready_edge(
        client_bidi(0),
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_REJECTED),
            final_size: 0,
        },
    );
    let response = ready(poll(submission.as_mut())).expect("the failed response resolves it");
    assert!(response.control.request_unprocessed());
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
}

#[test]
fn dropping_an_unresolved_interest_submission_cancels_its_stream() {
    let mut h = Harness::connected();
    let submission = h.submit_with_interest(get("/"), None);
    h.poll_session();
    drop(submission);
    h.poll_session();
    let stream = h.conn.get(client_bidi(0));
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
}

/// An upload that failed after the request producer failed reports the producer's
/// error. The reset in a service pass and a dropped session's teardown agree, since
/// both take the local ending from the same place.
#[test]
fn a_failed_upload_takes_the_failure_of_the_request_producer() {
    for dropped in [false, true] {
        let mut h = Harness::connected();
        let producer =
            HttpIngressBody::new(HttpStreamId::new(1), NoCallback, 1 << 20, Host::tokio()).unwrap();
        let completion = producer.ingress_completion();
        producer
            .producer()
            .abort(HttpErrorCode::READ_TIMEOUT, b"the producer stalled");
        let mut head = HttpHeaderEvent::new(post("/upload"), false).unwrap();
        let upload =
            HttpIngressBody::new(HttpStreamId::new(1), NoCallback, 1 << 20, Host::tokio()).unwrap();
        assert!(upload.initialize_body_only(head.headers_mut(), false));
        let writer = upload.producer();
        let mut submission = pin!(
            h.handle
                .reserve_request()
                .unwrap()
                .submit_with_response_interest(
                    head,
                    upload,
                    CancellationToken::never(),
                    completion
                )
        );
        h.poll_session();
        writer.abort(HttpErrorCode::INTERNAL_ERROR, b"the upload failed");
        h.pull(client_bidi(0));
        if dropped {
            drop(h.session.take());
        } else {
            h.poll_session();
        }
        let response = ready(poll(submission.as_mut())).expect("the failed response resolves it");
        let error = ready(Reader::new(response).head())
            .err()
            .expect("the response fails");
        assert_eq!(
            error.code(),
            HttpErrorCode::READ_TIMEOUT,
            "dropped={dropped}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// The upstream observer.

/// The callbacks an observer received, and the handle that they call into.
#[derive(Default)]
struct ObserverLog {
    log: RefCell<Vec<String>>,
    handle: RefCell<Option<OwnedH3UpstreamHandle>>,
}

impl ObserverLog {
    fn record(&self, event: String) {
        self.log.borrow_mut().push(event);
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.log.borrow_mut())
    }
}

/// An observer that logs its callbacks and calls back into its connection's handle.
struct Recorder(Rc<ObserverLog>);

impl OwnedUpstreamObserver for Recorder {
    fn capacity_released(&self, stream: HttpStreamId) {
        self.0.record(format!("released {}", stream.get()));
    }

    fn capacity_released_before_delivery(&self, stream: HttpStreamId) {
        self.0
            .record(format!("released before delivery {}", stream.get()));
    }

    fn released_submission_retired(
        &self,
        stream: HttpStreamId,
        retirement: OwnedSubmissionRetirement,
    ) {
        self.0
            .record(format!("retired {} {retirement:?}", stream.get()));
    }

    fn capacity_available(&self) {
        let available = self
            .0
            .handle
            .borrow()
            .as_ref()
            .map(OwnedH3UpstreamHandle::available_capacity);
        self.0.record(format!("available {available:?}"));
    }

    fn admission_closed(&self) {
        let goaway = self.0.handle.borrow().as_ref().and_then(|handle| {
            assert!(handle.reserve_request().is_err());
            handle.peer_goaway()
        });
        self.0
            .record(format!("admission closed, goaway {goaway:?}"));
    }

    fn peer_reset(&self, stream: HttpStreamId, code: HttpErrorCode) {
        self.0
            .record(format!("peer reset {} {}", stream.get(), code.as_u16()));
    }
}

/// Installs a recording observer that calls back into the harness's handle.
fn observe(h: &Harness) -> Rc<ObserverLog> {
    let observed = Rc::new(ObserverLog::default());
    *observed.handle.borrow_mut() = Some(h.handle.clone());
    h.handle
        .set_observer(Rc::new(Recorder(Rc::clone(&observed))))
        .expect("the observer installs");
    observed
}

#[test]
fn observer_callbacks_report_resets_releases_and_the_goaway_and_may_call_the_handle() {
    let mut h = Harness::connected();
    let observed = observe(&h);
    let (id, _response) = h.commit(get("/"));
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_REJECTED),
            final_size: 0,
        },
    );
    h.ready_edge(id, StreamReady::Closed);
    h.receive(server_uni(0), &encoded(Frame::Goaway(4)), false);
    observed.handle.take();
    assert_eq!(
        observed.take(),
        [
            "peer reset 1 7",
            "released 1",
            "available Some(99)",
            "admission closed, goaway Some(HttpErrorCode(0))",
        ]
    );
}

#[test]
fn a_slot_released_before_its_response_is_taken_is_reported() {
    let mut h = Harness::connected();
    let observed = observe(&h);
    let mut submission = pin!(h.submit(get("/")));
    h.poll_session();
    h.pull(client_bidi(0));
    h.receive(client_bidi(0), &headers_frame(OK), true);
    h.ready_edge(client_bidi(0), StreamReady::Closed);
    assert_eq!(
        observed.take(),
        [
            "released before delivery 1",
            "released 1",
            "available Some(99)"
        ]
    );
    let response = ready(poll(submission.as_mut())).expect("the response is delivered");
    assert_eq!(observed.take(), ["retired 1 ResponseTaken"]);
    assert_eq!(Reader::new(response).status(), 200);
    observed.handle.take();
}

#[test]
fn an_observer_installs_once_and_gets_a_closed_admission_at_once() {
    let h = Harness::connected();
    h.handle.close_when_idle().unwrap();
    let observed = observe(&h);
    assert_eq!(observed.take(), ["admission closed, goaway None"]);
    let again = h
        .handle
        .set_observer(Rc::new(Recorder(Rc::clone(&observed))));
    assert_eq!(
        again.map_err(|error| error.code()),
        Err(HttpErrorCode::INVALID_STATE_TRANSITION)
    );
    observed.handle.take();
}

// ---------------------------------------------------------------------------------------------
// Quiesce.

#[test]
fn a_quiesce_closes_an_idle_connection_at_once() {
    let mut h = Harness::connected();
    h.quiesce();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
    assert_eq!(h.handle.available_capacity(), 0);
}

#[test]
fn a_quiesce_keeps_a_busy_connection_open_until_its_request_ends() {
    for cancelled in [false, true] {
        let mut h = Harness::connected();
        let (id, response) = h.commit(get("/"));
        h.pull(id);
        h.quiesce();
        assert_eq!(h.closed(), None, "cancelled: {cancelled}");
        assert_eq!(h.handle.available_capacity(), 0);
        if cancelled {
            drop(response);
            h.poll_session();
        } else {
            h.receive(id, &headers_frame(OK), true);
            assert_eq!(Reader::new(response).status(), 200);
        }
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::NO_ERROR.as_u64()),
            "cancelled: {cancelled}"
        );
    }
}

#[test]
fn a_quiesce_before_the_handshake_fails_the_connection_as_a_lost_worker() {
    let mut h = Harness::new();
    let mut connected = pin!(h.handle.connected());
    let mut queued = pin!(h.submit(get("/")));
    h.quiesce();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
    let errors = [
        ready(poll(connected.as_mut())).expect_err("connected fails"),
        ready(poll(queued.as_mut()))
            .err()
            .expect("the queued request fails"),
    ];
    for error in &errors {
        assert_eq!(error.code(), HttpErrorCode::DROPPED);
        assert_eq!(failure_of(error).kind(), H3FailureKind::WorkerLost);
    }
    assert!(queued.request_unprocessed());
}

#[test]
fn a_quiesce_refuses_queued_requests_unprocessed_as_a_lost_worker() {
    let mut h = Harness::connected();
    h.conn.bi_limit = 0;
    let mut queued = pin!(h.submit(get("/")));
    h.poll_session();
    assert!(poll(queued.as_mut()).is_pending());
    h.quiesce();
    let error = ready(poll(queued.as_mut()))
        .err()
        .expect("the queued request fails");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    assert_eq!(failure_of(&error).kind(), H3FailureKind::WorkerLost);
    assert!(queued.request_unprocessed());
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
}

// ---------------------------------------------------------------------------------------------
// Request bodies from any source.

/// The shared state of a [`ScriptedBody`]: the maximum of each read, the result that the
/// test hands to the read in progress, and a callback that runs once during a poll of it.
#[derive(Default)]
struct Script {
    maxima: RefCell<Vec<u32>>,
    next: RefCell<Option<Result<HttpBodyEvent, HttpError>>>,
    on_poll: RefCell<Option<Rc<dyn Fn()>>>,
    polls: Cell<usize>,
}

impl Script {
    fn give(&self, event: HttpBodyEvent) {
        *self.next.borrow_mut() = Some(Ok(event));
    }

    fn give_error(&self, error: HttpError) {
        *self.next.borrow_mut() = Some(Err(error));
    }
}

/// A request body whose reads wait for the events that the test gives them.
struct ScriptedBody(Rc<Script>);

impl HttpSource for ScriptedBody {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(async { Err(HttpError::new(HttpErrorCode::INVALID_STATE_TRANSITION)) })
    }

    fn read_body_event(
        &mut self,
        maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        self.0.maxima.borrow_mut().push(maximum);
        let script = Rc::clone(&self.0);
        Box::pin(poll_fn(move |_| {
            script.polls.set(script.polls.get() + 1);
            let callback = script.on_poll.borrow_mut().take();
            if let Some(callback) = callback {
                callback();
            }
            match script.next.borrow_mut().take() {
                Some(result) => Poll::Ready(result),
                None => Poll::Pending,
            }
        }))
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {}
}

impl Harness {
    /// Submits `message` with a [`ScriptedBody`] and lets the session commit it.
    fn commit_scripted(
        &mut self,
        message: HttpMessage,
    ) -> (StreamId, OwnedH3ExclusiveResponse, Rc<Script>) {
        let script = Rc::new(Script::default());
        let head = HttpHeaderEvent::new(message, false).unwrap();
        let body = HttpSourceHolder::new(Box::new(ScriptedBody(Rc::clone(&script))));
        let (id, response) = self.commit_body(head, body, CancellationToken::never());
        (id, response, script)
    }
}

/// The DATA payloads that the client sent on request stream `id`, joined.
fn sent_data(h: &mut Harness, id: StreamId) -> Vec<u8> {
    h.sent_frames(id)
        .into_iter()
        .filter_map(|frame| match frame {
            Frame::Data(data) => Some(data.to_vec()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// A resume future that the test completes with a status.
fn resume_signal() -> (Rc<Cell<Option<ResumeStatus>>>, ResumeFuture) {
    let status = Rc::new(Cell::new(None));
    let polled = Rc::clone(&status);
    let resume = Box::pin(poll_fn(move |_| match polled.get() {
        Some(status) => Poll::Ready(status),
        None => Poll::Pending,
    }));
    (status, resume)
}

#[test]
fn a_pending_body_read_completes_within_the_maximum_it_started_with() {
    let mut h = Harness::connected();
    let (id, _response, script) = h.commit_scripted(post("/upload"));
    h.pull_within(id, 1000);
    let offered = *script
        .maxima
        .borrow()
        .first()
        .expect("the body read started");
    assert!(offered > 100, "a large allowance: {offered}");
    // The read completes with all it was offered after the allowance shrank.
    let body = vec![9; offered as usize];
    script.give(HttpBodyEvent::body(bytes(&body), true));
    h.pull_within(id, 16);
    h.poll_session();
    assert_eq!(h.conn.get(id).reset, None);
    assert_eq!(sent_data(&mut h, id), body);
    assert!(h.conn.get(id).finished);
}

#[test]
fn a_suspended_upload_goes_on_once_its_source_resumes() {
    let mut h = Harness::connected();
    let (id, _response, script) = h.commit_scripted(post("/upload"));
    let (status, resume) = resume_signal();
    script.give(HttpBodyEvent::suspend(resume));
    h.pull(id);
    script.give(HttpBodyEvent::body(bytes(b"after"), true));
    h.pull(id);
    assert_eq!(h.sent_frames(id).len(), 1, "only the head while suspended");
    status.set(Some(ResumeStatus::Signalled));
    h.pull(id);
    assert_eq!(sent_data(&mut h, id), b"after");
    assert!(h.conn.get(id).finished);
}

#[test]
fn a_cancelled_resume_fails_the_upload() {
    let mut h = Harness::connected();
    let (id, response, script) = h.commit_scripted(post("/upload"));
    let (status, resume) = resume_signal();
    script.give(HttpBodyEvent::suspend(resume));
    h.pull(id);
    status.set(Some(ResumeStatus::Cancelled));
    h.pull(id);
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
}

#[test]
fn request_trailers_over_the_peers_field_section_limit_reset_the_stream() {
    let mut h = Harness::new();
    h.event(ConnEvent::Connected);
    let mut settings = Settings::new();
    settings
        .set(SettingId::MAX_FIELD_SECTION_SIZE, 300)
        .unwrap();
    h.receive(server_uni(0), &control_stream(&settings), false);
    let (id, response, producer) = h.commit_upload(post("/upload"));
    producer.body(bytes(b"ab"), 0, false);
    let mut trailers = HttpHeaders::new();
    trailers.add("x-big", "a".repeat(400));
    assert!(producer.trailers(trailers));
    assert!(producer.eom());
    h.pull(id);
    h.poll_session();
    let frames = h.sent_frames(id);
    assert!(
        matches!(frames.as_slice(), [Frame::Headers(_), Frame::Data(_)]),
        "the trailers stay unsent: {frames:?}"
    );
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::HEADER_PARSE_ERROR);
}

#[test]
fn stop_sending_with_another_code_stops_only_the_upload() {
    let mut h = Harness::connected();
    let (id, response, producer) = h.commit_upload(post("/upload"));
    producer.body(bytes(b"part"), 0, false);
    h.pull(id);
    let code = H3ErrorCode::EXCESSIVE_LOAD;
    h.conn.get(id).peer_stopped = Some(code.as_u64());
    h.ready_edge(id, StreamReady::Stopped { code: app(code) });
    assert!(!producer.is_live(), "the upload's source is cleared");
    assert_eq!(h.conn.get(id).stop_sending, None, "the response goes on");
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"done"));
    h.receive(id, &wire, true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"done".to_vec(), true));
}

#[test]
fn a_cancellation_after_an_early_response_resets_the_unfinished_upload() {
    let mut h = Harness::connected();
    let cancellation = CancellationSource::new();
    let (id, response, producer) = h.commit_upload_with(post("/upload"), cancellation.token());
    producer.body(bytes(b"part"), 0, false);
    h.pull(id);
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"done"));
    h.receive(id, &wire, true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"done".to_vec(), true));
    // Returns the credit of the body read, so that only the cancellation can queue the stream.
    h.poll_session();
    assert_eq!(h.conn.get(id).reset, None);
    cancellation.request_cancellation();
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert!(!producer.is_live(), "the upload's source is stopped");
}

/// The whole request is staged and the whole response read, but the peer has not acknowledged
/// the upload, so the exchange keeps a draining connection open until a cancellation resets it.
#[test]
fn a_cancellation_before_the_peer_acknowledges_the_upload_resets_the_stream() {
    for token in [false, true] {
        let mut h = Harness::connected();
        let cancellation = CancellationSource::new();
        let (id, response, producer) = h.commit_upload_with(post("/upload"), cancellation.token());
        let control = response.control.clone();
        producer.body(bytes(b"whole"), 0, true);
        h.pull(id);
        assert!(h.conn.get(id).finished, "token: {token}");
        let mut wire = headers_frame(OK);
        wire.extend(data_frame(b"done"));
        h.receive(id, &wire, true);
        let mut reader = Reader::new(response);
        assert_eq!(reader.status(), 200);
        assert_eq!(reader.chunk(100), (b"done".to_vec(), true));
        // Returns the credit of the body read, so that only the cancellation can queue the stream.
        h.poll_session();
        h.quiesce();
        assert_eq!(h.closed(), None, "token: {token}");
        if token {
            cancellation.request_cancellation();
        } else {
            control.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
        }
        h.poll_session();
        assert_eq!(
            h.conn.get(id).reset,
            Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            "token: {token}"
        );
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::NO_ERROR.as_u64()),
            "token: {token}"
        );
    }
}

#[test]
fn a_draining_connection_waits_for_the_peer_to_acknowledge_an_upload() {
    let mut h = Harness::connected();
    let (id, response, producer) = h.commit_upload(post("/upload"));
    assert_eq!(
        h.conn.get(id).tracked,
        Some(u64::MAX),
        "the whole request is tracked"
    );
    producer.body(bytes(b"part"), 0, false);
    h.pull(id);
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"done"));
    h.receive(id, &wire, true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"done".to_vec(), true));
    h.quiesce();
    assert_eq!(h.closed(), None, "the upload goes on");
    producer.body(bytes(b"rest"), 0, true);
    h.pull(id);
    assert!(h.conn.get(id).finished);
    h.poll_session();
    assert_eq!(
        h.closed(),
        None,
        "a close would drop the staged bytes that the peer has not acknowledged"
    );
    h.ready_edge(id, StreamReady::Progress);
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
}

#[test]
fn staging_the_last_fin_wakes_a_draining_session() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.pull_within(id, 0);
    assert!(!h.conn.get(id).finished, "the head waits for the allowance");
    h.receive(id, &headers_frame(OK), true);
    assert_eq!(Reader::new(response).status(), 200);
    h.handle.close_when_idle().unwrap();
    h.poll_session();
    assert_eq!(h.closed(), None, "the request is unsent");
    let wakes = h.session_waker.count();
    h.pull(id);
    assert!(h.session_waker.count() > wakes, "the FIN wakes the session");
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
}

#[test]
fn a_peer_rejection_after_the_whole_upload_is_staged_still_resets_the_send_half() {
    let mut h = Harness::connected();
    let (id, _response, producer) = h.commit_upload(post("/upload"));
    producer.body(bytes(b"whole"), 0, true);
    h.pull(id);
    assert!(h.conn.get(id).finished);
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_REJECTED),
            final_size: 0,
        },
    );
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
        "a staged FIN does not stop the queued bytes from being abandoned"
    );
}

// ---------------------------------------------------------------------------------------------
// Admission, GOAWAY, closes and teardown at their edges.

#[test]
fn a_head_callback_cannot_reserve_beyond_the_peers_stream_credit() {
    let mut h = Harness::new();
    h.conn.bi_limit = 2;
    h.event(ConnEvent::Connected);
    let reserved = Rc::new(RefCell::new(Vec::new()));
    let mut submissions = Vec::new();
    for path in ["/a", "/b"] {
        let mut head = HttpHeaderEvent::new(get(path), true).unwrap();
        let (handle, reserved) = (h.handle.clone(), Rc::clone(&reserved));
        head.set_egress_headers_callback(move |_| {
            reserved.borrow_mut().push(handle.reserve_request().is_ok());
        });
        submissions.push(h.submit_head(head, CancellationToken::never()));
    }
    h.poll_session();
    assert_eq!(h.requests_opened(), 2);
    assert_eq!(
        *reserved.borrow(),
        [false, false],
        "each open spends the peer's credit before the head's callback runs"
    );
}

#[test]
fn a_dropped_interest_submission_leaves_the_observer_balanced() {
    let mut h = Harness::connected();
    let observed = observe(&h);
    let submission = h.submit_with_interest(get("/"), None);
    h.poll_session();
    drop(submission);
    h.poll_session();
    assert_eq!(
        h.conn.get(client_bidi(0)).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    h.ready_edge(client_bidi(0), StreamReady::Closed);
    observed.handle.take();
    assert_eq!(observed.take(), ["released 1", "available Some(99)"]);
}

#[test]
fn a_peer_reset_that_answers_a_local_cancel_is_not_reported_to_the_observer() {
    let mut h = Harness::connected();
    let observed = observe(&h);
    let (id, response) = h.commit(get("/"));
    let control = response.control.clone();
    let _reader = Reader::new(response);
    control.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_CANCELLED),
            final_size: 0,
        },
    );
    observed.handle.take();
    assert_eq!(observed.take(), Vec::<String>::new());
}

#[test]
fn a_selected_cause_outlasts_a_peer_reset_or_rejection_that_arrives_first() {
    let edges = [
        StreamReady::Reset {
            code: app(H3ErrorCode::EXCESSIVE_LOAD),
            final_size: 0,
        },
        StreamReady::Stopped {
            code: app(H3ErrorCode::REQUEST_REJECTED),
        },
    ];
    for edge in edges {
        let mut h = Harness::connected();
        let (id, response) = h.commit(get("/"));
        let control = response.control.clone();
        control.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
        h.ready_edge(id, edge);
        let error = ready(Reader::new(response).head())
            .err()
            .expect("the response fails");
        assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT, "{edge:?}");
        assert!(!control.request_unprocessed(), "{edge:?}");
    }
}

#[test]
fn a_second_smaller_goaway_keeps_peer_goaway_and_excludes_more_requests() {
    let mut h = Harness::connected();
    let observed = observe(&h);
    let (first, _first_response) = h.commit(get("/a"));
    let (second, second_response) = h.commit(get("/b"));
    h.pull(first);
    h.pull(second);
    let refused = second_response.control.clone();
    let mut reader = Reader::new(second_response);
    // A two-step drain: the largest client stream ID first, then the first stream not processed.
    h.receive(server_uni(0), &encoded(Frame::Goaway((1 << 62) - 4)), false);
    assert_eq!(h.handle.peer_goaway(), Some(HttpErrorCode::NO_ERROR));
    assert!(!refused.request_unprocessed());
    h.receive(
        server_uni(0),
        &encoded(Frame::Goaway(second.into_inner())),
        false,
    );
    assert_eq!(h.handle.peer_goaway(), Some(HttpErrorCode::NO_ERROR));
    let error = ready(reader.head())
        .err()
        .expect("the excluded request fails");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    assert!(refused.request_unprocessed());
    assert_eq!(h.closed(), None, "the earlier request is in flight");
    observed.handle.take();
    let closes = observed
        .take()
        .into_iter()
        .filter(|event| event.starts_with("admission closed"))
        .count();
    assert_eq!(closes, 1);
}

#[test]
fn a_goaway_after_a_local_drain_still_sets_peer_goaway() {
    let mut h = Harness::connected();
    let (id, _response) = h.commit(get("/"));
    h.pull(id);
    h.handle.close_when_idle().unwrap();
    h.poll_session();
    assert_eq!(h.handle.peer_goaway(), None);
    h.receive(server_uni(0), &encoded(Frame::Goaway(4)), false);
    assert_eq!(h.handle.peer_goaway(), Some(HttpErrorCode::NO_ERROR));
}

#[test]
fn a_goaway_that_arrives_with_the_close_leaves_the_excluded_request_unprocessed() {
    let mut h = Harness::connected();
    let (first, first_response) = h.commit(get("/a"));
    let (second, second_response) = h.commit(get("/b"));
    h.pull(first);
    h.pull(second);
    let first_control = first_response.control.clone();
    let second_control = second_response.control.clone();
    // The GOAWAY and the close arrive in one packet, and the connection delivers the close before
    // the control stream's edge.
    h.conn
        .receive(server_uni(0), &encoded(Frame::Goaway(second.into_inner())));
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::NO_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Peer,
    });
    let error = ready(Reader::new(second_response).head())
        .err()
        .expect("the excluded request fails");
    assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
    assert_eq!(failure_of(&error).kind(), H3FailureKind::Goaway);
    assert!(second_control.request_unprocessed());
    assert!(Reader::new(first_response).failed());
    assert!(!first_control.request_unprocessed());
}

#[test]
fn a_close_delivers_a_whole_response_that_overflows_its_window() {
    // The autotuned stream window lets the peer send more than the 16-byte response window.
    let transport = TransportConfig::builder()
        .max_streams_bidi(0)
        .max_stream_data_bidi_local(16)
        .max_stream_data_bidi_remote(16)
        .max_stream_data_uni(8 << 10)
        .max_stream_data_autotune(Some(8 << 10))
        .build()
        .unwrap();
    let settings = H3ClientSettings::builder()
        .transport(transport)
        .build()
        .unwrap();
    let mut h = Harness::connected_with(settings);
    let body: Vec<u8> = (0..40).collect();
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(&body));
    let (_id, mut reader) = respond_with_fin(&mut h, get("/"), &wire);
    assert_eq!(reader.status(), 200);
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::NO_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Peer,
    });
    let mut read = Vec::new();
    loop {
        let (bytes, eom) = reader.chunk(u32::MAX);
        read.extend(bytes);
        if eom {
            break;
        }
    }
    assert_eq!(read, body);
}

#[test]
fn a_peer_application_close_fails_live_requests_with_its_mapped_code() {
    let cases = [
        (
            H3ErrorCode::EXCESSIVE_LOAD,
            HttpErrorCode::ENHANCE_YOUR_CALM,
        ),
        (
            H3ErrorCode::VERSION_FALLBACK,
            HttpErrorCode::HTTP_1_1_REQUIRED,
        ),
        (H3ErrorCode::INTERNAL_ERROR, HttpErrorCode::INTERNAL_ERROR),
    ];
    for (code, expected) in cases {
        let mut h = Harness::connected();
        let (_, response) = h.commit(get("/"));
        h.event(ConnEvent::Closed {
            reason: CloseReason::Application {
                code: app(code),
                reason: Bytes::new(),
            },
            initiator: Initiator::Peer,
        });
        h.event(ConnEvent::Drained);
        let errors = [
            ready(Reader::new(response).head())
                .err()
                .expect("the response fails"),
            ready(poll(pin!(h.handle.closed()))).expect_err("closed fails"),
        ];
        for error in &errors {
            assert_eq!(error.code(), expected, "{code:?}");
            let failure = failure_of(error);
            assert_eq!(
                (
                    failure.kind(),
                    failure.scope(),
                    failure.initiator(),
                    failure.code()
                ),
                (
                    H3FailureKind::Closed,
                    H3FailureScope::Connection,
                    Initiator::Peer,
                    Some(code.as_u64())
                ),
                "{code:?}"
            );
        }
    }
}

#[test]
fn a_transport_error_that_this_client_detected_fails_live_requests_as_a_protocol_error() {
    let mut h = Harness::connected();
    let (_, response) = h.commit(get("/"));
    h.event(ConnEvent::Closed {
        reason: transport(TransportErrorCode::FLOW_CONTROL_ERROR),
        initiator: Initiator::Local,
    });
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::PROTOCOL_ERROR);
    assert_eq!(failure_of(&error).initiator(), Initiator::Local);
}

/// A peer's transport close with an error code fails live requests as a protocol error, and a
/// CRYPTO_ERROR close stays a TLS failure. A transport close with NO_ERROR is an end of the
/// connection, which `closed()` also reports as a failure.
#[test]
fn a_peer_transport_close_fails_live_requests_by_its_code() {
    let cases = [
        (
            TransportErrorCode::PROTOCOL_VIOLATION,
            HttpErrorCode::PROTOCOL_ERROR,
            H3FailureKind::Closed,
        ),
        (
            TransportErrorCode::crypto(42),
            HttpErrorCode::PROTOCOL_ERROR,
            H3FailureKind::Tls,
        ),
        (
            TransportErrorCode::NO_ERROR,
            HttpErrorCode::TRANSPORT_EOF,
            H3FailureKind::Closed,
        ),
    ];
    for (code, expected, kind) in cases {
        let mut h = Harness::connected();
        let (_, response) = h.commit(get("/"));
        h.event(ConnEvent::Closed {
            reason: transport(code),
            initiator: Initiator::Peer,
        });
        h.event(ConnEvent::Drained);
        let errors = [
            ready(Reader::new(response).head())
                .err()
                .expect("the response fails"),
            ready(poll(pin!(h.handle.closed()))).expect_err("closed fails"),
        ];
        for error in &errors {
            assert_eq!(error.code(), expected, "{code:?}");
            let failure = failure_of(error);
            assert_eq!(
                (failure.kind(), failure.initiator(), failure.code()),
                (kind, Initiator::Peer, Some(code.into_inner())),
                "{code:?}"
            );
        }
    }
}

#[test]
fn a_connected_event_after_the_connect_timeout_fails_as_a_timeout() {
    let settings = H3ClientSettings::builder()
        .connect_timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let mut h = Harness::with(settings);
    let mut connected = pin!(h.handle.connected());
    h.poll_session();
    h.conn.now += Duration::from_secs(1);
    h.event(ConnEvent::Connected);
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
    let error = ready(poll(connected.as_mut())).expect_err("connected fails");
    assert_eq!(failure_of(&error).kind(), H3FailureKind::Timeout);
    assert!(
        !h.conn.streams.contains_key(&client_uni(0)),
        "the control stream stays unopened"
    );
}

#[test]
fn a_failure_displays_its_raw_code_in_hex() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::EXCESSIVE_LOAD),
            final_size: 0,
        },
    );
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(
        failure_of(&error).to_string(),
        "HTTP/3 Stream failure of the Stream by Peer, code 0x107"
    );
}

/// An observer whose `capacity_released` panics.
struct PanicsOnRelease;

impl OwnedUpstreamObserver for PanicsOnRelease {
    fn capacity_released(&self, _stream: HttpStreamId) {
        panic!("the observer panics");
    }
}

#[test]
fn an_observer_that_panics_while_the_session_drops_leaves_every_request_settled() {
    let mut h = Harness::connected();
    let mut first = pin!(h.submit(get("/a")));
    let mut second = pin!(h.submit(get("/b")));
    let mut queued = pin!(h.submit(get("/c")));
    h.conn.bi_limit = 2;
    h.poll_session();
    let first = ready(poll(first.as_mut())).expect("the first request is committed");
    let second = ready(poll(second.as_mut())).expect("the second request is committed");
    assert!(poll(queued.as_mut()).is_pending());
    h.handle
        .set_observer(Rc::new(PanicsOnRelease))
        .expect("the observer installs");
    let session = h.session.take();
    assert!(
        panic::catch_unwind(AssertUnwindSafe(|| drop(session))).is_err(),
        "the observer's panic propagates once every request is settled"
    );
    for response in [first, second] {
        let error = ready(Reader::new(response).head())
            .err()
            .expect("the response fails");
        assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
    }
    assert!(ready(poll(queued.as_mut())).is_err());
    assert!(queued.request_unprocessed());
    assert_eq!(h.handle.admitted_streams(), 0);
    let error = ready(poll(pin!(h.handle.closed()))).expect_err("closed fails");
    assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
}

// --------------------------------------------------------------------------------------------
// HTTP Datagrams on the client.

/// What one request's datagram hooks received, what they have to send, and the poll that
/// waits for more. A callback that a test installs runs once, in the hook that names it,
/// after the borrow of this state ends.
#[derive(Default)]
struct HookState {
    received: Vec<Bytes>,
    outgoing: VecDeque<Bytes>,
    polls: usize,
    max_sizes: Vec<usize>,
    errors: Vec<DatagramPushError>,
    waker: Option<Waker>,
    burst: Option<usize>,
    on_received: Option<Rc<dyn Fn()>>,
    on_poll: Option<Rc<dyn Fn() -> Poll<()>>>,
}

type Hooks = Rc<RefCell<HookState>>;

fn hooks() -> Hooks {
    Rc::new(RefCell::new(HookState::default()))
}

/// Hooks that record what they receive and push what the test queued, in the shape of the
/// server suite's exchange. A payload that finds the sink full stays for the next poll, and
/// one that the sink refuses for another reason is dropped.
struct TestHooks(Hooks);

impl OwnedH3DatagramHooks for TestHooks {
    fn datagram_received(&mut self, payload: Bytes) {
        let callback = {
            let mut state = self.0.borrow_mut();
            state.received.push(payload);
            state.on_received.take()
        };
        if let Some(callback) = callback {
            callback();
        }
    }

    fn poll_datagrams(
        &mut self,
        context: &mut Context<'_>,
        sink: &mut dyn OwnedDatagramSink,
    ) -> Poll<()> {
        let callback = {
            let mut state = self.0.borrow_mut();
            state.polls += 1;
            state.max_sizes.push(sink.max_size());
            state.on_poll.take()
        };
        if let Some(callback) = callback {
            return callback();
        }
        let mut state = self.0.borrow_mut();
        let burst = state.burst.unwrap_or(usize::MAX);
        let mut offered = 0;
        loop {
            let Some(payload) = state.outgoing.front().cloned() else {
                state.waker = Some(context.waker().clone());
                return Poll::Pending;
            };
            if offered == burst {
                return Poll::Ready(());
            }
            match sink.push_parts(std::slice::from_ref(&payload)) {
                Ok(()) => {}
                Err(DatagramPushError::Full) => {
                    state.errors.push(DatagramPushError::Full);
                    return Poll::Pending;
                }
                Err(error) => state.errors.push(error),
            }
            offered += 1;
            state.outgoing.pop_front();
        }
    }
}

/// Gives the hooks `payloads` to send, and wakes their poll if it waits.
fn queue_datagrams(state: &Hooks, payloads: &[&[u8]]) {
    let waker = {
        let mut state = state.borrow_mut();
        state.outgoing.extend(
            payloads
                .iter()
                .map(|payload| Bytes::copy_from_slice(payload)),
        );
        state.waker.take()
    };
    if let Some(waker) = waker {
        waker.wake();
    }
}

/// The payloads the hooks received.
fn received_datagrams(state: &Hooks) -> Vec<Bytes> {
    state.borrow().received.clone()
}

/// The result of a datagram end that has resolved.
fn end(future: impl Future<Output = Result<(), HttpError>>) -> Result<(), HttpError> {
    ready(poll(pin!(future)))
}

/// The error of a datagram end that failed.
fn end_error(future: impl Future<Output = Result<(), HttpError>>) -> HttpError {
    end(future).expect_err("the side ends with an error")
}

/// Checks that a datagram side is still open.
fn assert_open(future: impl Future<Output = Result<(), HttpError>>, what: &str) {
    assert!(poll(pin!(future)).is_pending(), "{what} is still open");
}

/// Polls a pending future with a waker that panics when the outcome wakes it.
fn wait_with_panicking_waker<F: Future>(future: Pin<&mut F>) {
    let waker = Waker::from(Arc::new(PanicsOnWake));
    assert!(
        future.poll(&mut Context::from_waker(&waker)).is_pending(),
        "the future is pending"
    );
}

/// Settings with datagrams on.
fn datagram_client_settings() -> H3ClientSettings {
    H3ClientSettings::builder()
        .enable_datagrams(true)
        .build()
        .unwrap()
}

/// Peer SETTINGS that offer Extended CONNECT and HTTP Datagrams.
fn datagram_peer_settings() -> Settings {
    let mut settings = offering_settings();
    settings.set(SettingId::H3_DATAGRAM, 1).unwrap();
    settings
}

impl Harness {
    /// Builds a harness with datagrams on, whose peer offered Extended CONNECT and
    /// HTTP Datagrams.
    fn offering_datagrams() -> Self {
        let mut harness = Self::with(datagram_client_settings());
        harness.event(ConnEvent::Connected);
        harness.receive(
            server_uni(0),
            &control_stream(&datagram_peer_settings()),
            false,
        );
        harness
    }

    /// Delivers received datagrams in one `DatagramsReadable` event.
    fn datagrams_readable(&mut self, datagrams: &[&[u8]]) {
        for datagram in datagrams {
            self.conn
                .datagrams
                .push_back(Bytes::copy_from_slice(datagram));
        }
        self.event(ConnEvent::DatagramsReadable);
    }

    fn datagram(&mut self, datagram: &[u8]) {
        self.datagrams_readable(&[datagram]);
    }

    /// Calls the session's datagram poll once with `sink`.
    fn pull_datagrams(&mut self, sink: &mut FakeDatagramSink) -> Poll<()> {
        self.session()
            .core
            .poll_datagrams(&mut Context::from_waker(Waker::noop()), sink)
    }

    fn datagram_wakes(&self) -> usize {
        self.conn.datagram_wakes.load(Ordering::SeqCst)
    }

    /// Calls `poll_send` on `id` once, with a sink that takes at most `allowance` bytes.
    fn pull_once(&mut self, id: StreamId, allowance: usize) -> Poll<()> {
        let mut sink = FakeSink::new(allowance);
        let waker = self.conn.stream_waker_for(id);
        let poll = self
            .session()
            .core
            .poll_send(&mut Context::from_waker(&waker), id, &mut sink);
        let stream = self.conn.get(id);
        stream.sent.extend_from_slice(&sink.pushed);
        stream.finished |= sink.finished;
        poll
    }

    /// Submits `message` with datagram hooks and an upload that the returned producer
    /// writes. The upload does not end on its own, as a tunnel's does not.
    fn datagram_submission(
        &mut self,
        message: HttpMessage,
        state: &Hooks,
    ) -> (OwnedH3DatagramSubmission, HttpStreamSourceProducer) {
        self.datagram_submission_with(message, state, CancellationToken::never())
    }

    fn datagram_submission_with(
        &mut self,
        message: HttpMessage,
        state: &Hooks,
        cancellation: CancellationToken,
    ) -> (OwnedH3DatagramSubmission, HttpStreamSourceProducer) {
        let mut head = HttpHeaderEvent::new(message, false).unwrap();
        let body =
            HttpIngressBody::new(HttpStreamId::new(1), NoCallback, 1 << 20, Host::tokio()).unwrap();
        assert!(body.initialize_body_only(head.headers_mut(), false));
        let producer = body.producer();
        let submission = self
            .handle
            .reserve_request()
            .expect("the session has capacity")
            .submit_with_datagrams(head, body, cancellation, TestHooks(Rc::clone(state)));
        (submission, producer)
    }

    /// Commits an Extended CONNECT with datagram hooks, and returns its stream, response,
    /// upload producer and datagram ends.
    fn commit_datagrams(
        &mut self,
        state: &Hooks,
    ) -> (
        StreamId,
        OwnedH3ExclusiveResponse,
        HttpStreamSourceProducer,
        OwnedH3DatagramEnds,
    ) {
        let (submission, producer) = self.datagram_submission(extended_connect(), state);
        let OwnedH3DatagramSubmission { submission, ends } = submission;
        let mut submission = pin!(submission);
        self.poll_session();
        let response = ready(poll(submission.as_mut())).expect("the tunnel is committed");
        let id = client_bidi((response.stream.get() - 1) / 4);
        (id, response, producer, ends)
    }

    /// Commits an Extended CONNECT with datagram hooks and a [`ScriptedBody`], whose
    /// polls a test can script after the commit.
    fn commit_scripted_datagrams(
        &mut self,
        state: &Hooks,
    ) -> (
        StreamId,
        OwnedH3ExclusiveResponse,
        Rc<Script>,
        OwnedH3DatagramEnds,
    ) {
        let script = Rc::new(Script::default());
        let head = HttpHeaderEvent::new(extended_connect(), false).unwrap();
        let body = HttpSourceHolder::new(Box::new(ScriptedBody(Rc::clone(&script))));
        let tunnel = self
            .handle
            .reserve_request()
            .unwrap()
            .submit_with_datagrams(
                head,
                body,
                CancellationToken::never(),
                TestHooks(Rc::clone(state)),
            );
        let OwnedH3DatagramSubmission { submission, ends } = tunnel;
        let mut submission = pin!(submission);
        self.poll_session();
        let response = ready(poll(submission.as_mut())).expect("the tunnel is committed");
        let id = client_bidi((response.stream.get() - 1) / 4);
        (id, response, script, ends)
    }
}

#[test]
fn h3_datagram_is_advertised_only_with_datagrams_on_the_client() {
    let sent = |settings: H3ClientSettings| {
        let mut h = Harness::with(settings);
        h.event(ConnEvent::Connected);
        let (_, frames) = h.control();
        let [Frame::Settings(settings)] = frames.as_slice() else {
            panic!("the control stream holds SETTINGS: {frames:?}");
        };
        settings.clone()
    };
    assert_eq!(
        sent(datagram_client_settings()).get(SettingId::H3_DATAGRAM),
        Some(1)
    );
    assert_eq!(
        sent(H3ClientSettings::default()).get(SettingId::H3_DATAGRAM),
        None
    );
    let off = H3ClientSettings::builder()
        .enable_datagrams(true)
        .enable_datagrams(false)
        .build()
        .unwrap();
    assert_eq!(sent(off).get(SettingId::H3_DATAGRAM), None);

    // The base transport path raises a zero frame size and keeps a nonzero one. The exact
    // path takes the settings as they are, so a zero there is refused.
    let frame_size = |settings: H3ClientSettings| {
        settings
            .conn_options()
            .transport
            .expect("the settings set the transport")
            .max_datagram_frame_size()
    };
    assert_eq!(frame_size(datagram_client_settings()), 65_535);
    assert_eq!(frame_size(H3ClientSettings::default()), 0);
    let base = TransportConfig::builder()
        .max_datagram_frame_size(1234)
        .build()
        .unwrap();
    let settings = H3ClientSettings::builder()
        .enable_datagrams(true)
        .transport_base(base)
        .build()
        .unwrap();
    assert_eq!(frame_size(settings), 1234, "a nonzero base is kept");
    let exact = |frame| {
        TransportConfig::builder()
            .max_streams_bidi(0)
            .max_data(16 << 20)
            .max_datagram_frame_size(frame)
            .build()
            .unwrap()
    };
    assert_eq!(
        H3ClientSettings::builder()
            .enable_datagrams(true)
            .transport(exact(0))
            .build()
            .err(),
        Some(crate::H3ConfigError::OutOfRange {
            field: "transport.max_datagram_frame_size"
        })
    );
    let settings = H3ClientSettings::builder()
        .enable_datagrams(true)
        .transport(exact(1234))
        .build()
        .unwrap();
    assert_eq!(frame_size(settings), 1234);
}

/// A tunnel with datagram hooks waits for the peer's SETTINGS with what follows it,
/// and its hooks do not carry datagrams in either direction until the session has
/// staged the whole request head. The staging wakes the driver's datagram poll itself, and a
/// datagram that arrives then reaches the hooks before the final response head.
#[test]
fn a_datagram_tunnel_waits_for_settings_and_for_its_head() {
    let mut h = Harness::with(datagram_client_settings());
    let state = hooks();
    queue_datagrams(&state, &[b"\x00up"]);
    let (tunnel, _producer) = h.datagram_submission(extended_connect(), &state);
    let OwnedH3DatagramSubmission { submission, ends } = tunnel;
    let mut tunnel = pin!(submission);
    let mut last = pin!(h.submit(get("/b")));
    h.event(ConnEvent::Connected);
    assert!(poll(tunnel.as_mut()).is_pending(), "the tunnel waits");
    assert!(poll(last.as_mut()).is_pending(), "what follows it waits");
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 0, "the hooks are not polled early");

    h.receive(
        server_uni(0),
        &control_stream(&datagram_peer_settings()),
        false,
    );
    let response = ready(poll(tunnel.as_mut())).expect("the tunnel is committed");
    assert!(
        ready(poll(last.as_mut())).is_ok(),
        "the later request follows"
    );
    let id = client_bidi(0);
    assert_eq!((response.stream.get() - 1) / 4, 0);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(
        state.borrow().polls,
        0,
        "a head that is not staged does not reach the datagram poll"
    );
    assert!(sink.pushed.is_empty());
    // The stream is committed, so a peer can name it, but the head is not staged and
    // the session does not buffer what arrives for it.
    h.datagram(b"\x00early");
    assert!(
        received_datagrams(&state).is_empty(),
        "a datagram before the head is staged drops"
    );

    // Part of the head goes out, which is still not the head.
    let wakes = h.datagram_wakes();
    let _ = h.pull_once(id, 4);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 0, "half a head is not a head");
    assert_eq!(h.datagram_wakes(), wakes);
    h.datagram(b"\x00half");
    assert!(
        received_datagrams(&state).is_empty(),
        "a datagram for half a head drops too"
    );

    h.pull(id);
    assert_eq!(
        h.datagram_wakes(),
        wakes + 1,
        "staging the head wakes the driver's datagram poll"
    );
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 1);
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00\x00up")]);
    assert_eq!(
        sink.parts,
        [2],
        "the Quarter Stream ID is a part of its own"
    );
    assert_eq!(Some(sink.orders[0]), h.conn.get(id).order);
    assert_eq!(state.borrow().max_sizes, [1199]);
    // A response has not arrived. Datagrams do not wait for the 2xx in the session, since
    // holding them for it is the caller's choice.
    h.datagram(b"\x00down");
    assert_eq!(
        received_datagrams(&state),
        [Bytes::from_static(b"down")],
        "a datagram after the whole head is staged arrives before the final head"
    );
    assert_open(ends.send_ended(), "the send side");
    assert_open(ends.receive_ended(), "the receive side");
}

/// A header-only tunnel ends its upload with the head, and receiving is then the one
/// thing it can still do. The staged flag opens receiving, so it stays set even though
/// the datagram wake it fires turns out to be spurious.
#[test]
fn a_header_only_tunnel_keeps_receiving_datagrams() {
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let head = HttpHeaderEvent::new(extended_connect(), true).unwrap();
    let tunnel = h.handle.reserve_request().unwrap().submit_with_datagrams(
        head,
        HttpIngressBody::header_only(),
        CancellationToken::never(),
        TestHooks(Rc::clone(&state)),
    );
    let OwnedH3DatagramSubmission { submission, ends } = tunnel;
    let mut submission = pin!(submission);
    h.poll_session();
    let _response = ready(poll(submission.as_mut())).expect("the tunnel is committed");
    let id = client_bidi(0);
    h.pull(id);
    assert!(h.conn.get(id).finished, "the head and its FIN are staged");
    assert!(
        end(ends.send_ended()).is_ok(),
        "the FIN is a clean send end"
    );
    assert_open(ends.receive_ended(), "the receive side");
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 0, "the send side has ended");
    h.datagram(b"\x00down");
    assert_eq!(
        received_datagrams(&state),
        [Bytes::from_static(b"down")],
        "receiving goes on while the response is open"
    );
}

/// SETTINGS that offer Extended CONNECT without datagrams, and a peer transport that
/// does not take DATAGRAM frames, refuse a tunnel with datagram hooks unprocessed. A tunnel
/// that did not pass hooks still commits, and the refusal does not wait for stream credit.
#[test]
fn datagrams_the_peer_did_not_offer_are_refused_unprocessed() {
    for (what, settings, transport) in [
        ("absent", offering_settings(), 1200),
        (
            "zero",
            {
                let mut settings = offering_settings();
                settings.set(SettingId::H3_DATAGRAM, 0).unwrap();
                settings
            },
            1200,
        ),
        ("no frames", datagram_peer_settings(), 0),
    ] {
        let mut h = Harness::with(datagram_client_settings());
        h.conn.max_datagram_size = transport;
        let state = hooks();
        let (tunnel, _producer) = h.datagram_submission(extended_connect(), &state);
        let OwnedH3DatagramSubmission { submission, ends } = tunnel;
        let mut tunnel = pin!(submission);
        let mut last = pin!(h.submit(get("/b")));
        h.event(ConnEvent::Connected);
        h.receive(server_uni(0), &control_stream(&settings), false);

        let error = ready(poll(tunnel.as_mut()))
            .err()
            .expect("the tunnel is refused");
        assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM, "{what}");
        let failure = failure_of(&error);
        assert_eq!(
            (
                failure.kind(),
                failure.scope(),
                failure.initiator(),
                failure.code()
            ),
            (
                H3FailureKind::DatagramsNotOffered,
                H3FailureScope::Stream,
                Initiator::Local,
                None
            ),
            "{what}"
        );
        assert!(tunnel.request_unprocessed(), "{what}");
        assert_eq!(tunnel.sequence_number(), Some(0), "{what}");
        for side in [
            end_error(ends.send_ended()),
            end_error(ends.receive_ended()),
        ] {
            assert_eq!(
                failure_of(&side).kind(),
                H3FailureKind::DatagramsNotOffered,
                "{what}: both ends carry the refusal"
            );
        }
        let last = ready(poll(last.as_mut())).expect("the later request is committed");
        assert_eq!(last.control.sequence_number(), Some(0), "{what}");
        assert_eq!(h.requests_opened(), 1, "{what}");
        assert_eq!(h.closed(), None, "{what}");

        // The same tunnel without hooks commits on the same connection.
        if transport > 0 {
            let mut plain = pin!(h.submit(extended_connect()));
            h.poll_session();
            assert!(ready(poll(plain.as_mut())).is_ok(), "{what}");
        }
    }

    // Extended CONNECT itself still comes first, since the peer did not offer the tunnel.
    let mut h = Harness::with(datagram_client_settings());
    let state = hooks();
    let (tunnel, _producer) = h.datagram_submission(extended_connect(), &state);
    let mut tunnel = pin!(tunnel.submission);
    h.event(ConnEvent::Connected);
    h.receive(server_uni(0), &control_stream(&Settings::new()), false);
    let error = ready(poll(tunnel.as_mut())).err().expect("refused");
    assert_eq!(
        failure_of(&error).kind(),
        H3FailureKind::ExtendedConnectNotOffered
    );

    // Without stream credit, a tunnel at the front of the queue still fails as soon as the
    // SETTINGS are in.
    let mut h = Harness::with(datagram_client_settings());
    h.conn.bi_limit = 0;
    let state = hooks();
    let (tunnel, _producer) = h.datagram_submission(extended_connect(), &state);
    let OwnedH3DatagramSubmission { submission, ends } = tunnel;
    let mut tunnel = pin!(submission);
    let mut last = pin!(h.submit(get("/b")));
    h.event(ConnEvent::Connected);
    assert!(poll(tunnel.as_mut()).is_pending());
    h.receive(server_uni(0), &control_stream(&offering_settings()), false);
    let error = ready(poll(tunnel.as_mut())).err().expect("refused");
    assert_eq!(
        failure_of(&error).kind(),
        H3FailureKind::DatagramsNotOffered
    );
    assert!(tunnel.request_unprocessed());
    assert_eq!(
        failure_of(&end_error(ends.send_ended())).kind(),
        H3FailureKind::DatagramsNotOffered
    );
    assert!(
        poll(last.as_mut()).is_pending(),
        "the GET still waits for credit"
    );
    assert_eq!(h.requests_opened(), 0);
    h.conn.bi_limit = 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    assert!(ready(poll(last.as_mut())).is_ok());
}

/// Hooks are a per-request choice that the request has to be able to carry. A GET, a plain
/// CONNECT and a connection with datagrams off fail the submission itself, which does not
/// mark the request unprocessed and does not hold what follows it.
#[test]
fn hooks_a_request_cannot_carry_fail_the_submission() {
    for (what, message) in [("a GET", get("/a")), ("a plain CONNECT", plain_connect())] {
        let mut h = Harness::offering_datagrams();
        let state = hooks();
        let (submission, _producer) = h.datagram_submission(message, &state);
        let OwnedH3DatagramSubmission { submission, ends } = submission;
        let mut submission = pin!(submission);
        let mut last = pin!(h.submit(get("/b")));
        h.poll_session();
        let error = ready(poll(submission.as_mut())).err().expect(what);
        assert_eq!(
            error.code(),
            HttpErrorCode::INVALID_STATE_TRANSITION,
            "{what}"
        );
        assert!(!submission.request_unprocessed(), "{what}");
        assert_eq!(end_error(ends.send_ended()).code(), error.code(), "{what}");
        assert_eq!(
            end_error(ends.receive_ended()).code(),
            error.code(),
            "{what}"
        );
        assert!(ready(poll(last.as_mut())).is_ok(), "{what}");
        assert_eq!(h.requests_opened(), 1, "{what}");
    }

    // The peer offered datagrams, but this connection did not turn them on.
    let mut h = Harness::new();
    let state = hooks();
    let (submission, _producer) = h.datagram_submission(extended_connect(), &state);
    let OwnedH3DatagramSubmission { submission, ends } = submission;
    let mut submission = pin!(submission);
    h.event(ConnEvent::Connected);
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the submission fails before the peer's SETTINGS matter");
    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
    assert!(!submission.request_unprocessed());
    assert!(end(ends.send_ended()).is_err());
    assert_eq!(h.requests_opened(), 0);
}

/// Datagrams route by Quarter Stream ID, nonzero ones included, and the session drains a
/// whole batch into the hooks. They go both ways before the response head too, since the
/// stream's sides are open and the caller decides when its tunnel may carry them.
#[test]
fn client_datagrams_route_to_their_tunnel_and_back() {
    let mut h = Harness::offering_datagrams();
    let (_get, _response) = h.commit(get("/a"));
    let state = hooks();
    let (id, response, _producer, _ends) = h.commit_datagrams(&state);
    assert_eq!(id, client_bidi(1), "the tunnel is stream 4");
    h.pull(id);

    // Quarter Stream ID 1, a context the session does not read, then the payload. Both
    // datagrams of the batch arrive, and they do not schedule a poll.
    let wakes = h.datagram_wakes();
    h.datagrams_readable(&[b"\x01\x00one", b"\x01\x00two"]);
    assert_eq!(
        received_datagrams(&state),
        [
            Bytes::from_static(b"\x00one"),
            Bytes::from_static(b"\x00two")
        ]
    );
    assert_eq!(
        h.datagram_wakes(),
        wakes,
        "a received datagram does not wake the driver"
    );
    assert!(h.conn.datagrams.is_empty(), "the batch is drained");

    queue_datagrams(&state, &[b"\x00up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x01\x00up")]);
    assert_eq!(state.borrow().max_sizes, [1199]);

    // A poll that waits registers its waker, and queueing a datagram fires it.
    let wakes = h.datagram_wakes();
    queue_datagrams(&state, &[b"again"]);
    assert_eq!(h.datagram_wakes(), wakes + 1);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed.len(), 2);

    // The tunnel still carries datagrams once its 2xx has arrived and been read.
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    h.datagram(b"\x01down");
    assert_eq!(received_datagrams(&state).len(), 3);
}

/// Only a request with datagram hooks gets them. An unknown stream, a GET, a plain
/// CONNECT, an Extended CONNECT without hooks and a stream that has closed all drop theirs
/// without a connection error, and they do not get a waker.
#[test]
fn client_datagrams_reach_only_requests_with_hooks() {
    let mut h = Harness::offering_datagrams();
    let (_get, _r) = h.commit(get("/a"));
    let (_plain, _r) = h.commit(plain_connect());
    let (_bare, _r) = h.commit(extended_connect());
    let state = hooks();
    let (id, response, producer, _ends) = h.commit_datagrams(&state);
    h.pull(id);
    assert_eq!(h.session().core.datagram_wakers(), 1);

    // Streams 0, 4 and 8 do not carry hooks, 12 is the tunnel, and 20 was never opened.
    h.datagrams_readable(&[
        b"\x00get",
        b"\x01connect",
        b"\x02bare",
        b"\x05unknown",
        b"\x03tunnel",
    ]);
    assert_eq!(received_datagrams(&state), [Bytes::from_static(b"tunnel")]);
    assert_eq!(h.closed(), None);

    // The tunnel ends and its stream closes, so its state leaves with the exchange.
    producer.body(bytes(b""), 0, true);
    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.session().core.datagram_wakers(), 0);
    assert_eq!(h.session().core.datagram_queue_len(), 0);
    h.datagram(b"\x03late");
    assert_eq!(received_datagrams(&state).len(), 1);
    assert_eq!(h.closed(), None);
}

/// A Quarter Stream ID that does not decode, or that runs past the largest stream, closes
/// the connection. With datagrams off the session drains and drops every datagram instead,
/// malformed ones included, so an exact transport that takes frames cannot fill its queue.
#[test]
fn a_malformed_quarter_stream_id_is_a_datagram_error_on_the_client() {
    for (datagram, closed) in [
        (&b"\xcf\xff\xff\xff\xff\xff\xff\xff\x00"[..], None),
        (
            &b"\xd0\x00\x00\x00\x00\x00\x00\x00\x00"[..],
            Some(H3ErrorCode::DATAGRAM_ERROR.as_u64()),
        ),
        (&b"\x40"[..], Some(H3ErrorCode::DATAGRAM_ERROR.as_u64())),
        (&b""[..], Some(H3ErrorCode::DATAGRAM_ERROR.as_u64())),
    ] {
        let mut h = Harness::offering_datagrams();
        h.datagram(datagram);
        assert_eq!(h.closed(), closed, "{datagram:02x?}");
    }

    let mut h = Harness::connected();
    h.datagrams_readable(&[b"\x00up", b"\x40", b""]);
    assert!(h.conn.datagrams.is_empty(), "the queue is drained");
    assert_eq!(h.closed(), None);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
}

/// Two tunnels take turns through the shared ready queue, with room for one datagram in
/// each driver poll. The tunnel a poll did not reach goes first in the next one.
/// Receiving keeps them apart as well, and a FIN that closes one tunnel's receive side
/// leaves the other receiving only its own datagrams.
#[test]
fn two_client_tunnels_take_turns_with_room_for_one_datagram() {
    let mut h = Harness::offering_datagrams();
    let mut tunnels = Vec::new();
    for payloads in [
        &[&b"a1"[..], b"a2", b"a3"][..],
        &[&b"b1"[..], b"b2", b"b3"][..],
    ] {
        let state = hooks();
        state.borrow_mut().burst = Some(1);
        let (id, response, producer, ends) = h.commit_datagrams(&state);
        h.pull(id);
        queue_datagrams(&state, payloads);
        tunnels.push((id, state, response, producer, ends));
    }
    // Each frame is 5 bytes: type, Length, Quarter Stream ID and two bytes.
    let mut pushed = Vec::new();
    for _ in 0..6 {
        let mut sink = FakeDatagramSink::new(1200, 5);
        let _ = h.pull_datagrams(&mut sink);
        pushed.extend(sink.pushed);
    }
    assert_eq!(
        pushed,
        [
            Bytes::from_static(b"\x00a1"),
            Bytes::from_static(b"\x01b1"),
            Bytes::from_static(b"\x00a2"),
            Bytes::from_static(b"\x01b2"),
            Bytes::from_static(b"\x00a3"),
            Bytes::from_static(b"\x01b3"),
        ]
    );

    // Interleaved datagrams with distinct payloads reach only their own tunnel.
    for (id, ..) in &tunnels {
        let id = *id;
        h.receive(id, &headers_frame(OK), false);
    }
    h.datagrams_readable(&[
        b"\x00down-a1",
        b"\x01down-b1",
        b"\x00down-a2",
        b"\x01down-b2",
    ]);
    assert_eq!(
        received_datagrams(&tunnels[0].1),
        [
            Bytes::from_static(b"down-a1"),
            Bytes::from_static(b"down-a2")
        ]
    );
    assert_eq!(
        received_datagrams(&tunnels[1].1),
        [
            Bytes::from_static(b"down-b1"),
            Bytes::from_static(b"down-b2")
        ]
    );

    // A FIN closes the first tunnel's receive side. The second keeps receiving, and
    // it does not take the first tunnel's late datagram.
    h.receive(tunnels[0].0, &[], true);
    assert!(
        end(tunnels[0].4.receive_ended()).is_ok(),
        "the FIN is the first tunnel's clean receive end"
    );
    assert_open(tunnels[1].4.receive_ended(), "the second tunnel");
    h.datagrams_readable(&[b"\x00late-a", b"\x01down-b3"]);
    assert_eq!(received_datagrams(&tunnels[0].1).len(), 2);
    assert_eq!(
        received_datagrams(&tunnels[1].1),
        [
            Bytes::from_static(b"down-b1"),
            Bytes::from_static(b"down-b2"),
            Bytes::from_static(b"down-b3")
        ]
    );
    drop(tunnels);
}

/// The sink an exchange pushes through deducts the Quarter Stream ID, refuses what is too
/// long without wedging the tunnel, and maps the transport's refusals. A full sink keeps
/// the exchange queued until it has room.
#[test]
fn the_client_sink_bounds_a_datagram_and_keeps_a_full_one_queued() {
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, _ends) = h.commit_datagrams(&state);
    h.pull(id);
    let longest = vec![7u8; 1199];
    queue_datagrams(&state, &[&vec![7u8; 1200], &longest, b"after"]);
    let mut sink = FakeDatagramSink::new(1200, 1 << 20);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().errors, [DatagramPushError::TooLarge]);
    assert_eq!(
        sink.pushed.len(),
        2,
        "an oversized datagram does not wedge the tunnel"
    );
    assert_eq!(sink.pushed[0].len(), 1200);

    for (refusal, error) in [
        (DatagramError::TooLarge, DatagramPushError::TooLarge),
        (DatagramError::TooManyParts, DatagramPushError::TooLarge),
        (DatagramError::Unsupported, DatagramPushError::Closed),
        (DatagramError::Closed, DatagramPushError::Closed),
    ] {
        sink.refusal = Some(refusal);
        queue_datagrams(&state, &[b"x"]);
        let _ = h.pull_datagrams(&mut sink);
        assert_eq!(state.borrow().errors.last(), Some(&error), "{refusal:?}");
    }
    sink.refusal = None;

    // Room for one small frame: the second push finds the sink full and keeps its datagram.
    queue_datagrams(&state, &[b"a1", b"a2"]);
    let mut sink = FakeDatagramSink::new(1200, 5);
    assert!(h.pull_datagrams(&mut sink).is_ready());
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00a1")]);
    assert_eq!(state.borrow().errors.last(), Some(&DatagramPushError::Full));
    assert_eq!(h.session().core.datagram_queue_len(), 1);
    sink.allowance = 4096;
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed.len(), 2);

    // A sink that does not take datagrams at all leaves the queue where it stands.
    queue_datagrams(&state, &[b"held"]);
    let polls = state.borrow().polls;
    let mut sink = FakeDatagramSink::new(0, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, polls);
    assert_eq!(h.session().core.datagram_queue_len(), 1);
}

/// Datagrams follow each side of the stream on its own. An upload FIN ends sending and
/// leaves receiving open, a response FIN does the reverse, and STOP_SENDING takes the send
/// side away while the response stays open, which is the case a single closed flag misses.
#[test]
fn client_datagrams_follow_the_open_sides_of_the_stream() {
    // The upload ends first.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    producer.body(bytes(b"up"), 0, true);
    h.pull(id);
    assert!(end(ends.send_ended()).is_ok(), "a FIN is a clean send end");
    assert_open(ends.receive_ended(), "the receive side");
    let polls = state.borrow().polls;
    queue_datagrams(&state, &[b"late"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(
        state.borrow().polls,
        polls,
        "the hooks are not polled again"
    );
    assert!(sink.pushed.is_empty());
    h.datagram(b"\x00still down");
    assert_eq!(received_datagrams(&state).len(), 1, "receiving goes on");

    // The response ends first, with a whole tunnel response.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    let mut wire = headers_frame(OK);
    wire.extend(data_frame(b"down"));
    h.receive(id, &wire, true);
    assert!(
        end(ends.receive_ended()).is_ok(),
        "a FIN is a clean receive end"
    );
    assert_open(ends.send_ended(), "the send side");
    h.datagram(b"\x00late");
    assert!(
        received_datagrams(&state).is_empty(),
        "later datagrams drop"
    );
    queue_datagrams(&state, &[b"still up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00still up")]);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    assert_eq!(reader.chunk(100), (b"down".to_vec(), true));

    // STOP_SENDING takes only the send side, and the end carries the peer's raw code.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    let code = H3ErrorCode::EXCESSIVE_LOAD;
    h.conn.get(id).peer_stopped = Some(code.as_u64());
    h.ready_edge(id, StreamReady::Stopped { code: app(code) });
    let error = end_error(ends.send_ended());
    let failure = failure_of(&error);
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
            Some(code.as_u64())
        )
    );
    assert_open(ends.receive_ended(), "the response");
    let polls = state.borrow().polls;
    queue_datagrams(&state, &[b"late"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, polls);
    h.datagram(b"\x00down");
    assert_eq!(received_datagrams(&state).len(), 1);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200, "the response stayed open");

    // A FIN before the final head fails only the receive side.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &[], true);
    assert_eq!(
        end_error(ends.receive_ended()).code(),
        HttpErrorCode::PROTOCOL_ERROR
    );
    assert_open(ends.send_ended(), "the send side");
    queue_datagrams(&state, &[b"up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed.len(), 1);
}

/// A non-2xx answer is an ordinary response, and datagrams still follow the stream's sides
/// rather than the status: one moves in each direction while the 403 is still open, and
/// only its FIN and the upload's FIN end them. The caller reads the head and decides what
/// its tunnel may do.
#[test]
fn a_non_2xx_answer_ends_datagrams_only_with_its_stream() {
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    let mut wire = headers_frame(&[(":status", "403"), ("content-length", "2")]);
    wire.extend(data_frame(b"no"));
    h.receive(id, &wire, false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 403);
    assert_open(ends.receive_ended(), "the receive side");
    assert_open(ends.send_ended(), "the send side");
    h.datagram(b"\x00down");
    assert_eq!(
        received_datagrams(&state),
        [Bytes::from_static(b"down")],
        "a datagram arrives while the 403 is open"
    );
    queue_datagrams(&state, &[b"up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(
        sink.pushed,
        [Bytes::from_static(b"\x00up")],
        "a datagram goes out while the 403 is open"
    );
    h.receive(id, &[], true);
    assert!(end(ends.receive_ended()).is_ok());
    assert_open(ends.send_ended(), "the upload");
    producer.body(bytes(b""), 0, true);
    h.pull(id);
    assert!(end(ends.send_ended()).is_ok());
    assert_eq!(h.closed(), None);
}

/// Every way a tunnel can end resolves both ends, with the failure the session computed for
/// the request. A side that ended cleanly first keeps its clean end.
#[test]
fn resets_goaway_close_and_session_drop_end_a_datagram_tunnel() {
    // A peer reset ends both sides with its raw code.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::CONNECT_ERROR),
            final_size: 0,
        },
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        let failure = failure_of(&error);
        assert_eq!(
            (failure.kind(), failure.initiator(), failure.code()),
            (
                H3FailureKind::Stream,
                Initiator::Peer,
                Some(H3ErrorCode::CONNECT_ERROR.as_u64())
            )
        );
    }
    h.datagram(b"\x00late");
    assert!(received_datagrams(&state).is_empty());

    // A reset after the response FIN leaves the clean receive end alone.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::CONNECT_ERROR),
            final_size: 0,
        },
    );
    assert!(end(ends.receive_ended()).is_ok());
    assert!(end(ends.send_ended()).is_err());

    // A GOAWAY keeps an included tunnel carrying datagrams on the draining connection, and
    // ends an excluded one with the GOAWAY failure.
    let mut h = Harness::offering_datagrams();
    let kept = hooks();
    let (id, _response, _producer, kept_ends) = h.commit_datagrams(&kept);
    h.pull(id);
    let excluded = hooks();
    let (later, _response, _producer, excluded_ends) = h.commit_datagrams(&excluded);
    h.pull(later);
    h.receive(server_uni(0), &encoded(Frame::Goaway(4)), false);
    for error in [
        end_error(excluded_ends.send_ended()),
        end_error(excluded_ends.receive_ended()),
    ] {
        assert_eq!(failure_of(&error).kind(), H3FailureKind::Goaway);
    }
    assert_open(kept_ends.send_ended(), "the included tunnel");
    queue_datagrams(&kept, &[b"up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00up")]);
    h.datagram(b"\x00down");
    assert_eq!(received_datagrams(&kept).len(), 1);
    assert_eq!(h.closed(), None, "the tunnel keeps the connection open");

    // A peer close ends a live tunnel and a queued one with the close's failure.
    let mut h = Harness::offering_datagrams();
    h.conn.bi_limit = 1;
    let state = hooks();
    let (first, _producer) = h.datagram_submission(extended_connect(), &state);
    let queued_state = hooks();
    let (queued, _producer) = h.datagram_submission(extended_connect(), &queued_state);
    let OwnedH3DatagramSubmission { submission, ends } = first;
    let mut submission = pin!(submission);
    h.poll_session();
    let _response = ready(poll(submission.as_mut())).expect("the first tunnel commits");
    h.pull(client_bidi(0));
    let queued_ends = queued.ends;
    let mut queued_submission = pin!(queued.submission);
    assert!(
        poll(queued_submission.as_mut()).is_pending(),
        "the second waits for credit"
    );
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::INTERNAL_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Peer,
    });
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        let failure = failure_of(&error);
        assert_eq!(
            (failure.scope(), failure.initiator(), failure.code()),
            (
                H3FailureScope::Connection,
                Initiator::Peer,
                Some(H3ErrorCode::INTERNAL_ERROR.as_u64())
            )
        );
    }
    assert!(end(queued_ends.send_ended()).is_err());
    assert!(end(queued_ends.receive_ended()).is_err());
    assert!(ready(poll(queued_submission.as_mut())).is_err());
    assert!(queued_submission.request_unprocessed());

    // A dropped session resolves a live tunnel and a tunnel still queued behind stream
    // credit, so a caller does not wait on a pending future.
    let mut h = Harness::with(datagram_client_settings());
    h.conn.bi_limit = 1;
    let state = hooks();
    let (first, _producer) = h.datagram_submission(extended_connect(), &state);
    let queued_state = hooks();
    let (queued, _producer) = h.datagram_submission(extended_connect(), &queued_state);
    h.event(ConnEvent::Connected);
    h.receive(
        server_uni(0),
        &control_stream(&datagram_peer_settings()),
        false,
    );
    let OwnedH3DatagramSubmission { submission, ends } = first;
    let mut submission = pin!(submission);
    let _response = ready(poll(submission.as_mut())).expect("the first tunnel commits");
    let OwnedH3DatagramSubmission {
        submission: queued_submission,
        ends: queued_ends,
    } = queued;
    let mut queued_submission = pin!(queued_submission);
    assert!(poll(queued_submission.as_mut()).is_pending());
    drop(h.session.take());
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
        end_error(queued_ends.send_ended()),
        end_error(queued_ends.receive_ended()),
    ] {
        assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
    }
    assert!(ready(poll(queued_submission.as_mut())).is_err());
    assert!(queued_submission.request_unprocessed());
}

/// Local endings carry the cause the caller selected, and a stream that closes with its
/// upload still open ends the send side rather than leaving the future pending.
#[test]
fn local_cancellation_and_a_closed_stream_end_datagrams() {
    // Cancelling the request resets the stream and ends both sides with that cause.
    let mut h = Harness::offering_datagrams();
    let cancellation = CancellationSource::new();
    let state = hooks();
    let (submission, _producer) =
        h.datagram_submission_with(extended_connect(), &state, cancellation.token());
    let OwnedH3DatagramSubmission { submission, ends } = submission;
    let mut submission = pin!(submission);
    h.poll_session();
    let _response = ready(poll(submission.as_mut())).expect("committed");
    h.pull(client_bidi(0));
    cancellation.request_cancellation();
    h.poll_session();
    assert_eq!(
        h.conn.get(client_bidi(0)).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::CORO_CANCELLED
    );
    assert_eq!(
        end_error(ends.receive_ended()).code(),
        HttpErrorCode::CORO_CANCELLED
    );

    // Cancelling the connection ends its tunnels with the connection's failure.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.handle.cancel();
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()));
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::CORO_CANCELLED
    );
    assert_eq!(
        failure_of(&end_error(ends.receive_ended())).scope(),
        H3FailureScope::Connection
    );

    // The response ended cleanly and the stream then closed with the upload open.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    h.ready_edge(id, StreamReady::Closed);
    assert!(end(ends.receive_ended()).is_ok());
    let error = end_error(ends.send_ended());
    assert_eq!(error.code(), HttpErrorCode::STREAM_CLOSED);
    assert_eq!(failure_of(&error).kind(), H3FailureKind::Stream);
    assert_eq!(
        error.message(),
        b"HTTP/3 stream closed before its upload ended",
        "the send end describes the upload, not the response that ended cleanly"
    );

    // A tunnel whose reader stops reading resets, ends and all.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    drop(response);
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert!(end(ends.send_ended()).is_err());
    assert!(end(ends.receive_ended()).is_err());
}

/// An observer that cancels the connection inside `capacity_available`, which a refusal
/// runs, stops the commit queue where it stands. What follows the refused tunnel fails
/// unprocessed with the cancellation, as `cancel` promises, rather than committing on a
/// connection that is already cancelled.
#[test]
fn a_callback_that_cancels_the_connection_stops_the_commit_queue() {
    // The handle sits in a cell the test clears, since the session's observer holding its
    // own handle would keep the shared state alive for good.
    struct Cancels(Rc<RefCell<Option<OwnedH3UpstreamHandle>>>);
    impl OwnedUpstreamObserver for Cancels {
        fn capacity_available(&self) {
            if let Some(handle) = self.0.borrow().as_ref() {
                handle.cancel();
            }
        }
    }

    let mut h = Harness::with(datagram_client_settings());
    let state = hooks();
    let (tunnel, _producer) = h.datagram_submission(extended_connect(), &state);
    let OwnedH3DatagramSubmission { submission, ends } = tunnel;
    let mut tunnel = pin!(submission);
    let mut last = pin!(h.submit(get("/b")));
    let held = Rc::new(RefCell::new(Some(h.handle.clone())));
    h.handle
        .set_observer(Rc::new(Cancels(Rc::clone(&held))))
        .expect("the observer installs");
    h.event(ConnEvent::Connected);
    // The SETTINGS offer the tunnel but not its datagrams, so its refusal runs the observer.
    h.receive(server_uni(0), &control_stream(&offering_settings()), false);
    let error = ready(poll(tunnel.as_mut()))
        .err()
        .expect("the tunnel is refused");
    assert_eq!(
        failure_of(&error).kind(),
        H3FailureKind::DatagramsNotOffered
    );
    assert!(end(ends.send_ended()).is_err());
    let error = ready(poll(last.as_mut()))
        .err()
        .expect("the later request does not commit");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    assert!(last.request_unprocessed());
    assert_eq!(
        h.requests_opened(),
        0,
        "a stream did not open after the cancel"
    );
    assert!(
        h.closed().is_some(),
        "the connection closed in the same pass"
    );
    held.borrow_mut().take();
}

/// The datagram hooks run caller code too, so the session reads cancellation again at their
/// boundaries: a hook that cancels stops the rest of a received batch and the rest of a
/// datagram poll, and the session's next pass closes the connection.
#[test]
fn a_datagram_hook_that_cancels_stops_the_batch_and_the_poll() {
    // In a received batch, and the same event's service pass closes the connection.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    let handle = h.handle.clone();
    state.borrow_mut().on_received = Some(Rc::new(move || handle.cancel()));
    h.datagrams_readable(&[b"\x00one", b"\x00two"]);
    assert_eq!(
        received_datagrams(&state),
        [Bytes::from_static(b"one")],
        "the second datagram is drained, not delivered"
    );
    assert!(h.conn.datagrams.is_empty());
    assert!(h.closed().is_some());
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::CORO_CANCELLED
    );

    // In a poll, which does not have a transport to close the connection with. The poll
    // stops before the next tunnel and returns Pending, and the wake the cancel queued closes it.
    let mut h = Harness::offering_datagrams();
    let first = hooks();
    let (id, _response, _producer, _ends) = h.commit_datagrams(&first);
    h.pull(id);
    let second = hooks();
    let (later, _response, _producer, later_ends) = h.commit_datagrams(&second);
    h.pull(later);
    queue_datagrams(&second, &[b"b1"]);
    let handle = h.handle.clone();
    first.borrow_mut().on_poll = Some(Rc::new(move || {
        handle.cancel();
        Poll::Pending
    }));
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(first.borrow().polls, 1);
    assert_eq!(
        second.borrow().polls,
        0,
        "the poll did not reach a further tunnel"
    );
    assert!(sink.pushed.is_empty());
    h.poll_session();
    assert!(h.closed().is_some());
    assert!(end(later_ends.send_ended()).is_err());

    // A hook that cancels its own request loses the rest of the batch, and the session
    // resets the stream in the same pass.
    let mut h = Harness::offering_datagrams();
    let cancellation = CancellationSource::new();
    let state = hooks();
    let (submission, _producer) =
        h.datagram_submission_with(extended_connect(), &state, cancellation.token());
    let OwnedH3DatagramSubmission { submission, ends } = submission;
    let mut submission = pin!(submission);
    h.poll_session();
    let _response = ready(poll(submission.as_mut())).expect("committed");
    let id = client_bidi(0);
    h.pull(id);
    state.borrow_mut().on_received = Some(Rc::new(move || {
        cancellation.request_cancellation();
    }));
    h.datagrams_readable(&[b"\x00one", b"\x00two"]);
    assert_eq!(received_datagrams(&state).len(), 1);
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
        "the service pass after the batch resets the request"
    );
    assert_eq!(
        end_error(ends.receive_ended()).code(),
        HttpErrorCode::CORO_CANCELLED
    );
    // A cancelled request is not polled for datagrams either.
    let polls = state.borrow().polls;
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, polls);
}

/// Requests without hooks do not allocate datagram state, even when the connection offers
/// datagrams, and a tunnel that passed hooks gets exactly one waker.
#[test]
fn requests_without_hooks_allocate_no_datagram_state() {
    let mut h = Harness::offering_datagrams();
    for _ in 0..20 {
        let (id, _response) = h.commit(get("/a"));
        h.pull(id);
        h.receive(id, &headers_frame(OK), true);
        h.ready_edge(id, StreamReady::Closed);
        assert_eq!(h.session().core.datagram_wakers(), 0);
    }
    let state = hooks();
    let (id, _response, _producer, _ends) = h.commit_datagrams(&state);
    assert_eq!(h.session().core.datagram_wakers(), 1);
    assert_eq!(
        h.session().core.datagram_queue_len(),
        0,
        "the tunnel queues when its head is staged, not when it commits"
    );
    h.pull(id);
    assert_eq!(h.session().core.datagram_queue_len(), 1);
}

/// A tunnel the session is about to reset does not carry more datagrams, whichever callback comes
/// first. Dropping the response source queues the stream for the session, but the driver
/// may poll datagrams before that pass runs.
#[test]
fn a_tunnel_whose_reader_stopped_carries_no_more_datagrams() {
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    drop(response);
    queue_datagrams(&state, &[b"up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 0);
    assert!(sink.pushed.is_empty());
    h.datagram(b"\x00down");
    assert!(received_datagrams(&state).is_empty());
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
        "the service pass after the batch resets the tunnel"
    );
    assert!(end(ends.send_ended()).is_err());
}

/// Submissions that never had a stream still resolve both ends: admission was already
/// closed, the caller dropped the submission, its token fired, or its head was malformed.
#[test]
fn a_datagram_submission_without_a_stream_always_ends() {
    // The reservation predates the drain, so the submission reaches a closed admission.
    let h = Harness::offering_datagrams();
    let state = hooks();
    let reservation = h.handle.reserve_request().unwrap();
    h.handle.close_when_idle().unwrap();
    let mut head = HttpHeaderEvent::new(extended_connect(), false).unwrap();
    let body =
        HttpIngressBody::new(HttpStreamId::new(1), NoCallback, 1 << 20, Host::tokio()).unwrap();
    assert!(body.initialize_body_only(head.headers_mut(), false));
    let submission =
        reservation.submit_with_datagrams(head, body, CancellationToken::never(), TestHooks(state));
    assert!(end(submission.ends.send_ended()).is_err());
    assert!(end(submission.ends.receive_ended()).is_err());
    let mut submission = pin!(submission.submission);
    assert!(ready(poll(submission.as_mut())).is_err());
    assert!(submission.request_unprocessed());

    let mut h = Harness::with(datagram_client_settings());
    let state = hooks();
    let (dropped, _producer) = h.datagram_submission(extended_connect(), &state);
    let ends = dropped.ends.clone();
    drop(dropped.submission);
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::CORO_CANCELLED
    );
    assert!(end(ends.receive_ended()).is_err());

    let mut h = Harness::offering_datagrams();
    let cancellation = CancellationSource::new();
    let state = hooks();
    let (submission, _producer) =
        h.datagram_submission_with(extended_connect(), &state, cancellation.token());
    cancellation.request_cancellation();
    h.poll_session();
    assert_eq!(
        end_error(submission.ends.send_ended()).code(),
        HttpErrorCode::CORO_CANCELLED
    );

    let mut h = Harness::offering_datagrams();
    let mut malformed = extended_connect();
    malformed.set_upgrade_protocol(b"web socket");
    let state = hooks();
    let (submission, _producer) = h.datagram_submission(malformed, &state);
    h.poll_session();
    assert_eq!(
        end_error(submission.ends.send_ended()).code(),
        HttpErrorCode::HEADER_PARSE_ERROR
    );
    assert_eq!(
        end_error(submission.ends.receive_ended()).code(),
        HttpErrorCode::HEADER_PARSE_ERROR
    );
}

/// A head callback that cancels its own request runs before the stream has a cell to queue
/// through. The commit queues the stream itself, so the next session pass resets the tunnel
/// and ends its datagrams instead of leaving it live until a stream edge. A stream pull in
/// between does not stage the head or a clean FIN, for a tunnel with an upload and a
/// header-only one, and the tunnel does not queue for datagrams.
#[test]
fn a_head_callback_that_cancels_its_tunnel_still_resets_it() {
    for header_only in [false, true] {
        let mut h = Harness::offering_datagrams();
        let state = hooks();
        let held: Rc<RefCell<Option<OwnedH3ExclusiveSubmission>>> = Rc::default();
        let mut head = HttpHeaderEvent::new(extended_connect(), header_only).unwrap();
        let body = if header_only {
            HttpIngressBody::header_only()
        } else {
            let body =
                HttpIngressBody::new(HttpStreamId::new(1), NoCallback, 1 << 20, Host::tokio())
                    .unwrap();
            assert!(body.initialize_body_only(head.headers_mut(), false));
            body
        };
        let callback_held = Rc::clone(&held);
        head.set_egress_headers_callback(move |_| {
            if let Some(submission) = callback_held.borrow().as_ref() {
                submission.cancel(HttpError::with_message(
                    HttpErrorCode::CANCEL,
                    b"the tunnel is not wanted",
                ));
            }
        });
        let tunnel = h.handle.reserve_request().unwrap().submit_with_datagrams(
            head,
            body,
            CancellationToken::never(),
            TestHooks(Rc::clone(&state)),
        );
        let ends = tunnel.ends.clone();
        *held.borrow_mut() = Some(tunnel.submission);
        h.poll_session();
        // The driver can pull the stream before the pass that resets it.
        h.pull(client_bidi(0));
        let stream = h.conn.get(client_bidi(0));
        assert!(
            stream.sent.is_empty() && !stream.finished,
            "a cancelled tunnel does not stage its head or a FIN, header_only={header_only}"
        );
        assert_open(ends.send_ended(), "the send side");
        assert_eq!(
            h.session().core.datagram_queue_len(),
            0,
            "the tunnel does not queue for datagrams, header_only={header_only}"
        );
        h.poll_session();
        assert_eq!(
            h.conn.get(client_bidi(0)).reset,
            Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            "header_only={header_only}"
        );
        assert_eq!(
            end_error(ends.send_ended()).code(),
            HttpErrorCode::CANCEL,
            "the cancellation ends the send side, not a clean FIN, header_only={header_only}"
        );
        assert_eq!(
            end_error(ends.receive_ended()).code(),
            HttpErrorCode::CANCEL,
            "header_only={header_only}"
        );
        held.borrow_mut().take();
    }
}

/// A waker that panics does not turn an ending the session already selected into a lost
/// session. Each terminal transition finishes its outcomes and cleanup first, and the
/// panic still reaches the caller after that teardown.
#[test]
fn a_panicking_waker_does_not_replace_a_selected_datagram_failure() {
    // The submission's waiter panics during a capability refusal. Both ends still
    // carry the refusal, and the submission reports it too.
    let mut h = Harness::with(datagram_client_settings());
    h.event(ConnEvent::Connected);
    let state = hooks();
    let (tunnel, _producer) = h.datagram_submission(extended_connect(), &state);
    let OwnedH3DatagramSubmission { submission, ends } = tunnel;
    let mut tunnel = pin!(submission);
    wait_with_panicking_waker(tunnel.as_mut());
    assert!(
        panic::catch_unwind(AssertUnwindSafe(|| {
            h.receive(server_uni(0), &control_stream(&offering_settings()), false);
        }))
        .is_err(),
        "the waker's panic propagates after the refusal"
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(
            failure_of(&error).kind(),
            H3FailureKind::DatagramsNotOffered
        );
    }
    let error = ready(poll(tunnel.as_mut()))
        .err()
        .expect("the tunnel is refused");
    assert_eq!(
        failure_of(&error).kind(),
        H3FailureKind::DatagramsNotOffered
    );

    // The send end's waiter panics during the same refusal, which is the ordering
    // inside `end_both`. The drop fallback uses that same method, and a normal call
    // graph does not reach the drop before the session selects an ending.
    let mut h = Harness::with(datagram_client_settings());
    h.event(ConnEvent::Connected);
    let state = hooks();
    let (tunnel, _producer) = h.datagram_submission(extended_connect(), &state);
    let OwnedH3DatagramSubmission { submission, ends } = tunnel;
    let mut tunnel = pin!(submission);
    let mut send_ended = pin!(ends.send_ended());
    wait_with_panicking_waker(send_ended.as_mut());
    assert!(
        panic::catch_unwind(AssertUnwindSafe(|| {
            h.receive(server_uni(0), &control_stream(&offering_settings()), false);
        }))
        .is_err(),
        "the waker's panic propagates after the refusal"
    );
    assert_eq!(
        failure_of(&end_error(ends.receive_ended())).kind(),
        H3FailureKind::DatagramsNotOffered,
        "the receive end keeps the refusal"
    );
    let error = ready(poll(send_ended.as_mut())).expect_err("the send side fails");
    assert_eq!(
        failure_of(&error).kind(),
        H3FailureKind::DatagramsNotOffered
    );
    assert!(ready(poll(tunnel.as_mut())).is_err());

    // A panicking waker among queued cancellations does not leave a cancelled sibling
    // pending, and each tunnel keeps the cause its caller selected.
    let mut h = Harness::with(datagram_client_settings());
    let first_state = hooks();
    let (first, _producer) = h.datagram_submission(extended_connect(), &first_state);
    let second_state = hooks();
    let (second, _producer) = h.datagram_submission(extended_connect(), &second_state);
    first.submission.cancel(HttpError::with_message(
        HttpErrorCode::CANCEL,
        b"the first tunnel is not wanted",
    ));
    second.submission.cancel(HttpError::with_message(
        HttpErrorCode::READ_TIMEOUT,
        b"the second tunnel stalled",
    ));
    let OwnedH3DatagramSubmission {
        submission,
        ends: first_ends,
    } = first;
    let mut first = pin!(submission);
    wait_with_panicking_waker(first.as_mut());
    let OwnedH3DatagramSubmission {
        submission: _second,
        ends: second_ends,
    } = second;
    assert!(
        panic::catch_unwind(AssertUnwindSafe(|| h.poll_session())).is_err(),
        "the waker's panic propagates after both cancellations"
    );
    assert_eq!(
        end_error(first_ends.send_ended()).code(),
        HttpErrorCode::CANCEL
    );
    assert_eq!(
        end_error(first_ends.receive_ended()).code(),
        HttpErrorCode::CANCEL
    );
    assert_eq!(
        end_error(second_ends.send_ended()).code(),
        HttpErrorCode::READ_TIMEOUT,
        "the sibling carries its own cause"
    );
    assert_eq!(
        end_error(second_ends.receive_ended()).code(),
        HttpErrorCode::READ_TIMEOUT
    );

    // A committed peer reset records the reset on the receive side even when the
    // send end's waiter panics first. A response FIN that landed before the reset
    // keeps its clean end.
    for clean in [false, true] {
        let mut h = Harness::offering_datagrams();
        let state = hooks();
        let (id, _response, _producer, ends) = h.commit_datagrams(&state);
        h.pull(id);
        h.receive(id, &headers_frame(OK), clean);
        let mut send_ended = pin!(ends.send_ended());
        wait_with_panicking_waker(send_ended.as_mut());
        assert!(
            panic::catch_unwind(AssertUnwindSafe(|| {
                h.ready_edge(
                    id,
                    StreamReady::Reset {
                        code: app(H3ErrorCode::CONNECT_ERROR),
                        final_size: 0,
                    },
                );
            }))
            .is_err(),
            "the waker's panic propagates after the reset, clean={clean}"
        );
        let error = ready(poll(send_ended.as_mut())).expect_err("the send side fails");
        assert_eq!(
            (failure_of(&error).kind(), failure_of(&error).code()),
            (
                H3FailureKind::Stream,
                Some(H3ErrorCode::CONNECT_ERROR.as_u64())
            ),
            "clean={clean}"
        );
        if clean {
            assert!(
                end(ends.receive_ended()).is_ok(),
                "the prior FIN stays clean"
            );
        } else {
            let error = end_error(ends.receive_ended());
            assert_eq!(
                (failure_of(&error).kind(), failure_of(&error).code()),
                (
                    H3FailureKind::Stream,
                    Some(H3ErrorCode::CONNECT_ERROR.as_u64())
                ),
                "the receive side records the reset"
            );
        }
    }
}

/// Hooks that return `Ready` without a successful push still get another poll. The
/// driver polls again at once only after a push, so the session wakes it and returns
/// `Pending`, unless the hook cancelled the connection.
#[test]
fn a_ready_hook_that_did_not_push_wakes_the_driver() {
    // A burst of zero with a payload queued.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    state.borrow_mut().burst = Some(0);
    let (id, _response, _producer, _ends) = h.commit_datagrams(&state);
    h.pull(id);
    queue_datagrams(&state, &[b"a1"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    let wakes = h.datagram_wakes();
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 1);
    assert!(sink.pushed.is_empty());
    assert_eq!(h.datagram_wakes(), wakes + 1, "the poll wakes the driver");
    assert_eq!(
        h.session().core.datagram_queue_len(),
        1,
        "the tunnel is queued again"
    );

    // The next poll does not need unrelated input, and a poll that pushes does not wake.
    state.borrow_mut().burst = None;
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 2);
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00a1")]);
    assert_eq!(h.datagram_wakes(), wakes + 1);

    // An oversized datagram refused before a small one that is still queued is not a
    // push either, so the same wake carries the small one out.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    state.borrow_mut().burst = Some(1);
    let (id, _response, _producer, _ends) = h.commit_datagrams(&state);
    h.pull(id);
    queue_datagrams(&state, &[&vec![7u8; 1200], b"small"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    let wakes = h.datagram_wakes();
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 1);
    assert_eq!(state.borrow().errors, [DatagramPushError::TooLarge]);
    assert!(sink.pushed.is_empty());
    assert_eq!(
        h.datagram_wakes(),
        wakes + 1,
        "a refused push still wakes the driver"
    );
    assert_eq!(h.session().core.datagram_queue_len(), 1);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00small")]);
    assert_eq!(h.datagram_wakes(), wakes + 1);

    // A hook that cancels the connection while returning `Ready` without pushing
    // does not get an extra datagram wake, and the poll does not reach a subsequent tunnel.
    let mut h = Harness::offering_datagrams();
    let first = hooks();
    let (id, _response, _producer, _ends) = h.commit_datagrams(&first);
    h.pull(id);
    let second = hooks();
    let (later, _response, _producer, later_ends) = h.commit_datagrams(&second);
    h.pull(later);
    queue_datagrams(&second, &[b"b1"]);
    let handle = h.handle.clone();
    first.borrow_mut().on_poll = Some(Rc::new(move || {
        handle.cancel();
        Poll::Ready(())
    }));
    let mut sink = FakeDatagramSink::new(1200, 4096);
    let wakes = h.datagram_wakes();
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(first.borrow().polls, 1);
    assert_eq!(second.borrow().polls, 0, "the poll stops subsequent hooks");
    assert!(sink.pushed.is_empty());
    assert_eq!(
        h.datagram_wakes(),
        wakes,
        "cancellation suppresses the extra datagram wake"
    );
    h.poll_session();
    assert!(
        h.closed().is_some(),
        "the next session pass closes the connection"
    );
    assert!(end(later_ends.send_ended()).is_err());
}

/// An upload failure starts in `poll_send` and finishes in a later service pass, since
/// a send sink cannot reset the stream. The tunnel does not carry datagrams in either
/// direction during that interval, and both still-open ends then carry the upload's
/// error.
#[test]
fn a_tunnel_whose_upload_failed_carries_no_more_datagrams() {
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    producer.body(bytes(b"part"), 0, false);
    h.pull(id);
    producer.abort(HttpErrorCode::READ_TIMEOUT, b"the upload stalled");
    // This pull records the failure and queues the stream. A service pass has not run yet.
    h.pull(id);
    assert_eq!(h.conn.get(id).reset, None, "the stream has not reset yet");
    assert_open(ends.send_ended(), "the send side");
    assert_open(ends.receive_ended(), "the receive side");

    queue_datagrams(&state, &[b"up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(
        state.borrow().polls,
        0,
        "the poll does not invoke the hooks"
    );
    assert!(sink.pushed.is_empty());

    // The received batch runs before the event's service pass, so this datagram lands
    // in the same interval. The pass that follows it resets the stream.
    h.datagram(b"\x00down");
    assert!(
        received_datagrams(&state).is_empty(),
        "a received datagram drops during the interval"
    );
    let stream = h.conn.get(id);
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::READ_TIMEOUT,
        "the send end carries the upload's error"
    );
    assert_eq!(
        end_error(ends.receive_ended()).code(),
        HttpErrorCode::READ_TIMEOUT,
        "the receive end carries it too, not a generic close"
    );
    let error = reader.body_failure().expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
}

/// A datagram poll that cancels its own request leaves the stream pull that follows
/// with a body ready and not to stage it. The reset in the next service pass owns the
/// ending, so a ready end of message does not turn into a clean FIN.
#[test]
fn a_datagram_hook_that_cancels_its_request_stops_the_stream_pull() {
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    let sent = h.conn.get(id).sent.len();
    assert!(sent > 0, "the head is staged while the tunnel is live");
    producer.body(bytes(b"up"), 0, true);
    // The request's own control selects the cause. A cancellation token would turn
    // the upload's next read into an error inside the transfer, which would hide
    // whether the session itself stops the pull.
    let control = response.control.clone();
    state.borrow_mut().on_poll = Some(Rc::new(move || {
        control.cancel(HttpError::new(HttpErrorCode::CANCEL));
        Poll::Pending
    }));
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 1);

    h.pull(id);
    let stream = h.conn.get(id);
    assert_eq!(
        (stream.sent.len(), stream.finished),
        (sent, false),
        "the pull after the cancellation does not stage the body or a FIN"
    );
    assert_open(ends.send_ended(), "the send side");
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert_eq!(end_error(ends.send_ended()).code(), HttpErrorCode::CANCEL);
    assert_eq!(
        end_error(ends.receive_ended()).code(),
        HttpErrorCode::CANCEL
    );
}

/// A body source that cancels during its own poll does not get what it returned staged,
/// whether it cancelled the request or the connection and whether the event was data
/// or the end of the message. The session does not poll the source again and it does
/// not record a clean send end. An error that the same poll returns keeps the upload's
/// error path, which the reset puts before the cancellation.
#[test]
fn an_upload_that_cancels_during_its_poll_does_not_stage_what_it_returned() {
    for connection in [false, true] {
        for eom in [false, true] {
            let mut h = Harness::offering_datagrams();
            let state = hooks();
            let (id, response, script, ends) = h.commit_scripted_datagrams(&state);
            h.pull(id);
            let sent = h.conn.get(id).sent.len();
            let polls = script.polls.get();
            let control = response.control.clone();
            let handle = h.handle.clone();
            *script.on_poll.borrow_mut() = Some(Rc::new(move || {
                if connection {
                    handle.cancel();
                } else {
                    control.cancel(HttpError::with_message(
                        HttpErrorCode::CANCEL,
                        b"the tunnel is not wanted",
                    ));
                }
            }));
            script.give(HttpBodyEvent::body(bytes(b"up"), eom));
            h.pull(id);
            let stream = h.conn.get(id);
            assert_eq!(
                (stream.sent.len(), stream.finished),
                (sent, false),
                "the returned event is discarded, connection={connection} eom={eom}"
            );
            assert_eq!(
                script.polls.get(),
                polls + 1,
                "the source is not polled again, connection={connection} eom={eom}"
            );
            assert_open(ends.send_ended(), "the send side");
            h.poll_session();
            if connection {
                assert_eq!(h.closed(), Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()));
                assert_eq!(
                    end_error(ends.send_ended()).code(),
                    HttpErrorCode::CORO_CANCELLED,
                    "eom={eom}"
                );
            } else {
                assert_eq!(
                    h.conn.get(id).reset,
                    Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
                    "eom={eom}"
                );
                assert_eq!(
                    end_error(ends.send_ended()).code(),
                    HttpErrorCode::CANCEL,
                    "the cancellation ends the send side, eom={eom}"
                );
                assert_eq!(
                    end_error(ends.receive_ended()).code(),
                    HttpErrorCode::CANCEL
                );
            }
        }
    }

    // The poll that cancels the request also fails the upload, and the upload's error
    // still wins the reset.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, script, ends) = h.commit_scripted_datagrams(&state);
    h.pull(id);
    let control = response.control.clone();
    *script.on_poll.borrow_mut() = Some(Rc::new(move || {
        control.cancel(HttpError::new(HttpErrorCode::CANCEL));
    }));
    script.give_error(HttpError::with_message(
        HttpErrorCode::READ_TIMEOUT,
        b"the upload stalled",
    ));
    h.pull(id);
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::READ_TIMEOUT,
        "an upload failure keeps its precedence over the cancellation"
    );
    assert_eq!(
        end_error(ends.receive_ended()).code(),
        HttpErrorCode::READ_TIMEOUT
    );
}

/// Cancelling the connection is a boundary for the work that a later callback would
/// otherwise start: control stream credit that arrives after it does not open the
/// control stream, and a stream edge does not run before the trailing service pass
/// closes the connection. A close still finishes a whole response, which is a
/// different event and keeps its own rule.
#[test]
fn a_cancelled_connection_does_not_open_its_control_stream_or_run_a_stream_edge() {
    // Control stream credit arrives after the cancellation.
    let mut h = Harness::new();
    h.conn.uni_limit = 0;
    h.event(ConnEvent::Connected);
    assert!(h.conn.streams.is_empty());
    h.handle.cancel();
    h.conn.uni_limit = 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Uni });
    assert!(
        !h.conn.streams.contains_key(&client_uni(0)),
        "the control stream does not open on a cancelled connection"
    );
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));

    // A readable edge does not parse the response that the transport holds.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.conn.receive(id, &headers_frame(OK));
    h.handle.cancel();
    h.ready_edge(id, StreamReady::Readable);
    assert_eq!(
        h.conn.get(id).consumed,
        0,
        "the edge does not read the stream"
    );
    assert_eq!(h.closed(), Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()));
    assert_eq!(
        end_error(ends.receive_ended()).code(),
        HttpErrorCode::CORO_CANCELLED
    );
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);

    // A reset edge does not replace the cancellation with the peer's code either.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.handle.cancel();
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::CONNECT_ERROR),
            final_size: 0,
        },
    );
    assert_eq!(
        h.conn.get(id).reset,
        None,
        "the edge does not reset the stream"
    );
    assert_eq!(h.closed(), Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()));
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
        assert_eq!(failure_of(&error).scope(), H3FailureScope::Connection);
    }
}

/// A 403 whose body does not match its content-length reports one error, not two:
/// the response source and both still-open datagram ends carry the same
/// `CONTENT_LENGTH_MISMATCH`, with the same typed failure, while the wire keeps
/// H3_MESSAGE_ERROR. An overlong body and a FIN that arrives short agree on that.
#[test]
fn a_content_length_mismatch_ends_datagrams_with_the_response_error() {
    for overlong in [true, false] {
        let mut h = Harness::offering_datagrams();
        let state = hooks();
        let (id, response, _producer, ends) = h.commit_datagrams(&state);
        h.pull(id);
        let length = if overlong { "2" } else { "5" };
        h.receive(
            id,
            &headers_frame(&[(":status", "403"), ("content-length", length)]),
            false,
        );
        let mut reader = Reader::new(response);
        assert_eq!(reader.status(), 403);
        h.receive(
            id,
            &data_frame(if overlong { b"no!" } else { b"no" }),
            !overlong,
        );

        let stream = h.conn.get(id);
        assert_eq!(
            stream.reset,
            Some(H3ErrorCode::MESSAGE_ERROR.as_u64()),
            "the wire code stays the message error, overlong={overlong}"
        );
        assert_eq!(
            stream.stop_sending,
            overlong.then_some(H3ErrorCode::MESSAGE_ERROR.as_u64()),
            "overlong={overlong}"
        );
        assert_eq!(h.closed(), None, "overlong={overlong}");
        let source = reader.body_failure().expect("the response fails");
        let shape = |error: &HttpError| {
            let failure = failure_of(error);
            (
                error.code(),
                failure.kind(),
                failure.scope(),
                failure.initiator(),
                failure.code(),
            )
        };
        assert_eq!(
            shape(&source),
            (
                HttpErrorCode::CONTENT_LENGTH_MISMATCH,
                H3FailureKind::Stream,
                H3FailureScope::Stream,
                Initiator::Local,
                Some(H3ErrorCode::MESSAGE_ERROR.as_u64()),
            ),
            "overlong={overlong}"
        );
        for side in [
            end_error(ends.send_ended()),
            end_error(ends.receive_ended()),
        ] {
            assert_eq!(
                shape(&side),
                shape(&source),
                "the ends agree with the response source, overlong={overlong}"
            );
        }
    }
}

/// A reader that stopped with a real code keeps that code on both datagram ends, and
/// the session does not invent a typed failure for a local ending. Stopping without a
/// code and dropping the source install `NO_ERROR`, so both keep `CANCEL` instead of
/// reporting that as an error. A stop while a body read is still pending ends the
/// tunnel in the same way, since the source reports that stop when it installs it and
/// defers only its completion.
#[test]
fn a_stopped_reader_ends_datagrams_with_its_own_error() {
    for (action, expected) in [
        (0, HttpErrorCode::READ_TIMEOUT),
        (1, HttpErrorCode::CANCEL),
        (2, HttpErrorCode::CANCEL),
    ] {
        let mut h = Harness::offering_datagrams();
        let state = hooks();
        let (id, response, _producer, ends) = h.commit_datagrams(&state);
        h.pull(id);
        h.receive(id, &headers_frame(OK), false);
        let mut reader = None;
        if action == 2 {
            drop(response);
        } else {
            let mut opened = Reader::new(response);
            assert_eq!(opened.status(), 200);
            let code = (action == 0).then_some(HttpErrorCode::READ_TIMEOUT);
            opened
                .owner
                .source()
                .expect("the source is owned")
                .producer()
                .stop_reading(code);
            reader = Some(opened);
        }
        h.poll_session();
        assert_eq!(
            h.conn.get(id).reset,
            Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            "the wire code does not change, action={action}"
        );
        for error in [
            end_error(ends.send_ended()),
            end_error(ends.receive_ended()),
        ] {
            assert_eq!(error.code(), expected, "action={action}");
            assert!(
                H3Failure::of(&error).is_none(),
                "a reader stop is a local ending, action={action}"
            );
        }
        drop(reader);
    }

    // A pending capsule read is the normal state of a tunnel task. The first empty
    // read suspends, and the second one waits, so the stop below defers the source's
    // completion until that read retires. The tunnel still stops carrying datagrams
    // at once, and the next service pass resets it with the reader's error.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    let event = ready(reader.body(u32::MAX)).unwrap();
    assert!(matches!(event.kind(), HttpBodyEventKind::Suspend(_)));
    drop(event);
    assert!(reader.body(u32::MAX).is_pending(), "the capsule read waits");
    reader
        .owner
        .source()
        .expect("the source is owned")
        .producer()
        .stop_reading(Some(HttpErrorCode::READ_TIMEOUT));
    assert_eq!(h.conn.get(id).reset, None, "the stream has not reset yet");
    let sent = h.conn.get(id).sent.len();
    producer.body(bytes(b"up"), 0, true);
    h.pull(id);
    assert_eq!(
        (h.conn.get(id).sent.len(), h.conn.get(id).finished),
        (sent, false),
        "the stream pull stages nothing further"
    );
    queue_datagrams(&state, &[b"up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 0, "the hooks are not polled");
    assert!(sink.pushed.is_empty());
    // The batch runs before the event's service pass, so the datagram drops in the
    // interval and the pass that follows it resets the stream.
    h.datagram(b"\x00down");
    assert!(received_datagrams(&state).is_empty());
    let stream = h.conn.get(id);
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(
            error.code(),
            HttpErrorCode::READ_TIMEOUT,
            "both ends resolve while the read is still retained"
        );
        assert!(H3Failure::of(&error).is_none());
    }
    // Only now does the retained read retire, with the same error.
    let error = ready(reader.body(u32::MAX))
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);

    // Dropping the source takes the same callback while its read is retained. The
    // source installs `NO_ERROR` for that drop, and the tunnel keeps `CANCEL`.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    drop(ready(reader.body(u32::MAX)).unwrap());
    assert!(reader.body(u32::MAX).is_pending());
    let mut retained = reader.body.take().expect("the read is retained");
    drop(reader);
    queue_datagrams(&state, &[b"up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(state.borrow().polls, 0, "the hooks are not polled");
    h.datagram(b"\x00down");
    assert!(received_datagrams(&state).is_empty());
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(
            error.code(),
            HttpErrorCode::CANCEL,
            "a dropped source does not report NO_ERROR as an error"
        );
    }
    let error = ready(poll(Pin::new(&mut retained)))
        .err()
        .expect("the retained read fails");
    assert_eq!(error.code(), HttpErrorCode::NO_ERROR);

    // A drain owner does not install an error when the source drops, so the tunnel goes on
    // while its read is retained. Stopping that drain installs `NO_ERROR` through the
    // same deferred callback, and only then does the tunnel reset, with `CANCEL`.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    let drain = reader
        .owner
        .source()
        .expect("the source is owned")
        .drain_on_drop();
    drop(ready(reader.body(u32::MAX)).unwrap());
    assert!(reader.body(u32::MAX).is_pending());
    let retained = reader.body.take().expect("the read is retained");
    drop(reader);
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        None,
        "the drain did not stop the tunnel"
    );
    h.datagram(b"\x00down");
    assert_eq!(received_datagrams(&state).len(), 1);
    assert_open(ends.receive_ended(), "the receive side");
    assert!(drain.stop_draining());
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::CANCEL);
    }
    drop(retained);
    drop(drain);
}

/// Teardown keeps a local ending that the session already has, under the precedence
/// the reset applies, instead of replacing it with the connection's error. The
/// connection's own outcome stays the connection error, a side that ended cleanly
/// first stays clean, and a reader that stopped after the response ended does not
/// take the upload with it.
#[test]
fn a_close_and_a_dropped_session_keep_the_local_ending() {
    // The response FIN lands, the caller cancels the request, and the peer's close
    // arrives before a session pass can reset the stream.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    let control = response.control.clone();
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    control.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::INTERNAL_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Peer,
    });
    assert!(end(ends.receive_ended()).is_ok(), "the FIN stays clean");
    let error = end_error(ends.send_ended());
    assert_eq!(
        error.code(),
        HttpErrorCode::READ_TIMEOUT,
        "the open side keeps the caller's cause"
    );
    assert!(H3Failure::of(&error).is_none());
    h.event(ConnEvent::Drained);
    let outcome = ready(poll(pin!(h.handle.closed()))).expect_err("the connection failed");
    let failure = failure_of(&outcome);
    assert_eq!(
        (failure.scope(), failure.initiator(), failure.code()),
        (
            H3FailureScope::Connection,
            Initiator::Peer,
            Some(H3ErrorCode::INTERNAL_ERROR.as_u64())
        ),
        "the connection's outcome stays the close"
    );

    // The upload fails after the FIN, and the session goes before the pass that would
    // have reset the stream.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    producer.abort(HttpErrorCode::READ_TIMEOUT, b"the upload stalled");
    h.pull(id);
    drop(h.session.take());
    assert!(end(ends.receive_ended()).is_ok(), "the FIN stays clean");
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::READ_TIMEOUT,
        "the upload's error wins over the lost session"
    );
    let outcome = ready(poll(pin!(h.handle.closed()))).expect_err("the session is lost");
    assert_eq!(failure_of(&outcome).kind(), H3FailureKind::SessionLost);

    // An open response whose reader stopped, with the session dropped before a pass.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    reader
        .owner
        .source()
        .expect("the source is owned")
        .producer()
        .stop_reading(Some(HttpErrorCode::READ_TIMEOUT));
    drop(h.session.take());
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
    }

    // A selected cause on an open response, and then the caller cancels the whole
    // connection before the pass that drains the queued stream.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    response
        .control
        .cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    h.handle.cancel();
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()));
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(
            error.code(),
            HttpErrorCode::READ_TIMEOUT,
            "the request's cause wins over the connection's cancellation"
        );
    }

    // The reader went after the response ended, so the upload still belongs to the
    // connection's ending rather than to the reader.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    drop(response);
    let sent = h.conn.get(id).sent.len();
    producer.body(bytes(b"still up"), 0, false);
    h.pull(id);
    assert!(
        h.conn.get(id).sent.len() > sent,
        "an upload goes on after a whole response, reader or not"
    );
    drop(h.session.take());
    assert!(end(ends.receive_ended()).is_ok(), "the FIN stays clean");
    let error = end_error(ends.send_ended());
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
}

/// STOP_SENDING with H3_REQUEST_REJECTED before any head rejects the whole tunnel,
/// not only its send side: both ends carry the peer's raw code, and the request is
/// unprocessed, so a caller can tell that a retry is safe.
#[test]
fn a_rejected_tunnel_before_its_head_ends_both_datagram_sides() {
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    let code = H3ErrorCode::REQUEST_REJECTED;
    h.conn.get(id).peer_stopped = Some(code.as_u64());
    h.ready_edge(id, StreamReady::Stopped { code: app(code) });
    assert!(
        response.control.request_unprocessed(),
        "the peer did not process the request"
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
        let failure = failure_of(&error);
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
                Some(code.as_u64())
            )
        );
    }
    let stream = h.conn.get(id);
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, cancelled));
    assert_eq!(h.closed(), None);
}

/// A hook that panics unwinds to the driver, which drops the session, and that drop
/// still resolves both ends. The poll hook panics through the taken ready queue, and
/// the receive hook panics through the batch that the event would have finished.
#[test]
fn a_panicking_datagram_hook_still_ends_the_tunnel_when_the_session_drops() {
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    queue_datagrams(&state, &[b"up"]);
    state.borrow_mut().on_poll = Some(Rc::new(|| panic!("the poll hook panics")));
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(
        panic::catch_unwind(AssertUnwindSafe(|| h.pull_datagrams(&mut sink))).is_err(),
        "the hook's panic reaches the driver"
    );
    assert_eq!(state.borrow().polls, 1);
    drop(h.session.take());
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::DROPPED);
        assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
    }

    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    state.borrow_mut().on_received = Some(Rc::new(|| panic!("the receive hook panics")));
    assert!(
        panic::catch_unwind(AssertUnwindSafe(
            || h.datagrams_readable(&[b"\x00one", b"\x00two"])
        ))
        .is_err(),
        "the hook's panic reaches the driver"
    );
    assert_eq!(received_datagrams(&state).len(), 1);
    drop(h.session.take());
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(failure_of(&error).kind(), H3FailureKind::SessionLost);
    }
}

/// A stream edge from the peer does not replace a local ending that the session
/// already has. The driver delivers the edge before the service pass that would have
/// reset the stream, so the edge itself runs that reset, with its wire code, and one
/// tunnel reports one cause on its response and on both ends. The peer's bookkeeping
/// still runs first: a rejection before any head marks the request unprocessed unless
/// the caller selected a cause, and the observer receives the peer's reset either way.
#[test]
fn a_peer_edge_keeps_the_local_ending_it_raced() {
    for stopped in [true, false] {
        for upload in [true, false] {
            let mut h = Harness::offering_datagrams();
            let state = hooks();
            let (id, response, producer, ends) = h.commit_datagrams(&state);
            h.pull(id);
            h.receive(id, &headers_frame(OK), false);
            let mut reader = Reader::new(response);
            assert_eq!(reader.status(), 200);
            let (expected, wire) = if upload {
                producer.abort(HttpErrorCode::CONNECT_ERROR, b"the tunnel broke");
                // This pull records the failure. A service pass has not run yet.
                h.pull(id);
                (HttpErrorCode::CONNECT_ERROR, H3ErrorCode::CONNECT_ERROR)
            } else {
                reader
                    .owner
                    .source()
                    .expect("the source is owned")
                    .producer()
                    .stop_reading(Some(HttpErrorCode::READ_TIMEOUT));
                (HttpErrorCode::READ_TIMEOUT, H3ErrorCode::REQUEST_CANCELLED)
            };
            assert_eq!(
                h.conn.get(id).reset,
                None,
                "stopped={stopped} upload={upload}"
            );
            assert_open(ends.send_ended(), "the send side");
            assert_open(ends.receive_ended(), "the receive side");
            let code = H3ErrorCode::EXCESSIVE_LOAD;
            if stopped {
                h.conn.get(id).peer_stopped = Some(code.as_u64());
                h.ready_edge(id, StreamReady::Stopped { code: app(code) });
            } else {
                h.ready_edge(
                    id,
                    StreamReady::Reset {
                        code: app(code),
                        final_size: 0,
                    },
                );
            }
            let stream = h.conn.get(id);
            assert_eq!(
                (stream.reset, stream.stop_sending),
                (Some(wire.as_u64()), Some(wire.as_u64())),
                "the local reset runs whole, stopped={stopped} upload={upload}"
            );
            for error in [
                end_error(ends.send_ended()),
                end_error(ends.receive_ended()),
            ] {
                assert_eq!(error.code(), expected, "stopped={stopped} upload={upload}");
                assert!(
                    H3Failure::of(&error).is_none(),
                    "the peer's raw code does not appear, stopped={stopped} upload={upload}"
                );
            }
            let error = reader.body_failure().expect("the response fails");
            assert_eq!(error.code(), expected, "stopped={stopped} upload={upload}");
            assert_eq!(h.closed(), None);
        }
    }

    // A rejection before any head, with an upload failure the session already has.
    // The peer still did not process the request, so the marking and the observer
    // keep their rules while the error stays the upload's.
    let mut h = Harness::offering_datagrams();
    let observed = observe(&h);
    let state = hooks();
    let (id, response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    producer.abort(HttpErrorCode::READ_TIMEOUT, b"the upload stalled");
    h.pull(id);
    let code = H3ErrorCode::REQUEST_REJECTED;
    h.conn.get(id).peer_stopped = Some(code.as_u64());
    h.ready_edge(id, StreamReady::Stopped { code: app(code) });
    assert!(
        response.control.request_unprocessed(),
        "the peer did not process the request"
    );
    assert_eq!(
        observed.take(),
        [format!(
            "peer reset 1 {}",
            HttpErrorCode::REFUSED_STREAM.as_u16()
        )]
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
    }
    observed.handle.take();

    // A cause the caller selected keeps the exclusion: that cancellation does not
    // become a retryable unprocessed request, and the observer still receives the reset.
    let mut h = Harness::offering_datagrams();
    let observed = observe(&h);
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    response
        .control
        .cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_REJECTED),
            final_size: 0,
        },
    );
    assert!(!response.control.request_unprocessed());
    assert_eq!(
        observed.take(),
        [format!(
            "peer reset 1 {}",
            HttpErrorCode::REFUSED_STREAM.as_u16()
        )]
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
    }
    observed.handle.take();

    // A side that ended cleanly first keeps its clean end, while the open side takes
    // the local error rather than the peer's.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, _response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    producer.abort(HttpErrorCode::CONNECT_ERROR, b"the tunnel broke");
    h.pull(id);
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::EXCESSIVE_LOAD),
            final_size: 0,
        },
    );
    assert!(end(ends.receive_ended()).is_ok(), "the FIN stays clean");
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::CONNECT_ERROR
    );

    // An ordinary request moves with tunnels, so its response keeps the upload's
    // error when the peer's reset arrives first.
    let mut h = Harness::connected();
    let (id, response, producer) = h.commit_upload(post("/upload"));
    h.pull(id);
    producer.abort(HttpErrorCode::READ_TIMEOUT, b"the upload stalled");
    h.pull(id);
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::EXCESSIVE_LOAD),
            final_size: 0,
        },
    );
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
    assert!(H3Failure::of(&error).is_none());
}

/// A GOAWAY does not replace a local ending on a stream it excludes, whether the
/// control stream delivers it on its own or a connection close carries it. Admission,
/// the unprocessed marking and the connection's own outcome keep their rules.
#[test]
fn a_goaway_keeps_the_local_ending_it_raced() {
    // The caller cancelled before any head, so the request is not unprocessed and it
    // does not take the GOAWAY's refusal either.
    let mut h = Harness::offering_datagrams();
    let observed = observe(&h);
    let state = hooks();
    let (id, response, _producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    response
        .control
        .cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    h.receive(server_uni(0), &encoded(Frame::Goaway(0)), false);
    assert!(!response.control.request_unprocessed());
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
        assert!(H3Failure::of(&error).is_none());
    }
    let error = ready(Reader::new(response).head())
        .err()
        .expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
    // Admission closed before the exchange ended, and the observer received the reset.
    assert!(h.handle.reserve_request().is_err());
    assert_eq!(h.handle.peer_goaway(), Some(HttpErrorCode::NO_ERROR));
    let log = observed.take();
    assert!(
        log.iter()
            .any(|event| event.starts_with("admission closed")),
        "{log:?}"
    );
    assert!(
        log.iter().any(|event| event.starts_with("peer reset 1")),
        "{log:?}"
    );
    observed.handle.take();

    // A tunnel whose upload failed keeps its error and its wire code.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    producer.abort(HttpErrorCode::CONNECT_ERROR, b"the tunnel broke");
    h.pull(id);
    assert_eq!(h.conn.get(id).reset, None, "the stream has not reset yet");
    h.receive(server_uni(0), &encoded(Frame::Goaway(0)), false);
    let stream = h.conn.get(id);
    let connect = Some(H3ErrorCode::CONNECT_ERROR.as_u64());
    assert_eq!(
        (stream.reset, stream.stop_sending),
        (connect, connect),
        "the tunnel keeps H3_CONNECT_ERROR on the wire"
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
        assert!(H3Failure::of(&error).is_none());
    }
    let error = reader.body_failure().expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);

    // A queued submission keeps the cause its caller selected when the GOAWAY closes
    // admission, while an included tunnel goes on carrying datagrams.
    let mut h = Harness::offering_datagrams();
    let kept = hooks();
    let (id, _response, _producer, kept_ends) = h.commit_datagrams(&kept);
    h.pull(id);
    let mut queued = pin!(h.submit(get("/queued")));
    queued.cancel(HttpError::new(HttpErrorCode::READ_TIMEOUT));
    h.receive(server_uni(0), &encoded(Frame::Goaway(4)), false);
    let error = ready(poll(queued.as_mut()))
        .err()
        .expect("the queued request fails");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
    assert!(!queued.request_unprocessed());
    assert_open(kept_ends.send_ended(), "the included tunnel");
    queue_datagrams(&kept, &[b"up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00up")]);

    // The close carries the GOAWAY: the control stream holds it without an edge, so
    // finishing what is readable acts on it before the reads and the teardown that
    // already kept a local ending. The connection's outcome stays the close.
    let mut h = Harness::offering_datagrams();
    let state = hooks();
    let (id, response, producer, ends) = h.commit_datagrams(&state);
    h.pull(id);
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    producer.abort(HttpErrorCode::CONNECT_ERROR, b"the tunnel broke");
    h.pull(id);
    h.conn.receive(server_uni(0), &encoded(Frame::Goaway(0)));
    h.event(ConnEvent::Closed {
        reason: CloseReason::Application {
            code: app(H3ErrorCode::INTERNAL_ERROR),
            reason: Bytes::new(),
        },
        initiator: Initiator::Peer,
    });
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::CONNECT_ERROR.as_u64())
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
        assert!(H3Failure::of(&error).is_none());
    }
    let error = reader.body_failure().expect("the response fails");
    assert_eq!(error.code(), HttpErrorCode::CONNECT_ERROR);
    h.event(ConnEvent::Drained);
    let outcome = ready(poll(pin!(h.handle.closed()))).expect_err("the connection failed");
    let failure = failure_of(&outcome);
    assert_eq!(
        (failure.scope(), failure.initiator(), failure.code()),
        (
            H3FailureScope::Connection,
            Initiator::Peer,
            Some(H3ErrorCode::INTERNAL_ERROR.as_u64())
        ),
        "the connection's outcome stays the close"
    );
}

/// The misuse check runs when the session reaches a submission at the front of the
/// queue. An ordinary head stays in place while stream credit is recorded as blocked,
/// so its check waits then, and it does not wait before a refused open or the credit
/// probe records that block. A tunnel behind an ordinary head waits in submission
/// order, whatever the blocked gate would do with it at the front.
#[test]
fn the_credit_gate_holds_an_ordinary_head_once_it_is_recorded_blocked() {
    // Reservations come first, since a peer that does not grant streams does not leave capacity
    // to reserve against. The handshake's credit probe records the block, and the
    // GET with hooks that follows it stays pending until credit returns.
    let mut h = Harness::with(datagram_client_settings());
    h.conn.bi_limit = 0;
    let first = h
        .handle
        .reserve_request()
        .expect("capacity before the handshake");
    let second = h
        .handle
        .reserve_request()
        .expect("capacity before the handshake");
    h.event(ConnEvent::Connected);
    assert_eq!(h.conn.open_refusals, 1, "the probe made its refused open");
    let state = hooks();
    let mut head = HttpHeaderEvent::new(get("/a"), false).unwrap();
    let body =
        HttpIngressBody::new(HttpStreamId::new(1), NoCallback, 1 << 20, Host::tokio()).unwrap();
    assert!(body.initialize_body_only(head.headers_mut(), false));
    let tunnel = first.submit_with_datagrams(
        head,
        body,
        CancellationToken::never(),
        TestHooks(Rc::clone(&state)),
    );
    let OwnedH3DatagramSubmission { submission, ends } = tunnel;
    let mut submission = pin!(submission);
    let mut last = pin!(second.submit_exclusive(
        HttpHeaderEvent::new(get("/b"), true).unwrap(),
        HttpIngressBody::header_only(),
        CancellationToken::never(),
    ));
    h.poll_session();
    assert!(
        poll(submission.as_mut()).is_pending(),
        "the ordinary head stays where it stands"
    );
    assert!(poll(last.as_mut()).is_pending());
    assert_eq!(h.requests_opened(), 0);
    h.conn.bi_limit = 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the check runs once credit returns");
    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
    assert!(!submission.request_unprocessed());
    assert_eq!(end_error(ends.send_ended()).code(), error.code());
    assert_eq!(end_error(ends.receive_ended()).code(), error.code());
    assert!(
        ready(poll(last.as_mut())).is_ok(),
        "what follows it is not held"
    );
    assert_eq!(h.requests_opened(), 1);

    // The same GET submitted before the handshake fails at the handshake, against a
    // peer that does not grant bidirectional streams at all. The session has not recorded the
    // block when the commit queue runs, since the session commits before it refreshes
    // credit, so the check does not wait for credit that does not exist.
    let mut h = Harness::with(datagram_client_settings());
    h.conn.bi_limit = 0;
    let state = hooks();
    let (submission, _producer) = h.datagram_submission(get("/a"), &state);
    let OwnedH3DatagramSubmission { submission, ends } = submission;
    let mut submission = pin!(submission);
    h.event(ConnEvent::Connected);
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the misuse check runs at the handshake");
    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
    assert!(!submission.request_unprocessed());
    assert_eq!(end_error(ends.send_ended()).code(), error.code());
    assert_eq!(h.requests_opened(), 0);

    // An Extended CONNECT passes the blocked gate only at the front. Behind an
    // ordinary head that the block holds, its capability refusal waits in submission
    // order, and the SETTINGS that would refuse it do not reach past that head.
    let mut h = Harness::with(datagram_client_settings());
    h.conn.bi_limit = 0;
    let ordinary = h.handle.reserve_request().unwrap();
    let tunnel_slot = h.handle.reserve_request().unwrap();
    h.event(ConnEvent::Connected);
    let mut first = pin!(ordinary.submit_exclusive(
        HttpHeaderEvent::new(get("/a"), true).unwrap(),
        HttpIngressBody::header_only(),
        CancellationToken::never(),
    ));
    let state = hooks();
    let mut head = HttpHeaderEvent::new(extended_connect(), false).unwrap();
    let body =
        HttpIngressBody::new(HttpStreamId::new(1), NoCallback, 1 << 20, Host::tokio()).unwrap();
    assert!(body.initialize_body_only(head.headers_mut(), false));
    let tunnel = tunnel_slot.submit_with_datagrams(
        head,
        body,
        CancellationToken::never(),
        TestHooks(Rc::clone(&state)),
    );
    let mut tunnel = pin!(tunnel.submission);
    // The peer offers the tunnel but not its datagrams.
    h.receive(server_uni(0), &control_stream(&offering_settings()), false);
    assert!(poll(first.as_mut()).is_pending());
    assert!(
        poll(tunnel.as_mut()).is_pending(),
        "the queue does not reach past the ordinary head"
    );
    h.conn.bi_limit = 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    assert!(ready(poll(first.as_mut())).is_ok());
    let error = ready(poll(tunnel.as_mut()))
        .err()
        .expect("the tunnel is refused once it reaches the front");
    assert_eq!(
        failure_of(&error).kind(),
        H3FailureKind::DatagramsNotOffered
    );
    assert!(tunnel.request_unprocessed());
}

/// A waker that requests its request's cancellation when the source signals it.
struct CancelsOnWake(Arc<CancellationSource>);

impl Wake for CancelsOnWake {
    fn wake(self: Arc<Self>) {
        self.0.request_cancellation();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.request_cancellation();
    }
}

thread_local! {
    static ON_WAKE: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

/// A waker whose first wake runs the hook in `ON_WAKE`. The hook lives in a thread
/// local, as the drop hook above does, because a waker must be `Send` while the
/// connection handle and the response source stay on their owner.
struct HookOnWake;

impl Wake for HookOnWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let hook = ON_WAKE.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }
}

/// Returns a waker that runs `hook` the first time the source signals it.
fn waker_that_runs(hook: impl FnOnce() + 'static) -> Waker {
    ON_WAKE.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    Waker::from(Arc::new(HookOnWake))
}

/// Commits a tunnel with datagram hooks and an upload that stays open, on
/// `cancellation`, and stages its head.
fn open_tunnel(
    h: &mut Harness,
    cancellation: CancellationToken,
) -> (StreamId, OwnedH3ExclusiveResponse, OwnedH3DatagramEnds) {
    let state = hooks();
    let (submission, _producer) =
        h.datagram_submission_with(extended_connect(), &state, cancellation);
    let OwnedH3DatagramSubmission { submission, ends } = submission;
    let mut submission = pin!(submission);
    h.poll_session();
    let response = ready(poll(submission.as_mut())).expect("committed");
    let id = client_bidi(0);
    h.pull(id);
    (id, response, ends)
}

/// Leaves a header read pending on `reader`, waiting on `waker`.
fn pending_head_read(reader: &Reader, waker: &Waker) -> HttpStreamHeaderRead {
    let source = reader.owner.source().expect("the source is owned");
    let mut read = source.read_header_event_unboxed(CancellationToken::never());
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(waker))
            .is_pending()
    );
    read
}

/// Leaves a body read pending on `reader`, whose head the caller has read, waiting
/// on `waker`. The first empty read suspends, and the second one waits.
fn pending_body_read(reader: &mut Reader, waker: &Waker) -> HttpStreamBodyRead {
    drop(ready(reader.body(u32::MAX)).unwrap());
    let source = reader.owner.source().expect("the source is owned");
    let mut read = source.read_body_event_unboxed(u32::MAX, CancellationToken::never());
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(waker))
            .is_pending()
    );
    read
}

/// Reading a response runs the reader's wakers, and one of them can cancel the
/// request while the session still holds the rest of the stream's bytes. The session
/// stops at that boundary. A FIN behind data does not give the receive side a clean
/// end, because the source has not seen an end of message when the waker runs. A
/// FIN directly behind the final head differs: publishing that head queues its end
/// of message and completes ingress as `Ok` before any waker can run, so the
/// session settles the receive side cleanly and the cancellation acts only on what
/// stays open. A reader that stopped is the exception, since its stop installs an
/// error on the source despite that end of message.
#[test]
fn a_cancellation_from_a_read_waker_stops_at_what_the_source_holds() {
    // Data wakes the pending capsule read, and the FIN follows it in the same batch.
    let mut h = Harness::offering_datagrams();
    let cancellation = Arc::new(CancellationSource::new());
    let (id, response, ends) = open_tunnel(&mut h, cancellation.token());
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    let waker = Waker::from(Arc::new(CancelsOnWake(Arc::clone(&cancellation))));
    let mut read = pending_body_read(&mut reader, &waker);
    h.receive(id, &data_frame(b"down"), true);
    let error = ready(poll(Pin::new(&mut read)))
        .err()
        .expect("the FIN behind the data did not end the message cleanly");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(
            error.code(),
            HttpErrorCode::CORO_CANCELLED,
            "the FIN does not clean an ending the waker already cancelled"
        );
    }

    // The head wakes the pending header read, and its FIN directly follows the
    // frame. The upload stays open, so it still resets, while the receive side
    // keeps the end the source already holds.
    let mut h = Harness::offering_datagrams();
    let cancellation = Arc::new(CancellationSource::new());
    let (id, response, ends) = open_tunnel(&mut h, cancellation.token());
    let reader = Reader::new(response);
    let completion = reader
        .owner
        .source()
        .expect("the source is owned")
        .ingress_completion()
        .expect("the source reports ingress completion");
    let waker = Waker::from(Arc::new(CancelsOnWake(Arc::clone(&cancellation))));
    let mut read = pending_head_read(&reader, &waker);
    h.receive(id, &headers_frame(OK), true);
    let mut head = ready(poll(Pin::new(&mut read))).expect("the head reached the source");
    assert_eq!(head.headers_mut().status_code(), Ok(200));
    assert!(head.eom(), "the FIN ended the message at the head");
    assert!(
        matches!(completion.snapshot(), Some(Ok(_))),
        "ingress completion agrees with the source"
    );
    assert!(
        end(ends.receive_ended()).is_ok(),
        "the receive end agrees with the source"
    );
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
        "the open upload still resets"
    );
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::CORO_CANCELLED
    );
    assert_eq!(h.closed(), None);

    // The same head on a header-only tunnel, whose FIN is staged and does not need
    // an acknowledgment, leaves the exchange with nothing open. A cancellation
    // then has nothing to reset.
    let mut h = Harness::offering_datagrams();
    let cancellation = Arc::new(CancellationSource::new());
    let state = hooks();
    let head = HttpHeaderEvent::new(extended_connect(), true).unwrap();
    let tunnel = h.handle.reserve_request().unwrap().submit_with_datagrams(
        head,
        HttpIngressBody::header_only(),
        cancellation.token(),
        TestHooks(Rc::clone(&state)),
    );
    let OwnedH3DatagramSubmission { submission, ends } = tunnel;
    let mut submission = pin!(submission);
    h.poll_session();
    let response = ready(poll(submission.as_mut())).expect("the tunnel is committed");
    let id = client_bidi(0);
    h.pull(id);
    assert!(h.conn.get(id).finished, "the head and its FIN are staged");
    let reader = Reader::new(response);
    let waker = Waker::from(Arc::new(CancelsOnWake(Arc::clone(&cancellation))));
    let mut read = pending_head_read(&reader, &waker);
    h.receive(id, &headers_frame(OK), true);
    let mut head = ready(poll(Pin::new(&mut read))).expect("the head reached the source");
    assert_eq!(head.headers_mut().status_code(), Ok(200));
    assert!(head.eom());
    assert_eq!(
        h.conn.get(id).reset,
        None,
        "both messages ended, so the cancellation does not reset the stream"
    );
    assert!(end(ends.send_ended()).is_ok(), "its own FIN ended sending");
    assert!(end(ends.receive_ended()).is_ok(), "the peer's FIN did too");
    assert_eq!(h.closed(), None);

    // A waker that stops the reader instead keeps its own error. The stop installs
    // that error on the source even though the head ended the message, so the
    // session does not settle a clean end the source does not hold.
    let mut h = Harness::offering_datagrams();
    let (id, response, ends) = open_tunnel(&mut h, CancellationToken::never());
    let reader = Reader::new(response);
    let producer = reader
        .owner
        .source()
        .expect("the source is owned")
        .producer();
    let waker = waker_that_runs(move || {
        producer.stop_reading(Some(HttpErrorCode::READ_TIMEOUT));
    });
    let mut read = pending_head_read(&reader, &waker);
    h.receive(id, &headers_frame(OK), true);
    let error = ready(poll(Pin::new(&mut read)))
        .err()
        .expect("the stopped source fails its read");
    assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(
            error.code(),
            HttpErrorCode::READ_TIMEOUT,
            "the stop's own error wins on the ends as it does on the source"
        );
        assert!(H3Failure::of(&error).is_none());
    }
}

/// A read waker that cancels the whole connection stops a live read where it
/// stands, as a hook or a commit callback that cancels does. Later frames in the
/// batch do not decode, a FIN behind the data does not clean the receive end, and
/// the trailing service pass closes the connection with the cancellation's code. A
/// head whose FIN follows it directly keeps its clean receive end, since the
/// source held that end before the waker ran, and teardown fails only the send
/// side that stayed open. A peer's close differs: it still finishes a whole
/// response, which the close tests cover.
#[test]
fn a_connection_cancellation_from_a_read_waker_stops_the_batch() {
    // The seam between the two rules. The header read cancels the connection, and
    // the clean end the source already holds survives the stop.
    let mut h = Harness::offering_datagrams();
    let (id, response, ends) = open_tunnel(&mut h, CancellationToken::never());
    let reader = Reader::new(response);
    let handle = h.handle.clone();
    let waker = waker_that_runs(move || handle.cancel());
    let mut read = pending_head_read(&reader, &waker);
    h.receive(id, &headers_frame(OK), true);
    let mut head = ready(poll(Pin::new(&mut read))).expect("the head reached the source");
    assert_eq!(head.headers_mut().status_code(), Ok(200));
    assert!(head.eom());
    assert!(
        end(ends.receive_ended()).is_ok(),
        "the connection cancellation does not take back a published end"
    );
    assert_eq!(
        end_error(ends.send_ended()).code(),
        HttpErrorCode::CORO_CANCELLED,
        "teardown fails the send side that stayed open"
    );
    assert_eq!(h.conn.get(id).reset, None, "the connection closed instead");
    assert_eq!(h.closed(), Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()));

    // Data with its FIN behind it, where the capsule read cancels the connection.
    let mut h = Harness::offering_datagrams();
    let (id, response, ends) = open_tunnel(&mut h, CancellationToken::never());
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    let handle = h.handle.clone();
    let waker = waker_that_runs(move || handle.cancel());
    let mut read = pending_body_read(&mut reader, &waker);
    h.receive(id, &data_frame(b"down"), true);
    let error = ready(poll(Pin::new(&mut read)))
        .err()
        .expect("the cancellation ends the source, queued data included");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(
            error.code(),
            HttpErrorCode::CORO_CANCELLED,
            "the FIN behind the data does not clean either end"
        );
    }
    assert_eq!(h.closed(), Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()));

    // A HEADERS frame after the data would close a tunnel with
    // H3_FRAME_UNEXPECTED. The batch stops at the data, so that frame never
    // decodes and the wire keeps the cancellation's code.
    let mut h = Harness::offering_datagrams();
    let (id, response, ends) = open_tunnel(&mut h, CancellationToken::never());
    h.receive(id, &headers_frame(OK), false);
    let mut reader = Reader::new(response);
    assert_eq!(reader.status(), 200);
    let handle = h.handle.clone();
    let waker = waker_that_runs(move || handle.cancel());
    let mut read = pending_body_read(&mut reader, &waker);
    let mut wire = data_frame(b"down");
    wire.extend(headers_frame(OK));
    h.receive(id, &wire, false);
    let error = ready(poll(Pin::new(&mut read)))
        .err()
        .expect("the cancellation ends the source, queued data included");
    assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
        "the invalid frame does not replace the cancellation on the wire"
    );
    for error in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(error.code(), HttpErrorCode::CORO_CANCELLED);
        assert_eq!(
            failure_of(&error).code(),
            Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            "the ends carry the cancellation, not the protocol error"
        );
    }
}

/// A head callback that panics drops its submission before commit, and that drop
/// gives the submission and both datagram ends one error. A cause the callback
/// selected first survives with its typed failure, and a token it cancelled counts
/// too, even though the status slot does not hold that cancellation.
#[test]
fn a_panicking_head_callback_keeps_the_selected_cause_on_both_ends() {
    let shape = |error: &HttpError| {
        (
            error.code(),
            error.message().to_vec(),
            H3Failure::of(error).cloned(),
        )
    };
    let tunnel = |h: &mut Harness,
                  head: HttpHeaderEvent,
                  cancellation: CancellationToken|
     -> OwnedH3DatagramSubmission {
        let state = hooks();
        h.handle.reserve_request().unwrap().submit_with_datagrams(
            head,
            HttpIngressBody::header_only(),
            cancellation,
            TestHooks(state),
        )
    };

    // The callback cancels its own submission with a chosen error, then panics.
    let mut h = Harness::offering_datagrams();
    let held: Rc<RefCell<Option<OwnedH3ExclusiveSubmission>>> = Rc::default();
    let mut head = HttpHeaderEvent::new(extended_connect(), true).unwrap();
    let callback_held = Rc::clone(&held);
    head.set_egress_headers_callback(move |_| {
        if let Some(submission) = callback_held.borrow().as_ref() {
            submission.cancel(
                H3Failure::stream(
                    Initiator::Local,
                    Some(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
                )
                .error(HttpErrorCode::CANCEL, b"the tunnel is not wanted"),
            );
        }
        panic!("the head callback panics");
    });
    let submitted = tunnel(&mut h, head, CancellationToken::never());
    let ends = submitted.ends.clone();
    *held.borrow_mut() = Some(submitted.submission);
    assert!(panic::catch_unwind(AssertUnwindSafe(|| h.poll_session())).is_err());
    let mut submission = pin!(held.borrow_mut().take().expect("the submission is held"));
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(error.code(), HttpErrorCode::CANCEL);
    assert_eq!(
        failure_of(&error).code(),
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    for side in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(
            shape(&side),
            shape(&error),
            "a dropped session does not replace the selected cause on the ends"
        );
    }
    assert_eq!(h.handle.admitted_streams(), 0, "the slot is returned");

    // The callback cancels the token instead. The commit queue has already read
    // that token by then, so the drop is what has to consult it.
    let mut h = Harness::offering_datagrams();
    let cancellation = Arc::new(CancellationSource::new());
    let mut head = HttpHeaderEvent::new(extended_connect(), true).unwrap();
    let callback_cancellation = Arc::clone(&cancellation);
    head.set_egress_headers_callback(move |_| {
        callback_cancellation.request_cancellation();
        panic!("the head callback panics");
    });
    let submitted = tunnel(&mut h, head, cancellation.token());
    let OwnedH3DatagramSubmission { submission, ends } = submitted;
    let mut submission = pin!(submission);
    assert!(panic::catch_unwind(AssertUnwindSafe(|| h.poll_session())).is_err());
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(
        error.code(),
        HttpErrorCode::CORO_CANCELLED,
        "the token counts even though the status slot does not hold it"
    );
    assert!(H3Failure::of(&error).is_none());
    for side in [
        end_error(ends.send_ended()),
        end_error(ends.receive_ended()),
    ] {
        assert_eq!(shape(&side), shape(&error));
    }
    assert_eq!(h.handle.admitted_streams(), 0, "the slot is returned");
}
