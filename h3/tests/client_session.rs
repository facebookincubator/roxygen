/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The HTTP/3 client session driven through the in-memory transport: a test server writes the
//! peer's streams and parses what the session sends.

use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::time::Instant;

use bytes::Bytes;
use bytes::BytesMut;
use mvfstr_driver::DriverConnectError;
use mvfstr_proto::AppCode;
use mvfstr_proto::CloseReason;
use mvfstr_proto::ConnEvent;
use mvfstr_proto::Dir;
use mvfstr_proto::Initiator;
use mvfstr_proto::Side;
use mvfstr_proto::StreamId;
use mvfstr_proto::StreamReady;
use mvfstr_proto::TransportConfig;
use mvfstr_proto::TransportErrorCode;
use roxygen_core::byte_event::ByteEventType;
use roxygen_core::byte_event::HttpByteEvent;
use roxygen_core::byte_event::HttpByteEventCallback;
use roxygen_core::byte_event::HttpByteEventRegistration;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpBodyEventKind;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::message::HttpMessage;
use roxygen_core::stream_source::HttpIngressBody;
use roxygen_core::stream_source::HttpStreamBodyRead;
use roxygen_core::stream_source::HttpStreamHeaderRead;
use roxygen_core::stream_source::HttpStreamSourceOwner;
use roxygen_qpack::FieldLine;
use roxygen_runtime::cancellation::CancellationSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::host::Host;
use roxygen_session::experimental::OwnedRequestProgressExt;

use crate::client::H3ClientSettings;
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
use crate::fake::FakeSink;
use crate::fields;
use crate::fields::RequestHead;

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

    fn poll_session(&mut self) {
        let waker = Waker::from(Arc::clone(&self.session_waker));
        let Self { conn, session, .. } = self;
        let _ = session
            .as_mut()
            .expect("the session is live")
            .core
            .poll_session(&mut Context::from_waker(&waker), conn);
    }

    /// Calls `poll_send` on `id` until it returns `Pending`, and records what it pushed as sent.
    fn pull(&mut self, id: StreamId) {
        loop {
            let mut sink = FakeSink::new(usize::MAX);
            let waker = self.conn.stream_waker_for(id);
            let poll =
                self.session()
                    .core
                    .poll_send(&mut Context::from_waker(&waker), id, &mut sink);
            let stream = self.conn.get(id);
            stream.sent.extend_from_slice(&sink.pushed);
            stream.finished |= sink.finished;
            if poll.is_pending() {
                return;
            }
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
    assert_eq!(transport.max_stream_data_bidi_local(), 64 << 10);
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
            "transport.max_stream_data_bidi_local",
            H3ClientSettings::builder().transport(
                TransportConfig::builder()
                    .max_streams_bidi(0)
                    .max_stream_data_bidi_local(1 << 31)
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
    let window = 64 << 10;
    assert_eq!(
        transport(H3ClientSettings::default()).max_data(),
        100 * window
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
fn a_connect_that_a_stopped_driver_refuses_fails_with_dropped() {
    let stopped = DriverConnectError::Io(io::Error::new(io::ErrorKind::NotConnected, "stopped"));
    assert_eq!(connect_error(stopped).code(), HttpErrorCode::DROPPED);
    let failed = DriverConnectError::Io(io::Error::other("no socket"));
    assert_eq!(connect_error(failed).code(), HttpErrorCode::CONNECT_ERROR);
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
    let available = h.handle.available_capacity();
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
    assert_eq!(h.handle.available_capacity(), available);
    assert_eq!(h.conn.open_refusals, 1);
}

#[test]
fn cancelling_a_committed_request_resets_its_stream() {
    let mut h = Harness::connected();
    let available = h.handle.available_capacity();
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
    assert_eq!(h.handle.available_capacity(), available - 1);
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.handle.available_capacity(), available);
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

#[test]
fn a_dropped_response_source_cancels_its_stream() {
    let mut h = Harness::connected();
    let available = h.handle.available_capacity();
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
        h.handle.available_capacity(),
        available - 1,
        "the stream holds its slot until it closes"
    );
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.handle.available_capacity(), available);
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
fn a_cancelled_stream_keeps_a_draining_connection_open_until_it_closes() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    h.handle.close_when_idle().unwrap();
    drop(response);
    h.poll_session();
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert_eq!(h.closed(), None, "the reset stream has not closed");
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
}

#[test]
fn a_peer_reset_fails_the_response_with_its_mapped_code() {
    let mut h = Harness::connected();
    let available = h.handle.available_capacity();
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
    assert_eq!(h.handle.available_capacity(), available - 1);
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.handle.available_capacity(), available);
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
    let mut h = Harness::connected();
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
fn a_request_with_a_body_is_refused() {
    let h = Harness::connected();
    let available = h.handle.available_capacity();
    let mut message = get("/");
    message.set_method("POST").unwrap();
    let mut submission = pin!(h.handle.reserve_request().unwrap().submit_exclusive(
        HttpHeaderEvent::new(message, false).unwrap(),
        HttpIngressBody::header_only(),
        CancellationToken::never(),
    ));
    let error = ready(poll(submission.as_mut()))
        .err()
        .expect("the request fails");
    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
    assert!(!submission.request_unprocessed());
    assert_eq!(h.handle.available_capacity(), available);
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
    let available = h.handle.available_capacity();
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.handle.available_capacity(), available + 1);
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
fn close_when_idle_closes_with_no_error_once_the_last_stream_closes() {
    let mut h = Harness::connected();
    let (id, response) = h.commit(get("/"));
    assert_eq!(h.handle.close_when_idle().ok(), Some(true));
    assert_eq!(h.handle.close_when_idle().ok(), Some(false));
    assert_eq!(h.handle.available_capacity(), 0);
    h.poll_session();
    assert_eq!(h.closed(), None, "a live request keeps the connection open");

    h.pull(id);
    h.receive(id, &headers_frame(OK), true);
    assert_eq!(Reader::new(response).status(), 200);
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));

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
    let (_, response) = h.commit(get("/a"));
    let mut queued = pin!(h.submit(get("/b")));
    h.poll_session();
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
    let (_, response) = h.commit(get("/a"));
    let mut queued = pin!(h.submit(get("/b")));
    h.poll_session();
    let mut closed = pin!(h.handle.closed());
    assert!(poll(closed.as_mut()).is_pending());

    drop(h.session.take());
    let error = ready(poll(closed.as_mut())).expect_err("closed fails");
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    assert!(ready(poll(queued.as_mut())).is_err());
    assert!(queued.request_unprocessed());
    assert!(ready(Reader::new(response).head()).is_err());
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
    // The driver drops a session whose callback panicked.
    drop(h.session.take());
    assert!(h.handle.is_finished());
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
