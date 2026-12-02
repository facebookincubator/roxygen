/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The client session of one connection, written against the transport seam. An exchange keeps
//! its admission slot until its stream's `Closed` edge, however its response ended.

use std::cell::Cell;
use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::mem;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::time::Instant;

use bytes::Bytes;
use bytes::BytesMut;
use mvfstr_driver::Conn;
use mvfstr_driver::QuicSession;
use mvfstr_driver::SendSink;
use mvfstr_proto::BufQueue;
use mvfstr_proto::CloseReason;
use mvfstr_proto::ConnEvent;
use mvfstr_proto::Dir;
use mvfstr_proto::Initiator;
use mvfstr_proto::OpenError;
use mvfstr_proto::SendError;
use mvfstr_proto::Side;
use mvfstr_proto::StreamId;
use mvfstr_proto::StreamReady;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::headers::HttpHeaders;
use roxygen_core::http::HttpHeaderSize;
use roxygen_core::ids::StreamId as HttpStreamId;
use roxygen_core::stream_source::FlowControlState;
use roxygen_core::stream_source::HttpResponseSource;
use roxygen_core::stream_source::HttpStreamSourceProducer;
use roxygen_core::stream_source::HttpStreamSourceSharedCallback;
use roxygen_qpack::QPACK_DECODER_STREAM_ERROR;
use roxygen_qpack::QPACK_ENCODER_STREAM_ERROR;
use roxygen_runtime::cancellation::CancellationWakeRegistration;
use roxygen_runtime::host::Host;

use super::H3ClientSettings;
use super::handle::OwnedH3UpstreamHandle;
use super::handle::RequestStatus;
use super::handle::Shared;
use super::handle::Submission;
use super::handle::cancel_byte_events;
use crate::codec::Frame;
use crate::codec::FrameDecoder;
use crate::codec::FrameLimits;
use crate::codec::FrameType;
use crate::codec::H3ErrorCode;
use crate::codec::Role;
use crate::codec::SettingId;
use crate::codec::Settings;
use crate::codec::StreamKind;
use crate::codec::UniStreamHeader;
use crate::codec::UniStreamHeaderDecoder;
use crate::codec::encode_frame_header;
use crate::credit::CreditCell;
use crate::fields;
use crate::session::CONTROL_ORDER;
use crate::session::Verdict;
use crate::session::abort_stream;
use crate::session::app_code;
use crate::session::error_code;
use crate::session::field_verdict;
use crate::session::flush;
use crate::session::http_stream_id;
use crate::session::qpack_code;
use crate::session::release;
use crate::session::stage;
use crate::transport::PullSink;
use crate::transport::Transport;
use crate::transport::TransportStream;

/// The ALPN protocol of HTTP/3 (RFC 9114).
const H3_ALPN: &[u8] = b"h3";

/// The HTTP/3 state of one client connection, the session of an [`H3ClientApplication`]
/// connection. [`H3ClientEndpoint::connect`] creates it with its handle.
///
/// [`H3ClientApplication`]: super::H3ClientApplication
/// [`H3ClientEndpoint::connect`]: super::H3ClientEndpoint::connect
pub struct OwnedH3UpstreamSession {
    pub(crate) core: Core,
}

impl OwnedH3UpstreamSession {
    /// Creates the session of a connection and the handle that its owner keeps.
    pub(crate) fn new(settings: &H3ClientSettings, host: Host) -> (Self, OwnedH3UpstreamHandle) {
        let shared = Rc::new(Shared::new(settings.max_concurrent_requests));
        let handle = OwnedH3UpstreamHandle::new(Rc::clone(&shared));
        let core = Core {
            state: State {
                shared,
                host,
                max_field_section_size: settings.max_field_section_size,
                response_window: settings.response_window,
                started: false,
                connected: false,
                closed: false,
                bidi_blocked: false,
                local_error: None,
                outcome: None,
                control: None,
                control_out: Bytes::new(),
                control_waiting: false,
                peer_control: false,
                peer_encoder: false,
                peer_decoder: false,
                peer_max_field_section_size: None,
                uni: Vec::new(),
                qpack_decoder: roxygen_qpack::Decoder::new(),
                qpack_encoder: roxygen_qpack::Encoder::new(),
                work_scratch: Vec::new(),
                segments: Vec::new(),
                scratch: Vec::new(),
                names: Vec::new(),
                out: BytesMut::new(),
            },
            exchanges: HashMap::new(),
        };
        (Self { core }, handle)
    }
}

impl QuicSession for OwnedH3UpstreamSession {
    fn on_event(&mut self, conn: &mut Conn<'_>, event: ConnEvent) {
        self.core.on_event(conn, event);
    }

    fn on_stream(&mut self, conn: &mut Conn<'_>, id: StreamId, ready: StreamReady) {
        self.core.on_stream(conn, id, ready);
    }

    fn poll_send(
        &mut self,
        cx: &mut Context<'_>,
        id: StreamId,
        sink: &mut SendSink<'_>,
    ) -> Poll<()> {
        self.core.poll_send(cx, id, sink)
    }

    fn poll_session(&mut self, cx: &mut Context<'_>, conn: &mut Conn<'_>) -> Poll<()> {
        self.core.poll_session(cx, conn)
    }
}

/// The driver drops a session without `Closed` or `Drained` when it aborts its connections, after
/// a panic and when a connect fails, so everything the handles wait on resolves here.
impl Drop for OwnedH3UpstreamSession {
    fn drop(&mut self) {
        self.core.lost();
    }
}

/// The session logic, generic over the transport seam.
pub(crate) struct Core {
    state: State,
    /// The exchanges of the request streams, until their streams close.
    exchanges: HashMap<StreamId, Exchange>,
}

/// The connection-level state.
struct State {
    shared: Rc<Shared>,
    host: Host,
    max_field_section_size: u64,
    response_window: u32,
    started: bool,
    connected: bool,
    closed: bool,
    /// Whether opening a request stream waits for the peer's stream limit to rise.
    bidi_blocked: bool,
    /// The error of a connection error this session raised, for the connection's outcome.
    local_error: Option<HttpError>,
    /// The connection's outcome once it has closed, published when it drains.
    outcome: Option<Result<(), HttpError>>,
    /// Our control stream, once open, and the bytes not yet sent.
    control: Option<StreamId>,
    control_out: Bytes,
    /// Whether opening the control stream waits for the peer's stream limit to rise.
    control_waiting: bool,
    /// The critical streams the peer has opened: control, QPACK encoder and QPACK decoder.
    peer_control: bool,
    peer_encoder: bool,
    peer_decoder: bool,
    /// The largest field section the peer accepts, once its SETTINGS arrive.
    peer_max_field_section_size: Option<u64>,
    /// The peer's unidirectional streams still being read.
    uni: Vec<UniStream>,
    qpack_decoder: roxygen_qpack::Decoder,
    qpack_encoder: roxygen_qpack::Encoder,
    work_scratch: Vec<StreamId>,
    segments: Vec<Bytes>,
    scratch: Vec<u8>,
    names: Vec<u8>,
    out: BytesMut,
}

struct UniStream {
    id: StreamId,
    kind: UniKind,
    fin: bool,
}

enum UniKind {
    Header(UniStreamHeaderDecoder),
    Control(FrameDecoder),
    QpackEncoder,
    QpackDecoder,
    /// A reserved or unknown type: stopped and drained.
    Discard,
}

impl UniKind {
    fn critical(&self) -> bool {
        matches!(
            self,
            UniKind::Control(_) | UniKind::QpackEncoder | UniKind::QpackDecoder
        )
    }
}

/// How far a response has come.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Response {
    /// Waiting for the final head; interim heads may come first.
    Head,
    Body,
    /// The trailers arrived; only the FIN remains.
    Trailers,
    /// The whole response reached the source.
    Complete,
    /// The response failed: its stream ended before the final head, or was reset.
    Failed,
}

impl Response {
    fn open(self) -> bool {
        matches!(self, Response::Head | Response::Body | Response::Trailers)
    }
}

/// The content that a final response head allows.
#[derive(Clone, Copy, Debug)]
enum Content {
    /// The head does not bound the content.
    Unbounded,
    /// The content bytes that the head's content-length allows and that have not arrived.
    Remaining(u64),
    /// The response does not carry content: a response to HEAD, a 204 or a 304 (RFC 9110).
    Forbidden,
}

struct Exchange {
    decoder: FrameDecoder,
    producer: HttpStreamSourceProducer,
    signals: Rc<ResponseSignals>,
    status: Rc<RequestStatus>,
    /// Queues the stream when the request's cancellation fires, until the response ends.
    cancellation_wake: Option<CancellationWakeRegistration>,
    response: Response,
    head_request: bool,
    content: Content,
    /// The size of the interim heads so far, as RFC 9114 counts a field section.
    interim: u64,
    /// The trailers, which reach the source once the FIN ends the response.
    trailers: Option<HttpHeaders>,
    /// The request's HEADERS frame header and field section, until staged.
    head: Option<(Bytes, Bytes)>,
    /// Request bytes that did not fit the allowance.
    pending: BufQueue,
    /// Whether the request's FIN is staged.
    fin: bool,
    /// Whether the stream's bytes are consumed unread, as the response will not be read further.
    discard: bool,
    /// Stream bytes parsed, consumed from the transport, and parsed that are not body data.
    parsed: u64,
    consumed: u64,
    overhead: u64,
    /// Body bytes handed to the source, and those its reader has consumed.
    handed: u64,
    read: u64,
}

impl Exchange {
    /// Returns the body bytes the source can still take.
    fn room(&self, window: u32) -> usize {
        u64::from(window).saturating_sub(self.handed - self.read) as usize
    }

    /// Ends the response, complete or failed, and retires its cancellation listener.
    fn settle(&mut self, response: Response) {
        self.response = response;
        drop(self.cancellation_wake.take());
    }
}

/// The source's callbacks for one response: consumed bytes return credit through the cell, and
/// the source's end queues the stream, so that a dropped or stopped source reaches the session.
struct ResponseSignals {
    cell: Arc<CreditCell>,
    /// Whether the source ended with an error of its own, as when its reader stopped reading.
    failed: Cell<bool>,
}

impl HttpStreamSourceSharedCallback for ResponseSignals {
    fn bytes_processed(&self, _id: HttpStreamId, amount: usize, _to_acknowledge: usize) {
        self.cell.add(amount as u64);
    }

    fn source_complete(&self, _id: HttpStreamId, error: Option<HttpError>) {
        self.failed.set(error.is_some());
        self.cell.wake_stream();
    }
}

/// Queues a request stream for the session when its request's cancellation fires.
struct StreamWaker(Arc<CreditCell>);

impl Wake for StreamWaker {
    fn wake(self: Arc<Self>) {
        self.0.wake_stream();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.wake_stream();
    }
}

impl Core {
    pub(crate) fn on_event<T: Transport>(&mut self, t: &mut T, event: ConnEvent) {
        self.start(t);
        match event {
            ConnEvent::Connected if t.alpn() != Some(H3_ALPN) => self.refuse_protocol(t),
            ConnEvent::Connected => {
                self.state.connected = true;
                self.state.shared.connected.set(Ok(()));
                self.open_control(t);
            }
            ConnEvent::StreamsAvailable { dir: Dir::Uni } if self.state.control_waiting => {
                self.open_control(t);
            }
            ConnEvent::StreamsAvailable { dir: Dir::Bi } => self.state.bidi_blocked = false,
            ConnEvent::Closed { reason, initiator } => self.connection_closed(reason, initiator),
            ConnEvent::Drained => {
                if let Some(outcome) = self.state.outcome.take() {
                    self.state.shared.ended.set(outcome);
                }
            }
            _ => {}
        }
        self.service(t);
    }

    pub(crate) fn on_stream<T: Transport>(&mut self, t: &mut T, id: StreamId, ready: StreamReady) {
        self.start(t);
        if !self.state.closed {
            match (id.initiator(), id.dir()) {
                (Side::Client, Dir::Bi) => self.request_ready(t, id, ready),
                (Side::Client, Dir::Uni) => self.own_stream_ready(t, id, ready),
                (Side::Server, Dir::Uni) => self.uni_ready(t, id, ready),
                // HTTP/3 does not use server-initiated bidirectional streams (RFC 9114).
                (Side::Server, Dir::Bi) => {
                    self.connection_error(t, H3ErrorCode::STREAM_CREATION_ERROR);
                }
            }
        }
        self.service(t);
    }

    pub(crate) fn poll_session<T: Transport>(
        &mut self,
        cx: &mut Context<'_>,
        t: &mut T,
    ) -> Poll<()> {
        self.start(t);
        self.state.shared.work.set_waker(cx.waker());
        self.service(t);
        Poll::Pending
    }

    /// Stages the request head of stream `id`, then its FIN.
    pub(crate) fn poll_send<S: PullSink>(
        &mut self,
        _cx: &mut Context<'_>,
        id: StreamId,
        sink: &mut S,
    ) -> Poll<()> {
        let Some(exchange) = self.exchanges.get_mut(&id) else {
            return Poll::Pending;
        };
        let staged = match exchange.head.take() {
            Some((header, block)) => {
                let len = block.len();
                let block = BufQueue::from_bytes(block, len)
                    .expect("a queue sized for its one segment accepts it");
                stage(sink, &mut exchange.pending, header, block)
            }
            None => flush(sink, &mut exchange.pending),
        };
        let Ok(mut progress) = staged else {
            return Poll::Pending;
        };
        if exchange.pending.is_empty() && !exchange.fin && sink.finish().is_ok() {
            exchange.fin = true;
            progress = true;
        }
        if progress {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    /// At the first callback, installs the session handle and turns on coalesced data edges.
    fn start<T: Transport>(&mut self, t: &mut T) {
        if mem::replace(&mut self.state.started, true) {
            return;
        }
        self.state.shared.work.set_handle(t.session_handle());
        t.coalesce_data_edges();
    }

    /// Runs the work the response sources and cancellations queued, fails cancelled queued
    /// requests, commits the others, and closes a draining connection once its exchanges are gone.
    fn service<T: Transport>(&mut self, t: &mut T) {
        if self.state.shared.work.take(&mut self.state.work_scratch) {
            let mut queued = mem::take(&mut self.state.work_scratch);
            for id in queued.drain(..) {
                if self.state.closed {
                    break;
                }
                self.read_response(t, id);
            }
            self.state.work_scratch = queued;
        }
        if self.state.closed {
            return;
        }
        self.state.shared.reject_cancelled();
        if self.state.connected && !self.state.bidi_blocked {
            self.commit_queued(t);
        }
        if self.state.shared.draining.get() && self.exchanges.is_empty() {
            self.close(t, H3ErrorCode::NO_ERROR);
        }
    }

    /// Closes the connection with an application CONNECTION_CLOSE carrying `code`.
    fn close<T: Transport>(&mut self, t: &mut T, code: H3ErrorCode) {
        self.state.closed = true;
        self.state.shared.finished.set(true);
        t.close(app_code(code), Bytes::new());
    }

    /// Closes a connection whose handshake did not negotiate HTTP/3, before anything is sent.
    fn refuse_protocol<T: Transport>(&mut self, t: &mut T) {
        let error = HttpError::with_message(
            HttpErrorCode::CONNECT_ERROR,
            b"the server did not negotiate HTTP/3 through ALPN h3",
        );
        self.close(t, H3ErrorCode::GENERAL_PROTOCOL_ERROR);
        self.state.shared.connected.set(Err(error.clone()));
        self.state.local_error = Some(error.clone());
        self.fail_all(&error);
    }

    fn open_control<T: Transport>(&mut self, t: &mut T) {
        match t.open_uni(CONTROL_ORDER) {
            Ok(id) => {
                self.state.control = Some(id);
                self.state.control_waiting = false;
                self.state.control_out = settings(self.state.max_field_section_size);
                self.flush_control(t);
            }
            Err(OpenError::StreamLimit) => self.state.control_waiting = true,
            Err(OpenError::Closed) => {}
        }
    }

    fn flush_control<T: Transport>(&mut self, t: &mut T) {
        let Some(id) = self.state.control else {
            return;
        };
        if self.state.control_out.is_empty() {
            return;
        }
        let stopped = t.stream(id).is_ok_and(|mut stream| {
            matches!(
                stream.send(&mut self.state.control_out),
                Err(SendError::Stopped { .. })
            )
        });
        if stopped {
            self.connection_error(t, H3ErrorCode::CLOSED_CRITICAL_STREAM);
        }
    }

    fn own_stream_ready<T: Transport>(&mut self, t: &mut T, id: StreamId, ready: StreamReady) {
        if self.state.control != Some(id) {
            return;
        }
        match ready {
            StreamReady::Writable => self.flush_control(t),
            // The control stream stays open for the connection's life (RFC 9114).
            StreamReady::Stopped { .. } | StreamReady::Reset { .. } | StreamReady::Closed => {
                self.connection_error(t, H3ErrorCode::CLOSED_CRITICAL_STREAM);
            }
            _ => {}
        }
    }

    /// Opens a stream for each queued request while the peer's stream limit allows, in the order
    /// the requests were submitted.
    fn commit_queued<T: Transport>(&mut self, t: &mut T) {
        loop {
            let Some(submission) = self.state.shared.queued.borrow_mut().pop_front() else {
                return;
            };
            if let Some(error) = submission.status.selected_error() {
                submission.reject(error);
                continue;
            }
            let state = &mut self.state;
            let head = submission.headers.headers();
            let Some(size) = fields::encode_request(
                &state.qpack_encoder,
                head,
                &mut state.names,
                &mut state.out,
            ) else {
                state.out.clear();
                submission.reject(HttpError::with_message(
                    HttpErrorCode::HEADER_PARSE_ERROR,
                    b"request head that HTTP/3 cannot carry",
                ));
                continue;
            };
            if state
                .peer_max_field_section_size
                .is_some_and(|limit| u64::from(size.uncompressed) > limit)
            {
                state.out.clear();
                submission.reject(HttpError::with_message(
                    HttpErrorCode::HEADER_PARSE_ERROR,
                    b"request head exceeds the peer's field section limit",
                ));
                continue;
            }
            match t.open_bi(fields::request_order(head)) {
                Ok(id) => self.commit(t, id, submission, size),
                Err(OpenError::StreamLimit) => {
                    self.state.out.clear();
                    self.state.bidi_blocked = true;
                    self.state.shared.queued.borrow_mut().push_front(submission);
                    return;
                }
                Err(OpenError::Closed) => {
                    self.state.out.clear();
                    let error = HttpError::with_message(
                        HttpErrorCode::REFUSED_STREAM,
                        b"HTTP/3 connection is closing",
                    );
                    submission.refuse(error.clone(), self.state.shared.committed.get());
                    return self.state.shared.close(error);
                }
            }
        }
    }

    /// Creates the exchange of a request whose stream opened, and hands its response source to
    /// the submitter. The submission lives until then, so that a callback that panics first still
    /// fails the request.
    fn commit<T: Transport>(
        &mut self,
        t: &mut T,
        id: StreamId,
        mut submission: Submission,
        size: HttpHeaderSize,
    ) {
        let state = &mut self.state;
        state.shared.commit(&mut submission.reservation);
        let committed = state.shared.committed.get();
        submission.status.sequence.set(Some(committed));
        state.shared.committed.set(committed + 1);

        let block = state.out.split().freeze();
        let mut header = BytesMut::new();
        encode_frame_header(&mut header, FrameType::HEADERS, block.len() as u64)
            .expect("a field section's length fits a frame header");
        let headers = &mut submission.headers;
        headers.on_headers_encoded(size);
        cancel_byte_events(
            headers,
            &HttpError::with_message(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"owned HTTP/3 does not deliver byte events",
            ),
        );
        let head_request = headers.headers().request_method() == Some("HEAD");

        let cell = Arc::new(CreditCell::new(id, Arc::clone(&state.shared.work)));
        let signals = Rc::new(ResponseSignals {
            cell: Arc::clone(&cell),
            failed: Cell::new(false),
        });
        let response = HttpResponseSource::new_shared(
            http_stream_id(id),
            Rc::clone(&signals) as Rc<dyn HttpStreamSourceSharedCallback>,
            state.response_window,
            state.host.clone(),
        )
        .expect("the settings bound the response window to the source's range");
        // RFC 9110: a response to HEAD does not carry content, whatever its content-length.
        if head_request {
            response.skip_content_length_validation();
        }
        let mut cancellation_wake = submission.cancellation_wake.take();
        if let Some(registration) = &mut cancellation_wake
            && registration.update_waker(&Waker::from(Arc::new(StreamWaker(Arc::clone(&cell)))))
        {
            cell.wake_stream();
        }
        let limits = FrameLimits {
            max_field_section_payload: usize::try_from(state.max_field_section_size)
                .unwrap_or(usize::MAX),
            ..FrameLimits::default()
        };
        self.exchanges.insert(
            id,
            Exchange {
                decoder: FrameDecoder::new(StreamKind::Request, Role::Client, limits),
                producer: response.producer(),
                signals,
                status: Rc::clone(&submission.status),
                cancellation_wake,
                response: Response::Head,
                head_request,
                content: Content::Unbounded,
                interim: 0,
                trailers: None,
                head: Some((header.freeze(), block)),
                pending: BufQueue::new(usize::MAX),
                fin: false,
                discard: false,
                parsed: 0,
                consumed: 0,
                overhead: 0,
                handed: 0,
                read: 0,
            },
        );
        t.stream_waker(id).wake();
        submission.status.acknowledge(http_stream_id(id), response);
    }

    fn request_ready<T: Transport>(&mut self, t: &mut T, id: StreamId, ready: StreamReady) {
        match ready {
            StreamReady::Opened | StreamReady::Readable | StreamReady::Finished => {
                self.read_response(t, id);
            }
            StreamReady::Reset { code, .. } => {
                let error = HttpError::with_message(
                    fields::peer_error_code(code.0.into_inner()),
                    b"peer reset the request stream",
                );
                if let Ok(mut stream) = t.stream(id) {
                    let _ = stream.reset(app_code(H3ErrorCode::REQUEST_CANCELLED));
                }
                self.fail_response(id, &error);
            }
            StreamReady::Closed => self.release_exchange(id),
            StreamReady::Writable
            | StreamReady::Sent
            | StreamReady::Progress
            | StreamReady::CreditRaised
            | StreamReady::Stopped { .. } => {}
        }
    }

    /// Parses what the request stream has received into its response, and applies the credit its
    /// reader returned. Cancels the stream once the request is cancelled, or its reader dropped or
    /// stopped an unfinished response, and consumes the bytes of a response that is not read
    /// further.
    fn read_response<T: Transport>(&mut self, t: &mut T, id: StreamId) {
        let Some(exchange) = self.exchanges.get_mut(&id) else {
            return;
        };
        if exchange.response.open() {
            if let Some(error) = exchange.status.selected_error() {
                return self.reset_exchange(t, id, H3ErrorCode::REQUEST_CANCELLED, &error);
            }
            if !exchange.producer.is_live() || exchange.signals.failed.get() {
                let error = HttpError::with_message(
                    HttpErrorCode::CANCEL,
                    b"the response's reader stopped",
                );
                return self.reset_exchange(t, id, H3ErrorCode::REQUEST_CANCELLED, &error);
            }
        } else if !exchange.producer.is_live() || exchange.signals.failed.get() {
            exchange.discard = true;
        }
        if exchange.discard {
            return release(t, id);
        }
        match read_frames(t, &mut self.state, id, exchange) {
            Verdict::Continue => {}
            Verdict::Stream(code) => self.fail_stream(t, id, code),
            Verdict::Connection(code) => self.connection_error(t, code),
        }
    }

    fn fail_stream<T: Transport>(&mut self, t: &mut T, id: StreamId, code: H3ErrorCode) {
        let error = HttpError::with_message(error_code(code), b"HTTP/3 stream error");
        self.reset_exchange(t, id, code, &error);
    }

    /// Resets both halves of a request stream, stops its request, and fails its response with
    /// `error`. Its bytes are consumed unread from now on: once the peer's FIN has arrived, the
    /// transport refuses STOP_SENDING, and only consuming the bytes ends the receive half.
    fn reset_exchange<T: Transport>(
        &mut self,
        t: &mut T,
        id: StreamId,
        code: H3ErrorCode,
        error: &HttpError,
    ) {
        abort_stream(t, id, code);
        release(t, id);
        if let Some(exchange) = self.exchanges.get_mut(&id) {
            exchange.head = None;
            drop(exchange.pending.take());
            exchange.fin = true;
            exchange.discard = true;
        }
        self.fail_response(id, error);
    }

    /// Fails the response of stream `id` with `error` unless it has ended.
    fn fail_response(&mut self, id: StreamId, error: &HttpError) {
        let Some(exchange) = self.exchanges.get_mut(&id) else {
            return;
        };
        if exchange.response.open() {
            exchange.settle(Response::Failed);
            exchange
                .producer
                .abort_with_error(error.clone(), b"HTTP/3 request failed");
        }
    }

    /// Removes the exchange of a closed stream, which returns its slot.
    fn release_exchange(&mut self, id: StreamId) {
        let Some(exchange) = self.exchanges.remove(&id) else {
            return;
        };
        let shared = &self.state.shared;
        shared.active.set(shared.active.get() - 1);
        if exchange.response.open() {
            exchange.producer.abort(
                HttpErrorCode::STREAM_CLOSED,
                b"HTTP/3 stream closed before its response ended",
            );
        }
    }

    /// Closes the connection with `code` and fails every exchange.
    fn connection_error<T: Transport>(&mut self, t: &mut T, code: H3ErrorCode) {
        if self.state.closed {
            return;
        }
        self.close(t, code);
        let error = HttpError::with_message(error_code(code), b"HTTP/3 connection error");
        self.state.local_error = Some(error.clone());
        self.fail_all(&error);
    }

    /// Fails every exchange whose response is not whole, and every queued request.
    fn fail_all(&mut self, error: &HttpError) {
        for (_, exchange) in self.exchanges.drain() {
            if exchange.response.open() {
                exchange
                    .producer
                    .abort_with_error(error.clone(), b"HTTP/3 connection closed");
            }
        }
        self.state.shared.active.set(0);
        self.state.shared.close(error.clone());
    }

    fn connection_closed(&mut self, reason: CloseReason, initiator: Initiator) {
        let idle = self.exchanges.is_empty() && self.state.shared.queued.borrow().is_empty();
        let graceful = match reason {
            CloseReason::Application { code, .. } => {
                code.0.into_inner() == H3ErrorCode::NO_ERROR.as_u64()
            }
            CloseReason::Silent => {
                self.state.connected && initiator == Initiator::IdleTimeout && idle
            }
            CloseReason::Transport { .. } | CloseReason::NoCommonVersion => false,
        };
        let error = match initiator {
            Initiator::Local => self.state.local_error.take().unwrap_or_else(|| {
                HttpError::with_message(HttpErrorCode::CANCEL, b"HTTP/3 connection closed")
            }),
            Initiator::Internal => {
                HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, b"HTTP/3 connection failed")
            }
            _ => HttpError::with_message(HttpErrorCode::TRANSPORT_EOF, b"HTTP/3 connection closed"),
        };
        self.state.closed = true;
        self.state.shared.finished.set(true);
        if !self.state.connected {
            self.state.shared.connected.set(Err(HttpError::with_message(
                HttpErrorCode::CONNECT_ERROR,
                b"HTTP/3 connection closed before its handshake completed",
            )));
        }
        self.fail_all(&error);
        self.state.outcome = Some(if graceful { Ok(()) } else { Err(error) });
    }

    /// Resolves what the handles wait on when the session goes without the connection's
    /// `Drained` event.
    fn lost(&mut self) {
        let error = HttpError::with_message(HttpErrorCode::DROPPED, b"HTTP/3 session dropped");
        self.state.shared.finished.set(true);
        self.state.shared.connected.set(Err(error.clone()));
        let outcome = self.state.outcome.take().unwrap_or(Err(error.clone()));
        self.state.shared.ended.set(outcome);
        self.fail_all(&error);
    }

    fn uni_index(&self, id: StreamId) -> Option<usize> {
        self.state.uni.iter().position(|stream| stream.id == id)
    }

    fn uni_ready<T: Transport>(&mut self, t: &mut T, id: StreamId, ready: StreamReady) {
        match ready {
            StreamReady::Opened | StreamReady::Readable | StreamReady::Finished => {
                let index = self.uni_index(id).unwrap_or_else(|| {
                    self.state.uni.push(UniStream {
                        id,
                        kind: UniKind::Header(UniStreamHeaderDecoder::new(Role::Client)),
                        fin: false,
                    });
                    self.state.uni.len() - 1
                });
                // With coalesced edges, a FIN can come with an edge of any kind.
                if ready == StreamReady::Finished
                    || t.stream(id).is_ok_and(|stream| stream.peer_finished())
                {
                    self.state.uni[index].fin = true;
                }
                self.read_uni(t, index);
            }
            StreamReady::Reset { .. } | StreamReady::Closed => {
                if let Some(index) = self.uni_index(id) {
                    if self.state.uni[index].kind.critical() {
                        self.connection_error(t, H3ErrorCode::CLOSED_CRITICAL_STREAM);
                    } else {
                        self.state.uni.remove(index);
                    }
                }
            }
            StreamReady::Writable
            | StreamReady::Sent
            | StreamReady::Progress
            | StreamReady::CreditRaised
            | StreamReady::Stopped { .. } => {}
        }
    }

    /// Reads a peer unidirectional stream: its type, then its frames or instructions.
    fn read_uni<T: Transport>(&mut self, t: &mut T, index: usize) {
        loop {
            let id = self.state.uni[index].id;
            let (verdict, retyped) = read_uni_step(t, &mut self.state, index);
            if let Verdict::Connection(code) | Verdict::Stream(code) = verdict {
                return self.connection_error(t, code);
            }
            if !retyped {
                break;
            }
            if matches!(self.state.uni[index].kind, UniKind::Discard)
                && let Ok(mut stream) = t.stream(id)
            {
                let _ = stream.stop_sending(app_code(H3ErrorCode::STREAM_CREATION_ERROR));
            }
        }
        let stream = &self.state.uni[index];
        if !stream.fin {
            return;
        }
        if stream.kind.critical() {
            return self.connection_error(t, H3ErrorCode::CLOSED_CRITICAL_STREAM);
        }
        let drained = t
            .stream(stream.id)
            .map_or(true, |stream| stream.readable().is_empty());
        if drained {
            self.state.uni.remove(index);
        }
    }
}

/// Returns the control stream's header and SETTINGS frame: a QPACK dynamic table capacity of 0 and
/// 0 blocked streams, the largest field section accepted, and a reserved setting, which the peer
/// must ignore (RFC 9114).
fn settings(max_field_section_size: u64) -> Bytes {
    let random = RandomState::new().hash_one(0u8);
    let mut settings = Settings::new();
    let entries = [
        (SettingId::QPACK_MAX_TABLE_CAPACITY, 0),
        (SettingId::QPACK_BLOCKED_STREAMS, 0),
        (SettingId::MAX_FIELD_SECTION_SIZE, max_field_section_size),
        (SettingId::grease(random % 64), (random >> 32) & 0xff),
    ];
    for (id, value) in entries {
        settings
            .set(id, value)
            .expect("the settings are defined and their values fit");
    }
    let mut out = BytesMut::new();
    UniStreamHeader::Control
        .encode(&mut out)
        .expect("the control stream header encodes");
    Frame::Settings(settings)
        .encode(&mut out)
        .expect("SETTINGS encodes");
    out.freeze()
}

/// Takes one step of reading a peer unidirectional stream. Returns the verdict and whether this
/// step read the stream's type, in which case the caller reads again.
fn read_uni_step<T: Transport>(t: &mut T, state: &mut State, index: usize) -> (Verdict, bool) {
    let id = state.uni[index].id;
    let Ok(stream) = t.stream(id) else {
        return (Verdict::Continue, false);
    };
    state.segments.clear();
    state.segments.extend(stream.readable().segments().cloned());
    let mut used = 0usize;
    let mut verdict = Verdict::Continue;
    let mut retyped = false;
    match &mut state.uni[index].kind {
        UniKind::Header(decoder) => {
            for segment in &state.segments {
                let mut input = segment.clone();
                let header = decoder.decode(&mut input);
                used += segment.len() - input.len();
                match header {
                    Ok(None) => continue,
                    Ok(Some(header)) => {
                        let kind = match header {
                            UniStreamHeader::Control if !state.peer_control => {
                                state.peer_control = true;
                                UniKind::Control(FrameDecoder::new(
                                    StreamKind::Control,
                                    Role::Client,
                                    FrameLimits::default(),
                                ))
                            }
                            UniStreamHeader::QpackEncoder if !state.peer_encoder => {
                                state.peer_encoder = true;
                                UniKind::QpackEncoder
                            }
                            UniStreamHeader::QpackDecoder if !state.peer_decoder => {
                                state.peer_decoder = true;
                                UniKind::QpackDecoder
                            }
                            // A second control or QPACK stream (RFC 9114, RFC 9204).
                            UniStreamHeader::Control
                            | UniStreamHeader::QpackEncoder
                            | UniStreamHeader::QpackDecoder => {
                                verdict = Verdict::Connection(H3ErrorCode::STREAM_CREATION_ERROR);
                                break;
                            }
                            // The client never sends MAX_PUSH_ID, so every push ID is above its
                            // limit (RFC 9114).
                            UniStreamHeader::Push { .. } => {
                                verdict = Verdict::Connection(H3ErrorCode::ID_ERROR);
                                break;
                            }
                            UniStreamHeader::Unknown(_) => UniKind::Discard,
                        };
                        state.uni[index].kind = kind;
                        retyped = true;
                        break;
                    }
                    Err(error) => {
                        verdict = Verdict::Connection(error.code());
                        break;
                    }
                }
            }
        }
        UniKind::Control(decoder) => {
            'segments: for segment in &state.segments {
                let mut input = segment.clone();
                loop {
                    match decoder.decode(&mut input) {
                        Ok(None) => break,
                        // The client never permits a push, so a push ID cannot be cancelled.
                        Ok(Some(Frame::CancelPush(_))) => {
                            verdict = Verdict::Connection(H3ErrorCode::ID_ERROR);
                            break 'segments;
                        }
                        Ok(Some(Frame::Settings(settings))) => {
                            state.peer_max_field_section_size = settings.max_field_section_size();
                        }
                        Ok(Some(_)) => {}
                        Err(error) => {
                            verdict = Verdict::Connection(error.code());
                            break 'segments;
                        }
                    }
                }
                used += segment.len();
            }
        }
        UniKind::QpackEncoder | UniKind::QpackDecoder => {
            state.scratch.clear();
            for segment in &state.segments {
                state.scratch.extend_from_slice(segment);
            }
            let fed = if matches!(state.uni[index].kind, UniKind::QpackEncoder) {
                state
                    .qpack_decoder
                    .feed_encoder_stream(&state.scratch)
                    .map_err(|_| QPACK_ENCODER_STREAM_ERROR)
            } else {
                state
                    .qpack_encoder
                    .feed_decoder_stream(&state.scratch)
                    .map_err(|_| QPACK_DECODER_STREAM_ERROR)
            };
            match fed {
                Ok(n) => used = n,
                Err(code) => verdict = Verdict::Connection(qpack_code(code)),
            }
        }
        UniKind::Discard => used = state.segments.iter().map(Bytes::len).sum(),
    }
    drop(stream);
    if used > 0
        && let Ok(mut stream) = t.stream(id)
    {
        let _ = stream.consume(used);
    }
    (verdict, retyped)
}

/// Parses the request stream's received bytes into the response, within the room its source
/// has, applies the credit its reader returned, and ends the response at the FIN.
fn read_frames<T: Transport>(
    t: &mut T,
    state: &mut State,
    id: StreamId,
    exchange: &mut Exchange,
) -> Verdict {
    exchange.read = (exchange.read + exchange.signals.cell.take()).min(exchange.handed);
    if !exchange.response.open() {
        settle_credit(t, id, exchange);
        return Verdict::Continue;
    }
    let Ok(stream) = t.stream(id) else {
        return Verdict::Continue;
    };
    let fin = stream.peer_finished();
    let readable = stream.readable();
    let end = exchange.consumed + readable.chain_length() as u64;
    let mut skip = (exchange.parsed - exchange.consumed) as usize;
    state.segments.clear();
    for segment in readable.segments() {
        if skip >= segment.len() {
            skip -= segment.len();
            continue;
        }
        state.segments.push(segment.slice(skip..));
        skip = 0;
    }
    drop(stream);
    let now = t.now();

    let segments = mem::take(&mut state.segments);
    let mut verdict = Verdict::Continue;
    'segments: for segment in &segments {
        let mut position = 0;
        while position < segment.len() {
            let room = exchange.room(state.response_window);
            if room == 0 {
                break 'segments;
            }
            let mut input = segment.slice(position..segment.len().min(position + room));
            let before = input.len();
            let frame = exchange.decoder.decode(&mut input);
            let used = before - input.len();
            position += used;
            exchange.parsed += used as u64;
            verdict = match frame {
                Ok(Some(Frame::Data(data))) => {
                    exchange.overhead += (used - data.len()) as u64;
                    on_data(exchange, data)
                }
                Ok(Some(Frame::Headers(block))) => {
                    exchange.overhead += used as u64;
                    let complete = fin && exchange.parsed == end;
                    on_headers(state, id, exchange, &block, complete, now)
                }
                // The client never sends MAX_PUSH_ID, so every push ID is above its limit.
                Ok(Some(Frame::PushPromise { .. })) => Verdict::Connection(H3ErrorCode::ID_ERROR),
                Ok(_) => {
                    exchange.overhead += used as u64;
                    Verdict::Continue
                }
                Err(error) => Verdict::Connection(error.code()),
            };
            if verdict != Verdict::Continue {
                break 'segments;
            }
        }
    }
    state.segments = segments;
    settle_credit(t, id, exchange);
    if verdict != Verdict::Continue {
        return verdict;
    }
    if fin && exchange.parsed == end {
        return end_response(exchange);
    }
    Verdict::Continue
}

fn on_data(exchange: &mut Exchange, data: Bytes) -> Verdict {
    match exchange.response {
        Response::Body => {}
        // RFC 9114 forbids DATA before the final head or after the trailers.
        Response::Head | Response::Trailers => {
            return Verdict::Connection(H3ErrorCode::FRAME_UNEXPECTED);
        }
        Response::Complete | Response::Failed => return Verdict::Continue,
    }
    let len = data.len();
    if len == 0 {
        return Verdict::Continue;
    }
    match &mut exchange.content {
        Content::Unbounded => {}
        Content::Forbidden => return Verdict::Stream(H3ErrorCode::MESSAGE_ERROR),
        Content::Remaining(remaining) => match remaining.checked_sub(len as u64) {
            Some(left) => *remaining = left,
            None => return length_mismatch(exchange),
        },
    }
    exchange.handed += len as u64;
    let body =
        BufQueue::from_bytes(data, len).expect("a queue sized for its one segment accepts it");
    if exchange.producer.body(body, 0, false) == FlowControlState::Error {
        // The source does not take the bytes, so they count as read.
        exchange.read += len as u64;
    }
    Verdict::Continue
}

/// Decodes a HEADERS frame: an interim or final response head, or the trailers. `complete` is
/// whether the peer's FIN directly follows the frame. A head starts at `now`, the phase's reading.
fn on_headers(
    state: &mut State,
    id: StreamId,
    exchange: &mut Exchange,
    block: &[u8],
    complete: bool,
    now: Instant,
) -> Verdict {
    let max_size = state.max_field_section_size;
    let decoder = &mut state.qpack_decoder;
    match exchange.response {
        Response::Head => {
            let head = match fields::decode_response(decoder, id.into_inner(), block, max_size, now)
            {
                Ok(head) => head,
                Err(error) => return field_verdict(error),
            };
            let status = head.response_status();
            if status.is_some_and(|status| status < 200) {
                // A response's interim heads, read or not, together stay within the limit of one
                // field section, which bounds what the source queues until they are read.
                exchange.interim += u64::from(head.ingress_header_size().uncompressed);
                if exchange.interim > max_size {
                    return Verdict::Stream(H3ErrorCode::EXCESSIVE_LOAD);
                }
                exchange.producer.headers_boxed(head, false);
                return Verdict::Continue;
            }
            exchange.content = if exchange.head_request || matches!(status, Some(204 | 304)) {
                Content::Forbidden
            } else {
                fields::content_length(&head).map_or(Content::Unbounded, Content::Remaining)
            };
            let complete = complete && !matches!(exchange.content, Content::Remaining(1..));
            exchange.producer.headers_boxed(head, complete);
            if complete {
                exchange.settle(Response::Complete);
            } else {
                exchange.response = Response::Body;
            }
            Verdict::Continue
        }
        Response::Body => {
            match fields::decode_trailers(decoder, id.into_inner(), block, max_size) {
                Ok(trailers) => {
                    exchange.response = Response::Trailers;
                    exchange.trailers = Some(trailers);
                    Verdict::Continue
                }
                Err(error) => field_verdict(error),
            }
        }
        // RFC 9114 forbids a HEADERS frame after the trailers.
        Response::Trailers => Verdict::Connection(H3ErrorCode::FRAME_UNEXPECTED),
        Response::Complete | Response::Failed => Verdict::Continue,
    }
}

/// Ends a response once the peer's FIN arrived and every byte before it was parsed.
fn end_response(exchange: &mut Exchange) -> Verdict {
    if let Err(error) = exchange.decoder.finish() {
        return Verdict::Connection(error.code());
    }
    match exchange.response {
        Response::Head => {
            exchange.settle(Response::Failed);
            exchange.producer.abort(
                HttpErrorCode::PROTOCOL_ERROR,
                b"HTTP/3 response ended before its final head",
            );
        }
        Response::Body | Response::Trailers => {
            if matches!(exchange.content, Content::Remaining(1..)) {
                return length_mismatch(exchange);
            }
            exchange.settle(Response::Complete);
            match exchange.trailers.take() {
                // The source leaves the body open after trailers; the trailers end the message.
                Some(trailers) => {
                    if exchange.producer.trailers(trailers) {
                        exchange.producer.eom();
                    }
                }
                None => {
                    exchange.producer.eom();
                }
            }
        }
        Response::Complete | Response::Failed => {}
    }
    Verdict::Continue
}

/// Fails a response whose content does not match its content-length, which makes it malformed
/// (RFC 9114).
fn length_mismatch(exchange: &mut Exchange) -> Verdict {
    exchange.producer.abort(
        HttpErrorCode::CONTENT_LENGTH_MISMATCH,
        b"HTTP/3 response content does not match its content-length",
    );
    Verdict::Stream(H3ErrorCode::MESSAGE_ERROR)
}

/// Returns the credit of the bytes parsed that are not body data and of the body bytes the
/// reader consumed. Body bytes stay shared with the source until then.
fn settle_credit<T: Transport>(t: &mut T, id: StreamId, exchange: &mut Exchange) {
    let target = exchange.overhead + exchange.read;
    if target <= exchange.consumed {
        return;
    }
    if let Ok(mut stream) = t.stream(id)
        && stream
            .consume((target - exchange.consumed) as usize)
            .is_ok()
    {
        exchange.consumed = target;
    }
}
