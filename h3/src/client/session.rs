/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The client session of one connection, written against the transport seam. An exchange keeps
//! its admission slot until its stream's `Closed` edge, however its response ended, but a draining
//! connection closes as soon as the response of every exchange has ended and the peer has
//! acknowledged every request body.

use std::cell::RefCell;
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
use std::task::ready;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use bytes::BytesMut;
use mvfstr_driver::Conn;
use mvfstr_driver::DatagramSink;
use mvfstr_driver::QuicSession;
use mvfstr_driver::SendSink;
use mvfstr_proto::BufQueue;
use mvfstr_proto::CloseReason;
use mvfstr_proto::ConnEvent;
use mvfstr_proto::Dir;
use mvfstr_proto::Initiator;
use mvfstr_proto::OpenError;
use mvfstr_proto::SendError;
use mvfstr_proto::SendOrder;
use mvfstr_proto::Side;
use mvfstr_proto::StreamId;
use mvfstr_proto::StreamReady;
use mvfstr_proto::TransportErrorCode;
use roxygen_core::body_event_queue::HttpBodyTransfer;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpBodyEventKind;
use roxygen_core::events::ResumeFuture;
use roxygen_core::events::ResumeStatus;
use roxygen_core::headers::HttpHeaders;
use roxygen_core::http::HttpHeaderSize;
use roxygen_core::ids::StreamId as HttpStreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::stream_source::FlowControlState;
use roxygen_core::stream_source::HttpResponseSource;
use roxygen_core::stream_source::HttpStreamSourceProducer;
use roxygen_core::stream_source::HttpStreamSourceSharedCallback;
use roxygen_qpack::QPACK_DECODER_STREAM_ERROR;
use roxygen_qpack::QPACK_ENCODER_STREAM_ERROR;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::cancellation::CancellationWakeRegistration;
use roxygen_runtime::host::Host;

use super::H3ClientSettings;
use super::H3Failure;
use super::H3FailureKind;
use super::H3FailureScope;
use super::datagrams::RequestDatagrams;
use super::handle::OwnedH3UpstreamHandle;
use super::handle::Panic;
use super::handle::RequestStatus;
use super::handle::Shared;
use super::handle::Submission;
use super::handle::cancel_byte_events;
use super::handle::contain;
use super::handle::resume;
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
use crate::codec::varint::decode_varint;
use crate::credit::CreditCell;
use crate::credit::WorkQueue;
use crate::datagrams::DatagramQueue;
use crate::datagrams::ExchangeDatagrams;
use crate::datagrams::Pass;
use crate::fields;
use crate::session::CONTROL_ORDER;
use crate::session::EVENTS_PER_POLL;
use crate::session::MAX_BODY_POLL;
use crate::session::Stop;
use crate::session::Verdict;
use crate::session::abort_stream;
use crate::session::app_code;
use crate::session::body_maximum;
#[cfg(test)]
use crate::session::count_read_slice;
use crate::session::error_code;
use crate::session::field_verdict;
use crate::session::flush;
use crate::session::http_stream_id;
use crate::session::qpack_code;
use crate::session::release;
use crate::session::stage;
use crate::transport::DatagramPullSink;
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
                source_window: settings.source_window,
                connect_timeout: settings.connect_timeout,
                handshake_deadline: None,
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
                peer_settings: None,
                datagrams: settings
                    .datagrams
                    .then(|| Arc::new(DatagramQueue::default())),
                datagram_scratch: Vec::new(),
                goaway: None,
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

    fn poll_datagrams(&mut self, cx: &mut Context<'_>, sink: &mut DatagramSink<'_>) -> Poll<()> {
        self.core.poll_datagrams(cx, sink)
    }

    fn poll_session(&mut self, cx: &mut Context<'_>, conn: &mut Conn<'_>) -> Poll<()> {
        self.core.poll_session(cx, conn)
    }

    fn deadline(&self) -> Option<Instant> {
        self.core.deadline()
    }

    fn on_quiesce(&mut self, conn: &mut Conn<'_>) {
        self.core.on_quiesce(conn);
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
    /// The receive window of each response source: the most that the transport can hold for one
    /// response, which a close hands over whole.
    source_window: u32,
    connect_timeout: Option<Duration>,
    /// When an unfinished handshake fails, from the first callback and the connect timeout.
    handshake_deadline: Option<Instant>,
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
    /// The peer's SETTINGS, once they arrive. The control stream carries them once, as its
    /// first frame.
    peer_settings: Option<PeerSettings>,
    /// The tunnels ready for a datagram poll, when the connection offers datagrams.
    datagrams: Option<Arc<DatagramQueue>>,
    datagram_scratch: Vec<StreamId>,
    /// The stream ID of a GOAWAY that the control stream carried and the session has not acted on.
    goaway: Option<u64>,
    /// The peer's unidirectional streams still being read.
    uni: Vec<UniStream>,
    qpack_decoder: roxygen_qpack::Decoder,
    qpack_encoder: roxygen_qpack::Encoder,
    work_scratch: Vec<StreamId>,
    /// Slices of the stream being read, emptied before its bytes are consumed: the transport
    /// frees or reuses a received page only once every slice of it is dropped.
    segments: Vec<Bytes>,
    scratch: Vec<u8>,
    names: Vec<u8>,
    out: BytesMut,
}

impl State {
    /// Returns the largest field section the peer accepts, once its SETTINGS have arrived and
    /// set one.
    fn peer_max_field_section_size(&self) -> Option<u64> {
        self.peer_settings
            .as_ref()
            .and_then(|settings| settings.max_field_section_size)
    }
}

/// What the peer's SETTINGS change about what this client sends.
struct PeerSettings {
    /// The largest field section the peer accepts, or `None` for the default, unlimited.
    max_field_section_size: Option<u64>,
    /// Whether the peer offered Extended CONNECT with SETTINGS_ENABLE_CONNECT_PROTOCOL = 1.
    extended_connect: bool,
    /// Whether the peer offered HTTP Datagrams with SETTINGS_H3_DATAGRAM = 1.
    datagrams: bool,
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
    id: StreamId,
    decoder: FrameDecoder,
    producer: HttpStreamSourceProducer,
    signals: Rc<ResponseSignals>,
    status: Rc<RequestStatus>,
    /// The response source of a submission with response interest, until its first head or its
    /// end.
    undelivered: Option<HttpResponseSource>,
    /// Queues the stream when the request's cancellation fires, while the exchange is busy.
    cancellation_wake: Option<CancellationWakeRegistration>,
    response: Response,
    head_request: bool,
    /// Whether the request is a CONNECT, whose stream carries only DATA after its head.
    connect: bool,
    /// Whether a 2xx response to a CONNECT made the stream a tunnel (RFC 9114).
    tunnel: bool,
    content: Content,
    /// The size of the interim heads so far, as RFC 9114 counts a field section.
    interim: u64,
    /// The trailers, which reach the source once the FIN ends the response.
    trailers: Option<HttpHeaders>,
    /// Whether the peer has reset or refused the stream.
    peer_reset: bool,
    /// Whether this client has reset the stream.
    local_reset: bool,
    /// The request's HEADERS frame header and field section, until staged.
    head: Option<(Bytes, Bytes)>,
    /// The request's body, until its end is staged.
    upload: Option<Upload>,
    /// The error of a failed upload, for the session to reset the stream with.
    upload_failure: Option<HttpError>,
    /// The request producer's completion of a submission with response interest.
    producer_completion: Option<IngressCompletion>,
    /// Request bytes that did not fit the allowance.
    pending: BufQueue,
    /// Whether the request's send half has ended: its FIN is staged, or the stream was reset or
    /// stopped.
    fin: bool,
    /// Whether the request's body is acknowledged: true for a request without a body, once the
    /// peer has acknowledged the body and the FIN, and once the send half is reset.
    acknowledged: bool,
    /// Whether the stream's bytes are consumed unread, as the response will not be read further.
    discard: bool,
    /// Stream bytes parsed, consumed from the transport, and parsed that are not body data.
    parsed: u64,
    consumed: u64,
    overhead: u64,
    /// Body bytes handed to the source, and those its reader has consumed.
    handed: u64,
    read: u64,
    /// The datagram state of a tunnel with datagram hooks. Only such a tunnel gets a
    /// waker and a place in the ready queue.
    datagrams: Option<Datagrams>,
}

/// What a committed tunnel keeps for its datagrams.
struct Datagrams {
    request: RequestDatagrams,
    queue: ExchangeDatagrams,
    /// Whether the whole request head has reached the stream's sink. The tunnel queues for
    /// its first datagram poll then, and receiving starts at the same boundary. Staging the
    /// head does not put it on the wire first, since the scheduler can send a datagram that
    /// ties with the stream's send order ahead of data that it is still holding.
    head_staged: bool,
}

impl Exchange {
    /// Returns the body bytes the source can still take.
    fn room(&self, window: u32) -> usize {
        u64::from(window).saturating_sub(self.handed - self.read) as usize
    }

    /// Whether a message of the exchange is still in progress: its response, or its request,
    /// until the request's send half ends.
    fn live(&self) -> bool {
        self.response.open() || !self.fin
    }

    /// Whether the exchange keeps a draining connection open: it is live, or the peer has not
    /// acknowledged its request's body, which a close would drop.
    fn busy(&self) -> bool {
        self.live() || !self.acknowledged
    }

    /// Retires the request's cancellation listener once the exchange is not busy, after which a
    /// cancellation does not reset the stream.
    fn retire_cancellation(&mut self) {
        if !self.busy() {
            drop(self.cancellation_wake.take());
        }
    }

    /// Aborts the response's source with `error` and ends the response as failed, unless it has
    /// ended. A callback that panics unwinds once the receive outcome is recorded.
    fn fail_response(&mut self, error: &HttpError, reason: &[u8]) {
        if self.response.open() {
            let mut first = None;
            contain(&mut first, || {
                self.producer.abort_with_error(error.clone(), reason);
            });
            contain(&mut first, || self.settle(Response::Failed));
            contain(&mut first, || {
                self.end_datagram_receive(Err(error.clone()));
            });
            resume(first);
        }
    }

    /// Ends the datagram send side, unless it has ended.
    fn end_datagram_send(&self, result: Result<(), HttpError>) {
        if let Some(datagrams) = &self.datagrams {
            datagrams.request.end_send(result);
        }
    }

    /// Ends the datagram receive side, unless it has ended.
    fn end_datagram_receive(&self, result: Result<(), HttpError>) {
        if let Some(datagrams) = &self.datagrams {
            datagrams.request.end_receive(result);
        }
    }

    /// Whether the exchange resets in the service pass that follows the current callback:
    /// its request is cancelled, its upload failed, or its reader dropped or stopped an
    /// unfinished response. The datagram and stream pulls run outside that pass, so they
    /// check this and leave the ending to the reset. A reader that went after the response
    /// ended does not count, so an upload can go on after a whole response.
    fn doomed(&self) -> bool {
        self.status.cause_selected()
            || self.upload_failure.is_some()
            || (self.response.open() && (!self.producer.is_live() || self.signals.failed()))
    }

    /// Whether `local_ending` has an ending to take, without taking it.
    fn has_local_ending(&self) -> bool {
        self.upload_failure.is_some()
            || (self.busy() && self.status.cause_selected())
            || (self.response.open() && (!self.producer.is_live() || self.signals.failed()))
    }

    /// Takes the local ending that the session already has for the exchange, with the
    /// code that resets its stream. An upload failure comes first, with the request
    /// producer's failure in its place where one failed, then a cause that the caller
    /// selected for a busy exchange, and then a reader that stopped or dropped an open
    /// response. The reset, the peer-driven paths and teardown all take it from here,
    /// so a peer event or a close does not replace it. A reader that stopped keeps its own error,
    /// while `NO_ERROR` and a missing error report `CANCEL`.
    fn local_ending(&mut self) -> Option<(HttpError, H3ErrorCode)> {
        if let Some(error) = self.upload_failure.take() {
            let error = self.producer_failure().unwrap_or(error);
            // RFC 9114: an error in a tunnel's TCP connection is H3_CONNECT_ERROR.
            let code = if self.tunnel && error.code() == HttpErrorCode::CONNECT_ERROR {
                H3ErrorCode::CONNECT_ERROR
            } else {
                H3ErrorCode::REQUEST_CANCELLED
            };
            return Some((error, code));
        }
        if self.busy()
            && let Some(error) = self.status.selected_error()
        {
            return Some((error, H3ErrorCode::REQUEST_CANCELLED));
        }
        if self.response.open() && (!self.producer.is_live() || self.signals.failed()) {
            let error = self
                .signals
                .error()
                .filter(|error| error.code() != HttpErrorCode::NO_ERROR)
                .unwrap_or_else(|| {
                    HttpError::with_message(HttpErrorCode::CANCEL, b"the response's reader stopped")
                });
            return Some((error, H3ErrorCode::REQUEST_CANCELLED));
        }
        None
    }

    /// Queues the tunnel for its first datagram poll once its whole head is staged. The
    /// caller runs this after the stage or flush that emptied the pending bytes, so a head
    /// the sink refused does not count as staged.
    fn note_head_staged(&mut self) {
        if self.head.is_some() || !self.pending.is_empty() {
            return;
        }
        if let Some(datagrams) = &mut self.datagrams
            && !datagrams.head_staged
        {
            datagrams.head_staged = true;
            datagrams.queue.wake();
        }
    }

    /// Ends the response, complete or failed, and hands the source to a submitter still waiting
    /// for it. A waiter that panics unwinds once a clean receive end is recorded.
    fn settle(&mut self, response: Response) {
        self.response = response;
        self.retire_cancellation();
        let mut first = None;
        contain(&mut first, || self.deliver());
        if response == Response::Complete {
            // The response's FIN is the receive side's clean end, whatever its status was.
            contain(&mut first, || self.end_datagram_receive(Ok(())));
        }
        resume(first);
    }

    /// Hands the response source to a submitter with response interest.
    fn deliver(&mut self) {
        if let Some(source) = self.undelivered.take() {
            self.status.acknowledge(http_stream_id(self.id), source);
        }
    }

    /// Ends the send half without sending the rest of the request, and stops its body's source
    /// with `error`. A waiter or callback that panics unwinds once both steps have run.
    fn abandon_request(&mut self, error: &HttpError) {
        self.head = None;
        drop(self.pending.take());
        self.fin = true;
        self.acknowledged = true;
        self.retire_cancellation();
        let mut first = None;
        // Before the upload's callbacks. A FIN staged earlier stays clean.
        contain(&mut first, || {
            self.end_datagram_send(Err(error.clone()));
        });
        if let Some(mut upload) = self.upload.take() {
            contain(&mut first, || {
                drop(upload.transfer.prepare_stop_and_clear(error.clone()));
            });
        }
        resume(first);
    }

    /// The request producer's failure, which a failed upload reports while the submitter waits
    /// for its response.
    fn producer_failure(&self) -> Option<HttpError> {
        self.undelivered.as_ref()?;
        match self
            .producer_completion
            .as_ref()
            .and_then(IngressCompletion::snapshot)
        {
            Some(Err(error)) => Some(error),
            _ => None,
        }
    }
}

/// A request body that is still being sent.
struct Upload {
    transfer: HttpBodyTransfer,
    /// The wait of a body source that suspended its events.
    resume: Option<ResumeFuture>,
    cancellation: CancellationToken,
    /// The largest maximum given to the read in progress. A read that waited may complete with
    /// up to that many bytes after the allowance shrank.
    offered: usize,
}

impl Upload {
    /// Polls the body's next event of at most `maximum` bytes.
    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        if let Some(resume) = &mut self.resume {
            if ready!(resume.as_mut().poll(cx)) == ResumeStatus::Cancelled {
                return Poll::Ready(Err(resume_cancelled()));
            }
            self.resume = None;
        }
        if ready!(self.transfer.poll_resume(cx)) == Some(ResumeStatus::Cancelled) {
            return Poll::Ready(Err(resume_cancelled()));
        }
        self.transfer
            .poll_read_body_event(cx, maximum, &self.cancellation)
    }
}

fn resume_cancelled() -> HttpError {
    HttpError::with_message(
        HttpErrorCode::CORO_CANCELLED,
        b"request body resume cancelled",
    )
}

/// The source's callbacks for one response: consumed bytes return credit through the cell, and
/// a reader stop or the source's end queues the stream, so that a dropped or stopped source
/// reaches the session.
struct ResponseSignals {
    cell: Arc<CreditCell>,
    /// The first error that the reader stopped with or that the source ended with. A stop
    /// while a read is pending defers the source's completion until that read retires, so
    /// `reading_stopped` records it when the stop installs it and a later completion does
    /// not clear it. The source reports an ingress abort without an error, so an error
    /// that the session itself aborted the producer with does not come back here.
    stopped: RefCell<Option<HttpError>>,
}

impl ResponseSignals {
    /// Whether the reader stopped or the source ended with an error of its own.
    fn failed(&self) -> bool {
        self.stopped.borrow().is_some()
    }

    /// The error that the reader stopped with. The clone comes out before any reset or
    /// callback runs, so the borrow does not cross one.
    fn error(&self) -> Option<HttpError> {
        self.stopped.borrow().clone()
    }
}

impl HttpStreamSourceSharedCallback for ResponseSignals {
    fn bytes_processed(&self, _id: HttpStreamId, amount: usize, _to_acknowledge: usize) {
        self.cell.add(amount as u64);
    }

    fn reading_stopped(&self, _id: HttpStreamId, error: &HttpError) {
        // As the error arrived: `local_ending` maps `NO_ERROR` to `CANCEL`.
        self.stopped
            .borrow_mut()
            .get_or_insert_with(|| error.clone());
        self.cell.wake_stream();
    }

    fn source_complete(&self, _id: HttpStreamId, error: Option<HttpError>) {
        if let Some(error) = error {
            self.stopped.borrow_mut().get_or_insert(error);
        }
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
        // The driver delivers events before it polls the session for an expired deadline.
        if matches!(event, ConnEvent::Connected) && self.deadline().is_some_and(|at| t.now() >= at)
        {
            self.handshake_timeout(t);
        }
        match event {
            ConnEvent::Connected if self.state.closed => {}
            ConnEvent::Connected if t.alpn() != Some(H3_ALPN) => self.refuse_protocol(t),
            ConnEvent::Connected => {
                let now = t.now();
                self.state.connected = true;
                self.state
                    .shared
                    .record(|times| times.connected = Some(now));
                self.state.shared.connected.set(Ok(()));
                self.open_control(t);
            }
            ConnEvent::Confirmed => {
                let now = t.now();
                self.state
                    .shared
                    .record(|times| times.confirmed = Some(now));
            }
            ConnEvent::StreamsAvailable { dir: Dir::Uni } if self.state.control_waiting => {
                self.open_control(t);
            }
            ConnEvent::StreamsAvailable { dir: Dir::Bi } => self.state.bidi_blocked = false,
            ConnEvent::DatagramsReadable => self.read_datagrams(t),
            ConnEvent::Closed { reason, initiator } => self.connection_closed(t, reason, initiator),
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
        // A cancelled connection does not run one more stream edge. The service pass
        // below still closes it, and a close event keeps its own rule for a whole response.
        if !self.state.closed && !self.state.shared.cancelled.get() {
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
        if self.deadline().is_some_and(|at| t.now() >= at) {
            self.handshake_timeout(t);
        }
        self.service(t);
        Poll::Pending
    }

    /// Returns when an unfinished handshake fails.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.state
            .handshake_deadline
            .filter(|_| !self.state.connected && !self.state.closed)
    }

    /// Closes admission when the driver quiesces, so that the connection closes as soon as every
    /// request has ended. Queued requests fail unprocessed, and an unfinished handshake fails, as
    /// on a lost worker.
    pub(crate) fn on_quiesce<T: Transport>(&mut self, t: &mut T) {
        self.start(t);
        if !self.state.connected && !self.state.closed {
            let code = H3ErrorCode::NO_ERROR;
            let error = local_close(H3FailureKind::WorkerLost, code).error(
                HttpErrorCode::DROPPED,
                b"the HTTP/3 client's worker is draining",
            );
            return self.fail_connection(t, code, error);
        }
        self.state.shared.drain(
            H3Failure::connection(H3FailureKind::WorkerLost, Initiator::Local).error(
                HttpErrorCode::REFUSED_STREAM,
                b"the HTTP/3 client's worker is draining",
            ),
        );
        self.service(t);
    }

    /// Stages the request of stream `id`: its head, its body and trailers, then its FIN.
    /// A request that the session is about to reset, or a connection that the caller
    /// cancelled, does not stage anything further, whether or not the request has hooks.
    /// Bytes that an earlier pull staged while the request was live stay staged, and a
    /// FIN among them stays clean.
    pub(crate) fn poll_send<S: PullSink>(
        &mut self,
        cx: &mut Context<'_>,
        id: StreamId,
        sink: &mut S,
    ) -> Poll<()> {
        if self.state.closed || self.state.shared.cancelled.get() {
            return Poll::Pending;
        }
        let Some(exchange) = self.exchanges.get_mut(&id) else {
            return Poll::Pending;
        };
        if exchange.fin || exchange.doomed() {
            return Poll::Pending;
        }
        let mut progress = false;
        let stop = match send_request(&mut self.state, exchange, cx, sink, &mut progress) {
            Ok(stop) => stop,
            Err(error) => {
                // A `PullSink` cannot reset the stream, so the read that this wake queues
                // resets it.
                exchange.upload_failure = Some(error);
                exchange.signals.cell.wake_stream();
                return Poll::Pending;
            }
        };
        // A pending body source has registered the waker, so a `Ready` would add an idle poll.
        if progress && stop != Stop::AppPending {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    /// Hands each received datagram to the tunnel of its Quarter Stream ID (RFC 9297). The
    /// session always drains the transport's queue: with datagrams off, on a closed
    /// connection and after a callback cancelled the connection, it drops what it drains,
    /// so an exact transport that takes DATAGRAM frames cannot fill its queue unread. A
    /// datagram is dropped unless its request has datagram hooks, the session has staged
    /// its whole request head, its response is still open and the request has not been
    /// cancelled. A Quarter Stream ID that does not decode or exceeds 2^60 - 1 closes the
    /// connection with H3_DATAGRAM_ERROR.
    fn read_datagrams<T: Transport>(&mut self, t: &mut T) {
        while let Some(datagram) = t.read_datagram() {
            if self.state.closed
                || self.state.shared.cancelled.get()
                || self.state.datagrams.is_none()
            {
                continue;
            }
            let Some((quarter, prefix)) = decode_varint(&datagram) else {
                return self.connection_error(t, H3ErrorCode::DATAGRAM_ERROR);
            };
            let Some(id) = StreamId::new(Side::Client, Dir::Bi, quarter) else {
                return self.connection_error(t, H3ErrorCode::DATAGRAM_ERROR);
            };
            let Some(exchange) = self.exchanges.get_mut(&id) else {
                continue;
            };
            // RFC 9297: a datagram that arrives after the receive side closed is dropped.
            // A request whose cause is selected or whose upload failed resets in the service
            // pass that follows this batch, so it does not take more here. Staging puts the
            // head in front of the transport, so a datagram for a head that is not staged
            // yet cannot answer that head. The session drops it, and it does not buffer it.
            if !exchange.response.open() || exchange.doomed() {
                continue;
            }
            if let Some(datagrams) = &mut exchange.datagrams
                && datagrams.head_staged
            {
                datagrams
                    .request
                    .hooks
                    .datagram_received(datagram.slice(prefix..));
            }
        }
    }

    /// Polls the tunnels queued for datagrams, oldest first and each at most once, until a
    /// push finds the sink full. The queue, fairness and wake rules are shared with the
    /// server session. The session does not poll a tunnel whose head is not staged yet,
    /// whose send side has ended, or whose request it is about to reset. The driver
    /// calls this outside `service`, without a transport to close the connection through, so
    /// a hook that cancels the connection stops this poll where it stands and the wake the
    /// cancel queued closes the connection in the next session pass.
    pub(crate) fn poll_datagrams<S: DatagramPullSink>(
        &mut self,
        _cx: &mut Context<'_>,
        sink: &mut S,
    ) -> Poll<()> {
        let state = &mut self.state;
        let Some(queue) = &state.datagrams else {
            return Poll::Pending;
        };
        // RFC 9297: datagrams go only to a peer that sent SETTINGS_H3_DATAGRAM = 1, and
        // only as DATAGRAM frames that its transport takes. A tunnel that could not have
        // them was refused at commit, so this also leaves the queue where it stands while
        // the sink does not take datagrams.
        if state.closed
            || state.shared.cancelled.get()
            || !state
                .peer_settings
                .as_ref()
                .is_some_and(|settings| settings.datagrams)
            || sink.max_size() == 0
        {
            return Poll::Pending;
        }
        let mut ids = mem::take(&mut state.datagram_scratch);
        queue.take(&mut ids);
        let mut polled = 0;
        let mut pass = Pass::default();
        for &id in &ids {
            if sink.allowance() == 0 || state.shared.cancelled.get() {
                break;
            }
            polled += 1;
            let Some(exchange) = self.exchanges.get_mut(&id) else {
                continue;
            };
            // RFC 9297: datagrams go only while the request stream's send side is open.
            if exchange.fin || exchange.doomed() {
                continue;
            }
            let Some(datagrams) = &mut exchange.datagrams else {
                continue;
            };
            if !datagrams.head_staged {
                datagrams.queue.deferred();
                continue;
            }
            let Datagrams { request, queue, .. } = datagrams;
            queue.poll(sink, &mut pass, |context, sink| {
                request.hooks.poll_datagrams(context, sink)
            });
            if pass.full() {
                break;
            }
        }
        let queued = queue.restore(ids.drain(polled..));
        ids.clear();
        state.datagram_scratch = ids;
        if state.shared.cancelled.get() {
            Poll::Pending
        } else if pass.needs_wake() {
            queue.wake_driver();
            Poll::Pending
        } else if queued {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    /// Returns the tunnels queued for a datagram poll.
    #[cfg(test)]
    pub(crate) fn datagram_queue_len(&self) -> usize {
        self.state.datagrams.as_ref().map_or(0, |queue| queue.len())
    }

    /// Returns the datagram wakers alive: one for each tunnel with datagram hooks,
    /// until the exchange and every clone of its waker are gone.
    #[cfg(test)]
    pub(crate) fn datagram_wakers(&self) -> usize {
        self.state
            .datagrams
            .as_ref()
            .map_or(0, |queue| Arc::strong_count(queue) - 1)
    }

    /// At the first callback, installs the session handle, turns on coalesced data edges and
    /// starts the handshake's deadline.
    fn start<T: Transport>(&mut self, t: &mut T) {
        if mem::replace(&mut self.state.started, true) {
            return;
        }
        let now = t.now();
        self.state.handshake_deadline = self
            .state
            .connect_timeout
            .and_then(|timeout| now.checked_add(timeout));
        self.state.shared.record(|times| times.started = Some(now));
        self.state.shared.work.set_handle(t.session_handle());
        if let Some(queue) = &self.state.datagrams {
            queue.set_driver(t.datagram_waker());
        }
        t.coalesce_data_edges();
    }

    /// Runs the work the response sources and cancellations queued, fails cancelled queued
    /// requests, commits the others, and closes a draining connection once every request has
    /// ended.
    fn service<T: Transport>(&mut self, t: &mut T) {
        if self.state.shared.work.take(&mut self.state.work_scratch) {
            let mut queued = mem::take(&mut self.state.work_scratch);
            for id in queued.drain(..) {
                if self.state.closed || self.state.shared.cancelled.get() {
                    break;
                }
                self.read_response(t, id);
            }
            self.state.work_scratch = queued;
        }
        if self.state.closed {
            return;
        }
        if self.state.shared.cancelled.get() {
            return self.cancel(t);
        }
        self.state.shared.reject_cancelled();
        // A refusal runs caller code, and an observer or waker there may have cancelled the
        // connection. The session reads the flag again at each such boundary, so a queued
        // request does not commit on a cancelled connection.
        if self.state.shared.cancelled.get() {
            return self.cancel(t);
        }
        if self.state.connected {
            self.commit_queued(t);
            if self.state.closed {
                return;
            }
            if self.state.shared.cancelled.get() {
                return self.cancel(t);
            }
            self.refresh_credit(t);
            if self.state.shared.cancelled.get() {
                return self.cancel(t);
            }
        }
        if self.state.shared.draining.get() && !self.busy() {
            self.close(t, H3ErrorCode::NO_ERROR);
        }
    }

    /// Whether a request keeps a draining connection open: one is queued, or an exchange is busy.
    fn busy(&self) -> bool {
        !self.state.shared.queued.borrow().is_empty() || self.exchanges.values().any(Exchange::busy)
    }

    /// Reads the request streams that the peer's limit lets the connection open into the handles'
    /// state, and notifies the observer when capacity rose. Out of credit, it makes one open that
    /// the limit refuses, after which the transport reports the limit's next rise with
    /// `StreamsAvailable`.
    fn refresh_credit<T: Transport>(&mut self, t: &mut T) {
        let shared = &self.state.shared;
        let available = shared.available();
        let credit = t.openable_bi();
        shared.peer_credit.set(Some(credit));
        // The open fails at the peer's limit, so its order does not matter.
        if credit == 0
            && !self.state.bidi_blocked
            && t.open_bi(CONTROL_ORDER) == Err(OpenError::StreamLimit)
        {
            self.state.bidi_blocked = true;
        }
        if shared.available() > available {
            shared.notify_available();
        }
    }

    /// Closes the connection with an application CONNECTION_CLOSE carrying `code`.
    fn close<T: Transport>(&mut self, t: &mut T, code: H3ErrorCode) {
        self.state.closed = true;
        self.state.shared.finished.set(true);
        t.close(app_code(code), Bytes::new());
    }

    /// Closes the connection with `code` and fails the handshake, if unfinished, every exchange
    /// and every queued request with `error`, which becomes the connection's outcome.
    fn fail_connection<T: Transport>(&mut self, t: &mut T, code: H3ErrorCode, error: HttpError) {
        self.close(t, code);
        self.state.shared.connected.set(Err(error.clone()));
        self.state.local_error = Some(error.clone());
        self.fail_all(&error);
    }

    /// Closes a connection whose handshake did not negotiate HTTP/3, before anything is sent.
    fn refuse_protocol<T: Transport>(&mut self, t: &mut T) {
        let code = H3ErrorCode::GENERAL_PROTOCOL_ERROR;
        let error = local_close(H3FailureKind::Closed, code).error(
            HttpErrorCode::CONNECT_ERROR,
            b"the server did not negotiate HTTP/3 through ALPN h3",
        );
        self.fail_connection(t, code, error);
    }

    /// Closes a connection whose handshake outlasted the connect timeout.
    fn handshake_timeout<T: Transport>(&mut self, t: &mut T) {
        let code = H3ErrorCode::NO_ERROR;
        let error = local_close(H3FailureKind::Timeout, code).error(
            HttpErrorCode::CONNECT_ERROR,
            b"the HTTP/3 handshake did not complete within the connect timeout",
        );
        self.fail_connection(t, code, error);
    }

    /// Closes a cancelled connection, with H3_REQUEST_CANCELLED only while an opened request is
    /// busy, as queued requests have not reached the peer.
    fn cancel<T: Transport>(&mut self, t: &mut T) {
        let code = if self.exchanges.values().any(Exchange::busy) {
            H3ErrorCode::REQUEST_CANCELLED
        } else {
            H3ErrorCode::NO_ERROR
        };
        let error = local_close(H3FailureKind::Closed, code).error(
            HttpErrorCode::CORO_CANCELLED,
            b"owned upstream connection was cancelled",
        );
        self.fail_connection(t, code, error);
    }

    /// Opens the control stream, unless the connection has closed or the caller
    /// cancelled it. The guard sits here, so credit for the stream that arrives after a
    /// cancellation does not open it either.
    fn open_control<T: Transport>(&mut self, t: &mut T) {
        if self.state.closed || self.state.shared.cancelled.get() {
            return;
        }
        match t.open_uni(CONTROL_ORDER) {
            Ok(id) => {
                self.state.control = Some(id);
                self.state.control_waiting = false;
                self.state.control_out = settings(
                    self.state.max_field_section_size,
                    self.state.datagrams.is_some(),
                );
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

    /// Opens a stream for each queued request while the peer's stream limit allows, in the
    /// order the requests were submitted. An Extended CONNECT stops the queue where it
    /// stands until the peer's SETTINGS arrive. One at the front fails unprocessed when
    /// those SETTINGS do not offer it, whether or not stream credit is available, since
    /// the session will not open a stream for it.
    fn commit_queued<T: Transport>(&mut self, t: &mut T) {
        loop {
            // The refusal or commit before this one ran caller code. A callback that
            // cancelled the connection stops the queue here, and `service` closes it.
            if self.state.closed || self.state.shared.cancelled.get() {
                return;
            }
            let Some(mut submission) = self.state.shared.queued.borrow_mut().pop_front() else {
                return;
            };
            if let Some(error) = submission.status.selected_error() {
                submission.reject(error);
                continue;
            }
            // While credit is recorded as blocked, the checks below run only for an
            // Extended CONNECT that is not already waiting for credit. Any other head
            // keeps its place, so the queue does not reach past it or encode it again.
            // A head checked before a refused open or the probe records the block runs
            // its checks without credit, as one at the handshake does.
            if self.state.bidi_blocked
                && (submission.headers.headers().upgrade_protocol().is_none()
                    || submission.waiting_for_stream_credit)
            {
                self.state.shared.queued.borrow_mut().push_front(submission);
                return;
            }
            if submission.held_for_peer_settings && self.state.peer_settings.is_none() {
                self.state.shared.queued.borrow_mut().push_front(submission);
                return;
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
            // RFC 9220 does not let a client send `:protocol` before the server has offered it.
            // A head that HTTP/3 cannot carry has already failed above; a tunnel waits here, and
            // the control-stream read that brings the SETTINGS ends in `service`.
            let extended = head.upgrade_protocol().is_some();
            if submission.datagrams.is_some() && (!extended || state.datagrams.is_none()) {
                state.out.clear();
                submission.reject(HttpError::with_message(
                    HttpErrorCode::INVALID_STATE_TRANSITION,
                    b"HTTP/3 datagrams need an Extended CONNECT on a connection that enables them",
                ));
                continue;
            }
            if extended {
                let offered = state
                    .peer_settings
                    .as_ref()
                    .map(|settings| (settings.extended_connect, settings.datagrams));
                let Some((extended_connect, datagrams)) = offered else {
                    state.out.clear();
                    submission.held_for_peer_settings = true;
                    state.shared.queued.borrow_mut().push_front(submission);
                    return;
                };
                if !extended_connect {
                    state.out.clear();
                    submission.refuse(
                        H3Failure::new(
                            H3FailureKind::ExtendedConnectNotOffered,
                            H3FailureScope::Stream,
                            Initiator::Local,
                            None,
                        )
                        .error(
                            HttpErrorCode::REFUSED_STREAM,
                            b"the peer did not offer Extended CONNECT",
                        ),
                        state.shared.committed.get(),
                    );
                    continue;
                }
                // RFC 9297 needs the SETTINGS offer and a transport that takes DATAGRAM
                // frames. A tunnel with datagram hooks cannot carry them when either one
                // is missing, so the session refuses it unprocessed here.
                if submission.datagrams.is_some() && (!datagrams || t.max_datagram_size() == 0) {
                    state.out.clear();
                    submission.refuse(
                        H3Failure::new(
                            H3FailureKind::DatagramsNotOffered,
                            H3FailureScope::Stream,
                            Initiator::Local,
                            None,
                        )
                        .error(
                            HttpErrorCode::REFUSED_STREAM,
                            b"the peer did not offer HTTP Datagrams",
                        ),
                        state.shared.committed.get(),
                    );
                    continue;
                }
            }
            if state
                .peer_max_field_section_size()
                .is_some_and(|limit| u64::from(size.uncompressed) > limit)
            {
                state.out.clear();
                submission.reject(HttpError::with_message(
                    HttpErrorCode::HEADER_PARSE_ERROR,
                    b"request head exceeds the peer's field section limit",
                ));
                continue;
            }
            // The refused open that set `bidi_blocked` already registered this session for
            // `StreamsAvailable`, so trying again here would not add anything.
            if state.bidi_blocked {
                state.out.clear();
                submission.waiting_for_stream_credit = extended;
                state.shared.queued.borrow_mut().push_front(submission);
                return;
            }
            let order = fields::request_order(head);
            match t.open_bi(order) {
                Ok(id) => {
                    // Before the head's callbacks, so that the credit they read counts this open.
                    self.state.shared.peer_credit.set(Some(t.openable_bi()));
                    self.commit(t, id, submission, size, order);
                }
                Err(OpenError::StreamLimit) => {
                    self.state.out.clear();
                    self.state.bidi_blocked = true;
                    submission.waiting_for_stream_credit = extended;
                    self.state.shared.queued.borrow_mut().push_front(submission);
                    return;
                }
                Err(OpenError::Closed) => {
                    self.state.out.clear();
                    let error = H3Failure::connection(H3FailureKind::Closed, Initiator::Local)
                        .error(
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
    /// the submitter, or to the exchange until the first head for a submission with response
    /// interest. The head's callbacks run before the request takes its slot, so that one that
    /// panics leaves the submission to fail the request and return the reservation.
    fn commit<T: Transport>(
        &mut self,
        t: &mut T,
        id: StreamId,
        mut submission: Submission,
        size: HttpHeaderSize,
        order: SendOrder,
    ) {
        let headers = &mut submission.headers;
        headers.on_headers_encoded(size);
        cancel_byte_events(
            headers,
            &HttpError::with_message(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"owned HTTP/3 does not deliver byte events",
            ),
        );

        let state = &mut self.state;
        state.shared.commit(&mut submission.reservation);
        let committed = state.shared.committed.get();
        submission.status.sequence.set(Some(committed));
        state.shared.committed.set(committed + 1);

        let block = state.out.split().freeze();
        let mut header = BytesMut::new();
        encode_frame_header(&mut header, FrameType::HEADERS, block.len() as u64)
            .expect("a field section's length fits a frame header");
        let headers = &submission.headers;
        let head_request = headers.headers().request_method() == Some("HEAD");
        let connect = headers.headers().request_method() == Some("CONNECT");
        let source = submission
            .source
            .take()
            .expect("a queued submission holds its body");
        let upload = (!headers.eom()).then(|| Upload {
            transfer: HttpBodyTransfer::new(source, http_stream_id(id), MAX_BODY_POLL),
            resume: None,
            cancellation: submission.status.cancellation().clone(),
            offered: 0,
        });
        // A close drops what the peer has not acknowledged, so a draining connection waits for the
        // body and the FIN to be acknowledged: an offset past the final size is reached then.
        let acknowledged = upload.is_none()
            || !t
                .stream(id)
                .is_ok_and(|mut stream| stream.track(u64::MAX).is_ok());

        let cell = Arc::new(CreditCell::new(id, Arc::clone(&state.shared.work)));
        let signals = Rc::new(ResponseSignals {
            cell: Arc::clone(&cell),
            stopped: RefCell::new(None),
        });
        let response = HttpResponseSource::new_shared(
            http_stream_id(id),
            Rc::clone(&signals) as Rc<dyn HttpStreamSourceSharedCallback>,
            state.source_window,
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
        let datagrams = match (submission.datagrams.take(), &state.datagrams) {
            (Some(request), Some(queue)) => Some(Datagrams {
                request,
                queue: ExchangeDatagrams::new(id, order, queue),
                head_staged: false,
            }),
            _ => None,
        };
        let producer = response.producer();
        let status = Rc::clone(&submission.status);
        // A head callback may have selected the request's cause before the stream had a
        // cell to queue through, so the commit queues the stream itself.
        if status.cause_selected() {
            cell.wake_stream();
        }
        status.set_stream(cell);
        let (delivered, undelivered) = if status.interest {
            (None, Some(response))
        } else {
            (Some(response), None)
        };
        self.exchanges.insert(
            id,
            Exchange {
                id,
                decoder: FrameDecoder::new(StreamKind::Request, Role::Client, limits),
                producer,
                signals,
                status: Rc::clone(&status),
                undelivered,
                cancellation_wake,
                response: Response::Head,
                head_request,
                connect,
                tunnel: false,
                content: Content::Unbounded,
                interim: 0,
                trailers: None,
                peer_reset: false,
                local_reset: false,
                head: Some((header.freeze(), block)),
                upload,
                upload_failure: None,
                producer_completion: submission.producer.take(),
                pending: BufQueue::new(usize::MAX),
                fin: false,
                acknowledged,
                discard: false,
                parsed: 0,
                consumed: 0,
                overhead: 0,
                handed: 0,
                read: 0,
                datagrams,
            },
        );
        t.stream_waker(id).wake();
        if let Some(response) = delivered {
            status.acknowledge(http_stream_id(id), response);
        }
    }

    fn request_ready<T: Transport>(&mut self, t: &mut T, id: StreamId, ready: StreamReady) {
        match ready {
            StreamReady::Opened | StreamReady::Readable | StreamReady::Finished => {
                self.read_response(t, id);
            }
            StreamReady::Reset { code, .. } => self.peer_reset(t, id, code.0.into_inner()),
            StreamReady::Stopped { code } => self.peer_stopped(t, id, code.0.into_inner()),
            StreamReady::Closed => self.release_exchange(id),
            StreamReady::Progress => {
                if let Some(exchange) = self.exchanges.get_mut(&id) {
                    exchange.acknowledged = true;
                    exchange.retire_cancellation();
                }
            }
            StreamReady::Writable | StreamReady::Sent | StreamReady::CreditRaised => {}
        }
    }

    /// Runs the exchange's recorded local ending as the reset it describes, when it has
    /// one, and returns whether it did. The caller runs the peer's bookkeeping first,
    /// since `peer_refused` decides the observer notification and the unprocessed
    /// marking and returns early once the stream is reset locally. A panic while the
    /// ending is computed or the reset runs stays in `first`, and a computed ending
    /// that went missing that way leaves the caller's own error to end the exchange.
    fn reset_local_ending<T: Transport>(
        &mut self,
        t: &mut T,
        id: StreamId,
        first: &mut Panic,
    ) -> bool {
        let mut ending = None;
        contain(first, || {
            ending = self.exchanges.get_mut(&id).and_then(Exchange::local_ending);
        });
        let Some((error, code)) = ending else {
            return false;
        };
        contain(first, || self.reset_exchange(t, id, code, &error));
        true
    }

    /// Fails the response of a stream that the peer reset with `code` and abandons the
    /// request. A local ending that the session already has, such as an upload failure
    /// or a stopped reader, runs as its own reset instead, since the driver delivers
    /// this edge before the service pass that would have applied it. A staged FIN does
    /// not stop the reset of the send half: the transport refuses it once the peer has
    /// every byte.
    fn peer_reset<T: Transport>(&mut self, t: &mut T, id: StreamId, code: u64) {
        let mut first = None;
        contain(&mut first, || self.peer_refused(id, code));
        if self.reset_local_ending(t, id, &mut first) {
            return resume(first);
        }
        let Some(exchange) = self.exchanges.get_mut(&id) else {
            return resume(first);
        };
        let error = peer_error(exchange, code, b"peer reset the request stream");
        if let Ok(mut stream) = t.stream(id) {
            let _ = stream.reset(app_code(H3ErrorCode::REQUEST_CANCELLED));
        }
        contain(&mut first, || exchange.abandon_request(&error));
        contain(&mut first, || self.fail_response(id, &error));
        resume(first);
    }

    /// Stops the upload of a stream whose peer sent STOP_SENDING with `code`; the
    /// transport resets the send half. The response goes on, unless the peer rejected
    /// the request before any response head. A local ending that the session already
    /// has runs as its own reset of both halves instead, so the send side does not take
    /// the peer's code while the service pass that follows gives the response the local
    /// error. Only a rejection gets the peer's bookkeeping, as an ordinary STOP_SENDING
    /// did not report a peer reset before either.
    fn peer_stopped<T: Transport>(&mut self, t: &mut T, id: StreamId, code: u64) {
        let Some(exchange) = self.exchanges.get(&id) else {
            return;
        };
        let rejected = code == H3ErrorCode::REQUEST_REJECTED.as_u64() && before_head(exchange);
        let mut first = None;
        if rejected {
            contain(&mut first, || self.peer_refused(id, code));
        }
        if self.reset_local_ending(t, id, &mut first) {
            return resume(first);
        }
        let Some(exchange) = self.exchanges.get_mut(&id) else {
            return resume(first);
        };
        let error = peer_error(exchange, code, b"peer stopped the request stream");
        contain(&mut first, || exchange.abandon_request(&error));
        if rejected {
            contain(&mut first, || {
                self.reset_exchange(t, id, H3ErrorCode::REQUEST_CANCELLED, &error);
            });
        }
        resume(first);
    }

    /// Reports the peer's first reset or refusal of a stream to the observer, as `code` maps,
    /// unless it only ends a stream whose response arrived whole, or follows this client's reset.
    /// If the peer rejected the request before any response head, and its consumer did not select
    /// a cause first, marks the request unprocessed.
    fn peer_refused(&mut self, id: StreamId, code: u64) {
        let Some(exchange) = self.exchanges.get_mut(&id) else {
            return;
        };
        if exchange.local_reset || mem::replace(&mut exchange.peer_reset, true) {
            return;
        }
        if code == H3ErrorCode::REQUEST_REJECTED.as_u64()
            && before_head(exchange)
            && exchange.status.selected_error().is_none()
        {
            exchange.status.mark_unprocessed();
        }
        if !exchange.response.open() && code == H3ErrorCode::NO_ERROR.as_u64() {
            return;
        }
        if let Some(observer) = self.state.shared.observer() {
            observer.peer_reset(http_stream_id(id), fields::peer_error_code(code));
        }
    }

    /// Acts on the peer's GOAWAY: admission closes, the queued requests fail, and so does a
    /// request on a stream from `last` on whose response is still open, which `peer_refused`
    /// marks unprocessed only when a head had not arrived, interim heads included. An
    /// excluded exchange that already has a local ending keeps it, with its wire code,
    /// while the queued submissions keep their selected causes through the refusal. A
    /// stream whose response has ended is not reset, so its upload can keep the draining
    /// connection open.
    fn on_goaway<T: Transport>(&mut self, t: &mut T, last: u64) {
        let failure = H3Failure::new(
            H3FailureKind::Goaway,
            H3FailureScope::Stream,
            Initiator::Peer,
            None,
        );
        let error = failure.error(
            HttpErrorCode::REFUSED_STREAM,
            b"the peer's GOAWAY excluded the request",
        );
        self.state.shared.close_for_goaway(error.clone());
        let excluded: Vec<StreamId> = self
            .exchanges
            .iter()
            .filter(|(id, exchange)| id.into_inner() >= last && exchange.response.open())
            .map(|(&id, _)| id)
            .collect();
        for id in excluded {
            self.peer_refused(id, H3ErrorCode::REQUEST_REJECTED.as_u64());
            // A close can carry this GOAWAY, in which case finishing what is readable
            // runs it before the reads and teardown that keep a local ending.
            let mut first = None;
            if !self.reset_local_ending(t, id, &mut first) {
                contain(&mut first, || {
                    self.reset_exchange(t, id, H3ErrorCode::REQUEST_CANCELLED, &error);
                });
            }
            resume(first);
        }
    }

    /// Parses what the request stream has received into its response, and applies the credit its
    /// reader returned. Resets the stream once its upload failed, its request is cancelled, or its
    /// reader dropped or stopped an unfinished response, and consumes the bytes of a response that
    /// is not read further.
    fn read_response<T: Transport>(&mut self, t: &mut T, id: StreamId) {
        if let Some(code) = self.read_stream(t, id, false) {
            self.connection_error(t, code);
        }
    }

    /// Reads request stream `id` as `read_response` does, and returns the code of a connection
    /// error that its bytes raised. When `closing`, a response whose FIN has arrived reaches its
    /// source whole, past the response window.
    fn read_stream<T: Transport>(
        &mut self,
        t: &mut T,
        id: StreamId,
        closing: bool,
    ) -> Option<H3ErrorCode> {
        let exchange = self.exchanges.get_mut(&id)?;
        if let Some((error, code)) = exchange.local_ending() {
            self.reset_exchange(t, id, code, &error);
            return None;
        }
        if !exchange.response.open() && (!exchange.producer.is_live() || exchange.signals.failed())
        {
            exchange.discard = true;
        }
        if exchange.discard {
            release(t, id);
            return None;
        }
        let verdict = read_frames(t, &mut self.state, id, exchange, closing);
        // Parsing runs the reader's wakers, and one of them can cancel the request or
        // stop the reader while bytes remain. `read_frames` stops at that boundary, and
        // the local ending wins here over a stream verdict from the same batch. A
        // connection error keeps its own path, since teardown gives each exchange its
        // local ending while the connection keeps the connection error.
        if !matches!(verdict, ReadVerdict::Connection(_))
            && let Some(exchange) = self.exchanges.get_mut(&id)
            && let Some((error, code)) = exchange.local_ending()
        {
            self.reset_exchange(t, id, code, &error);
            return None;
        }
        match verdict {
            ReadVerdict::Continue => None,
            ReadVerdict::Stream(code) => {
                self.fail_stream(t, id, code);
                None
            }
            ReadVerdict::LengthMismatch(error) => {
                self.reset_exchange(t, id, H3ErrorCode::MESSAGE_ERROR, &error);
                None
            }
            ReadVerdict::Connection(code) => Some(code),
        }
    }

    fn fail_stream<T: Transport>(&mut self, t: &mut T, id: StreamId, code: H3ErrorCode) {
        let error = H3Failure::stream(Initiator::Local, Some(code.as_u64()))
            .error(error_code(code), b"HTTP/3 stream error");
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
        let mut first = None;
        if let Some(exchange) = self.exchanges.get_mut(&id) {
            exchange.discard = true;
            exchange.local_reset = true;
            contain(&mut first, || exchange.abandon_request(error));
        }
        contain(&mut first, || self.fail_response(id, error));
        resume(first);
    }

    /// Fails the response of stream `id` with `error` unless it has ended.
    fn fail_response(&mut self, id: StreamId, error: &HttpError) {
        if let Some(exchange) = self.exchanges.get_mut(&id) {
            exchange.fail_response(error, b"HTTP/3 request failed");
        }
    }

    /// Removes the exchange of a closed stream, which returns its slot. A callback that
    /// panics unwinds once both outcomes and the slot release have run.
    fn release_exchange(&mut self, id: StreamId) {
        let Some(mut exchange) = self.exchanges.remove(&id) else {
            return;
        };
        let closed = |message: &[u8]| {
            H3Failure::stream(Initiator::Peer, None).error(HttpErrorCode::STREAM_CLOSED, message)
        };
        let mut first = None;
        contain(&mut first, || {
            exchange.fail_response(
                &closed(b"HTTP/3 stream closed before its response ended"),
                b"HTTP/3 stream closed",
            );
        });
        // The stream is gone whatever its upload was doing. A side that ended first, a FIN
        // included, keeps that ending.
        contain(&mut first, || {
            exchange
                .end_datagram_send(Err(closed(b"HTTP/3 stream closed before its upload ended")));
        });
        contain(&mut first, || {
            self.state
                .shared
                .release(http_stream_id(id), &exchange.status);
        });
        contain(&mut first, || drop(exchange));
        resume(first);
    }

    /// Closes the connection with `code` and fails every exchange.
    fn connection_error<T: Transport>(&mut self, t: &mut T, code: H3ErrorCode) {
        if self.state.closed {
            return;
        }
        let error = local_close(H3FailureKind::Closed, code)
            .error(error_code(code), b"HTTP/3 connection error");
        self.fail_connection(t, code, error);
    }

    /// Closes admission, refuses every queued request, fails every exchange whose response is not
    /// whole and returns every slot, before the observer's `admission_closed` runs. An
    /// exchange that already has a local ending keeps it, and the rest take `error`, while
    /// queued submissions and the connection's own outcome keep theirs. A step that
    /// panics unwinds once every other step has run.
    fn fail_all(&mut self, error: &HttpError) {
        // A closed connection does not send datagrams, and the dropped exchanges find the
        // queue empty.
        if let Some(queue) = &self.state.datagrams {
            queue.stop();
        }
        let shared = Rc::clone(&self.state.shared);
        let mut first = None;
        let opened = shared.refuse_all(error, &mut first);
        for (id, mut exchange) in mem::take(&mut self.exchanges) {
            // Inside the containment, so a panic here falls back to the connection's
            // error for this exchange and leaves its siblings and the slots to finish.
            let mut ending = error.clone();
            contain(&mut first, || {
                if let Some((local, _)) = exchange.local_ending() {
                    ending = local;
                }
            });
            contain(&mut first, || exchange.abandon_request(&ending));
            contain(&mut first, || {
                exchange.fail_response(&ending, b"HTTP/3 connection closed");
            });
            contain(&mut first, || {
                shared.release(http_stream_id(id), &exchange.status);
            });
            contain(&mut first, || drop(exchange));
        }
        if opened {
            contain(&mut first, || shared.notify_closed());
        }
        resume(first);
    }

    /// Reads the stream of each open response as `read_response` does, and a GOAWAY that the
    /// peer's control stream holds. The connection delivers its close before the stream edges of
    /// the packet that carried it, so a response can be whole here without its edges.
    fn finish_readable<T: Transport>(&mut self, t: &mut T) {
        if let Some(index) = self
            .state
            .uni
            .iter()
            .position(|stream| matches!(stream.kind, UniKind::Control(_)))
        {
            self.read_uni(t, index);
        }
        if let Some(last) = self.state.goaway.take() {
            self.on_goaway(t, last);
        }
        let open: Vec<StreamId> = self
            .exchanges
            .iter()
            .filter(|(_, exchange)| exchange.response.open())
            .map(|(&id, _)| id)
            .collect();
        for id in open {
            // A response that a connection error leaves open fails with the connection.
            let _ = self.read_stream(t, id, true);
        }
    }

    fn connection_closed<T: Transport>(
        &mut self,
        t: &mut T,
        reason: CloseReason,
        initiator: Initiator,
    ) {
        // Set first, so that what the reads below find does not close the connection again.
        self.state.closed = true;
        self.finish_readable(t);
        let local = self.state.local_error.take();
        let connected = self.state.connected;
        let graceful = local.is_none()
            && match &reason {
                CloseReason::Application { code, .. } => {
                    code.0.into_inner() == H3ErrorCode::NO_ERROR.as_u64()
                }
                CloseReason::Silent => {
                    connected && initiator == Initiator::IdleTimeout && !self.busy()
                }
                CloseReason::Transport { .. } | CloseReason::NoCommonVersion => false,
            };
        let error = local.unwrap_or_else(|| {
            let code = close_code(&reason, initiator);
            let failure = H3Failure::closed(reason, initiator, connected, t.local_tls_error());
            if !connected {
                return failure.error(
                    HttpErrorCode::CONNECT_ERROR,
                    b"HTTP/3 connection closed before its handshake completed",
                );
            }
            failure.error(code, b"HTTP/3 connection closed")
        });
        self.state.shared.finished.set(true);
        self.state.outcome = Some(if graceful { Ok(()) } else { Err(error.clone()) });
        self.state.shared.connected.set(Err(error.clone()));
        self.fail_all(&error);
    }

    /// Resolves what the handles wait on when the session goes without the connection's
    /// `Drained` event: with the connection's outcome, or the failure that closed it, if known.
    /// A waiter or callback that panics unwinds once everything is resolved.
    fn lost(&mut self) {
        let error = H3Failure::connection(H3FailureKind::SessionLost, Initiator::Internal)
            .error(HttpErrorCode::DROPPED, b"HTTP/3 session dropped");
        self.state.shared.finished.set(true);
        let outcome = self.state.outcome.take().unwrap_or_else(|| {
            Err(self
                .state
                .local_error
                .take()
                .unwrap_or_else(|| error.clone()))
        });
        let shared = Rc::clone(&self.state.shared);
        let mut first = None;
        contain(&mut first, || shared.connected.set(Err(error.clone())));
        contain(&mut first, || shared.ended.set(outcome));
        contain(&mut first, || self.fail_all(&error));
        resume(first);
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
                if let Some(last) = self.state.goaway.take()
                    && !self.state.closed
                {
                    self.on_goaway(t, last);
                }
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

/// Whether the exchange's stream has not carried a response head yet, interim heads included.
fn before_head(exchange: &Exchange) -> bool {
    exchange.response == Response::Head && exchange.interim == 0
}

/// The error of a peer's reset or STOP_SENDING with `code`: the cause that the request's consumer
/// selected, if any, or else the code mapped, with the raw code as its failure.
fn peer_error(exchange: &Exchange, code: u64, message: &[u8]) -> HttpError {
    exchange.status.selected_error().unwrap_or_else(|| {
        H3Failure::stream(Initiator::Peer, Some(code)).error(fields::peer_error_code(code), message)
    })
}

/// The Roxygen code of the requests that a close after the handshake fails: the mapped code of
/// the peer's application error, PROTOCOL_ERROR for a transport error of either side, CANCEL for
/// this client's own close, INTERNAL_ERROR for an internal one, and TRANSPORT_EOF for the peer's
/// close with NO_ERROR or a silent close. A CRYPTO_ERROR close keeps its TLS kind in the failure.
fn close_code(reason: &CloseReason, initiator: Initiator) -> HttpErrorCode {
    match (reason, initiator) {
        (CloseReason::Application { code, .. }, Initiator::Peer)
            if code.0.into_inner() != H3ErrorCode::NO_ERROR.as_u64() =>
        {
            fields::peer_error_code(code.0.into_inner())
        }
        (CloseReason::Transport { .. }, Initiator::Local) => HttpErrorCode::PROTOCOL_ERROR,
        (CloseReason::Transport { code, .. }, Initiator::Peer)
            if *code != TransportErrorCode::NO_ERROR =>
        {
            HttpErrorCode::PROTOCOL_ERROR
        }
        (_, Initiator::Local) => HttpErrorCode::CANCEL,
        (_, Initiator::Internal) => HttpErrorCode::INTERNAL_ERROR,
        _ => HttpErrorCode::TRANSPORT_EOF,
    }
}

/// The failure of a connection that this client closed with `code`.
fn local_close(kind: H3FailureKind, code: H3ErrorCode) -> H3Failure {
    H3Failure::new(
        kind,
        H3FailureScope::Connection,
        Initiator::Local,
        Some(code.as_u64()),
    )
}

/// Stages a request's head, then its body as DATA frames and its trailers as they come, then its
/// FIN, as far as the sink's allowance and the body's source allow. Fails with the upload's error.
fn send_request<S: PullSink>(
    state: &mut State,
    exchange: &mut Exchange,
    cx: &mut Context<'_>,
    sink: &mut S,
    progress: &mut bool,
) -> Result<Stop, HttpError> {
    if let Some((header, block)) = exchange.head.take() {
        let len = block.len();
        let block =
            BufQueue::from_bytes(block, len).expect("a queue sized for its one segment accepts it");
        match stage(sink, &mut exchange.pending, header, block) {
            Ok(pushed) => *progress |= pushed,
            Err(_) => return Ok(Stop::SinkLimited),
        }
        exchange.note_head_staged();
    }
    for _ in 0..EVENTS_PER_POLL {
        if !exchange.pending.is_empty() {
            match flush(sink, &mut exchange.pending) {
                Ok(pushed) => *progress |= pushed,
                Err(_) => return Ok(Stop::SinkLimited),
            }
            if !exchange.pending.is_empty() {
                return Ok(Stop::SinkLimited);
            }
            exchange.note_head_staged();
        }
        // The upload borrow ends with the poll, so the check below can read the rest
        // of the exchange after caller code ran.
        let (event, offered) = {
            let Some(upload) = &mut exchange.upload else {
                // Dropping the finished upload ran caller code, so a cancellation that
                // landed there does not get a clean FIN either.
                if state.shared.cancelled.get() || exchange.doomed() {
                    if !state.shared.cancelled.get() {
                        exchange.signals.cell.wake_stream();
                    }
                    return Ok(Stop::AppPending);
                }
                if sink.finish().is_err() {
                    return Ok(Stop::SinkLimited);
                }
                exchange.fin = true;
                exchange.retire_cancellation();
                exchange.end_datagram_send(Ok(()));
                if !exchange.busy() && state.shared.draining.get() {
                    WorkQueue::wake(&state.shared.work);
                }
                *progress = true;
                return Ok(Stop::Done);
            };
            let allowance = sink.allowance();
            if allowance == 0 {
                return Ok(Stop::SinkLimited);
            }
            let maximum = body_maximum(allowance);
            upload.offered = upload.offered.max(maximum);
            let Poll::Ready(event) = upload.poll(cx, maximum as u32) else {
                return Ok(Stop::AppPending);
            };
            // An event within `offered` but over the allowance goes out through the
            // pending bytes.
            (event, mem::take(&mut upload.offered))
        };
        // An error keeps the upload's error path, which the reset puts before a
        // cancellation that the same poll made.
        let event = event?;
        // The poll ran caller code, so data or an end of message that arrived with a
        // cancellation does not go out and the source is not polled again. Queueing the
        // stream covers a wake that the driver dropped, and `AppPending` keeps the pull
        // at `Pending` until the pass that resets or closes it.
        if state.shared.cancelled.get() || exchange.doomed() {
            if !state.shared.cancelled.get() {
                exchange.signals.cell.wake_stream();
            }
            return Ok(Stop::AppPending);
        }
        let upload = exchange
            .upload
            .as_mut()
            .expect("the poll above took the exchange's upload");
        let eom = event.eom();
        let frame = match event.into_kind() {
            HttpBodyEventKind::Body(body) if body.chain_length() > offered => {
                return Err(HttpError::with_message(
                    HttpErrorCode::MESSAGE_ERROR,
                    b"request body event exceeds its allowance",
                ));
            }
            HttpBodyEventKind::Body(body) if body.is_empty() => None,
            HttpBodyEventKind::Body(body) => Some((FrameType::DATA, body)),
            // RFC 9114: a CONNECT stream carries only DATA after its head, whenever the
            // response comes, so its trailers do not go out and their FIN still ends the upload.
            HttpBodyEventKind::Trailers(_) if exchange.connect => None,
            HttpBodyEventKind::Trailers(trailers) => {
                let size = fields::encode_trailers(
                    &state.qpack_encoder,
                    &trailers,
                    &mut state.names,
                    &mut state.out,
                );
                if state
                    .peer_max_field_section_size()
                    .is_some_and(|limit| u64::from(size.uncompressed) > limit)
                {
                    state.out.clear();
                    return Err(HttpError::with_message(
                        HttpErrorCode::HEADER_PARSE_ERROR,
                        b"request trailers exceed the peer's field section limit",
                    ));
                }
                let block = state.out.split().freeze();
                let len = block.len();
                let block = BufQueue::from_bytes(block, len)
                    .expect("a queue sized for its one segment accepts it");
                Some((FrameType::HEADERS, block))
            }
            HttpBodyEventKind::Suspend(resume) => {
                upload.resume = Some(resume);
                None
            }
            HttpBodyEventKind::Padding(_) => None,
            HttpBodyEventKind::Upgrade | HttpBodyEventKind::PushPromise(_) => {
                return Err(HttpError::with_message(
                    HttpErrorCode::PROTOCOL_ERROR,
                    b"HTTP/3 requests do not carry an upgrade or a push",
                ));
            }
        };
        if eom {
            exchange.upload = None;
        }
        if let Some((frame_type, payload)) = frame {
            encode_frame_header(&mut state.out, frame_type, payload.chain_length() as u64)
                .expect("a frame's length fits a frame header");
            let header = state.out.split().freeze();
            match stage(sink, &mut exchange.pending, header, payload) {
                Ok(pushed) => *progress |= pushed,
                Err(_) => return Ok(Stop::SinkLimited),
            }
        }
    }
    // The cap ended the call while every poll returned Ready, so the polls did not register a
    // waker: put the stream back on the pull-ready list.
    cx.waker().wake_by_ref();
    Ok(Stop::Capped)
}

/// Returns the control stream's header and SETTINGS frame: a QPACK dynamic table capacity of 0 and
/// 0 blocked streams, the largest field section accepted, HTTP Datagrams when the connection
/// offers them, and a reserved setting, which the peer must ignore (RFC 9114).
fn settings(max_field_section_size: u64, datagrams: bool) -> Bytes {
    let random = RandomState::new().hash_one(0u8);
    let mut settings = Settings::new();
    let entries = [
        (SettingId::QPACK_MAX_TABLE_CAPACITY, 0),
        (SettingId::QPACK_BLOCKED_STREAMS, 0),
        (SettingId::MAX_FIELD_SECTION_SIZE, max_field_section_size),
        (SettingId::grease(random % 64), (random >> 32) & 0xff),
    ];
    let datagrams = datagrams.then_some((SettingId::H3_DATAGRAM, 1));
    for (id, value) in entries.into_iter().chain(datagrams) {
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
                            // The client does not offer WebTransport, so a WebTransport stream is
                            // one of an unknown type to it.
                            UniStreamHeader::WebTransport { .. } | UniStreamHeader::Unknown(_) => {
                                UniKind::Discard
                            }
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
                        // SETTINGS_ENABLE_CONNECT_PROTOCOL and SETTINGS_H3_DATAGRAM may only
                        // be 0 or 1 (RFC 9220, RFC 9297), whether or not this connection uses
                        // either. The decoder allows SETTINGS only once, first on the stream.
                        Ok(Some(Frame::Settings(settings))) => {
                            let above_one =
                                |id: SettingId| settings.get(id).is_some_and(|value| value > 1);
                            if above_one(SettingId::ENABLE_CONNECT_PROTOCOL)
                                || above_one(SettingId::H3_DATAGRAM)
                            {
                                verdict = Verdict::Connection(H3ErrorCode::SETTINGS_ERROR);
                                break 'segments;
                            }
                            state.peer_settings = Some(PeerSettings {
                                max_field_section_size: settings.max_field_section_size(),
                                extended_connect: settings.enable_connect_protocol(),
                                datagrams: settings.h3_datagram(),
                            });
                        }
                        Ok(Some(Frame::Goaway(id))) => state.goaway = Some(id),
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
    state.segments.clear();
    drop(stream);
    if used > 0
        && let Ok(mut stream) = t.stream(id)
    {
        let _ = stream.consume(used);
    }
    (verdict, retyped)
}

/// The outcome of reading a request stream. A content-length mismatch carries its own
/// error to the reset, since the generic stream error would replace it on the datagram
/// ends while the response source kept it. Other stream verdicts keep that generic error,
/// and a client response rule stays in the client.
enum ReadVerdict {
    Continue,
    Stream(H3ErrorCode),
    Connection(H3ErrorCode),
    LengthMismatch(HttpError),
}

impl ReadVerdict {
    fn is_continue(&self) -> bool {
        matches!(self, ReadVerdict::Continue)
    }
}

impl From<Verdict> for ReadVerdict {
    fn from(verdict: Verdict) -> Self {
        match verdict {
            Verdict::Continue => ReadVerdict::Continue,
            Verdict::Stream(code) => ReadVerdict::Stream(code),
            Verdict::Connection(code) => ReadVerdict::Connection(code),
        }
    }
}

/// Parses the request stream's received bytes into the response, within the room its source
/// has, or all of them when `closing` and the FIN has arrived, applies the credit its reader
/// returned, and ends the response at the FIN.
fn read_frames<T: Transport>(
    t: &mut T,
    state: &mut State,
    id: StreamId,
    exchange: &mut Exchange,
    closing: bool,
) -> ReadVerdict {
    exchange.read = (exchange.read + exchange.signals.cell.take()).min(exchange.handed);
    if !exchange.response.open() {
        settle_credit(t, id, exchange);
        return ReadVerdict::Continue;
    }
    let Ok(stream) = t.stream(id) else {
        return ReadVerdict::Continue;
    };
    let fin = stream.peer_finished();
    let readable = stream.readable();
    let end = exchange.consumed + readable.chain_length() as u64;
    // While the source is full the bytes cannot be parsed, so they stay unsliced until the reader
    // reads.
    if !(closing && fin) && exchange.room(state.response_window) == 0 {
        drop(stream);
        settle_credit(t, id, exchange);
        if fin && exchange.parsed == end {
            return end_response(exchange);
        }
        return ReadVerdict::Continue;
    }
    let mut skip = (exchange.parsed - exchange.consumed) as usize;
    state.segments.clear();
    for segment in readable.segments() {
        if skip >= segment.len() {
            skip -= segment.len();
            continue;
        }
        state.segments.push(segment.slice(skip..));
        #[cfg(test)]
        count_read_slice();
        skip = 0;
    }
    drop(stream);
    let now = t.now();

    let mut segments = mem::take(&mut state.segments);
    let mut verdict = ReadVerdict::Continue;
    'segments: for segment in &segments {
        let mut position = 0;
        while position < segment.len() {
            // At a close after the FIN, moving bytes that the transport already holds to the
            // source does not add memory.
            let room = if closing && fin {
                usize::MAX
            } else {
                exchange.room(state.response_window)
            };
            if room == 0 {
                break 'segments;
            }
            let mut input =
                segment.slice(position..segment.len().min(position.saturating_add(room)));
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
                    on_headers(state, id, exchange, &block, complete, now).into()
                }
                // The client never sends MAX_PUSH_ID, so every push ID is above its limit.
                Ok(Some(Frame::PushPromise { .. })) => {
                    ReadVerdict::Connection(H3ErrorCode::ID_ERROR)
                }
                Ok(_) => {
                    exchange.overhead += used as u64;
                    ReadVerdict::Continue
                }
                Err(error) => ReadVerdict::Connection(error.code()),
            };
            if !verdict.is_continue()
                || exchange.has_local_ending()
                || (!closing && state.shared.cancelled.get())
            {
                // The frame's wakers ran caller code. A local ending they recorded
                // stops the read here, and the caller runs it as the reset. A
                // connection cancellation stops a live read the same way, so later
                // frames do not decode and the service pass closes the connection.
                // A close still finishes a whole response.
                break 'segments;
            }
        }
    }
    segments.clear();
    state.segments = segments;
    settle_credit(t, id, exchange);
    if !verdict.is_continue() {
        return verdict;
    }
    if fin
        && exchange.parsed == end
        && !exchange.has_local_ending()
        && (closing || !state.shared.cancelled.get())
    {
        return end_response(exchange);
    }
    ReadVerdict::Continue
}

fn on_data(exchange: &mut Exchange, data: Bytes) -> ReadVerdict {
    match exchange.response {
        Response::Body => {}
        // RFC 9114 forbids DATA before the final head or after the trailers.
        Response::Head | Response::Trailers => {
            return ReadVerdict::Connection(H3ErrorCode::FRAME_UNEXPECTED);
        }
        Response::Complete | Response::Failed => return ReadVerdict::Continue,
    }
    let len = data.len();
    if len == 0 {
        return ReadVerdict::Continue;
    }
    match &mut exchange.content {
        Content::Unbounded => {}
        Content::Forbidden => return ReadVerdict::Stream(H3ErrorCode::MESSAGE_ERROR),
        Content::Remaining(remaining) => match remaining.checked_sub(len as u64) {
            Some(left) => *remaining = left,
            None => return length_mismatch(),
        },
    }
    exchange.handed += len as u64;
    let body =
        BufQueue::from_bytes(data, len).expect("a queue sized for its one segment accepts it");
    if exchange.producer.body(body, 0, false) == FlowControlState::Error {
        // The source does not take the bytes, so they count as read.
        exchange.read += len as u64;
    }
    ReadVerdict::Continue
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
            let head = match fields::decode_response(
                decoder,
                id.into_inner(),
                block,
                max_size,
                now,
                exchange.connect,
            ) {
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
                exchange.deliver();
                return Verdict::Continue;
            }
            // A 2xx makes a CONNECT stream a tunnel, and the decoder has already dropped any
            // content-length from its head (RFC 9114). A non-2xx is an ordinary response,
            // trailers included.
            exchange.tunnel =
                exchange.connect && status.is_some_and(|status| (200..300).contains(&status));
            if exchange.tunnel {
                exchange.producer.skip_content_length_validation();
            }
            exchange.content = if exchange.tunnel {
                Content::Unbounded
            } else if exchange.head_request || matches!(status, Some(204 | 304)) {
                Content::Forbidden
            } else {
                fields::content_length(&head).map_or(Content::Unbounded, Content::Remaining)
            };
            let complete = complete && !matches!(exchange.content, Content::Remaining(1..));
            exchange.producer.headers_boxed(head, complete);
            // Publishing a complete head queued its end of message and completed
            // ingress as Ok before the reader's wakers ran, so the receive side
            // settles cleanly unless the reader itself stopped or dropped the
            // source, which installs an error despite that end. A cancellation, an
            // upload ending or a connection cancellation acts only on what stays
            // open, through the caller's reset or through teardown.
            if complete && exchange.producer.is_live() && !exchange.signals.failed() {
                exchange.settle(Response::Complete);
            } else {
                exchange.response = Response::Body;
                exchange.deliver();
            }
            Verdict::Continue
        }
        // RFC 9114: a tunnel carries only DATA, so it does not carry trailers.
        Response::Body if exchange.tunnel => Verdict::Connection(H3ErrorCode::FRAME_UNEXPECTED),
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
fn end_response(exchange: &mut Exchange) -> ReadVerdict {
    if let Err(error) = exchange.decoder.finish() {
        return ReadVerdict::Connection(error.code());
    }
    match exchange.response {
        Response::Head => {
            let error = H3Failure::stream(Initiator::Peer, None).error(
                HttpErrorCode::PROTOCOL_ERROR,
                b"HTTP/3 response ended before its final head",
            );
            exchange.fail_response(&error, b"HTTP/3 response incomplete");
        }
        Response::Body | Response::Trailers => {
            if matches!(exchange.content, Content::Remaining(1..)) {
                return length_mismatch();
            }
            let mut first = None;
            contain(&mut first, || exchange.settle(Response::Complete));
            contain(&mut first, || match exchange.trailers.take() {
                // The source leaves the body open after trailers; the trailers end the message.
                Some(trailers) => {
                    if exchange.producer.trailers(trailers) {
                        exchange.producer.eom();
                    }
                }
                None => {
                    exchange.producer.eom();
                }
            });
            resume(first);
        }
        Response::Complete | Response::Failed => {}
    }
    ReadVerdict::Continue
}

/// The ending of a response whose content does not match its content-length, which makes
/// it malformed (RFC 9114). The reset aborts the source and ends the datagram sides
/// with this error, under its panic containment, and the wire keeps the message error.
fn length_mismatch() -> ReadVerdict {
    let code = H3ErrorCode::MESSAGE_ERROR;
    ReadVerdict::LengthMismatch(
        H3Failure::stream(Initiator::Local, Some(code.as_u64())).error(
            HttpErrorCode::CONTENT_LENGTH_MISMATCH,
            b"HTTP/3 response content does not match its content-length",
        ),
    )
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
