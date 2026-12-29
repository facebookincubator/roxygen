/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! WebTransport over HTTP/3 sessions, as a server hosts them.
//!
//! An [`H3Session`](crate::H3Session) that serves WebTransport answers each session's extended
//! CONNECT itself. It asks the connection's [`WtApplication`] whether to accept the session, and
//! routes an accepted session's streams, pulls, wakes and end to the [`WtHandler`] the application
//! returned, on the connection's thread. Roxygen reads and writes the WebTransport stream
//! headers, the session's capsules and its flow control; the handler sees only stream data, with
//! offsets that do not count the headers.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;
use std::time::Instant;

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use mvfstr_driver::SinkError;
use mvfstr_proto::AppCode;
use mvfstr_proto::BufQueue;
use mvfstr_proto::DatagramError;
use mvfstr_proto::Dir;
use mvfstr_proto::OpenError;
use mvfstr_proto::SendError;
use mvfstr_proto::SendOrder;
use mvfstr_proto::StreamError;
use mvfstr_proto::StreamId;
use mvfstr_proto::StreamReady;
use mvfstr_proto::VarInt;
use roxygen_core::message::HttpMessage;

use crate::codec::Capsule;
use crate::codec::FrameType;
use crate::codec::H3ErrorCode;
use crate::codec::MAX_CLOSE_REASON;
use crate::codec::UniStreamHeader;
use crate::codec::VARINT_MAX;
use crate::codec::WtBidiHeader;
use crate::codec::encode_frame_header;
use crate::credit::WorkQueue;
use crate::session::MAX_WT_STREAMS;
use crate::session::WtLimits;
use crate::transport::PullSink;
use crate::transport::WtConn;

/// The WebTransport side of one connection's application: it decides on each session request
/// and creates the session's handler. It runs on the connection's thread and need not be `Send`.
pub trait WtApplication: 'static {
    /// The handler of one accepted session.
    type Handler: WtHandler;

    /// Accepts the session `request` asks for, after Roxygen negotiated its draft and its
    /// protocol, or refuses it. Roxygen answers an accepted session with a 2xx response and a
    /// refused one with the refusal's status.
    fn accept(&mut self, request: &WtConnectRequest) -> Result<Self::Handler, WtRefusal>;

    /// Reports a session request that Roxygen refused itself, without asking
    /// [`accept`](Self::accept), and why, so that the application can record it. Roxygen does not
    /// log.
    fn refused(&mut self, _request: &WtConnectRequest, _reason: WtRefusalReason) {}
}

/// The handler of one WebTransport session. Its methods run on the connection's thread, between
/// transport operations.
pub trait WtHandler: 'static {
    /// Handles a readiness edge of one of the session's streams. A stream the peer opens is
    /// reported `Opened` once its WebTransport header has been read, and its readable bytes start
    /// after that header. A stream the handler opened reports every edge but `Opened`. A stream's
    /// `Closed` edge is its last.
    ///
    /// A peer that ends a session resets and stops its streams with WT_SESSION_GONE, and those
    /// errors can arrive before its close. So the peer's WT_SESSION_GONE reset or STOP_SENDING on
    /// a stream, and the stream's `Closed` after it, wait for the session to end, which drops
    /// them: the handler hears the close instead, and no edge of the stream after it. If the
    /// session is still open a probe timeout after the stream's first such error (three smoothed
    /// round trips and 25 ms), they arrive then, as errors with no application code. A connection
    /// holds at most 256 streams that way; past that, such an error arrives at once.
    fn on_stream(&mut self, session: &mut WtSessionRef<'_>, id: WtStreamId, ready: WtStreamReady);

    /// Produces data for stream `id` into `sink` when the driver polls the stream, with the same
    /// contract as the transport's `poll_send`: `Ready` after pushing at least one byte or
    /// finishing, `Pending` after registering the waker of `cx`. A stream that the session's data
    /// limit held back, by refusing a push or by allowing less than the stream does, is polled
    /// again once the peer raises the limit.
    fn poll_send(
        &mut self,
        cx: &mut Context<'_>,
        id: WtStreamId,
        sink: &mut WtSink<'_>,
    ) -> Poll<()>;

    /// Runs session-level work: soon after the session opens, and then when the session's waker,
    /// from `cx` or [`WtSessionRef::session_waker`], fires or the handler's
    /// [`deadline`](Self::deadline) passes.
    fn poll_session(&mut self, cx: &mut Context<'_>, session: &mut WtSessionRef<'_>) -> Poll<()>;

    /// Receives a datagram of the session, without its Quarter Stream ID.
    fn on_datagram(&mut self, payload: Bytes);

    /// Learns that the session is asked to end soon, by the peer or by the server's shutdown. The
    /// session stays open, and the handler may still open streams, until the session ends.
    fn on_drain(&mut self, _session: &mut WtSessionRef<'_>) {}

    /// Learns that the peer raised a limit on the streams of direction `dir` that the handler
    /// opens: the connection's or, under session flow control, the session's. It is told of every
    /// raise, whether or not an open failed at the limit; a handler that has work for it wakes
    /// its `poll_session`.
    fn on_streams_available(&mut self, _dir: Dir) {}

    /// Learns that the session ended without the handler closing it, with the peer's error code
    /// and reason. A session that ends without a close capsule reports code 0 and no reason.
    /// The handler is dropped after this call.
    fn on_close(&mut self, code: u32, reason: Bytes);

    /// Returns the time at which the handler's `poll_session` should run, if any.
    fn deadline(&self) -> Option<Instant> {
        None
    }
}

/// The WebTransport application of a server that does not serve WebTransport sessions: it
/// refuses each session request with 501 (Not Implemented).
#[derive(Clone, Copy, Debug, Default)]
pub struct NoWebTransport;

impl WtApplication for NoWebTransport {
    type Handler = Infallible;

    fn accept(&mut self, _request: &WtConnectRequest) -> Result<Infallible, WtRefusal> {
        Err(WtRefusal::NOT_IMPLEMENTED)
    }
}

impl WtHandler for Infallible {
    fn on_stream(&mut self, _: &mut WtSessionRef<'_>, _: WtStreamId, _: WtStreamReady) {
        match *self {}
    }

    fn poll_send(&mut self, _: &mut Context<'_>, _: WtStreamId, _: &mut WtSink<'_>) -> Poll<()> {
        match *self {}
    }

    fn poll_session(&mut self, _: &mut Context<'_>, _: &mut WtSessionRef<'_>) -> Poll<()> {
        match *self {}
    }

    fn on_datagram(&mut self, _: Bytes) {
        match *self {}
    }

    fn on_close(&mut self, _: u32, _: Bytes) {
        match *self {}
    }
}

/// The WebTransport over HTTP/3 drafts.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum WtDraft {
    /// draft-ietf-webtrans-http3-02, which Chrome speaks, with the upgrade token `webtransport`.
    Draft02,
    /// draft-ietf-webtrans-http3-17, with the upgrade token `webtransport-h3`.
    Draft17,
}

/// A session request: the extended CONNECT that asks for a WebTransport session, with the draft
/// and protocol Roxygen negotiated for it.
#[derive(Debug)]
pub struct WtConnectRequest {
    pub(crate) session: StreamId,
    pub(crate) head: Box<HttpMessage>,
    pub(crate) draft: WtDraft,
    pub(crate) offered: Vec<String>,
    pub(crate) protocol: Option<String>,
}

impl WtConnectRequest {
    /// Returns the session's ID: the ID of the request stream that carries the extended CONNECT.
    pub fn session_id(&self) -> u64 {
        self.session.into_inner()
    }

    /// Returns the request head, whose upgrade protocol is the draft's upgrade token.
    pub fn head(&self) -> &HttpMessage {
        &self.head
    }

    /// Returns the draft the session speaks.
    pub fn draft(&self) -> WtDraft {
        self.draft
    }

    /// Returns the protocols the client offered in WT-Available-Protocols, most preferred first.
    /// Empty when the field is absent or ignored as malformed.
    pub fn offered_protocols(&self) -> &[String] {
        &self.offered
    }

    /// Returns the protocol Roxygen chose from the client's offer, which an accepted session's
    /// response carries in WT-Protocol.
    pub fn protocol(&self) -> Option<&str> {
        self.protocol.as_deref()
    }
}

/// The response that refuses a session request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WtRefusal {
    status: u16,
}

impl WtRefusal {
    pub const BAD_REQUEST: Self = Self { status: 400 };
    pub const NOT_FOUND: Self = Self { status: 404 };
    pub const NOT_IMPLEMENTED: Self = Self { status: 501 };

    /// Returns the refusal with response status `status`, or `None` if it is not a 3xx, 4xx or
    /// 5xx status.
    pub const fn new(status: u16) -> Option<Self> {
        if status >= 300 && status <= 599 {
            Some(Self { status })
        } else {
            None
        }
    }

    pub const fn status(self) -> u16 {
        self.status
    }
}

/// Why Roxygen refused a session request itself.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WtRefusalReason {
    /// The request asks for a draft that this server does not serve.
    DraftNotServed,
    /// The server sent GOAWAY before the request could open its session.
    GoingAway,
}

/// The ID of a WebTransport stream: the QUIC stream that carries it.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WtStreamId(pub(crate) StreamId);

impl WtStreamId {
    /// Returns the ID of the WebTransport stream that QUIC stream `stream` carries, whether or
    /// not a session has such a stream.
    pub fn new(stream: StreamId) -> Self {
        Self(stream)
    }

    /// Returns the QUIC stream ID.
    pub fn stream(self) -> StreamId {
        self.0
    }
}

/// A readiness edge of a WebTransport stream, as the handler sees it: error codes are the
/// application's 32-bit codes, `None` when the peer's code is not one, and sizes and offsets do not
/// count the stream's WebTransport header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WtStreamReady {
    Opened,
    Readable,
    Finished,
    Writable,
    Progress,
    Closed,
    Stopped { code: Option<u32> },
    Reset { code: Option<u32>, final_size: u64 },
}

/// The part of a datagram that its recipients share, which goes out after each recipient's own
/// prefix without a copy: a header and a payload in at most two segments. An empty part adds
/// nothing.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DatagramPayload {
    pub header: Bytes,
    pub payload: [Bytes; 2],
}

/// The view of a session that its handler gets in a callback.
pub struct WtSessionRef<'a> {
    pub(crate) conn: &'a mut dyn WtConn,
    pub(crate) link: &'a mut SessionLink,
    pub(crate) streams: &'a mut WtStreams,
    /// The connection's work queue, whose wakes schedule `poll_session`.
    pub(crate) work: &'a Arc<WorkQueue>,
}

impl WtSessionRef<'_> {
    /// Returns the session's ID.
    pub fn session_id(&self) -> u64 {
        self.link.id.into_inner()
    }

    /// Returns the protocol negotiated for the session.
    pub fn protocol(&self) -> Option<&str> {
        self.link.protocol.as_deref()
    }

    /// Returns the time the driver read when the current phase began.
    pub fn now(&self) -> Instant {
        self.conn.now()
    }

    /// Returns the connection's smoothed RTT (RFC 9002), its initial RTT before the first sample.
    pub fn smoothed_rtt(&self) -> Duration {
        self.conn.smoothed_rtt()
    }

    /// Gives access to one of the session's streams, while it is open.
    pub fn stream(&mut self, id: WtStreamId) -> Option<WtStream<'_>> {
        let entry = self
            .streams
            .get_mut(&id.0)
            .filter(|entry| entry.session == self.link.id && entry.phase == StreamPhase::Live)?;
        Some(WtStream {
            conn: &mut *self.conn,
            id: id.0,
            entry,
            link: &mut *self.link,
        })
    }

    /// Returns a waker that puts stream `id` back on the pull-ready list, for its `poll_send`, or
    /// `None` if `id` is not an open stream of the session.
    pub fn stream_waker(&self, id: WtStreamId) -> Option<Waker> {
        self.streams
            .get(&id.0)
            .filter(|entry| entry.session == self.link.id && entry.phase == StreamPhase::Live)
            .map(|_| self.conn.stream_waker(id.0))
    }

    /// Returns a waker that schedules the handler's next `poll_session`, which the handler may
    /// keep and fire from any thread. It wakes the connection, as the waker of `poll_session`'s
    /// context does.
    pub fn session_waker(&self) -> Waker {
        Waker::from(Arc::clone(self.work))
    }

    /// Closes the session with the application's `code` and `reason`, of which the first 1024
    /// bytes that end at a character boundary are sent. Roxygen sends WT_CLOSE_SESSION and the
    /// FIN of the session's stream, and resets the session's streams; the handler is dropped after
    /// this callback, without an `on_close`.
    pub fn close(&mut self, code: u32, reason: &str) {
        if self.link.phase != SessionPhase::Open {
            return;
        }
        let mut end = reason.len().min(MAX_CLOSE_REASON as usize);
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        self.link.queue_capsule(&Capsule::CloseSession {
            code,
            reason: Bytes::copy_from_slice(&reason.as_bytes()[..end]),
        });
        self.link.fin_owed = true;
        self.link.phase = SessionPhase::Ended;
    }

    /// Sends a datagram of the session (draft-ietf-webtrans-http3-17 section 4.5) whose data is
    /// `prefix`, then `payload`'s header and segments, at `order` in the wire order, dropped
    /// unsent once `expiry` passes. Roxygen puts the session's Quarter Stream ID (RFC 9297) ahead
    /// of them, and queues the whole datagram, its parts uncopied, or fails without queuing any
    /// of it.
    pub fn send_datagram(
        &mut self,
        order: SendOrder,
        prefix: Bytes,
        payload: &DatagramPayload,
        expiry: Option<Instant>,
    ) -> Result<(), DatagramError> {
        if self.link.phase != SessionPhase::Open {
            return Err(DatagramError::Closed);
        }
        let quarter = self
            .link
            .quarter
            .clone()
            .ok_or(DatagramError::Unsupported)?;
        let [first, second] = &payload.payload;
        let parts = [
            quarter,
            prefix,
            payload.header.clone(),
            first.clone(),
            second.clone(),
        ];
        self.conn.send_datagram(&parts, order, expiry)
    }

    /// Returns the most bytes that [`send_datagram`](Self::send_datagram) takes now, prefix and
    /// payload: the longest datagram the connection sends less the session's Quarter Stream ID,
    /// or 0 while the session sends no datagrams.
    pub fn max_datagram_size(&self) -> usize {
        self.link.quarter.as_ref().map_or(0, |quarter| {
            self.conn.max_datagram_size().saturating_sub(quarter.len())
        })
    }

    /// Opens a unidirectional stream of the session at `order` in the wire order. Its first
    /// `poll_send` follows; Roxygen sends the stream's header ahead of the first bytes the handler
    /// pushes.
    pub fn open_uni(&mut self, order: SendOrder) -> Result<WtStreamId, OpenError> {
        self.open(Dir::Uni, order)
    }

    /// Opens a bidirectional stream of the session, as [`open_uni`](Self::open_uni) does.
    pub fn open_bidi(&mut self, order: SendOrder) -> Result<WtStreamId, OpenError> {
        self.open(Dir::Bi, order)
    }

    fn open(&mut self, dir: Dir, order: SendOrder) -> Result<WtStreamId, OpenError> {
        if self.link.phase != SessionPhase::Open {
            return Err(OpenError::Closed);
        }
        if let Some(credit) = self.link.credit {
            let (opened, limit) = match dir {
                Dir::Uni => (self.link.opened_uni, credit.max_streams_uni),
                Dir::Bi => (self.link.opened_bidi, credit.max_streams_bidi),
            };
            if opened >= limit {
                self.link.streams_blocked = true;
                return Err(OpenError::StreamLimit);
            }
        }
        let id = match self.conn.open(dir, order) {
            Ok(id) => id,
            Err(error) => {
                self.link.streams_blocked |= error == OpenError::StreamLimit;
                return Err(error);
            }
        };
        match dir {
            Dir::Uni => self.link.opened_uni += 1,
            Dir::Bi => self.link.opened_bidi += 1,
        }
        let session_id = self.link.id.into_inner();
        let mut header = BytesMut::new();
        let encoded = match dir {
            Dir::Uni => UniStreamHeader::WebTransport { session_id }.encode(&mut header),
            Dir::Bi => WtBidiHeader { session_id }.encode(&mut header),
        };
        encoded.expect("a session ID is a variable-length integer");
        self.streams.insert(
            id,
            WtStreamEntry {
                session: self.link.id,
                phase: StreamPhase::Live,
                recv_header: 0,
                finished: false,
                send_header_len: header.len() as u64,
                send_header: header.freeze(),
                received: 0,
                consumed: 0,
                held_finished: false,
                held_reset: None,
                held_stop: None,
                held_closed: false,
                credit_blocked: false,
            },
        );
        self.conn.wake_producer(id);
        Ok(WtStreamId(id))
    }
}

/// One stream of a session, as its handler reaches it: offsets and sizes do not count the
/// stream's WebTransport header, and error codes are the application's.
pub struct WtStream<'a> {
    conn: &'a mut dyn WtConn,
    id: StreamId,
    entry: &'a mut WtStreamEntry,
    link: &'a mut SessionLink,
}

impl WtStream<'_> {
    pub fn id(&self) -> WtStreamId {
        WtStreamId(self.id)
    }

    /// Returns the in-order received bytes not yet consumed, which start after the header.
    pub fn readable(&self) -> &BufQueue {
        self.conn.readable(self.id)
    }

    /// Returns whether the peer's FIN arrived with every byte before it.
    pub fn peer_finished(&self) -> bool {
        self.entry.finished || self.conn.peer_finished(self.id)
    }

    /// Consumes `n` readable bytes and returns their flow-control credit, the session's too.
    pub fn consume(&mut self, n: usize) -> Result<(), StreamError> {
        // Consuming nothing never fails: a stream read to its FIN while it waited for its session
        // may be gone from the transport by the time its edges reach the handler.
        if n == 0 {
            return Ok(());
        }
        let end = self.entry.consumed + self.conn.readable(self.id).chain_length() as u64;
        self.conn.consume(self.id, n)?;
        self.entry.consumed += n as u64;
        let Some(grant) = self.link.grant.as_mut() else {
            return Ok(());
        };
        // The bytes count against the session's limits before their credit returns, also when
        // the handler reads them ahead of their readable edge.
        if !self.entry.count_received(grant, end) {
            self.link.over_limit = true;
        } else if let Some(capsule) = grant.release(n as u64) {
            self.link.queue_capsule(&capsule);
        }
        Ok(())
    }

    /// Sends STOP_SENDING with the application's error code and drops further ingress. Under
    /// session flow control, the bytes it drops return their session credit, as consumed bytes do.
    pub fn stop_sending(&mut self, code: u32) -> Result<(), StreamError> {
        let end = self.entry.consumed + self.conn.readable(self.id).chain_length() as u64;
        self.conn.stop_sending(self.id, wt_app_code(code))?;
        let Some(grant) = self.link.grant.as_mut() else {
            return Ok(());
        };
        // The bytes count against the session's limits before their credit returns, also those
        // whose readable edge the stop overtook.
        if !self.entry.count_received(grant, end) {
            self.link.over_limit = true;
        } else if let Some(capsule) = self.entry.release_unread(grant) {
            self.link.queue_capsule(&capsule);
        }
        Ok(())
    }

    /// Abandons the send half with RESET_STREAM and the application's error code.
    pub fn reset(&mut self, code: u32) -> Result<(), SendError> {
        self.conn.reset(self.id, wt_app_code(code))
    }

    /// Moves the stream to a new place in the wire order.
    pub fn set_order(&mut self, order: SendOrder) {
        self.conn.set_order(self.id, order);
    }

    /// Returns the offset below which the peer has acknowledged every byte the handler sent.
    pub fn acked_end(&self) -> u64 {
        let end = self.conn.acked_end(self.id);
        end.saturating_sub(self.entry.send_header_len)
    }

    /// Returns the offset after the highest byte the handler sent.
    pub fn sent_end(&self) -> u64 {
        let end = self.conn.sent_end(self.id);
        end.saturating_sub(self.entry.send_header_len)
    }

    /// Returns the bytes of the handler's that the send buffer pins: staged bytes and every entry
    /// from the oldest one not yet wholly acknowledged on, less the stream's header while the
    /// peer has not acknowledged all of it.
    pub fn buffered(&self) -> u64 {
        let buffered = self.conn.buffered(self.id) as u64;
        let header = self.entry.send_header_len;
        if self.conn.acked_end(self.id) < header {
            buffered.saturating_sub(header)
        } else {
            buffered
        }
    }

    /// Returns whether the stream's WebTransport header is staged, which Roxygen does ahead of
    /// the first bytes the handler pushes. A stream the peer opened has no header to send.
    pub fn header_staged(&self) -> bool {
        self.entry.send_header.is_empty()
    }

    /// Asks for a [`Progress`](WtStreamReady::Progress) edge once the peer has acknowledged every
    /// byte of the handler's below `offset`.
    pub fn track(&mut self, offset: u64) -> Result<(), SendError> {
        let offset = offset
            .checked_add(self.entry.send_header_len)
            .ok_or(SendError::Ended)?;
        self.conn.track(self.id, offset)
    }

    /// Puts the stream on the pull-ready list, as firing its waker does.
    pub fn wake_producer(&mut self) {
        self.conn.wake_producer(self.id);
    }
}

/// Returns the transport code that carries the WebTransport application error code `code`.
fn wt_app_code(code: u32) -> AppCode {
    AppCode(
        VarInt::from_u64(H3ErrorCode::webtransport(code).as_u64())
            .expect("WebTransport error codes fit a variable-length integer"),
    )
}

/// The most peer streams a connection holds for sessions that have not opened yet (draft-17
/// section 4.6).
pub(crate) const MAX_BUFFERED_STREAMS: usize = 16;

/// The most datagrams a connection holds for sessions that have not opened yet (draft-17 section
/// 4.6). Past it, the oldest is dropped.
pub(crate) const MAX_BUFFERED_DATAGRAMS: usize = 16;

/// How many round trips a datagram waits for its stream to be created. RFC 9297 section 2.1 lets
/// it wait "on the order of a round trip"; three leave time to repair the loss of the packet that
/// opens the stream.
pub(crate) const DATAGRAM_WAIT_RTTS: u32 = 3;

/// The least time a datagram waits for its stream to be created, RFC 9002's timer granularity, so
/// that a datagram and its stream that arrive together meet before the first RTT sample.
pub(crate) const MIN_DATAGRAM_WAIT: Duration = Duration::from_millis(1);

/// How many smoothed round trips a peer's WT_SESSION_GONE error on a live stream waits for the
/// close of its session, with [`SESSION_GONE_ACK_DELAY`] added: RFC 9002's probe timeout with the
/// RTT variance at its initial half of the smoothed RTT, by when a close whose packet was lost has
/// been sent again.
pub(crate) const SESSION_GONE_WAIT_RTTS: u32 = 3;

/// RFC 9000's default max_ack_delay, which the probe timeout of [`SESSION_GONE_WAIT_RTTS`] adds.
pub(crate) const SESSION_GONE_ACK_DELAY: Duration = Duration::from_millis(25);

/// The most live streams whose peer WT_SESSION_GONE errors a connection holds for the close of
/// their session. Past it, such an error reaches the handler at once.
pub(crate) const MAX_SESSION_GONE_HELD: usize = 256;

/// The WebTransport streams of a connection.
pub(crate) type WtStreams = BTreeMap<StreamId, WtStreamEntry>;

/// How far a WebTransport stream has come.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StreamPhase {
    /// Its session is not open yet.
    Pending,
    /// Its session's handler has it.
    Live,
    /// Its session ended or never existed: the stream was abandoned.
    Gone,
}

/// A WebTransport stream.
#[derive(Debug)]
pub(crate) struct WtStreamEntry {
    /// The ID of the session's stream.
    pub(crate) session: StreamId,
    pub(crate) phase: StreamPhase,
    /// The length of the header the peer sent, which Roxygen consumed.
    pub(crate) recv_header: u64,
    /// Whether the handler has heard of the peer's FIN.
    pub(crate) finished: bool,
    /// The header of a stream Roxygen opened, until it is staged.
    pub(crate) send_header: Bytes,
    /// The length of that header, which send offsets the handler sees do not count.
    pub(crate) send_header_len: u64,
    /// The stream data the peer sent that arrived in order, and the part the handler consumed.
    pub(crate) received: u64,
    pub(crate) consumed: u64,
    /// The peer's FIN, reset and STOP_SENDING, and the stream's end, that came while the stream
    /// waited for its session, which the handler hears once it has the stream. On a live stream,
    /// the peer's WT_SESSION_GONE reset and STOP_SENDING, and the end of the stream after them,
    /// which wait for the session's close and go with it, or reach the handler once they have
    /// waited their time.
    pub(crate) held_finished: bool,
    pub(crate) held_reset: Option<StreamReady>,
    pub(crate) held_stop: Option<StreamReady>,
    pub(crate) held_closed: bool,
    /// Whether the stream is on its session's list of streams the session's data limit held
    /// back.
    pub(crate) credit_blocked: bool,
}

impl WtStreamEntry {
    /// Counts against `grant` the stream data the peer sent up to offset `end`, which does not
    /// count the header, that the stream has not counted yet. Returns false if it goes over the
    /// limit.
    pub(crate) fn count_received(&mut self, grant: &mut Grant, end: u64) -> bool {
        let more = end.saturating_sub(self.received);
        self.received += more;
        grant.receive(more)
    }

    /// Releases the stream data the peer sent that the handler did not consume and never will,
    /// and returns the WT_MAX_DATA capsule that raises the limit, if due.
    pub(crate) fn release_unread(&mut self, grant: &mut Grant) -> Option<Capsule> {
        let unread = self.received.saturating_sub(self.consumed);
        self.consumed = self.received;
        grant.release(unread)
    }
}

/// The pull sink a handler writes one stream's data to. Until the stream's WebTransport header
/// is staged, it goes ahead of the first bytes the handler stages, and the allowance leaves room
/// for it. A poll whose allowance the header fills stages the header, or the part of it that
/// fits, without asking the handler.
pub struct WtSink<'a> {
    pub(crate) sink: &'a mut dyn PullSink,
    /// The stream's header, while it is not staged.
    pub(crate) header: &'a mut Bytes,
    /// The stream's session, whose data credit the handler's bytes use.
    pub(crate) link: &'a mut SessionLink,
    /// Whether the session's data limit refused bytes the handler pushed.
    pub(crate) credit_refused: bool,
    /// Whether the handler ended the stream.
    pub(crate) finished: bool,
}

impl WtSink<'_> {
    /// Returns the time the driver read when the current phase began.
    pub fn now(&self) -> Instant {
        self.sink.now()
    }

    /// Returns how many bytes the stream accepts now: what the stream and, with session flow
    /// control, the session's data limit allow.
    pub fn allowance(&self) -> usize {
        self.stream_allowance()
            .min(usize::try_from(self.link.data_credit()).unwrap_or(usize::MAX))
    }

    /// Returns whether the stream's WebTransport header is staged. An empty push stages it alone.
    pub fn header_staged(&self) -> bool {
        self.header.is_empty()
    }

    /// Returns what the stream alone accepts of the handler's bytes, after the unstaged header.
    fn stream_allowance(&self) -> usize {
        self.sink.allowance().saturating_sub(self.header.len())
    }

    /// Returns whether the session's data limit held the handler back: it refused a push, or
    /// it allows less than the stream does, on a stream that has not ended.
    pub(crate) fn held_by_credit(&self) -> bool {
        let credit = self.link.data_credit();
        !self.finished
            && (self.credit_refused
                || credit == 0
                || usize::try_from(credit).is_ok_and(|credit| credit < self.stream_allowance()))
    }

    /// Stages all of `data`, or fails without staging any of it.
    pub fn push(&mut self, data: Bytes) -> Result<(), SinkError> {
        let len = self.check_credit(data.len())?;
        if self.header.is_empty() {
            self.sink.push(data)?;
        } else {
            self.sink.push_parts(self.header.clone(), data)?;
            *self.header = Bytes::new();
        }
        self.link.data_sent += len;
        Ok(())
    }

    /// Stages a header and a shared payload without copying the payload. It stages both or fails
    /// without staging either. The stream's WebTransport header, while not staged, goes first,
    /// so a failed push may leave it staged, as a poll whose allowance it fills does.
    pub fn push_parts(&mut self, header: Bytes, shared: Bytes) -> Result<(), SinkError> {
        let len = self.check_credit(header.len() + shared.len())?;
        // The stream's header goes as an entry of its own, so that the peer's acknowledgement of
        // it releases it. Each push the stream's allowance refuses reaches the transport, which
        // marks the stream `Writable` once it has room.
        if !self.header.is_empty() {
            self.sink.push(self.header.clone())?;
            *self.header = Bytes::new();
        }
        self.sink.push_parts(header, shared)?;
        self.link.data_sent += len;
        Ok(())
    }

    /// Returns `len` as a count of session data, if the session's data limit allows it.
    fn check_credit(&mut self, len: usize) -> Result<u64, SinkError> {
        let len = len as u64;
        if len > self.link.data_credit() {
            self.credit_refused = true;
            return Err(SinkError::OverAllowance);
        }
        Ok(len)
    }

    /// Ends the stream after the staged bytes.
    pub fn finish(&mut self) -> Result<(), SinkError> {
        if !self.header.is_empty() {
            self.sink.push(self.header.clone())?;
            *self.header = Bytes::new();
        }
        self.sink.finish()?;
        self.finished = true;
        Ok(())
    }
}

/// How far a session has come.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SessionPhase {
    Open,
    /// The request was refused: no session opened.
    Refused,
    Ended,
}

/// The part of a session that its handler reaches through [`WtSessionRef`].
#[derive(Debug)]
pub(crate) struct SessionLink {
    /// The ID of the session's stream.
    pub(crate) id: StreamId,
    /// The session's Quarter Stream ID (RFC 9297 section 2.1), encoded, which starts each of its
    /// datagrams; `None` while the connection carries no HTTP/3 datagrams.
    pub(crate) quarter: Option<Bytes>,
    pub(crate) phase: SessionPhase,
    pub(crate) protocol: Option<String>,
    /// The limits the peer grants the session, when session flow control is on.
    pub(crate) credit: Option<WtLimits>,
    /// The bytes of the session's stream not yet staged: its response head and its capsules.
    pub(crate) out: VecDeque<Bytes>,
    /// The bytes of the response head not yet staged. The capsules the peer sends are processed
    /// once the whole head is staged (draft-17 section 3.2).
    pub(crate) head_left: usize,
    /// Whether the stream's FIN goes after `out`.
    pub(crate) fin_owed: bool,
    /// Whether the stream's FIN is staged, which completes the server's side of the stream.
    pub(crate) fin_staged: bool,
    /// The stream data the handler has sent, which the peer's data limit counts.
    pub(crate) data_sent: u64,
    /// The streams of each kind the handler has opened, which the peer's stream limits count.
    pub(crate) opened_bidi: u64,
    pub(crate) opened_uni: u64,
    /// The streams the session's data limit held back, which a raise puts back on the
    /// pull-ready list. Each is listed once, while its entry's `credit_blocked` is set, until a
    /// raise or the stream's end.
    pub(crate) blocked: Vec<StreamId>,
    /// Whether the handler failed to open a stream at the session's or the connection's stream
    /// limit, so that a raise of either wakes the session.
    pub(crate) streams_blocked: bool,
    /// Whether the handler consumed stream data that took the peer over the limits granted to it,
    /// which resets the session once the handler's callback returns.
    pub(crate) over_limit: bool,
    /// The limits the server grants the peer, when session flow control is on.
    pub(crate) grant: Option<Grant>,
}

/// The limits the server grants a session's peer under session flow control, and what the peer
/// has used of them.
#[derive(Debug)]
pub(crate) struct Grant {
    /// The limits granted so far.
    limits: WtLimits,
    /// The configured limits: each raise moves a limit this far past what the peer used.
    window: WtLimits,
    opened_bidi: u64,
    opened_uni: u64,
    closed_bidi: u64,
    closed_uni: u64,
    /// The stream data the peer sent, as far as it arrived in order or the stream's reset or
    /// close gave its final size.
    received: u64,
    /// The stream data the handler consumed or that the peer's stream ends left unread.
    released: u64,
}

impl Grant {
    pub(crate) fn new(window: WtLimits) -> Self {
        Self {
            limits: window,
            window,
            opened_bidi: 0,
            opened_uni: 0,
            closed_bidi: 0,
            closed_uni: 0,
            received: 0,
            released: 0,
        }
    }

    /// Counts a new peer stream in direction `dir`, and returns false if it is over the limit.
    pub(crate) fn open(&mut self, dir: Dir) -> bool {
        let (opened, limit) = match dir {
            Dir::Bi => (&mut self.opened_bidi, self.limits.max_streams_bidi),
            Dir::Uni => (&mut self.opened_uni, self.limits.max_streams_uni),
        };
        *opened += 1;
        *opened <= limit
    }

    /// Counts `n` more bytes of stream data from the peer, and returns false if they are over
    /// the limit.
    pub(crate) fn receive(&mut self, n: u64) -> bool {
        self.received = self.received.saturating_add(n);
        self.received <= self.limits.max_data
    }

    /// Counts `n` bytes the peer will not need credit for again, and returns the WT_MAX_DATA
    /// capsule that raises the limit once less than half the window is left.
    pub(crate) fn release(&mut self, n: u64) -> Option<Capsule> {
        self.released = self.released.saturating_add(n);
        raise(
            &mut self.limits.max_data,
            self.released,
            self.window.max_data,
            VARINT_MAX,
        )
        .map(Capsule::MaxData)
    }

    /// Counts a peer stream in direction `dir` that closed, and returns the WT_MAX_STREAMS
    /// capsule that raises the limit once less than half the window is left.
    pub(crate) fn close(&mut self, dir: Dir) -> Option<Capsule> {
        match dir {
            Dir::Bi => {
                self.closed_bidi += 1;
                raise(
                    &mut self.limits.max_streams_bidi,
                    self.closed_bidi,
                    self.window.max_streams_bidi,
                    MAX_WT_STREAMS,
                )
                .map(Capsule::MaxStreamsBidi)
            }
            Dir::Uni => {
                self.closed_uni += 1;
                raise(
                    &mut self.limits.max_streams_uni,
                    self.closed_uni,
                    self.window.max_streams_uni,
                    MAX_WT_STREAMS,
                )
                .map(Capsule::MaxStreamsUni)
            }
        }
    }
}

/// Moves `limit` to `used + window`, at most `max`, once less than half the window is left above
/// `used`, and returns the new limit.
fn raise(limit: &mut u64, used: u64, window: u64, max: u64) -> Option<u64> {
    let left = limit.saturating_sub(used);
    if left.saturating_mul(2) >= window {
        return None;
    }
    let raised = used.saturating_add(window).min(max);
    (raised > *limit).then(|| {
        *limit = raised;
        raised
    })
}

impl SessionLink {
    /// Queues `capsule`, in a DATA frame, after the bytes the session's stream has not taken.
    pub(crate) fn queue_capsule(&mut self, capsule: &Capsule) {
        let mut value = BytesMut::new();
        capsule
            .encode(&mut value)
            .expect("the capsules Roxygen sends are within their limits");
        let mut frame = BytesMut::with_capacity(value.len() + 16);
        encode_frame_header(&mut frame, FrameType::DATA, value.len() as u64)
            .expect("a capsule fits a DATA frame");
        frame.put_slice(&value);
        self.out.push_back(frame.freeze());
    }

    /// Returns the stream data the peer's data limit still allows, unlimited without session flow
    /// control.
    pub(crate) fn data_credit(&self) -> u64 {
        self.credit.map_or(u64::MAX, |credit| {
            credit.max_data.saturating_sub(self.data_sent)
        })
    }
}
