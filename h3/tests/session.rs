/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The HTTP/3 session driven through the in-memory transport: a test client writes the peer's
//! streams and parses what the session sends, and a scripted application records the session's
//! calls into it.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::future::Future;
use std::mem;
use std::ops::Range;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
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
use mvfstr_driver::ConnInfo;
use mvfstr_driver::QuicApplication;
use mvfstr_driver::QuicSession;
use mvfstr_driver::SinkError;
use mvfstr_proto::BufQueue;
use mvfstr_proto::ConnEvent;
use mvfstr_proto::ConnOptions;
use mvfstr_proto::DatagramError;
use mvfstr_proto::Dir;
use mvfstr_proto::OpenError;
use mvfstr_proto::SendOrder;
use mvfstr_proto::Side;
use mvfstr_proto::StreamId;
use mvfstr_proto::StreamReady;
use mvfstr_proto::TlsConnId;
use mvfstr_proto::TransportConfig;
use mvfstr_proto::Version;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpBodyEventKind;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::events::ResumeFuture;
use roxygen_core::events::ResumeStatus;
use roxygen_core::headers::HttpCommonHeaderTable;
use roxygen_core::headers::HttpCommonHeaders;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::headers::HttpHeaders;
use roxygen_core::http::HttpHeaderSize;
use roxygen_core::ids::StreamId as HttpStreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::message::HttpMessage;
use roxygen_core::stream_source::HttpStreamBodyRead;
use roxygen_core::stream_source::HttpStreamSourceOwner;
use roxygen_qpack::FieldLine;
use roxygen_qpack::StringLiteral;
use roxygen_qpack::instructions::EncoderInstruction;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::host::Host;
use roxygen_session::owned::DatagramPushError;
use roxygen_session::owned::OwnedApplication;
use roxygen_session::owned::OwnedDatagramSink;
use roxygen_session::owned::OwnedExchange;

use crate::H3ApplicationBuilder;
use crate::H3ConfigError;
use crate::H3Session;
use crate::WtLimits;
use crate::allocations::count_allocations;
use crate::capsule_helpers::capsule;
use crate::capsule_helpers::varint;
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
use crate::codec::VARINT_MAX;
use crate::codec::WtBidiHeader;
use crate::codec::encode_frame_header;
use crate::fake::DataEdges;
use crate::fake::FakeConn;
use crate::fake::FakeDatagramSink;
use crate::fake::FakeSink;
use crate::session::Census;
use crate::session::read_slices;
use crate::transport::PullSink;
use crate::transport::StreamSink;
use crate::webtransport::DatagramPayload;
use crate::webtransport::MAX_BUFFERED_DATAGRAMS;
use crate::webtransport::MAX_BUFFERED_STREAMS;
use crate::webtransport::MAX_SESSION_GONE_HELD;
use crate::webtransport::NoWebTransport;
use crate::webtransport::WtApplication;
use crate::webtransport::WtConnectRequest;
use crate::webtransport::WtDraft;
use crate::webtransport::WtHandler;
use crate::webtransport::WtRefusal;
use crate::webtransport::WtRefusalReason;
use crate::webtransport::WtSessionRef;
use crate::webtransport::WtSink;
use crate::webtransport::WtStreamId;
use crate::webtransport::WtStreamReady;

// ---------------------------------------------------------------------------------------------
// The scripted application.

/// What the application did, in order.
#[derive(Clone, Debug, PartialEq)]
enum Ev {
    New(u64),
    Request {
        id: u64,
        eom: bool,
    },
    Cancel {
        id: u64,
        code: HttpErrorCode,
        peer: bool,
    },
    ResponseComplete(u64),
    Complete(u64),
}

/// A flag a test opens to let the application continue.
#[derive(Clone, Default)]
struct Gate(Rc<GateInner>);

#[derive(Default)]
struct GateInner {
    open: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

impl Gate {
    fn open(&self) {
        self.0.open.set(true);
        if let Some(waker) = self.0.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.0.open.get() {
            Poll::Ready(())
        } else {
            *self.0.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        }
    }

    fn resume(&self) -> ResumeFuture {
        let gate = self.clone();
        Box::pin(std::future::poll_fn(move |cx| {
            gate.poll(cx).map(|()| ResumeStatus::Signalled)
        }))
    }
}

/// The response an exchange produces.
#[derive(Clone)]
struct Plan {
    informational: bool,
    status: u16,
    headers: Vec<(&'static str, &'static str)>,
    body: Bytes,
    trailers: Option<Vec<(&'static str, &'static str)>>,
    /// A gate the head waits for.
    head_gate: Option<Gate>,
    /// A gate the first body poll suspends on.
    suspend: Option<Gate>,
    /// A gate every body poll waits for.
    body_gate: Option<Gate>,
    /// Whether the head fails instead.
    fail: bool,
    /// The code the body fails with instead.
    body_failure: Option<HttpErrorCode>,
    /// Empty body events produced before the body.
    empty_events: usize,
    /// Whether the exchange reports that it holds its whole response until its head is polled.
    fixed: bool,
    /// A response head whose clone is sent in place of one built from `status` and `headers`.
    head: Option<HttpMessage>,
    /// An informational head whose clone is sent in place of the built 103.
    interim: Option<HttpMessage>,
    /// Whether each head event records the size the session reports for it in `sizes`.
    record_sizes: bool,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            informational: false,
            status: 200,
            headers: vec![("content-type", "text/plain")],
            body: Bytes::from_static(b"hello"),
            trailers: None,
            head_gate: None,
            suspend: None,
            body_gate: None,
            fail: false,
            body_failure: None,
            empty_events: 0,
            fixed: false,
            head: None,
            interim: None,
            record_sizes: false,
        }
    }
}

/// A request as the application received it.
struct Received {
    head: Box<HttpMessage>,
    body: Option<HttpStreamSourceOwner>,
    read: Option<HttpStreamBodyRead>,
    /// The ingress completion of an exchange that took it.
    completion: Option<IngressCompletion>,
}

#[derive(Default)]
struct AppState {
    log: Vec<Ev>,
    plan: Plan,
    requests: HashMap<u64, Received>,
    /// The ingress completions of cancelled exchanges that took them.
    cancelled: HashMap<u64, IngressCompletion>,
    /// The ingress completions that a `KeepApp` keeps beyond their exchanges.
    kept: HashMap<u64, IngressCompletion>,
    /// The `maximum` of each `poll_body` call.
    maxima: Vec<u32>,
    /// The encoded size reported for each head event that records it, with its exchange's ID.
    sizes: Vec<(u64, HttpHeaderSize)>,
    /// Datagrams the exchanges received, with the exchange's ID.
    datagrams: Vec<(u64, Bytes)>,
    /// Datagram payloads waiting for their exchange to send them, by exchange ID.
    outgoing: HashMap<u64, VecDeque<Bytes>>,
    /// The most datagrams an exchange offers the sink in one poll; all it has if `None`.
    datagram_burst: Option<usize>,
    /// The bursts of single exchanges, by exchange ID, which take precedence over
    /// `datagram_burst`.
    datagram_bursts: HashMap<u64, usize>,
    /// The parts each datagram is pushed in; one if `None`.
    datagram_parts: Option<usize>,
    /// The exchanges polled for datagrams, in order.
    datagram_polls: Vec<u64>,
    /// The `max_size` of the sink of each datagram poll.
    datagram_max_sizes: Vec<usize>,
    /// The waker of each exchange whose last datagram poll did not have a datagram to send.
    datagram_wakers: HashMap<u64, Waker>,
    /// The failed pushes, with the exchange's ID.
    push_errors: Vec<(u64, DatagramPushError)>,
}

/// The scripted application. It creates its exchanges through the default `new_exchange_with`,
/// which takes the ingress completion.
#[derive(Clone, Default)]
struct TestApp(Rc<RefCell<AppState>>);

impl TestApp {
    fn exchange(
        &self,
        stream: HttpStreamId,
        completion: Option<IngressCompletion>,
    ) -> TestExchange {
        let plan = {
            let mut state = self.0.borrow_mut();
            state.log.push(Ev::New(stream.get()));
            state.plan.clone()
        };
        TestExchange {
            id: stream.get(),
            state: Rc::clone(&self.0),
            plan,
            completion,
            sent_informational: false,
            offset: 0,
            suspended: false,
            empty_events: 0,
            head_polled: false,
        }
    }
}

impl OwnedApplication for TestApp {
    type Exchange = TestExchange;

    fn new_exchange(&self, stream: HttpStreamId, ingress: IngressCompletion) -> TestExchange {
        self.exchange(stream, Some(ingress))
    }
}

/// The scripted application creating its exchanges without the ingress completion, as the
/// server's handler application does.
#[derive(Clone, Default)]
struct SkipApp(TestApp);

impl OwnedApplication for SkipApp {
    type Exchange = TestExchange;

    fn new_exchange(&self, stream: HttpStreamId, ingress: IngressCompletion) -> TestExchange {
        self.0.new_exchange(stream, ingress)
    }

    fn new_exchange_with(
        &self,
        stream: HttpStreamId,
        _ingress: impl FnOnce() -> IngressCompletion,
    ) -> TestExchange {
        self.0.exchange(stream, None)
    }
}

/// The scripted application keeping a handle to each ingress completion it takes beyond the
/// completion's exchange, as an accounting task would.
#[derive(Clone, Default)]
struct KeepApp(TestApp);

impl OwnedApplication for KeepApp {
    type Exchange = TestExchange;

    fn new_exchange(&self, stream: HttpStreamId, ingress: IngressCompletion) -> TestExchange {
        let app = &self.0;
        app.0
            .borrow_mut()
            .kept
            .insert(stream.get(), ingress.clone());
        app.new_exchange(stream, ingress)
    }
}

struct TestExchange {
    id: u64,
    state: Rc<RefCell<AppState>>,
    plan: Plan,
    completion: Option<IngressCompletion>,
    sent_informational: bool,
    offset: usize,
    suspended: bool,
    empty_events: usize,
    head_polled: bool,
}

impl TestExchange {
    fn fields(fields: &[(&str, &str)]) -> HttpHeaders {
        let mut headers = HttpHeaders::new();
        for (name, value) in fields {
            headers.add(*name, value);
        }
        headers
    }

    /// Returns the event of a response head, which records its encoded size if the plan says so.
    fn head_event(&self, message: HttpMessage, eom: bool) -> HttpHeaderEvent {
        let mut event = HttpHeaderEvent::new(message, eom).unwrap();
        if self.plan.record_sizes {
            let state = Rc::clone(&self.state);
            let id = self.id;
            event
                .set_egress_headers_callback(move |size| state.borrow_mut().sizes.push((id, size)));
        }
        event
    }
}

impl OwnedExchange for TestExchange {
    fn request(&mut self, head: Box<HttpMessage>, body: HttpStreamSourceOwner, eom: bool) {
        let mut state = self.state.borrow_mut();
        state.log.push(Ev::Request { id: self.id, eom });
        state.requests.insert(
            self.id,
            Received {
                head,
                body: Some(body),
                read: None,
                completion: self.completion.take(),
            },
        );
    }

    fn poll_headers(&mut self, cx: &mut Context<'_>) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        if let Some(gate) = &self.plan.head_gate {
            std::task::ready!(gate.poll(cx));
        }
        self.head_polled = true;
        if self.plan.fail {
            return Poll::Ready(Err(HttpError::with_message(
                HttpErrorCode::INTERNAL_ERROR,
                b"the handler failed",
            )));
        }
        if self.plan.informational && !self.sent_informational {
            self.sent_informational = true;
            let message = self.plan.interim.clone().unwrap_or_else(|| {
                let mut message = HttpMessage::new();
                message.set_status_code(103).unwrap();
                message.headers_mut().add("link", "</style.css>");
                message
            });
            return Poll::Ready(Ok(self.head_event(message, false)));
        }
        let message = self.plan.head.clone().unwrap_or_else(|| {
            let mut message = HttpMessage::new();
            message.set_status_code(self.plan.status).unwrap();
            for (name, value) in &self.plan.headers {
                message.headers_mut().add(*name, value);
            }
            message
        });
        let eom = self.plan.body.is_empty() && self.plan.trailers.is_none();
        Poll::Ready(Ok(self.head_event(message, eom)))
    }

    fn poll_body(
        &mut self,
        cx: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        if let Some(gate) = &self.plan.body_gate {
            std::task::ready!(gate.poll(cx));
        }
        self.state.borrow_mut().maxima.push(maximum);
        if let Some(code) = self.plan.body_failure {
            return Poll::Ready(Err(HttpError::with_message(code, b"the body failed")));
        }
        if let Some(gate) = &self.plan.suspend
            && !self.suspended
        {
            self.suspended = true;
            return Poll::Ready(Ok(HttpBodyEvent::suspend(gate.resume())));
        }
        if self.empty_events < self.plan.empty_events {
            self.empty_events += 1;
            return Poll::Ready(Ok(HttpBodyEvent::body(BufQueue::new(0), false)));
        }
        let left = self.plan.body.len() - self.offset;
        if left > 0 {
            let take = left.min(maximum as usize);
            let chunk = self.plan.body.slice(self.offset..self.offset + take);
            self.offset += take;
            let eom = self.offset == self.plan.body.len() && self.plan.trailers.is_none();
            let body = BufQueue::from_bytes(chunk, take).unwrap();
            return Poll::Ready(Ok(HttpBodyEvent::body(body, eom)));
        }
        let trailers = self.plan.trailers.as_ref().expect("the body ended");
        Poll::Ready(Ok(HttpBodyEvent::trailers(Self::fields(trailers))))
    }

    fn fixed_response_len(&self) -> Option<usize> {
        (self.plan.fixed && !self.head_polled).then_some(self.plan.body.len())
    }

    fn datagram_received(&mut self, payload: Bytes) {
        self.state.borrow_mut().datagrams.push((self.id, payload));
    }

    /// Pushes the exchange's waiting payloads, at most its burst of them, and returns `Ready` if
    /// any remain. A payload that finds the sink full stays for the next poll, which the session
    /// makes because the push found the sink full, so the poll returns `Pending` without
    /// registering its waker. A payload refused for another reason is dropped and counts toward
    /// the burst.
    fn poll_datagrams(
        &mut self,
        cx: &mut Context<'_>,
        sink: &mut dyn OwnedDatagramSink,
    ) -> Poll<()> {
        let mut guard = self.state.borrow_mut();
        let state = &mut *guard;
        state.datagram_polls.push(self.id);
        state.datagram_max_sizes.push(sink.max_size());
        let burst = state
            .datagram_bursts
            .get(&self.id)
            .copied()
            .or(state.datagram_burst)
            .unwrap_or(usize::MAX);
        let pieces = state.datagram_parts.unwrap_or(1);
        let mut offered = 0;
        loop {
            let Some(payload) = state.outgoing.get(&self.id).and_then(|queue| queue.front()) else {
                state.datagram_wakers.insert(self.id, cx.waker().clone());
                return Poll::Pending;
            };
            if offered == burst {
                return Poll::Ready(());
            }
            let step = payload.len().div_ceil(pieces).max(1);
            let parts: Vec<Bytes> = (0..pieces)
                .map(|piece| {
                    payload.slice(
                        (piece * step).min(payload.len())..((piece + 1) * step).min(payload.len()),
                    )
                })
                .collect();
            match sink.push_parts(&parts) {
                Ok(()) => {}
                Err(DatagramPushError::Full) => {
                    state.push_errors.push((self.id, DatagramPushError::Full));
                    return Poll::Pending;
                }
                Err(error) => state.push_errors.push((self.id, error)),
            }
            offered += 1;
            if let Some(queue) = state.outgoing.get_mut(&self.id) {
                queue.pop_front();
            }
        }
    }

    fn cancel(&mut self, error: &HttpError, peer_reset: bool) {
        let mut state = self.state.borrow_mut();
        state.log.push(Ev::Cancel {
            id: self.id,
            code: error.code(),
            peer: peer_reset,
        });
        if let Some(completion) = self.completion.take() {
            state.cancelled.insert(self.id, completion);
        }
    }

    fn response_complete(&mut self) {
        self.state
            .borrow_mut()
            .log
            .push(Ev::ResponseComplete(self.id));
    }

    fn complete(self) {
        self.state.borrow_mut().log.push(Ev::Complete(self.id));
    }
}

// ---------------------------------------------------------------------------------------------
// The scripted WebTransport application.

/// A session request as the WebTransport application saw it.
#[derive(Clone, Debug, PartialEq)]
struct WtRequest {
    session: u64,
    draft: WtDraft,
    path: Vec<u8>,
    offered: Vec<String>,
    protocol: Option<String>,
}

/// What the session handlers saw, in order.
#[derive(Clone, Debug, PartialEq)]
enum WtEv {
    Stream {
        session: u64,
        id: StreamId,
        ready: WtStreamReady,
    },
    Close {
        session: u64,
        code: u32,
        reason: Bytes,
    },
    Drain {
        session: u64,
    },
    Datagram {
        session: u64,
        payload: Bytes,
    },
    StreamsAvailable {
        session: u64,
        dir: Dir,
    },
}

#[derive(Default)]
struct WtState {
    requests: Vec<WtRequest>,
    /// The refusal `accept` answers with, if any.
    refusal: Option<WtRefusal>,
    /// Whether `accept` refuses a request without a negotiated protocol, with 400.
    require_protocol: bool,
    /// The session requests Roxygen refused itself, and why.
    refused: Vec<(u64, WtRefusalReason)>,
    events: Vec<WtEv>,
    /// Whether handlers leave the bytes of their streams unread.
    unread: bool,
    /// Whether handlers also read a stream's bytes at its `Opened` edge.
    eager: bool,
    /// Whether handlers close their session, with code 3, when a stream's reset reaches them.
    close_at_reset: bool,
    /// The bytes handlers read from each stream.
    received: HashMap<StreamId, Vec<u8>>,
    /// What `peer_finished` said at each stream's `Finished` edge.
    peer_finished: HashMap<StreamId, bool>,
    /// What handlers send on each stream: bytes, and whether the FIN follows them.
    outgoing: HashMap<StreamId, (Bytes, bool)>,
    /// How handlers push those bytes.
    push: WtPush,
    /// The allowance of each `poll_send`.
    allowances: Vec<(StreamId, usize)>,
    /// What handlers run at their next `poll_session`.
    actions: VecDeque<WtAction>,
    /// The `poll_session` calls of each session's handler.
    polls: HashMap<u64, usize>,
    /// The deadline every handler returns.
    deadline: Option<Instant>,
    /// The time each pull's sink reads, when recorded.
    pull_times: Option<Vec<Instant>>,
    /// Whether the stream's header was staged as each pull began, when recorded.
    header_staged: Option<Vec<bool>>,
}

type WtAction = Box<dyn FnOnce(&mut WtSessionRef<'_>)>;

/// How the test handlers push a stream's bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum WtPush {
    /// As much as the allowance takes.
    #[default]
    Split,
    /// Whole, as an object header and a shared payload, once the allowance takes them all.
    Fitting,
    /// Whole, as an object header and a shared payload, whatever the allowance says.
    Eager,
}

#[derive(Clone, Default)]
struct TestWt(Rc<RefCell<WtState>>);

impl TestWt {
    fn requests(&self) -> Vec<WtRequest> {
        self.0.borrow().requests.clone()
    }

    fn events(&self) -> Vec<WtEv> {
        self.0.borrow().events.clone()
    }

    /// Returns the readiness edges the handlers saw on stream `id`.
    fn edges(&self, id: StreamId) -> Vec<WtStreamReady> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                WtEv::Stream {
                    id: seen, ready, ..
                } if seen == id => Some(ready),
                _ => None,
            })
            .collect()
    }

    /// Makes the handler of stream `id` send `data`, then the FIN if `fin`.
    fn send(&self, id: StreamId, data: &'static [u8], fin: bool) {
        self.0
            .borrow_mut()
            .outgoing
            .insert(id, (Bytes::from_static(data), fin));
    }

    fn allowances(&self) -> Vec<(StreamId, usize)> {
        self.0.borrow().allowances.clone()
    }

    fn received(&self, id: StreamId) -> Vec<u8> {
        self.0
            .borrow()
            .received
            .get(&id)
            .cloned()
            .unwrap_or_default()
    }
}

impl WtApplication for TestWt {
    type Handler = TestHandler;

    fn accept(&mut self, request: &WtConnectRequest) -> Result<TestHandler, WtRefusal> {
        let mut state = self.0.borrow_mut();
        state.requests.push(WtRequest {
            session: request.session_id(),
            draft: request.draft(),
            path: request.head().request_url().unwrap().to_vec(),
            offered: request.offered_protocols().to_vec(),
            protocol: request.protocol().map(str::to_owned),
        });
        if let Some(refusal) = state.refusal {
            return Err(refusal);
        }
        if state.require_protocol && request.protocol().is_none() {
            return Err(WtRefusal::BAD_REQUEST);
        }
        Ok(TestHandler {
            session: request.session_id(),
            state: Rc::clone(&self.0),
        })
    }

    fn refused(&mut self, request: &WtConnectRequest, reason: WtRefusalReason) {
        self.0
            .borrow_mut()
            .refused
            .push((request.session_id(), reason));
    }
}

/// The handler of one session, which records what it saw.
struct TestHandler {
    session: u64,
    state: Rc<RefCell<WtState>>,
}

impl WtHandler for TestHandler {
    fn on_stream(&mut self, session: &mut WtSessionRef<'_>, id: WtStreamId, ready: WtStreamReady) {
        let mut state = self.state.borrow_mut();
        state.events.push(WtEv::Stream {
            session: self.session,
            id: id.stream(),
            ready,
        });
        if state.close_at_reset && matches!(ready, WtStreamReady::Reset { .. }) {
            session.close(3, "");
        }
        let reads = matches!(ready, WtStreamReady::Readable | WtStreamReady::Finished)
            || (state.eager && ready == WtStreamReady::Opened);
        if state.unread || !reads {
            return;
        }
        if let Some(mut stream) = session.stream(id) {
            if ready == WtStreamReady::Finished {
                state
                    .peer_finished
                    .insert(id.stream(), stream.peer_finished());
            }
            let bytes: Vec<u8> = stream
                .readable()
                .segments()
                .flat_map(|segment| segment.to_vec())
                .collect();
            stream.consume(bytes.len()).unwrap();
            state.received.entry(id.stream()).or_default().extend(bytes);
        }
    }

    fn poll_send(
        &mut self,
        _cx: &mut Context<'_>,
        id: WtStreamId,
        sink: &mut WtSink<'_>,
    ) -> Poll<()> {
        let mut state = self.state.borrow_mut();
        let allowance = sink.allowance();
        state.allowances.push((id.stream(), allowance));
        if let Some(times) = state.pull_times.as_mut() {
            times.push(sink.now());
        }
        if let Some(staged) = state.header_staged.as_mut() {
            staged.push(sink.header_staged());
        }
        let push = state.push;
        let Some((data, fin)) = state.outgoing.get_mut(&id.stream()) else {
            return Poll::Pending;
        };
        let mut progress = false;
        match push {
            WtPush::Split => {
                let take = data.len().min(allowance);
                if take > 0 {
                    sink.push(data.split_to(take)).unwrap();
                    progress = true;
                }
            }
            WtPush::Fitting | WtPush::Eager => {
                let tries = !data.is_empty() && (push == WtPush::Eager || data.len() <= allowance);
                if tries && sink.push_parts(data.slice(..1), data.slice(1..)).is_ok() {
                    *data = Bytes::new();
                    progress = true;
                }
            }
        }
        if data.is_empty() && *fin {
            sink.finish().unwrap();
            state.outgoing.remove(&id.stream());
            progress = true;
        }
        if progress {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    fn poll_session(&mut self, _cx: &mut Context<'_>, session: &mut WtSessionRef<'_>) -> Poll<()> {
        *self
            .state
            .borrow_mut()
            .polls
            .entry(self.session)
            .or_default() += 1;
        loop {
            let Some(action) = self.state.borrow_mut().actions.pop_front() else {
                break;
            };
            action(session);
        }
        Poll::Pending
    }

    fn deadline(&self) -> Option<Instant> {
        self.state.borrow().deadline
    }

    fn on_datagram(&mut self, payload: Bytes) {
        self.state.borrow_mut().events.push(WtEv::Datagram {
            session: self.session,
            payload,
        });
    }

    fn on_drain(&mut self, _session: &mut WtSessionRef<'_>) {
        self.state.borrow_mut().events.push(WtEv::Drain {
            session: self.session,
        });
    }

    fn on_streams_available(&mut self, dir: Dir) {
        self.state.borrow_mut().events.push(WtEv::StreamsAvailable {
            session: self.session,
            dir,
        });
    }

    fn on_close(&mut self, code: u32, reason: Bytes) {
        self.state.borrow_mut().events.push(WtEv::Close {
            session: self.session,
            code,
            reason,
        });
    }
}

// ---------------------------------------------------------------------------------------------
// The test client.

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

/// Returns the Roxygen stream ID of a request stream.
fn http_id(id: StreamId) -> u64 {
    id.into_inner() + 1
}

fn field_section(fields: &[(&str, &str)]) -> Vec<u8> {
    let mut block = BytesMut::new();
    roxygen_qpack::Encoder::new().encode_field_section(
        fields
            .iter()
            .map(|(name, value)| FieldLine::new(name.as_bytes(), value.as_bytes())),
        &mut block,
    );
    block.to_vec()
}

fn headers_frame(fields: &[(&str, &str)]) -> Vec<u8> {
    frame(FrameType::HEADERS, &field_section(fields))
}

fn data_frame(payload: &[u8]) -> Vec<u8> {
    frame(FrameType::DATA, payload)
}

fn frame(frame_type: FrameType, payload: &[u8]) -> Vec<u8> {
    let mut out = BytesMut::new();
    encode_frame_header(&mut out, frame_type, payload.len() as u64).unwrap();
    out.extend_from_slice(payload);
    out.to_vec()
}

const GET: &[(&str, &str)] = &[
    (":method", "GET"),
    (":scheme", "https"),
    (":authority", "example.com"),
    (":path", "/index.html"),
];

const POST: &[(&str, &str)] = &[
    (":method", "POST"),
    (":scheme", "https"),
    (":authority", "example.com"),
    (":path", "/upload"),
];

fn control_stream(settings: &Settings) -> Vec<u8> {
    let mut out = BytesMut::new();
    UniStreamHeader::Control.encode(&mut out).unwrap();
    Frame::Settings(settings.clone()).encode(&mut out).unwrap();
    out.to_vec()
}

/// A part of a response as the client decodes it.
#[derive(Clone, Debug, PartialEq)]
enum Part {
    Headers(Vec<(String, String)>),
    Data(Vec<u8>),
}

fn parse_request_stream(bytes: &[u8]) -> Vec<Part> {
    let mut decoder = FrameDecoder::new(StreamKind::Request, Role::Client, FrameLimits::default());
    let mut input = Bytes::copy_from_slice(bytes);
    let mut parts = Vec::new();
    while let Some(frame) = decoder.decode(&mut input).unwrap() {
        match frame {
            Frame::Data(data) => parts.push(Part::Data(data.to_vec())),
            Frame::Headers(block) => {
                let mut fields = Vec::new();
                roxygen_qpack::Decoder::new()
                    .decode_field_section(&block, |line| {
                        fields.push((
                            String::from_utf8(line.name.to_vec()).unwrap(),
                            String::from_utf8(line.value.to_vec()).unwrap(),
                        ));
                    })
                    .unwrap();
                parts.push(Part::Headers(fields));
            }
            other => panic!("unexpected frame {other:?}"),
        }
    }
    assert!(input.is_empty());
    parts
}

fn body_of(parts: &[Part]) -> Vec<u8> {
    parts
        .iter()
        .filter_map(|part| match part {
            Part::Data(data) => Some(data.as_slice()),
            Part::Headers(_) => None,
        })
        .flatten()
        .copied()
        .collect()
}

fn field<'a>(fields: &'a [(String, String)], name: &str) -> Option<&'a str> {
    fields
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, value)| value.as_str())
}

// ---------------------------------------------------------------------------------------------
// The harness: one session on a fake connection.

struct Harness<A: OwnedApplication = TestApp> {
    conn: FakeConn,
    session: H3Session<A, TestWt>,
    /// The state of the scripted application, which `session` hosts directly or wrapped.
    app: TestApp,
    wt: TestWt,
    options: ConnOptions,
    /// Wakes of the waker `poll_session` is given.
    session_waker: Arc<CountWake>,
}

#[derive(Default)]
struct CountWake(AtomicUsize);

impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Harness {
    fn new() -> Self {
        Self::with(H3ApplicationBuilder::new())
    }

    fn with(builder: H3ApplicationBuilder) -> Self {
        Self::with_plan(builder, Plan::default())
    }

    fn with_plan(builder: H3ApplicationBuilder, plan: Plan) -> Self {
        Self::hosting(builder, plan, |app| app)
    }

    /// Builds a harness whose peer has opened its control stream with SETTINGS.
    fn ready() -> Self {
        Self::ready_with(H3ApplicationBuilder::new(), Plan::default())
    }

    fn ready_with(builder: H3ApplicationBuilder, plan: Plan) -> Self {
        let mut harness = Self::with_plan(builder, plan);
        harness.make_ready();
        harness
    }
}

impl Harness<SkipApp> {
    /// Builds a ready harness whose application skips the ingress completion.
    fn skipping(plan: Plan) -> Self {
        let mut harness = Self::hosting(H3ApplicationBuilder::new(), plan, SkipApp);
        harness.make_ready();
        harness
    }
}

impl<A: OwnedApplication> Harness<A> {
    /// Builds a harness whose session hosts `wrap` of the scripted application.
    fn hosting(builder: H3ApplicationBuilder, plan: Plan, wrap: impl FnOnce(TestApp) -> A) -> Self
    where
        A: Clone,
    {
        let app = TestApp::default();
        app.0.borrow_mut().plan = plan;
        let wt = TestWt::default();
        let (made, made_wt) = (wrap(app.clone()), wt.clone());
        let mut application = builder
            .build_webtransport(Host::tokio(), move |_| Ok((made.clone(), made_wt.clone())))
            .unwrap();
        let info = ConnInfo {
            remote: "[::1]:4433".parse().unwrap(),
            local_ip: None,
            version: Version::V1,
            initial_ttl: None,
            tls_id: TlsConnId(0),
        };
        let mut options = ConnOptions::default();
        let session = application.accept(&info, &mut options).unwrap();
        Self {
            conn: FakeConn::new(),
            session,
            app,
            wt,
            options,
            session_waker: Arc::default(),
        }
    }

    /// Opens the peer's control stream with SETTINGS.
    fn make_ready(&mut self) {
        self.event(ConnEvent::Connected);
        self.receive(client_uni(0), &control_stream(&Settings::new()), false);
    }

    /// Opens the peer's control stream with SETTINGS that offer HTTP Datagrams if `datagrams`.
    fn peer_settings(&mut self, datagrams: bool) {
        let mut settings = Settings::new();
        if datagrams {
            settings.set(SettingId::H3_DATAGRAM, 1).unwrap();
        }
        self.receive(client_uni(0), &control_stream(&settings), false);
    }

    /// Delivers one received datagram to the session.
    fn datagram(&mut self, datagram: &[u8]) {
        self.conn
            .datagrams
            .push_back(Bytes::copy_from_slice(datagram));
        self.event(ConnEvent::DatagramsReadable);
    }

    /// Returns the datagrams the exchanges received, with each exchange's ID.
    fn received_datagrams(&self) -> Vec<(u64, Bytes)> {
        self.app.0.borrow().datagrams.clone()
    }

    /// Gives the exchange of `id` `payloads` to send and wakes its datagram poll if it waits.
    fn send_datagrams(&mut self, id: StreamId, payloads: &[&'static [u8]]) {
        let waker = {
            let mut state = self.app.0.borrow_mut();
            state
                .outgoing
                .entry(http_id(id))
                .or_default()
                .extend(payloads.iter().copied().map(Bytes::from_static));
            state.datagram_wakers.remove(&http_id(id))
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Calls `poll_datagrams` once with `sink`.
    fn pull_datagrams(&mut self, sink: &mut FakeDatagramSink) -> Poll<()> {
        let mut cx = Context::from_waker(Waker::noop());
        let poll = self.session.core.poll_datagrams(&mut cx, sink);
        self.session.core.check_exchanges();
        poll
    }

    /// Returns the exchanges polled for datagrams, in order, since the last call.
    fn datagram_polls(&self) -> Vec<u64> {
        mem::take(&mut self.app.0.borrow_mut().datagram_polls)
    }

    /// Counts the wakes of the connection's datagram waker.
    fn datagram_wakes(&self) -> usize {
        self.conn.datagram_wakes.load(Ordering::SeqCst)
    }

    /// Delivers data edges as `edges` says from now on, and opens the peer's control stream with
    /// SETTINGS.
    fn ready_in(mut self, edges: DataEdges) -> Self {
        self.conn.data_edges = edges;
        self.make_ready();
        self
    }

    fn event(&mut self, event: ConnEvent) {
        self.session.core.on_event(&mut self.conn, event);
        self.session.core.check_exchanges();
    }

    /// Delivers a datagram the peer sent.
    fn receive_datagram(&mut self, datagram: Bytes) {
        self.conn.datagrams.push_back(datagram);
        self.event(ConnEvent::DatagramsReadable);
    }

    fn ready_edge(&mut self, id: StreamId, ready: StreamReady) {
        self.session.core.on_stream(&mut self.conn, id, ready);
        self.session.core.check_exchanges();
    }

    /// Delivers peer bytes on `id`, opening it first if new, and the FIN if `fin`. As in the
    /// transport, the stream reports a FIN that came with the bytes before any of their edges.
    /// The arrival's Opened, Readable and Finished edges go in that order, or only the first of
    /// them when the edges are coalesced.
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
        let mut cx = Context::from_waker(&waker);
        let _ = self.session.core.poll_session(&mut cx, &mut self.conn);
        self.session.core.check_exchanges();
    }

    /// Runs `f` with a session's view at the handler's next `poll_session`, which this calls,
    /// and returns what it returned.
    fn wt_run<R: 'static>(&mut self, f: impl FnOnce(&mut WtSessionRef<'_>) -> R + 'static) -> R {
        let result = Rc::new(RefCell::new(None));
        let slot = Rc::clone(&result);
        self.wt
            .0
            .borrow_mut()
            .actions
            .push_back(Box::new(move |session| {
                *slot.borrow_mut() = Some(f(session));
            }));
        self.poll_session();
        result
            .borrow_mut()
            .take()
            .expect("a handler ran the action")
    }

    /// Counts the wakes of the waker `poll_session` was given.
    fn waker_wakes(&self) -> usize {
        self.session_waker.0.load(Ordering::SeqCst)
    }

    /// Counts the session wakes by either path.
    fn wakes(&self) -> usize {
        self.conn.session_wakes() + self.waker_wakes()
    }

    /// Calls `poll_send` once on `id` with `allowance`, and records what it pushed as sent.
    fn pull(&mut self, id: StreamId, allowance: usize) -> (Poll<()>, FakeSink) {
        let waker = self.conn.stream_waker_for(id);
        let mut cx = Context::from_waker(&waker);
        let mut sink = FakeSink::new(allowance);
        sink.entries = Some(Vec::new());
        let poll = self.session.core.poll_send(&mut cx, id, &mut sink);
        self.session.core.check_exchanges();
        if let Some(stream) = self.conn.streams.get_mut(&id) {
            let mut end = stream.sent.len() as u64;
            for &len in sink.entries.iter().flatten() {
                end += len as u64;
                stream.entry_ends.push(end);
            }
            stream.sent.extend_from_slice(&sink.pushed);
            stream.finished |= sink.finished;
        }
        (poll, sink)
    }

    /// Calls `poll_send` until it returns `Pending`, and returns the number of `Ready` calls.
    fn pull_all(&mut self, id: StreamId, allowance: usize) -> usize {
        let mut ready = 0;
        while self.pull(id, allowance).0.is_ready() {
            ready += 1;
            assert!(ready < 10_000, "poll_send never returned Pending");
        }
        ready
    }

    fn response(&mut self, id: StreamId) -> Vec<Part> {
        parse_request_stream(&self.conn.get(id).sent)
    }

    fn log(&self) -> Vec<Ev> {
        self.app.0.borrow().log.clone()
    }

    /// Parses the server's control stream into its header and frames.
    fn control(&mut self) -> (UniStreamHeader, Vec<Frame>) {
        let sent = Bytes::copy_from_slice(&self.conn.get(server_uni(0)).sent);
        let mut input = sent;
        let header = UniStreamHeaderDecoder::new(Role::Client)
            .decode(&mut input)
            .unwrap()
            .expect("the stream header is complete");
        let mut decoder =
            FrameDecoder::new(StreamKind::Control, Role::Client, FrameLimits::default());
        let mut frames = Vec::new();
        while let Some(frame) = decoder.decode(&mut input).unwrap() {
            frames.push(frame);
        }
        (header, frames)
    }

    fn closed(&self) -> Option<u64> {
        self.conn.closed
    }

    /// Polls the application's request body once for at most `maximum` bytes.
    fn read_body(&mut self, id: StreamId, maximum: u32) -> Poll<Result<HttpBodyEvent, HttpError>> {
        let mut state = self.app.0.borrow_mut();
        let received = state
            .requests
            .get_mut(&http_id(id))
            .expect("the request was delivered");
        let mut read = match received.read.take() {
            Some(read) => read,
            None => received
                .body
                .as_ref()
                .and_then(HttpStreamSourceOwner::source)
                .expect("the body has a source")
                .read_body_event_unboxed(maximum, CancellationToken::never()),
        };
        let mut cx = Context::from_waker(Waker::noop());
        let poll = Pin::new(&mut read).poll(&mut cx);
        if poll.is_pending() {
            received.read = Some(read);
        }
        poll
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
// Connection streams.

#[test]
fn settings_exchange() {
    let mut h = Harness::with(H3ApplicationBuilder::new().max_field_section_size(16 << 10));
    let transport = h
        .options
        .transport
        .clone()
        .expect("accept sets the transport");
    assert!(transport.max_streams_bidi() >= 100);
    assert!(transport.max_streams_uni() >= 3);
    assert_eq!(transport.max_stream_data_bidi_remote(), 64 << 10);

    h.event(ConnEvent::Connected);
    let (header, frames) = h.control();
    assert_eq!(header, UniStreamHeader::Control);
    let Some(Frame::Settings(settings)) = frames.first() else {
        panic!("the control stream starts with SETTINGS: {frames:?}");
    };
    assert_eq!(
        settings.get(SettingId::QPACK_MAX_TABLE_CAPACITY),
        Some(4096)
    );
    assert_eq!(settings.get(SettingId::QPACK_BLOCKED_STREAMS), Some(0));
    assert_eq!(
        settings.get(SettingId::MAX_FIELD_SECTION_SIZE),
        Some(16 << 10)
    );
    assert_eq!(settings.iter().filter(|(id, _)| id.is_grease()).count(), 1);
    assert_eq!(settings.len(), 4);
    let order = h.conn.get(server_uni(0)).order.unwrap();
    assert_eq!((order.class, order.urgency), (0, 0));

    // The peer's control stream and QPACK streams are accepted, and capacity 0 is valid.
    let mut peer = Settings::new();
    peer.set(SettingId::MAX_FIELD_SECTION_SIZE, 1000).unwrap();
    h.receive(client_uni(0), &control_stream(&peer), false);
    h.receive(
        client_uni(1),
        &[StreamType::QPACK_ENCODER.as_u64() as u8, 0x20],
        false,
    );
    h.receive(
        client_uni(2),
        &[StreamType::QPACK_DECODER.as_u64() as u8],
        false,
    );
    assert_eq!(h.closed(), None);
    for index in 0..3 {
        assert!(h.conn.get(client_uni(index)).readable.is_empty());
    }
    // MAX_PUSH_ID is accepted and ignored.
    let mut max_push = BytesMut::new();
    Frame::MaxPushId(10).encode(&mut max_push).unwrap();
    h.receive(client_uni(0), &max_push, false);
    assert_eq!(h.closed(), None);
}

/// Returns the bytes of the server's control stream and its SETTINGS, for a session built with
/// `builder`.
fn sent_settings(builder: H3ApplicationBuilder) -> (Vec<u8>, Settings) {
    let mut h = Harness::with(builder);
    h.event(ConnEvent::Connected);
    let (_, frames) = h.control();
    let Some(Frame::Settings(settings)) = frames.first() else {
        panic!("the control stream starts with SETTINGS: {frames:?}");
    };
    (h.conn.get(server_uni(0)).sent.clone(), settings.clone())
}

#[test]
fn settings_advertise_a_4096_byte_table_and_no_blocked_streams() {
    for (builder, capacity) in [
        (H3ApplicationBuilder::new(), 4096),
        (
            H3ApplicationBuilder::new().qpack_max_table_capacity(65_536),
            65_536,
        ),
    ] {
        let (_, settings) = sent_settings(builder);
        assert_eq!(
            settings.get(SettingId::QPACK_MAX_TABLE_CAPACITY),
            Some(capacity)
        );
        assert_eq!(settings.get(SettingId::QPACK_BLOCKED_STREAMS), Some(0));
    }

    // At 0, the control stream is the one sent before the table: the two QPACK settings at 0,
    // the field section size and one reserved setting.
    let (sent, settings) = sent_settings(H3ApplicationBuilder::new().qpack_max_table_capacity(0));
    let (grease, value) = settings
        .iter()
        .find(|(id, _)| id.is_grease())
        .expect("a reserved setting");
    let mut expected_settings = Settings::new();
    for (id, value) in [
        (SettingId::QPACK_MAX_TABLE_CAPACITY, 0),
        (SettingId::QPACK_BLOCKED_STREAMS, 0),
        (SettingId::MAX_FIELD_SECTION_SIZE, 64 << 10),
        (grease, value),
    ] {
        expected_settings.set(id, value).unwrap();
    }
    assert_eq!(sent, control_stream(&expected_settings));

    let built = |bytes| {
        H3ApplicationBuilder::new()
            .qpack_max_table_capacity(bytes)
            .build(Host::tokio(), |_| Ok(TestApp::default()))
            .err()
    };
    assert_eq!(built(65_536), None);
    assert_eq!(
        built(65_537),
        Some(crate::H3ConfigError::OutOfRange {
            field: "qpack_max_table_capacity"
        })
    );
}

#[test]
fn enable_connect_protocol_is_advertised_only_with_extended_connect() {
    for builder in [
        H3ApplicationBuilder::new(),
        H3ApplicationBuilder::new().enable_extended_connect(false),
        H3ApplicationBuilder::new().allow_connect_with_scheme_and_path(true),
    ] {
        let (_, settings) = sent_settings(builder);
        assert_eq!(settings.get(SettingId::ENABLE_CONNECT_PROTOCOL), None);
        assert_eq!(settings.len(), 4);
    }
    let (_, settings) = sent_settings(H3ApplicationBuilder::new().enable_extended_connect(true));
    assert_eq!(settings.get(SettingId::ENABLE_CONNECT_PROTOCOL), Some(1));
    assert_eq!(settings.len(), 5);
}

#[test]
fn a_peer_enable_connect_protocol_above_one_is_a_settings_error() {
    // SETTINGS_ENABLE_CONNECT_PROTOCOL is 0 or 1 (RFC 9220), whether or not the server offers
    // Extended CONNECT.
    in_each_edge_mode(|edges| {
        for extended in [false, true] {
            for (value, closed) in [
                (0, None),
                (1, None),
                (2, Some(H3ErrorCode::SETTINGS_ERROR.as_u64())),
            ] {
                let builder = H3ApplicationBuilder::new().enable_extended_connect(extended);
                let mut h = Harness::with(builder);
                h.conn.data_edges = edges;
                h.event(ConnEvent::Connected);
                let mut peer = Settings::new();
                peer.set(SettingId::ENABLE_CONNECT_PROTOCOL, value).unwrap();
                h.receive(client_uni(0), &control_stream(&peer), false);
                assert_eq!(h.closed(), closed, "{value}, extended CONNECT {extended}");
            }
        }
    });
}

#[test]
fn critical_stream_errors() {
    fn encoded(frame: Frame) -> Vec<u8> {
        let mut out = BytesMut::new();
        frame.encode(&mut out).unwrap();
        out.to_vec()
    }
    let settings = control_stream(&Settings::new());
    let encoder = [StreamType::QPACK_ENCODER.as_u64() as u8];
    let decoder = [StreamType::QPACK_DECODER.as_u64() as u8];
    let control_then = {
        let settings = settings.clone();
        move |frame: Frame| {
            let mut bytes = settings.clone();
            bytes.extend_from_slice(&encoded(frame));
            bytes
        }
    };
    type Step = Box<dyn Fn(&mut Harness)>;
    let cases: Vec<(&str, Step, u64)> = vec![
        (
            "control stream FIN",
            Box::new({
                let settings = settings.clone();
                move |h| h.receive(client_uni(0), &settings, true)
            }),
            H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64(),
        ),
        (
            "control stream reset",
            Box::new({
                let settings = settings.clone();
                move |h| {
                    h.receive(client_uni(0), &settings, false);
                    h.ready_edge(
                        client_uni(0),
                        StreamReady::Reset {
                            code: app(H3ErrorCode::NO_ERROR.as_u64()),
                            final_size: settings.len() as u64,
                        },
                    );
                }
            }),
            H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64(),
        ),
        (
            "encoder stream FIN",
            Box::new(move |h| h.receive(client_uni(1), &encoder, true)),
            H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64(),
        ),
        (
            "decoder stream reset",
            Box::new(move |h| {
                h.receive(client_uni(1), &decoder, false);
                h.ready_edge(
                    client_uni(1),
                    StreamReady::Reset {
                        code: app(0),
                        final_size: 1,
                    },
                );
            }),
            H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64(),
        ),
        (
            "STOP_SENDING on our control stream",
            Box::new(|h| {
                h.ready_edge(
                    server_uni(0),
                    StreamReady::Stopped {
                        code: app(H3ErrorCode::NO_ERROR.as_u64()),
                    },
                )
            }),
            H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64(),
        ),
        (
            "second control stream",
            Box::new({
                let settings = settings.clone();
                move |h| {
                    h.receive(client_uni(0), &settings, false);
                    h.receive(client_uni(1), &settings, false);
                }
            }),
            H3ErrorCode::STREAM_CREATION_ERROR.as_u64(),
        ),
        (
            "second encoder stream",
            Box::new(move |h| {
                h.receive(client_uni(1), &encoder, false);
                h.receive(client_uni(2), &encoder, false);
            }),
            H3ErrorCode::STREAM_CREATION_ERROR.as_u64(),
        ),
        (
            "second decoder stream",
            Box::new(move |h| {
                h.receive(client_uni(1), &decoder, false);
                h.receive(client_uni(2), &decoder, false);
            }),
            H3ErrorCode::STREAM_CREATION_ERROR.as_u64(),
        ),
        (
            "client push stream",
            Box::new(|h| h.receive(client_uni(1), &[StreamType::PUSH.as_u64() as u8, 0], false)),
            H3ErrorCode::STREAM_CREATION_ERROR.as_u64(),
        ),
        (
            "control stream without SETTINGS first",
            Box::new(|h| {
                let mut bytes = vec![StreamType::CONTROL.as_u64() as u8];
                bytes.extend_from_slice(&encoded(Frame::MaxPushId(1)));
                h.receive(client_uni(0), &bytes, false);
            }),
            H3ErrorCode::MISSING_SETTINGS.as_u64(),
        ),
        (
            "second SETTINGS",
            Box::new({
                let control_then = control_then.clone();
                move |h| {
                    h.receive(
                        client_uni(0),
                        &control_then(Frame::Settings(Settings::new())),
                        false,
                    )
                }
            }),
            H3ErrorCode::FRAME_UNEXPECTED.as_u64(),
        ),
        (
            "DATA on the control stream",
            Box::new({
                let control_then = control_then.clone();
                move |h| {
                    h.receive(
                        client_uni(0),
                        &control_then(Frame::Data(Bytes::from_static(b"x"))),
                        false,
                    )
                }
            }),
            H3ErrorCode::FRAME_UNEXPECTED.as_u64(),
        ),
        (
            "GOAWAY declaring a 2^30-byte payload",
            Box::new({
                let settings = settings.clone();
                move |h| {
                    let mut bytes = settings.clone();
                    bytes.extend_from_slice(&[0x07, 0xc0, 0, 0, 0, 0x40, 0, 0, 0]);
                    h.receive(client_uni(0), &bytes, false)
                }
            }),
            H3ErrorCode::EXCESSIVE_LOAD.as_u64(),
        ),
        (
            "CANCEL_PUSH for a push never promised",
            Box::new({
                let control_then = control_then.clone();
                move |h| h.receive(client_uni(0), &control_then(Frame::CancelPush(0)), false)
            }),
            H3ErrorCode::ID_ERROR.as_u64(),
        ),
        (
            "encoder stream insert",
            Box::new(move |h| h.receive(client_uni(1), &[encoder[0], 0xc0 | 17], false)),
            roxygen_qpack::QPACK_ENCODER_STREAM_ERROR,
        ),
        (
            "encoder stream capacity above the maximum",
            Box::new(move |h| h.receive(client_uni(1), &[encoder[0], 0x3f, 0xe2, 0x1f], false)),
            roxygen_qpack::QPACK_ENCODER_STREAM_ERROR,
        ),
        (
            "decoder stream insert count increment",
            Box::new(move |h| h.receive(client_uni(1), &[decoder[0], 0x00], false)),
            roxygen_qpack::QPACK_DECODER_STREAM_ERROR,
        ),
    ];
    in_each_edge_mode(|edges| {
        let wrong: Vec<_> = cases
            .iter()
            .filter_map(|(name, step, code)| {
                let mut h = Harness::new();
                h.conn.data_edges = edges;
                h.event(ConnEvent::Connected);
                step(&mut h);
                (h.closed() != Some(*code)).then(|| (*name, h.closed()))
            })
            .collect();
        assert!(wrong.is_empty(), "closed otherwise: {wrong:?}");
    });
}

#[test]
fn settings_precede_a_goaway_queued_before_the_control_stream_opened() {
    let plan = Plan {
        head_gate: Some(Gate::default()),
        ..Plan::default()
    };
    let mut h = Harness::with_plan(H3ApplicationBuilder::new(), plan);
    h.conn.uni_limit = 0;
    h.event(ConnEvent::Connected);
    assert!(
        h.conn.streams.is_empty(),
        "no unidirectional stream credit yet"
    );
    h.receive(client_bidi(0), &headers_frame(GET), true);
    h.session.core.on_quiesce(&mut h.conn);
    // A transport that has shut down cannot open a stream, so the control stream opens first.
    assert!(
        !h.conn.shutdown,
        "shutdown waits for the control stream to open"
    );

    h.conn.uni_limit = 3;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Uni });
    let (header, frames) = h.control();
    assert_eq!(header, UniStreamHeader::Control);
    assert!(
        matches!(frames.as_slice(), [Frame::Settings(_), Frame::Goaway(4)]),
        "{frames:?}"
    );
    assert!(h.conn.shutdown, "the transport shuts down after the GOAWAY");
}

#[test]
fn a_quiesce_waiting_for_the_control_stream_closes_only_after_its_goaway_can_leave() {
    let mut h = Harness::new();
    h.conn.uni_limit = 0;
    h.event(ConnEvent::Connected);
    h.session.core.on_quiesce(&mut h.conn);
    assert_eq!(
        h.session.deadline(),
        None,
        "no close is due while the GOAWAY cannot be sent"
    );
    h.conn.now += Duration::from_secs(60);
    h.poll_session();
    assert_eq!(
        h.closed(),
        None,
        "the connection waits for its control stream"
    );

    h.conn.uni_limit = 3;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Uni });
    let (_, frames) = h.control();
    assert!(
        matches!(frames.as_slice(), [Frame::Settings(_), Frame::Goaway(0)]),
        "{frames:?}"
    );
    assert_eq!(h.closed(), None, "the GOAWAY is staged, not sent");
    let deadline = h
        .session
        .deadline()
        .expect("the close waits for the GOAWAY");
    h.poll_session();
    assert_eq!(h.closed(), None, "before the deadline");
    h.conn.now = deadline;
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
}

#[test]
fn handshake_completes_with_the_peer_settings() {
    let mut h = Harness::new();
    h.event(ConnEvent::Connected);
    assert!(
        !h.session.handshake_complete(),
        "no peer control stream yet"
    );
    let control = control_stream(&Settings::new());
    h.receive(client_uni(0), &control[..1], false);
    assert!(
        !h.session.handshake_complete(),
        "the control stream has no SETTINGS yet"
    );
    h.receive(client_uni(0), &control[1..], false);
    assert!(
        h.session.handshake_complete(),
        "the peer's SETTINGS arrived"
    );
}

#[test]
fn qpack_stream_fin_inside_an_instruction_closes_a_critical_stream() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::new().ready_in(edges);
        // Set Dynamic Table Capacity with a continued integer, cut off by the FIN.
        h.receive(
            client_uni(1),
            &[StreamType::QPACK_ENCODER.as_u64() as u8, 0x3f],
            true,
        );
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64())
        );
    });
}

/// A FIN that comes with the peer's later control-stream bytes closes the connection once those
/// bytes are read, whether it has a Finished edge of its own or comes with their Readable edge.
#[test]
fn a_later_control_stream_fin_closes_in_either_edge_mode() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::new();
        h.conn.data_edges = edges;
        h.event(ConnEvent::Connected);
        h.receive(client_uni(0), &control_stream(&Settings::new()), false);
        assert_eq!(h.closed(), None);

        let mut more = BytesMut::new();
        Frame::MaxPushId(1).encode(&mut more).unwrap();
        h.receive(client_uni(0), &more, true);
        assert!(
            h.conn.get(client_uni(0)).readable.is_empty(),
            "the frame before the FIN is read"
        );
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64())
        );
    });
}

#[test]
fn closed_edge_on_a_critical_stream_closes_the_connection() {
    let mut h = Harness::ready();
    h.receive(
        client_uni(1),
        &[StreamType::QPACK_DECODER.as_u64() as u8],
        false,
    );
    h.ready_edge(client_uni(1), StreamReady::Closed);
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64())
    );
}

#[test]
fn a_credit_edge_is_inert_on_every_kind_of_stream() {
    let mut h = Harness::ready();
    h.receive(
        client_uni(1),
        &[StreamType::QPACK_DECODER.as_u64() as u8],
        false,
    );
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), false);
    let log = [Ev::New(1), Ev::Request { id: 1, eom: false }];
    assert_eq!(h.log(), log);
    // A request stream in the middle of its exchange, the peer's control and QPACK decoder
    // streams, and the server's own control stream.
    for stream in [id, client_uni(0), client_uni(1), server_uni(0)] {
        h.ready_edge(stream, StreamReady::CreditRaised);
        assert_eq!(h.log(), log, "{stream}");
        assert_eq!(h.closed(), None, "{stream}");
    }
    h.receive(id, &[], true);
    let Poll::Ready(Ok(event)) = h.read_body(id, 100) else {
        panic!("the FIN ends the request body");
    };
    assert!(event.eom());
    h.pull_all(id, 1 << 20);
    assert_eq!(body_of(&h.response(id)), b"hello");
    assert!(h.conn.get(id).finished);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
}

/// A peer stream of an unknown type whose bytes and FIN arrive together, which coalesced edges
/// report in one edge, is drained and forgotten, and its Closed edge leaves it forgotten. The
/// transport refuses its STOP_SENDING, as the FIN has arrived.
#[test]
fn an_unknown_stream_with_its_fin_is_drained_and_forgotten_at_one_edge() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::new().ready_in(edges);
        let tracked = h.session.core.peer_uni_streams();
        assert_eq!(tracked, 1, "the peer's control stream");

        let id = client_uni(1);
        let mut bytes = BytesMut::new();
        UniStreamHeader::Unknown(StreamType::new(0x55).unwrap())
            .encode(&mut bytes)
            .unwrap();
        bytes.extend_from_slice(b"ignored");
        h.receive(id, &bytes, true);
        assert_eq!(h.conn.get(id).stop_sending, None);
        assert!(h.conn.get(id).readable.is_empty());
        assert_eq!(
            h.session.core.peer_uni_streams(),
            tracked,
            "the stream is forgotten"
        );

        h.ready_edge(id, StreamReady::Closed);
        assert_eq!(h.session.core.peer_uni_streams(), tracked);
        assert_eq!(h.closed(), None);
    });
}

/// A peer unidirectional stream that the transport does not return has no FIN to read, so only
/// its Finished edge ends it.
#[test]
fn a_uni_stream_the_transport_does_not_return_ends_only_at_its_finished_edge() {
    let mut h = Harness::ready();
    let tracked = h.session.core.peer_uni_streams();
    let id = client_uni(1);
    h.ready_edge(id, StreamReady::Opened);
    h.ready_edge(id, StreamReady::Readable);
    assert_eq!(
        h.session.core.peer_uni_streams(),
        tracked + 1,
        "the data edges do not end it"
    );
    h.ready_edge(id, StreamReady::Finished);
    assert_eq!(
        h.session.core.peer_uni_streams(),
        tracked,
        "it is forgotten"
    );
    assert_eq!(h.closed(), None);
}

#[test]
fn control_stream_bytes_go_out_across_partial_sends_and_pulls() {
    let mut h = Harness::new();
    h.conn.uni_send_window = 4;
    h.event(ConnEvent::Connected);
    let control = server_uni(0);
    assert_eq!(
        h.conn.get(control).sent.len(),
        4,
        "the stream took its window"
    );
    h.ready_edge(control, StreamReady::Writable);
    assert_eq!(h.conn.get(control).sent.len(), 8);
    assert!(
        h.pull(control, 1 << 20).0.is_ready(),
        "the pull path drains the rest"
    );
    let (header, frames) = h.control();
    assert_eq!(header, UniStreamHeader::Control);
    assert!(
        matches!(frames.as_slice(), [Frame::Settings(_)]),
        "{frames:?}"
    );
    assert!(h.pull(control, 1 << 20).0.is_pending(), "nothing is left");
}

/// The session turns on its connection's coalescing of data edges at its first callback, whichever
/// callback that is, and only then.
#[test]
fn the_session_asks_for_coalesced_data_edges_at_its_first_callback() {
    let first_callbacks: [(&str, fn(&mut Harness)); 4] = [
        ("on_event", |h| h.event(ConnEvent::Connected)),
        ("on_stream", |h| {
            h.receive(client_uni(0), &control_stream(&Settings::new()), false)
        }),
        ("poll_session", |h| h.poll_session()),
        ("on_quiesce", |h| h.session.core.on_quiesce(&mut h.conn)),
    ];
    for (name, first) in first_callbacks {
        let mut h = Harness::new();
        assert_eq!(h.conn.coalesce_requests, 0, "{name}: before any callback");
        first(&mut h);
        assert_eq!(h.conn.coalesce_requests, 1, "{name}");
        h.event(ConnEvent::Connected);
        h.poll_session();
        assert_eq!(h.conn.coalesce_requests, 1, "{name}: later callbacks");
    }

    // A GET with its FIN, then a POST over two packets.
    let mut h = Harness::ready();
    let get = client_bidi(0);
    h.receive(get, &headers_frame(GET), true);
    h.pull_all(get, 1 << 20);
    h.ready_edge(get, StreamReady::Closed);
    let post = client_bidi(1);
    h.receive(post, &headers_frame(POST), false);
    h.receive(post, &data_frame(b"body"), true);
    assert_eq!(read_chunk(&mut h, post), (b"body".to_vec(), true));
    h.pull_all(post, 1 << 20);
    h.poll_session();
    h.ready_edge(post, StreamReady::Closed);
    assert_eq!(
        h.log(),
        [
            Ev::New(1),
            Ev::Request { id: 1, eom: true },
            Ev::ResponseComplete(1),
            Ev::Complete(1),
            Ev::New(5),
            Ev::Request { id: 5, eom: false },
            Ev::ResponseComplete(5),
            Ev::Complete(5),
        ]
    );
    assert_eq!(h.conn.coalesce_requests, 1, "after two requests");
}

fn app(code: u64) -> mvfstr_proto::AppCode {
    mvfstr_proto::AppCode(mvfstr_proto::VarInt::from_u64(code).unwrap())
}

// ---------------------------------------------------------------------------------------------
// Requests and responses.

/// Returns the request head the application received, as (method, url, fields).
fn received_head<A: OwnedApplication>(
    h: &Harness<A>,
    id: StreamId,
) -> (String, String, Vec<(String, String)>) {
    let state = h.app.0.borrow();
    let head = &state.requests[&http_id(id)].head;
    let mut fields = Vec::new();
    head.headers().for_each(|name, value| {
        fields.push((
            String::from_utf8(name.to_vec()).unwrap(),
            String::from_utf8(value.to_vec()).unwrap(),
        ));
    });
    (
        head.request_method().unwrap().to_owned(),
        String::from_utf8(head.request_url().unwrap().to_vec()).unwrap(),
        fields,
    )
}

#[test]
fn get_produces_headers_data_fin() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::new().ready_in(edges);
        let id = client_bidi(0);
        let request = headers_frame(GET);
        // A head whose FIN comes later is delivered at once, and the FIN's Finished edge then ends
        // the body.
        h.receive(id, &request, false);
        assert_eq!(h.log(), vec![Ev::New(1), Ev::Request { id: 1, eom: false }]);
        h.receive(id, &[], true);
        let Poll::Ready(Ok(event)) = h.read_body(id, 100) else {
            panic!("the FIN ends the request body");
        };
        assert!(event.eom() && event.as_body().is_some_and(BufQueue::is_empty));
        let (method, url, fields) = received_head(&h, id);
        assert_eq!((method.as_str(), url.as_str()), ("GET", "/index.html"));
        assert_eq!(
            field(&fields, "Host").or(field(&fields, "host")),
            Some("example.com")
        );
        assert!(h.conn.take_stream_wakes().contains(&id));

        let (poll, sink) = h.pull(id, 1 << 20);
        assert!(poll.is_ready());
        assert_eq!(
            sink.parts.last(),
            Some(&5),
            "the body goes out as a shared payload"
        );
        assert!(sink.finished);
        let parts = h.response(id);
        let [Part::Headers(head), Part::Data(body)] = parts.as_slice() else {
            panic!("expected HEADERS and DATA: {parts:?}");
        };
        assert_eq!(field(head, ":status"), Some("200"));
        assert_eq!(field(head, "content-type"), Some("text/plain"));
        assert_eq!(body, b"hello");
        assert!(h.conn.get(id).finished);
        assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
        h.poll_session();
        assert_eq!(h.conn.get(id).consumed, request.len() as u64);
        assert!(h.pull(id, 1 << 20).0.is_pending());

        // A head that arrives with its FIN, reported by one edge, is delivered complete. The edge
        // is a Finished edge, or the Readable edge when the edges are coalesced.
        let second = client_bidi(1);
        h.receive(second, &[], false);
        h.conn.receive(second, &request);
        h.conn.get(second).peer_finished = true;
        h.ready_edge(
            second,
            match edges {
                DataEdges::Separate => StreamReady::Finished,
                DataEdges::Coalesced => StreamReady::Readable,
            },
        );
        assert_eq!(h.log()[4..], [Ev::New(5), Ev::Request { id: 5, eom: true }]);
        h.pull_all(second, 1 << 20);
        assert_eq!(body_of(&h.response(second)), b"hello");
        assert_eq!(h.log()[6..], [Ev::ResponseComplete(5), Ev::Complete(5)]);
    });
}

/// A request head whose FIN came in the same packet is delivered complete at the stream's first
/// edge, and the Readable and Finished edges that follow, when the edges are separate, do not add
/// events.
#[test]
fn a_head_whose_fin_arrived_with_it_is_delivered_complete_at_the_first_edge() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::new().ready_in(edges);
        let id = client_bidi(0);
        let request = headers_frame(GET);
        h.conn.receive(id, &request);
        h.conn.get(id).peer_finished = true;
        h.ready_edge(id, StreamReady::Opened);
        assert_eq!(h.log(), [Ev::New(1), Ev::Request { id: 1, eom: true }]);
        if edges == DataEdges::Separate {
            h.ready_edge(id, StreamReady::Readable);
            h.ready_edge(id, StreamReady::Finished);
        }
        assert_eq!(h.log().len(), 2, "the later edges deliver nothing more");
        assert_eq!(h.conn.get(id).consumed, request.len() as u64);
        h.pull_all(id, 1 << 20);
        assert_eq!(body_of(&h.response(id)), b"hello");
        assert!(h.conn.get(id).finished);
        assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
    });
}

/// A request head starts at the transport's reading for the phase in which it is decoded, whether
/// its FIN came with it or not, and a head whose bytes span two phases starts at the second.
#[test]
fn a_request_head_starts_at_the_phase_reading() {
    let mut h = Harness::ready();
    // Ahead of the wall clock, so that a clock read while decoding cannot match it.
    h.conn.now = Instant::now() + Duration::from_secs(3600);
    let first = h.conn.now;
    let (get, post, split) = (client_bidi(0), client_bidi(1), client_bidi(2));
    h.receive(get, &headers_frame(GET), true);
    h.receive(post, &headers_frame(POST), false);
    let request = headers_frame(GET);
    h.receive(split, &request[..request.len() - 1], false);
    h.conn.now += Duration::from_millis(5);
    let second = h.conn.now;
    h.receive(split, &request[request.len() - 1..], true);
    assert_eq!(
        h.log(),
        [
            Ev::New(1),
            Ev::Request { id: 1, eom: true },
            Ev::New(5),
            Ev::Request { id: 5, eom: false },
            Ev::New(9),
            Ev::Request { id: 9, eom: true },
        ]
    );
    let state = h.app.0.borrow();
    let start = |id| state.requests[&http_id(id)].head.start_time();
    assert_eq!(start(get), first);
    assert_eq!(start(post), first);
    assert_eq!(start(split), second);
}

/// A request body whose FIN arrived with it ends at the stream's first edge: the request is
/// delivered with a body, and the first read returns the body's bytes with its end. The Readable
/// and Finished edges that follow, when the edges are separate, do not add events.
#[test]
fn a_body_whose_fin_arrived_with_it_ends_at_the_first_edge() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::new().ready_in(edges);
        let id = client_bidi(0);
        h.conn
            .receive(id, &[headers_frame(POST), data_frame(b"hello")].concat());
        h.conn.get(id).peer_finished = true;
        h.ready_edge(id, StreamReady::Opened);
        assert_eq!(h.log(), [Ev::New(1), Ev::Request { id: 1, eom: false }]);
        assert_eq!(read_chunk(&mut h, id), (b"hello".to_vec(), true));
        if edges == DataEdges::Separate {
            h.ready_edge(id, StreamReady::Readable);
            h.ready_edge(id, StreamReady::Finished);
        }
        assert_eq!(h.log().len(), 2, "the later edges deliver nothing more");
    });
}

#[test]
fn finished_exchange_needs_no_session_wake() {
    let mut h = Harness::ready();
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), true);
    let wakes = h.wakes();
    h.pull_all(id, 1 << 20);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(
        h.wakes(),
        wakes,
        "a request that ends normally costs no session wake"
    );
    assert_eq!(h.conn.get(id).consumed, headers_frame(GET).len() as u64);
}

/// The session drops its slices of the bytes it read before consuming them, so that the transport
/// can free or reuse their memory as it consumes them: the stream's handle to what the peer sent
/// on the control stream, and then on a request stream, is the only one left at the consume that
/// takes the last of those bytes.
#[test]
fn the_session_keeps_no_slice_of_consumed_bytes() {
    let mut h = Harness::new();
    h.event(ConnEvent::Connected);
    let control = client_uni(0);
    let settings = Bytes::from(control_stream(&Settings::new()));
    let settings_len = settings.len() as u64;
    h.conn.receive_bytes(control, settings);
    h.ready_edge(control, StreamReady::Opened);
    assert_eq!(h.conn.get(control).consumed, settings_len);

    let id = client_bidi(0);
    let request = Bytes::from(headers_frame(GET));
    let request_len = request.len() as u64;
    h.conn.receive_bytes(id, request);
    h.conn.get(id).peer_finished = true;
    h.ready_edge(id, StreamReady::Opened);
    assert_eq!(h.log(), [Ev::New(1), Ev::Request { id: 1, eom: true }]);
    assert_eq!(h.conn.get(id).consumed, request_len);
    assert_eq!(
        (
            h.conn.get(control).unique_at_consume.clone(),
            h.conn.get(id).unique_at_consume.clone()
        ),
        (vec![true], vec![true]),
        "whether the control and request bytes were free of other handles at each consume"
    );
}

#[test]
fn head_response_carries_no_content() {
    // The application answers HEAD as it answers GET, and the session does not send the content,
    // as RFC 9110 requires. RFC 9114 lets the head keep the content-length of the GET.
    let plan = Plan {
        headers: vec![("content-type", "text/plain"), ("content-length", "5")],
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    let head = [
        (":method", "HEAD"),
        (":scheme", "https"),
        (":authority", "example.com"),
        (":path", "/index.html"),
    ];
    h.receive(id, &headers_frame(&head), true);
    h.pull_all(id, 1 << 20);
    let parts = h.response(id);
    let [Part::Headers(fields)] = parts.as_slice() else {
        panic!("expected HEADERS only: {parts:?}");
    };
    assert_eq!(field(fields, ":status"), Some("200"));
    assert_eq!(field(fields, "content-length"), Some("5"));
    assert!(h.conn.get(id).finished);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
}

#[test]
fn large_response_spans_several_polls() {
    let body: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    let plan = Plan {
        body: Bytes::from(body.clone()),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), true);

    // Each call stays within its allowance; the sink refuses anything larger.
    let mut calls = 0;
    while h.pull(id, 30_000).0.is_ready() {
        calls += 1;
    }
    assert!(calls >= 7, "{calls} calls");
    let parts = h.response(id);
    assert_eq!(body_of(&parts), body);
    assert!(h.conn.get(id).finished);
    let maxima = h.app.0.borrow().maxima.clone();
    // min(allowance, 64 KiB) less the DATA frame header.
    assert!(maxima.iter().all(|&maximum| maximum <= 30_000 - 5));
    assert_eq!(maxima[1], 30_000 - 5);

    // With a larger allowance the cap is 64 KiB less the frame header.
    let mut h = Harness::ready_with(
        H3ApplicationBuilder::new(),
        Plan {
            body: Bytes::from(body.clone()),
            ..Plan::default()
        },
    );
    h.receive(id, &headers_frame(GET), true);
    h.pull_all(id, 1 << 20);
    assert_eq!(body_of(&h.response(id)), body);
    let maxima = h.app.0.borrow().maxima.clone();
    assert_eq!(maxima[0], (64 << 10) - 5);
}

/// Returns the bytes of the next body event the application reads, and whether it ends the body.
fn read_chunk<A: OwnedApplication>(h: &mut Harness<A>, id: StreamId) -> (Vec<u8>, bool) {
    let Poll::Ready(Ok(event)) = h.read_body(id, 1 << 20) else {
        panic!("a body event is ready");
    };
    let eom = event.eom();
    match event.into_kind() {
        HttpBodyEventKind::Body(body) => (
            body.segments()
                .flat_map(|segment| segment.to_vec())
                .collect(),
            eom,
        ),
        _ => panic!("expected a body event"),
    }
}

#[test]
fn post_credit_returned_only_on_consume() {
    in_each_edge_mode(|edges| {
        let mut h =
            Harness::with(H3ApplicationBuilder::new().request_body_buffer(1000)).ready_in(edges);
        let id = client_bidi(0);
        let head = headers_frame(POST);
        h.receive(id, &head, false);
        assert_eq!(h.log(), vec![Ev::New(1), Ev::Request { id: 1, eom: false }]);
        let mut credited = head.len() as u64;
        assert_eq!(h.conn.get(id).consumed, credited);

        // The DATA frame header's credit is returned at once, the payload's only when consumed.
        h.receive(id, &data_frame(&[1; 600]), false);
        credited += 3;
        assert_eq!(h.conn.get(id).consumed, credited);
        h.poll_session();
        assert_eq!(h.conn.get(id).consumed, credited);

        let wakes = h.wakes();
        assert_eq!(read_chunk(&mut h, id), (vec![1; 600], false));
        assert!(h.wakes() > wakes, "consuming wakes the session");
        assert_eq!(h.conn.get(id).consumed, credited);
        h.poll_session();
        credited += 600;
        assert_eq!(h.conn.get(id).consumed, credited);

        // At most the request body buffer is handed to the body before the application reads it.
        h.receive(id, &data_frame(&[2; 700]), false);
        h.receive(id, &data_frame(&[3; 700]), true);
        credited += 3 + 3;
        assert_eq!(h.conn.get(id).consumed, credited);
        assert_eq!(
            read_chunk(&mut h, id),
            ([vec![2; 700], vec![3; 300]].concat(), false)
        );
        h.poll_session();
        credited += 1000;
        assert_eq!(h.conn.get(id).consumed, credited);
        assert_eq!(read_chunk(&mut h, id), (vec![3; 400], true));
        h.poll_session();
        credited += 400;
        assert_eq!(h.conn.get(id).consumed, credited);
        assert!(h.conn.get(id).readable.is_empty());

        h.pull_all(id, 1 << 20);
        assert_eq!(body_of(&h.response(id)), b"hello");
        assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
    });
}

/// A FIN that arrives on its own while the body the application left unread fills the request
/// body buffer ends the body at once: the application's first read carries the end.
#[test]
fn a_lone_fin_ends_a_body_that_fills_the_buffer() {
    in_each_edge_mode(|edges| {
        let mut h =
            Harness::with(H3ApplicationBuilder::new().request_body_buffer(100)).ready_in(edges);
        let id = client_bidi(0);
        h.receive(id, &headers_frame(POST), false);
        h.receive(id, &data_frame(&[1; 100]), false);
        h.receive(id, &[], true);
        assert_eq!(read_chunk(&mut h, id), (vec![1; 100], true));
    });
}

/// A FIN that arrives on its own while a body short of its content-length fills the request body
/// buffer resets the stream at once, before the application reads.
#[test]
fn a_lone_fin_resets_a_full_body_short_of_its_content_length() {
    let message_error = H3ErrorCode::MESSAGE_ERROR.as_u64();
    in_each_edge_mode(|edges| {
        let mut h =
            Harness::with(H3ApplicationBuilder::new().request_body_buffer(100)).ready_in(edges);
        let id = client_bidi(0);
        let head = headers_frame(&[POST, &[("content-length", "150")]].concat());
        h.receive(id, &head, false);
        h.receive(id, &data_frame(&[1; 100]), false);
        h.receive(id, &[], true);
        let stream = h.conn.get(id);
        // The transport refuses STOP_SENDING once the FIN has arrived.
        assert_eq!(
            (stream.reset, stream.stop_sending),
            (Some(message_error), None)
        );
        assert_eq!(
            h.log(),
            vec![
                Ev::New(1),
                Ev::Request { id: 1, eom: false },
                Ev::Cancel {
                    id: 1,
                    code: HttpErrorCode::MESSAGE_ERROR,
                    peer: false
                }
            ]
        );
    });
}

/// While the body the application left unread fills the request body buffer, the session does
/// not slice what arrives on the stream: with every read of the stream walking all the bytes not
/// yet parsed, M stalled packets would take M(M+1)/2 slices. The last bytes, which come with the
/// FIN, still end the body once the application reads.
#[test]
fn a_full_body_buffer_leaves_arrivals_unsliced() {
    let mut h = Harness::ready_with(
        H3ApplicationBuilder::new().request_body_buffer(100),
        Plan::default(),
    );
    let id = client_bidi(0);
    h.receive(id, &headers_frame(POST), false);
    h.receive(id, &data_frame(&[1; 100]), false);
    let before = read_slices();
    for _ in 0..8 {
        h.receive(id, &data_frame(&[2; 10]), false);
    }
    let stalled = read_slices() - before;
    let before = read_slices();
    h.receive(id, &data_frame(&[3; 10]), true);
    assert_eq!(
        (stalled, read_slices() - before),
        (0, 0),
        "slices taken over 8 packets, then over the last bytes and the FIN"
    );

    assert_eq!(read_chunk(&mut h, id), (vec![1; 100], false));
    h.poll_session();
    assert_eq!(
        read_chunk(&mut h, id),
        ([vec![2; 80], vec![3; 10]].concat(), true)
    );
}

#[test]
fn retired_exchange_returns_body_credit_only_as_consumed() {
    let mut h = Harness::ready();
    let id = client_bidi(0);
    let head = headers_frame(POST);
    let request = [head.clone(), data_frame(&[7; 500])].concat();
    h.receive(id, &request, true);
    h.pull_all(id, 1 << 20);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);

    // The application still holds the unread body, so its credit stays out.
    h.poll_session();
    let overhead = head.len() as u64 + 3;
    assert_eq!(h.conn.get(id).consumed, overhead);
    assert_eq!(read_all(&mut h, id), (vec![7; 500], None));
    h.poll_session();
    assert_eq!(h.conn.get(id).consumed, request.len() as u64);
}

#[test]
fn credit_cell_wakes_the_session_from_another_thread() {
    use crate::credit::CreditCell;
    use crate::credit::WorkQueue;
    use crate::fake::FakeHandle;

    let queue = Arc::new(WorkQueue::default());
    let handle = FakeHandle::default();
    let count = Arc::clone(&handle.wakes);
    queue.set_handle(Box::new(handle));
    let cell = Arc::new(CreditCell::new(client_bidi(0), Arc::clone(&queue)));
    let consumer = Arc::clone(&cell);
    std::thread::spawn(move || {
        consumer.add(10);
        consumer.add(5);
    })
    .join()
    .unwrap();
    assert_eq!(
        count.load(Ordering::SeqCst),
        1,
        "one wake until the session drains"
    );
    let mut streams = Vec::new();
    queue.take(&mut streams);
    assert_eq!(streams, vec![client_bidi(0)]);
    assert_eq!(cell.take(), 15);

    let consumer = Arc::clone(&cell);
    std::thread::spawn(move || consumer.add(1)).join().unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert_eq!(cell.take(), 1);
}

#[test]
fn dropped_session_wake_is_retried_by_later_credit() {
    use crate::credit::CreditCell;
    use crate::credit::WorkQueue;
    use crate::fake::FakeHandle;

    let queue = Arc::new(WorkQueue::default());
    let handle = FakeHandle::default();
    let delivered = Arc::clone(&handle.wakes);
    handle.drop_wakes.store(1, Ordering::SeqCst);
    queue.set_handle(Box::new(handle));
    let cell = CreditCell::new(client_bidi(0), Arc::clone(&queue));
    cell.add(10);
    assert_eq!(
        delivered.load(Ordering::SeqCst),
        0,
        "the first wake is dropped"
    );
    cell.add(5);
    assert_eq!(
        delivered.load(Ordering::SeqCst),
        1,
        "later credit retries the dropped wake"
    );
    cell.add(1);
    assert_eq!(delivered.load(Ordering::SeqCst), 1, "one wake per drain");
}

#[test]
fn wakes_use_the_session_waker_once_polled() {
    let mut h = Harness::ready();
    let id = client_bidi(0);
    let request = [headers_frame(POST), data_frame(&[1; 600])].concat();
    h.receive(id, &request, false);
    h.poll_session();
    let handle_wakes = h.conn.session_wakes();
    let waker_wakes = h.waker_wakes();
    assert_eq!(read_chunk(&mut h, id), (vec![1; 600], false));
    assert_eq!(
        h.waker_wakes(),
        waker_wakes + 1,
        "consumption wakes the waker poll_session was given"
    );
    assert_eq!(h.conn.session_wakes(), handle_wakes, "no handle command");
    h.poll_session();
    assert_eq!(h.conn.get(id).consumed, request.len() as u64);
}

/// Serves `requests` fixed GETs on one connection, each answered while its request is delivered.
/// Each request gets its Opened, Readable and Finished edges, as when the request and its FIN come
/// in one packet, and then the Closed edge its acknowledged response brings. Returns the work queue
/// takes that locked the queue.
fn locked_takes_of_inline_gets(requests: u64) -> usize {
    let plan = fixed(Bytes::from_static(FIXED_BODY));
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let before = h.session.core.locked_work_takes();
    for index in 0..requests {
        let id = client_bidi(index);
        h.receive(id, &headers_frame(GET), true);
        assert!(
            h.conn.get(id).finished,
            "the response is staged at delivery"
        );
    }
    for index in 0..requests {
        h.ready_edge(client_bidi(index), StreamReady::Closed);
    }
    assert!(
        h.conn.take_stream_wakes().is_empty(),
        "the session does not wake a stream"
    );
    let completed = h
        .log()
        .iter()
        .filter(|event| matches!(event, Ev::Complete(_)))
        .count();
    assert_eq!(completed as u64, requests);
    h.session.core.locked_work_takes() - before
}

#[test]
fn a_bodyless_get_never_locks_the_work_queue() {
    // A bodyless GET does not return credit or queue stream work, so each of its four callbacks
    // finds the work queue empty.
    assert_eq!(
        (
            locked_takes_of_inline_gets(1),
            locked_takes_of_inline_gets(8)
        ),
        (0, 0),
        "locked takes for one GET and for eight"
    );
}

#[test]
fn work_queued_before_a_drain_is_taken_once() {
    use crate::credit::WorkQueue;
    use crate::fake::FakeHandle;

    let queue = WorkQueue::default();
    queue.set_handle(Box::new(FakeHandle::default()));
    let mut streams = Vec::new();
    queue.push(client_bidi(0));
    queue.push(client_bidi(1));
    queue.take(&mut streams);
    assert_eq!(streams, [client_bidi(0), client_bidi(1)]);
    assert_eq!(queue.locked_takes(), 1);
    streams.clear();
    queue.take(&mut streams);
    assert!(
        streams.is_empty(),
        "the drained streams are not taken again"
    );
    assert_eq!(
        queue.locked_takes(),
        1,
        "a take after a drain does not lock"
    );

    // A take on a queue that was never pushed to, then a push.
    let queue = WorkQueue::default();
    queue.set_handle(Box::new(FakeHandle::default()));
    queue.take(&mut streams);
    assert!(streams.is_empty());
    assert_eq!(
        queue.locked_takes(),
        0,
        "a take on an empty queue does not lock"
    );
    queue.push(client_bidi(2));
    queue.take(&mut streams);
    assert_eq!(
        streams,
        [client_bidi(2)],
        "a push after an empty take is taken"
    );
    assert_eq!(queue.locked_takes(), 1);
}

#[test]
fn a_wake_dropped_while_the_queue_was_empty_is_cleared_by_the_next_drain() {
    use crate::credit::WorkQueue;
    use crate::fake::FakeHandle;

    let dropping_wakes = || {
        let queue = WorkQueue::default();
        let handle = FakeHandle::default();
        handle.drop_wakes.store(usize::MAX, Ordering::SeqCst);
        queue.set_handle(Box::new(handle));
        queue
    };
    let mut streams = Vec::new();

    // A push whose wake is dropped, its drain, and a take on the drained queue.
    let queue = dropping_wakes();
    queue.push(client_bidi(0));
    assert!(queue.wake_lost(), "the push's wake is dropped");
    queue.take(&mut streams);
    assert_eq!(streams, [client_bidi(0)]);
    assert!(!queue.wake_lost(), "the drain clears the lost wake");
    streams.clear();
    queue.take(&mut streams);
    assert!(streams.is_empty());
    assert!(
        !queue.wake_lost(),
        "a take on the drained queue does not record a lost wake"
    );

    // A wake dropped while nothing is queued.
    let queue = dropping_wakes();
    queue.wake();
    assert!(queue.wake_lost(), "the wake is dropped");
    queue.take(&mut streams);
    assert!(streams.is_empty());
    assert!(
        !queue.wake_lost(),
        "a take clears a lost wake although nothing is queued"
    );
}

/// A push runs inside a take, after the take clears a lost wake and before it reads whether a
/// stream is queued. The take either returns the stream, or leaves it queued with its wake
/// delivered or recorded as lost, so that the session runs again or later credit retries the wake.
#[test]
fn a_push_racing_a_fast_take_is_not_lost() {
    use crate::credit::WorkQueue;
    use crate::fake::FakeHandle;

    for delivering in [true, false] {
        let queue = WorkQueue::default();
        let wakes = Arc::new(CountWake::default());
        if delivering {
            queue.set_waker(&Waker::from(Arc::clone(&wakes)));
        } else {
            let handle = FakeHandle::default();
            handle.drop_wakes.store(usize::MAX, Ordering::SeqCst);
            queue.set_handle(Box::new(handle));
        }
        let ran = Rc::new(Cell::new(false));
        let hook_ran = Rc::clone(&ran);
        WorkQueue::between_take_reads(move |queue| {
            hook_ran.set(true);
            queue.push(client_bidi(0));
        });
        let mut streams = Vec::new();
        queue.take(&mut streams);
        assert!(ran.get(), "the push runs inside the take");
        if streams.is_empty() {
            assert!(
                wakes.0.load(Ordering::SeqCst) > 0 || queue.wake_lost(),
                "delivering {delivering}: the wake of a push that the take missed is delivered or \
                 recorded as lost"
            );
            queue.take(&mut streams);
        }
        assert_eq!(
            streams,
            [client_bidi(0)],
            "delivering {delivering}: the push is taken by this take or the next"
        );
    }
}

/// Four threads queue streams through credit cells, one stream each per round, while one taker
/// takes until it holds the round's four streams. The next round starts only then, so a later
/// push cannot rescue a stream that a take left behind in its round.
#[test]
fn four_pushers_and_one_taker_take_every_stream_once() {
    use std::sync::atomic::AtomicU64;

    use crate::credit::CreditCell;
    use crate::credit::WorkQueue;
    use crate::fake::FakeHandle;

    const PUSHERS: u64 = 4;
    const ROUNDS: u64 = 10_000;
    /// The empty takes the taker makes in one round before it stops waiting.
    const TAKES_PER_ROUND: u32 = 1 << 22;
    /// The checks a pusher makes for its next round before it stops waiting.
    const WAITS_PER_ROUND: u32 = 1 << 26;
    /// The empty takes or checks that spin before each further one yields.
    const SPINS: u32 = 64;
    const STOP: u64 = u64::MAX;

    let pause = |attempt: u32| {
        if attempt < SPINS {
            std::hint::spin_loop();
        } else {
            std::thread::yield_now();
        }
    };
    let queue = Arc::new(WorkQueue::default());
    queue.set_handle(Box::new(FakeHandle::default()));
    let round = AtomicU64::new(0);
    let mut taken = vec![0u32; (PUSHERS * ROUNDS) as usize];
    let mut stalled = None;
    std::thread::scope(|scope| {
        for pusher in 0..PUSHERS {
            let (queue, round) = (&queue, &round);
            scope.spawn(move || {
                for at in 0..ROUNDS {
                    let mut waits = 0;
                    loop {
                        match round.load(Ordering::Acquire) {
                            STOP => return,
                            now if now >= at => break,
                            _ => {}
                        }
                        assert!(
                            waits < WAITS_PER_ROUND,
                            "pusher {pusher} waited for round {at}"
                        );
                        pause(waits);
                        waits += 1;
                    }
                    let id = client_bidi(pusher * ROUNDS + at);
                    CreditCell::new(id, Arc::clone(queue)).add(1);
                }
            });
        }

        let mut streams = Vec::new();
        'rounds: for at in 0..ROUNDS {
            round.store(at, Ordering::Release);
            let mut in_round = 0;
            let mut empty = 0;
            while in_round < PUSHERS {
                queue.take(&mut streams);
                if streams.is_empty() {
                    if empty == TAKES_PER_ROUND {
                        stalled = Some((at, in_round));
                        round.store(STOP, Ordering::Release);
                        break 'rounds;
                    }
                    pause(empty);
                    empty += 1;
                    continue;
                }
                empty = 0;
                for id in streams.drain(..) {
                    if let Some(count) = taken.get_mut(id.index() as usize) {
                        *count += 1;
                    }
                    in_round += 1;
                }
            }
        }
    });
    assert_eq!(
        stalled, None,
        "(round, streams taken in it) when the taker stopped waiting"
    );
    let mut streams = Vec::new();
    queue.take(&mut streams);
    assert!(streams.is_empty(), "a stream is left queued: {streams:?}");
    let wrong: Vec<_> = taken
        .iter()
        .enumerate()
        .filter(|&(_, &count)| count != 1)
        .take(8)
        .collect();
    assert!(
        wrong.is_empty(),
        "(stream index, times taken), first 8: {wrong:?}"
    );
}

#[test]
fn malformed_requests_are_reset_before_delivery() {
    const BASE: &[(&str, &str)] = &[(":scheme", "https"), (":authority", "a.example")];
    let request = |method: &str, path: &str, extra: &[(&str, &str)]| {
        let mut fields = vec![(":method", method), (":path", path)];
        fields.extend_from_slice(BASE);
        fields.extend_from_slice(extra);
        headers_frame(&fields)
    };
    let get = |extra: &[(&str, &str)]| request("GET", "/", extra);
    let with_body = |extra: &[(&str, &str)], body: &[u8]| {
        let mut bytes = request("POST", "/", extra);
        bytes.extend_from_slice(&data_frame(body));
        bytes
    };
    let many_static_lines: Vec<(&str, &str)> = (0..10).map(|_| ("accept", "*/*")).collect();
    // (class, request stream bytes, whether the FIN arrives with them)
    let cases: Vec<(&str, Vec<u8>, bool)> = vec![
        (
            "missing :method",
            headers_frame(&[(":scheme", "https"), (":authority", "a"), (":path", "/")]),
            false,
        ),
        (
            "missing :scheme",
            headers_frame(&[(":method", "GET"), (":authority", "a"), (":path", "/")]),
            false,
        ),
        (
            "missing :path",
            headers_frame(&[
                (":method", "GET"),
                (":scheme", "https"),
                (":authority", "a"),
            ]),
            false,
        ),
        ("empty :path", request("GET", "", &[]), false),
        (
            "missing :authority and host",
            headers_frame(&[(":method", "GET"), (":scheme", "https"), (":path", "/")]),
            false,
        ),
        (
            "empty :authority",
            headers_frame(&[
                (":method", "GET"),
                (":scheme", "https"),
                (":authority", ""),
                (":path", "/"),
            ]),
            false,
        ),
        (
            "host differs from :authority",
            get(&[("host", "b.example")]),
            false,
        ),
        (
            "duplicate pseudo-header",
            headers_frame(&[
                (":method", "GET"),
                (":method", "GET"),
                (":scheme", "https"),
                (":authority", "a"),
                (":path", "/"),
            ]),
            false,
        ),
        (
            "pseudo-header after a regular field",
            headers_frame(&[
                (":method", "GET"),
                (":scheme", "https"),
                ("accept", "*/*"),
                (":authority", "a"),
                (":path", "/"),
            ]),
            false,
        ),
        (
            "undefined pseudo-header",
            headers_frame(&[
                (":method", "GET"),
                (":scheme", "https"),
                (":authority", "a"),
                (":path", "/"),
                (":foo", "bar"),
            ]),
            false,
        ),
        (
            "response pseudo-header",
            headers_frame(&[
                (":status", "200"),
                (":method", "GET"),
                (":scheme", "https"),
                (":authority", "a"),
                (":path", "/"),
            ]),
            false,
        ),
        (
            "extended CONNECT not offered",
            headers_frame(&[
                (":method", "CONNECT"),
                (":protocol", "websocket"),
                (":scheme", "https"),
                (":authority", "a"),
                (":path", "/"),
            ]),
            false,
        ),
        (
            "CONNECT with a path",
            headers_frame(&[
                (":method", "CONNECT"),
                (":authority", "a:443"),
                (":path", "/"),
            ]),
            false,
        ),
        ("uppercase field name", get(&[("Accept", "*/*")]), false),
        ("connection", get(&[("connection", "keep-alive")]), false),
        ("keep-alive", get(&[("keep-alive", "timeout=5")]), false),
        (
            "proxy-connection",
            get(&[("proxy-connection", "keep-alive")]),
            false,
        ),
        (
            "transfer-encoding",
            get(&[("transfer-encoding", "chunked")]),
            false,
        ),
        ("upgrade", get(&[("upgrade", "h2c")]), false),
        ("te other than trailers", get(&[("te", "gzip")]), false),
        (
            "value with a line feed",
            get(&[("x-a", "1\nx-b: 2")]),
            false,
        ),
        (
            "invalid content-length",
            get(&[("content-length", "1x")]),
            false,
        ),
        (
            "conflicting content-length",
            get(&[("content-length", "1"), ("content-length", "2")]),
            false,
        ),
        (
            "DATA beyond content-length",
            with_body(&[("content-length", "3")], b"hello"),
            false,
        ),
        (
            "DATA short of content-length",
            with_body(&[("content-length", "10")], b"hello"),
            true,
        ),
        (
            "field section over the limit",
            get(&many_static_lines),
            false,
        ),
    ];
    let message_error = H3ErrorCode::MESSAGE_ERROR.as_u64();
    in_each_edge_mode(|edges| {
        for (class, bytes, fin) in &cases {
            let mut h = Harness::with(H3ApplicationBuilder::new().max_field_section_size(300))
                .ready_in(edges);
            let id = client_bidi(0);
            h.receive(id, &[], false);
            h.conn.receive(id, bytes);
            h.conn.get(id).peer_finished = *fin;
            // One edge reports the bytes: a Finished edge if their FIN came with them, unless the
            // edges are coalesced, which report them with the Readable edge.
            h.ready_edge(
                id,
                match (*fin, edges) {
                    (true, DataEdges::Separate) => StreamReady::Finished,
                    _ => StreamReady::Readable,
                },
            );
            let stream = h.conn.get(id);
            assert_eq!(stream.reset, Some(message_error), "{class}");
            // The transport refuses STOP_SENDING once the FIN has arrived.
            let stop = (!*fin).then_some(message_error);
            assert_eq!(stream.stop_sending, stop, "{class}");
            assert_eq!(
                h.log(),
                vec![
                    Ev::New(1),
                    Ev::Cancel {
                        id: 1,
                        code: HttpErrorCode::MESSAGE_ERROR,
                        peer: false
                    }
                ],
                "{class}"
            );
            assert_eq!(h.closed(), None, "{class}");

            // The connection carries on.
            let next = client_bidi(1);
            h.receive(next, &headers_frame(GET), true);
            h.pull_all(next, 1 << 20);
            assert_eq!(body_of(&h.response(next)), b"hello", "{class}");
        }
    });
}

#[test]
fn field_values_with_surrounding_whitespace_are_malformed() {
    // RFC 9114 requires values to follow the field-content rule, which does not allow a leading
    // or trailing SP or HTAB.
    let message_error = Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
    for value in [" a", "a ", "\ta", "a\t", " "] {
        let mut h = Harness::ready();
        let id = client_bidi(0);
        h.receive(
            id,
            &headers_frame(&[GET, &[("x-a", value)]].concat()),
            false,
        );
        assert_eq!(h.conn.get(id).reset, message_error, "{value:?}");
        assert_eq!(
            h.log(),
            vec![
                Ev::New(1),
                Ev::Cancel {
                    id: 1,
                    code: HttpErrorCode::MESSAGE_ERROR,
                    peer: false
                }
            ],
            "{value:?}"
        );

        let next = client_bidi(1);
        let request = [headers_frame(POST), headers_frame(&[("x-t", value)])].concat();
        h.receive(next, &request, false);
        assert_eq!(h.conn.get(next).reset, message_error, "trailer {value:?}");
    }

    // Inner whitespace and empty values are valid.
    let mut h = Harness::ready();
    let id = client_bidi(0);
    h.receive(
        id,
        &headers_frame(&[GET, &[("x-a", "a \t b"), ("x-b", "")]].concat()),
        true,
    );
    assert_eq!(h.conn.get(id).reset, None);
    assert_eq!(h.log(), vec![Ev::New(1), Ev::Request { id: 1, eom: true }]);
}

/// Returns whether a request head with `fields` is reset as malformed before delivery.
fn rejected(fields: &[(&str, &str)]) -> bool {
    rejected_by(H3ApplicationBuilder::new(), fields)
}

/// Returns whether a session built with `builder` resets a request head with `fields` as
/// malformed before delivery.
fn rejected_by(builder: H3ApplicationBuilder, fields: &[(&str, &str)]) -> bool {
    let mut h = Harness::ready_with(builder, Plan::default());
    let id = client_bidi(0);
    h.receive(id, &headers_frame(fields), true);
    let reset = h.conn.get(id).reset == Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
    assert_eq!(
        h.log().contains(&Ev::Request { id: 1, eom: true }),
        !reset,
        "{fields:?}"
    );
    reset
}

#[test]
fn method_is_case_sensitive() {
    // RFC 9110 makes methods case-sensitive, so `connect` is not CONNECT and gets the checks of
    // an ordinary request, and the application receives each method as it was sent.
    let ordinary = |method| {
        [
            (":method", method),
            (":scheme", "https"),
            (":authority", "a.example:443"),
            (":path", "/"),
        ]
    };
    for method in ["get", "Post", "connect"] {
        let mut h = Harness::ready();
        let id = client_bidi(0);
        h.receive(id, &headers_frame(&ordinary(method)), true);
        assert_eq!(h.conn.get(id).reset, None, "{method}");
        assert_eq!(received_head(&h, id).0, method);
    }
    // The CONNECT form is open only to `CONNECT`, and the asterisk form only to `OPTIONS`.
    assert!(rejected(&[
        (":method", "connect"),
        (":authority", "a.example:443")
    ]));
    assert!(rejected(&[
        (":method", "options"),
        (":scheme", "https"),
        (":authority", "a.example"),
        (":path", "*"),
    ]));
}

#[test]
fn te_trailers_is_case_insensitive() {
    // "trailers" is a literal of RFC 9110's TE grammar, and RFC 5234 makes ABNF string literals
    // case-insensitive.
    for value in ["trailers", "Trailers", "TRAILERS"] {
        assert!(!rejected(&[GET, &[("te", value)]].concat()), "{value}");
    }
    assert!(rejected(&[GET, &[("te", "trailers, gzip")]].concat()));
}

#[test]
fn path_must_be_origin_form() {
    // RFC 9114 requires `:path` to be path-absolute and an optional query, or `*` for OPTIONS.
    let request = |method, path| {
        [
            (":method", method),
            (":scheme", "https"),
            (":authority", "a.example"),
            (":path", path),
        ]
    };
    for (method, path) in [
        ("GET", "https://a.example/"),
        ("GET", "index.html"),
        ("GET", "/a#fragment"),
        ("GET", "*"),
        ("GET", "/a b"),
    ] {
        assert!(rejected(&request(method, path)), "{method} {path}");
    }
    for (method, path) in [("GET", "/a/b?c=d&e"), ("OPTIONS", "*"), ("GET", "/%7Euser")] {
        assert!(!rejected(&request(method, path)), "{method} {path}");
    }
}

#[test]
fn http_authority_has_no_userinfo() {
    // RFC 9114 does not allow userinfo in the authority of an http or https URI, whether it comes
    // from `:authority` or `host`, and whichever order the pseudo-header fields come in.
    let cases: [&[(&str, &str)]; 4] = [
        &[
            (":method", "GET"),
            (":scheme", "https"),
            (":authority", "user@a.example"),
            (":path", "/"),
        ],
        &[
            (":method", "GET"),
            (":authority", "user:pw@a.example"),
            (":scheme", "http"),
            (":path", "/"),
        ],
        &[
            (":method", "GET"),
            (":scheme", "https"),
            (":path", "/"),
            ("host", "user@a.example"),
        ],
        &[(":method", "CONNECT"), (":authority", "user@a.example:443")],
    ];
    for fields in cases {
        assert!(rejected(fields), "{fields:?}");
    }
    assert!(!rejected(&[
        (":method", "CONNECT"),
        (":authority", "a.example:443")
    ]));
    assert!(!rejected(&[
        (":method", "GET"),
        (":scheme", "https"),
        (":authority", "[2001:db8::1]:8443"),
        (":path", "/"),
    ]));
}

#[test]
fn authority_follows_the_uri_syntax() {
    // In RFC 9114, `:authority`, or `host` in its place, is the authority of the target URI in
    // RFC 3986's syntax, and RFC 9110 requires a host in an http or https URI.
    let with_authority = |authority| {
        [
            (":method", "GET"),
            (":scheme", "https"),
            (":authority", authority),
            (":path", "/"),
        ]
    };
    let with_host = |host| {
        [
            (":method", "GET"),
            (":scheme", "https"),
            (":path", "/"),
            ("host", host),
        ]
    };
    for authority in [
        "a b",
        "a/b",
        "a?b",
        "a#b",
        "a\\b",
        "a.example:80x",
        "a:1:2",
        "[2001:db8::1",
        "[2001:db8::1]x",
        "a%zz.example",
        ":443",
        // In RFC 3986, an IP literal is an IPv6 address or an IPvFuture.
        "[foo]:443",
        "[192.0.2.1]",
        "[2001:db8::1::2]",
        "[v1]",
        "[v.a]",
        "[vg.a]:443",
        "[v1.a%20]",
    ] {
        assert!(rejected(&with_authority(authority)), "{authority}");
        assert!(rejected(&with_host(authority)), "host {authority}");
    }
    for authority in [
        "a.example",
        "a.example:8443",
        "a.example:",
        "[2001:db8::1]:8443",
        "[::1]",
        "[::ffff:192.0.2.1]:443",
        "[v1.a:b]:443",
        "[V1F.x~y]",
        "xn--bcher-kva.example",
        "a_b~c.example",
        "a%2Db.example",
    ] {
        assert!(!rejected(&with_authority(authority)), "{authority}");
        assert!(!rejected(&with_host(authority)), "host {authority}");
    }
}

#[test]
fn connect_authority_names_host_and_port() {
    // RFC 9114 requires the `:authority` of CONNECT to carry the host and port to connect to.
    let connect = |authority| [(":method", "CONNECT"), (":authority", authority)];
    for authority in ["a.example", "a.example:", "[2001:db8::1]", ":443"] {
        assert!(rejected(&connect(authority)), "{authority}");
    }
    for authority in ["a.example:443", "[2001:db8::1]:443", "192.0.2.1:8080"] {
        assert!(!rejected(&connect(authority)), "{authority}");
    }
}

const CONNECT: &[(&str, &str)] = &[(":method", "CONNECT"), (":authority", "a.example:443")];

/// A CONNECT as clients built on the `h3` crate send it, with `:scheme` and `:path`.
const CONNECT_WITH_SCHEME_AND_PATH: &[(&str, &str)] = &[
    (":method", "CONNECT"),
    (":scheme", "https"),
    (":authority", "a.example:443"),
    (":path", "/"),
];

const CONNECT_UDP: &[(&str, &str)] = &[
    (":method", "CONNECT"),
    (":protocol", "connect-udp"),
    (":scheme", "https"),
    (":authority", "a.example"),
    (":path", "/.well-known/masque/udp/192.0.2.6/443/"),
];

fn extended_connect() -> H3ApplicationBuilder {
    H3ApplicationBuilder::new().enable_extended_connect(true)
}

fn lenient_connect() -> H3ApplicationBuilder {
    H3ApplicationBuilder::new().allow_connect_with_scheme_and_path(true)
}

#[test]
fn extended_connect_is_malformed_unless_offered() {
    for builder in [H3ApplicationBuilder::new(), lenient_connect()] {
        assert!(rejected_by(builder, CONNECT_UDP));
    }
    assert!(!rejected_by(extended_connect(), CONNECT_UDP));
    // RFC 9114 forbids an empty `:path` for an https URI.
    let empty_path = [
        (":method", "CONNECT"),
        (":protocol", "connect-udp"),
        (":scheme", "https"),
        (":authority", "a.example"),
        (":path", ""),
    ];
    assert!(rejected_by(extended_connect(), &empty_path));
}

#[test]
fn an_offered_extended_connect_is_delivered_with_its_protocol() {
    let mut h = Harness::ready_with(extended_connect(), Plan::default());
    let id = client_bidi(0);
    let request = [headers_frame(CONNECT_UDP), data_frame(b"capsule")].concat();
    h.receive(id, &request, false);
    assert_eq!(h.conn.get(id).reset, None);
    assert_eq!(h.log(), vec![Ev::New(1), Ev::Request { id: 1, eom: false }]);
    let (method, url, fields) = received_head(&h, id);
    assert_eq!(
        (method.as_str(), url.as_str()),
        ("CONNECT", "/.well-known/masque/udp/192.0.2.6/443/")
    );
    assert_eq!(
        field(&fields, "Host").or(field(&fields, "host")),
        Some("a.example")
    );
    assert_eq!(
        h.app.0.borrow().requests[&http_id(id)]
            .head
            .upgrade_protocol(),
        Some(&b"connect-udp"[..])
    );
    // Like any CONNECT, its stream carries only DATA after the head.
    assert_eq!(read_chunk(&mut h, id), (b"capsule".to_vec(), false));
    h.receive(id, &headers_frame(&[("x-trailer", "1")]), false);
    assert_eq!(h.closed(), Some(H3ErrorCode::FRAME_UNEXPECTED.as_u64()));
}

#[test]
fn a_connect_with_a_scheme_and_path_is_served_only_when_allowed() {
    for builder in [H3ApplicationBuilder::new(), extended_connect()] {
        assert!(rejected_by(builder, CONNECT_WITH_SCHEME_AND_PATH));
    }
    assert!(!rejected_by(
        lenient_connect(),
        CONNECT_WITH_SCHEME_AND_PATH
    ));
    // The authority is still the one to connect to, so it carries a port.
    let without_port = [
        (":method", "CONNECT"),
        (":scheme", "https"),
        (":authority", "a.example"),
        (":path", "/"),
    ];
    assert!(rejected_by(lenient_connect(), &without_port));

    let mut h = Harness::ready_with(lenient_connect(), Plan::default());
    let id = client_bidi(0);
    h.receive(id, &headers_frame(CONNECT_WITH_SCHEME_AND_PATH), false);
    assert_eq!(h.log(), vec![Ev::New(1), Ev::Request { id: 1, eom: false }]);
    let (method, _, fields) = received_head(&h, id);
    assert_eq!(method, "CONNECT");
    assert_eq!(
        field(&fields, "Host").or(field(&fields, "host")),
        Some("a.example:443")
    );
    assert_eq!(
        h.app.0.borrow().requests[&http_id(id)]
            .head
            .upgrade_protocol(),
        None
    );
}

#[test]
fn connect_stream_carries_only_data_after_the_head() {
    // RFC 9114 permits only DATA frames after the CONNECT head, and receipt of any other known
    // frame type is a connection error.
    let mut h = Harness::ready();
    let id = client_bidi(0);
    let request = [headers_frame(CONNECT), data_frame(b"tunnel")].concat();
    h.receive(id, &request, false);
    assert_eq!(h.log(), vec![Ev::New(1), Ev::Request { id: 1, eom: false }]);
    assert_eq!(read_chunk(&mut h, id), (b"tunnel".to_vec(), false));
    h.receive(id, &headers_frame(&[("x-trailer", "1")]), false);
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::FRAME_UNEXPECTED.as_u64()),
        "HEADERS after the CONNECT head"
    );
}

#[test]
fn connect_response_carries_no_trailers() {
    // RFC 9114 allows only DATA frames on the stream once CONNECT has completed.
    let plan = Plan {
        trailers: Some(vec![("x-checksum", "abc")]),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(CONNECT), false);
    h.pull_all(id, 1 << 20);
    let parts = h.response(id);
    let [Part::Headers(head), Part::Data(body)] = parts.as_slice() else {
        panic!("expected HEADERS and DATA only: {parts:?}");
    };
    assert_eq!(field(head, ":status"), Some("200"));
    assert_eq!(body, b"hello");
    assert!(h.conn.get(id).finished);
}

#[test]
fn connect_tunnel_stays_open_to_the_client_after_the_response_ends() {
    // In RFC 9114, the proxy closes its send stream when the target closes, and the client may
    // go on sending, so the end of a tunnel's response does not stop the request stream.
    let mut h = Harness::ready();
    let id = client_bidi(0);
    let request = [headers_frame(CONNECT), data_frame(b"up")].concat();
    h.receive(id, &request, false);
    h.pull_all(id, 1 << 20);
    assert!(h.conn.get(id).finished);
    h.poll_session();
    assert_eq!(h.conn.get(id).stop_sending, None);
    h.receive(id, &data_frame(b"stream"), true);
    let mut upload = Vec::new();
    loop {
        let (chunk, eom) = read_chunk(&mut h, id);
        upload.extend(chunk);
        if eom {
            break;
        }
    }
    assert_eq!(upload, b"upstream");
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
}

#[test]
fn peer_reset_of_a_tunnel_after_its_response_ends_cancels() {
    // In RFC 9114, a client that resets a tunnel aborts its TCP connection, also after the
    // target closed its side, so the exchange is cancelled, not completed.
    let mut h = Harness::ready();
    let id = client_bidi(0);
    h.receive(id, &headers_frame(CONNECT), false);
    h.pull_all(id, 1 << 20);
    assert!(h.conn.get(id).finished);
    h.poll_session();
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::CONNECT_ERROR.as_u64()),
            final_size: 100,
        },
    );
    assert_eq!(
        h.log()[2..],
        [
            Ev::ResponseComplete(1),
            Ev::Cancel {
                id: 1,
                code: HttpErrorCode::CONNECT_ERROR,
                peer: true
            }
        ]
    );
    assert!(matches!(h.read_body(id, 100), Poll::Ready(Err(_))));
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.log().len(), 4, "no completion after the cancel");
    assert_eq!(h.closed(), None);
}

#[test]
fn scheme_follows_the_uri_syntax() {
    // RFC 3986 defines a scheme as a letter, then letters, digits, `+`, `-` and `.`.
    let request = |scheme| {
        [
            (":method", "GET"),
            (":scheme", scheme),
            (":authority", "a.example"),
            (":path", "/"),
        ]
    };
    for scheme in ["ht_tp", "1http", "web!", "-x"] {
        assert!(rejected(&request(scheme)), "{scheme}");
    }
    for scheme in ["https", "web+app", "coap.tcp", "x-1"] {
        assert!(!rejected(&request(scheme)), "{scheme}");
    }
}

#[test]
fn http_schemes_are_case_insensitive() {
    // RFC 3986 makes schemes case-insensitive, so `HTTPS` has the rules of `https`.
    assert!(
        rejected(&[(":method", "GET"), (":scheme", "HTTPS"), (":path", "/")]),
        "no authority"
    );
    assert!(
        rejected(&[
            (":method", "GET"),
            (":scheme", "Http"),
            (":authority", "user@a.example"),
            (":path", "/"),
        ]),
        "userinfo"
    );
    let mut h = Harness::ready();
    let id = client_bidi(0);
    let request = [
        (":method", "GET"),
        (":scheme", "HTTPS"),
        (":authority", "a.example"),
        (":path", "/"),
    ];
    h.receive(id, &headers_frame(&request), true);
    assert!(h.app.0.borrow().requests[&http_id(id)].head.is_secure());
}

#[test]
fn trailers_both_ways() {
    let plan = Plan {
        trailers: Some(vec![("x-checksum", "abc")]),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    let mut request = headers_frame(POST);
    request.extend_from_slice(&data_frame(b"body"));
    request.extend_from_slice(&headers_frame(&[("x-request-trailer", "1")]));
    h.receive(id, &request, true);

    // The request trailers end the body.
    assert_eq!(read_chunk(&mut h, id), (b"body".to_vec(), false));
    let Poll::Ready(Ok(event)) = h.read_body(id, 100) else {
        panic!("the trailers are ready");
    };
    assert!(event.eom());
    let HttpBodyEventKind::Trailers(trailers) = event.into_kind() else {
        panic!("expected trailers");
    };
    assert_eq!(trailers.get_single_or_empty("x-request-trailer"), b"1");

    // The response trailers are a final HEADERS frame before the FIN.
    h.pull_all(id, 1 << 20);
    let parts = h.response(id);
    let [
        Part::Headers(head),
        Part::Data(body),
        Part::Headers(trailers),
    ] = parts.as_slice()
    else {
        panic!("expected HEADERS, DATA and trailers: {parts:?}");
    };
    assert_eq!(field(head, ":status"), Some("200"));
    assert_eq!(body, b"hello");
    assert_eq!(trailers, &[("x-checksum".to_owned(), "abc".to_owned())]);
    assert!(h.conn.get(id).finished);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);

    // Request trailers with a pseudo-header are malformed.
    let next = client_bidi(1);
    let mut request = headers_frame(POST);
    request.extend_from_slice(&headers_frame(&[(":path", "/")]));
    h.receive(next, &request, false);
    assert_eq!(
        h.conn.get(next).reset,
        Some(H3ErrorCode::MESSAGE_ERROR.as_u64())
    );
}

#[test]
fn responses_and_their_trailers_carry_no_te() {
    // RFC 9114 allows TE only in the header section of a request.
    let plan = Plan {
        headers: vec![("te", "trailers"), ("content-type", "text/plain")],
        trailers: Some(vec![("te", "trailers"), ("x-checksum", "abc")]),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), true);
    h.pull_all(id, 1 << 20);
    let parts = h.response(id);
    let [Part::Headers(head), Part::Data(_), Part::Headers(trailers)] = parts.as_slice() else {
        panic!("expected HEADERS, DATA and trailers: {parts:?}");
    };
    assert_eq!(field(head, "te"), None, "response head");
    assert_eq!(field(head, "content-type"), Some("text/plain"));
    assert_eq!(field(trailers, "te"), None, "response trailers");
    assert_eq!(field(trailers, "x-checksum"), Some("abc"));
}

#[test]
fn request_trailers_with_te_are_malformed() {
    // RFC 9114 allows TE only in the header section of a request.
    let mut h = Harness::ready();
    let id = client_bidi(0);
    let request = [headers_frame(POST), headers_frame(&[("te", "trailers")])].concat();
    h.receive(id, &request, false);
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::MESSAGE_ERROR.as_u64())
    );
}

#[test]
fn early_response_stops_the_request_body() {
    in_each_edge_mode(|edges| {
        stop_the_request_body_after_an_early_response(Harness::new().ready_in(edges));
        stop_the_request_body_after_an_early_response(
            Harness::hosting(H3ApplicationBuilder::new(), Plan::default(), SkipApp).ready_in(edges),
        );
    });
}

fn stop_the_request_body_after_an_early_response<A: OwnedApplication>(mut h: Harness<A>) {
    let id = client_bidi(0);
    let mut request = headers_frame(POST);
    request.extend_from_slice(&data_frame(&[1; 100]));
    h.receive(id, &request, false);

    h.pull_all(id, 1 << 20);
    assert_eq!(body_of(&h.response(id)), b"hello");
    assert!(h.conn.get(id).finished);
    assert_eq!(h.conn.get(id).stop_sending, None);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1)]);

    // STOP_SENDING needs the stream, so the session sends it at its next callback.
    let wakes = h.conn.session_wakes();
    h.poll_session();
    assert!(wakes > 0);
    assert_eq!(
        h.conn.get(id).stop_sending,
        Some(H3ErrorCode::NO_ERROR.as_u64())
    );
    assert_eq!(h.conn.get(id).reset, None);
    // The application's body read ends with the cancellation rather than waiting for more.
    let mut reads = Vec::new();
    loop {
        match h.read_body(id, 1 << 20) {
            Poll::Ready(Ok(event)) => reads.push(format!("body eom={}", event.eom())),
            Poll::Ready(Err(error)) => {
                reads.push(format!("error {:?}", error.code()));
                break;
            }
            Poll::Pending => panic!("the body read waits after the early response: {reads:?}"),
        }
        assert!(reads.len() < 3, "{reads:?}");
    }
    assert!(reads.last().unwrap().starts_with("error"), "{reads:?}");

    // The peer's reset of its upload does not cancel the finished exchange, which retires
    // once both halves end.
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::NO_ERROR.as_u64()),
            final_size: 1000,
        },
    );
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1)]);
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
}

#[test]
fn peer_reset_before_the_early_response_cleanup_ends_the_body() {
    end_the_body_at_a_reset_before_the_early_response_cleanup(Harness::ready());
    end_the_body_at_a_reset_before_the_early_response_cleanup(Harness::skipping(Plan::default()));
}

fn end_the_body_at_a_reset_before_the_early_response_cleanup<A: OwnedApplication>(
    mut h: Harness<A>,
) {
    let id = client_bidi(0);
    let request = [headers_frame(POST), data_frame(&[1; 100])].concat();
    h.receive(id, &request, false);
    h.pull_all(id, 1 << 20);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1)]);

    // The peer abandons its upload before the session's next callback.
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            final_size: 1000,
        },
    );
    h.poll_session();
    let mut reads = Vec::new();
    loop {
        match h.read_body(id, 1 << 20) {
            Poll::Ready(Ok(event)) => reads.push(format!("body eom={}", event.eom())),
            Poll::Ready(Err(error)) => {
                reads.push(format!("error {:?}", error.code()));
                break;
            }
            Poll::Pending => panic!("the body read waits after the peer's reset: {reads:?}"),
        }
        assert!(reads.len() < 3, "{reads:?}");
    }
    assert_eq!(
        h.conn.get(id).stop_sending,
        None,
        "the peer ended the upload"
    );
    h.ready_edge(id, StreamReady::Closed);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
}

// ---------------------------------------------------------------------------------------------
// Lifecycle.

fn large_plan() -> Plan {
    Plan {
        body: Bytes::from(vec![0; 100_000]),
        ..Plan::default()
    }
}

#[test]
fn peer_reset_mid_response_cancels() {
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), large_plan());
    let id = client_bidi(0);
    h.receive(id, &headers_frame(POST), false);
    assert!(h.pull(id, 10_000).0.is_ready());
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            final_size: 50,
        },
    );
    assert_eq!(
        h.log()[2..],
        [Ev::Cancel {
            id: 1,
            code: HttpErrorCode::CANCEL,
            peer: true
        }]
    );
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert!(h.pull(id, 10_000).0.is_pending());
    assert!(matches!(h.read_body(id, 100), Poll::Ready(Err(_))));

    // The peer's code selects the cancellation cause.
    let next = client_bidi(1);
    h.receive(next, &headers_frame(POST), false);
    h.ready_edge(
        next,
        StreamReady::Reset {
            code: app(H3ErrorCode::INTERNAL_ERROR.as_u64()),
            final_size: 0,
        },
    );
    assert_eq!(
        h.log().last(),
        Some(&Ev::Cancel {
            id: 5,
            code: HttpErrorCode::INTERNAL_ERROR,
            peer: true
        })
    );
}

#[test]
fn peer_stop_sending_mid_response_cancels() {
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), large_plan());
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), true);
    assert!(h.pull(id, 10_000).0.is_ready());
    h.ready_edge(
        id,
        StreamReady::Stopped {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
        },
    );
    assert_eq!(
        h.log()[2..],
        [Ev::Cancel {
            id: 1,
            code: HttpErrorCode::CANCEL,
            peer: true
        }]
    );
    // The transport has reset the send half itself; the request had already ended.
    assert_eq!(h.conn.get(id).reset, None);
    assert_eq!(h.conn.get(id).stop_sending, None);
    assert!(h.pull(id, 10_000).0.is_pending());

    // A request still uploading is stopped too.
    let next = client_bidi(1);
    h.receive(next, &headers_frame(POST), false);
    assert!(h.pull(next, 10_000).0.is_ready());
    h.ready_edge(next, StreamReady::Stopped { code: app(0x99) });
    assert_eq!(
        h.log().last(),
        Some(&Ev::Cancel {
            id: 5,
            code: HttpErrorCode::CANCEL,
            peer: true
        })
    );
    assert_eq!(
        h.conn.get(next).stop_sending,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
}

#[test]
fn peer_stop_sending_after_the_upload_returns_its_credit() {
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), large_plan());
    let id = client_bidi(0);
    let request = [headers_frame(POST), data_frame(&[1; 300])].concat();
    h.receive(id, &request, true);
    assert!(h.pull(id, 10_000).0.is_ready());
    h.ready_edge(
        id,
        StreamReady::Stopped {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
        },
    );
    assert_eq!(
        h.log()[2..],
        [Ev::Cancel {
            id: 1,
            code: HttpErrorCode::CANCEL,
            peer: true
        }]
    );
    // The cancelled body is not read, so its bytes are released and the stream can end.
    assert_eq!(h.conn.get(id).consumed, request.len() as u64);
    assert_eq!(h.conn.get(id).stop_sending, None, "the upload had ended");
}

#[test]
fn quiesce_sends_goaway_and_closes_after_the_last_exchange() {
    let gate = Gate::default();
    let plan = Plan {
        head_gate: Some(gate.clone()),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    h.receive(client_bidi(0), &headers_frame(GET), true);
    h.receive(client_bidi(1), &headers_frame(GET), true);
    h.session.core.on_quiesce(&mut h.conn);
    let (_, frames) = h.control();
    assert_eq!(
        frames.last(),
        Some(&Frame::Goaway(8)),
        "the first stream not accepted"
    );
    assert!(h.conn.shutdown);
    assert_eq!(h.closed(), None);

    // Later request streams are rejected.
    let late = client_bidi(2);
    h.receive(late, &headers_frame(GET), true);
    let rejected = Some(H3ErrorCode::REQUEST_REJECTED.as_u64());
    assert_eq!(h.conn.get(late).reset, rejected);
    // The transport refuses STOP_SENDING once the FIN has arrived.
    assert_eq!(h.conn.get(late).stop_sending, None);
    assert!(!h.log().contains(&Ev::New(9)));

    // The connection closes with H3_NO_ERROR once the last request stream is done: a staged
    // response may still be unsent or unacknowledged, and CONNECTION_CLOSE would cut it off.
    gate.open();
    h.pull_all(client_bidi(0), 1 << 20);
    h.poll_session();
    h.pull_all(client_bidi(1), 1 << 20);
    h.poll_session();
    assert_eq!(h.closed(), None, "the responses are staged, not delivered");
    h.ready_edge(client_bidi(0), StreamReady::Closed);
    assert_eq!(h.closed(), None);
    assert_eq!(h.session.deadline(), None, "an exchange is left");
    h.ready_edge(client_bidi(1), StreamReady::Closed);
    assert_eq!(
        h.log()
            .iter()
            .filter(|ev| matches!(ev, Ev::Complete(_)))
            .count(),
        2
    );
    assert_eq!(h.closed(), None, "the GOAWAY has not had its time");
    h.conn.now = h
        .session
        .deadline()
        .expect("the close waits for the GOAWAY");
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));

    // Once the GOAWAY has had its time, the end of the last request stream closes at once.
    let mut h = Harness::ready();
    h.receive(client_bidi(0), &headers_frame(GET), true);
    h.session.core.on_quiesce(&mut h.conn);
    h.pull_all(client_bidi(0), 1 << 20);
    h.conn.now += Duration::from_secs(60);
    h.poll_session();
    assert_eq!(h.closed(), None);
    h.ready_edge(client_bidi(0), StreamReady::Closed);
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
}

#[test]
fn idle_quiesce_closes_after_the_goaway_can_leave() {
    // `close` enters the closing period at once, in which RFC 9000 lets only CONNECTION_CLOSE go
    // out, so closing in the callback that staged GOAWAY would drop the GOAWAY.
    let mut h = Harness::ready();
    h.session.core.on_quiesce(&mut h.conn);
    assert_eq!(h.control().1.last(), Some(&Frame::Goaway(0)));
    assert_eq!(h.closed(), None, "the GOAWAY is staged, not sent");
    let deadline = h.session.deadline().expect("the session asks to be polled");
    h.poll_session();
    assert_eq!(h.closed(), None, "before the deadline");
    h.conn.now = deadline;
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
    assert_eq!(h.session.deadline(), None);
}

#[test]
fn connection_close_cancels_exchanges() {
    let plan = Plan {
        head_gate: Some(Gate::default()),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan.clone());
    h.receive(client_bidi(0), &headers_frame(GET), true);
    h.receive(client_bidi(1), &headers_frame(POST), false);
    h.event(ConnEvent::Closed {
        reason: mvfstr_proto::CloseReason::Silent,
        initiator: mvfstr_proto::Initiator::Peer,
    });
    let cancels: Vec<_> = h
        .log()
        .into_iter()
        .filter(|ev| matches!(ev, Ev::Cancel { .. }))
        .collect();
    assert_eq!(
        cancels,
        [1, 5].map(|id| Ev::Cancel {
            id,
            code: HttpErrorCode::TRANSPORT_EOF,
            peer: true
        })
    );

    // A connection error cancels the exchanges as a local cause.
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    h.receive(client_bidi(0), &headers_frame(GET), true);
    h.receive(client_uni(0), &[], true);
    assert_eq!(
        h.closed(),
        Some(H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64())
    );
    assert_eq!(
        h.log().last(),
        Some(&Ev::Cancel {
            id: 1,
            code: HttpErrorCode::PROTOCOL_ERROR,
            peer: false
        })
    );
}

#[test]
fn connection_close_cause_follows_its_initiator() {
    use mvfstr_proto::Initiator;
    let cases = [
        (Initiator::Local, HttpErrorCode::CANCEL, false),
        (Initiator::Internal, HttpErrorCode::INTERNAL_ERROR, false),
        (Initiator::IdleTimeout, HttpErrorCode::TRANSPORT_EOF, true),
        (
            Initiator::StatelessReset,
            HttpErrorCode::TRANSPORT_EOF,
            true,
        ),
    ];
    for (initiator, code, peer) in cases {
        let plan = Plan {
            head_gate: Some(Gate::default()),
            ..Plan::default()
        };
        let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
        h.receive(client_bidi(0), &headers_frame(GET), true);
        h.event(ConnEvent::Closed {
            reason: mvfstr_proto::CloseReason::Silent,
            initiator,
        });
        assert_eq!(
            h.log().last(),
            Some(&Ev::Cancel { id: 1, code, peer }),
            "{initiator:?}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// QPACK, unknown types and framing.

#[test]
fn dynamic_table_reference_is_decompression_failure() {
    // A Required Insert Count above 0, and an indexed line in the dynamic table.
    for block in [vec![0x01, 0x00, 0xd1], vec![0x00, 0x00, 0x80]] {
        let mut h = Harness::ready();
        let id = client_bidi(0);
        h.receive(id, &frame(FrameType::HEADERS, &block), false);
        assert_eq!(h.closed(), Some(roxygen_qpack::QPACK_DECOMPRESSION_FAILED));
        assert_eq!(
            h.log(),
            vec![
                Ev::New(1),
                Ev::Cancel {
                    id: 1,
                    code: HttpErrorCode::COMPRESSION_ERROR,
                    peer: false
                }
            ]
        );
    }
}

/// Returns the client's encoder stream type and `instructions`.
fn encoder_stream(instructions: &[EncoderInstruction<'_>]) -> Vec<u8> {
    let mut out = vec![StreamType::QPACK_ENCODER.as_u64() as u8];
    for instruction in instructions {
        instruction.encode(&mut out);
    }
    out
}

/// An insert of `value` under the name of static entry `index`.
fn static_name_insert(index: u64, value: &[u8]) -> EncoderInstruction<'_> {
    EncoderInstruction::InsertWithNameReference {
        static_table: true,
        name_index: index,
        value: StringLiteral {
            huffman: false,
            data: value,
        },
    }
}

#[test]
fn a_section_that_would_block_closes_the_connection() {
    let mut h = Harness::ready();
    h.receive(
        client_uni(1),
        &encoder_stream(&[
            EncoderInstruction::SetDynamicTableCapacity(4096),
            static_name_insert(0, b"example.com"),
        ]),
        false,
    );
    assert_eq!(h.closed(), None);
    // Required Insert Count 1 and Base 1: `:method GET`, `:scheme https`, the entry by relative
    // index 0 and `:path /`. The entry is received but not yet acknowledged.
    h.receive(
        client_bidi(0),
        &frame(FrameType::HEADERS, &[0x02, 0x00, 0xd1, 0xd7, 0x80, 0xc1]),
        true,
    );
    assert_eq!(h.closed(), None);
    let mut literal = Harness::ready();
    literal.receive(
        client_bidi(0),
        &headers_frame(&[
            (":method", "GET"),
            (":scheme", "https"),
            (":authority", "example.com"),
            (":path", "/"),
        ]),
        true,
    );
    assert_eq!(
        received_head(&h, client_bidi(0)),
        received_head(&literal, client_bidi(0))
    );

    // Required Insert Count 2 needs an entry that has not arrived.
    h.receive(
        client_bidi(1),
        &frame(FrameType::HEADERS, &[0x03, 0x00, 0xd1, 0xd7, 0x81, 0xc1]),
        true,
    );
    assert_eq!(h.closed(), Some(roxygen_qpack::QPACK_DECOMPRESSION_FAILED));
}

/// h2load's request as nghttp3 sends it once both of its entries are acknowledged: Required
/// Insert Count 2 and Base 2, `:path` as a literal under its static name, `:scheme https`,
/// `:authority` by relative index 1, `:method GET` and `user-agent` by relative index 0.
fn h2load_dynamic_request() -> Vec<u8> {
    let mut section = vec![0x03, 0x00, 0x51, 18];
    section.extend_from_slice(b"/baseline2?a=1&b=1");
    section.extend_from_slice(&[0xd7, 0x81, 0xd1, 0x80]);
    frame(FrameType::HEADERS, &section)
}

const H2LOAD_REQUEST: &[(&str, &str)] = &[
    (":path", "/baseline2?a=1&b=1"),
    (":scheme", "https"),
    (":authority", "localhost:8443"),
    (":method", "GET"),
    ("user-agent", "h2load nghttp2/1.69.0"),
];

/// Pulls the decoder stream until it is idle, and returns the pushes it made.
fn pull_decoder<A: OwnedApplication>(h: &mut Harness<A>) -> (Vec<Poll<()>>, usize) {
    let mut polls = Vec::new();
    let mut pushes = 0;
    loop {
        let (poll, sink) = h.pull(server_uni(1), 16 << 10);
        polls.push(poll);
        pushes += sink.pushes;
        if poll.is_pending() || polls.len() > 8 {
            return (polls, pushes);
        }
    }
}

#[test]
fn an_nghttp3_shaped_connection_gets_one_decoder_write_per_phase() {
    let fixed = Plan {
        fixed: true,
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), fixed.clone());
    let decoder = server_uni(1);
    h.conn.take_stream_wakes();
    h.receive(
        client_uni(1),
        &encoder_stream(&[
            EncoderInstruction::SetDynamicTableCapacity(4096),
            static_name_insert(0, b"localhost:8443"),
            static_name_insert(95, b"h2load nghttp2/1.69.0"),
        ]),
        false,
    );
    assert_eq!(h.conn.take_stream_wakes(), vec![decoder]);
    let control_order = h.conn.get(server_uni(0)).order;
    assert_eq!(h.conn.get(decoder).order, control_order);
    // A push that sends every due byte returns Pending, so the stream waits for its waker.
    assert_eq!(pull_decoder(&mut h), (vec![Poll::Pending], 1));
    // The stream type, then an Insert Count Increment of 2.
    assert_eq!(h.conn.get(decoder).sent, [0x03, 0x02]);

    let mut literal = Harness::ready_with(H3ApplicationBuilder::new(), fixed);
    for index in 0..64 {
        h.receive(client_bidi(index), &h2load_dynamic_request(), true);
        literal.receive(client_bidi(index), &headers_frame(H2LOAD_REQUEST), true);
    }
    assert_eq!(h.closed(), None);
    assert_eq!(h.conn.take_stream_wakes(), vec![decoder]);
    assert_eq!(pull_decoder(&mut h), (vec![Poll::Pending], 1));
    // A Section Acknowledgment per request, in stream order: stream IDs 0 to 124 fit the 7-bit
    // prefix, and 128 to 252 continue in one more byte.
    let mut acks: Vec<u8> = (0..32).map(|index| 0x80 | (index * 4)).collect();
    for index in 32..64u8 {
        acks.extend([0xff, index * 4 - 127]);
    }
    assert_eq!(acks[..3], [0x80, 0x84, 0x88]);
    assert_eq!(acks[acks.len() - 2..], [0xff, 0x7d]);
    assert_eq!(h.conn.get(decoder).sent[2..], acks);
    assert_eq!(h.conn.stream_wakers.get(), 1);
    for index in 0..64 {
        assert_eq!(
            received_head(&h, client_bidi(index)),
            received_head(&literal, client_bidi(index))
        );
    }
}

#[test]
fn the_decoder_stream_is_a_critical_stream() {
    let inserts = encoder_stream(&[
        EncoderInstruction::SetDynamicTableCapacity(4096),
        static_name_insert(0, b"localhost:8443"),
        static_name_insert(95, b"h2load nghttp2/1.69.0"),
    ]);
    let decoder = server_uni(1);
    let edges = [
        StreamReady::Stopped {
            code: app(H3ErrorCode::NO_ERROR.as_u64()),
        },
        StreamReady::Reset {
            code: app(H3ErrorCode::NO_ERROR.as_u64()),
            final_size: 0,
        },
        StreamReady::Closed,
    ];
    for edge in edges {
        let mut h = Harness::ready();
        h.receive(client_uni(1), &inserts, false);
        assert!(h.conn.streams.contains_key(&decoder));
        h.ready_edge(decoder, edge);
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::CLOSED_CRITICAL_STREAM.as_u64()),
            "{edge:?}"
        );
    }

    // At the peer's stream limit, opening waits for more streams.
    let mut h = Harness::ready();
    h.conn.uni_limit = 1;
    h.receive(client_uni(1), &inserts, false);
    h.poll_session();
    h.poll_session();
    assert!(!h.conn.streams.contains_key(&decoder));
    assert_eq!(h.conn.open_refusals, 1);
    h.conn.uni_limit = 2;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Uni });
    assert_eq!(h.conn.take_stream_wakes(), vec![decoder]);
    assert_eq!(pull_decoder(&mut h), (vec![Poll::Pending], 1));
    assert_eq!(h.conn.get(decoder).sent, [0x03, 0x02]);

    // A request reset before its head is cancelled on the decoder stream, only under a nonzero
    // maximum.
    for (builder, sent) in [
        (H3ApplicationBuilder::new(), Some(vec![0x03, 0x48])),
        (
            H3ApplicationBuilder::new().qpack_max_table_capacity(0),
            None,
        ),
    ] {
        let mut h = Harness::ready_with(builder, Plan::default());
        let id = client_bidi(2);
        h.receive(id, &[FrameType::HEADERS.as_u64() as u8], false);
        h.ready_edge(
            id,
            StreamReady::Reset {
                code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
                final_size: 1,
            },
        );
        pull_decoder(&mut h);
        assert_eq!(
            h.conn
                .streams
                .get(&decoder)
                .map(|stream| stream.sent.clone()),
            sent
        );
    }

    // A peer that withholds the decoder stream's credit while it keeps sending sections. From
    // stream ID 16,512 on, each Section Acknowledgment takes 4 bytes, so with the unsent stream
    // type and Insert Count Increment, the 16,384th acknowledgment passes 64 KiB.
    let mut h = Harness::ready_with(
        H3ApplicationBuilder::new(),
        Plan {
            fixed: true,
            ..Plan::default()
        },
    );
    h.receive(client_uni(1), &inserts, false);
    let first = 4128;
    let mut index = first;
    while h.closed().is_none() {
        assert!(index < first + 20_000, "the connection stays open");
        let id = client_bidi(index);
        h.conn.now += Duration::from_micros(1);
        h.receive(id, &h2load_dynamic_request(), true);
        h.ready_edge(id, StreamReady::Closed);
        h.conn.streams.remove(&id);
        index += 1;
    }
    assert_eq!(h.closed(), Some(H3ErrorCode::EXCESSIVE_LOAD.as_u64()));
    assert_eq!(index - first, 16_384);
    assert!(h.conn.get(decoder).sent.is_empty());
}

#[test]
fn decoder_stream_bytes_an_allowance_cuts_short_lead_the_next_push() {
    let mut h = Harness::ready();
    let decoder = server_uni(1);
    h.receive(
        client_uni(1),
        &encoder_stream(&[
            EncoderInstruction::SetDynamicTableCapacity(4096),
            static_name_insert(0, b"localhost:8443"),
            static_name_insert(95, b"h2load nghttp2/1.69.0"),
        ]),
        false,
    );
    // A 1-byte allowance takes the stream type, and the Insert Count Increment of 2 waits.
    let (poll, sink) = h.pull(decoder, 1);
    assert_eq!(
        (poll, sink.pushes, &sink.pushed[..]),
        (Poll::Ready(()), 1, &[0x03][..])
    );

    // Two requests add Section Acknowledgments while the stream is still ready, so its waker
    // does not fire. A 2-byte allowance takes the increment and the first acknowledgment.
    h.conn.take_stream_wakes();
    for index in 0..2 {
        h.receive(client_bidi(index), &h2load_dynamic_request(), true);
    }
    assert!(!h.conn.take_stream_wakes().contains(&decoder));
    let (poll, sink) = h.pull(decoder, 2);
    assert_eq!(
        (poll, sink.pushes, &sink.pushed[..]),
        (Poll::Ready(()), 1, &[0x02, 0x80][..])
    );

    // A third request: one push carries the rest of the earlier bytes and then its own
    // acknowledgment.
    h.receive(client_bidi(2), &h2load_dynamic_request(), true);
    let (poll, sink) = h.pull(decoder, 16 << 10);
    assert_eq!(
        (poll, sink.pushes, &sink.pushed[..]),
        (Poll::Pending, 1, &[0x84, 0x88][..])
    );
    assert_eq!(h.conn.get(decoder).sent, [0x03, 0x02, 0x80, 0x84, 0x88]);
}

#[test]
fn request_trailers_that_reference_the_dynamic_table_are_acknowledged() {
    let mut h = Harness::ready();
    let decoder = server_uni(1);
    let raw = |data| StringLiteral {
        huffman: false,
        data,
    };
    h.receive(
        client_uni(1),
        &encoder_stream(&[
            EncoderInstruction::SetDynamicTableCapacity(4096),
            EncoderInstruction::InsertWithLiteralName {
                name: raw(b"x-request-trailer"),
                value: raw(b"1"),
            },
        ]),
        false,
    );
    pull_decoder(&mut h);
    assert_eq!(h.conn.get(decoder).sent, [0x03, 0x01]);

    // Trailers with Required Insert Count 1 (encoded 2) and Base 1: the entry by relative
    // index 0.
    let id = client_bidi(3);
    let mut request = headers_frame(POST);
    request.extend_from_slice(&data_frame(b"body"));
    request.extend_from_slice(&frame(FrameType::HEADERS, &[0x02, 0x00, 0x80]));
    h.receive(id, &request, true);
    assert_eq!(h.closed(), None);
    assert_eq!(read_chunk(&mut h, id), (b"body".to_vec(), false));
    let Poll::Ready(Ok(event)) = h.read_body(id, 100) else {
        panic!("the trailers are ready");
    };
    assert!(event.eom());
    let HttpBodyEventKind::Trailers(trailers) = event.into_kind() else {
        panic!("expected trailers");
    };
    assert_eq!(trailers.get_single_or_empty("x-request-trailer"), b"1");

    // The trailer section is acknowledged for its request stream, ID 12.
    pull_decoder(&mut h);
    assert_eq!(h.conn.get(decoder).sent, [0x03, 0x01, 0x8c]);
}

#[test]
fn request_streams_abandoned_while_ingress_is_open_are_cancelled_on_the_decoder_stream() {
    /// Returns the instructions on the decoder stream after `abandon`, if the stream opened.
    fn cancellations(
        builder: H3ApplicationBuilder,
        abandon: impl FnOnce(&mut Harness),
    ) -> Option<Vec<u8>> {
        let mut h = Harness::ready_with(builder, Plan::default());
        abandon(&mut h);
        h.poll_session();
        pull_decoder(&mut h);
        let sent = &h.conn.streams.get(&server_uni(1))?.sent;
        assert_eq!(sent[0], 0x03);
        Some(sent[1..].to_vec())
    }
    let id = client_bidi(0);
    let upload = |h: &mut Harness| h.receive(id, &headers_frame(POST), false);
    let whole = |h: &mut Harness| h.receive(id, &headers_frame(GET), true);
    let reset = |h: &mut Harness| {
        h.ready_edge(
            id,
            StreamReady::Reset {
                code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
                final_size: 100,
            },
        );
    };
    let stopped = |h: &mut Harness| {
        h.ready_edge(
            id,
            StreamReady::Stopped {
                code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            },
        );
    };
    let new = H3ApplicationBuilder::new;
    let actual = vec![
        (
            "peer reset after the response",
            cancellations(new(), |h| {
                upload(h);
                h.pull_all(id, 1 << 20);
                reset(h);
            }),
        ),
        (
            "early response",
            cancellations(new(), |h| {
                upload(h);
                h.pull_all(id, 1 << 20);
            }),
        ),
        (
            "malformed head",
            cancellations(new(), |h| {
                h.receive(
                    id,
                    &headers_frame(&[(":scheme", "https"), (":authority", "a"), (":path", "/")]),
                    false,
                );
            }),
        ),
        (
            "peer stopped the response",
            cancellations(new(), |h| {
                upload(h);
                stopped(h);
            }),
        ),
        (
            "rejected",
            cancellations(new().max_concurrent_exchanges(1), |h| {
                upload(h);
                h.receive(client_bidi(1), &headers_frame(GET), true);
            }),
        ),
        (
            "peer reset after the whole request",
            cancellations(new(), |h| {
                whole(h);
                reset(h);
            }),
        ),
        (
            "peer stopped after the whole request",
            cancellations(new(), |h| {
                whole(h);
                stopped(h);
            }),
        ),
        (
            "early response under a zero maximum",
            cancellations(new().qpack_max_table_capacity(0), |h| {
                upload(h);
                h.pull_all(id, 1 << 20);
            }),
        ),
    ];
    let expected = vec![
        ("peer reset after the response", Some(vec![0x40])),
        ("early response", Some(vec![0x40])),
        ("malformed head", Some(vec![0x40])),
        ("peer stopped the response", Some(vec![0x40])),
        ("rejected", Some(vec![0x44])),
        ("peer reset after the whole request", None),
        ("peer stopped after the whole request", None),
        ("early response under a zero maximum", None),
    ];
    assert_eq!(actual, expected);
}

#[test]
fn unknown_frames_and_stream_types_are_ignored() {
    let mut h = Harness::ready();
    // PRIORITY_UPDATE (RFC 9218) is skipped as an unknown frame on the control stream.
    h.receive(
        client_uni(0),
        &frame(FrameType::new(0xf0700).unwrap(), b"\x00u=1"),
        false,
    );
    // A reserved stream type, and a WebTransport stream on a server that does not serve
    // WebTransport, are stopped and drained.
    for (index, header) in [
        (1, UniStreamHeader::Unknown(StreamType::grease(3))),
        (2, UniStreamHeader::WebTransport { session_id: 0 }),
    ] {
        let id = client_uni(index);
        let mut bytes = BytesMut::new();
        header.encode(&mut bytes).unwrap();
        bytes.extend_from_slice(b"ignored");
        h.receive(id, &bytes, false);
        assert_eq!(
            h.conn.get(id).stop_sending,
            Some(H3ErrorCode::STREAM_CREATION_ERROR.as_u64())
        );
        assert!(h.conn.get(id).readable.is_empty());
        h.receive(id, b"more", true);
        assert!(h.conn.get(id).readable.is_empty());
    }
    // Reserved frame types around a request's frames are skipped.
    let id = client_bidi(0);
    let grease = |n| frame(FrameType::grease(n), b"grease");
    let request = [
        grease(1),
        headers_frame(POST),
        grease(2),
        data_frame(b"abc"),
        frame(FrameType::new(0x2a).unwrap(), b""),
        data_frame(b"def"),
        grease(3),
    ]
    .concat();
    h.receive(id, &request, true);
    assert_eq!(h.closed(), None);
    assert_eq!(read_all(&mut h, id), (b"abcdef".to_vec(), None));
    h.poll_session();
    assert_eq!(h.conn.get(id).consumed, request.len() as u64);
    h.pull_all(id, 1 << 20);
    assert_eq!(body_of(&h.response(id)), b"hello");
}

#[test]
fn frame_legality_follows_the_codec() {
    let settings = {
        let mut out = BytesMut::new();
        Frame::Settings(Settings::new()).encode(&mut out).unwrap();
        out.to_vec()
    };
    let cases: Vec<(&str, Vec<u8>, bool, u64)> = vec![
        (
            "DATA before HEADERS",
            data_frame(b"x"),
            false,
            H3ErrorCode::FRAME_UNEXPECTED.as_u64(),
        ),
        (
            "SETTINGS on a request stream",
            settings,
            false,
            H3ErrorCode::FRAME_UNEXPECTED.as_u64(),
        ),
        (
            "HTTP/2 frame type",
            // PRIORITY (0x02), with an empty payload.
            vec![0x02, 0x00],
            false,
            H3ErrorCode::FRAME_UNEXPECTED.as_u64(),
        ),
        (
            "HEADERS after trailers",
            [
                headers_frame(POST),
                headers_frame(&[("x", "1")]),
                headers_frame(&[("y", "2")]),
            ]
            .concat(),
            false,
            H3ErrorCode::FRAME_UNEXPECTED.as_u64(),
        ),
        (
            "DATA after trailers",
            [
                headers_frame(POST),
                headers_frame(&[("x", "1")]),
                data_frame(b"z"),
            ]
            .concat(),
            false,
            H3ErrorCode::FRAME_UNEXPECTED.as_u64(),
        ),
        (
            "FIN inside a frame",
            [headers_frame(POST), data_frame(b"abc")[..3].to_vec()].concat(),
            true,
            H3ErrorCode::FRAME_ERROR.as_u64(),
        ),
    ];
    for (name, bytes, fin, code) in cases {
        let mut h = Harness::ready();
        h.receive(client_bidi(0), &bytes, fin);
        assert_eq!(h.closed(), Some(code), "{name}");
    }

    // A FIN before the request head is a stream error.
    let mut h = Harness::ready();
    let id = client_bidi(0);
    h.receive(id, &[], true);
    assert_eq!(
        h.conn.get(id).reset,
        Some(H3ErrorCode::REQUEST_INCOMPLETE.as_u64())
    );
    assert_eq!(h.closed(), None);
}

/// Reads the application's request body to its end: the data and any trailers.
fn read_all<A: OwnedApplication>(
    h: &mut Harness<A>,
    id: StreamId,
) -> (Vec<u8>, Option<Vec<(String, String)>>) {
    let mut data = Vec::new();
    loop {
        let Poll::Ready(Ok(event)) = h.read_body(id, 1 << 20) else {
            panic!("the body is readable to its end");
        };
        let eom = event.eom();
        match event.into_kind() {
            HttpBodyEventKind::Body(body) => {
                data.extend(body.segments().flat_map(|segment| segment.to_vec()));
            }
            HttpBodyEventKind::Trailers(trailers) => {
                let mut fields = Vec::new();
                trailers.for_each(|name, value| {
                    fields.push((
                        String::from_utf8(name.to_vec()).unwrap(),
                        String::from_utf8(value.to_vec()).unwrap(),
                    ));
                });
                return (data, Some(fields));
            }
            _ => panic!("unexpected body event"),
        }
        if eom {
            return (data, None);
        }
        h.poll_session();
    }
}

#[test]
fn request_split_at_every_byte_boundary() {
    let request = [
        headers_frame(
            &[
                POST,
                &[
                    ("content-length", "11"),
                    ("cookie", "a=1"),
                    ("cookie", "b=2"),
                ],
            ]
            .concat(),
        ),
        frame(FrameType::grease(7), b"pad"),
        data_frame(b"hello "),
        data_frame(b"world"),
        headers_frame(&[("x-trailer", "t")]),
    ]
    .concat();
    let check = |h: &mut Harness, id: StreamId, split: &str| {
        assert_eq!(h.closed(), None, "{split}");
        assert_eq!(
            h.log()[..2],
            [Ev::New(1), Ev::Request { id: 1, eom: false }],
            "{split}"
        );
        let (method, url, fields) = received_head(h, id);
        assert_eq!(
            (method.as_str(), url.as_str()),
            ("POST", "/upload"),
            "{split}"
        );
        assert_eq!(field(&fields, "Cookie"), Some("a=1; b=2"), "{split}");
        assert_eq!(
            read_all(h, id),
            (
                b"hello world".to_vec(),
                Some(vec![("x-trailer".to_owned(), "t".to_owned())])
            ),
            "{split}"
        );
        h.poll_session();
        assert_eq!(h.conn.get(id).consumed, request.len() as u64, "{split}");
    };
    let id = client_bidi(0);
    for at in 1..request.len() {
        let mut h = Harness::ready();
        h.receive(id, &request[..at], false);
        h.receive(id, &request[at..], true);
        check(&mut h, id, &format!("split at {at}"));
    }
    // One byte at a time.
    let mut h = Harness::ready();
    for byte in &request {
        h.receive(id, std::slice::from_ref(byte), false);
    }
    h.receive(id, &[], true);
    check(&mut h, id, "byte by byte");
}

// ---------------------------------------------------------------------------------------------
// Response scheduling and limits.

#[test]
fn suspend_parks_the_stream_until_resumed() {
    let gate = Gate::default();
    let plan = Plan {
        suspend: Some(gate.clone()),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), true);
    h.conn.take_stream_wakes();
    assert!(h.pull(id, 1 << 20).0.is_pending(), "the body is suspended");
    let parts = h.response(id);
    assert!(matches!(parts.as_slice(), [Part::Headers(_)]), "{parts:?}");
    assert!(!h.conn.get(id).finished);
    let wakes = h.conn.take_stream_wakes();
    assert!(
        wakes.is_empty(),
        "the stream waits for the resume without a wake: {wakes:?}"
    );

    gate.open();
    assert_eq!(
        h.conn.take_stream_wakes(),
        vec![id],
        "resuming wakes the stream"
    );
    assert!(h.pull(id, 1 << 20).0.is_ready());
    assert_eq!(body_of(&h.response(id)), b"hello");
    assert!(h.conn.get(id).finished);
}

#[test]
fn the_call_that_stages_the_head_of_a_pending_body_returns_pending() {
    let gate = Gate::default();
    let plan = Plan {
        body_gate: Some(gate.clone()),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), true);
    h.conn.take_stream_wakes();
    // The call that stages the head returns Pending: the waiting body poll registered the waker.
    assert_eq!(h.pull_all(id, 1 << 20), 0, "Ready calls before Pending");
    let parts = h.response(id);
    assert!(matches!(parts.as_slice(), [Part::Headers(_)]), "{parts:?}");
    let wakes = h.conn.take_stream_wakes();
    assert!(
        wakes.is_empty(),
        "the stream waits for the body without a wake: {wakes:?}"
    );

    gate.open();
    assert_eq!(h.conn.take_stream_wakes(), vec![id]);
    h.pull_all(id, 1 << 20);
    assert_eq!(body_of(&h.response(id)), b"hello");
    assert!(h.conn.get(id).finished);
}

#[test]
fn poll_without_progress_wakes_its_stream_again() {
    let plan = Plan {
        empty_events: 40,
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), true);
    assert!(h.pull(id, 1 << 20).0.is_ready(), "the head goes out");
    h.conn.take_stream_wakes();

    // A call that meets only empty events returns without progress and wakes its stream again,
    // since the stream would otherwise wait for a wake that was never registered.
    assert!(h.pull(id, 1 << 20).0.is_pending());
    assert_eq!(h.conn.take_stream_wakes(), vec![id]);
    for _ in 0..4 {
        let _ = h.pull(id, 1 << 20);
    }
    assert!(h.conn.get(id).finished);
    assert_eq!(body_of(&h.response(id)), b"hello");
}

#[test]
fn priority_header_sets_the_stream_order() {
    let mut h = Harness::ready();
    let urgent = client_bidi(0);
    h.receive(
        urgent,
        &headers_frame(&[GET, &[("priority", "u=1, i")]].concat()),
        true,
    );
    let order = h
        .conn
        .get(urgent)
        .order
        .expect("the order is set at delivery");
    assert_eq!(
        (order.class, order.urgency, order.incremental),
        (1, 1, true)
    );

    let plain = client_bidi(1);
    h.receive(plain, &headers_frame(GET), true);
    let order = h.conn.get(plain).order.unwrap();
    assert_eq!(
        (order.class, order.urgency, order.incremental),
        (1, 3, false)
    );
}

#[test]
fn priority_header_follows_rfc9218() {
    // (field lines, urgency, incremental)
    let cases: [(&[&str], u8, bool); 10] = [
        (&["i=?1, u=1"], 1, true),
        (&["i, u=2"], 2, true),
        // Out-of-range values and values of another type are ignored, not the whole field.
        (&["u=9, i"], 3, true),
        (&["u=1, i=1"], 1, false),
        (&["u=a, i=?1"], 3, true),
        // Parameters and unknown members, including inner lists, are ignored.
        (&["u=1;x=2, i;y, z=(a \"b\" 3), w=:AAEC:"], 1, true),
        // The last of duplicate members counts, across field lines too.
        (&["u=1, u=6"], 6, false),
        (&["u=1", "u=5, i"], 5, true),
        // A value that does not parse leaves the defaults.
        (&["u=1, i,"], 3, false),
        (&["u=1 i"], 3, false),
    ];
    for (lines, urgency, incremental) in cases {
        let mut h = Harness::ready();
        let id = client_bidi(0);
        let fields: Vec<(&str, &str)> = GET
            .iter()
            .copied()
            .chain(lines.iter().map(|line| ("priority", *line)))
            .collect();
        h.receive(id, &headers_frame(&fields), true);
        let order = h.conn.get(id).order.expect("the order is set at delivery");
        assert_eq!(
            (order.class, order.urgency, order.incremental),
            (1, urgency, incremental),
            "{lines:?}"
        );
    }
}

#[test]
fn informational_response_precedes_the_final_head() {
    let plan = Plan {
        informational: true,
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), true);
    h.pull_all(id, 1 << 20);
    let parts = h.response(id);
    let [Part::Headers(early), Part::Headers(head), Part::Data(_)] = parts.as_slice() else {
        panic!("expected 103, 200 and the body: {parts:?}");
    };
    assert_eq!(field(early, ":status"), Some("103"));
    assert_eq!(field(head, ":status"), Some("200"));
}

#[test]
fn concurrent_exchange_limit_rejects_streams() {
    let gate = Gate::default();
    let plan = Plan {
        head_gate: Some(gate.clone()),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(
        H3ApplicationBuilder::new().max_concurrent_exchanges(1),
        plan,
    );
    h.receive(client_bidi(0), &headers_frame(GET), true);
    h.receive(client_bidi(1), &headers_frame(GET), true);
    let rejected = Some(H3ErrorCode::REQUEST_REJECTED.as_u64());
    assert_eq!(h.conn.get(client_bidi(1)).reset, rejected);
    // The transport refuses STOP_SENDING once the FIN has arrived.
    assert_eq!(h.conn.get(client_bidi(1)).stop_sending, None);
    assert!(!h.log().contains(&Ev::New(5)));

    gate.open();
    h.pull_all(client_bidi(0), 1 << 20);
    h.poll_session();
    h.receive(client_bidi(2), &headers_frame(GET), true);
    assert!(h.log().contains(&Ev::New(9)));
    assert_eq!(h.conn.get(client_bidi(2)).reset, None);
}

#[test]
fn builder_rejects_unusable_limits() {
    let build = |builder: H3ApplicationBuilder| {
        builder
            .build(Host::tokio(), |_| Ok(TestApp::default()))
            .err()
    };
    assert!(build(H3ApplicationBuilder::new().max_concurrent_exchanges(0)).is_some());
    assert!(build(H3ApplicationBuilder::new().request_body_buffer(0)).is_some());
    assert!(build(H3ApplicationBuilder::new().max_field_section_size(0)).is_some());
    let too_few_uni = mvfstr_proto::TransportConfig::builder()
        .max_streams_uni(2)
        .build()
        .unwrap();
    assert!(build(H3ApplicationBuilder::new().transport(too_few_uni)).is_some());
    assert!(build(H3ApplicationBuilder::new()).is_none());
}

#[test]
fn response_failure_resets_the_stream() {
    let plan = Plan {
        fail: true,
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(POST), false);
    assert!(h.pull(id, 1 << 20).0.is_pending());
    h.poll_session();
    // RFC 9114 uses H3_REQUEST_CANCELLED for a response abandoned after partial processing.
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!(h.conn.get(id).reset, cancelled);
    assert_eq!(h.conn.get(id).stop_sending, cancelled);
    assert_eq!(
        h.log()[2..],
        [Ev::Cancel {
            id: 1,
            code: HttpErrorCode::INTERNAL_ERROR,
            peer: false
        }]
    );
    assert!(h.pull(id, 1 << 20).0.is_pending());
}

#[test]
fn tunnel_failure_resets_with_connect_error() {
    // In RFC 9114, an error in a tunnel's TCP connection is a stream error of type
    // H3_CONNECT_ERROR.
    let plan = Plan {
        body_failure: Some(HttpErrorCode::CONNECT_ERROR),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let reset_with = |h: &mut Harness, index: u64, request: &[(&str, &str)]| {
        let id = client_bidi(index);
        h.receive(id, &headers_frame(request), false);
        assert!(h.pull(id, 1 << 20).0.is_pending());
        h.poll_session();
        let stream = h.conn.get(id);
        assert_eq!(stream.reset, stream.stop_sending);
        stream.reset
    };
    let connect_error = Some(H3ErrorCode::CONNECT_ERROR.as_u64());
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    assert_eq!(reset_with(&mut h, 0, CONNECT), connect_error);
    assert_eq!(
        h.log()[2..],
        [Ev::Cancel {
            id: 1,
            code: HttpErrorCode::CONNECT_ERROR,
            peer: false
        }]
    );

    // Only a tunnel has a TCP connection to report: other failures keep H3_REQUEST_CANCELLED.
    assert_eq!(reset_with(&mut h, 1, POST), cancelled);
    h.app.0.borrow_mut().plan.body_failure = Some(HttpErrorCode::INTERNAL_ERROR);
    assert_eq!(reset_with(&mut h, 2, CONNECT), cancelled);
}

#[test]
fn tiny_allowance_splits_frames_across_polls() {
    let plan = Plan {
        body: Bytes::from_static(b"a body longer than the allowance"),
        trailers: Some(vec![("x-done", "1")]),
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(GET), true);
    let mut calls = 0;
    while h.pull(id, [1, 2, 3][calls % 3]).0.is_ready() {
        calls += 1;
        assert!(calls < 1000);
    }
    assert!(h.conn.get(id).finished);
    let parts = h.response(id);
    assert_eq!(body_of(&parts), b"a body longer than the allowance");
    assert_eq!(
        parts.last(),
        Some(&Part::Headers(vec![("x-done".to_owned(), "1".to_owned())]))
    );
}

// ---------------------------------------------------------------------------------------------
// Fixed responses staged at delivery.

const FIXED_BODY: &[u8] = b"fixed response!";

/// A plan whose exchanges report that they hold their whole response, with `body`.
fn fixed(body: Bytes) -> Plan {
    Plan {
        fixed: true,
        body,
        ..Plan::default()
    }
}

/// Delivers `request` and its FIN to a new stream at the stream's Opened edge, as when they arrive
/// together.
fn open_with_fin<A: OwnedApplication>(h: &mut Harness<A>, id: StreamId, request: &[u8]) {
    h.conn.receive(id, request);
    h.conn.get(id).peer_finished = true;
    h.ready_edge(id, StreamReady::Opened);
}

/// Serves a GET with its FIN to an application that does not report a fixed response, through
/// the stream's wake and one `poll_send`, and returns what the stream staged and whether its FIN
/// is staged.
fn pulled(body: Bytes) -> (Vec<u8>, bool) {
    let plan = Plan {
        body,
        ..Plan::default()
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    open_with_fin(&mut h, id, &headers_frame(GET));
    assert_eq!(h.conn.take_stream_wakes(), [id]);
    assert!(h.pull(id, 1 << 20).0.is_ready());
    let stream = h.conn.get(id);
    (stream.sent.clone(), stream.finished)
}

#[test]
fn a_fixed_response_is_staged_while_its_request_is_delivered() {
    let plan = fixed(Bytes::from_static(FIXED_BODY));
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    open_with_fin(&mut h, id, &headers_frame(GET));
    let parts = h.response(id);
    let [Part::Headers(head), Part::Data(body)] = parts.as_slice() else {
        panic!("expected HEADERS and DATA when the Opened callback returns: {parts:?}");
    };
    assert_eq!(field(head, ":status"), Some("200"));
    assert_eq!(body, FIXED_BODY);
    assert!(h.conn.get(id).finished, "the FIN is staged");
    assert_eq!(h.conn.stream_wakers.get(), 0, "no stream waker is made");
    assert!(h.conn.take_stream_wakes().is_empty(), "no wake fires");
    assert_eq!(
        h.log(),
        [
            Ev::New(1),
            Ev::Request { id: 1, eom: true },
            Ev::ResponseComplete(1),
            Ev::Complete(1)
        ]
    );
}

#[test]
fn inline_and_pulled_responses_stage_the_same_bytes() {
    let body = Bytes::from_static(FIXED_BODY);
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), fixed(body.clone()));
    let id = client_bidi(0);
    open_with_fin(&mut h, id, &headers_frame(GET));
    let stream = h.conn.get(id);
    let inline = (stream.sent.clone(), stream.finished);
    let pulled = pulled(body);
    assert!(pulled.1, "the pulled response ends");
    assert_eq!(inline, pulled);
}

/// Counts the allocations of a fixed-response GET from its stream's Opened edge until its
/// exchange retires. A stream wake it fires is polled as the driver polls it, with a waker the
/// driver makes for the stream. The fake's buffers are reserved beforehand, so only the session,
/// the application and the wakers allocate.
#[test]
fn allocations_of_a_fixed_response_from_accept_to_retire() {
    // The shared header-name table is initialized outside the per-request count.
    let _ = HttpCommonHeaders::name(
        HttpHeaderCode::ContentType,
        HttpCommonHeaderTable::Lowercase,
    );
    let plan = fixed(Bytes::from_static(FIXED_BODY));
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.conn.receive(id, &headers_frame(GET));
    let stream = h.conn.get(id);
    stream.peer_finished = true;
    stream.sent.reserve(256);
    h.conn.stream_wakes.lock().unwrap().reserve(4);
    let mut sink = FakeSink::new(1 << 20);
    sink.pushed.reserve(256);
    sink.parts.reserve(4);
    let allocations = count_allocations(|| {
        h.ready_edge(id, StreamReady::Opened);
        for woken in h.conn.take_stream_wakes() {
            let waker = h.conn.stream_waker_for(woken);
            let mut cx = Context::from_waker(&waker);
            let _ = h.session.core.poll_send(&mut cx, woken, &mut sink);
        }
    });
    let stream = h.conn.get(id);
    stream.sent.extend_from_slice(&sink.pushed);
    stream.finished |= sink.finished;
    assert!(stream.finished);
    assert_eq!(body_of(&h.response(id)), FIXED_BODY);
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
    match allocations {
        Some(allocations) => {
            eprintln!("{allocations} allocations from accept to retire");
            // The wake path also makes the stream waker it fires and the waker the driver polls
            // with: 26 allocations.
            assert_eq!(allocations, 24);
        }
        None => eprintln!("the allocation count needs a statically linked std"),
    }
}

#[test]
fn a_fixed_body_over_sixteen_kib_is_woken() {
    let mut h = Harness::ready_with(
        H3ApplicationBuilder::new(),
        fixed(Bytes::from(vec![b'a'; 16_384])),
    );
    let at_cap = client_bidi(0);
    open_with_fin(&mut h, at_cap, &headers_frame(GET));
    assert!(h.conn.get(at_cap).finished, "a 16,384 B body is staged");
    assert_eq!(body_of(&h.response(at_cap)).len(), 16_384);
    assert!(h.conn.take_stream_wakes().is_empty());

    h.app.0.borrow_mut().plan.body = Bytes::from(vec![b'b'; 16_385]);
    let over = client_bidi(1);
    open_with_fin(&mut h, over, &headers_frame(GET));
    assert!(
        h.conn.get(over).sent.is_empty(),
        "nothing is staged at delivery"
    );
    assert_eq!(h.conn.take_stream_wakes(), [over]);
    assert_eq!(h.conn.stream_wakers.get(), 1);
    assert!(h.pull(over, 1 << 20).0.is_ready());
    assert!(h.conn.get(over).finished);
    assert_eq!(body_of(&h.response(over)), vec![b'b'; 16_385]);
}

#[test]
fn connect_and_handled_responses_keep_the_wake() {
    // A CONNECT whose exchange reports a fixed response, and an exchange that reports none.
    let cases: [(&str, bool, &[(&str, &str)], bool); 2] = [
        ("CONNECT", true, CONNECT, false),
        ("handled", false, GET, true),
    ];
    for (name, reports, request, fin) in cases {
        let plan = Plan {
            fixed: reports,
            ..Plan::default()
        };
        let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
        let id = client_bidi(0);
        h.receive(id, &headers_frame(request), fin);
        assert!(h.conn.get(id).sent.is_empty(), "{name}: nothing staged");
        assert_eq!(h.conn.take_stream_wakes(), [id], "{name}: one wake");
        assert_eq!(h.conn.stream_wakers.get(), 1, "{name}");
        assert!(h.pull(id, 1 << 20).0.is_ready(), "{name}");
        assert!(
            h.conn.get(id).finished,
            "{name}: one poll ends the response"
        );
        let parts = h.response(id);
        let [Part::Headers(head), Part::Data(body)] = parts.as_slice() else {
            panic!("{name}: expected HEADERS and DATA: {parts:?}");
        };
        assert_eq!(field(head, ":status"), Some("200"), "{name}");
        assert_eq!(body, b"hello", "{name}");
        assert!(h.conn.take_stream_wakes().is_empty(), "{name}");
    }
}

#[test]
fn a_stream_polled_before_delivery_is_woken_not_staged() {
    let plan = fixed(Bytes::from_static(FIXED_BODY));
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    h.receive(id, &[], false);
    assert!(h.pull(id, 1 << 20).0.is_pending(), "no request yet");
    h.receive(id, &headers_frame(GET), true);
    assert!(
        h.conn.get(id).sent.is_empty(),
        "nothing is staged at delivery"
    );
    assert_eq!(
        h.conn.take_stream_wakes(),
        [id],
        "the registered waker fires"
    );
    assert_eq!(h.conn.stream_wakers.get(), 0);
    assert!(h.pull(id, 1 << 20).0.is_ready());
    assert!(h.conn.get(id).finished);
    assert_eq!(body_of(&h.response(id)), FIXED_BODY);
}

#[test]
fn fixed_responses_past_the_phase_bound_are_woken() {
    // Each response staged at delivery is charged at least 16 KiB against 1 MiB per phase.
    let plan = fixed(Bytes::from_static(FIXED_BODY));
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    for index in 0..64 {
        let id = client_bidi(index);
        open_with_fin(&mut h, id, &headers_frame(GET));
        assert!(
            h.conn.get(id).finished,
            "stream {index} is staged at delivery"
        );
    }
    assert!(h.conn.take_stream_wakes().is_empty());
    assert_eq!(h.conn.stream_wakers.get(), 0);

    let woken = client_bidi(64);
    open_with_fin(&mut h, woken, &headers_frame(GET));
    assert!(h.conn.get(woken).sent.is_empty(), "the 65th is not staged");
    assert_eq!(h.conn.take_stream_wakes(), [woken]);
    assert_eq!(h.conn.stream_wakers.get(), 1);
    assert!(h.pull(woken, 1 << 20).0.is_ready());
    assert!(h.conn.get(woken).finished);
    assert_eq!(body_of(&h.response(woken)), FIXED_BODY);

    h.conn.now += Duration::from_millis(1);
    let next = client_bidi(65);
    open_with_fin(&mut h, next, &headers_frame(GET));
    assert!(
        h.conn.get(next).finished,
        "a new phase stages at delivery again"
    );
    assert!(h.conn.take_stream_wakes().is_empty());
}

#[test]
fn fixed_responses_are_charged_the_bytes_they_stage() {
    // A response staged at delivery is charged the bytes it staged when they pass 16 KiB, so
    // responses with large heads reach the phase's 1 MiB bound in fewer than 64 stagings.
    static PAD: [u8; 16 << 10] = [b'z'; 16 << 10];
    let pad = std::str::from_utf8(&PAD).unwrap();
    let plan = Plan {
        headers: vec![("x-pad", pad)],
        ..fixed(Bytes::from(vec![b'a'; 16 << 10]))
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    open_with_fin(&mut h, client_bidi(0), &headers_frame(GET));
    let size = h.conn.get(client_bidi(0)).sent.len();
    // Each staging that starts below 1 MiB goes ahead.
    let staged = (1usize << 20).div_ceil(size) as u64;
    assert!(staged < 64, "{size} B per response");
    for index in 1..staged {
        let id = client_bidi(index);
        open_with_fin(&mut h, id, &headers_frame(GET));
        assert!(
            h.conn.get(id).finished,
            "stream {index} is staged at delivery"
        );
    }
    assert!(h.conn.take_stream_wakes().is_empty());
    let woken = client_bidi(staged);
    open_with_fin(&mut h, woken, &headers_frame(GET));
    assert!(
        h.conn.get(woken).sent.is_empty(),
        "stream {staged} is not staged"
    );
    assert_eq!(h.conn.take_stream_wakes(), [woken]);
}

#[test]
fn a_fixed_response_cut_short_finishes_after_its_wake() {
    let body = Bytes::from_static(FIXED_BODY);
    let (expected, _) = pulled(body.clone());
    // The DATA frame's type and length take a byte each.
    let data = 2 + FIXED_BODY.len();
    let head = expected.len() - data;
    // A stream that cannot take the body's DATA frame whole stages nothing at delivery, and one
    // that takes the DATA frame but not the whole response stages the HEADERS alone, so the body
    // is polled with the pulled path's allowance and its DATA frame is not cut shorter. Each case
    // is a stream capacity and the bytes it stages at delivery.
    let cases = [
        (head + 4, 0, "ends inside the DATA frame"),
        (3, 0, "ends inside the HEADERS frame"),
        (data - 1, 0, "a byte short of the DATA frame"),
        (data, head, "takes the DATA frame alone"),
        (head + data - 1, head, "a byte short of the response"),
    ];
    for (capacity, at_delivery, name) in cases {
        let mut h = Harness::ready_with(H3ApplicationBuilder::new(), fixed(body.clone()));
        let id = client_bidi(0);
        h.conn.receive(id, &headers_frame(GET));
        let stream = h.conn.get(id);
        stream.peer_finished = true;
        stream.capacity = capacity;
        h.ready_edge(id, StreamReady::Opened);
        let staged = h.conn.get(id).sent.clone();
        assert!(!h.conn.get(id).finished, "{name}");
        assert_eq!(h.conn.take_stream_wakes(), [id], "{name}: one wake");
        assert_eq!(h.conn.stream_wakers.get(), 1, "{name}");

        assert!(h.pull(id, 1 << 20).0.is_ready(), "{name}");
        let stream = h.conn.get(id);
        assert_eq!(
            stream.sent, expected,
            "{name}: the pulled bytes, none twice"
        );
        assert!(stream.finished, "{name}");
        assert_eq!(
            staged,
            expected[..at_delivery],
            "{name}: staged at delivery"
        );
        assert_eq!(
            h.log()[2..],
            [Ev::ResponseComplete(1), Ev::Complete(1)],
            "{name}"
        );
    }

    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), fixed(body));
    let id = client_bidi(0);
    h.conn.receive(id, &headers_frame(GET));
    let stream = h.conn.get(id);
    stream.peer_finished = true;
    stream.capacity = expected.len();
    h.ready_edge(id, StreamReady::Opened);
    let stream = h.conn.get(id);
    assert_eq!(stream.sent, expected, "a capacity of the whole response");
    assert!(stream.finished);
    assert!(h.conn.take_stream_wakes().is_empty());
}

#[test]
fn an_inline_response_computes_the_allowance_once() {
    let body = Bytes::from_static(FIXED_BODY);
    let expected = pulled(body.clone());
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), fixed(body.clone()));
    let id = client_bidi(0);
    open_with_fin(&mut h, id, &headers_frame(GET));
    let inline = h.conn.get(id);
    assert_eq!(
        (inline.sent.clone(), inline.finished),
        expected,
        "at delivery"
    );

    // A response that the session's poll stages through a stream sink over the stream.
    let plan = Plan {
        body,
        ..Plan::default()
    };
    let mut p = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    open_with_fin(&mut p, id, &headers_frame(GET));
    assert_eq!(p.conn.take_stream_wakes(), [id]);
    let waker = p.conn.stream_waker_for(id);
    let mut cx = Context::from_waker(&waker);
    let now = p.conn.now;
    let mut sink = StreamSink::new(p.conn.get(id), now);
    assert!(p.session.core.poll_send(&mut cx, id, &mut sink).is_ready());
    p.session.core.check_exchanges();
    let polled = p.conn.get(id);
    assert_eq!((polled.sent.clone(), polled.finished), expected, "polled");
    assert_eq!(
        [h.conn.get(id).computations.get(), polled.computations.get()],
        [1, 1],
        "allowance computations of a response staged at delivery and of one polled through a \
         stream sink"
    );
}

#[test]
fn a_stream_sink_reads_the_allowance_once_and_offers_none_after_its_finish() {
    let mut conn = FakeConn::new();
    let id = client_bidi(0);
    conn.receive(id, b"");
    conn.get(id).capacity = 100;
    let now = conn.now;
    let mut sink = StreamSink::new(conn.get(id), now);
    assert_eq!(sink.allowance(), 100);
    sink.push(Bytes::from_static(b"0123456789"))
        .expect("within the allowance");
    assert_eq!(sink.allowance(), 90);
    sink.finish().expect("the stream is open");
    assert_eq!(sink.allowance(), 0, "a finished stream takes no bytes");
    assert_eq!(
        sink.push(Bytes::from_static(b"x")),
        Err(SinkError::Closed),
        "a push after the finish"
    );
    let stream = conn.get(id);
    assert_eq!(stream.computations.get(), 1, "allowance computations");
    assert_eq!(stream.sent, b"0123456789");
    assert!(stream.finished);
}

#[test]
fn an_inline_response_error_resets_as_a_polled_one_does() {
    // HTTP/3 cannot carry 101, so encoding the fixed head fails.
    let plan = Plan {
        status: 101,
        ..fixed(Bytes::from_static(FIXED_BODY))
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let id = client_bidi(0);
    let wakes = h.conn.session_wakes();
    open_with_fin(&mut h, id, &headers_frame(GET));
    // The reset is queued as `poll_send` queues it, which wakes the session, and the callback
    // runs the queue before it returns.
    assert_eq!(h.conn.session_wakes(), wakes + 1);
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    let stream = h.conn.get(id);
    // The transport refuses STOP_SENDING once the FIN has arrived.
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, None));
    assert!(stream.sent.is_empty());
    assert!(h.conn.take_stream_wakes().is_empty(), "no wake fires");
    assert_eq!(h.conn.stream_wakers.get(), 0);
    assert_eq!(
        h.log()[2..],
        [Ev::Cancel {
            id: 1,
            code: HttpErrorCode::INTERNAL_ERROR,
            peer: false
        }]
    );
    assert!(h.pull(id, 1 << 20).0.is_pending());
}

// ---------------------------------------------------------------------------------------------
// Ingress bodies built only when something can use them.

/// Counts the allocations of the Opened edge of a stream whose `request` and FIN arrived together:
/// the exchange's admission, the read of its head and its delivery, which wakes the stream. The
/// fake's buffers are reserved beforehand, so only the session, the application and the stream
/// waker allocate.
fn allocations_at_open<A: OwnedApplication>(
    h: &mut Harness<A>,
    id: StreamId,
    request: &[u8],
) -> Option<usize> {
    h.conn.receive(id, request);
    h.conn.get(id).peer_finished = true;
    h.conn.stream_wakes.lock().unwrap().reserve(4);
    count_allocations(|| h.ready_edge(id, StreamReady::Opened))
}

/// Checks a census against its pinned count, where the count is observable.
fn assert_allocations(allocations: Option<usize>, expected: usize, what: &str) {
    match allocations {
        Some(allocations) => {
            eprintln!("{what}: {allocations} allocations");
            assert_eq!(allocations, expected, "{what}");
        }
        None => eprintln!("{what}: the allocation count needs a statically linked std"),
    }
}

#[test]
fn a_request_complete_at_its_headers_builds_no_ingress_body() {
    let mut h = Harness::skipping(Plan::default());
    let id = client_bidi(0);
    let allocations = allocations_at_open(&mut h, id, &headers_frame(GET));
    assert_eq!(h.log(), [Ev::New(1), Ev::Request { id: 1, eom: true }]);
    {
        let state = h.app.0.borrow();
        let body = state.requests[&http_id(id)].body.as_ref().unwrap();
        assert!(body.source().is_none(), "the body holds no source");
    }
    // An ingress body would add 2: its signals, which hold its credit cell, and its source state.
    assert_allocations(allocations, 10, "a GET with its FIN");

    h.pull_all(id, 1 << 20);
    assert_eq!(body_of(&h.response(id)), b"hello");
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);
}

#[test]
fn an_application_that_takes_the_completion_keeps_the_eager_body() {
    let mut h = Harness::ready();
    let id = client_bidi(0);
    let allocations = allocations_at_open(&mut h, id, &headers_frame(GET));
    assert_eq!(h.log(), [Ev::New(1), Ev::Request { id: 1, eom: true }]);
    {
        let state = h.app.0.borrow();
        let received = &state.requests[&http_id(id)];
        assert!(received.body.as_ref().unwrap().source().is_none());
        let completion = received.completion.as_ref().expect("the exchange took it");
        assert_eq!(
            completion.snapshot().map(Result::ok),
            Some(Some(h.conn.now)),
            "the completion resolves with the phase reading of the FIN"
        );
    }
    // The ingress body's signals and source state, and the completion's handle, are among these.
    assert_allocations(allocations, 13, "a GET with its FIN, completion taken");

    h.pull_all(id, 1 << 20);
    assert_eq!(body_of(&h.response(id)), b"hello");
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);

    // The head of a request whose body follows it is validated through the body built at
    // admission, which then carries the body: its completion stays pending until the FIN.
    let post = client_bidi(1);
    h.receive(post, &headers_frame(POST), false);
    h.receive(post, &data_frame(&[7; 10]), false);
    assert_eq!(
        h.log()[4..],
        [Ev::New(5), Ev::Request { id: 5, eom: false }]
    );
    let completion = h.app.0.borrow().requests[&http_id(post)]
        .completion
        .clone()
        .expect("the exchange took it");
    assert!(completion.snapshot().is_none(), "the body is open");
    h.receive(post, &data_frame(&[7; 10]), true);
    assert!(completion.snapshot().is_some_and(|outcome| outcome.is_ok()));
    assert_eq!(completion.body_bytes_received(), 20);
    assert_eq!(read_all(&mut h, post), (vec![7; 20], None));

    // A head followed by a bare FIN: the completion resolves at the FIN with its phase reading.
    let bare = client_bidi(2);
    h.receive(bare, &headers_frame(GET), false);
    let completion = h.app.0.borrow().requests[&http_id(bare)]
        .completion
        .clone()
        .expect("the exchange took it");
    assert!(completion.snapshot().is_none(), "the body is open");
    h.receive(bare, &[], true);
    assert_eq!(
        completion.snapshot().map(Result::ok),
        Some(Some(h.conn.now))
    );
}

#[test]
fn a_connect_builds_its_body_eagerly_at_the_head() {
    let mut h = Harness::skipping(Plan::default());
    let id = client_bidi(0);
    let request = [headers_frame(CONNECT), data_frame(b"tunnel")].concat();
    h.receive(id, &request, false);
    assert_eq!(h.log(), [Ev::New(1), Ev::Request { id: 1, eom: false }]);
    assert_eq!(read_chunk(&mut h, id), (b"tunnel".to_vec(), false));
    h.receive(id, &data_frame(b"!"), true);
    assert_eq!(read_chunk(&mut h, id), (b"!".to_vec(), true));

    // A CONNECT whose FIN came with its head builds its body all the same: the body's signals and
    // source state are among these.
    let mut h = Harness::skipping(Plan::default());
    let allocations = allocations_at_open(&mut h, id, &headers_frame(CONNECT));
    assert_eq!(h.log(), [Ev::New(1), Ev::Request { id: 1, eom: true }]);
    assert_allocations(allocations, 12, "a CONNECT with its FIN");
}

#[test]
fn a_head_without_fin_builds_the_body_at_the_head() {
    let mut h = Harness::skipping(Plan::default());
    let id = client_bidi(0);
    let head = headers_frame(POST);
    h.receive(id, &head, false);
    assert_eq!(h.log(), [Ev::New(1), Ev::Request { id: 1, eom: false }]);
    assert_eq!(h.conn.get(id).consumed, head.len() as u64);

    // The payload's credit returns through the body's credit cell as the consumer reads it.
    h.receive(id, &data_frame(&[7; 500]), true);
    h.poll_session();
    let overhead = head.len() as u64 + 3;
    assert_eq!(h.conn.get(id).consumed, overhead, "the payload is unread");
    let wakes = h.wakes();
    assert_eq!(read_chunk(&mut h, id), (vec![7; 500], true));
    assert!(h.wakes() > wakes, "consuming wakes the session");
    h.poll_session();
    assert_eq!(h.conn.get(id).consumed, overhead + 500);
    h.pull_all(id, 1 << 20);
    assert_eq!(body_of(&h.response(id)), b"hello");
    assert_eq!(h.log()[2..], [Ev::ResponseComplete(1), Ev::Complete(1)]);

    // A head followed by a bare FIN is delivered open, and the FIN ends its body.
    let bare = client_bidi(1);
    h.receive(bare, &headers_frame(GET), false);
    assert_eq!(
        h.log()[4..],
        [Ev::New(5), Ev::Request { id: 5, eom: false }]
    );
    h.receive(bare, &[], true);
    let Poll::Ready(Ok(event)) = h.read_body(bare, 100) else {
        panic!("the FIN ends the request body");
    };
    assert!(event.eom() && event.as_body().is_some_and(BufQueue::is_empty));

    // A body whose FIN arrived with its head is delivered with the body.
    let together = client_bidi(2);
    let request = [headers_frame(POST), data_frame(b"hello")].concat();
    open_with_fin(&mut h, together, &request);
    assert_eq!(
        h.log()[6..],
        [Ev::New(9), Ev::Request { id: 9, eom: false }]
    );
    assert_eq!(read_chunk(&mut h, together), (b"hello".to_vec(), true));
}

/// Resets a malformed head, with and without its FIN, and a stream that the peer resets before
/// its head, then serves a GET on the same connection.
fn cancel_before_the_head<A: OwnedApplication>(mut h: Harness<A>) -> Harness<A> {
    let malformed = headers_frame(&[(":method", "GET"), (":path", "/")]);
    let message_error = Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
    for (index, fin) in [(0, false), (1, true)] {
        let id = client_bidi(index);
        h.receive(id, &malformed, fin);
        let stream = h.conn.get(id);
        assert_eq!(stream.reset, message_error, "FIN {fin}");
        // The transport refuses STOP_SENDING once the FIN has arrived.
        let stop = if fin { None } else { message_error };
        assert_eq!(stream.stop_sending, stop, "FIN {fin}");
    }
    let reset = client_bidi(2);
    h.receive(reset, &[], false);
    h.ready_edge(
        reset,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            final_size: 0,
        },
    );
    assert_eq!(
        h.conn.get(reset).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    let cancel = |id, code, peer| Ev::Cancel { id, code, peer };
    assert_eq!(
        h.log(),
        [
            Ev::New(1),
            cancel(1, HttpErrorCode::MESSAGE_ERROR, false),
            Ev::New(5),
            cancel(5, HttpErrorCode::MESSAGE_ERROR, false),
            Ev::New(9),
            cancel(9, HttpErrorCode::CANCEL, true),
        ]
    );

    let next = client_bidi(3);
    h.receive(next, &headers_frame(GET), true);
    h.pull_all(next, 1 << 20);
    assert_eq!(body_of(&h.response(next)), b"hello");
    assert_eq!(h.closed(), None);
    h
}

#[test]
fn malformed_heads_and_resets_before_the_head_cancel_without_a_body() {
    in_each_edge_mode(|edges| {
        let h = cancel_before_the_head(
            Harness::hosting(H3ApplicationBuilder::new(), Plan::default(), SkipApp).ready_in(edges),
        );
        assert!(h.app.0.borrow().cancelled.is_empty());

        // An exchange that took its completion sees it resolve with the cancellation's error.
        let h = cancel_before_the_head(Harness::new().ready_in(edges));
        let state = h.app.0.borrow();
        for (id, code) in [
            (1, HttpErrorCode::MESSAGE_ERROR),
            (5, HttpErrorCode::MESSAGE_ERROR),
            (9, HttpErrorCode::CANCEL),
        ] {
            let outcome = state.cancelled[&id].snapshot().expect("it resolves");
            assert_eq!(
                outcome.err().map(|error| error.code()),
                Some(code),
                "stream {id}"
            );
        }
    });
}

/// Serves a request whose FIN came with its head `fields`, and returns how its stream was reset,
/// if it was, and the application's events.
fn complete_at_its_head<A: OwnedApplication>(
    mut h: Harness<A>,
    fields: &[(&str, &str)],
) -> (Option<u64>, Vec<Ev>) {
    let id = client_bidi(0);
    open_with_fin(&mut h, id, &headers_frame(fields));
    h.pull_all(id, 1 << 20);
    (h.conn.get(id).reset, h.log())
}

#[test]
fn content_length_cases_are_judged_alike_with_and_without_a_body() {
    let post = |extra: &[(&'static str, &'static str)]| [POST, extra].concat();
    let length = |value| ("content-length", value);
    let message_error = Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
    let cases = [
        ("zero", post(&[length("0")]), None),
        ("five", post(&[length("5")]), message_error),
        ("two equal", post(&[length("0"), length("0")]), None),
        (
            "two different",
            post(&[length("0"), length("5")]),
            message_error,
        ),
    ];
    for (name, fields, reset) in cases {
        let skipping = complete_at_its_head(Harness::skipping(Plan::default()), &fields);
        let taking = complete_at_its_head(Harness::ready(), &fields);
        assert_eq!(skipping, taking, "{name}");
        assert_eq!(skipping.0, reset, "{name}");
    }
}

#[test]
fn peer_reset_of_a_retired_exchange_cancels_nothing() {
    reset_retired_exchanges(Harness::ready());
    reset_retired_exchanges(Harness::skipping(Plan::default()));
}

/// Retires a GET complete at its head and a POST whose body is unread, then resets both streams
/// from the peer before their `Closed` edges.
fn reset_retired_exchanges<A: OwnedApplication>(mut h: Harness<A>) {
    let get = client_bidi(0);
    open_with_fin(&mut h, get, &headers_frame(GET));
    let post = client_bidi(1);
    let request = [headers_frame(POST), data_frame(&[7; 10])].concat();
    open_with_fin(&mut h, post, &request);
    h.pull_all(get, 1 << 20);
    h.pull_all(post, 1 << 20);
    let retired = [
        Ev::New(1),
        Ev::Request { id: 1, eom: true },
        Ev::New(5),
        Ev::Request { id: 5, eom: false },
        Ev::ResponseComplete(1),
        Ev::Complete(1),
        Ev::ResponseComplete(5),
        Ev::Complete(5),
    ];
    assert_eq!(h.log(), retired);

    for id in [get, post] {
        h.ready_edge(
            id,
            StreamReady::Reset {
                code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
                final_size: 100,
            },
        );
    }
    assert_eq!(h.log(), retired, "the resets cancel nothing");
    assert_eq!(read_chunk(&mut h, post), (vec![7; 10], true));
    for id in [get, post] {
        h.ready_edge(id, StreamReady::Closed);
    }
    assert_eq!(h.log(), retired);
    assert_eq!(h.closed(), None);
}

#[test]
fn a_session_dropped_before_the_head_ends_a_taken_completion_as_dropped() {
    let mut h = Harness::hosting(H3ApplicationBuilder::new(), Plan::default(), KeepApp);
    h.make_ready();
    let id = client_bidi(0);
    let head = headers_frame(POST);
    h.receive(id, &head[..head.len() - 1], false);
    assert_eq!(h.log(), [Ev::New(1)], "the head is incomplete");
    let app = h.app.clone();
    assert!(
        app.0.borrow().kept[&1].snapshot().is_none(),
        "it is pending"
    );

    // The session goes without a `Closed` edge, as when its connection is torn down. The body's
    // owner goes before its drain owner, which then stops the draining body as dropped.
    drop(h);
    let outcome = app.0.borrow().kept[&1].snapshot().expect("it resolves");
    assert_eq!(
        outcome.err().map(|error| error.code()),
        Some(HttpErrorCode::DROPPED)
    );
}

// ---------------------------------------------------------------------------------------------
// Exchanges by stream.

/// Returns the lookup work that `step` does.
fn census_of<A: OwnedApplication>(
    h: &mut Harness<A>,
    step: impl FnOnce(&mut Harness<A>),
) -> Census {
    let before = h.session.core.census();
    step(h);
    let after = h.session.core.census();
    Census {
        visited: after.visited - before.visited,
        moved: after.moved - before.moved,
        finds: after.finds - before.finds,
        probes: after.probes - before.probes,
    }
}

/// Opens a GET stream with its FIN at each index, delivered and waiting for its response.
fn open_gets<A: OwnedApplication>(h: &mut Harness<A>, indexes: Range<u64>) {
    for index in indexes {
        h.receive(client_bidi(index), &headers_frame(GET), true);
    }
}

fn admitted<A: OwnedApplication>(h: &Harness<A>, index: u64) -> bool {
    h.log().contains(&Ev::New(http_id(client_bidi(index))))
}

#[test]
fn admission_reads_a_live_count_instead_of_walking_the_exchanges() {
    let builder = H3ApplicationBuilder::new().max_concurrent_exchanges(512);
    let mut h = Harness::ready_with(builder, Plan::default());
    open_gets(&mut h, 0..256);
    let census = census_of(&mut h, |h| open_gets(h, 256..257));
    assert!(admitted(&h, 256));
    assert_eq!(
        census.visited, 0,
        "exchanges visited to admit one next to 256"
    );

    // The default limit rejects a stream past 100 live exchanges. An exchange that retired and
    // waits for its stream's `Closed` edge does not count, and that edge does not make room for
    // another stream.
    let mut h = Harness::ready();
    open_gets(&mut h, 0..100);
    let rejected = Some(H3ErrorCode::REQUEST_REJECTED.as_u64());
    open_gets(&mut h, 100..101);
    assert_eq!(h.conn.get(client_bidi(100)).reset, rejected);
    assert!(!admitted(&h, 100));
    h.pull_all(client_bidi(0), 1 << 20);
    assert_eq!(h.log().last(), Some(&Ev::Complete(1)), "stream 0 retired");
    open_gets(&mut h, 101..102);
    assert!(admitted(&h, 101), "a retired exchange does not count");
    assert_eq!(h.conn.get(client_bidi(101)).reset, None);
    open_gets(&mut h, 102..103);
    assert_eq!(h.conn.get(client_bidi(102)).reset, rejected);
    h.ready_edge(client_bidi(0), StreamReady::Closed);
    open_gets(&mut h, 103..104);
    assert_eq!(h.conn.get(client_bidi(103)).reset, rejected);
    assert!(!admitted(&h, 102) && !admitted(&h, 103));
}

#[test]
fn closing_the_oldest_exchange_moves_no_other() {
    let builder = H3ApplicationBuilder::new().max_concurrent_exchanges(512);
    let mut h = Harness::ready_with(builder, Plan::default());
    open_gets(&mut h, 0..256);
    for index in 0..256 {
        h.pull_all(client_bidi(index), 1 << 20);
    }
    let moved: Vec<usize> = (0..256)
        .map(|index| {
            census_of(&mut h, |h| {
                h.ready_edge(client_bidi(index), StreamReady::Closed)
            })
            .moved
        })
        .collect();
    assert_eq!(
        moved, [0; 256],
        "exchanges moved by each Closed edge, oldest first"
    );
    assert_eq!(
        h.log()
            .iter()
            .filter(|ev| matches!(ev, Ev::Complete(_)))
            .count(),
        256
    );
}

#[test]
fn a_find_inside_the_window_probes_one_slot() {
    let builder = H3ApplicationBuilder::new().max_concurrent_exchanges(512);
    let mut h = Harness::ready_with(builder, Plan::default());
    for index in 0..256 {
        h.receive(client_bidi(index), &headers_frame(POST), false);
    }
    // Each edge to a present stream, and each pull, finds the stream's exchange one or more
    // times. Every find probes one slot.
    let mut steps = Vec::new();
    for index in 0..256 {
        let id = client_bidi(index);
        let mut step = |name: &'static str, step: &dyn Fn(&mut Harness)| {
            steps.push((name, index, census_of(&mut h, step)));
        };
        step("DATA", &|h| h.receive(id, &data_frame(b"x"), false));
        step("FIN", &|h| h.receive(id, &[], true));
        step("pull", &|h| assert!(h.pull(id, 1 << 20).0.is_ready()));
        let code = H3ErrorCode::REQUEST_CANCELLED.as_u64();
        match index % 3 {
            0 => step("reset", &|h| {
                h.ready_edge(
                    id,
                    StreamReady::Reset {
                        code: app(code),
                        final_size: 0,
                    },
                )
            }),
            1 => step("stop", &|h| {
                h.ready_edge(id, StreamReady::Stopped { code: app(code) })
            }),
            _ => {}
        }
        step("Closed", &|h| h.ready_edge(id, StreamReady::Closed));
    }
    for (name, index, census) in steps {
        assert!(
            census.finds > 0,
            "{name} on stream {index} finds its exchange"
        );
        assert_eq!(
            census.probes, census.finds,
            "{name} on stream {index}: one probe per find, {census:?}"
        );
    }
    assert_eq!(
        h.log()
            .iter()
            .filter(|ev| matches!(ev, Ev::Complete(_)))
            .count(),
        256
    );
}

#[test]
fn a_stream_of_another_kind_does_not_find_a_request_exchange() {
    let mut h = Harness::ready();
    // Request stream 4 has index 1, as do these streams of the three other kinds.
    open_gets(&mut h, 1..2);
    let others = [
        client_uni(1),
        server_uni(1),
        StreamId::new(Side::Server, Dir::Bi, 1).unwrap(),
    ];
    for id in others {
        let (poll, sink) = h.pull(id, 1 << 20);
        assert!(
            poll.is_pending() && sink.pushed.is_empty(),
            "a pull of {id:?} does not find an exchange"
        );
    }
    let id = client_bidi(1);
    assert!(h.pull(id, 1 << 20).0.is_ready());
    assert!(
        h.conn.get(id).finished,
        "stream 4 is answered on its own stream"
    );
}

/// Returns the exchange window's base and slots, and the exchanges present.
fn window<A: OwnedApplication>(h: &Harness<A>) -> (u64, usize, usize) {
    let shape = h.session.core.exchange_shape();
    (shape.base, shape.slots, shape.occupied)
}

#[test]
fn exchanges_closed_out_of_order_are_found_and_reaped() {
    let mut h = Harness::ready();
    // Streams 0, 4, 8, 12 and 16, at indexes 0 to 4.
    open_gets(&mut h, 0..5);
    for index in [2, 1, 3] {
        h.ready_edge(client_bidi(index), StreamReady::Closed);
        assert_eq!(window(&h).0, 0, "the window starts at stream 0");
    }
    assert_eq!(window(&h), (0, 5, 2));
    for index in [0, 4] {
        let id = client_bidi(index);
        assert!(h.pull(id, 1 << 20).0.is_ready());
        assert!(
            h.conn.get(id).finished,
            "stream {id:?} is found and answered"
        );
    }
    h.ready_edge(client_bidi(0), StreamReady::Closed);
    assert_eq!(
        window(&h),
        (4, 1, 1),
        "the front passes the empty slots of streams 4, 8 and 12"
    );
    h.ready_edge(client_bidi(4), StreamReady::Closed);
    assert_eq!(window(&h), (5, 0, 0));
    let cancel = |id| Ev::Cancel {
        id,
        code: HttpErrorCode::STREAM_CLOSED,
        peer: true,
    };
    assert_eq!(
        h.log()[10..],
        [
            cancel(9),
            cancel(5),
            cancel(13),
            Ev::ResponseComplete(1),
            Ev::Complete(1),
            Ev::ResponseComplete(17),
            Ev::Complete(17),
        ]
    );
}

#[test]
fn streams_opened_out_of_order_are_admitted_in_place() {
    in_each_edge_mode(|edges| {
        let mut h = Harness::new().ready_in(edges);
        // Stream 8's Opened edge comes before stream 4's, then stream 0's.
        for index in [2, 1, 0] {
            open_gets(&mut h, index..index + 1);
            assert!(admitted(&h, index));
        }
        let shape = h.session.core.exchange_shape();
        assert_eq!(
            (shape.base, shape.slots, shape.side),
            (0, 3, 0),
            "streams 4 and 0 take slots in front of stream 8"
        );
        for index in [1, 2, 0] {
            let id = client_bidi(index);
            assert!(h.pull(id, 1 << 20).0.is_ready());
            assert!(
                h.conn.get(id).finished,
                "stream {id:?} is found and answered"
            );
        }

        // With a window of 4 slots at streams 5 to 7 by index, streams 0 and 3 do not fit in front
        // of it and go to the side map. Stream 4 then takes the window's fourth slot.
        let mut h = Harness::new().ready_in(edges);
        h.session.core.set_exchange_window(4);
        open_gets(&mut h, 5..8);
        let mut shapes = Vec::new();
        for index in [0, 3, 4] {
            open_gets(&mut h, index..index + 1);
            assert!(admitted(&h, index));
            let shape = h.session.core.exchange_shape();
            shapes.push((index, shape.base, shape.slots, shape.side));
        }
        assert_eq!(shapes, [(0, 5, 3, 1), (3, 5, 3, 2), (4, 4, 4, 2)]);
        for index in [0, 3, 4, 5, 6, 7] {
            let id = client_bidi(index);
            assert!(h.pull(id, 1 << 20).0.is_ready());
            assert!(
                h.conn.get(id).finished,
                "stream {id:?} is found and answered"
            );
        }
    });
}

#[test]
fn late_streams_take_the_empty_slots_left_for_them_in_the_window() {
    // Stream 12 opens after stream 0, so the window appends empty slots up to it, or before stream
    // 0, so the window grows at the front by the slots down to it. Either way streams 4 and 8 open
    // last and take the empty slots between them.
    for order in [[0, 3, 1, 2], [3, 0, 1, 2]] {
        let mut h = Harness::ready();
        let mut shapes = Vec::new();
        for index in order {
            open_gets(&mut h, index..index + 1);
            assert!(
                admitted(&h, index),
                "stream {:?} is admitted, opened in index order {order:?}",
                client_bidi(index)
            );
            let shape = h.session.core.exchange_shape();
            shapes.push((shape.base, shape.slots, shape.side));
        }
        assert_eq!(
            shapes,
            [(order[0], 1, 0), (0, 4, 0), (0, 4, 0), (0, 4, 0)],
            "opened in index order {order:?}"
        );
        for index in 0..4 {
            let id = client_bidi(index);
            assert!(h.pull(id, 1 << 20).0.is_ready());
            assert!(
                h.conn.get(id).finished,
                "stream {id:?} is found and answered on its own stream, order {order:?}"
            );
        }
    }
}

#[test]
fn a_long_lived_exchange_moves_out_of_the_window() {
    let mut h = Harness::ready();
    h.session.core.set_exchange_window(8);
    // Two CONNECT streams stay open while 20 later requests open, are answered and close.
    for index in [0, 1] {
        h.receive(client_bidi(index), &headers_frame(CONNECT), false);
    }
    let mut slots = Vec::new();
    for index in 2..22 {
        let id = client_bidi(index);
        open_gets(&mut h, index..index + 1);
        slots.push(h.session.core.exchange_shape().slots);
        h.pull_all(id, 1 << 20);
        h.ready_edge(id, StreamReady::Closed);
        let shape = h.session.core.exchange_shape();
        assert_eq!((shape.occupied, shape.live), (2, 2), "after stream {index}");
    }
    // The ninth slot would hold stream 8 by index: the oldest CONNECT moves to the side map, and
    // stream 9 moves the other, after which the window holds each request alone.
    let expected: Vec<usize> = [3, 4, 5, 6, 7, 8, 8].into_iter().chain([1; 13]).collect();
    assert_eq!(slots, expected, "window slots after each request opens");
    let shape = h.session.core.exchange_shape();
    assert_eq!((shape.slots, shape.side), (0, 2));

    // The tunnels' DATA still reaches their exchanges.
    for index in [0, 1] {
        let id = client_bidi(index);
        h.receive(id, &data_frame(b"tunnel"), false);
        assert_eq!(read_chunk(&mut h, id), (b"tunnel".to_vec(), false));
    }
    // A reset and a Closed edge each remove one from the side map.
    h.ready_edge(
        client_bidi(0),
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            final_size: 100,
        },
    );
    let shape = h.session.core.exchange_shape();
    assert_eq!((shape.side, shape.occupied, shape.live), (1, 1, 1));
    h.ready_edge(client_bidi(1), StreamReady::Closed);
    let shape = h.session.core.exchange_shape();
    assert_eq!((shape.side, shape.occupied, shape.live), (0, 0, 0));
    let log = h.log();
    assert_eq!(
        log[log.len() - 2..],
        [
            Ev::Cancel {
                id: 1,
                code: HttpErrorCode::CANCEL,
                peer: true
            },
            Ev::Cancel {
                id: 5,
                code: HttpErrorCode::STREAM_CLOSED,
                peer: true
            },
        ]
    );
}

#[test]
fn the_window_holds_1024_slots_by_default() {
    let builder = H3ApplicationBuilder::new().max_concurrent_exchanges(2048);
    let mut h = Harness::ready_with(builder, Plan::default());
    let shape = |h: &Harness| {
        let shape = h.session.core.exchange_shape();
        (shape.base, shape.slots, shape.side)
    };
    // A CONNECT at index 0 holds the window's front while requests open up to index 1,023.
    h.receive(client_bidi(0), &headers_frame(CONNECT), false);
    open_gets(&mut h, 1..1024);
    assert_eq!(shape(&h), (0, 1024, 0));
    open_gets(&mut h, 1024..1025);
    assert_eq!(shape(&h), (1, 1024, 1), "the CONNECT moves to the side map");
}

#[test]
fn a_stream_past_the_bound_restarts_an_emptied_window() {
    let mut h = Harness::ready();
    h.session.core.set_exchange_window(4);
    // A request at index 8, twice the bound past a CONNECT at index 0, moves the CONNECT to the
    // side map. The emptied window starts again at the request, not at the lowest index the bound
    // allows.
    h.receive(client_bidi(0), &headers_frame(CONNECT), false);
    open_gets(&mut h, 8..9);
    let shape = h.session.core.exchange_shape();
    assert_eq!((shape.base, shape.slots, shape.side), (8, 1, 1));
    let id = client_bidi(8);
    assert!(h.pull(id, 1 << 20).0.is_ready());
    assert!(h.conn.get(id).finished, "stream 32 is found and answered");
    let tunnel = client_bidi(0);
    h.receive(tunnel, &data_frame(b"tunnel"), false);
    assert_eq!(read_chunk(&mut h, tunnel), (b"tunnel".to_vec(), false));
}

#[test]
fn a_late_stream_below_a_side_map_exchange_joins_the_side_map() {
    let mut h = Harness::ready();
    h.session.core.set_exchange_window(4);
    // CONNECTs at indexes 0 and 3 fill the window, and a request at index 7 moves both to the
    // side map. Late Opened edges then come for indexes 2 and 1, below CONNECT 3. Index 2 would
    // fit in front of the window at index 5, and index 1 could start the emptied window again, but
    // either would put the window below CONNECT 3, so both join the side map.
    for index in [0, 3] {
        h.receive(client_bidi(index), &headers_frame(CONNECT), false);
    }
    let shape = |h: &Harness| {
        let shape = h.session.core.exchange_shape();
        (shape.base, shape.slots, shape.side)
    };
    let answer_and_close = |h: &mut Harness, index| {
        let id = client_bidi(index);
        h.pull_all(id, 1 << 20);
        h.ready_edge(id, StreamReady::Closed);
    };
    open_gets(&mut h, 7..8);
    assert_eq!(shape(&h), (7, 1, 2), "index 7 moves both CONNECTs");
    answer_and_close(&mut h, 7);
    open_gets(&mut h, 5..6);
    assert_eq!(shape(&h), (5, 1, 2));
    open_gets(&mut h, 2..3);
    assert_eq!(shape(&h), (5, 1, 3), "index 2 joins the side map");
    answer_and_close(&mut h, 5);
    assert_eq!(shape(&h), (6, 0, 3));
    open_gets(&mut h, 1..2);
    assert_eq!(shape(&h), (6, 0, 4), "index 1 joins the side map");

    for index in [0, 3] {
        let id = client_bidi(index);
        h.receive(id, &data_frame(b"tunnel"), false);
        assert_eq!(read_chunk(&mut h, id), (b"tunnel".to_vec(), false));
    }
    for index in [1, 2] {
        let id = client_bidi(index);
        assert!(h.pull(id, 1 << 20).0.is_ready());
        assert!(
            h.conn.get(id).finished,
            "stream {id:?} is found and answered"
        );
    }
    for index in [2, 1, 0, 3] {
        h.ready_edge(client_bidi(index), StreamReady::Closed);
    }
    assert_eq!(h.session.core.exchange_shape().occupied, 0);
}

#[test]
fn a_quiesced_connection_waits_for_and_stops_exchanges_in_the_side_map() {
    let mut h = Harness::ready();
    h.session.core.set_exchange_window(4);
    // CONNECTs at indexes 0 and 1 stay open, and a request at index 5 moves both to the side map.
    // Once the request closes, only the side map holds exchanges.
    for index in [0, 1] {
        h.receive(client_bidi(index), &headers_frame(CONNECT), false);
    }
    open_gets(&mut h, 5..6);
    let shape = |h: &Harness| {
        let shape = h.session.core.exchange_shape();
        (shape.slots, shape.side, shape.occupied)
    };
    assert_eq!(shape(&h), (1, 2, 3));
    let request = client_bidi(5);
    h.pull_all(request, 1 << 20);
    h.ready_edge(request, StreamReady::Closed);
    assert_eq!(shape(&h), (0, 2, 2));

    // After GOAWAY, the tunnels keep the connection open past the close delay.
    h.session.core.on_quiesce(&mut h.conn);
    assert_eq!(h.session.deadline(), None, "the tunnels are open");
    h.conn.now += Duration::from_secs(60);
    h.poll_session();
    assert_eq!(h.closed(), None, "the tunnels are open");

    // A peer STOP_SENDING on CONNECT 0 cancels its exchange and stops its upload.
    let stopped = client_bidi(0);
    h.ready_edge(
        stopped,
        StreamReady::Stopped {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
        },
    );
    assert_eq!(
        h.log().last(),
        Some(&Ev::Cancel {
            id: 1,
            code: HttpErrorCode::CANCEL,
            peer: true
        })
    );
    assert_eq!(
        h.conn.get(stopped).stop_sending,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    assert_eq!(shape(&h), (0, 1, 1));
    assert_eq!(h.closed(), None, "CONNECT 1 is open");

    // The end of the last tunnel closes the connection.
    h.ready_edge(client_bidi(1), StreamReady::Closed);
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
}

#[test]
fn cancel_all_cancels_in_ascending_stream_order() {
    let mut h = Harness::ready();
    h.session.core.set_exchange_window(4);
    // Streams 2 to 5 by index fill the window. Stream 0 does not fit in front of it, stream 6
    // moves stream 2 to the side map, and stream 1 goes there between streams 0 and 2.
    for index in [2, 3, 4, 5, 0, 6, 1] {
        open_gets(&mut h, index..index + 1);
    }
    let shape = h.session.core.exchange_shape();
    assert_eq!((shape.base, shape.slots, shape.side), (3, 4, 3));
    // A retired exchange is not cancelled.
    h.pull_all(client_bidi(4), 1 << 20);
    h.event(ConnEvent::Closed {
        reason: mvfstr_proto::CloseReason::Silent,
        initiator: mvfstr_proto::Initiator::Peer,
    });
    let cancelled: Vec<u64> = h
        .log()
        .into_iter()
        .filter_map(|ev| match ev {
            Ev::Cancel { id, .. } => Some(id),
            _ => None,
        })
        .collect();
    assert_eq!(
        cancelled,
        [0, 1, 2, 3, 5, 6].map(|index| http_id(client_bidi(index)))
    );
    assert_eq!(h.session.core.exchange_shape().occupied, 0);
}

#[test]
fn the_live_count_matches_a_walk_after_every_edge() {
    // The harness checks the table's counts against a walk after every edge, pull and session
    // poll. This sequence reaches each way an exchange retires or goes.
    let plan = fixed(Bytes::from_static(FIXED_BODY));
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let counts = |h: &Harness| {
        let shape = h.session.core.exchange_shape();
        (shape.occupied, shape.live)
    };
    // A fixed response staged at delivery retires its exchange inside the Opened edge.
    open_with_fin(&mut h, client_bidi(0), &headers_frame(GET));
    assert_eq!(counts(&h), (1, 0));

    // After an early response, STOP_SENDING ends the upload. The exchange does not retire and
    // stays until its stream's `Closed` edge.
    h.app.0.borrow_mut().plan = Plan::default();
    let early = client_bidi(1);
    h.receive(early, &headers_frame(POST), false);
    h.pull_all(early, 1 << 20);
    h.poll_session();
    assert_eq!(
        h.conn.get(early).stop_sending,
        Some(H3ErrorCode::NO_ERROR.as_u64())
    );
    assert_eq!(counts(&h), (2, 1));

    // A peer reset, a peer STOP_SENDING and a malformed head each remove their exchange.
    let code = app(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    h.receive(client_bidi(2), &headers_frame(POST), false);
    h.ready_edge(
        client_bidi(2),
        StreamReady::Reset {
            code,
            final_size: 0,
        },
    );
    h.receive(client_bidi(3), &headers_frame(GET), true);
    h.ready_edge(client_bidi(3), StreamReady::Stopped { code });
    h.receive(
        client_bidi(4),
        &headers_frame(&[(":method", "GET"), (":path", "/")]),
        true,
    );
    assert_eq!(
        h.conn.get(client_bidi(4)).reset,
        Some(H3ErrorCode::MESSAGE_ERROR.as_u64())
    );
    assert_eq!(counts(&h), (2, 1));

    // A stream past the GOAWAY is rejected without an exchange.
    h.session.core.on_quiesce(&mut h.conn);
    h.session.core.check_exchanges();
    h.receive(client_bidi(5), &headers_frame(GET), true);
    assert_eq!(
        h.conn.get(client_bidi(5)).reset,
        Some(H3ErrorCode::REQUEST_REJECTED.as_u64())
    );
    assert_eq!(counts(&h), (2, 1));

    // `Closed` removes the retired exchange and the early response's.
    h.ready_edge(client_bidi(0), StreamReady::Closed);
    assert_eq!(counts(&h), (1, 1));
    h.ready_edge(early, StreamReady::Closed);
    assert_eq!(counts(&h), (0, 0));
    let cancel = |id, code| Ev::Cancel {
        id,
        code,
        peer: true,
    };
    assert_eq!(
        h.log()[4..],
        [
            Ev::New(5),
            Ev::Request { id: 5, eom: false },
            Ev::ResponseComplete(5),
            Ev::New(9),
            Ev::Request { id: 9, eom: false },
            cancel(9, HttpErrorCode::CANCEL),
            Ev::New(13),
            Ev::Request { id: 13, eom: true },
            cancel(13, HttpErrorCode::CANCEL),
            Ev::New(17),
            Ev::Cancel {
                id: 17,
                code: HttpErrorCode::MESSAGE_ERROR,
                peer: false
            },
            Ev::Complete(5),
        ]
    );
}

// ---------------------------------------------------------------------------------------------
// Response heads encoded once per connection.

/// The header fields of a response head that a server sends unchanged.
const SHARED_FIELDS: &[(&str, &str)] = &[
    ("content-type", "text/plain"),
    ("server", "roxygen"),
    ("x-request-cost", "low"),
];

/// Returns a response head whose header entries are shared, so that its clones share them.
fn shared_head(status: u16, fields: &[(&str, &str)]) -> HttpMessage {
    let mut head = HttpMessage::new();
    head.set_status_code(status).unwrap();
    for (name, value) in fields {
        head.headers_mut().add(*name, value);
    }
    head.headers_mut().share_entries();
    head
}

/// Returns the fields a client decodes from a head with `status` and `fields`.
fn decoded_head(status: u16, fields: &[(&str, &str)]) -> Vec<(String, String)> {
    let status = (":status".to_owned(), status.to_string());
    let fields = fields
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()));
    std::iter::once(status).chain(fields).collect()
}

/// Returns the first frame of a response stream's bytes, which is its HEADERS frame, as sent.
fn sent_headers_frame(sent: &[u8]) -> Vec<u8> {
    let mut decoder = FrameDecoder::new(StreamKind::Request, Role::Client, FrameLimits::default());
    let mut input = Bytes::copy_from_slice(sent);
    let frame = decoder.decode(&mut input).unwrap();
    assert!(matches!(frame, Some(Frame::Headers(_))), "{frame:?}");
    sent[..sent.len() - input.len()].to_vec()
}

/// Returns the fields of the HEADERS frame that starts a response stream.
fn first_response_head(h: &mut Harness, id: StreamId) -> Vec<(String, String)> {
    match h.response(id).first() {
        Some(Part::Headers(fields)) => fields.clone(),
        other => panic!("expected HEADERS first: {other:?}"),
    }
}

/// Serves a fixed GET with each head in turn, on request streams from the first, and returns the
/// head encode count after each response.
fn serve_heads(h: &mut Harness, heads: &[&HttpMessage]) -> Vec<usize> {
    heads
        .iter()
        .zip(0..)
        .map(|(head, index)| {
            h.app.0.borrow_mut().plan.head = Some((*head).clone());
            let id = client_bidi(index);
            open_with_fin(h, id, &headers_frame(GET));
            assert!(h.conn.get(id).finished, "stream {index} is staged");
            h.session.core.head_encodes()
        })
        .collect()
}

#[test]
fn a_shared_response_head_is_encoded_once_per_connection() {
    let head = shared_head(200, SHARED_FIELDS);
    // Fixed responses, staged while their requests are delivered.
    let plan = Plan {
        head: Some(head.clone()),
        ..fixed(Bytes::from_static(FIXED_BODY))
    };
    let mut inline = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let inline_encodes: Vec<usize> = (0..8)
        .map(|index| {
            let id = client_bidi(index);
            open_with_fin(&mut inline, id, &headers_frame(GET));
            assert!(inline.conn.get(id).finished, "stream {index} is staged");
            inline.session.core.head_encodes()
        })
        .collect();
    // Responses pulled through each stream's wake and `poll_send`.
    let plan = Plan {
        head: Some(head),
        ..Plan::default()
    };
    let mut pulled = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let pulled_encodes: Vec<usize> = (0..8)
        .map(|index| {
            let id = client_bidi(index);
            open_with_fin(&mut pulled, id, &headers_frame(GET));
            assert_eq!(pulled.conn.take_stream_wakes(), [id]);
            assert!(pulled.pull(id, 1 << 20).0.is_ready());
            assert!(pulled.conn.get(id).finished, "stream {index} ends");
            pulled.session.core.head_encodes()
        })
        .collect();
    assert_eq!(
        [inline_encodes, pulled_encodes],
        [[1; 8], [1; 8]],
        "head encodes after each response, staged inline and pulled"
    );

    let mut first = Vec::new();
    for h in [&mut inline, &mut pulled] {
        let parts = h.response(client_bidi(0));
        let [Part::Headers(fields), Part::Data(body)] = parts.as_slice() else {
            panic!("expected HEADERS and DATA: {parts:?}");
        };
        assert_eq!(*fields, decoded_head(200, SHARED_FIELDS));
        assert_eq!(body, &h.app.0.borrow().plan.body[..]);
        let frames: Vec<Vec<u8>> = (0..8)
            .map(|index| sent_headers_frame(&h.conn.get(client_bidi(index)).sent))
            .collect();
        first.push(frames[0].clone());
        for (index, frame) in frames.iter().enumerate() {
            assert_eq!(frame, &frames[0], "the HEADERS frame of stream {index}");
        }
    }
    assert_eq!(first[0], first[1], "inline and pulled heads are alike");
}

#[test]
fn a_changed_clone_is_encoded_and_does_not_replace_the_cache() {
    let head = shared_head(200, SHARED_FIELDS);
    let mut changed = head.clone();
    changed.headers_mut().add("x-changed", "1");
    assert!(
        !changed.headers().shares_entries_with(head.headers()),
        "the added header copies the entries"
    );
    let plan = fixed(Bytes::from_static(FIXED_BODY));
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    assert_eq!(
        serve_heads(&mut h, &[&head, &changed, &head]),
        [1, 2, 2],
        "head encodes after the shared head, the changed clone and the shared head"
    );

    let mut with_change = SHARED_FIELDS.to_vec();
    with_change.push(("x-changed", "1"));
    assert_eq!(
        first_response_head(&mut h, client_bidi(1)),
        decoded_head(200, &with_change)
    );
    for index in [0, 2] {
        assert_eq!(
            first_response_head(&mut h, client_bidi(index)),
            decoded_head(200, SHARED_FIELDS),
            "stream {index}"
        );
    }
    let frame = |h: &mut Harness, index| sent_headers_frame(&h.conn.get(client_bidi(index)).sent);
    assert_eq!(frame(&mut h, 2), frame(&mut h, 0));
}

/// Counts the allocations of each of eight fixed responses on one connection, whose heads are
/// clones of one head with shared entries, from the stream's Opened edge, which stages the
/// response, until the edge returns. Each stream closes after its response, outside the count, so
/// the exchange window keeps one slot. The fake's buffers and the application's records are
/// reserved beforehand. In tests, each encode also copies every line it encodes for the field
/// tests' recorder: two allocations per line, and the growth of the recorder's list.
#[test]
fn a_cached_head_allocates_nothing_on_a_hit() {
    // The shared header-name table is initialized outside the per-request count.
    let _ = HttpCommonHeaders::name(
        HttpHeaderCode::ContentType,
        HttpCommonHeaderTable::Lowercase,
    );
    let plan = Plan {
        head: Some(shared_head(200, SHARED_FIELDS)),
        ..fixed(Bytes::from_static(FIXED_BODY))
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    {
        let mut state = h.app.0.borrow_mut();
        state.log.reserve(64);
        state.requests.reserve(16);
        state.maxima.reserve(16);
    }
    let counts: Option<Vec<usize>> = (0..8)
        .map(|index| {
            let id = client_bidi(index);
            h.conn.receive(id, &headers_frame(GET));
            let stream = h.conn.get(id);
            stream.peer_finished = true;
            stream.sent.reserve(256);
            let allocations = count_allocations(|| h.ready_edge(id, StreamReady::Opened));
            assert!(h.conn.get(id).finished, "stream {index} is staged");
            assert_eq!(body_of(&h.response(id)), FIXED_BODY, "stream {index}");
            h.ready_edge(id, StreamReady::Closed);
            allocations
        })
        .collect();
    assert_eq!(h.session.core.head_encodes(), 1);
    match counts {
        Some(counts) => {
            eprintln!("allocations of each response: {counts:?}");
            // The first response also makes the connection's first exchange and frame buffer, and
            // the cache's copy of the encoded section. The first hit promotes that copy's handle to
            // a shared one, and later hits allocate nothing for the head. With debug assertions,
            // each hit also encodes the head again to check the cached section: 9 allocations for
            // its buffer and the recorder's copies of its 4 lines, and 1 more when the recorder's
            // list grows, at its 5th, 9th and 17th lines.
            let expected = if cfg!(debug_assertions) {
                [27, 20, 19, 18, 19, 18, 18, 18]
            } else {
                [27, 10, 9, 9, 9, 9, 9, 9]
            };
            assert_eq!(counts, expected);
        }
        None => eprintln!("the allocation count needs a statically linked std"),
    }
}

#[test]
fn a_new_status_or_new_entries_replace_the_cached_head() {
    let ok = shared_head(200, SHARED_FIELDS);
    let mut not_found = ok.clone();
    not_found.set_status_code(404).unwrap();
    assert!(not_found.headers().shares_entries_with(ok.headers()));
    let plan = fixed(Bytes::from_static(FIXED_BODY));
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan.clone());
    assert_eq!(
        serve_heads(&mut h, &[&ok, &not_found, &ok]),
        [1, 2, 3],
        "head encodes after the shared headers at 200, at 404 and at 200"
    );
    for (index, status) in [(0, 200), (1, 404), (2, 200)] {
        assert_eq!(
            first_response_head(&mut h, client_bidi(index)),
            decoded_head(status, SHARED_FIELDS),
            "stream {index}"
        );
    }

    let b_fields: &[(&str, &str)] = &[("content-type", "text/html")];
    let a = shared_head(200, SHARED_FIELDS);
    let b = shared_head(200, b_fields);
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    assert_eq!(
        serve_heads(&mut h, &[&a, &b, &a, &b]),
        [1, 2, 3, 4],
        "head encodes after heads A, B, A and B"
    );
    for (index, fields) in (0..).zip([SHARED_FIELDS, b_fields, SHARED_FIELDS, b_fields]) {
        assert_eq!(
            first_response_head(&mut h, client_bidi(index)),
            decoded_head(200, fields),
            "stream {index}"
        );
    }
}

#[test]
fn a_head_http3_cannot_carry_fails_although_its_entries_are_cached() {
    // HTTP/3 cannot carry 101, so a 101 head fails as it does without a cache, and leaves the
    // cached head in place.
    let ok = shared_head(200, SHARED_FIELDS);
    let mut switching = ok.clone();
    switching.set_status_code(101).unwrap();
    let plan = fixed(Bytes::from_static(FIXED_BODY));
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    assert_eq!(serve_heads(&mut h, &[&ok]), [1]);

    h.app.0.borrow_mut().plan.head = Some(switching);
    let id = client_bidi(1);
    open_with_fin(&mut h, id, &headers_frame(GET));
    let cancelled = Some(H3ErrorCode::REQUEST_CANCELLED.as_u64());
    let stream = h.conn.get(id);
    // The transport refuses STOP_SENDING once the FIN has arrived.
    assert_eq!((stream.reset, stream.stop_sending), (cancelled, None));
    assert!(stream.sent.is_empty());
    assert_eq!(
        h.log().last(),
        Some(&Ev::Cancel {
            id: http_id(id),
            code: HttpErrorCode::INTERNAL_ERROR,
            peer: false
        })
    );
    assert_eq!(h.session.core.head_encodes(), 2, "the 101 head is encoded");

    h.app.0.borrow_mut().plan.head = Some(ok);
    let id = client_bidi(2);
    open_with_fin(&mut h, id, &headers_frame(GET));
    assert!(h.conn.get(id).finished);
    assert_eq!(
        first_response_head(&mut h, id),
        decoded_head(200, SHARED_FIELDS)
    );
    assert_eq!(
        h.session.core.head_encodes(),
        2,
        "the 200 head is still cached"
    );
}

#[test]
fn a_head_with_owned_entries_is_encoded_every_time() {
    let plan = Plan {
        headers: SHARED_FIELDS.to_vec(),
        ..fixed(Bytes::from_static(FIXED_BODY))
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    let encodes: Vec<usize> = (0..8)
        .map(|index| {
            let id = client_bidi(index);
            open_with_fin(&mut h, id, &headers_frame(GET));
            assert!(h.conn.get(id).finished, "stream {index} is staged");
            assert_eq!(
                first_response_head(&mut h, id),
                decoded_head(200, SHARED_FIELDS),
                "stream {index}"
            );
            h.session.core.head_encodes()
        })
        .collect();
    assert_eq!(
        encodes,
        [1, 2, 3, 4, 5, 6, 7, 8],
        "head encodes after each response built with `add`"
    );
}

#[test]
fn cached_and_encoded_heads_stage_the_same_bytes() {
    let a = shared_head(200, SHARED_FIELDS);
    let with_status = |status| {
        let mut head = a.clone();
        head.set_status_code(status).unwrap();
        head
    };
    let b = shared_head(200, &[("content-type", "text/html"), ("x-b", "1")]);
    let early_hints = shared_head(103, &[("link", "</style.css>")]);
    let head_request = [
        (":method", "HEAD"),
        (":scheme", "https"),
        (":authority", "example.com"),
        (":path", "/index.html"),
    ];
    let shared = |head: &HttpMessage, fixed: bool| Plan {
        head: Some(head.clone()),
        fixed,
        record_sizes: true,
        ..Plan::default()
    };
    let owned = Plan {
        headers: SHARED_FIELDS.to_vec(),
        record_sizes: true,
        ..Plan::default()
    };
    // Each response's plan and request: shared and owned heads, staged inline and pulled, at 200,
    // 404 and 500, with 103 interim heads, shared and owned, and a HEAD request.
    let sequence: Vec<(Plan, &[(&str, &str)])> = vec![
        (shared(&a, true), GET),
        (shared(&a, false), GET),
        (owned.clone(), GET),
        (shared(&a, true), GET),
        (shared(&with_status(404), true), GET),
        (shared(&with_status(404), false), GET),
        (shared(&a, false), &head_request),
        (
            Plan {
                informational: true,
                interim: Some(early_hints.clone()),
                ..shared(&a, false)
            },
            GET,
        ),
        (
            Plan {
                informational: true,
                ..shared(&a, false)
            },
            GET,
        ),
        (shared(&with_status(500), true), GET),
        (shared(&b, true), GET),
        (shared(&a, true), GET),
        (owned, GET),
        (shared(&a, false), GET),
    ];
    let run = |cache: bool| {
        let mut h = Harness::ready();
        h.session.core.set_head_cache(cache);
        let streams: Vec<(Vec<u8>, bool)> = sequence
            .iter()
            .zip(0..)
            .map(|((plan, request), index)| {
                h.app.0.borrow_mut().plan = plan.clone();
                let id = client_bidi(index);
                open_with_fin(&mut h, id, &headers_frame(request));
                if !plan.fixed {
                    assert_eq!(h.conn.take_stream_wakes(), [id], "stream {index}");
                    h.pull_all(id, 1 << 20);
                }
                let stream = h.conn.get(id);
                assert!(stream.finished, "stream {index} ends");
                (stream.sent.clone(), stream.finished)
            })
            .collect();
        let sizes = h.app.0.borrow().sizes.clone();
        (streams, sizes, h.session.core.head_encodes())
    };
    let (cached, cached_sizes, cached_encodes) = run(true);
    let (encoded, encoded_sizes, encoded_encodes) = run(false);
    assert_eq!(
        encoded_encodes, 16,
        "every head is encoded with the cache off"
    );
    assert_eq!(cached_encodes, 11, "head encodes with the cache on");
    for (index, (cached, encoded)) in cached.iter().zip(&encoded).enumerate() {
        assert_eq!(cached, encoded, "stream {index}");
    }
    assert_eq!(cached_sizes.len(), 16, "one size for each head");
    assert_eq!(cached_sizes, encoded_sizes);
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "the QPACK encoder must not change while a response head is cached")]
fn a_hit_after_the_encoder_changed_fails_the_debug_check() {
    let plan = Plan {
        head: Some(shared_head(200, SHARED_FIELDS)),
        ..fixed(Bytes::from_static(FIXED_BODY))
    };
    let mut h = Harness::ready_with(H3ApplicationBuilder::new(), plan);
    open_with_fin(&mut h, client_bidi(0), &headers_frame(GET));
    // Without Huffman coding the encoder writes the head's literals longer.
    h.session.core.qpack_encoder_mut().set_huffman(false);
    open_with_fin(&mut h, client_bidi(1), &headers_frame(GET));
}

// ---------------------------------------------------------------------------------------------
// HTTP Datagrams.

fn datagram_builder() -> H3ApplicationBuilder {
    extended_connect().enable_datagrams(true)
}

/// Builds a harness that offers datagrams to a peer that offers them too.
fn datagram_harness() -> Harness {
    let mut h = Harness::with(datagram_builder());
    h.event(ConnEvent::Connected);
    h.peer_settings(true);
    h
}

#[test]
fn h3_datagram_is_advertised_only_with_datagrams() {
    let (_, settings) = sent_settings(datagram_builder());
    assert_eq!(settings.get(SettingId::H3_DATAGRAM), Some(1));
    let (_, settings) = sent_settings(extended_connect());
    assert_eq!(settings.get(SettingId::H3_DATAGRAM), None);

    // The default transport takes DATAGRAM frames only with datagrams.
    for (builder, frame_size) in [(datagram_builder(), 65_535), (extended_connect(), 0)] {
        let h = Harness::with(builder);
        let transport = h
            .options
            .transport
            .clone()
            .expect("accept sets the transport");
        assert_eq!(transport.max_datagram_frame_size(), frame_size);
    }
    let transport = TransportConfig::builder()
        .build()
        .expect("the default transport settings are valid");
    assert_eq!(
        datagram_builder().transport(transport).validate(),
        Err(H3ConfigError::OutOfRange {
            field: "transport.max_datagram_frame_size"
        }),
        "a transport that takes no DATAGRAM frames cannot carry datagrams"
    );
}

#[test]
fn enable_datagrams_requires_extended_connect() {
    assert_eq!(
        H3ApplicationBuilder::new()
            .enable_datagrams(true)
            .validate(),
        Err(H3ConfigError::Requires {
            option: "enable_datagrams",
            requires: "enable_extended_connect"
        })
    );
    assert_eq!(datagram_builder().validate(), Ok(()));
    // WebTransport turns on Extended CONNECT.
    assert_eq!(
        H3ApplicationBuilder::new()
            .webtransport(WtLimits::default())
            .enable_datagrams(true)
            .validate(),
        Ok(())
    );
}

#[test]
fn a_peer_h3_datagram_above_one_is_a_settings_error() {
    // SETTINGS_H3_DATAGRAM is 0 or 1 (RFC 9297), whether or not the server offers datagrams.
    for builder in [H3ApplicationBuilder::new(), datagram_builder()] {
        for (value, closed) in [
            (0, None),
            (1, None),
            (2, Some(H3ErrorCode::SETTINGS_ERROR.as_u64())),
        ] {
            let mut h = Harness::with(builder.clone());
            h.event(ConnEvent::Connected);
            let mut peer = Settings::new();
            peer.set(SettingId::H3_DATAGRAM, value).unwrap();
            h.receive(client_uni(0), &control_stream(&peer), false);
            assert_eq!(h.closed(), closed, "{value}");
        }
    }
}

#[test]
fn datagrams_route_to_their_exchange_and_back() {
    let mut h = datagram_harness();
    let id = client_bidi(0);
    h.receive(id, &headers_frame(CONNECT_UDP), false);

    // Quarter Stream ID 0, context ID 0, then the payload.
    h.datagram(b"\x00\x00ping");
    assert_eq!(
        h.received_datagrams(),
        [(http_id(id), Bytes::from_static(b"\x00ping"))]
    );

    h.send_datagrams(id, &[b"\x00pong"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00\x00pong")]);
    assert_eq!(
        sink.parts,
        [2],
        "the Quarter Stream ID is a part of its own"
    );
    assert_eq!(Some(sink.orders[0]), h.conn.get(id).order);
    assert_eq!(
        h.app.0.borrow().datagram_max_sizes,
        [1199],
        "the exchange's sink deducts the Quarter Stream ID"
    );
}

#[test]
fn a_nonzero_quarter_stream_id_round_trips() {
    let mut h = datagram_harness();
    // Stream 4 is Quarter Stream ID 1, and stream 256 is 64, which takes two bytes.
    for (id, qsid) in [
        (client_bidi(1), &b"\x01"[..]),
        (client_bidi(64), &b"\x40\x40"[..]),
    ] {
        h.receive(id, &headers_frame(CONNECT_UDP), false);
        h.datagram(&[qsid, b"\x00up"].concat());
        h.send_datagrams(id, &[b"\x00down"]);
    }
    assert_eq!(
        h.received_datagrams(),
        [
            (http_id(client_bidi(1)), Bytes::from_static(b"\x00up")),
            (http_id(client_bidi(64)), Bytes::from_static(b"\x00up")),
        ]
    );
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(
        sink.pushed,
        [
            Bytes::from_static(b"\x01\x00down"),
            Bytes::from_static(b"\x40\x40\x00down")
        ]
    );
    assert_eq!(h.app.0.borrow().datagram_max_sizes, [1199, 1198]);
}

#[test]
fn a_datagram_before_request_delivery_is_dropped() {
    let mut h = datagram_harness();
    let id = client_bidi(0);
    let request = headers_frame(CONNECT_UDP);
    let (head, rest) = request.split_at(request.len() / 2);
    h.receive(id, head, false);
    assert_eq!(h.log(), [Ev::New(1)]);
    h.datagram(b"\x00\x00early");
    h.receive(id, rest, false);
    assert_eq!(h.log(), [Ev::New(1), Ev::Request { id: 1, eom: false }]);
    h.datagram(b"\x00\x00late");
    assert_eq!(
        h.received_datagrams(),
        [(http_id(id), Bytes::from_static(b"\x00late"))]
    );
}

#[test]
fn a_datagram_held_for_webtransport_is_dropped_when_its_request_carries_owned_datagrams() {
    // With WebTransport on as well, a datagram that comes before an Extended CONNECT's head is
    // held as one that may belong to a session, and the request turns out to carry owned datagram
    // hooks: the held datagram is dropped, as without WebTransport, and the request goes on.
    let mut h = Harness::with(datagram_builder().webtransport(WtLimits::default()));
    h.event(ConnEvent::Connected);
    h.peer_settings(true);
    let id = client_bidi(0);
    let request = headers_frame(CONNECT_UDP);
    let (head, rest) = request.split_at(request.len() / 2);
    h.receive(id, head, false);
    h.datagram(b"\x00\x00early");
    h.receive(id, rest, false);
    h.datagram(b"\x00\x00late");
    assert_eq!(
        h.received_datagrams(),
        [(http_id(id), Bytes::from_static(b"\x00late"))]
    );
    assert_eq!(h.conn.get(id).reset, None);
    assert_eq!(h.closed(), None);
}

#[test]
fn datagrams_reach_only_exchanges_that_carry_them() {
    // A GET and a CONNECT without `:protocol` do not carry datagrams, and neither does a stream
    // without an exchange, so they do not get a waker or a place in the queue.
    let mut h = datagram_harness();
    h.receive(client_bidi(0), &headers_frame(GET), true);
    h.receive(client_bidi(1), &headers_frame(CONNECT), false);
    h.datagram(b"\x00\x00get");
    h.datagram(b"\x01\x00connect");
    h.datagram(b"\x05\x00unknown");
    assert!(h.received_datagrams().is_empty());
    assert_eq!(h.session.core.datagram_wakers(), 0);
    assert_eq!(h.session.core.datagram_queue_len(), 0);
    assert_eq!(h.closed(), None);

    // Without datagrams on, an Extended CONNECT does not carry them either.
    let mut h = Harness::ready_with(extended_connect(), Plan::default());
    h.receive(client_bidi(0), &headers_frame(CONNECT_UDP), false);
    h.datagram(b"\x00\x00ping");
    assert!(h.received_datagrams().is_empty());
    assert_eq!(h.datagram_wakes(), 0);
}

#[test]
fn datagrams_follow_the_open_sides_of_the_request_stream() {
    let mut h = datagram_harness();
    let id = client_bidi(0);
    h.receive(id, &headers_frame(CONNECT_UDP), false);
    h.datagram(b"\x00\x00one");
    // The request's FIN closes the receive side, so later datagrams are dropped, but the
    // exchange still sends.
    h.receive(id, &[], true);
    h.datagram(b"\x00\x00two");
    assert_eq!(
        h.received_datagrams(),
        [(http_id(id), Bytes::from_static(b"\x00one"))]
    );
    h.send_datagrams(id, &[b"up"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00up")]);

    // A staged response FIN closes the send side, so the exchange is not polled again.
    let mut h = datagram_harness();
    h.receive(id, &headers_frame(CONNECT_UDP), false);
    h.pull_all(id, 4096);
    assert!(h.conn.get(id).finished);
    h.send_datagrams(id, &[b"late"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert!(h.datagram_polls().is_empty());
    assert!(sink.pushed.is_empty());
}

#[test]
fn a_datagram_before_the_peer_settings_is_delivered() {
    let mut h = Harness::with(datagram_builder());
    h.event(ConnEvent::Connected);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(CONNECT_UDP), false);
    h.datagram(b"\x00\x00early");
    assert_eq!(
        h.received_datagrams(),
        [(http_id(id), Bytes::from_static(b"\x00early"))]
    );
}

#[test]
fn late_peer_settings_wake_the_datagram_waker() {
    let mut h = Harness::with(datagram_builder());
    h.event(ConnEvent::Connected);
    let id = client_bidi(0);
    h.receive(id, &headers_frame(CONNECT_UDP), false);
    assert_eq!(h.datagram_wakes(), 1, "the delivery queues the exchange");
    h.send_datagrams(id, &[b"data"]);

    // The peer may not take datagrams, so the exchange waits.
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert!(h.datagram_polls().is_empty());

    h.peer_settings(true);
    assert_eq!(h.datagram_wakes(), 2);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(h.datagram_polls(), [1]);
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00data")]);
}

#[test]
fn a_peer_without_h3_datagram_empties_the_queue_for_good() {
    let mut h = Harness::with(datagram_builder());
    h.event(ConnEvent::Connected);
    let request = headers_frame(CONNECT_UDP);
    for index in 0..3 {
        h.receive(client_bidi(index), &request, false);
    }
    assert_eq!(h.session.core.datagram_queue_len(), 3);
    h.peer_settings(false);
    assert_eq!(h.session.core.datagram_queue_len(), 0);

    // The session offered datagrams, so the peer may still send them.
    h.datagram(b"\x00\x00up");
    assert_eq!(
        h.received_datagrams(),
        [(http_id(client_bidi(0)), Bytes::from_static(b"\x00up"))]
    );

    for index in 3..10_003 {
        let id = client_bidi(index);
        h.receive(id, &request, false);
        h.ready_edge(
            id,
            StreamReady::Reset {
                code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
                final_size: request.len() as u64,
            },
        );
    }
    assert_eq!(h.session.core.datagram_queue_len(), 0);
    assert_eq!(
        h.session.core.datagram_wakers(),
        3,
        "only the open exchanges keep their wakers"
    );
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert!(h.datagram_polls().is_empty());
}

#[test]
fn a_peer_transport_without_datagram_frames_empties_the_queue() {
    let mut h = Harness::with(datagram_builder());
    h.conn.max_datagram_size = 0;
    h.event(ConnEvent::Connected);
    h.receive(client_bidi(0), &headers_frame(CONNECT_UDP), false);
    assert_eq!(h.session.core.datagram_queue_len(), 1);
    h.peer_settings(true);
    assert_eq!(h.session.core.datagram_queue_len(), 0);
    h.receive(client_bidi(1), &headers_frame(CONNECT_UDP), false);
    assert_eq!(h.session.core.datagram_queue_len(), 0);
}

#[test]
fn dropped_exchanges_leave_the_datagram_queue() {
    let mut h = Harness::with(datagram_builder());
    h.event(ConnEvent::Connected);
    let request = headers_frame(CONNECT_UDP);
    let kept = client_bidi(0);
    h.receive(kept, &request, false);
    let open_and_reset = |h: &mut Harness, indices: Range<u64>| {
        for index in indices {
            let id = client_bidi(index);
            h.receive(id, &request, false);
            h.ready_edge(
                id,
                StreamReady::Reset {
                    code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
                    final_size: request.len() as u64,
                },
            );
        }
    };

    // Before the peer's SETTINGS the session does not poll, so only the drops keep the queue
    // short.
    open_and_reset(&mut h, 1..10_001);
    assert_eq!(h.session.core.datagram_queue_len(), 1);
    assert_eq!(h.session.core.datagram_wakers(), 1);

    // The same holds after the SETTINGS while the driver does not poll, as while the congestion
    // window is full. The decoder stream sends its cancellations first, so that they stay
    // within its limit.
    h.peer_settings(true);
    h.poll_session();
    pull_decoder(&mut h);
    open_and_reset(&mut h, 10_001..20_001);
    assert_eq!(h.closed(), None);
    assert_eq!(h.session.core.datagram_queue_len(), 1);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(h.datagram_polls(), [http_id(kept)]);

    // A waker that outlives its exchange does not queue it.
    let waker = h
        .app
        .0
        .borrow_mut()
        .datagram_wakers
        .remove(&http_id(kept))
        .expect("the exchange waits for its waker");
    h.ready_edge(
        kept,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            final_size: request.len() as u64,
        },
    );
    let wakes = h.datagram_wakes();
    waker.wake();
    assert_eq!(h.session.core.datagram_queue_len(), 0);
    assert_eq!(h.datagram_wakes(), wakes);
    assert_eq!(h.session.core.datagram_wakers(), 0);
}

#[test]
fn a_received_datagram_does_not_schedule_a_poll() {
    let mut h = datagram_harness();
    let id = client_bidi(0);
    h.receive(id, &headers_frame(CONNECT_UDP), false);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(
        h.datagram_polls(),
        [1],
        "the first poll follows the delivery"
    );

    // The exchange waits for its waker, which a received datagram does not fire.
    let wakes = h.datagram_wakes();
    h.datagram(b"\x00\x00ping");
    assert_eq!(
        h.received_datagrams(),
        [(http_id(id), Bytes::from_static(b"\x00ping"))]
    );
    assert_eq!(h.datagram_wakes(), wakes);
    assert_eq!(h.session.core.datagram_queue_len(), 0);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert!(h.datagram_polls().is_empty());
}

#[test]
fn ten_thousand_gets_allocate_no_datagram_state() {
    for builder in [H3ApplicationBuilder::new(), datagram_builder()] {
        let mut h = Harness::with(builder);
        h.event(ConnEvent::Connected);
        h.peer_settings(true);
        let wakes = h.datagram_wakes();
        let request = headers_frame(GET);
        for index in 0..10_000 {
            let id = client_bidi(index);
            h.receive(id, &request, true);
            assert_eq!(h.session.core.datagram_wakers(), 0);
            h.pull_all(id, 4096);
            h.ready_edge(id, StreamReady::Closed);
        }
        assert_eq!(h.log().len(), 40_000, "every GET was served");
        assert_eq!(h.session.core.datagram_queue_len(), 0);
        assert_eq!(h.datagram_wakes(), wakes);
    }
}

#[test]
fn a_second_flow_opened_while_the_first_is_producing_still_sends() {
    let mut h = datagram_harness();
    h.app.0.borrow_mut().datagram_burst = Some(1);
    let first = client_bidi(0);
    h.receive(first, &headers_frame(CONNECT_UDP), false);
    h.send_datagrams(first, &[b"a1", b"a2", b"a3"]);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    assert!(
        h.pull_datagrams(&mut sink).is_ready(),
        "the first flow has more"
    );

    // The second flow's first poll follows its delivery, without a wake of its own.
    let second = client_bidi(1);
    h.send_datagrams(second, &[b"b1"]);
    h.receive(second, &headers_frame(CONNECT_UDP), false);
    assert!(h.pull_datagrams(&mut sink).is_ready());
    assert_eq!(h.datagram_polls(), [1, 1, 5]);
    assert_eq!(
        sink.pushed,
        [
            Bytes::from_static(b"\x00a1"),
            Bytes::from_static(b"\x00a2"),
            Bytes::from_static(b"\x01b1")
        ]
    );
}

#[test]
fn producers_take_turns_in_the_order_they_became_ready() {
    let open = || {
        let mut h = datagram_harness();
        h.app.0.borrow_mut().datagram_burst = Some(1);
        for (id, payloads) in [
            (client_bidi(0), [&b"a1"[..], b"a2", b"a3"]),
            (client_bidi(1), [&b"b1"[..], b"b2", b"b3"]),
        ] {
            h.send_datagrams(id, &payloads);
            h.receive(id, &headers_frame(CONNECT_UDP), false);
        }
        h
    };
    let turns = [
        &b"\x00a1"[..],
        b"\x01b1",
        b"\x00a2",
        b"\x01b2",
        b"\x00a3",
        b"\x01b3",
    ];

    // With room for all, each poll gives every producer one turn.
    let mut h = open();
    let mut sink = FakeDatagramSink::new(1200, 4096);
    let mut polls = 1;
    while h.pull_datagrams(&mut sink).is_ready() {
        polls += 1;
    }
    assert_eq!(polls, 3, "the third poll empties both producers");
    assert_eq!(sink.pushed, turns);

    // With room for one datagram per poll, the producer the poll did not reach goes first next.
    // Each datagram's frame is 5 bytes: type, Length, Quarter Stream ID and two bytes.
    let mut h = open();
    let mut pushed = Vec::new();
    for _ in 0..turns.len() {
        let mut sink = FakeDatagramSink::new(1200, 5);
        let _ = h.pull_datagrams(&mut sink);
        pushed.extend(sink.pushed);
    }
    assert_eq!(pushed, turns);
}

#[test]
fn a_full_sink_keeps_the_exchange_queued_until_it_has_room() {
    let mut h = datagram_harness();
    let (first, second) = (client_bidi(0), client_bidi(1));
    h.send_datagrams(first, &[b"a1", b"a2", b"a3"]);
    h.send_datagrams(second, &[b"b1"]);
    h.receive(first, &headers_frame(CONNECT_UDP), false);
    h.receive(second, &headers_frame(CONNECT_UDP), false);

    // Room for one 5-byte frame: the first exchange's second push finds the sink full. The
    // exchange returns `Pending` without a waker, and the poll stops before the second.
    let mut sink = FakeDatagramSink::new(1200, 7);
    assert!(h.pull_datagrams(&mut sink).is_ready());
    assert_eq!(h.datagram_polls(), [1]);
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00a1")]);
    assert_eq!(h.session.core.datagram_queue_len(), 2);

    // The exchange the poll did not reach goes first, and finds the sink full too.
    assert!(h.pull_datagrams(&mut sink).is_ready());
    assert_eq!(h.datagram_polls(), [5]);

    sink.allowance = 4096;
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(h.datagram_polls(), [1, 5]);
    assert_eq!(
        sink.pushed,
        [
            Bytes::from_static(b"\x00a1"),
            Bytes::from_static(b"\x00a2"),
            Bytes::from_static(b"\x00a3"),
            Bytes::from_static(b"\x01b1")
        ]
    );
    assert_eq!(
        h.app.0.borrow().push_errors,
        [(1, DatagramPushError::Full), (5, DatagramPushError::Full)]
    );
}

#[test]
fn a_ready_exchange_that_did_not_push_is_polled_again_without_another_event() {
    let mut h = datagram_harness();
    h.app.0.borrow_mut().datagram_burst = Some(0);
    let id = client_bidi(0);
    h.send_datagrams(id, &[b"a1"]);
    h.receive(id, &headers_frame(CONNECT_UDP), false);

    // The exchange returns `Ready` without pushing. The driver polls again at once only after a
    // push, so the poll wakes it and returns `Pending`.
    let mut sink = FakeDatagramSink::new(1200, 4096);
    let wakes = h.datagram_wakes();
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(h.datagram_polls(), [1]);
    assert_eq!(h.datagram_wakes(), wakes + 1, "the poll wakes the driver");
    assert_eq!(h.session.core.datagram_queue_len(), 1);

    // The next poll, with no event in between, polls the exchange again.
    h.app.0.borrow_mut().datagram_burst = None;
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(h.datagram_polls(), [1]);
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00a1")]);
    assert_eq!(
        h.datagram_wakes(),
        wakes + 1,
        "a poll that pushed does not wake"
    );
}

#[test]
fn an_exchange_that_keeps_returning_ready_without_pushing_is_polled_once_per_poll() {
    let mut h = datagram_harness();
    let (idle, busy) = (client_bidi(0), client_bidi(1));
    h.app
        .0
        .borrow_mut()
        .datagram_bursts
        .insert(http_id(idle), 0);
    h.send_datagrams(idle, &[b"a1"]);
    h.send_datagrams(busy, &[b"b1", b"b2"]);
    h.receive(idle, &headers_frame(CONNECT_UDP), false);
    h.receive(busy, &headers_frame(CONNECT_UDP), false);
    let mut sink = FakeDatagramSink::new(1200, 4096);
    let wakes = h.datagram_wakes();

    // The other exchange pushes, so the driver polls again at once without a wake.
    assert!(h.pull_datagrams(&mut sink).is_ready());
    assert_eq!(h.datagram_polls(), [1, 5]);
    assert_eq!(h.datagram_wakes(), wakes);

    // Alone, the exchange is polled once per poll, and each poll wakes the driver once.
    for poll in 1..=3 {
        assert!(h.pull_datagrams(&mut sink).is_pending());
        assert_eq!(h.datagram_polls(), [1], "poll {poll}");
        assert_eq!(h.datagram_wakes(), wakes + poll, "poll {poll}");
        assert_eq!(h.session.core.datagram_queue_len(), 1);
    }
    assert_eq!(
        sink.pushed,
        [Bytes::from_static(b"\x01b1"), Bytes::from_static(b"\x01b2")]
    );
}

#[test]
fn a_ready_exchange_whose_push_was_refused_wakes_the_driver() {
    let mut h = datagram_harness();
    h.app.0.borrow_mut().datagram_burst = Some(1);
    let id = client_bidi(0);
    h.send_datagrams(id, &[b"a1", b"a2"]);
    h.receive(id, &headers_frame(CONNECT_UDP), false);

    // The transport refuses the push, and the exchange returns `Ready` with a payload left. A
    // refused push is not a push, so the poll wakes the driver and returns `Pending`.
    let mut sink = FakeDatagramSink::new(1200, 4096);
    sink.refusal = Some(DatagramError::TooLarge);
    let wakes = h.datagram_wakes();
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(h.datagram_polls(), [1]);
    assert!(sink.pushed.is_empty());
    assert_eq!(
        h.app.0.borrow().push_errors,
        [(1, DatagramPushError::TooLarge)]
    );
    assert_eq!(h.datagram_wakes(), wakes + 1);
    assert_eq!(h.session.core.datagram_queue_len(), 1);
}

#[test]
fn a_poll_that_finds_the_sink_full_does_not_wake_the_driver() {
    let mut h = datagram_harness();
    let (idle, full) = (client_bidi(0), client_bidi(1));
    h.app
        .0
        .borrow_mut()
        .datagram_bursts
        .insert(http_id(idle), 0);
    h.send_datagrams(idle, &[b"a1"]);
    h.send_datagrams(full, &[b"b1"]);
    h.receive(idle, &headers_frame(CONNECT_UDP), false);
    h.receive(full, &headers_frame(CONNECT_UDP), false);

    // Room for less than one 5-byte frame: the first exchange returns `Ready` without pushing,
    // and the second finds the sink full. The driver polls again once the sink has room, so the
    // poll does not wake it.
    let mut sink = FakeDatagramSink::new(1200, 4);
    let wakes = h.datagram_wakes();
    assert!(h.pull_datagrams(&mut sink).is_ready());
    assert_eq!(h.datagram_polls(), [1, 5]);
    assert!(sink.pushed.is_empty());
    assert_eq!(h.datagram_wakes(), wakes);
    assert_eq!(h.session.core.datagram_queue_len(), 2);

    h.app.0.borrow_mut().datagram_bursts.clear();
    sink.allowance = 4096;
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(h.datagram_polls(), [1, 5]);
    assert_eq!(
        sink.pushed,
        [Bytes::from_static(b"\x00a1"), Bytes::from_static(b"\x01b1")]
    );
    assert_eq!(h.datagram_wakes(), wakes);
}

#[test]
fn the_exchange_sink_takes_four_parts_and_maps_the_transport_refusals() {
    const LONGEST: [u8; 1199] = [7; 1199];
    const TOO_LONG: [u8; 1200] = [7; 1200];
    let mut h = datagram_harness();
    let id = client_bidi(0);
    h.receive(id, &headers_frame(CONNECT_UDP), false);
    let mut sink = FakeDatagramSink::new(1200, 1 << 20);

    h.app.0.borrow_mut().datagram_parts = Some(4);
    h.send_datagrams(id, &[b"abcdefgh"]);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(sink.pushed, [Bytes::from_static(b"\x00abcdefgh")]);
    assert_eq!(sink.parts, [5]);

    h.app.0.borrow_mut().datagram_parts = Some(5);
    h.send_datagrams(id, &[b"abcde"]);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(
        h.app.0.borrow().push_errors,
        [(1, DatagramPushError::TooLarge)]
    );

    // The longest payload is the connection's longest datagram less the Quarter Stream ID.
    h.app.0.borrow_mut().datagram_parts = None;
    h.send_datagrams(id, &[&TOO_LONG, &LONGEST]);
    assert!(h.pull_datagrams(&mut sink).is_pending());
    assert_eq!(h.app.0.borrow().push_errors.len(), 2);
    assert_eq!(sink.pushed.len(), 2);
    assert_eq!(sink.pushed[1].len(), 1200);

    for (refusal, error) in [
        (DatagramError::OverAllowance, DatagramPushError::Full),
        (DatagramError::TooLarge, DatagramPushError::TooLarge),
        (DatagramError::TooManyParts, DatagramPushError::TooLarge),
        (DatagramError::Unsupported, DatagramPushError::Closed),
        (DatagramError::Closed, DatagramPushError::Closed),
        (DatagramError::Expired, DatagramPushError::Closed),
    ] {
        sink.refusal = Some(refusal);
        h.send_datagrams(id, &[b"x"]);
        let _ = h.pull_datagrams(&mut sink);
        assert_eq!(
            h.app.0.borrow().push_errors.last(),
            Some(&(1, error)),
            "{refusal:?}"
        );
    }
}

#[test]
fn a_quarter_stream_id_that_is_cut_short_or_out_of_range_is_a_datagram_error() {
    for (datagram, closed) in [
        // 2^60 - 1, the largest Quarter Stream ID, names a stream without an exchange.
        (&b"\xcf\xff\xff\xff\xff\xff\xff\xff\x00"[..], None),
        // 2^60.
        (
            &b"\xd0\x00\x00\x00\x00\x00\x00\x00\x00"[..],
            Some(H3ErrorCode::DATAGRAM_ERROR.as_u64()),
        ),
        // A two-byte varint cut after its first byte, and an empty datagram.
        (&b"\x40"[..], Some(H3ErrorCode::DATAGRAM_ERROR.as_u64())),
        (&b""[..], Some(H3ErrorCode::DATAGRAM_ERROR.as_u64())),
    ] {
        let mut h = datagram_harness();
        h.datagram(datagram);
        assert_eq!(h.closed(), closed, "{datagram:02x?}");
    }
}

// ---------------------------------------------------------------------------------------------
// Extended CONNECT and WebTransport.

#[test]
fn webtransport_settings_carry_the_draft02_codepoint_alone() {
    let limits = WtLimits {
        max_data: 1 << 20,
        max_streams_bidi: 0,
        max_streams_uni: 16,
    };
    let mut h = Harness::with(H3ApplicationBuilder::new().webtransport(limits));
    h.conn.peer_max_datagram_frame_size = 0;
    h.event(ConnEvent::Connected);
    let Some(Frame::Settings(settings)) = h.control().1.into_iter().next() else {
        panic!("the control stream starts with SETTINGS");
    };
    assert_eq!(settings.get(SettingId::ENABLE_CONNECT_PROTOCOL), Some(1));
    // Draft-17 sessions are not served, so its codepoint is not sent.
    assert_eq!(settings.get(SettingId::WT_ENABLED), None);
    assert_eq!(settings.get(SettingId::ENABLE_WEBTRANSPORT), Some(1));
    assert_eq!(settings.get(SettingId::WT_INITIAL_MAX_DATA), Some(1 << 20));
    assert_eq!(
        settings.get(SettingId::WT_INITIAL_MAX_STREAMS_UNI),
        Some(16)
    );
    // A zero limit is the setting's default, and is left out.
    assert_eq!(settings.get(SettingId::WT_INITIAL_MAX_STREAMS_BIDI), None);
    // The QUIC connection has no datagrams, so SETTINGS_H3_DATAGRAM is not sent.
    assert_eq!(settings.get(SettingId::H3_DATAGRAM), None);

    let (_, settings) = sent_settings(H3ApplicationBuilder::new().enable_extended_connect(true));
    assert_eq!(settings.get(SettingId::ENABLE_CONNECT_PROTOCOL), Some(1));
    assert_eq!(settings.get(SettingId::WT_ENABLED), None);
    assert_eq!(settings.get(SettingId::ENABLE_WEBTRANSPORT), None);

    let (_, settings) = sent_settings(H3ApplicationBuilder::new());
    assert_eq!(settings.get(SettingId::ENABLE_CONNECT_PROTOCOL), None);
    assert_eq!(settings.get(SettingId::WT_ENABLED), None);
}

#[test]
fn webtransport_turns_quic_datagrams_on_in_the_default_transport() {
    let datagram_frame_size = |builder: H3ApplicationBuilder| {
        Harness::with(builder)
            .options
            .transport
            .expect("accept sets the transport")
            .max_datagram_frame_size()
    };
    let webtransport = || H3ApplicationBuilder::new().webtransport(WtLimits::default());
    // RFC 9221 recommends 65535.
    assert_eq!(datagram_frame_size(webtransport()), 65535);
    assert_eq!(datagram_frame_size(H3ApplicationBuilder::new()), 0);
    assert_eq!(
        datagram_frame_size(H3ApplicationBuilder::new().enable_extended_connect(true)),
        0
    );
    // A transport the builder is given keeps its own setting.
    let given = mvfstr_proto::TransportConfig::builder()
        .max_datagram_frame_size(1200)
        .build()
        .unwrap();
    assert_eq!(datagram_frame_size(webtransport().transport(given)), 1200);
}

#[test]
fn h3_datagram_is_sent_only_when_the_quic_connection_negotiated_datagrams() {
    let sent = |builder: H3ApplicationBuilder, peer: u64| {
        let mut h = Harness::with(builder);
        h.conn.peer_max_datagram_frame_size = peer;
        h.event(ConnEvent::Connected);
        let Some(Frame::Settings(settings)) = h.control().1.into_iter().next() else {
            panic!("the control stream starts with SETTINGS");
        };
        settings.get(SettingId::H3_DATAGRAM)
    };
    let webtransport = || H3ApplicationBuilder::new().webtransport(WtLimits::default());
    assert_eq!(sent(webtransport(), 1200), Some(1));
    // The peer takes no DATAGRAM frame.
    assert_eq!(sent(webtransport(), 0), None);
    // Without `enable_datagrams`, only WebTransport carries HTTP/3 datagrams.
    let with = mvfstr_proto::TransportConfig::builder()
        .max_datagram_frame_size(65535)
        .build()
        .unwrap();
    let connect = H3ApplicationBuilder::new()
        .enable_extended_connect(true)
        .transport(with);
    assert_eq!(sent(connect, 1200), None);
}

#[test]
fn an_h3_datagram_setting_other_than_0_or_1_is_a_settings_error() {
    // RFC 9297 section 2.1.1.
    for (value, closed) in [
        (0, None),
        (1, None),
        (2, Some(H3ErrorCode::SETTINGS_ERROR.as_u64())),
    ] {
        let mut h = Harness::new();
        h.event(ConnEvent::Connected);
        let mut settings = Settings::new();
        settings.set(SettingId::H3_DATAGRAM, value).unwrap();
        h.receive(client_uni(0), &control_stream(&settings), false);
        assert_eq!(h.closed(), closed, "SETTINGS_H3_DATAGRAM {value}");
    }
}

#[test]
fn webtransport_limits_must_fit_their_capsules() {
    let build = |limits: WtLimits| {
        H3ApplicationBuilder::new()
            .webtransport(limits)
            .build(Host::tokio(), |_| Ok(TestApp::default()))
            .err()
    };
    let out_of_range = |field| Some(H3ConfigError::OutOfRange { field });
    // A stream count cannot exceed 2^60, and data must fit a variable-length integer.
    assert_eq!(
        build(WtLimits {
            max_streams_bidi: (1 << 60) + 1,
            ..WtLimits::default()
        }),
        out_of_range("webtransport.max_streams_bidi")
    );
    assert_eq!(
        build(WtLimits {
            max_streams_uni: (1 << 60) + 1,
            ..WtLimits::default()
        }),
        out_of_range("webtransport.max_streams_uni")
    );
    assert_eq!(
        build(WtLimits {
            max_data: VARINT_MAX + 1,
            ..WtLimits::default()
        }),
        out_of_range("webtransport.max_data")
    );
    let largest = WtLimits {
        max_data: VARINT_MAX,
        max_streams_bidi: 1 << 60,
        max_streams_uni: 1 << 60,
    };
    assert_eq!(build(largest), None);
}

#[test]
fn webtransport_needs_a_transport_that_takes_quic_datagrams() {
    // Draft-17 section 3.1: a WebTransport server sends a max_datagram_frame_size above 0.
    let build = |builder: H3ApplicationBuilder| {
        builder
            .build(Host::tokio(), |_| Ok(TestApp::default()))
            .err()
    };
    let webtransport = || H3ApplicationBuilder::new().webtransport(WtLimits::default());
    let without = mvfstr_proto::TransportConfig::builder().build().unwrap();
    let with = mvfstr_proto::TransportConfig::builder()
        .max_datagram_frame_size(1200)
        .build()
        .unwrap();
    assert_eq!(
        build(webtransport().transport(Arc::clone(&without))),
        Some(H3ConfigError::OutOfRange {
            field: "transport.max_datagram_frame_size"
        })
    );
    assert_eq!(build(webtransport().transport(with)), None);
    assert_eq!(build(webtransport()), None);
    // Without WebTransport the transport need not take datagrams.
    assert_eq!(build(H3ApplicationBuilder::new().transport(without)), None);
}
/// Builds a harness that serves WebTransport with `limits`, whose peer has not sent SETTINGS.
fn wt_harness(limits: WtLimits) -> Harness {
    let mut h = Harness::with(H3ApplicationBuilder::new().webtransport(limits));
    h.event(ConnEvent::Connected);
    h
}

/// The peer SETTINGS that choose draft-02, with the SETTINGS_H3_DATAGRAM that WebTransport
/// requires.
const DRAFT02: &[(SettingId, u64)] = &[
    (SettingId::ENABLE_WEBTRANSPORT, 1),
    (SettingId::H3_DATAGRAM, 1),
];

/// Returns DRAFT02 with the peer's flow-control limits `limits`.
fn draft02_with(limits: &[(SettingId, u64)]) -> Vec<(SettingId, u64)> {
    [DRAFT02, limits].concat()
}

/// Opens the peer's control stream with SETTINGS holding `entries`.
fn peer_settings(h: &mut Harness, entries: &[(SettingId, u64)]) {
    let mut settings = Settings::new();
    for &(id, value) in entries {
        settings.set(id, value).unwrap();
    }
    h.receive(client_uni(0), &control_stream(&settings), false);
}

/// Returns the HEADERS frame of an extended CONNECT with `:protocol` `protocol`.
fn wt_connect(protocol: &str) -> Vec<u8> {
    wt_connect_with(protocol, &[])
}

/// Returns the HEADERS frame of an extended CONNECT with `:protocol` `protocol` and the fields
/// `extra`.
fn wt_connect_with(protocol: &str, extra: &[(&str, &str)]) -> Vec<u8> {
    let mut fields = vec![
        (":method", "CONNECT"),
        (":protocol", protocol),
        (":scheme", "https"),
        (":authority", "example.com"),
        (":path", "/moq"),
    ];
    fields.extend_from_slice(extra);
    headers_frame(&fields)
}

/// Returns whether the application received the request on stream `id`.
fn delivered(h: &Harness, id: StreamId) -> bool {
    h.log().iter().any(
        |event| matches!(event, Ev::Request { id: delivered, .. } if *delivered == http_id(id)),
    )
}

/// Returns whether the WebTransport application was asked to accept the session on `id`.
fn asked(h: &Harness, id: StreamId) -> bool {
    h.wt.requests()
        .iter()
        .any(|request| request.session == id.into_inner())
}

/// Returns the fields of the response head sent on `id`, which must be the only part sent.
fn response_head(h: &mut Harness, id: StreamId) -> Vec<(String, String)> {
    match &h.response(id)[..] {
        [Part::Headers(fields)] => fields.clone(),
        other => panic!("one response head: {other:?}"),
    }
}

/// The response head Roxygen answers a draft-02 session with.
fn draft02_accepted() -> Vec<(String, String)> {
    vec![
        (":status".to_owned(), "200".to_owned()),
        (
            "sec-webtransport-http3-draft".to_owned(),
            "draft02".to_owned(),
        ),
    ]
}

#[test]
fn a_session_request_reaches_the_webtransport_application_and_roxygen_answers_it() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let id = client_bidi(0);
    h.receive(id, &wt_connect("webtransport"), false);
    assert_eq!(
        h.wt.requests(),
        [WtRequest {
            session: 0,
            draft: WtDraft::Draft02,
            path: b"/moq".to_vec(),
            offered: Vec::new(),
            protocol: None,
        }]
    );
    // The 200 response goes out at once, without a pull, and the stream stays open.
    assert_eq!(response_head(&mut h, id), draft02_accepted());
    assert!(!h.conn.get(id).finished);
    assert_eq!(h.conn.get(id).reset, None);
    assert_eq!(h.session.core.webtransport(id), Some(None));
    // The owned application's exchange for the stream is cancelled, never given the request.
    assert_eq!(
        h.log(),
        [
            Ev::New(http_id(id)),
            Ev::Cancel {
                id: http_id(id),
                code: HttpErrorCode::CANCEL,
                peer: false
            }
        ]
    );
}

#[test]
fn a_session_response_the_stream_does_not_take_at_once_goes_out_as_it_takes_more() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let id = client_bidi(0);
    h.receive(id, &[], false);
    h.conn.get(id).send_window = 4;
    h.receive(id, &wt_connect("webtransport"), false);
    assert_eq!(h.conn.get(id).sent.len(), 4);
    for _ in 0..100 {
        h.ready_edge(id, StreamReady::Writable);
    }
    assert_eq!(response_head(&mut h, id), draft02_accepted());
}

#[test]
fn webtransport_requests_wait_for_the_peer_settings() {
    let mut h = wt_harness(WtLimits::default());
    let (session, websocket) = (client_bidi(0), client_bidi(1));
    h.receive(session, &wt_connect("webtransport"), false);
    // Another extended CONNECT does not wait.
    h.receive(websocket, &wt_connect("websocket"), false);
    assert!(!asked(&h, session));
    assert!(delivered(&h, websocket));
    assert_eq!(h.session.core.webtransport(session), None);

    peer_settings(&mut h, DRAFT02);
    assert!(asked(&h, session));
    assert_eq!(response_head(&mut h, session), draft02_accepted());
    assert_eq!(h.conn.get(session).reset, None);
}

#[test]
fn the_peer_settings_choose_draft02_which_is_the_draft_served() {
    // The draft-02 codepoint chooses draft-02, also beside the draft-17 one, whose sessions are
    // not served. Without it the draft-02 token is a plain extended CONNECT.
    let both = &[
        (SettingId::ENABLE_WEBTRANSPORT, 1),
        (SettingId::WT_ENABLED, 1),
        (SettingId::H3_DATAGRAM, 1),
    ][..];
    for settings in [DRAFT02, both] {
        let mut h = wt_harness(WtLimits::default());
        peer_settings(&mut h, settings);
        let session = client_bidi(0);
        h.receive(session, &wt_connect("webtransport"), false);
        assert!(
            asked(&h, session) && !delivered(&h, session),
            "{settings:?}"
        );
        assert_eq!(
            h.session.core.webtransport(session),
            Some(None),
            "{settings:?}"
        );
    }
    for settings in [&[(SettingId::WT_ENABLED, 1)][..], &[]] {
        let mut h = wt_harness(WtLimits::default());
        peer_settings(&mut h, settings);
        let plain = client_bidi(0);
        h.receive(plain, &wt_connect("webtransport"), false);
        assert!(delivered(&h, plain) && !asked(&h, plain), "{settings:?}");
        assert_eq!(h.session.core.webtransport(plain), None, "{settings:?}");
    }
}

#[test]
fn draft17_session_requests_are_refused_with_a_reason() {
    for settings in [DRAFT02, &[(SettingId::WT_ENABLED, 1)][..], &[]] {
        let mut h = wt_harness(WtLimits::default());
        peer_settings(&mut h, settings);
        let id = client_bidi(0);
        h.receive(id, &wt_connect("webtransport-h3"), false);
        // Roxygen answers 501 itself and tells the application why; it asks it nothing.
        assert_eq!(
            response_head(&mut h, id),
            [(":status".to_owned(), "501".to_owned())],
            "{settings:?}"
        );
        assert!(h.conn.get(id).finished, "{settings:?}");
        assert_eq!(
            h.conn.get(id).stop_sending,
            Some(H3ErrorCode::NO_ERROR.as_u64())
        );
        assert_eq!(
            h.wt.0.borrow().refused,
            [(0, WtRefusalReason::DraftNotServed)],
            "{settings:?}"
        );
        assert!(!asked(&h, id) && !delivered(&h, id), "{settings:?}");
        assert_eq!(h.session.core.webtransport(id), None);
    }
}

#[test]
fn a_server_without_a_webtransport_application_refuses_sessions() {
    let mut application = H3ApplicationBuilder::new()
        .webtransport(WtLimits::default())
        .build(Host::tokio(), |_| Ok(TestApp::default()))
        .unwrap();
    let info = ConnInfo {
        remote: "[::1]:4433".parse().unwrap(),
        local_ip: None,
        version: Version::V1,
        initial_ttl: None,
        tls_id: TlsConnId(0),
    };
    let mut session: H3Session<TestApp, NoWebTransport> = application
        .accept(&info, &mut ConnOptions::default())
        .unwrap();
    let mut conn = FakeConn::new();
    let mut receive = |conn: &mut FakeConn, id: StreamId, bytes: &[u8]| {
        conn.receive(id, bytes);
        session.core.on_stream(conn, id, StreamReady::Opened);
        session.core.on_stream(conn, id, StreamReady::Readable);
    };
    let control = control_stream(&{
        let mut settings = Settings::new();
        settings.set(SettingId::ENABLE_WEBTRANSPORT, 1).unwrap();
        settings.set(SettingId::H3_DATAGRAM, 1).unwrap();
        settings
    });
    receive(&mut conn, client_uni(0), &control);
    let id = client_bidi(0);
    receive(&mut conn, id, &wt_connect("webtransport"));
    assert_eq!(
        parse_request_stream(&conn.get(id).sent),
        [Part::Headers(vec![(
            ":status".to_owned(),
            "501".to_owned()
        )])]
    );
    assert!(conn.get(id).finished);
}

/// Checks that the WebTransport request on `id` was reset with H3_REQUEST_REJECTED, as a request
/// that was not processed.
fn assert_rejected(h: &mut Harness, id: StreamId) {
    let rejected = Some(H3ErrorCode::REQUEST_REJECTED.as_u64());
    assert_eq!(h.conn.get(id).reset, rejected);
    assert_eq!(h.conn.get(id).stop_sending, rejected);
    assert!(!delivered(h, id) && !asked(h, id));
    assert!(h.log().contains(&Ev::Cancel {
        id: http_id(id),
        code: HttpErrorCode::REFUSED_STREAM,
        peer: false
    }));
}

#[test]
fn omitted_webtransport_settings_leave_one_session_per_connection() {
    // The server offers session flow control and the peer's SETTINGS omit it, so it is off.
    let limits = WtLimits {
        max_data: 1 << 16,
        max_streams_bidi: 4,
        max_streams_uni: 4,
    };
    let mut h = wt_harness(limits);
    peer_settings(&mut h, DRAFT02);
    let (first, second, third) = (client_bidi(0), client_bidi(1), client_bidi(2));
    h.receive(first, &wt_connect("webtransport"), false);
    assert_eq!(h.session.core.webtransport(first), Some(None));
    assert_eq!(response_head(&mut h, first), draft02_accepted());

    h.receive(second, &wt_connect("webtransport"), false);
    assert_rejected(&mut h, second);
    assert_eq!(h.session.core.webtransport(second), None);

    // Once the first session ends, by the peer's reset of its stream, the connection takes
    // another. The handler hears of the end.
    h.ready_edge(
        first,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            final_size: 0,
        },
    );
    assert_eq!(h.session.core.webtransport(first), None);
    assert_eq!(
        h.wt.events(),
        [WtEv::Close {
            session: first.into_inner(),
            code: 0,
            reason: Bytes::new()
        }]
    );
    assert_eq!(
        h.conn.get(first).reset,
        Some(H3ErrorCode::REQUEST_CANCELLED.as_u64())
    );
    h.receive(third, &wt_connect("webtransport"), false);
    assert_eq!(h.conn.get(third).reset, None);
    assert_eq!(h.session.core.webtransport(third), Some(None));
}

#[test]
fn only_one_side_opting_in_leaves_webtransport_flow_control_off() {
    let offer = WtLimits {
        max_data: 1 << 16,
        ..WtLimits::default()
    };
    let peer_offer = draft02_with(&[
        (SettingId::WT_INITIAL_MAX_DATA, 5000),
        (SettingId::WT_INITIAL_MAX_STREAMS_BIDI, 3),
    ]);
    // The server alone opts in, then the peer alone.
    for (local, peer) in [(offer, DRAFT02), (WtLimits::default(), &peer_offer[..])] {
        let mut h = wt_harness(local);
        peer_settings(&mut h, peer);
        h.receive(client_bidi(0), &wt_connect("webtransport"), false);
        assert_eq!(h.session.core.webtransport(client_bidi(0)), Some(None));
        h.receive(client_bidi(1), &wt_connect("webtransport"), false);
        assert_rejected(&mut h, client_bidi(1));
    }

    // Both opt in: flow control is on, a limit the peer omitted is 0, and sessions share the
    // connection.
    let mut h = wt_harness(offer);
    peer_settings(&mut h, &peer_offer);
    let credit = WtLimits {
        max_data: 5000,
        max_streams_bidi: 3,
        max_streams_uni: 0,
    };
    for id in [client_bidi(0), client_bidi(1)] {
        h.receive(id, &wt_connect("webtransport"), false);
        assert_eq!(h.conn.get(id).reset, None);
        assert_eq!(h.session.core.webtransport(id), Some(Some(credit)));
    }
}

#[test]
fn without_flow_control_capsules_are_ignored() {
    let mut h = wt_harness(WtLimits {
        max_data: 1 << 16,
        ..WtLimits::default()
    });
    peer_settings(&mut h, DRAFT02);
    let id = client_bidi(0);
    let head = wt_connect("webtransport");
    h.receive(id, &head, false);
    assert_eq!(response_head(&mut h, id), draft02_accepted());

    // Credit capsules that lower a limit would be errors under flow control.
    let capsules = [
        capsule(0x190b_4d3d, &varint(0)),
        capsule(0x190b_4d3f, &varint(0)),
        capsule(0x190b_4d41, &varint(9)),
    ]
    .concat();
    let data = data_frame(&capsules);
    h.receive(id, &data, false);
    assert_eq!(h.conn.get(id).reset, None);
    assert_eq!(h.session.core.webtransport(id), Some(None));
    assert_eq!(h.conn.get(id).consumed, (head.len() + data.len()) as u64);
}

/// Opens a WebTransport session on `id` whose 200 response has gone out.
fn accepted_session(h: &mut Harness, id: StreamId) {
    h.receive(id, &wt_connect("webtransport"), false);
    assert_eq!(response_head(h, id), draft02_accepted());
}

#[test]
fn a_limit_the_peer_omitted_is_0_until_a_capsule_raises_it() {
    let mut h = wt_harness(WtLimits {
        max_data: 1 << 16,
        ..WtLimits::default()
    });
    peer_settings(
        &mut h,
        &draft02_with(&[(SettingId::WT_INITIAL_MAX_DATA, 5000)]),
    );
    let id = client_bidi(0);
    accepted_session(&mut h, id);
    let mut credit = WtLimits {
        max_data: 5000,
        max_streams_bidi: 0,
        max_streams_uni: 0,
    };
    assert_eq!(h.session.core.webtransport(id), Some(Some(credit)));

    h.receive(id, &data_frame(&capsule(0x190b_4d40, &varint(5))), false);
    credit.max_streams_uni = 5;
    assert_eq!(h.session.core.webtransport(id), Some(Some(credit)));

    // Capsules split across DATA frames.
    let capsules = [
        capsule(0x190b_4d3f, &varint(2)),
        capsule(0x190b_4d3d, &varint(6000)),
    ]
    .concat();
    let (first, second) = capsules.split_at(3);
    h.receive(id, &data_frame(first), false);
    h.receive(id, &data_frame(second), false);
    credit.max_streams_bidi = 2;
    credit.max_data = 6000;
    assert_eq!(h.session.core.webtransport(id), Some(Some(credit)));

    // The blocked capsules grant nothing.
    let blocked = [
        capsule(0x190b_4d41, &varint(6000)),
        capsule(0x190b_4d43, &varint(2)),
        capsule(0x190b_4d44, &varint(5)),
    ]
    .concat();
    h.receive(id, &data_frame(&blocked), false);
    assert_eq!(h.session.core.webtransport(id), Some(Some(credit)));
    assert_eq!(h.conn.get(id).reset, None);
}

#[test]
fn capsules_that_arrive_before_the_session_is_accepted_apply_once_it_is() {
    let limits = WtLimits {
        max_data: 1 << 16,
        ..WtLimits::default()
    };
    let mut h = wt_harness(limits);
    // The capsule comes with the request, ahead of the peer's SETTINGS.
    let id = client_bidi(0);
    let head = wt_connect("webtransport");
    let data = data_frame(&capsule(0x190b_4d3d, &varint(9000)));
    h.receive(id, &[head.clone(), data.clone()].concat(), false);
    assert_eq!(h.session.core.webtransport(id), None);
    assert_eq!(h.conn.get(id).consumed, head.len() as u64);
    peer_settings(
        &mut h,
        &draft02_with(&[(SettingId::WT_INITIAL_MAX_DATA, 5000)]),
    );
    let raised = WtLimits {
        max_data: 9000,
        ..WtLimits::default()
    };
    assert_eq!(h.session.core.webtransport(id), Some(Some(raised)));
    assert_eq!(h.conn.get(id).consumed, (head.len() + data.len()) as u64);

    // A session the application refuses is no session: its response is the refusal, with the
    // FIN, the rest of its stream is stopped, and its capsules are not processed.
    h.wt.0.borrow_mut().refusal = Some(WtRefusal::NOT_FOUND);
    let refused = client_bidi(1);
    h.receive(refused, &[head, data].concat(), false);
    assert!(asked(&h, refused));
    assert_eq!(h.session.core.webtransport(refused), None);
    assert_eq!(
        response_head(&mut h, refused),
        [(":status".to_owned(), "404".to_owned())]
    );
    assert!(h.conn.get(refused).finished);
    assert_eq!(
        h.conn.get(refused).stop_sending,
        Some(H3ErrorCode::NO_ERROR.as_u64())
    );
    assert_eq!(h.session.core.webtransport(id), Some(Some(raised)));
    assert!(h.wt.events().is_empty());
}

#[test]
fn zero_limits_followed_by_credit_capsules() {
    let mut h = wt_harness(WtLimits {
        max_data: 1 << 16,
        ..WtLimits::default()
    });
    // The peer opts in with one stream and sends its other limits as 0.
    peer_settings(
        &mut h,
        &draft02_with(&[
            (SettingId::WT_INITIAL_MAX_DATA, 0),
            (SettingId::WT_INITIAL_MAX_STREAMS_BIDI, 1),
            (SettingId::WT_INITIAL_MAX_STREAMS_UNI, 0),
        ]),
    );
    let id = client_bidi(0);
    accepted_session(&mut h, id);
    let capsules = [
        capsule(0x190b_4d3d, &varint(1)),
        capsule(0x190b_4d40, &varint(1 << 60)),
        capsule(0x190b_4d44, &varint(1 << 60)),
    ]
    .concat();
    h.receive(id, &data_frame(&capsules), false);
    let credit = WtLimits {
        max_data: 1,
        max_streams_bidi: 1,
        max_streams_uni: 1 << 60,
    };
    assert_eq!(h.session.core.webtransport(id), Some(Some(credit)));
    assert_eq!(h.conn.get(id).reset, None);

    // A limit that does not grow, a stream count above 2^60, or a blocked count above it closes
    // the session with WT_FLOW_CONTROL_ERROR.
    let flow_control_error = Some(0x045d_4487);
    let raised = capsule(0x190b_4d3d, &varint(10));
    for (index, bad) in [
        capsule(0x190b_4d3d, &varint(0)),
        [raised.clone(), capsule(0x190b_4d3d, &varint(10))].concat(),
        [raised.clone(), capsule(0x190b_4d3d, &varint(9))].concat(),
        capsule(0x190b_4d3f, &varint(1)),
        capsule(0x190b_4d40, &varint(0)),
        capsule(0x190b_4d40, &varint((1 << 60) + 1)),
        capsule(0x190b_4d43, &varint((1 << 60) + 1)),
    ]
    .into_iter()
    .enumerate()
    {
        let session = client_bidi(1 + index as u64);
        accepted_session(&mut h, session);
        h.receive(session, &data_frame(&bad), false);
        assert_eq!(h.conn.get(session).reset, flow_control_error, "{bad:x?}");
        assert_eq!(h.session.core.webtransport(session), None, "{bad:x?}");
    }
    assert_eq!(h.session.core.webtransport(id), Some(Some(credit)));
    assert_eq!(h.closed(), None);
}

#[test]
fn malformed_and_truncated_capsules_are_malformed_messages() {
    let message_error = Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
    let malformed = data_frame(&capsule(0x190b_4d3d, &[0x05, 0x00]));
    let whole = capsule(0x190b_4d3d, &varint(6000));
    let truncated = data_frame(&whole[..whole.len() - 1]);

    let mut h = wt_harness(WtLimits {
        max_data: 1 << 16,
        ..WtLimits::default()
    });
    peer_settings(
        &mut h,
        &draft02_with(&[(SettingId::WT_INITIAL_MAX_DATA, 5000)]),
    );
    let (first, second, third) = (client_bidi(0), client_bidi(1), client_bidi(2));
    accepted_session(&mut h, first);
    h.receive(first, &malformed, false);
    assert_eq!(h.conn.get(first).reset, message_error);
    accepted_session(&mut h, second);
    h.receive(second, &truncated, true);
    assert_eq!(h.conn.get(second).reset, message_error);
    // A data stream may end between capsules, which ends the session cleanly.
    accepted_session(&mut h, third);
    h.receive(third, &data_frame(&whole), false);
    let credit = WtLimits {
        max_data: 6000,
        ..WtLimits::default()
    };
    assert_eq!(h.session.core.webtransport(third), Some(Some(credit)));
    h.receive(third, &[], true);
    assert_eq!(h.conn.get(third).reset, None);
    assert!(h.conn.get(third).finished);

    // Without flow control its capsules are ignored even when malformed, but a data stream that
    // ends inside a capsule is still a malformed message.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let id = client_bidi(0);
    accepted_session(&mut h, id);
    h.receive(id, &malformed, false);
    assert_eq!(h.conn.get(id).reset, None);
    h.receive(id, &truncated, true);
    assert_eq!(h.conn.get(id).reset, message_error);
}

#[test]
fn a_session_the_peer_ends_frees_the_connection_for_another() {
    // A session ends when its CONNECT stream ends, and a FIN ends it as a close with code 0
    // would. Without flow control the connection then takes the next one.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let (first, second) = (client_bidi(0), client_bidi(1));
    accepted_session(&mut h, first);
    h.receive(first, &[], true);
    assert_eq!(h.session.core.webtransport(first), None);
    assert_eq!(
        h.wt.events(),
        [WtEv::Close {
            session: 0,
            code: 0,
            reason: Bytes::new()
        }]
    );
    // The server ends its side of the stream too.
    assert!(h.conn.get(first).finished);
    assert_eq!(h.conn.get(first).reset, None);

    accepted_session(&mut h, second);
    assert_eq!(h.conn.get(second).reset, None);
    assert_eq!(h.session.core.webtransport(second), Some(None));
}

#[test]
fn a_held_request_that_opens_no_session_gets_the_bytes_behind_its_head() {
    // The draft-02 token on a connection whose peer chooses draft-17 is a plain extended CONNECT.
    // Its body and FIN arrived while it waited for the peer's SETTINGS, and reach the
    // application once they come, with no other stream edge.
    let mut h = wt_harness(WtLimits::default());
    let id = client_bidi(0);
    let request = [wt_connect("webtransport"), data_frame(b"early")].concat();
    h.receive(id, &request, true);
    assert!(!delivered(&h, id));
    peer_settings(&mut h, &[(SettingId::WT_ENABLED, 1)]);
    assert!(delivered(&h, id));
    assert_eq!(h.session.core.webtransport(id), None);
    assert_eq!(read_all(&mut h, id), (b"early".to_vec(), None));
}

#[test]
fn a_session_request_names_an_https_resource_with_an_authority() {
    // Both drafts require a session's extended CONNECT to carry `:scheme` https and an
    // `:authority`. A request for a session that breaks this is malformed.
    let http = |protocol| {
        headers_frame(&[
            (":method", "CONNECT"),
            (":protocol", protocol),
            (":scheme", "http"),
            (":authority", "example.com"),
            (":path", "/moq"),
        ])
    };
    let host_only = |protocol| {
        headers_frame(&[
            (":method", "CONNECT"),
            (":protocol", protocol),
            (":scheme", "https"),
            (":path", "/moq"),
            ("host", "example.com"),
        ])
    };
    let message_error = Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
    let draft17 = &[(SettingId::WT_ENABLED, 1)][..];
    // The rule holds also for the draft-17 sessions this server refuses.
    for (settings, token) in [
        (draft17, "webtransport-h3"),
        (DRAFT02, "webtransport"),
        (DRAFT02, "webtransport-h3"),
    ] {
        let mut h = wt_harness(WtLimits::default());
        // One request arrives before the peer's SETTINGS, and waits for them.
        let held = client_bidi(0);
        h.receive(held, &http(token), false);
        peer_settings(&mut h, settings);
        assert_eq!(h.conn.get(held).reset, message_error, "{token}");
        for (index, request) in [host_only(token), http(token)].into_iter().enumerate() {
            let id = client_bidi(1 + index as u64);
            h.receive(id, &request, false);
            assert_eq!(h.conn.get(id).reset, message_error, "{token}");
        }
        for id in [held, client_bidi(1), client_bidi(2)] {
            assert!(!delivered(&h, id), "{token}");
        }
        assert!(h.wt.requests().is_empty(), "{token}");
        assert!(h.wt.0.borrow().refused.is_empty(), "{token}");
        let session = client_bidi(3);
        h.receive(session, &wt_connect(token), false);
        if token == "webtransport" {
            assert_eq!(h.session.core.webtransport(session), Some(None), "{token}");
        } else {
            assert_eq!(h.wt.0.borrow().refused.len(), 1, "{token}");
        }
    }
    // The draft-02 token where the peer did not choose draft-02 is a plain extended CONNECT,
    // which the rule does not cover.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, draft17);
    let plain = client_bidi(0);
    h.receive(plain, &http("webtransport"), false);
    assert!(delivered(&h, plain));
    assert_eq!(h.session.core.webtransport(plain), None);
}

#[test]
fn session_requests_from_a_client_without_what_webtransport_requires_are_malformed() {
    // Draft-17 section 3.1: a client sends SETTINGS_H3_DATAGRAM 1 and a non-zero
    // max_datagram_frame_size, or every session request it makes is malformed.
    let without_setting = &[(SettingId::ENABLE_WEBTRANSPORT, 1)][..];
    let message_error = Some(H3ErrorCode::MESSAGE_ERROR.as_u64());
    for (settings, peer_datagrams, opens) in [
        (without_setting, 65535, false),
        (DRAFT02, 0, false),
        (DRAFT02, 65535, true),
    ] {
        let mut h = Harness::with(H3ApplicationBuilder::new().webtransport(WtLimits::default()));
        h.conn.peer_max_datagram_frame_size = peer_datagrams;
        h.event(ConnEvent::Connected);
        peer_settings(&mut h, settings);
        let id = client_bidi(0);
        h.receive(id, &wt_connect("webtransport"), false);
        let case = format!("{settings:?} {peer_datagrams}");
        assert_eq!(asked(&h, id), opens, "{case}");
        assert!(!delivered(&h, id), "{case}");
        let reset = h.conn.get(id).reset;
        assert_eq!(reset, if opens { None } else { message_error }, "{case}");
    }
}

/// Builds a harness that serves WebTransport with the protocols `protocols`, whose peer chose
/// draft-02.
fn wt_protocols_harness(protocols: &[&str]) -> Harness {
    let builder = H3ApplicationBuilder::new()
        .webtransport(WtLimits::default())
        .webtransport_protocols(protocols.iter().copied());
    let mut h = Harness::with(builder);
    h.event(ConnEvent::Connected);
    peer_settings(&mut h, DRAFT02);
    h
}

#[test]
fn the_webtransport_protocol_is_chosen_from_the_clients_offer() {
    let mut h = wt_protocols_harness(&["moqt-17", "moqt-16"]);
    let id = client_bidi(0);
    // The client prefers moqt-16; the server's order chooses among the protocols both speak.
    // Parameters are ignored, and the field may span lines.
    let offer = [
        ("wt-available-protocols", r#""moqt-16", "moqt-17";q=1"#),
        ("wt-available-protocols", r#""other\"one""#),
    ];
    h.receive(id, &wt_connect_with("webtransport", &offer), false);
    let request = &h.wt.requests()[0];
    assert_eq!(request.offered, ["moqt-16", "moqt-17", r#"other"one"#]);
    assert_eq!(request.protocol.as_deref(), Some("moqt-17"));
    let mut expected = draft02_accepted();
    expected.push(("wt-protocol".to_owned(), r#""moqt-17""#.to_owned()));
    assert_eq!(response_head(&mut h, id), expected);
}

#[test]
fn a_request_that_offers_no_suitable_protocol_gets_no_protocol_and_may_be_refused() {
    // A server that serves no protocol chooses none; nor does one whose protocols the client
    // does not offer, or whose offer is ignored as malformed: any member that is not a String
    // makes the whole field ignored.
    let cases: [(&[&str], &[(&str, &str)], &[&str]); 4] = [
        (
            &[],
            &[("wt-available-protocols", r#""moqt-16""#)],
            &["moqt-16"],
        ),
        (
            &["moqt-17"],
            &[("wt-available-protocols", r#""moqt-16""#)],
            &["moqt-16"],
        ),
        (
            &["moqt-16"],
            &[("wt-available-protocols", r#""moqt-16", moqt-17"#)],
            &[],
        ),
        (&["moqt-16"], &[], &[]),
    ];
    for (served, offer, offered) in cases {
        let mut h = wt_protocols_harness(served);
        let id = client_bidi(0);
        h.receive(id, &wt_connect_with("webtransport", offer), false);
        let request = &h.wt.requests()[0];
        assert_eq!(request.offered, offered, "{served:?} {offer:?}");
        assert_eq!(request.protocol, None, "{served:?} {offer:?}");
        // Accepted, the session's response carries no WT-Protocol.
        assert_eq!(response_head(&mut h, id), draft02_accepted());

        // An application that requires a protocol refuses the session, as the draft lets a
        // server do; the refusal carries no WT-Protocol and opens no session.
        let mut h = wt_protocols_harness(served);
        h.wt.0.borrow_mut().require_protocol = true;
        h.receive(id, &wt_connect_with("webtransport", offer), false);
        assert_eq!(
            response_head(&mut h, id),
            [(":status".to_owned(), "400".to_owned())]
        );
        assert!(h.conn.get(id).finished);
        assert_eq!(h.session.core.webtransport(id), None);
    }
}

#[test]
fn webtransport_protocols_must_be_strings_a_field_can_carry() {
    let build = |protocols: &[&str]| {
        H3ApplicationBuilder::new()
            .webtransport(WtLimits::default())
            .webtransport_protocols(protocols.iter().copied())
            .build(Host::tokio(), |_| Ok(TestApp::default()))
            .err()
    };
    let out_of_range = Some(H3ConfigError::OutOfRange {
        field: "webtransport_protocols",
    });
    assert_eq!(build(&["moqt-16", r#"with "quotes" \ and spaces"#]), None);
    for bad in ["", "caf\u{e9}", "tab\t", "line\n"] {
        assert_eq!(build(&["moqt-16", bad]), out_of_range, "{bad:?}");
    }
}

/// Builds a harness serving WebTransport whose peer chose draft-02 with the flow-control limits
/// `limits`, with an accepted session on the first request stream.
fn wt_session(local: WtLimits, limits: &[(SettingId, u64)]) -> Harness {
    let mut h = wt_harness(local);
    peer_settings(&mut h, &draft02_with(limits));
    accepted_session(&mut h, client_bidi(0));
    h
}

/// Returns the header of a WebTransport unidirectional stream of session `session`, then
/// `data`.
fn wt_uni(session: u64, data: &[u8]) -> Vec<u8> {
    let mut bytes = BytesMut::new();
    UniStreamHeader::WebTransport {
        session_id: session,
    }
    .encode(&mut bytes)
    .unwrap();
    bytes.extend_from_slice(data);
    bytes.to_vec()
}

#[test]
fn a_peer_unidirectional_stream_reaches_the_handler_after_its_header() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let id = client_uni(4);
    let bytes = wt_uni(0, b"hello");
    h.receive(id, &bytes, false);
    assert_eq!(
        h.wt.edges(id),
        [WtStreamReady::Opened, WtStreamReady::Readable]
    );
    assert_eq!(h.wt.received(id), b"hello");
    assert_eq!(h.conn.get(id).consumed, bytes.len() as u64);
    h.receive(id, b" world", true);
    assert_eq!(h.wt.received(id), b"hello world");
    assert_eq!(
        h.wt.edges(id),
        [
            WtStreamReady::Opened,
            WtStreamReady::Readable,
            WtStreamReady::Readable,
            WtStreamReady::Finished
        ]
    );
    assert_eq!(h.closed(), None);

    // A header split across arrivals, and a stream whose header, bytes and FIN come at once.
    let split = client_uni(5);
    h.receive(split, &bytes[..1], false);
    assert!(h.wt.edges(split).is_empty());
    h.receive(split, &bytes[1..], false);
    assert_eq!(
        h.wt.edges(split),
        [WtStreamReady::Opened, WtStreamReady::Readable]
    );
    assert_eq!(h.wt.received(split), b"hello");
    let whole = client_uni(6);
    h.receive(whole, &bytes, true);
    assert_eq!(
        h.wt.edges(whole),
        [
            WtStreamReady::Opened,
            WtStreamReady::Readable,
            WtStreamReady::Finished
        ]
    );
}

/// Returns the header of a WebTransport bidirectional stream of session `session`, then `data`.
fn wt_bidi(session: u64, data: &[u8]) -> Vec<u8> {
    let mut bytes = BytesMut::new();
    WtBidiHeader {
        session_id: session,
    }
    .encode(&mut bytes)
    .unwrap();
    bytes.extend_from_slice(data);
    bytes.to_vec()
}

/// Returns whether stream `id` became an exchange of the owned application.
fn exchange_made(h: &Harness, id: StreamId) -> bool {
    h.log().contains(&Ev::New(http_id(id)))
}

#[test]
fn a_peer_bidirectional_stream_reaches_the_handler_which_answers_through_the_pull_path() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let id = client_bidi(1);
    let bytes = wt_bidi(0, b"ping");
    h.receive(id, &bytes, false);
    assert_eq!(
        h.wt.edges(id),
        [WtStreamReady::Opened, WtStreamReady::Readable]
    );
    assert_eq!(h.wt.received(id), b"ping");
    assert_eq!(h.conn.get(id).consumed, bytes.len() as u64);
    assert!(!exchange_made(&h, id));

    // The handler's bytes go out as it pushes them, with no header on a stream the peer opened.
    h.wt.send(id, b"pong", true);
    let (poll, sink) = h.pull(id, 1 << 16);
    assert!(poll.is_ready());
    assert_eq!(sink.pushed, b"pong");
    assert!(sink.finished);
    assert_eq!(h.wt.allowances(), [(id, 1 << 16)]);

    // A request stream on the same connection is still an exchange.
    let request = client_bidi(2);
    h.receive(request, &headers_frame(GET), true);
    assert!(delivered(&h, request));
    // A stream whose first bytes come apart waits for them before it is either.
    let split = client_bidi(3);
    h.receive(split, &bytes[..1], false);
    assert!(h.wt.edges(split).is_empty() && !exchange_made(&h, split));
    h.receive(split, &bytes[1..], false);
    assert_eq!(
        h.wt.edges(split),
        [WtStreamReady::Opened, WtStreamReady::Readable]
    );
    // A request whose first frame type takes two bytes, as a reserved type may.
    let early = client_bidi(4);
    let get = [frame(FrameType::grease(2), b""), headers_frame(GET)].concat();
    h.receive(early, &get[..1], false);
    assert!(!exchange_made(&h, early));
    h.receive(early, &get[1..], true);
    assert!(delivered(&h, early));
}

#[test]
fn handlers_run_at_each_session_poll_and_their_deadlines_count() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let id = h.wt_run(|session| (session.session_id(), session.protocol().map(str::to_owned)));
    assert_eq!(id, (0, None));
    h.poll_session();
    assert_eq!(h.wt.0.borrow().polls.get(&0), Some(&2));

    assert_eq!(h.session.core.deadline(), None);
    let at = h.conn.now + Duration::from_secs(5);
    h.wt.0.borrow_mut().deadline = Some(at);
    assert_eq!(h.session.core.deadline(), Some(at));
    // A handler's deadline counts until its session ends.
    h.receive(client_bidi(0), &[], true);
    assert_eq!(h.session.core.deadline(), None);
    h.poll_session();
    assert_eq!(h.wt.0.borrow().polls.get(&0), Some(&2));
}

/// The wire order of the streams handlers open in the tests.
const WT_ORDER: SendOrder = SendOrder {
    class: 1,
    urgency: 3,
    incremental: false,
    order: 0,
};

#[test]
fn streams_the_handler_opens_carry_their_header_ahead_of_the_handlers_bytes() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let (uni, bidi) = h.wt_run(|session| {
        (
            session.open_uni(WT_ORDER).unwrap().stream(),
            session.open_bidi(WT_ORDER).unwrap().stream(),
        )
    });
    assert_eq!((uni, bidi), (server_uni(1), server_bidi(0)));
    // Each is put on the pull-ready list for its first pull.
    assert_eq!(h.conn.get(uni).producer_wakes, 1);
    assert_eq!(h.conn.get(bidi).producer_wakes, 1);
    assert_eq!(h.conn.get(uni).order, Some(WT_ORDER));

    h.wt.send(uni, b"data", true);
    let (poll, sink) = h.pull(uni, 1 << 16);
    assert!(poll.is_ready());
    assert_eq!(sink.pushed, wt_uni(0, b"data"));
    // The header is the part ahead of the handler's bytes, which are the shared payload.
    assert_eq!(sink.parts, [4]);
    assert!(sink.finished);
    // The handler's allowance leaves room for the header.
    let header = wt_uni(0, b"").len();
    assert_eq!(h.wt.allowances(), [(uni, (1 << 16) - header)]);

    // A FIN alone carries the header too.
    h.wt.send(bidi, b"", true);
    let (_, sink) = h.pull(bidi, 1 << 16);
    assert_eq!(sink.pushed, wt_bidi(0, b""));
    assert!(sink.finished);

    // The handler opens streams within the transport's limits.
    h.conn.uni_limit = h.conn.next_uni;
    let refused = h.wt_run(|session| session.open_uni(WT_ORDER).err());
    assert_eq!(refused, Some(OpenError::StreamLimit));
}

#[test]
fn a_pull_whose_allowance_the_stream_header_fills_stages_the_header_and_stays_ready() {
    // Flow control is off, as it is for Chrome.
    let mut h = wt_session(WtLimits::default(), &[]);
    let header = wt_uni(0, b"");
    let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    // The handler's last bytes and its FIN are queued, so it has no reason to wake the stream
    // itself.
    h.wt.send(id, b"last", true);
    // mvfstr polls a stream at whatever allowance the streams ahead of it leave, here less than
    // the header. Roxygen stages what fits of the header without asking the handler, and the
    // poll is Ready, so the stream stays on the pull-ready list.
    let (poll, sink) = h.pull(id, header.len() - 1);
    assert!(poll.is_ready());
    assert_eq!(sink.pushed, header[..header.len() - 1]);
    assert_eq!(h.wt.allowances(), []);
    // Until the whole header is staged, the handler has sent nothing.
    assert_eq!(handler_offsets(&mut h, id), (0, 0));
    // The rest of the header goes ahead of the handler's bytes at the next pull.
    let (poll, sink) = h.pull(id, 1 << 16);
    assert!(poll.is_ready());
    assert_eq!(sink.pushed, [&header[header.len() - 1..], b"last"].concat());
    assert!(sink.finished);
    assert_eq!(h.wt.allowances(), [(id, (1 << 16) - 1)]);
    assert_eq!(h.conn.get(id).sent, wt_uni(0, b"last"));
    assert_eq!(handler_offsets(&mut h, id), (0, 4));

    // An allowance that the header fills exactly takes the header alone.
    let other = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    h.wt.send(other, b"x", true);
    let (poll, sink) = h.pull(other, header.len());
    assert!(poll.is_ready());
    assert_eq!(sink.pushed, header);
    assert!(h.wt.allowances().iter().all(|&(seen, _)| seen != other));
    let (poll, sink) = h.pull(other, 1 << 16);
    assert!(poll.is_ready());
    assert_eq!(sink.pushed, b"x");
    assert!(sink.finished);
}

/// Returns the acknowledged and sent ends of stream `id` as its handler sees them.
fn handler_offsets(h: &mut Harness, id: StreamId) -> (u64, u64) {
    h.wt_run(move |session| {
        let stream = session.stream(WtStreamId(id)).unwrap();
        (stream.acked_end(), stream.sent_end())
    })
}

#[test]
fn progress_offsets_the_handler_sees_do_not_count_the_stream_header() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    h.wt.send(id, b"data", false);
    assert!(h.pull(id, 1 << 16).0.is_ready());
    let header = wt_uni(0, b"").len() as u64;
    assert_eq!(h.conn.get(id).sent.len() as u64, header + 4);
    // None of the handler's bytes are acknowledged until the whole header is.
    h.conn.get(id).acked = header - 1;
    assert_eq!(handler_offsets(&mut h, id), (0, 4));
    h.conn.get(id).acked = header + 2;
    assert_eq!(handler_offsets(&mut h, id), (2, 4));
    // A tracked offset counts from the handler's first byte.
    h.wt_run(move |session| session.stream(WtStreamId(id)).unwrap().track(3).unwrap());
    assert_eq!(h.conn.get(id).tracked, Some(header + 3));
    // Before the header is staged, the handler has sent nothing.
    let fresh = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    assert_eq!(handler_offsets(&mut h, fresh), (0, 0));

    // On a stream the peer opened, the send half carries no header.
    let bidi = client_bidi(1);
    h.receive(bidi, &wt_bidi(0, b"ping"), false);
    h.wt.send(bidi, b"pong", false);
    assert!(h.pull(bidi, 1 << 16).0.is_ready());
    h.conn.get(bidi).acked = 1;
    assert_eq!(handler_offsets(&mut h, bidi), (1, 4));
}

#[test]
fn stream_resets_and_stops_reach_the_handler_in_its_own_terms() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let id = client_bidi(1);
    let bytes = wt_bidi(0, b"ping");
    h.receive(id, &bytes, false);
    // The final size does not count the header, and a WebTransport code is the application's.
    h.ready_edge(
        id,
        StreamReady::Reset {
            code: app(H3ErrorCode::webtransport(7).as_u64()),
            final_size: bytes.len() as u64,
        },
    );
    h.ready_edge(
        id,
        StreamReady::Stopped {
            code: app(H3ErrorCode::webtransport(u32::MAX).as_u64()),
        },
    );
    // A code outside the WebTransport range is none of the application's.
    let other = client_uni(4);
    h.receive(other, &wt_uni(0, b""), false);
    h.ready_edge(
        other,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            final_size: 3,
        },
    );
    assert_eq!(
        h.wt.edges(id)[2..],
        [
            WtStreamReady::Reset {
                code: Some(7),
                final_size: 4
            },
            WtStreamReady::Stopped {
                code: Some(u32::MAX)
            },
        ]
    );
    assert_eq!(
        h.wt.edges(other)[1..],
        [WtStreamReady::Reset {
            code: None,
            final_size: 0
        }]
    );
}

/// The local limits of a server that opts in to session flow control.
const LOCAL_CREDIT: WtLimits = WtLimits {
    max_data: 1 << 16,
    max_streams_bidi: 0,
    max_streams_uni: 0,
};

/// The peer's limits in the session-credit tests: 10 bytes and one unidirectional stream.
const PEER_CREDIT: &[(SettingId, u64)] = &[
    (SettingId::WT_INITIAL_MAX_DATA, 10),
    (SettingId::WT_INITIAL_MAX_STREAMS_UNI, 1),
];

#[test]
fn session_credit_limits_the_handlers_allowance_when_flow_control_is_on() {
    let mut h = wt_session(LOCAL_CREDIT, PEER_CREDIT);
    let session = client_bidi(0);
    let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    // The session's stream limit applies on top of the connection's.
    let refused = h.wt_run(|session| session.open_uni(WT_ORDER).err());
    assert_eq!(refused, Some(OpenError::StreamLimit));
    let bidi = h.wt_run(|session| session.open_bidi(WT_ORDER).err());
    assert_eq!(bidi, Some(OpenError::StreamLimit));

    // The header does not count against the session's data limit.
    h.wt.send(id, b"0123456789abcdef", false);
    let (poll, sink) = h.pull(id, 1 << 16);
    assert!(poll.is_ready());
    assert_eq!(sink.pushed, wt_uni(0, b"0123456789"));
    assert_eq!(h.wt.allowances(), [(id, 10)]);
    let (poll, sink) = h.pull(id, 1 << 16);
    assert!(poll.is_pending());
    assert!(sink.pushed.is_empty());
    assert_eq!(h.wt.allowances()[1], (id, 0));

    // A WT_MAX_DATA raise puts the blocked stream back on the pull-ready list.
    let wakes = h.conn.get(id).producer_wakes;
    h.receive(
        session,
        &data_frame(&capsule(0x190b_4d3d, &varint(14))),
        false,
    );
    assert_eq!(h.conn.get(id).producer_wakes, wakes + 1);
    let (_, sink) = h.pull(id, 1 << 16);
    assert_eq!(sink.pushed, b"abcd");
    assert_eq!(h.wt.allowances()[2], (id, 4));

    // A WT_MAX_STREAMS raise wakes the session, whose handler may open another stream.
    let wakes = h.wakes();
    h.receive(
        session,
        &data_frame(&capsule(0x190b_4d40, &varint(2))),
        false,
    );
    assert_eq!(h.wakes(), wakes + 1);
    let opened = h.wt_run(|session| session.open_uni(WT_ORDER).is_ok());
    assert!(opened);
}

#[test]
fn a_stream_held_back_by_session_credit_short_of_its_next_push_is_woken_when_the_credit_rises() {
    // Handlers that push each object whole, either once their allowance takes it or whatever
    // their allowance says.
    for push in [WtPush::Fitting, WtPush::Eager] {
        let mut h = wt_session(LOCAL_CREDIT, PEER_CREDIT);
        h.wt.0.borrow_mut().push = push;
        let session = client_bidi(0);
        let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
        h.wt.send(id, b"0123456", false);
        let (poll, sink) = h.pull(id, 1 << 16);
        assert!(poll.is_ready(), "{push:?}");
        assert_eq!(sink.pushed, wt_uni(0, b"0123456"), "{push:?}");
        // Three bytes of the session's ten are left, short of the next object.
        h.wt.send(id, b"abcdefgh", false);
        for _ in 0..2 {
            let (poll, sink) = h.pull(id, 1 << 16);
            assert!(poll.is_pending(), "{push:?}");
            assert!(sink.pushed.is_empty(), "{push:?}");
        }
        assert_eq!(h.wt.allowances().last(), Some(&(id, 3)), "{push:?}");

        // A WT_MAX_DATA raise puts the stream back on the pull-ready list, once.
        let wakes = h.conn.get(id).producer_wakes;
        h.receive(
            session,
            &data_frame(&capsule(0x190b_4d3d, &varint(20))),
            false,
        );
        assert_eq!(h.conn.get(id).producer_wakes, wakes + 1, "{push:?}");
        let (poll, sink) = h.pull(id, 1 << 16);
        assert!(poll.is_ready(), "{push:?}");
        assert_eq!(sink.pushed, b"abcdefgh", "{push:?}");
    }
}

#[test]
fn a_push_the_session_credit_refuses_below_the_streams_allowance_is_woken_when_the_credit_rises() {
    let mut h = wt_session(LOCAL_CREDIT, PEER_CREDIT);
    h.wt.0.borrow_mut().push = WtPush::Eager;
    let session = client_bidi(0);
    let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    // Twelve bytes against the session's ten: the session's credit refuses them, while the
    // stream's own allowance, five after the header, binds tighter and the transport never sees
    // the push.
    h.wt.send(id, b"0123456789ab", false);
    let header = wt_uni(0, b"").len();
    let (poll, sink) = h.pull(id, header + 5);
    assert!(poll.is_pending());
    assert!(sink.pushed.is_empty());
    assert_eq!(h.wt.allowances(), [(id, 5)]);

    let wakes = h.conn.get(id).producer_wakes;
    h.receive(
        session,
        &data_frame(&capsule(0x190b_4d3d, &varint(20))),
        false,
    );
    assert_eq!(h.conn.get(id).producer_wakes, wakes + 1);
    let (poll, sink) = h.pull(id, 1 << 16);
    assert!(poll.is_ready());
    assert_eq!(sink.pushed, wt_uni(0, b"0123456789ab"));
}

#[test]
fn a_handlers_first_push_parts_past_the_streams_allowance_is_refused_by_the_transport() {
    // Without session flow control, only the stream's allowance limits a push. The transport
    // must see the refusal, since it marks the stream `Writable` only for a push it refused.
    let mut h = wt_session(WtLimits::default(), &[]);
    h.wt.0.borrow_mut().push = WtPush::Eager;
    let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    h.wt.send(id, b"0123456789", false);
    let header = wt_uni(0, b"");

    // No room: the stream's header is refused.
    let (poll, sink) = h.pull(id, 0);
    assert!(poll.is_pending());
    assert_eq!(sink.refused, 1, "the transport refused the push");
    assert!(sink.pushed.is_empty());

    // Room for the header and less than the parts: the header goes as an entry of its own, and
    // the parts are refused.
    let (poll, sink) = h.pull(id, header.len() + 4);
    assert!(poll.is_pending());
    assert_eq!(sink.refused, 1, "the transport refused the parts");
    assert_eq!(sink.pushed, header, "the header alone is staged");
    assert!(sink.parts.is_empty(), "no part is staged");

    let (poll, sink) = h.pull(id, 1 << 16);
    assert!(poll.is_ready());
    assert_eq!(sink.pushed, b"0123456789");
    assert_eq!(h.conn.get(id).sent, wt_uni(0, b"0123456789"));
}

#[test]
fn session_credit_does_not_limit_the_allowance_when_flow_control_is_off() {
    // Without local limits, the server does not opt in, and the peer's limits do not apply.
    let mut h = wt_session(WtLimits::default(), PEER_CREDIT);
    let (first, second) = h.wt_run(|session| {
        (
            session.open_uni(WT_ORDER).unwrap().stream(),
            session.open_uni(WT_ORDER).unwrap().stream(),
        )
    });
    h.wt.send(first, b"0123456789abcdef", true);
    let (_, sink) = h.pull(first, 1 << 16);
    assert_eq!(sink.pushed, wt_uni(0, b"0123456789abcdef"));
    let header = wt_uni(0, b"").len();
    assert_eq!(h.wt.allowances(), [(first, (1 << 16) - header)]);
    h.wt.send(second, b"x", true);
    let (_, sink) = h.pull(second, 1 << 16);
    assert_eq!(sink.pushed, wt_uni(0, b"x"));
}

/// Returns the value of a WT_CLOSE_SESSION capsule with `code` and `reason`.
fn close_value(code: u32, reason: &[u8]) -> Vec<u8> {
    [&code.to_be_bytes()[..], reason].concat()
}

/// Returns a session's handler, a stream of each kind the peer opened for it and a stream the
/// handler opened.
fn session_with_streams() -> (Harness, StreamId, StreamId, StreamId) {
    let mut h = wt_session(WtLimits::default(), &[]);
    let uni = client_uni(4);
    h.receive(uni, &wt_uni(0, b""), false);
    let bidi = client_bidi(1);
    h.receive(bidi, &wt_bidi(0, b""), false);
    let ours = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    (h, uni, bidi, ours)
}

fn closes(h: &Harness) -> Vec<(u32, Bytes)> {
    h.wt.events()
        .into_iter()
        .filter_map(|event| match event {
            WtEv::Close { code, reason, .. } => Some((code, reason)),
            WtEv::Stream { .. }
            | WtEv::Drain { .. }
            | WtEv::Datagram { .. }
            | WtEv::StreamsAvailable { .. } => None,
        })
        .collect()
}

#[test]
fn a_handler_closes_its_session_with_a_close_capsule_and_its_streams_go() {
    let (mut h, uni, bidi, ours) = session_with_streams();
    let session = client_bidi(0);
    let head = h.conn.get(session).sent.len();
    h.wt_run(|session| session.close(7, "done"));
    assert_eq!(
        h.conn.get(session).sent[head..],
        data_frame(&capsule(0x2843, &close_value(7, b"done")))
    );
    assert!(h.conn.get(session).finished);
    // The handler that closed hears of no close.
    assert_eq!(closes(&h), []);
    // The session's streams are reset and stopped with WT_SESSION_GONE.
    let gone = H3ErrorCode::WT_SESSION_GONE.as_u64();
    assert_eq!(h.conn.get(uni).stop_sending, Some(gone));
    assert_eq!(h.conn.get(bidi).stop_sending, Some(gone));
    assert_eq!(h.conn.get(bidi).reset, Some(gone));
    assert_eq!(h.conn.get(ours).reset, Some(gone));
    // Nothing more reaches the handler, nor does it send.
    let seen = h.wt.events().len();
    h.receive(bidi, b"late", false);
    h.wt.send(ours, b"late", true);
    let (poll, sink) = h.pull(ours, 1 << 16);
    assert!(poll.is_pending() && sink.pushed.is_empty());
    assert_eq!(h.wt.events().len(), seen);
    assert_eq!(h.closed(), None);
}

#[test]
fn a_close_reason_is_cut_to_1024_bytes_at_a_character_boundary() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let session = client_bidi(0);
    let head = h.conn.get(session).sent.len();
    let reason = format!("a{}", "\u{e9}".repeat(600));
    h.wt_run(move |session| session.close(1, &reason));
    let cut = format!("a{}", "\u{e9}".repeat(511));
    assert_eq!(cut.len(), 1023);
    assert_eq!(
        h.conn.get(session).sent[head..],
        data_frame(&capsule(0x2843, &close_value(1, cut.as_bytes())))
    );
}

#[test]
fn a_peer_close_capsule_ends_the_session_with_its_code_and_reason() {
    let (mut h, uni, bidi, ours) = session_with_streams();
    let session = client_bidi(0);
    h.receive(
        session,
        &data_frame(&capsule(0x2843, &close_value(9, b"bye"))),
        false,
    );
    assert_eq!(closes(&h), [(9, Bytes::from_static(b"bye"))]);
    // The server ends its side of the stream, and the session's streams go.
    assert!(h.conn.get(session).finished);
    let gone = H3ErrorCode::WT_SESSION_GONE.as_u64();
    assert_eq!(h.conn.get(uni).stop_sending, Some(gone));
    assert_eq!(h.conn.get(bidi).reset, Some(gone));
    assert_eq!(h.conn.get(ours).reset, Some(gone));
    // The FIN that follows ends nothing more.
    h.receive(session, b"", true);
    assert_eq!(closes(&h).len(), 1);
    assert_eq!(h.closed(), None);
}

// Draft-17 section 6: a peer that ends its session resets and stops the session's streams with
// WT_SESSION_GONE, which tells of the session's end, not of its application giving up a stream.
// Those errors can arrive before the close capsule. The handler hears none of them, nor the end
// of a stream that closed meanwhile: it hears the peer's close, with its code and reason.
#[test]
fn a_peers_session_gone_errors_wait_for_its_close_and_go_with_the_session() {
    let (mut h, uni, bidi, ours) = session_with_streams();
    let session_gone = app(H3ErrorCode::WT_SESSION_GONE.as_u64());
    let before = h.wt.events().len();
    h.ready_edge(
        uni,
        StreamReady::Reset {
            code: session_gone,
            final_size: wt_uni(0, b"").len() as u64,
        },
    );
    h.ready_edge(uni, StreamReady::Closed);
    h.ready_edge(
        bidi,
        StreamReady::Reset {
            code: session_gone,
            final_size: wt_bidi(0, b"").len() as u64,
        },
    );
    h.ready_edge(bidi, StreamReady::Stopped { code: session_gone });
    h.ready_edge(ours, StreamReady::Stopped { code: session_gone });
    assert!(
        h.wt.events()[before..].is_empty(),
        "no stream error reaches the handler: {:?}",
        &h.wt.events()[before..]
    );

    let session = client_bidi(0);
    h.receive(
        session,
        &data_frame(&capsule(0x2843, &close_value(9, b"bye"))),
        false,
    );
    let after = h.wt.events()[before..].to_vec();
    assert!(
        after
            .iter()
            .all(|event| !matches!(event, WtEv::Stream { .. })),
        "{after:?}"
    );
    assert_eq!(closes(&h), [(9, Bytes::from_static(b"bye"))]);
    assert_eq!(
        h.session.deadline(),
        None,
        "no error waits once the session ended"
    );
    // The streams still open end at this side as the session goes.
    let gone = H3ErrorCode::WT_SESSION_GONE.as_u64();
    assert_eq!(h.conn.get(bidi).stop_sending, Some(gone));
    assert_eq!(h.conn.get(ours).reset, Some(gone));
    // Their later edges reach no one.
    h.ready_edge(bidi, StreamReady::Closed);
    assert_eq!(h.wt.events().len(), before + after.len());
    assert_eq!(h.closed(), None);
}

/// Returns the stream edges but `Opened` that the handler heard after its first `from` events.
fn stream_edges_since(h: &Harness, from: usize) -> Vec<(StreamId, WtStreamReady)> {
    h.wt.events()[from..]
        .iter()
        .filter_map(|event| match *event {
            WtEv::Stream { id, ready, .. } if ready != WtStreamReady::Opened => Some((id, ready)),
            _ => None,
        })
        .collect()
}

// A peer that resets and stops streams with WT_SESSION_GONE and keeps its session open sends no
// close for those errors to wait for. Each waits a probe timeout (three smoothed round trips and
// 25 ms) from its stream's first such error, and then reaches the handler as an error with no
// application code (draft-17 section 4.4), with the end of the stream it ended, and the stream's
// entry goes. Edges after the wait come at once.
#[test]
fn a_peers_session_gone_errors_reach_the_handler_without_a_code_once_no_close_came_in_time() {
    let (mut h, uni, bidi, ours) = session_with_streams();
    let rtt = Duration::from_millis(20);
    h.conn.smoothed_rtt = rtt;
    let wait = rtt * 3 + Duration::from_millis(25);
    let session_gone = app(H3ErrorCode::WT_SESSION_GONE.as_u64());
    let entries = h.session.core.wt_stream_entries();
    let before = h.wt.events().len();
    let first = h.conn.now + wait;
    h.ready_edge(
        uni,
        StreamReady::Reset {
            code: session_gone,
            final_size: wt_uni(0, b"").len() as u64,
        },
    );
    h.ready_edge(uni, StreamReady::Closed);
    h.conn.now += Duration::from_millis(10);
    let second = h.conn.now + wait;
    h.ready_edge(
        bidi,
        StreamReady::Reset {
            code: session_gone,
            final_size: wt_bidi(0, b"").len() as u64,
        },
    );
    h.ready_edge(ours, StreamReady::Stopped { code: session_gone });
    h.conn.now += Duration::from_millis(10);
    // A second error of a stream that waits waits with the first.
    h.ready_edge(bidi, StreamReady::Stopped { code: session_gone });
    assert_eq!(h.session.deadline(), Some(first), "the earliest wait ends");

    h.conn.now = first - Duration::from_millis(1);
    h.poll_session();
    assert_eq!(stream_edges_since(&h, before), []);

    h.conn.now = first;
    h.poll_session();
    assert_eq!(
        stream_edges_since(&h, before),
        [
            (
                uni,
                WtStreamReady::Reset {
                    code: None,
                    final_size: 0
                }
            ),
            (uni, WtStreamReady::Closed),
        ]
    );
    assert_eq!(h.session.core.wt_stream_entries(), entries - 1);
    assert_eq!(h.session.deadline(), Some(second));

    h.conn.now = second;
    h.poll_session();
    assert_eq!(
        stream_edges_since(&h, before)[2..],
        [
            (
                bidi,
                WtStreamReady::Reset {
                    code: None,
                    final_size: 0
                }
            ),
            (bidi, WtStreamReady::Stopped { code: None }),
            (ours, WtStreamReady::Stopped { code: None }),
        ]
    );
    assert_eq!(h.session.deadline(), None);
    h.ready_edge(bidi, StreamReady::Closed);
    h.ready_edge(ours, StreamReady::Closed);
    assert_eq!(
        stream_edges_since(&h, before)[5..],
        [(bidi, WtStreamReady::Closed), (ours, WtStreamReady::Closed)]
    );
    assert_eq!(h.session.core.wt_stream_entries(), entries - 3);
    assert_eq!(closes(&h), []);
    assert_eq!(h.closed(), None);
}

// A handler that ends its session when a held WT_SESSION_GONE error reaches it hears nothing more
// of the stream, and the stream's end, which had come and waited with the error, takes the
// stream's entry with it.
#[test]
fn a_session_its_handler_ends_at_a_released_session_gone_error_keeps_no_entry_of_the_stream() {
    let (mut h, uni, _, _) = session_with_streams();
    let session_gone = app(H3ErrorCode::WT_SESSION_GONE.as_u64());
    let entries = h.session.core.wt_stream_entries();
    let before = h.wt.events().len();
    h.ready_edge(
        uni,
        StreamReady::Reset {
            code: session_gone,
            final_size: wt_uni(0, b"").len() as u64,
        },
    );
    h.ready_edge(uni, StreamReady::Closed);
    h.wt.0.borrow_mut().close_at_reset = true;
    h.conn.now = h.session.deadline().expect("the error waits");
    h.poll_session();
    assert_eq!(
        stream_edges_since(&h, before),
        [(
            uni,
            WtStreamReady::Reset {
                code: None,
                final_size: 0
            }
        )]
    );
    assert_eq!(
        h.session.core.wt_stream_entries(),
        entries - 1,
        "no entry is left of the session's streams but those whose end is to come"
    );
}

// A peer that keeps opening streams and resetting them with WT_SESSION_GONE while its session
// stays open gets back the credit of each, but the connection holds at most
// MAX_SESSION_GONE_HELD of those streams for the session's close: past that, an error and the
// stream's end reach the handler at once, without an application code, and the held ones follow
// after their wait. The connection then keeps no entry for any of them.
#[test]
fn a_connection_holds_a_bounded_number_of_streams_for_the_close_of_their_session() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let session_gone = app(H3ErrorCode::WT_SESSION_GONE.as_u64());
    let header = wt_uni(0, b"");
    let reset = StreamReady::Reset {
        code: session_gone,
        final_size: header.len() as u64,
    };
    let released = WtStreamReady::Reset {
        code: None,
        final_size: 0,
    };
    let before = h.wt.events().len();
    let streams: Vec<StreamId> = (0..=MAX_SESSION_GONE_HELD as u64)
        .map(|index| client_uni(4 + index))
        .collect();
    for &id in &streams {
        h.receive(id, &header, false);
        h.ready_edge(id, reset);
        h.ready_edge(id, StreamReady::Closed);
    }
    assert_eq!(
        h.session.core.wt_stream_entries(),
        MAX_SESSION_GONE_HELD,
        "the held streams"
    );
    let last = streams[MAX_SESSION_GONE_HELD];
    assert_eq!(
        stream_edges_since(&h, before),
        [(last, released), (last, WtStreamReady::Closed)],
        "the stream past the bound"
    );

    let deadline = h.session.deadline().expect("the held streams wait");
    h.conn.now = deadline;
    h.poll_session();
    let heard = stream_edges_since(&h, before);
    let expected: Vec<(StreamId, WtStreamReady)> = streams[..MAX_SESSION_GONE_HELD]
        .iter()
        .flat_map(|&id| [(id, released), (id, WtStreamReady::Closed)])
        .collect();
    assert_eq!(heard[2..], expected[..]);
    assert_eq!(h.session.core.wt_stream_entries(), 0);
    assert_eq!(h.session.deadline(), None);
    assert_eq!(closes(&h), []);
}

#[test]
fn bytes_after_a_peer_close_capsule_reset_the_session_stream() {
    let close = capsule(0x2843, &close_value(9, b""));
    // In the DATA frame of the capsule, in a later DATA frame, or in a frame of another type.
    let cases = [
        data_frame(&[close.clone(), capsule(0x190b_4d41, &varint(0))].concat()),
        [data_frame(&close), data_frame(b"x")].concat(),
        [data_frame(&close), frame(FrameType::grease(0), b"")].concat(),
    ];
    for (case, bytes) in cases.iter().enumerate() {
        let mut h = wt_session(WtLimits::default(), &[]);
        let session = client_bidi(0);
        h.receive(session, bytes, false);
        assert_eq!(
            h.conn.get(session).stop_sending,
            Some(H3ErrorCode::MESSAGE_ERROR.as_u64()),
            "case {case}"
        );
        assert_eq!(closes(&h).len(), 1, "case {case}");
        assert_eq!(h.closed(), None, "case {case}");
    }
}

fn drains(h: &Harness) -> usize {
    h.wt.events()
        .iter()
        .filter(|event| matches!(event, WtEv::Drain { .. }))
        .count()
}

#[test]
fn a_peer_drain_capsule_reaches_the_handler_and_the_session_stays_open() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let session = client_bidi(0);
    h.receive(session, &data_frame(&capsule(0x78ae, b"")), false);
    assert_eq!(drains(&h), 1);
    assert_eq!(closes(&h), []);
    let opened = h.wt_run(|session| session.open_uni(WT_ORDER).is_ok());
    assert!(opened);
    assert!(!h.conn.get(session).finished);
}

#[test]
fn a_client_goaway_drains_every_session_and_the_sessions_stay_open() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let session = client_bidi(0);
    let sent = h.conn.get(session).sent.len();
    let mut goaway = BytesMut::new();
    Frame::Goaway(0).encode(&mut goaway).unwrap();
    // Draft-17 section 4.7: a GOAWAY asks the applications to end every session. The handler
    // hears of it, and the session stays open and may still open streams.
    h.receive(client_uni(0), &goaway, false);
    assert_eq!(drains(&h), 1);
    assert_eq!(closes(&h), []);
    assert_eq!(h.closed(), None);
    // The client asked, so no WT_DRAIN_SESSION goes back.
    assert_eq!(h.conn.get(session).sent.len(), sent);
    let opened = h.wt_run(|session| session.open_uni(WT_ORDER).is_ok());
    assert!(opened);
    assert!(!h.conn.get(session).finished);
    // A second GOAWAY tells the handler nothing new.
    h.receive(client_uni(0), &goaway, false);
    assert_eq!(drains(&h), 1);

    // A session that opens after the GOAWAY hears of it at once.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    h.receive(client_uni(0), &goaway, false);
    assert_eq!(drains(&h), 0);
    accepted_session(&mut h, client_bidi(0));
    assert_eq!(drains(&h), 1);
    assert_eq!(closes(&h), []);
}

#[test]
fn quiescing_drains_each_session() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let session = client_bidi(0);
    let head = h.conn.get(session).sent.len();
    h.session.core.on_quiesce(&mut h.conn);
    assert_eq!(
        h.conn.get(session).sent[head..],
        data_frame(&capsule(0x78ae, b""))
    );
    assert_eq!(drains(&h), 1);
    assert!(!h.conn.get(session).finished);
    // The connection stays until the session ends.
    assert_eq!(h.closed(), None);
}

#[test]
fn a_connection_error_found_as_quiescing_stages_a_session_head_ends_the_connection() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let id = client_bidi(0);
    h.receive(id, &[], false);
    h.conn.get(id).send_window = 1;
    // A HEADERS frame after the session's head, which a CONNECT stream may not carry, waits
    // until the server's 2xx head is staged.
    h.receive(
        id,
        &[wt_connect("webtransport"), headers_frame(GET)].concat(),
        false,
    );
    assert_eq!(h.conn.get(id).sent.len(), 1);
    assert_eq!(h.closed(), None);
    // The stream takes the rest of the head as quiescing drains the session, before any
    // Writable edge.
    h.conn.get(id).send_window = usize::MAX;
    h.session.core.on_quiesce(&mut h.conn);
    assert_eq!(h.closed(), Some(H3ErrorCode::FRAME_UNEXPECTED.as_u64()));
    assert_eq!(closes(&h), [(0, Bytes::new())]);
    assert_eq!(drains(&h), 0);
}

#[test]
fn streams_that_arrive_before_their_session_wait_for_it() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let session = client_bidi(0);
    // The session's stream has arrived, without its request head.
    h.receive(session, b"", false);
    let uni = client_uni(4);
    h.receive(uni, &wt_uni(0, b"early"), false);
    let bidi = client_bidi(1);
    h.receive(bidi, &wt_bidi(0, b"early"), true);
    assert!(h.wt.events().is_empty());
    assert_eq!(h.conn.get(uni).stop_sending, None);

    accepted_session(&mut h, session);
    assert_eq!(
        h.wt.edges(uni),
        [WtStreamReady::Opened, WtStreamReady::Readable]
    );
    assert_eq!(h.wt.received(uni), b"early");
    assert_eq!(
        h.wt.edges(bidi),
        [
            WtStreamReady::Opened,
            WtStreamReady::Readable,
            WtStreamReady::Finished
        ]
    );
}

#[test]
fn streams_of_a_refused_or_ended_session_are_turned_away() {
    let gone = H3ErrorCode::WT_SESSION_GONE.as_u64();
    let mut h = wt_harness(WtLimits::default());
    h.wt.0.borrow_mut().refusal = Some(WtRefusal::NOT_FOUND);
    peer_settings(&mut h, DRAFT02);
    let session = client_bidi(0);
    h.receive(session, b"", false);
    let early = client_uni(4);
    h.receive(early, &wt_uni(0, b"x"), false);
    h.receive(session, &wt_connect("webtransport"), false);
    assert_eq!(h.conn.get(early).stop_sending, Some(gone));
    let late = client_bidi(1);
    h.receive(late, &wt_bidi(0, b"x"), false);
    assert_eq!(h.conn.get(late).stop_sending, Some(gone));
    assert_eq!(h.conn.get(late).reset, Some(gone));
    assert!(h.wt.events().is_empty());

    // A session that ended, before and after its stream is gone.
    let mut h = wt_session(WtLimits::default(), &[]);
    let session = client_bidi(0);
    h.receive(session, b"", true);
    let ended = client_uni(4);
    h.receive(ended, &wt_uni(0, b""), false);
    assert_eq!(h.conn.get(ended).stop_sending, Some(gone));
    h.ready_edge(session, StreamReady::Closed);
    let closed = client_uni(5);
    h.receive(closed, &wt_uni(0, b""), false);
    assert_eq!(h.conn.get(closed).stop_sending, Some(gone));
    assert_eq!(h.closed(), None);
}

#[test]
fn streams_beyond_the_buffer_limit_are_rejected() {
    let rejected = H3ErrorCode::WT_BUFFERED_STREAM_REJECTED.as_u64();
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    // Session 4 has not arrived; its stream's Opened edge has.
    h.receive(client_bidi(1), b"", false);
    let buffered: Vec<StreamId> = (0..MAX_BUFFERED_STREAMS as u64)
        .map(|index| client_uni(4 + index))
        .collect();
    for &id in &buffered {
        h.receive(id, &wt_uni(4, b""), false);
    }
    let over = client_uni(4 + MAX_BUFFERED_STREAMS as u64);
    h.receive(over, &wt_uni(4, b""), false);
    assert_eq!(h.conn.get(over).stop_sending, Some(rejected));
    let bidi = client_bidi(2);
    h.receive(bidi, &wt_bidi(4, b""), false);
    assert_eq!(h.conn.get(bidi).stop_sending, Some(rejected));
    assert_eq!(h.conn.get(bidi).reset, Some(rejected));
    assert!(
        buffered
            .iter()
            .all(|&id| h.conn.get(id).stop_sending.is_none())
    );
    assert_eq!(h.closed(), None);
}

#[test]
fn a_stream_naming_a_session_no_client_could_open_closes_the_connection() {
    for session in [1, 2, 3] {
        let mut h = wt_session(WtLimits::default(), &[]);
        h.receive(client_uni(4), &wt_uni(session, b""), false);
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::ID_ERROR.as_u64()),
            "uni {session}"
        );
        let mut h = wt_session(WtLimits::default(), &[]);
        h.receive(client_bidi(1), &wt_bidi(session, b""), false);
        assert_eq!(
            h.closed(),
            Some(H3ErrorCode::ID_ERROR.as_u64()),
            "bidi {session}"
        );
    }
}

#[test]
fn a_buffered_stream_whose_session_was_a_plain_request_is_turned_away_once_it_ends() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let request = client_bidi(0);
    h.receive(request, b"", false);
    let early = client_uni(4);
    h.receive(early, &wt_uni(0, b""), false);
    h.receive(request, &headers_frame(GET), false);
    assert!(delivered(&h, request));
    assert_eq!(h.conn.get(early).stop_sending, None);
    h.ready_edge(
        request,
        StreamReady::Reset {
            code: app(H3ErrorCode::REQUEST_CANCELLED.as_u64()),
            final_size: 0,
        },
    );
    h.ready_edge(request, StreamReady::Closed);
    h.poll_session();
    assert_eq!(
        h.conn.get(early).stop_sending,
        Some(H3ErrorCode::WT_SESSION_GONE.as_u64())
    );
}

/// The limits the server grants in the receive-side credit tests: 8 bytes and two
/// unidirectional streams.
const GRANTED: WtLimits = WtLimits {
    max_data: 8,
    max_streams_bidi: 0,
    max_streams_uni: 2,
};

/// Returns what the server sent on the session's stream after its first `from` bytes.
fn session_sent(h: &mut Harness, from: usize) -> Vec<u8> {
    h.conn.get(client_bidi(0)).sent[from..].to_vec()
}

#[test]
fn data_the_handler_reads_is_granted_again() {
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    let head = h.conn.get(client_bidi(0)).sent.len();
    h.receive(client_uni(4), &wt_uni(0, b"0123"), false);
    // Half the window is still open: no capsule yet.
    assert_eq!(session_sent(&mut h, head), b"");
    h.receive(client_uni(4), b"45", false);
    // The header does not count; the handler read 6 of 8 bytes, so the limit moves to 6 + 8.
    assert_eq!(
        session_sent(&mut h, head),
        data_frame(&capsule(0x190b_4d3d, &varint(14)))
    );
    assert_eq!(h.closed(), None);
}

#[test]
fn streams_that_close_are_granted_again() {
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    let head = h.conn.get(client_bidi(0)).sent.len();
    let (first, second) = (client_uni(4), client_uni(5));
    h.receive(first, &wt_uni(0, b""), true);
    h.receive(second, &wt_uni(0, b""), true);
    h.ready_edge(first, StreamReady::Closed);
    assert_eq!(session_sent(&mut h, head), b"");
    h.ready_edge(second, StreamReady::Closed);
    assert_eq!(
        session_sent(&mut h, head),
        data_frame(&capsule(0x190b_4d40, &varint(4)))
    );
    // Two more streams fit the raised limit.
    for index in [6, 7] {
        h.receive(client_uni(index), &wt_uni(0, b""), false);
        assert_eq!(h.wt.edges(client_uni(index))[0], WtStreamReady::Opened);
    }
    assert_eq!(h.conn.get(client_bidi(0)).reset, None);
}

#[test]
fn a_peer_over_the_granted_limits_has_its_session_reset() {
    let flow_control_error = H3ErrorCode::WT_FLOW_CONTROL_ERROR.as_u64();
    // More data than granted, which the handler has not read.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    h.wt.0.borrow_mut().unread = true;
    h.receive(client_uni(4), &wt_uni(0, b"012345678"), false);
    assert_eq!(h.conn.get(client_bidi(0)).reset, Some(flow_control_error));
    assert_eq!(closes(&h), [(0, Bytes::new())]);
    assert_eq!(h.closed(), None);

    // More streams than granted, of either kind.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    h.receive(client_uni(4), &wt_uni(0, b""), false);
    h.receive(client_uni(5), &wt_uni(0, b""), false);
    assert_eq!(h.conn.get(client_bidi(0)).reset, None);
    h.receive(client_uni(6), &wt_uni(0, b""), false);
    assert_eq!(h.conn.get(client_bidi(0)).reset, Some(flow_control_error));
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    h.receive(client_bidi(1), &wt_bidi(0, b""), false);
    assert_eq!(h.conn.get(client_bidi(0)).reset, Some(flow_control_error));
}

#[test]
fn edges_of_the_streams_a_handler_opens_reach_it_until_the_stream_closes() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let (uni, bidi) = h.wt_run(|session| {
        (
            session.open_uni(WT_ORDER).unwrap().stream(),
            session.open_bidi(WT_ORDER).unwrap().stream(),
        )
    });
    h.wt.send(uni, b"data", false);
    assert!(h.pull(uni, 1 << 16).0.is_ready());
    h.ready_edge(uni, StreamReady::Progress);
    h.ready_edge(uni, StreamReady::Writable);
    h.ready_edge(
        uni,
        StreamReady::Stopped {
            code: app(H3ErrorCode::webtransport(5).as_u64()),
        },
    );
    assert_eq!(
        h.wt.edges(uni),
        [
            WtStreamReady::Progress,
            WtStreamReady::Writable,
            WtStreamReady::Stopped { code: Some(5) }
        ]
    );
    // The peer's half of a bidirectional stream the handler opened carries no header.
    h.receive(bidi, b"reply", true);
    assert_eq!(
        h.wt.edges(bidi),
        [WtStreamReady::Readable, WtStreamReady::Finished]
    );
    assert_eq!(h.wt.received(bidi), b"reply");

    // A stream's Closed edge is its last: the session no longer has the stream.
    h.ready_edge(uni, StreamReady::Closed);
    assert_eq!(h.wt.edges(uni).last(), Some(&WtStreamReady::Closed));
    let gone = h.wt_run(move |session| session.stream(WtStreamId(uni)).is_none());
    assert!(gone);
    h.ready_edge(uni, StreamReady::Progress);
    assert_eq!(h.wt.edges(uni).len(), 4);
}

#[test]
fn a_fin_reaches_the_handler_of_a_live_stream_in_each_edge_mode() {
    in_each_edge_mode(|edges| {
        let mut h = wt_session(WtLimits::default(), &[]);
        h.conn.data_edges = edges;
        // A peer stream's last bytes and FIN come together, and so does the peer's half of a
        // stream the handler opened.
        let uni = client_uni(4);
        h.receive(uni, &wt_uni(0, b"hello"), false);
        h.receive(uni, b" world", true);
        assert_eq!(
            h.wt.edges(uni),
            [
                WtStreamReady::Opened,
                WtStreamReady::Readable,
                WtStreamReady::Readable,
                WtStreamReady::Finished
            ]
        );
        let bidi = h.wt_run(|session| session.open_bidi(WT_ORDER).unwrap().stream());
        h.receive(bidi, b"reply", true);
        assert_eq!(
            h.wt.edges(bidi),
            [WtStreamReady::Readable, WtStreamReady::Finished]
        );
        // A FIN can ride a Readable edge whose bytes the handler already read.
        let read = client_uni(5);
        h.receive(read, &wt_uni(0, b"x"), false);
        h.conn.get(read).peer_finished = true;
        h.ready_edge(read, StreamReady::Readable);
        assert_eq!(
            h.wt.edges(read),
            [
                WtStreamReady::Opened,
                WtStreamReady::Readable,
                WtStreamReady::Finished
            ]
        );
    });
}

#[test]
fn streams_of_a_session_whose_request_is_overtaken_wait_for_it() {
    // A client's streams arrive in any order: the transport reports a peer stream when a frame
    // first names it, not when a higher stream opens it implicitly.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let session = client_bidi(0);
    let bidi = client_bidi(2);
    h.receive(bidi, &wt_bidi(0, b"early"), false);
    let uni = client_uni(4);
    h.receive(uni, &wt_uni(0, b"early"), false);
    // A request on a stream between them comes first too.
    let request = client_bidi(1);
    h.receive(request, &headers_frame(GET), true);
    assert!(delivered(&h, request));
    assert_eq!(h.conn.get(bidi).stop_sending, None);
    assert_eq!(h.conn.get(uni).stop_sending, None);
    assert!(h.wt.events().is_empty());

    accepted_session(&mut h, session);
    assert_eq!(
        h.wt.edges(bidi),
        [WtStreamReady::Opened, WtStreamReady::Readable]
    );
    assert_eq!(
        h.wt.edges(uni),
        [WtStreamReady::Opened, WtStreamReady::Readable]
    );
    // A WebTransport stream that arrives after a higher one is still a WebTransport stream.
    let (higher, lower) = (client_bidi(4), client_bidi(3));
    h.receive(higher, &wt_bidi(0, b"x"), false);
    h.receive(lower, &wt_bidi(0, b"y"), false);
    assert_eq!(
        h.wt.edges(lower),
        [WtStreamReady::Opened, WtStreamReady::Readable]
    );
    assert_eq!(h.wt.received(lower), b"y");
    assert!(!exchange_made(&h, lower));
    assert_eq!(h.closed(), None);
}

#[test]
fn a_stream_that_ends_before_its_first_bytes_tell_what_it_is_is_let_go() {
    let gone = H3ErrorCode::WT_SESSION_GONE.as_u64();
    let cancelled = H3ErrorCode::REQUEST_CANCELLED.as_u64();
    let edges = [
        StreamReady::Reset {
            code: app(cancelled),
            final_size: 1,
        },
        StreamReady::Stopped {
            code: app(cancelled),
        },
        StreamReady::Closed,
    ];
    for (case, edge) in edges.into_iter().enumerate() {
        let mut h = wt_harness(WtLimits::default());
        peer_settings(&mut h, DRAFT02);
        let id = client_bidi(0);
        // The first byte of a two-byte frame type or signal.
        h.receive(id, &[0x40], false);
        h.ready_edge(id, edge);
        // The server ends its side of a stream the peer reset or stopped.
        let reset = (edge != StreamReady::Closed).then_some(cancelled);
        assert_eq!(h.conn.get(id).reset, reset, "case {case}");
        // The stream is no session that may still open: a stream naming it is turned away.
        let uni = client_uni(4);
        h.receive(uni, &wt_uni(0, b""), false);
        assert_eq!(h.conn.get(uni).stop_sending, Some(gone), "case {case}");
        assert!(!exchange_made(&h, id), "case {case}");
    }
}

/// The peer's limits when the handler opens a bidirectional stream: 10 bytes and one
/// bidirectional stream.
const PEER_BIDI_CREDIT: &[(SettingId, u64)] = &[
    (SettingId::WT_INITIAL_MAX_DATA, 10),
    (SettingId::WT_INITIAL_MAX_STREAMS_BIDI, 1),
];

#[test]
fn data_the_peer_sends_on_a_stream_the_handler_opened_counts_against_the_grant() {
    let flow_control_error = Some(H3ErrorCode::WT_FLOW_CONTROL_ERROR.as_u64());
    // The handler reads 6 of the 8 bytes granted, so the limit moves to 6 + 8.
    let mut h = wt_session(GRANTED, PEER_BIDI_CREDIT);
    let head = h.conn.get(client_bidi(0)).sent.len();
    let bidi = h.wt_run(|session| session.open_bidi(WT_ORDER).unwrap().stream());
    h.receive(bidi, b"012345", false);
    assert_eq!(
        session_sent(&mut h, head),
        data_frame(&capsule(0x190b_4d3d, &varint(14)))
    );
    assert_eq!(h.conn.get(client_bidi(0)).reset, None);

    // More than granted, unread, resets the session.
    let mut h = wt_session(GRANTED, PEER_BIDI_CREDIT);
    h.wt.0.borrow_mut().unread = true;
    let bidi = h.wt_run(|session| session.open_bidi(WT_ORDER).unwrap().stream());
    h.receive(bidi, b"012345678", false);
    assert_eq!(h.conn.get(client_bidi(0)).reset, flow_control_error);
}

#[test]
fn a_reset_counts_its_final_size_against_the_grant_before_it_releases_it() {
    let flow_control_error = Some(H3ErrorCode::WT_FLOW_CONTROL_ERROR.as_u64());
    let header = wt_uni(0, b"");
    let reset = |size: u64| StreamReady::Reset {
        code: app(H3ErrorCode::webtransport(0).as_u64()),
        final_size: header.len() as u64 + size,
    };
    // Within the grant, the reset stream's data is released, which raises the limit to 6 + 8.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    let head = h.conn.get(client_bidi(0)).sent.len();
    h.receive(client_uni(4), &header, false);
    h.ready_edge(client_uni(4), reset(6));
    assert_eq!(
        session_sent(&mut h, head),
        data_frame(&capsule(0x190b_4d3d, &varint(14)))
    );
    assert_eq!(h.conn.get(client_bidi(0)).reset, None);

    // Over the grant, the session is reset, and no limit is raised for it.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    let head = h.conn.get(client_bidi(0)).sent.len();
    h.receive(client_uni(4), &header, false);
    h.ready_edge(client_uni(4), reset(9));
    assert_eq!(h.conn.get(client_bidi(0)).reset, flow_control_error);
    assert_eq!(session_sent(&mut h, head), b"");
}

#[test]
fn data_counts_against_the_grant_before_a_handler_can_consume_it() {
    let flow_control_error = Some(H3ErrorCode::WT_FLOW_CONTROL_ERROR.as_u64());
    // A handler that reads a new stream at its Opened edge.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    h.wt.0.borrow_mut().eager = true;
    h.receive(client_uni(4), &wt_uni(0, b"012345678"), false);
    assert_eq!(h.conn.get(client_bidi(0)).reset, flow_control_error);

    // A handler that reads a stream in another callback, before the stream's Readable edge.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    let uni = client_uni(4);
    h.receive(uni, &wt_uni(0, b""), false);
    h.conn.receive(uni, b"012345678");
    let read = h.wt_run(move |session| {
        let mut stream = session.stream(WtStreamId(uni)).unwrap();
        let n = stream.readable().chain_length();
        stream.consume(n).unwrap();
        n
    });
    assert_eq!(read, 9);
    assert_eq!(h.conn.get(client_bidi(0)).reset, flow_control_error);
}

#[test]
fn a_reset_or_stop_that_comes_while_a_stream_waits_for_its_session_reaches_the_handler() {
    let code = app(H3ErrorCode::webtransport(3).as_u64());
    let header = wt_bidi(0, b"");
    let wait = |h: &mut Harness, size: u64| {
        let session = client_bidi(0);
        h.receive(session, b"", false);
        let bidi = client_bidi(1);
        h.receive(bidi, &header, false);
        h.ready_edge(
            bidi,
            StreamReady::Reset {
                code,
                final_size: header.len() as u64 + size,
            },
        );
        h.ready_edge(bidi, StreamReady::Stopped { code });
        h.receive(session, &wt_connect("webtransport"), false);
        bidi
    };
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let bidi = wait(&mut h, 5);
    assert_eq!(
        h.wt.edges(bidi),
        [
            WtStreamReady::Opened,
            WtStreamReady::Reset {
                code: Some(3),
                final_size: 5
            },
            WtStreamReady::Stopped { code: Some(3) }
        ]
    );

    // The reset's final size counts against the grant once the session opens.
    let granted = WtLimits {
        max_streams_bidi: 1,
        ..GRANTED
    };
    let mut h = wt_harness(granted);
    peer_settings(&mut h, &draft02_with(PEER_CREDIT));
    wait(&mut h, 9);
    assert_eq!(
        h.conn.get(client_bidi(0)).reset,
        Some(H3ErrorCode::WT_FLOW_CONTROL_ERROR.as_u64())
    );
}

#[test]
fn a_handler_at_the_connections_stream_limit_is_woken_when_the_limit_rises() {
    let mut h = wt_session(WtLimits::default(), &[]);
    h.conn.uni_limit = h.conn.next_uni;
    let refused = h.wt_run(|session| session.open_uni(WT_ORDER).err());
    assert_eq!(refused, Some(OpenError::StreamLimit));
    let wakes = h.wakes();
    h.conn.uni_limit += 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Uni });
    assert_eq!(h.wakes(), wakes + 1);
    let opened = h.wt_run(|session| session.open_uni(WT_ORDER).is_ok());
    assert!(opened);
}

/// Returns the directions of the stream-limit raises the handler of session 0 heard, in order.
fn streams_available(h: &Harness) -> Vec<Dir> {
    h.wt.events()
        .into_iter()
        .filter_map(|event| match event {
            WtEv::StreamsAvailable { session: 0, dir } => Some(dir),
            _ => None,
        })
        .collect()
}

#[test]
fn a_handler_hears_each_raise_of_the_connections_stream_limits() {
    // A handler that met the unidirectional limit hears a raise of the bidirectional one too,
    // with its direction, and then the raise it waits for.
    let mut h = wt_session(WtLimits::default(), &[]);
    h.conn.uni_limit = h.conn.next_uni;
    let refused = h.wt_run(|session| session.open_uni(WT_ORDER).err());
    assert_eq!(refused, Some(OpenError::StreamLimit));
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Bi });
    h.conn.uni_limit += 1;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Uni });
    assert_eq!(streams_available(&h), [Dir::Bi, Dir::Uni]);
}

#[test]
fn a_handler_hears_each_raise_of_its_sessions_stream_limits() {
    let mut h = wt_session(LOCAL_CREDIT, PEER_CREDIT);
    let session = client_bidi(0);
    // WT_MAX_STREAMS raises the unidirectional limit from one to two; WT_MAX_DATA raises no stream
    // limit; then WT_MAX_STREAMS raises the bidirectional limit from none to one.
    for (kind, limit) in [(0x190b_4d40, 2), (0x190b_4d3d, 1 << 10), (0x190b_4d3f, 1)] {
        h.receive(session, &data_frame(&capsule(kind, &varint(limit))), false);
    }
    assert_eq!(streams_available(&h), [Dir::Uni, Dir::Bi]);
}

#[test]
fn a_handler_reads_the_connections_smoothed_rtt() {
    let mut h = wt_session(WtLimits::default(), &[]);
    assert_eq!(
        h.wt_run(|session| session.smoothed_rtt()),
        Duration::from_millis(30)
    );
    h.conn.smoothed_rtt = Duration::from_millis(7);
    assert_eq!(
        h.wt_run(|session| session.smoothed_rtt()),
        Duration::from_millis(7)
    );
}

#[test]
fn the_bytes_a_handlers_stream_pins_do_not_count_the_stream_header() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    let buffered = move |h: &mut Harness| {
        h.wt_run(move |session| session.stream(WtStreamId(id)).unwrap().buffered())
    };
    // Before the header is staged, the stream pins nothing.
    assert_eq!(buffered(&mut h), 0);
    h.wt.send(id, b"data", false);
    assert!(h.pull(id, 1 << 16).0.is_ready());
    let header = wt_uni(0, b"").len() as u64;
    // The header is pinned until the peer acknowledges it, but it is not the handler's.
    assert_eq!(buffered(&mut h), 4);
    h.conn.get(id).acked = header;
    assert_eq!(buffered(&mut h), 4);
    h.conn.get(id).acked = header + 4;
    assert_eq!(buffered(&mut h), 0);

    // A handler's header and shared payload follow the stream's header as entries of their own,
    // so the peer's acknowledgement of the stream's header releases it.
    h.wt.0.borrow_mut().push = WtPush::Fitting;
    let parts = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    let pinned = move |h: &mut Harness| {
        h.wt_run(move |session| session.stream(WtStreamId(parts)).unwrap().buffered())
    };
    h.wt.send(parts, b"data", false);
    assert!(h.pull(parts, 1 << 16).0.is_ready());
    assert_eq!(pinned(&mut h), 4);
    h.conn.get(parts).acked = header;
    assert_eq!(pinned(&mut h), 4);
    h.conn.get(parts).acked = header + 1;
    assert_eq!(pinned(&mut h), 3);
}

#[test]
fn a_handlers_pull_reads_the_time_of_the_pull() {
    let mut h = wt_session(WtLimits::default(), &[]);
    h.wt.0.borrow_mut().pull_times = Some(Vec::new());
    let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    h.wt.send(id, b"data", false);
    let (poll, sink) = h.pull(id, 1 << 16);
    assert!(poll.is_ready());
    assert_eq!(h.wt.0.borrow().pull_times, Some(vec![sink.now]));
}

// A handler can tell whether the WebTransport header of a stream it opened is staged: Roxygen
// stages it ahead of the first bytes the handler pushes. A stream the peer opened has no header
// to send.
#[test]
fn a_handler_tells_whether_a_streams_header_is_staged() {
    let mut h = wt_session(WtLimits::default(), &[]);
    h.wt.0.borrow_mut().header_staged = Some(Vec::new());
    let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
    let staged = |h: &mut Harness, id: StreamId| {
        h.wt_run(move |session| {
            session
                .stream(WtStreamId(id))
                .map(|stream| stream.header_staged())
        })
    };
    assert_eq!(staged(&mut h, id), Some(false));
    // A pull with nothing to send leaves the header unstaged.
    assert!(h.pull(id, 1 << 16).0.is_pending());
    h.wt.send(id, b"data", false);
    assert!(h.pull(id, 1 << 16).0.is_ready());
    assert_eq!(staged(&mut h, id), Some(true));
    h.wt.send(id, b"more", false);
    assert!(h.pull(id, 1 << 16).0.is_ready());
    assert_eq!(
        h.wt.0.borrow().header_staged,
        Some(vec![false, false, true])
    );
    let peer = client_uni(4);
    h.receive(peer, &wt_uni(0, b""), false);
    assert_eq!(staged(&mut h, peer), Some(true));
}

#[test]
fn capsules_wait_until_the_whole_2xx_head_is_staged() {
    let mut h = wt_harness(WtLimits {
        max_data: 1 << 16,
        ..WtLimits::default()
    });
    peer_settings(
        &mut h,
        &draft02_with(&[(SettingId::WT_INITIAL_MAX_DATA, 5000)]),
    );
    let id = client_bidi(0);
    h.receive(id, &[], false);
    h.conn.get(id).send_window = 1;
    let head = wt_connect("webtransport");
    let data = data_frame(&capsule(0x190b_4d3d, &varint(9000)));
    h.receive(id, &[head.clone(), data.clone()].concat(), false);
    let initial = WtLimits {
        max_data: 5000,
        ..WtLimits::default()
    };
    // The stream took one byte of the 200 response's HEADERS frame, and the capsule waits.
    assert_eq!(h.conn.get(id).sent.len(), 1);
    assert_eq!(h.session.core.webtransport(id), Some(Some(initial)));
    assert_eq!(h.conn.get(id).consumed, head.len() as u64);

    h.conn.get(id).send_window = usize::MAX;
    h.ready_edge(id, StreamReady::Writable);
    assert_eq!(response_head(&mut h, id), draft02_accepted());
    let raised = WtLimits {
        max_data: 9000,
        ..initial
    };
    assert_eq!(h.session.core.webtransport(id), Some(Some(raised)));
    assert_eq!(h.conn.get(id).consumed, (head.len() + data.len()) as u64);
}

#[test]
fn a_stream_reset_and_closed_while_it_waits_for_its_session_reaches_the_handler_whole() {
    // A unidirectional stream's Closed edge follows its reset, while it still waits.
    let mut h = wt_harness(GRANTED);
    peer_settings(&mut h, &draft02_with(PEER_CREDIT));
    let session = client_bidi(0);
    h.receive(session, b"", false);
    let uni = client_uni(4);
    let header = wt_uni(0, b"");
    h.receive(uni, &header, false);
    h.ready_edge(
        uni,
        StreamReady::Reset {
            code: app(H3ErrorCode::webtransport(3).as_u64()),
            final_size: header.len() as u64 + 6,
        },
    );
    h.ready_edge(uni, StreamReady::Closed);
    h.receive(session, &wt_connect("webtransport"), false);
    assert_eq!(
        h.wt.edges(uni),
        [
            WtStreamReady::Opened,
            WtStreamReady::Reset {
                code: Some(3),
                final_size: 6
            },
            WtStreamReady::Closed
        ]
    );
    // Its 6 bytes are released, which raises the data limit to 6 + 8.
    assert_eq!(
        h.response(session),
        [
            Part::Headers(draft02_accepted()),
            Part::Data(capsule(0x190b_4d3d, &varint(14)))
        ]
    );
    let gone = h.wt_run(move |session| session.stream(WtStreamId(uni)).is_none());
    assert!(gone);

    // A stream that closed while it waited for a session that does not open is forgotten.
    let mut h = wt_harness(WtLimits::default());
    h.wt.0.borrow_mut().refusal = Some(WtRefusal::NOT_FOUND);
    peer_settings(&mut h, DRAFT02);
    h.receive(session, b"", false);
    h.receive(uni, &header, false);
    h.ready_edge(uni, StreamReady::Closed);
    h.receive(session, &wt_connect("webtransport"), false);
    assert_eq!(h.conn.get(uni).stop_sending, None);
    assert!(h.wt.events().is_empty());
}

/// The WT_STREAM signal as an HTTP/3 frame type, with an empty payload.
const WT_SIGNAL_FRAME: &[u8] = b"\x40\x41\x00";

#[test]
fn the_wt_stream_signal_anywhere_but_at_the_start_of_a_bidirectional_stream_closes_the_connection()
{
    let unexpected = Some(H3ErrorCode::FRAME_UNEXPECTED.as_u64());
    // After a request's head.
    let mut h = wt_session(WtLimits::default(), &[]);
    h.receive(
        client_bidi(1),
        &[headers_frame(GET), WT_SIGNAL_FRAME.to_vec()].concat(),
        false,
    );
    assert_eq!(h.closed(), unexpected);
    // After a session's head, on its CONNECT stream.
    let mut h = wt_session(WtLimits::default(), &[]);
    h.receive(client_bidi(0), WT_SIGNAL_FRAME, false);
    assert_eq!(h.closed(), unexpected);
    // After SETTINGS, on the control stream.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    h.receive(client_uni(0), WT_SIGNAL_FRAME, false);
    assert_eq!(h.closed(), unexpected);
}

#[test]
fn the_wt_stream_signal_is_an_unknown_frame_where_webtransport_was_not_negotiated() {
    // A server that does not serve WebTransport, and one whose peer did not enable it.
    for serves in [false, true] {
        let mut h = if serves {
            wt_harness(WtLimits::default())
        } else {
            let mut h = Harness::new();
            h.event(ConnEvent::Connected);
            h
        };
        peer_settings(&mut h, &[]);
        h.receive(client_uni(0), WT_SIGNAL_FRAME, false);
        let id = client_bidi(0);
        h.receive(
            id,
            &[headers_frame(GET), WT_SIGNAL_FRAME.to_vec()].concat(),
            true,
        );
        assert_eq!(h.closed(), None, "serves {serves}");
        assert!(delivered(&h, id), "serves {serves}");
    }
}

#[test]
fn a_session_draining_for_a_server_quiesce_can_still_open_streams_and_the_transport_shuts_down_after_it()
 {
    let mut h = wt_session(WtLimits::default(), &[]);
    let session = client_bidi(0);
    h.session.core.on_quiesce(&mut h.conn);
    assert_eq!(drains(&h), 1);
    // Draft-17 section 4.7: a draining session may still open streams, which a shut-down
    // transport cannot.
    assert!(
        !h.conn.shutdown,
        "the transport stays open while a session is open"
    );
    let opened = h.wt_run(|session| session.open_uni(WT_ORDER).is_ok());
    assert!(opened);
    // GOAWAY still bars new requests.
    let late = client_bidi(1);
    h.receive(late, &headers_frame(GET), true);
    assert_eq!(
        h.conn.get(late).reset,
        Some(H3ErrorCode::REQUEST_REJECTED.as_u64())
    );

    // The transport shuts down once the session ends, and the connection closes after the
    // session's stream, once the GOAWAY has had its time.
    h.receive(session, b"", true);
    assert!(h.conn.shutdown);
    h.ready_edge(session, StreamReady::Closed);
    assert_eq!(h.closed(), None);
    h.conn.now = h
        .session
        .deadline()
        .expect("the close waits for the GOAWAY");
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));
}

#[test]
fn webtransport_stream_headers_mean_nothing_where_the_peer_did_not_enable_webtransport() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, &[]);
    // RFC 9114 section 7.2.8: a request may start with a frame of an unknown type, as the
    // WT_STREAM signal's type is here.
    let request = client_bidi(0);
    h.receive(
        request,
        &[WT_SIGNAL_FRAME.to_vec(), headers_frame(GET)].concat(),
        true,
    );
    assert!(delivered(&h, request));
    assert_eq!(h.conn.get(request).reset, None);
    // RFC 9114 section 6.2.3: a stream of the WebTransport type is of an unknown type here. It is
    // stopped as a server without WebTransport stops it, and is never a connection error,
    // whatever session it names.
    for (index, session) in [(4, 0), (5, 1), (6, 3)] {
        let id = client_uni(index);
        h.receive(id, &wt_uni(session, b"x"), false);
        assert_eq!(
            h.conn.get(id).stop_sending,
            Some(H3ErrorCode::STREAM_CREATION_ERROR.as_u64()),
            "session {session}"
        );
    }
    assert_eq!(h.closed(), None);
    assert!(h.wt.requests().is_empty() && h.wt.events().is_empty());
}

#[test]
fn streams_taken_for_webtransport_before_the_peer_settings_wait_for_them() {
    // The streams and their session's request all come before the SETTINGS that enable
    // WebTransport.
    let mut h = wt_harness(WtLimits::default());
    let (session, bidi, uni) = (client_bidi(0), client_bidi(1), client_uni(4));
    h.receive(uni, &wt_uni(0, b"early"), false);
    h.receive(bidi, &wt_bidi(0, b"early"), false);
    h.receive(session, &wt_connect("webtransport"), false);
    assert!(h.wt.events().is_empty());
    peer_settings(&mut h, DRAFT02);
    for id in [uni, bidi] {
        assert_eq!(
            h.wt.edges(id),
            [WtStreamReady::Opened, WtStreamReady::Readable],
            "{id:?}"
        );
        assert_eq!(h.wt.received(id), b"early", "{id:?}");
    }

    // A session ID no client could open closes the connection once the SETTINGS show that
    // WebTransport is on, not before.
    let mut h = wt_harness(WtLimits::default());
    h.receive(client_uni(4), &wt_uni(1, b""), false);
    h.receive(client_bidi(1), &wt_bidi(3, b""), false);
    assert_eq!(h.closed(), None);
    peer_settings(&mut h, DRAFT02);
    assert_eq!(h.closed(), Some(H3ErrorCode::ID_ERROR.as_u64()));
}

#[test]
fn streams_taken_for_webtransport_before_the_peer_settings_are_let_go_if_they_do_not_enable_it() {
    let mut h = wt_harness(WtLimits::default());
    let (uni, stray) = (client_uni(4), client_uni(5));
    let (bidi, split) = (client_bidi(1), client_bidi(2));
    h.receive(uni, &wt_uni(0, b"x"), false);
    h.receive(stray, &wt_uni(1, b"x"), false);
    h.receive(bidi, &wt_bidi(0, b"x"), false);
    // The first byte of a two-byte frame type or signal.
    h.receive(split, &WT_SIGNAL_FRAME[..1], false);
    peer_settings(&mut h, &[]);
    // As a server without WebTransport would: a unidirectional stream of an unknown type is
    // stopped, and a request whose first frame has the WT_STREAM signal's type is rejected as
    // unprocessed, for the client to retry.
    let creation = Some(H3ErrorCode::STREAM_CREATION_ERROR.as_u64());
    assert_eq!(h.conn.get(uni).stop_sending, creation);
    assert_eq!(h.conn.get(stray).stop_sending, creation);
    let rejected = Some(H3ErrorCode::REQUEST_REJECTED.as_u64());
    assert_eq!(h.conn.get(bidi).reset, rejected);
    assert_eq!(h.conn.get(bidi).stop_sending, rejected);
    assert_eq!(h.closed(), None);
    // A stream whose first bytes had not all arrived is a request.
    h.receive(
        split,
        &[WT_SIGNAL_FRAME[1..].to_vec(), headers_frame(GET)].concat(),
        true,
    );
    assert!(delivered(&h, split));
    assert!(h.wt.requests().is_empty() && h.wt.events().is_empty());
}

#[test]
fn a_stream_that_finished_while_it_waited_for_its_session_reaches_the_handler_finished_once_reaped()
{
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let session = client_bidi(0);
    h.receive(session, b"", false);
    let header = wt_uni(0, b"");
    // A stream whose FIN comes after its header is read, and one whose FIN comes before the rest
    // of its header.
    let (late, early) = (client_uni(4), client_uni(5));
    h.receive(late, &header, true);
    h.receive(early, &header[..1], false);
    h.conn.receive(early, &header[1..]);
    h.conn.get(early).peer_finished = true;
    h.ready_edge(early, StreamReady::Finished);
    // Each is read to its FIN, so it closes, and the transport reaps it after its Closed edge.
    for id in [late, early] {
        assert!(h.conn.get(id).readable.is_empty());
        h.ready_edge(id, StreamReady::Closed);
        h.conn.streams.remove(&id);
    }
    accepted_session(&mut h, session);
    for id in [late, early] {
        assert_eq!(
            h.wt.edges(id),
            [
                WtStreamReady::Opened,
                WtStreamReady::Finished,
                WtStreamReady::Closed
            ],
            "{id:?}"
        );
        assert_eq!(
            h.wt.0.borrow().peer_finished.get(&id),
            Some(&true),
            "{id:?}"
        );
    }
}

#[test]
fn a_handler_gets_wakers_only_for_the_streams_of_its_session() {
    let (mut h, uni, bidi, ours) = session_with_streams();
    let session = client_bidi(0);
    let found = h.wt_run(move |view| {
        [uni, bidi, ours, session, client_uni(0), server_uni(9)]
            .map(|id| view.stream_waker(WtStreamId(id)).is_some())
    });
    assert_eq!(found, [true, true, true, false, false, false]);
    // A stream's waker puts the stream back on the pull-ready list.
    h.conn.take_stream_wakes();
    h.wt_run(move |view| view.stream_waker(WtStreamId(ours)).unwrap().wake());
    assert_eq!(h.conn.take_stream_wakes(), [ours]);
}

#[test]
fn a_session_accepted_after_the_connections_first_poll_gets_a_poll_of_its_own() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    // The driver polls a new connection once, before any request arrives.
    h.poll_session();
    let wakes = h.wakes();
    accepted_session(&mut h, client_bidi(0));
    assert_eq!(
        h.wakes(),
        wakes + 1,
        "the new handler's first poll_session is scheduled"
    );
    h.poll_session();
    assert_eq!(h.wt.0.borrow().polls.get(&0), Some(&1));

    // A refused request has no handler to poll.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    h.poll_session();
    h.wt.0.borrow_mut().refusal = Some(WtRefusal::NOT_FOUND);
    let wakes = h.wakes();
    h.receive(client_bidi(0), &wt_connect("webtransport"), false);
    assert!(asked(&h, client_bidi(0)));
    assert_eq!(h.wakes(), wakes);
}

#[test]
fn a_handler_holds_a_session_waker_that_schedules_its_poll() {
    let mut h = wt_session(WtLimits::default(), &[]);
    let waker = h.wt_run(|session| session.session_waker());
    let wakes = h.wakes();
    waker.wake_by_ref();
    assert_eq!(h.wakes(), wakes + 1);
    // From another thread too.
    std::thread::spawn(move || waker.wake()).join().unwrap();
    assert_eq!(h.wakes(), wakes + 2);
}

/// Builds a harness with an accepted session whose peer grants streams but no data.
fn session_without_data_credit() -> Harness {
    wt_session(
        LOCAL_CREDIT,
        &[(SettingId::WT_INITIAL_MAX_STREAMS_UNI, 100)],
    )
}

#[test]
fn a_stream_that_only_finishes_is_not_held_back_by_session_credit() {
    let mut h = session_without_data_credit();
    let session = client_bidi(0);
    for _ in 0..10 {
        let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
        h.wt.send(id, b"", true);
        let (poll, sink) = h.pull(id, 1 << 16);
        assert!(poll.is_ready() && sink.finished);
        assert_eq!(h.session.core.credit_blocked(session), Some(0));
        h.ready_edge(id, StreamReady::Closed);
        h.conn.streams.remove(&id);
    }
}

#[test]
fn a_stream_held_back_by_session_credit_leaves_the_list_when_it_ends() {
    let mut h = session_without_data_credit();
    let session = client_bidi(0);
    for _ in 0..10 {
        let id = h.wt_run(|session| session.open_uni(WT_ORDER).unwrap().stream());
        h.wt.send(id, b"x", false);
        let (poll, sink) = h.pull(id, 1 << 16);
        assert!(poll.is_pending() && sink.pushed.is_empty());
        assert_eq!(h.session.core.credit_blocked(session), Some(1));
        h.wt_run(move |session| {
            session.stream(WtStreamId(id)).unwrap().reset(1).unwrap();
        });
        h.ready_edge(id, StreamReady::Closed);
        h.conn.streams.remove(&id);
        assert_eq!(h.session.core.credit_blocked(session), Some(0));
    }
}

#[test]
fn a_session_request_still_on_its_way_at_a_server_quiesce_is_refused_unprocessed() {
    let rejected = Some(H3ErrorCode::REQUEST_REJECTED.as_u64());
    // Held for the client's SETTINGS, with no session open, so that the transport shuts down at
    // the quiesce.
    let mut h = wt_harness(WtLimits::default());
    let id = client_bidi(0);
    h.receive(id, &wt_connect("webtransport"), false);
    h.session.core.on_quiesce(&mut h.conn);
    peer_settings(&mut h, DRAFT02);
    assert!(!asked(&h, id));
    assert_eq!(h.wt.0.borrow().refused, [(0, WtRefusalReason::GoingAway)]);
    assert_eq!(h.conn.get(id).reset, rejected);
    assert_eq!(h.session.core.webtransport(id), None);
    // Nothing is left, so the connection closes once the GOAWAY has had its time.
    h.conn.now = h
        .session
        .deadline()
        .expect("the close waits for the GOAWAY");
    h.poll_session();
    assert_eq!(h.closed(), Some(H3ErrorCode::NO_ERROR.as_u64()));

    // Below the GOAWAY's ID, with its head incomplete at the quiesce.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let connect = wt_connect("webtransport");
    let (head, rest) = connect.split_at(connect.len() - 1);
    h.receive(id, head, false);
    h.session.core.on_quiesce(&mut h.conn);
    h.receive(id, rest, false);
    assert!(!asked(&h, id));
    assert_eq!(h.wt.0.borrow().refused, [(0, WtRefusalReason::GoingAway)]);
    assert_eq!(h.conn.get(id).reset, rejected);

    // Beside a session open at the quiesce, which keeps the transport up: it alone drains.
    let mut h = wt_session(LOCAL_CREDIT, PEER_CREDIT);
    let late = client_bidi(1);
    h.receive(late, head, false);
    h.session.core.on_quiesce(&mut h.conn);
    h.receive(late, rest, false);
    assert!(!asked(&h, late));
    assert_eq!(h.conn.get(late).reset, rejected);
    assert_eq!(drains(&h), 1);
    assert!(h.session.core.webtransport(client_bidi(0)).is_some());
}

#[test]
fn webtransport_protocol_offers_may_carry_any_parameter_rfc9651_allows() {
    // Draft-17 section 3.3: the field is a Structured Field of RFC 9651, whose Dates and Display
    // Strings may appear as parameters, which are ignored.
    let mut h = wt_protocols_harness(&["moqt-17"]);
    let id = client_bidi(0);
    let offer = [(
        "wt-available-protocols",
        r#""moqt-16";since=@1700000000, "moqt-17";name=%"caf%c3%a9 %22x%22";at=@-1"#,
    )];
    h.receive(id, &wt_connect_with("webtransport", &offer), false);
    let request = &h.wt.requests()[0];
    assert_eq!(request.offered, ["moqt-16", "moqt-17"]);
    assert_eq!(request.protocol.as_deref(), Some("moqt-17"));

    // A malformed Date or Display String still makes the whole field ignored.
    for bad in [
        r#""moqt-17";d=@1.5"#,
        r#""moqt-17";d=@"#,
        r#""moqt-17";d=%"caf%C3%A9""#,
        r#""moqt-17";d=%"%ff""#,
        r#""moqt-17";d=%"%c3""#,
        r#""moqt-17";d=%"%"#,
        r#""moqt-17";d=%"open"#,
        r#""moqt-17";d=%x"#,
    ] {
        let mut h = wt_protocols_harness(&["moqt-17"]);
        h.receive(
            id,
            &wt_connect_with("webtransport", &[("wt-available-protocols", bad)]),
            false,
        );
        let request = &h.wt.requests()[0];
        assert!(request.offered.is_empty(), "{bad}");
        assert_eq!(request.protocol, None, "{bad}");
    }
}

#[test]
fn a_refused_session_request_is_stopped_only_once_its_response_is_staged() {
    // Roxygen's 501 for a draft it does not serve, and an application's 400.
    for (protocol, refuses, status) in [
        ("webtransport-h3", false, "501"),
        ("webtransport", true, "400"),
    ] {
        let mut h = wt_harness(WtLimits::default());
        h.wt.0.borrow_mut().require_protocol = refuses;
        peer_settings(&mut h, DRAFT02);
        let id = client_bidi(0);
        h.receive(id, &[], false);
        h.conn.get(id).send_window = 1;
        h.receive(id, &wt_connect(protocol), false);
        assert_eq!(h.conn.get(id).sent.len(), 1, "{status}");
        // RFC 9114 section 4.1: the request is stopped once the response is complete, so that the
        // RESET_STREAM the client answers with cannot cut it short.
        let mut writable = 0;
        while !h.conn.get(id).finished {
            assert_eq!(h.conn.get(id).stop_sending, None, "{status}");
            h.ready_edge(id, StreamReady::Writable);
            writable += 1;
            assert!(writable < 100, "{status}: the response never finished");
        }
        assert_eq!(
            h.conn.get(id).stop_sending,
            Some(H3ErrorCode::NO_ERROR.as_u64()),
            "{status}"
        );
        assert_eq!(
            response_head(&mut h, id),
            [(":status".to_owned(), status.to_owned())]
        );
        assert_eq!(h.conn.get(id).reset, None, "{status}");
    }
}

#[test]
fn a_peer_reset_after_the_servers_side_of_a_session_stream_is_complete_leaves_it_alone() {
    let no_error = app(H3ErrorCode::NO_ERROR.as_u64());
    // The RESET_STREAM a client answers a refusal's STOP_SENDING with, while the 501 or 400 is
    // still in flight.
    for (protocol, refuses, status) in [
        ("webtransport-h3", false, "501"),
        ("webtransport", true, "400"),
    ] {
        let mut h = wt_harness(WtLimits::default());
        h.wt.0.borrow_mut().require_protocol = refuses;
        peer_settings(&mut h, DRAFT02);
        let id = client_bidi(0);
        let connect = wt_connect(protocol);
        h.receive(id, &connect, false);
        assert_eq!(
            h.conn.get(id).stop_sending,
            Some(H3ErrorCode::NO_ERROR.as_u64())
        );
        h.conn.get(id).in_flight = true;
        h.ready_edge(
            id,
            StreamReady::Reset {
                code: no_error,
                final_size: connect.len() as u64,
            },
        );
        assert_eq!(h.conn.get(id).reset, None, "{status}");
        assert_eq!(
            response_head(&mut h, id),
            [(":status".to_owned(), status.to_owned())]
        );
        h.ready_edge(id, StreamReady::Closed);
        assert_eq!(h.closed(), None);
    }

    // A peer reset that crosses the close capsule of a handler that closed its session.
    let mut h = wt_session(WtLimits::default(), &[]);
    let session = client_bidi(0);
    let head = h.conn.get(session).sent.len();
    h.wt_run(|session| session.close(7, "done"));
    assert!(h.conn.get(session).finished);
    h.conn.get(session).in_flight = true;
    h.ready_edge(
        session,
        StreamReady::Reset {
            code: no_error,
            final_size: 0,
        },
    );
    assert_eq!(h.conn.get(session).reset, None);
    assert_eq!(
        h.conn.get(session).sent[head..],
        data_frame(&capsule(0x2843, &close_value(7, b"done")))
    );
}

#[test]
fn data_a_stopped_stream_drops_counts_against_the_grant_and_is_granted_again() {
    let uni = client_uni(4);
    let header = wt_uni(0, b"").len() as u64;
    let stop = |id: StreamId| {
        move |session: &mut WtSessionRef<'_>| {
            session.stream(WtStreamId(id)).unwrap().stop_sending(7)
        }
    };
    // The handler stops a stream with 3 bytes unread. The transport drops 4 more bytes and the
    // FIN, with no edge, and the stream closes: all 7 bytes count, and the limit moves to 7 + 8.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    h.wt.0.borrow_mut().unread = true;
    let head = h.conn.get(client_bidi(0)).sent.len();
    h.receive(uni, &wt_uni(0, b"012"), false);
    assert_eq!(h.wt_run(stop(uni)), Ok(()));
    assert_eq!(session_sent(&mut h, head), b"");
    h.conn.get(uni).final_size = Some(header + 7);
    h.ready_edge(uni, StreamReady::Closed);
    assert_eq!(
        session_sent(&mut h, head),
        data_frame(&capsule(0x190b_4d3d, &varint(15)))
    );
    assert_eq!(h.conn.get(client_bidi(0)).reset, None);
    assert_eq!(h.session.core.wt_stream_entries(), 0);

    // The 6 unread bytes a stop drops return their credit at once: the limit moves to 6 + 8.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    h.wt.0.borrow_mut().unread = true;
    let head = h.conn.get(client_bidi(0)).sent.len();
    h.receive(uni, &wt_uni(0, b"012345"), false);
    assert_eq!(session_sent(&mut h, head), b"");
    assert_eq!(h.wt_run(stop(uni)), Ok(()));
    assert_eq!(
        session_sent(&mut h, head),
        data_frame(&capsule(0x190b_4d3d, &varint(14)))
    );

    // The same on a bidirectional stream the handler opened, which has no header to discount.
    let mut h = wt_session(GRANTED, PEER_BIDI_CREDIT);
    h.wt.0.borrow_mut().unread = true;
    let head = h.conn.get(client_bidi(0)).sent.len();
    let bidi = h.wt_run(|session| session.open_bidi(WT_ORDER).unwrap().stream());
    h.receive(bidi, b"012", false);
    assert_eq!(h.wt_run(stop(bidi)), Ok(()));
    h.conn.get(bidi).final_size = Some(7);
    h.ready_edge(bidi, StreamReady::Closed);
    assert_eq!(
        session_sent(&mut h, head),
        data_frame(&capsule(0x190b_4d3d, &varint(15)))
    );
}

#[test]
fn a_stopped_stream_over_the_grant_resets_the_session() {
    let flow_control_error = Some(H3ErrorCode::WT_FLOW_CONTROL_ERROR.as_u64());
    let uni = client_uni(4);
    let header = wt_uni(0, b"");
    let stop = move |session: &mut WtSessionRef<'_>| {
        session.stream(WtStreamId(uni)).unwrap().stop_sending(7)
    };
    // Bytes that arrived before the handler's stop, whose Readable edge the stop overtook.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    h.wt.0.borrow_mut().unread = true;
    h.receive(uni, &header, false);
    h.conn.receive(uni, b"012345678");
    assert_eq!(h.wt_run(stop), Ok(()));
    assert_eq!(h.conn.get(client_bidi(0)).reset, flow_control_error);
    assert_eq!(closes(&h), [(0, Bytes::new())]);

    // A final size over the grant, which only the stream's close reveals.
    let mut h = wt_session(GRANTED, PEER_CREDIT);
    h.wt.0.borrow_mut().unread = true;
    h.receive(uni, &wt_uni(0, b"012"), false);
    assert_eq!(h.wt_run(stop), Ok(()));
    h.conn.get(uni).final_size = Some(header.len() as u64 + 9);
    h.ready_edge(uni, StreamReady::Closed);
    assert_eq!(h.conn.get(client_bidi(0)).reset, flow_control_error);
    assert_eq!(closes(&h), [(0, Bytes::new())]);
    assert_eq!(h.session.core.wt_stream_entries(), 0);
    assert_eq!(h.closed(), None);
}

// ---------------------------------------------------------------------------------------------
// HTTP/3 datagrams.

/// A shared datagram payload: a header and two segments.
fn datagram_payload() -> DatagramPayload {
    DatagramPayload {
        header: Bytes::from_static(b"head"),
        payload: [Bytes::from(vec![4; 100]), Bytes::from(vec![5; 50])],
    }
}

#[test]
fn a_datagram_the_handler_sends_carries_the_quarter_stream_id_and_its_parts_uncopied() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    // The session's stream is 400, whose Quarter Stream ID 100 takes two bytes.
    accepted_session(&mut h, client_bidi(100));
    let prefix = Bytes::from_static(&[0x05, 0x02]);
    let payload = datagram_payload();
    let order = SendOrder {
        class: 2,
        urgency: 1,
        incremental: true,
        order: 7,
    };
    let expiry = h.conn.now + Duration::from_millis(50);
    let (sent_prefix, sent_payload) = (prefix.clone(), payload.clone());
    let sent = h.wt_run(move |session| {
        session.send_datagram(order, sent_prefix, &sent_payload, Some(expiry))
    });
    assert_eq!(sent, Ok(()));
    let [datagram] = &h.conn.sent_datagrams[..] else {
        panic!("one datagram: {:?}", h.conn.sent_datagrams);
    };
    assert_eq!(datagram.parts[0], [0x40, 0x64][..]);
    let given = [
        &prefix,
        &payload.header,
        &payload.payload[0],
        &payload.payload[1],
    ];
    assert_eq!(datagram.parts.len(), 1 + given.len());
    for (part, given) in datagram.parts[1..].iter().zip(given) {
        assert_eq!(
            (part.as_ptr(), part.len()),
            (given.as_ptr(), given.len()),
            "the part is the handler's, not a copy"
        );
    }
    assert_eq!((datagram.order, datagram.expiry), (order, Some(expiry)));
}

#[test]
fn a_session_opened_before_our_settings_sends_datagrams_once_they_go_out() {
    // Our control stream, whose SETTINGS decide whether the connection carries HTTP/3
    // datagrams, has not opened when the session does, so the session sends none. Once the
    // stream opens with datagrams on, the session sends them with its Quarter Stream ID.
    let mut h = Harness::with(H3ApplicationBuilder::new().webtransport(WtLimits::default()));
    h.conn.uni_limit = 0;
    h.event(ConnEvent::Connected);
    peer_settings(&mut h, DRAFT02);
    accepted_session(&mut h, client_bidi(0));
    let sent = h
        .wt_run(|session| session.send_datagram(WT_ORDER, Bytes::new(), &datagram_payload(), None));
    assert_eq!(sent, Err(DatagramError::Unsupported));
    assert!(h.conn.sent_datagrams.is_empty());

    h.conn.uni_limit = 100;
    h.event(ConnEvent::StreamsAvailable { dir: Dir::Uni });
    let sent = h
        .wt_run(|session| session.send_datagram(WT_ORDER, Bytes::new(), &datagram_payload(), None));
    assert_eq!(sent, Ok(()));
    let [datagram] = &h.conn.sent_datagrams[..] else {
        panic!("one datagram: {:?}", h.conn.sent_datagrams);
    };
    assert_eq!(
        datagram.parts[0],
        [0x00][..],
        "the Quarter Stream ID of session 0"
    );
}

#[test]
fn the_longest_datagram_a_session_sends_leaves_room_for_its_quarter_stream_id() {
    // The Quarter Stream ID of session 400, 100, takes two bytes of the longest datagram the
    // connection sends.
    let mut h = wt_harness(WtLimits::default());
    h.conn.max_datagram_size = 1200;
    peer_settings(&mut h, DRAFT02);
    accepted_session(&mut h, client_bidi(100));
    assert_eq!(h.wt_run(|session| session.max_datagram_size()), 1198);
    h.conn.max_datagram_size = 0;
    assert_eq!(
        h.wt_run(|session| session.max_datagram_size()),
        0,
        "the peer takes no datagram"
    );
}

#[test]
fn a_session_that_sends_no_datagrams_has_no_room_for_one() {
    // Our SETTINGS have not gone out, so the connection does not carry HTTP/3 datagrams yet.
    let mut h = Harness::with(H3ApplicationBuilder::new().webtransport(WtLimits::default()));
    h.conn.uni_limit = 0;
    h.event(ConnEvent::Connected);
    peer_settings(&mut h, DRAFT02);
    accepted_session(&mut h, client_bidi(0));
    assert_eq!(h.wt_run(|session| session.max_datagram_size()), 0);
}

#[test]
fn a_session_sends_no_datagram_once_it_has_ended() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    accepted_session(&mut h, client_bidi(0));
    let sent = h.wt_run(|session| {
        session.close(7, "done");
        session.send_datagram(WT_ORDER, Bytes::new(), &datagram_payload(), None)
    });
    assert_eq!(sent, Err(DatagramError::Closed));
    assert!(h.conn.sent_datagrams.is_empty());
}

/// Returns the datagrams the handlers received, with their sessions.
fn handler_datagrams(h: &Harness) -> Vec<(u64, Bytes)> {
    h.wt.events()
        .into_iter()
        .filter_map(|event| match event {
            WtEv::Datagram { session, payload } => Some((session, payload)),
            _ => None,
        })
        .collect()
}

#[test]
fn a_datagram_reaches_its_sessions_handler_without_the_quarter_stream_id_and_uncopied() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    accepted_session(&mut h, client_bidi(100));
    let datagram = Bytes::from_static(b"\x40\x64hello");
    h.receive_datagram(datagram.clone());
    let received = handler_datagrams(&h);
    assert_eq!(received, [(400, Bytes::from_static(b"hello"))]);
    assert_eq!(
        received[0].1.as_ptr(),
        datagram[2..].as_ptr(),
        "the payload is the received datagram's, not a copy"
    );
}

#[test]
fn a_datagram_without_a_valid_quarter_stream_id_is_a_datagram_error() {
    // RFC 9297 section 2.1: too short for the ID, or an ID over 2^60 - 1, is H3_DATAGRAM_ERROR
    // (0x33). The ID 2^60 - 1 itself is valid, but beyond the streams the connection lets the
    // client open, which is H3_ID_ERROR (0x108).
    let datagram_error = Some(0x33);
    for (datagram, closed) in [
        (&b""[..], datagram_error),
        (b"\x40", datagram_error),
        (b"\xd0\x00\x00\x00\x00\x00\x00\x00data", datagram_error),
        (b"\xcf\xff\xff\xff\xff\xff\xff\xffdata", Some(0x108)),
    ] {
        let mut h = wt_harness(WtLimits::default());
        peer_settings(&mut h, DRAFT02);
        accepted_session(&mut h, client_bidi(0));
        h.receive_datagram(Bytes::copy_from_slice(datagram));
        assert_eq!(h.closed(), closed, "{datagram:x?}");
        assert_eq!(handler_datagrams(&h), []);
    }
}

#[test]
fn a_datagram_beyond_the_client_bidirectional_stream_limit_is_an_id_error() {
    // RFC 9297 section 2.1: a Quarter Stream ID above the largest the connection permits is
    // H3_ID_ERROR (0x108). With four client bidirectional streams permitted, stream 12 (ID 3)
    // may still open, and stream 16 (ID 4) may not.
    for (quarter, closed) in [(3, None), (4, Some(0x108))] {
        let mut h = wt_harness(WtLimits::default());
        h.conn.granted_bidi = 4;
        peer_settings(&mut h, DRAFT02);
        accepted_session(&mut h, client_bidi(0));
        h.receive_datagram(Bytes::from(vec![quarter, b'x']));
        assert_eq!(h.closed(), closed, "Quarter Stream ID {quarter}");
        assert_eq!(handler_datagrams(&h), []);
    }
}

#[test]
fn a_datagram_for_a_plain_request_aborts_it_until_its_receive_side_ends() {
    // RFC 9297 section 2: a datagram for a request whose method has no datagram semantics
    // aborts the request with H3_DATAGRAM_ERROR (0x33). Section 2.1: once the stream's
    // receive side has closed, a datagram for it is dropped.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let open = client_bidi(0);
    h.receive(open, &headers_frame(GET), false);
    let ended = client_bidi(1);
    h.receive(ended, &headers_frame(GET), true);
    assert!(delivered(&h, open) && delivered(&h, ended));
    h.receive_datagram(Bytes::from_static(b"\x00data"));
    h.receive_datagram(Bytes::from_static(b"\x01data"));
    let stream = h.conn.get(open);
    assert_eq!(
        (stream.reset, stream.stop_sending),
        (Some(0x33), Some(0x33))
    );
    assert_eq!(h.conn.get(ended).reset, None);
    assert_eq!(h.closed(), None);
}

#[test]
fn a_server_that_did_not_send_h3_datagram_ignores_datagrams() {
    let transport = mvfstr_proto::TransportConfig::builder()
        .max_datagram_frame_size(65535)
        .build()
        .unwrap();
    let mut h = Harness::with(H3ApplicationBuilder::new().transport(transport));
    h.event(ConnEvent::Connected);
    peer_settings(&mut h, &[(SettingId::H3_DATAGRAM, 1)]);
    let request = client_bidi(0);
    h.receive(request, &headers_frame(GET), false);
    assert!(delivered(&h, request));
    h.receive_datagram(Bytes::from_static(b"\x00data"));
    h.receive_datagram(Bytes::new());
    assert_eq!(h.conn.get(request).reset, None);
    assert_eq!(h.closed(), None);
}

#[test]
fn every_datagram_behind_one_readable_event_is_read() {
    // The transport raises DatagramsReadable once for all the datagrams that arrived since the
    // last read.
    let burst = [&b"\x00one"[..], b"\x00two", b"\x00three"].map(Bytes::from_static);

    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    accepted_session(&mut h, client_bidi(0));
    h.conn.datagrams.extend(burst.clone());
    h.event(ConnEvent::DatagramsReadable);
    assert_eq!(
        handler_datagrams(&h),
        [
            (0, Bytes::from_static(b"one")),
            (0, Bytes::from_static(b"two")),
            (0, Bytes::from_static(b"three")),
        ]
    );
    assert!(h.conn.datagrams.is_empty());

    // A server that did not send SETTINGS_H3_DATAGRAM reads them all too, and drops them.
    let transport = mvfstr_proto::TransportConfig::builder()
        .max_datagram_frame_size(65535)
        .build()
        .unwrap();
    let mut h = Harness::with(H3ApplicationBuilder::new().transport(transport));
    h.event(ConnEvent::Connected);
    peer_settings(&mut h, &[(SettingId::H3_DATAGRAM, 1)]);
    h.conn.datagrams.extend(burst);
    h.event(ConnEvent::DatagramsReadable);
    assert!(h.conn.datagrams.is_empty());
    assert_eq!(h.closed(), None);
}

#[test]
fn datagrams_that_come_before_their_session_wait_for_it() {
    // Draft-17 section 4.6: datagrams are buffered until their session is established.
    let mut h = wt_harness(WtLimits::default());
    h.receive_datagram(Bytes::from_static(b"\x00before the settings"));
    peer_settings(&mut h, DRAFT02);
    h.receive_datagram(Bytes::from_static(b"\x00before the request"));
    accepted_session(&mut h, client_bidi(0));
    h.receive_datagram(Bytes::from_static(b"\x00after"));
    assert_eq!(
        handler_datagrams(&h),
        [
            (0, Bytes::from_static(b"before the settings")),
            (0, Bytes::from_static(b"before the request")),
            (0, Bytes::from_static(b"after")),
        ]
    );
}

#[test]
fn held_datagrams_are_limited_and_the_oldest_goes_first() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let held = MAX_BUFFERED_DATAGRAMS as u8;
    for n in 0..=held {
        h.receive_datagram(Bytes::from(vec![0, n]));
    }
    accepted_session(&mut h, client_bidi(0));
    let received: Vec<u8> = handler_datagrams(&h)
        .into_iter()
        .map(|(_, payload)| payload[0])
        .collect();
    assert_eq!(received, (1..=held).collect::<Vec<_>>());
}

#[test]
fn a_datagram_waits_for_its_stream_on_the_order_of_a_round_trip() {
    // RFC 9297 section 2.1: a datagram for a stream not yet created is dropped or buffered "on
    // the order of a round trip". Here it waits three round trips.
    let rtt = Duration::from_millis(20);
    let in_time = || Bytes::from_static(b"\x00in time");

    let mut h = wt_harness(WtLimits::default());
    h.conn.rtt = rtt;
    peer_settings(&mut h, DRAFT02);
    h.receive_datagram(in_time());
    h.conn.now += rtt * 2;
    accepted_session(&mut h, client_bidi(0));
    assert_eq!(handler_datagrams(&h), [(0, Bytes::from_static(b"in time"))]);

    // Later, a datagram neither reaches the session nor aborts the request that comes.
    let mut h = wt_harness(WtLimits::default());
    h.conn.rtt = rtt;
    peer_settings(&mut h, DRAFT02);
    h.receive_datagram(Bytes::from_static(b"\x00late"));
    h.receive_datagram(Bytes::from_static(b"\x01late"));
    h.conn.now += rtt * 2;
    h.poll_session();
    assert_eq!(h.session.core.wt_held_datagrams(), 2);
    h.conn.now += rtt;
    h.poll_session();
    assert_eq!(h.session.core.wt_held_datagrams(), 0);
    accepted_session(&mut h, client_bidi(0));
    let request = client_bidi(1);
    h.receive(request, &headers_frame(GET), false);
    assert!(delivered(&h, request));
    assert_eq!(h.conn.get(request).reset, None);
    assert_eq!(handler_datagrams(&h), []);

    // Once its stream exists, a datagram waits for the session whatever the time.
    let mut h = wt_harness(WtLimits::default());
    h.conn.rtt = rtt;
    peer_settings(&mut h, DRAFT02);
    h.receive_datagram(in_time());
    let session = client_bidi(0);
    h.receive(session, b"", false);
    h.conn.now += rtt * 10;
    h.poll_session();
    assert_eq!(h.session.core.wt_held_datagrams(), 1);
    accepted_session(&mut h, session);
    assert_eq!(handler_datagrams(&h), [(0, Bytes::from_static(b"in time"))]);

    // Before the first RTT sample, a datagram and its stream that arrive together still meet.
    let mut h = wt_harness(WtLimits::default());
    h.conn.rtt = Duration::ZERO;
    peer_settings(&mut h, DRAFT02);
    h.receive_datagram(in_time());
    accepted_session(&mut h, client_bidi(0));
    assert_eq!(handler_datagrams(&h), [(0, Bytes::from_static(b"in time"))]);
}

#[test]
fn a_connection_asks_to_be_polled_when_a_held_datagram_stops_waiting_for_its_stream() {
    let rtt = Duration::from_millis(20);
    let mut h = wt_harness(WtLimits::default());
    h.conn.rtt = rtt;
    peer_settings(&mut h, DRAFT02);
    assert_eq!(h.session.deadline(), None);
    let first = h.conn.now + rtt * 3;
    h.receive_datagram(Bytes::from_static(b"\x00early"));
    h.conn.now += rtt;
    h.receive_datagram(Bytes::from_static(b"\x01later"));
    assert_eq!(h.session.deadline(), Some(first), "the earliest wait ends");
    h.conn.now = first;
    h.poll_session();
    assert_eq!(h.session.core.wt_held_datagrams(), 1);
    assert_eq!(h.session.deadline(), Some(first + rtt));
    h.conn.now = first + rtt;
    h.poll_session();
    assert_eq!(h.session.core.wt_held_datagrams(), 0);
    assert_eq!(h.session.deadline(), None);

    // A datagram whose stream exists waits for its session with no deadline.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    h.receive(client_bidi(0), b"", false);
    h.receive_datagram(Bytes::from_static(b"\x00data"));
    assert_eq!(h.session.core.wt_held_datagrams(), 1);
    assert_eq!(h.session.deadline(), None);

    // A closed connection settles nothing, so it asks for no poll.
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    h.receive_datagram(Bytes::from_static(b"\x00data"));
    h.event(ConnEvent::Closed {
        reason: mvfstr_proto::CloseReason::Silent,
        initiator: mvfstr_proto::Initiator::Peer,
    });
    assert_eq!(h.session.deadline(), None);
}

#[test]
fn a_held_datagram_whose_stream_turns_out_a_plain_request_aborts_it() {
    let mut h = wt_harness(WtLimits::default());
    peer_settings(&mut h, DRAFT02);
    let request = client_bidi(0);
    h.receive(request, b"", false);
    h.receive_datagram(Bytes::from_static(b"\x00data"));
    assert_eq!(h.conn.get(request).reset, None);
    h.receive(request, &headers_frame(GET), false);
    assert_eq!(h.conn.get(request).reset, Some(0x33));
    assert_eq!(handler_datagrams(&h), []);
}

#[test]
fn datagrams_of_a_session_that_ended_or_was_refused_are_dropped() {
    // RFC 9297 section 2.1: a datagram for a stream whose receive side has closed is dropped.
    let datagram = || Bytes::from_static(b"\x00data");
    let dropped = |h: &Harness, case: &str| {
        assert_eq!(handler_datagrams(h), [], "{case}");
        assert_eq!(h.session.core.wt_held_datagrams(), 0, "{case}");
        assert_eq!(h.closed(), None, "{case}");
    };

    let mut h = wt_session(WtLimits::default(), &[]);
    h.wt_run(|session| session.close(7, "done"));
    h.receive_datagram(datagram());
    dropped(&h, "the handler closed the session");

    let mut h = wt_session(WtLimits::default(), &[]);
    let session = client_bidi(0);
    h.receive(session, b"", true);
    h.receive_datagram(datagram());
    dropped(&h, "the peer ended the session");
    h.ready_edge(session, StreamReady::Closed);
    h.receive_datagram(datagram());
    dropped(&h, "the session's stream is gone");

    // Held datagrams of a session request that is refused, by the application or because the
    // client did not send SETTINGS_H3_DATAGRAM.
    let without_h3_datagram = &[(SettingId::ENABLE_WEBTRANSPORT, 1)][..];
    for (settings, refusal, case) in [
        (DRAFT02, Some(WtRefusal::NOT_FOUND), "refused"),
        (without_h3_datagram, None, "malformed"),
    ] {
        let mut h = wt_harness(WtLimits::default());
        h.wt.0.borrow_mut().refusal = refusal;
        peer_settings(&mut h, settings);
        h.receive_datagram(datagram());
        assert_eq!(h.session.core.wt_held_datagrams(), 1, "{case}");
        h.receive(session, &wt_connect("webtransport"), false);
        assert!(h.session.core.webtransport(session).is_none(), "{case}");
        dropped(&h, case);
    }
}
