/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

// The owned HTTP/2 upstream observer events the CONNECT adapter consumes, and the
// upstream PING probes. Included by `http2.rs` beside `owned_upstream_h2.rs`, whose
// fixtures these tests share.

use crate::owned::OwnedSubmissionRetirement;
use crate::owned_h2::OwnedH2UpstreamRequest;

/// One stream's evidence in the relay map below, and where its attempt and
/// the driver left it.
#[derive(Default)]
struct RelayEntry {
    evidence: Vec<String>,
    claimed: bool,
    released_undelivered: bool,
    submitter_gone: bool,
    retired: bool,
}

/// The upstream observer events of one session, in the order they arrived. Capacity
/// availability is left out: the pool tests cover it, and it would drown the orderings
/// these tests pin. The log also keeps the per-stream map a relay keeps: an event
/// creates an entry, since events can precede delivery, and the entry leaves once
/// the driver has retired the stream and the attempt has claimed it or gone.
#[derive(Default)]
struct EventLog {
    events: RefCell<Vec<String>>,
    relay: RefCell<std::collections::BTreeMap<StreamId, RelayEntry>>,
    panic_on_message: Cell<bool>,
    cancel_on_message: Cell<bool>,
    cancel_on_eof: Cell<bool>,
    panic_on_eof: Cell<bool>,
    panic_on_admission_closed: Cell<bool>,
    handle: RefCell<Option<std::rc::Weak<OwnedH2UpstreamHandle>>>,
    finished_when_destroyed: Cell<Option<bool>>,
    admission_closed_when_drain_started: Cell<Option<bool>>,
}

impl EventLog {
    fn push(&self, event: String) {
        self.events.borrow_mut().push(event);
    }

    fn take(&self) -> Vec<String> {
        self.events.borrow().clone()
    }

    fn count(&self, event: &str) -> usize {
        self.events
            .borrow()
            .iter()
            .filter(|seen| *seen == event)
            .count()
    }

    /// Records a stream event, creating the entry a relay would need for a
    /// stream its attempt has not claimed yet.
    fn stream_event(&self, stream: StreamId, event: String, update: impl FnOnce(&mut RelayEntry)) {
        self.push(event.clone());
        let mut relay = self.relay.borrow_mut();
        let entry = relay.entry(stream).or_default();
        entry.evidence.push(event);
        update(entry);
        if entry.retired && (entry.claimed || entry.submitter_gone) {
            relay.remove(&stream);
        }
    }

    /// Records an event for a stream the map already holds. A terminal or
    /// delivery event does not create an entry, so it cannot put back one
    /// that has already left.
    fn known_stream_event(
        &self,
        stream: StreamId,
        event: String,
        update: impl FnOnce(&mut RelayEntry),
    ) {
        self.push(event.clone());
        let mut relay = self.relay.borrow_mut();
        let Some(entry) = relay.get_mut(&stream) else {
            return;
        };
        entry.evidence.push(event);
        update(entry);
        if entry.retired && (entry.claimed || entry.submitter_gone) {
            relay.remove(&stream);
        }
    }

    /// Claims a stream as an attempt does when it takes the response, and
    /// returns the evidence its entry had collected. A retired stream's
    /// entry leaves here; a live one's stays until the driver retires it.
    fn claim(&self, stream: StreamId) -> Vec<String> {
        let mut relay = self.relay.borrow_mut();
        let entry = relay.entry(stream).or_default();
        entry.claimed = true;
        let evidence = entry.evidence.clone();
        if entry.retired {
            relay.remove(&stream);
        }
        evidence
    }

    fn relay_streams(&self) -> Vec<u64> {
        self.relay
            .borrow()
            .keys()
            .map(|stream| stream.get())
            .collect()
    }

    fn relay_evidence(&self, stream: u64) -> Vec<String> {
        self.relay
            .borrow()
            .get(&StreamId::new(stream))
            .map(|entry| entry.evidence.clone())
            .unwrap_or_default()
    }

    fn cancel_session(&self) {
        let handle = self.handle.borrow().clone();
        if let Some(handle) = handle.as_ref().and_then(std::rc::Weak::upgrade) {
            handle.cancel();
        }
    }
}

impl OwnedH2UpstreamObserver for EventLog {
    fn capacity_released(&self, stream: StreamId) {
        self.stream_event(
            stream,
            format!("capacity_released({})", stream.get()),
            |entry| {
                // A taken response claims its entry in the poll that delivered
                // it, so an unclaimed stream released with its submission
                // already resolved does not get claimed later.
                if !entry.claimed && !entry.released_undelivered {
                    entry.submitter_gone = true;
                }
            },
        );
    }

    fn capacity_released_before_delivery(&self, stream: StreamId) {
        self.stream_event(
            stream,
            format!("capacity_released_before_delivery({})", stream.get()),
            |entry| entry.released_undelivered = true,
        );
    }

    fn released_submission_retired(&self, stream: StreamId, retirement: OwnedSubmissionRetirement) {
        self.known_stream_event(
            stream,
            format!(
                "released_submission_retired({},{retirement:?})",
                stream.get()
            ),
            |entry| {
                if retirement != OwnedSubmissionRetirement::ResponseTaken {
                    entry.submitter_gone = true;
                }
            },
        );
    }

    fn admission_closed(&self) {
        self.push("admission_closed".to_owned());
        if self.panic_on_admission_closed.replace(false) {
            panic!("observer panic on admission closing");
        }
    }

    fn peer_reset(&self, stream: StreamId, code: HttpErrorCode) {
        self.stream_event(
            stream,
            format!(
                "peer_reset({},{})",
                stream.get(),
                match code {
                    HttpErrorCode::NO_ERROR => "NO_ERROR",
                    HttpErrorCode::REFUSED_STREAM => "REFUSED_STREAM",
                    HttpErrorCode::CANCEL => "CANCEL",
                    _ => "other",
                }
            ),
            |_| {},
        );
    }

    fn peer_goaway(&self, last_good_stream: StreamId) {
        self.push(format!("peer_goaway({})", last_good_stream.get()));
    }

    fn ingress_message(&self, stream: StreamId) {
        self.stream_event(stream, format!("ingress_message({})", stream.get()), |_| {});
        if self.cancel_on_message.replace(false) {
            self.cancel_session();
        }
        if self.panic_on_message.replace(false) {
            panic!("observer panic on ingress message");
        }
    }

    fn ingress_error(&self, stream: Option<StreamId>) {
        match stream {
            Some(stream) => {
                self.stream_event(stream, format!("ingress_error({})", stream.get()), |_| {});
            }
            None => self.push("ingress_error(connection)".to_owned()),
        }
    }

    fn request_end(&self, stream: StreamId) {
        self.stream_event(stream, format!("request_end({})", stream.get()), |_| {});
    }

    fn stream_retired(&self, stream: StreamId) {
        self.known_stream_event(
            stream,
            format!("stream_retired({})", stream.get()),
            |entry| entry.retired = true,
        );
    }

    fn drain_started(&self, drain: OwnedUpstreamDrain) {
        self.push(format!("drain_started({drain:?})"));
        let handle = self.handle.borrow().clone();
        if let Some(handle) = handle.as_ref().and_then(std::rc::Weak::upgrade) {
            self.admission_closed_when_drain_started
                .set(Some(handle.is_admission_closed()));
        }
    }

    fn connection_failed(&self) {
        self.push("connection_failed".to_owned());
    }

    fn transport_eof(&self) {
        self.push("transport_eof".to_owned());
        if self.cancel_on_eof.replace(false) {
            self.cancel_session();
        }
        if self.panic_on_eof.replace(false) {
            panic!("observer panic on transport EOF");
        }
    }

    fn ping_timeout(&self) {
        self.push("ping_timeout".to_owned());
    }

    fn session_destroyed(&self) {
        self.push("session_destroyed".to_owned());
        let handle = self.handle.borrow().clone();
        if let Some(handle) = handle.as_ref().and_then(std::rc::Weak::upgrade) {
            self.finished_when_destroyed.set(Some(handle.is_finished()));
        }
    }
}

/// Whether `events` holds `wanted` in order, with other events allowed between them.
fn in_order(events: &[String], wanted: &[&str]) -> bool {
    let mut rest = events.iter();
    wanted
        .iter()
        .all(|wanted| rest.any(|event| event == wanted))
}

enum WireRead {
    Data(Vec<u8>),
    Eof(Vec<u8>),
    Error(HttpErrorCode),
}

#[derive(Default)]
struct WireState {
    reads: VecDeque<WireRead>,
    writes: Vec<Vec<u8>>,
    close: Option<FixtureClose>,
    hold_write: Option<Arc<tokio::sync::Notify>>,
    held_write_started: bool,
}

/// A transport a script feeds while the session runs, so a probe can be answered with the
/// token it actually carried. Writes complete at once unless the script holds the next one.
struct Wire {
    state: Rc<RefCell<WireState>>,
    readable: Arc<tokio::sync::Notify>,
}

impl Wire {
    fn new() -> (Rc<Self>, Rc<RefCell<WireState>>, Arc<tokio::sync::Notify>) {
        let state = Rc::new(RefCell::new(WireState::default()));
        let readable = Arc::new(tokio::sync::Notify::new());
        (
            Rc::new(Self {
                state: Rc::clone(&state),
                readable: Arc::clone(&readable),
            }),
            state,
            readable,
        )
    }
}

impl SessionTransport for Wire {
    fn read(
        &self,
        _context: &WorkerContext,
        _maximum: usize,
        _allocation_size: usize,
        _timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<SessionRead, HttpError>> {
        let state = Rc::clone(&self.state);
        let readable = Arc::clone(&self.readable);
        Box::pin(async move {
            loop {
                if let Some(read) = state.borrow_mut().reads.pop_front() {
                    return match read {
                        WireRead::Data(bytes) => Ok(SessionRead::new(queue(&bytes), false)),
                        WireRead::Eof(bytes) => Ok(SessionRead::new(queue(&bytes), true)),
                        WireRead::Error(code) => {
                            Err(HttpError::with_message(code, b"scripted wire read error"))
                        }
                    };
                }
                let baton = CancellableBaton::new();
                tokio::select! {
                    () = readable.notified() => {}
                    _ = baton.wait(cancellation.clone()) => {
                        return Err(HttpError::with_message(
                            HttpErrorCode::CORO_CANCELLED,
                            b"scripted wire read cancelled",
                        ));
                    }
                }
            }
        })
    }

    fn write(
        &self,
        _context: &WorkerContext,
        data: BufQueue,
        _flags: ByteEventWriteFlags,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
        let length = data.chain_length();
        let bytes = data.coalesce(length).expect("bounded wire write").to_vec();
        let gate = self.state.borrow_mut().hold_write.take();
        if let Some(gate) = gate {
            self.state.borrow_mut().held_write_started = true;
            let state = Rc::clone(&self.state);
            return Box::pin(async move {
                gate.notified().await;
                state.borrow_mut().writes.push(bytes);
                Ok(WriteInfo {
                    bytes_written: length,
                })
            });
        }
        self.state.borrow_mut().writes.push(bytes);
        Box::pin(std::future::ready(Ok(WriteInfo {
            bytes_written: length,
        })))
    }

    fn shutdown_write(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.state.borrow_mut().close = Some(FixtureClose::ShutdownWrite);
        Ok(())
    }

    fn close(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.state.borrow_mut().close = Some(FixtureClose::Closed);
        Ok(())
    }

    fn close_with_reset(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.state.borrow_mut().close = Some(FixtureClose::Reset);
        Ok(())
    }

    fn byte_event_capability(
        &self,
        _context: &WorkerContext,
    ) -> Result<ByteEventCapability, HttpError> {
        Ok(ByteEventCapability::Unsupported)
    }

    fn register_byte_event(
        &self,
        _context: &WorkerContext,
        _registration: HttpByteEventRegistration,
    ) -> Result<(), ByteEventRegistrationError> {
        Err(ByteEventRegistrationError::Unsupported)
    }
}

/// One session on a [`Wire`], with its observer installed before it runs.
struct EventSession {
    handle: OwnedH2UpstreamHandle,
    state: Rc<RefCell<WireState>>,
    readable: Arc<tokio::sync::Notify>,
    log: Rc<EventLog>,
    peer: Http2Codec,
}

impl EventSession {
    fn deliver(&self, read: WireRead) {
        self.state.borrow_mut().reads.push_back(read);
        self.readable.notify_one();
    }

    fn data(&self, bytes: Vec<u8>) {
        self.deliver(WireRead::Data(bytes));
    }

    fn settings(&mut self) {
        let settings = arming_origin_settings(&mut self.peer);
        self.data(settings);
    }

    fn frames(&self) -> DecodedServerFrames {
        decode_client_frames(&self.state.borrow().writes.concat())
    }

    fn events(&self) -> Vec<String> {
        self.log.take()
    }
}

fn event_session(
    context: WorkerContext,
    configure: impl FnOnce(&mut OwnedH2Options),
) -> (OwnedH2UpstreamSession, EventSession) {
    let (wire, state, readable) = Wire::new();
    let mut config = options(context, wire);
    configure(&mut config);
    let (session, handle) = OwnedH2UpstreamSession::new(config).unwrap();
    let log = Rc::new(EventLog::default());
    handle
        .set_observer(Rc::clone(&log) as Rc<dyn OwnedH2UpstreamObserver>)
        .unwrap();
    (
        session,
        EventSession {
            handle,
            state,
            readable,
            log,
            peer: Http2Codec::new(TransportDirection::Downstream),
        },
    )
}

const PROBE_INTERVAL: Duration = Duration::from_secs(20);
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

fn probes(extend: bool, immediate: bool) -> PingProbeConfig {
    PingProbeConfig {
        interval: PROBE_INTERVAL,
        timeout: PROBE_TIMEOUT,
        extend_interval_on_ingress: extend,
        immediate,
    }
}

fn with_probes(config: PingProbeConfig) -> impl FnOnce(&mut OwnedH2Options) {
    move |options| options.http2.ping_probes = Some(config)
}

/// Yields until the session has run every turn its wakes arranged.
async fn settle() {
    super::owned::settle_turns(32).await;
}

async fn until_event(session: &EventSession, event: &str) {
    assert!(
        super::owned::drive_until(64, || session.log.count(event) != 0).await,
        "{event} never arrived: {:?}",
        session.events()
    );
}

/// Submits one request and waits until the driver commits it.
async fn submit(
    session: &EventSession,
    head: HttpHeaderEvent,
    body: HttpSourceHolder,
) -> (StreamId, HttpSourceHolder, OwnedH2UpstreamRequest) {
    session
        .handle
        .reserve_request()
        .unwrap()
        .submit(head, body, CancellationToken::never())
        .await
        .unwrap()
        .into_source_parts()
}

/// Submits one GET without polling its submission, so the driver commits it
/// and can finish its stream before the submitter takes anything.
fn submit_get(session: &EventSession) -> OwnedH2UpstreamSubmission {
    session.handle.reserve_request().unwrap().submit(
        request_head(HttpMethod::Get, true, None),
        HttpSourceHolder::empty(),
        CancellationToken::never(),
    )
}

async fn get(session: &EventSession) -> (StreamId, HttpSourceHolder, OwnedH2UpstreamRequest) {
    submit(
        session,
        request_head(HttpMethod::Get, true, None),
        HttpSourceHolder::empty(),
    )
    .await
}

fn peer_frame(session: &mut EventSession, frame: EgressFrame<'_>) -> Vec<u8> {
    eligibility_frame(&mut session.peer, frame)
}

fn reset(session: &mut EventSession, stream: u64, code: H2ErrorCode) -> Vec<u8> {
    peer_frame(
        session,
        EgressFrame::Reset {
            stream: StreamId::new(stream),
            code,
        },
    )
}

fn goaway(session: &mut EventSession, last: u64, code: H2ErrorCode) -> Vec<u8> {
    peer_frame(
        session,
        EgressFrame::Goaway {
            last_stream: StreamId::new(last),
            code,
            debug_data: None,
        },
    )
}

/// A response head whose two Content-Length values disagree, which the codec
/// reports as a stream error for `stream`.
fn malformed_response_head(session: &mut EventSession, stream: u64) -> Vec<u8> {
    let mut message = HttpMessage::new();
    message.set_status_code(200).unwrap();
    message.set_http_version(1, 1);
    message
        .headers_mut()
        .add(HttpHeaderCode::ContentLength, b"100");
    message
        .headers_mut()
        .add(HttpHeaderCode::ContentLength, b"200");
    peer_frame(
        session,
        EgressFrame::Headers {
            stream: StreamId::new(stream),
            message: &message,
            end_stream: true,
            extra_headers: None,
        },
    )
}

fn raw_frame(frame_type: FrameType, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut frame = u32::try_from(payload.len()).unwrap().to_be_bytes()[1..].to_vec();
    frame.extend_from_slice(&[frame_type.as_u8(), flags]);
    frame.extend_from_slice(&stream.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// A whole exchange, a peer reset and a GOAWAY that refuses a later stream: every event
/// names its stream, the GOAWAY precedes the refusal it causes, and the drain it starts
/// is the peer's. Destruction is last and arrives once.
#[test]
fn upstream_observer_reports_messages_resets_and_a_peer_goaway() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let first = get(&wire).await;
                assert_eq!(first.0, StreamId::new(1));
                let mut heads = response_head(&mut wire.peer, StreamId::new(1), 103, false, None);
                heads.extend(response_head(
                    &mut wire.peer,
                    StreamId::new(1),
                    200,
                    true,
                    Some(0),
                ));
                wire.data(heads);
                until_event(&wire, "capacity_released(1)").await;
                drop(first);
                let second = get(&wire).await;
                let third = get(&wire).await;
                assert_eq!((second.0, third.0), (StreamId::new(3), StreamId::new(5)));
                let cancelled = reset(&mut wire, 3, H2ErrorCode::CANCEL);
                wire.data(cancelled);
                until_event(&wire, "peer_reset(3,CANCEL)").await;
                let drain = goaway(&mut wire, 3, H2ErrorCode::NO_ERROR);
                wire.data(drain);
                until_event(&wire, "drain_started(PeerGoaway)").await;
                drop((second, third));
                settle().await;
            });
            run.expect("a peer drain with no live stream closes cleanly");
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "request_end(1)",
                        "ingress_message(1)",
                        "ingress_message(1)",
                        "capacity_released(1)",
                        "peer_reset(3,CANCEL)",
                        "peer_goaway(3)",
                        "peer_reset(5,REFUSED_STREAM)",
                        "admission_closed",
                        "drain_started(PeerGoaway)",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert_eq!(wire.log.count("ingress_message(1)"), 2, "{events:?}");
            assert_eq!(wire.log.count("session_destroyed"), 1, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert_eq!(events.last().map(String::as_str), Some("session_destroyed"));
        })
    });
}

/// The download ends while the upload is held, then the upload ends: capacity is released
/// in the same call that serializes END_STREAM, before the request end. This log leaves
/// `capacity_available` out, which that release can call between the two.
#[test]
fn upstream_observer_releases_capacity_before_the_request_end() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let gate = Arc::new(tokio::sync::Notify::new());
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let mut upload = Upload::new(4, 4);
                upload.gate = Some((0, Arc::clone(&gate)));
                let (body, _probe) = upload.held();
                let exchange =
                    submit(&wire, request_head(HttpMethod::Post, false, Some(4)), body).await;
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                until_event(&wire, "ingress_message(1)").await;
                settle().await;
                assert_eq!(wire.log.count("capacity_released(1)"), 0);
                assert_eq!(wire.log.count("request_end(1)"), 0);
                gate.notify_one();
                until_event(&wire, "request_end(1)").await;
                drop(exchange);
                wire.handle.close_when_idle().unwrap();
            });
            run.expect("the finished session closes cleanly");
            let events = wire.events();
            let released = events
                .iter()
                .position(|event| event == "capacity_released(1)")
                .expect("capacity released");
            assert_eq!(
                events.get(released + 1).map(String::as_str),
                Some("request_end(1)"),
                "{events:?}"
            );
            assert!(
                in_order(&events, &["drain_started(Local)", "session_destroyed"]),
                "{events:?}"
            );
        })
    });
}

/// Three responses finish while their submissions are unpolled, so the map
/// holds three unclaimed entries. Dropping the middle submission names its
/// stream alone: that entry leaves when the driver retires the stream, and
/// its siblings keep their evidence until their submitters claim them.
#[test]
fn a_relay_map_drops_only_the_undelivered_stream_its_submitter_dropped() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let first = submit_get(&wire);
                let second = submit_get(&wire);
                let third = submit_get(&wire);
                settle().await;
                assert_eq!(
                    wire.frames().header_streams,
                    [StreamId::new(1), StreamId::new(3), StreamId::new(5)]
                );
                let mut responses = Vec::new();
                for stream in [1, 3, 5] {
                    responses.extend(response_head(
                        &mut wire.peer,
                        StreamId::new(stream),
                        200,
                        true,
                        Some(0),
                    ));
                }
                wire.data(responses);
                until_event(&wire, "capacity_released(5)").await;
                settle().await;
                assert_eq!(wire.log.relay_streams(), [1, 3, 5], "{:?}", wire.events());
                for stream in [1, 3, 5] {
                    assert_eq!(
                        wire.log
                            .count(&format!("capacity_released_before_delivery({stream})")),
                        1,
                        "{:?}",
                        wire.events()
                    );
                }
                drop(second);
                assert_eq!(
                    wire.log.count("released_submission_retired(3,Dropped)"),
                    1,
                    "{:?}",
                    wire.events()
                );
                assert_eq!(
                    wire.log.relay_streams(),
                    [1, 3, 5],
                    "the driver has not retired stream 3 yet: {:?}",
                    wire.events()
                );
                settle().await;
                assert_eq!(
                    wire.log.count("stream_retired(3)"),
                    1,
                    "{:?}",
                    wire.events()
                );
                assert_eq!(wire.log.relay_streams(), [1, 5], "{:?}", wire.events());
                assert!(
                    wire.log
                        .relay_evidence(1)
                        .iter()
                        .any(|event| event == "ingress_message(1)"),
                    "{:?}",
                    wire.events()
                );
                for submission in [first, third] {
                    let (stream, source, control) = submission.await.unwrap().into_source_parts();
                    wire.log.claim(stream);
                    drop((source, control));
                }
                settle().await;
                assert_eq!(
                    wire.log.relay_streams(),
                    Vec::<u64>::new(),
                    "{:?}",
                    wire.events()
                );
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the finished session closes cleanly");
            assert_eq!(wire.log.relay_streams(), Vec::<u64>::new());
        })
    });
}

/// A refusal and then a teardown retire three streams before their
/// submitters take anything; an ordinary stream with a response to take
/// stays until its source is consumed, so the teardown is what retires it
/// undelivered. A dropped submission and an error take then evict their
/// entries at once,
/// since no claim follows either. A response take keeps its entry, because
/// the callback runs during the poll and the caller claims the stream only
/// once that poll returns it.
#[cfg(panic = "unwind")]
#[test]
fn a_relay_map_keeps_a_stream_retired_before_delivery_until_its_claim() {
    run_on_worker(|context| {
        Box::pin(async move {
            take_contained_panics();
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let first = submit_get(&wire);
                let second = submit_get(&wire);
                let third = submit_get(&wire);
                settle().await;
                // A head and then a reset leaves a response to take, while a
                // refusal before any head fails the submission itself.
                let mut bytes = Vec::new();
                for stream in [1, 3] {
                    bytes.extend(response_head(
                        &mut wire.peer,
                        StreamId::new(stream),
                        200,
                        false,
                        None,
                    ));
                    bytes.extend(reset(&mut wire, stream, H2ErrorCode::CANCEL));
                }
                bytes.extend(reset(&mut wire, 5, H2ErrorCode::REFUSED_STREAM));
                wire.data(bytes);
                until_event(&wire, "stream_retired(5)").await;
                settle().await;
                assert_eq!(
                    wire.log.count("stream_retired(1)"),
                    0,
                    "{:?}",
                    wire.events()
                );
                crate::owned_h2::fault_next_commit();
                let refused = submit_get(&wire);
                until_event(&wire, "session_destroyed").await;
                let error = refused.await.err().expect("the commit panicked");
                assert_eq!(error.code(), HttpErrorCode::INTERNAL_ERROR);
                let events = wire.events();
                assert!(
                    in_order(
                        &events,
                        &[
                            "capacity_released_before_delivery(1)",
                            "capacity_released(1)",
                            "stream_retired(1)",
                        ],
                    ),
                    "{events:?}"
                );
                assert_eq!(wire.log.relay_streams(), [1, 3, 5], "{events:?}");
                drop(second);
                assert_eq!(
                    wire.log.relay_streams(),
                    [1, 5],
                    "a retired stream whose submission dropped leaves at once: {:?}",
                    wire.events()
                );
                let error = third.await.err().expect("the peer refused stream 5");
                assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
                assert_eq!(
                    wire.log.count("released_submission_retired(5,ErrorTaken)"),
                    1,
                    "{:?}",
                    wire.events()
                );
                assert_eq!(wire.log.relay_streams(), [1], "{:?}", wire.events());
                let (stream, source, control) = first
                    .await
                    .expect("the reset stream's response is delivered")
                    .into_source_parts();
                assert_eq!(stream, StreamId::new(1));
                assert_eq!(
                    wire.log
                        .count("released_submission_retired(1,ResponseTaken)"),
                    1,
                    "{:?}",
                    wire.events()
                );
                assert_eq!(
                    wire.log.relay_streams(),
                    [1],
                    "the entry survives the take long enough for this claim: {:?}",
                    wire.events()
                );
                let evidence = wire.log.claim(stream);
                assert!(
                    evidence.iter().any(|event| event == "peer_reset(1,CANCEL)"),
                    "{evidence:?}"
                );
                assert_eq!(wire.log.relay_streams(), Vec::<u64>::new());
                drop((source, control));
            });
            assert_eq!(
                run.expect_err("the teardown fails the run").code(),
                HttpErrorCode::INTERNAL_ERROR
            );
        })
    });
}

/// Capacity release is not the end of a retained stream. The request end
/// follows one release in the same call, a late head then reports a message
/// and an ingress error, and a peer reset follows the other release. The
/// map holds both entries through those events, drops each at its terminal
/// event, and late frames for the retired streams do not put them back.
#[test]
fn a_relay_map_holds_a_stream_through_the_events_after_its_release() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let gate = Arc::new(tokio::sync::Notify::new());
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let mut upload = Upload::new(4, 4);
                upload.gate = Some((0, Arc::clone(&gate)));
                let (body, _probe) = upload.held();
                let posted =
                    submit(&wire, request_head(HttpMethod::Post, false, Some(4)), body).await;
                wire.log.claim(posted.0);
                let fetched = get(&wire).await;
                wire.log.claim(fetched.0);
                assert_eq!((posted.0, fetched.0), (StreamId::new(1), StreamId::new(3)));
                let mut responses =
                    response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                responses.extend(response_head(
                    &mut wire.peer,
                    StreamId::new(3),
                    200,
                    true,
                    Some(0),
                ));
                wire.data(responses);
                until_event(&wire, "capacity_released(3)").await;
                settle().await;
                assert_eq!(
                    wire.log.count("capacity_released(1)"),
                    0,
                    "{:?}",
                    wire.events()
                );
                gate.notify_one();
                until_event(&wire, "request_end(1)").await;
                settle().await;
                assert_eq!(wire.log.relay_streams(), [1, 3], "{:?}", wire.events());
                let mut late = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                late.extend(reset(&mut wire, 3, H2ErrorCode::CANCEL));
                wire.data(late);
                until_event(&wire, "peer_reset(3,CANCEL)").await;
                settle().await;
                assert_eq!(
                    wire.log.relay_streams(),
                    [1, 3],
                    "the post-release events land in the entries the map held: {:?}",
                    wire.events()
                );
                drop((posted, fetched));
                settle().await;
                let events = wire.events();
                assert!(
                    in_order(
                        &events,
                        &[
                            "capacity_released(1)",
                            "request_end(1)",
                            "ingress_message(1)",
                            "ingress_error(1)",
                            "stream_retired(1)",
                        ],
                    ),
                    "{events:?}"
                );
                assert!(
                    in_order(
                        &events,
                        &[
                            "capacity_released(3)",
                            "peer_reset(3,CANCEL)",
                            "stream_retired(3)",
                        ],
                    ),
                    "{events:?}"
                );
                assert_eq!(wire.log.relay_streams(), Vec::<u64>::new(), "{events:?}");
                let mut late = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                late.extend(reset(&mut wire, 1, H2ErrorCode::CANCEL));
                late.extend(response_head(
                    &mut wire.peer,
                    StreamId::new(3),
                    200,
                    true,
                    Some(0),
                ));
                late.extend(reset(&mut wire, 3, H2ErrorCode::CANCEL));
                wire.data(late);
                settle().await;
                assert_eq!(
                    wire.log.relay_streams(),
                    Vec::<u64>::new(),
                    "the driver does not report another event for a retired stream: {:?}",
                    wire.events()
                );
                let live = get(&wire).await;
                wire.log.claim(live.0);
                assert_eq!(live.0, StreamId::new(5));
                let head = response_head(&mut wire.peer, StreamId::new(5), 200, true, Some(0));
                wire.data(head);
                until_event(&wire, "capacity_released(5)").await;
                drop(live);
                settle().await;
                assert_eq!(
                    wire.log.relay_streams(),
                    Vec::<u64>::new(),
                    "{:?}",
                    wire.events()
                );
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the finished session closes cleanly");
        })
    });
}

/// A Driver-scope panic tears the session down with a claimed stream and an
/// undelivered one live. The teardown retires both before the session is
/// destroyed, and the submission whose commit panicked was never a stream,
/// so it gets no entry. The undelivered entry then leaves when its
/// submitter drops the submission, after the destruction.
#[cfg(panic = "unwind")]
#[test]
fn a_teardown_retires_every_stream_before_the_session_is_destroyed() {
    run_on_worker(|context| {
        Box::pin(async move {
            take_contained_panics();
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let live = get(&wire).await;
                wire.log.claim(live.0);
                let undelivered = submit_get(&wire);
                settle().await;
                assert_eq!(
                    wire.frames().header_streams,
                    [StreamId::new(1), StreamId::new(3)]
                );
                crate::owned_h2::fault_next_commit();
                let refused = submit_get(&wire);
                until_event(&wire, "session_destroyed").await;
                let events = wire.events();
                assert!(
                    in_order(
                        &events,
                        &[
                            "stream_retired(1)",
                            "stream_retired(3)",
                            "session_destroyed"
                        ],
                    ),
                    "{events:?}"
                );
                assert_eq!(wire.log.relay_streams(), [3], "{events:?}");
                let error = refused.await.err().expect("the commit panicked");
                assert_eq!(error.code(), HttpErrorCode::INTERNAL_ERROR);
                assert_eq!(wire.log.relay_streams(), [3], "{:?}", wire.events());
                drop(undelivered);
                assert_eq!(
                    wire.log.relay_streams(),
                    Vec::<u64>::new(),
                    "{:?}",
                    wire.events()
                );
                drop(live);
            });
            assert_eq!(
                run.expect_err("the teardown fails the run").code(),
                HttpErrorCode::INTERNAL_ERROR
            );
        })
    });
}

/// A NO_ERROR reset before the whole response reads as CANCEL, as the pool counts it. One
/// after the whole response keeps its code, so a relay whose upload the peer stopped can
/// tell that reset from a clean close while the pool leaves it uncounted.
#[test]
fn upstream_observer_names_a_no_error_reset_by_what_had_arrived() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let early = get(&wire).await;
                let stop = reset(&mut wire, 1, H2ErrorCode::NO_ERROR);
                wire.data(stop);
                until_event(&wire, "peer_reset(1,CANCEL)").await;
                drop(early);
                let (body, _probe) = Upload::new(0, 1).held();
                let late = submit(&wire, request_head(HttpMethod::Post, false, None), body).await;
                assert_eq!(late.0, StreamId::new(3));
                let head = response_head(&mut wire.peer, StreamId::new(3), 200, true, Some(0));
                wire.data(head);
                until_event(&wire, "ingress_message(3)").await;
                let stop = reset(&mut wire, 3, H2ErrorCode::NO_ERROR);
                wire.data(stop);
                until_event(&wire, "peer_reset(3,NO_ERROR)").await;
                drop(late);
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the drained session closes cleanly");
            assert_eq!(wire.log.count("request_end(3)"), 0, "{:?}", wire.events());
        })
    });
}

/// A malformed response head is its stream's ingress error and leaves the session usable.
/// A connection-level protocol error after a local drain still fails the connection: the
/// failure does not hide behind the drain that started first.
#[test]
fn upstream_observer_reports_stream_and_connection_ingress_errors() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let malformed = get(&wire).await;
                wire.data(server_duplicate_content_length_response());
                until_event(&wire, "ingress_error(1)").await;
                assert_eq!(wire.log.count("ingress_message(1)"), 0);
                assert_eq!(wire.log.count("connection_failed"), 0);
                drop(malformed);
                let live = get(&wire).await;
                assert_eq!(live.0, StreamId::new(3));
                wire.handle.close_when_idle().unwrap();
                until_event(&wire, "drain_started(Local)").await;
                // A PING on a stream is a connection error.
                wire.data(raw_frame(FrameType::PING, 0, 3, &[0; 8]));
                until_event(&wire, "connection_failed").await;
                drop(live);
                settle().await;
            });
            assert_eq!(
                run.expect_err("the protocol error fails the session")
                    .code(),
                HttpErrorCode::PROTOCOL_ERROR
            );
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "ingress_error(1)",
                        "drain_started(Local)",
                        "ingress_error(connection)",
                        "connection_failed",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert_eq!(wire.log.count("connection_failed"), 1, "{events:?}");
        })
    });
}

/// A malformed head on a stream this side never opened gets its wire reset, but
/// the driver does not report it: a relay that pre-allocates on early
/// events must not collect an entry for every future id the peer invents. The
/// session then serves a real request.
#[test]
fn upstream_observer_ignores_a_malformed_head_on_a_never_opened_stream() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let malformed = malformed_response_head(&mut wire, 9);
                wire.data(malformed);
                settle().await;
                assert_eq!(wire.log.count("ingress_error(9)"), 0, "{:?}", wire.events());
                assert_eq!(
                    wire.log.count("ingress_message(9)"),
                    0,
                    "{:?}",
                    wire.events()
                );
                assert_eq!(
                    wire.log.count("ingress_error(connection)"),
                    0,
                    "{:?}",
                    wire.events()
                );
                assert_eq!(
                    wire.log.count("connection_failed"),
                    0,
                    "{:?}",
                    wire.events()
                );
                let live = get(&wire).await;
                assert_eq!(live.0, StreamId::new(1));
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                until_event(&wire, "capacity_released(1)").await;
                drop(live);
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the drained session closes cleanly");
            let events = wire.events();
            assert_eq!(wire.log.count("ingress_error(9)"), 0, "{events:?}");
            assert_eq!(wire.log.count("ingress_message(1)"), 1, "{events:?}");
            assert_eq!(
                wire.frames().resets,
                [(StreamId::new(9), H2ErrorCode::PROTOCOL_ERROR)],
                "{events:?}"
            );
        })
    });
}

/// The peer refuses a stream and a malformed head for it follows in the same
/// read. The driver reported the refusal and does not report an ingress error
/// after it, so a relay tracking the early events still sees the request as
/// unanswered and can retry it unprocessed.
#[test]
fn upstream_observer_ignores_a_malformed_head_after_a_peer_refusal() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let refused = get(&wire).await;
                assert_eq!(refused.0, StreamId::new(1));
                let mut bytes = reset(&mut wire, 1, H2ErrorCode::REFUSED_STREAM);
                bytes.extend(malformed_response_head(&mut wire, 1));
                wire.data(bytes);
                until_event(&wire, "peer_reset(1,REFUSED_STREAM)").await;
                settle().await;
                assert_eq!(wire.log.count("ingress_error(1)"), 0, "{:?}", wire.events());
                assert_eq!(
                    wire.log.count("ingress_message(1)"),
                    0,
                    "{:?}",
                    wire.events()
                );
                assert_eq!(
                    wire.log.count("ingress_error(connection)"),
                    0,
                    "{:?}",
                    wire.events()
                );
                assert!(
                    refused.2.request_unprocessed(),
                    "the refused request stays unprocessed: {:?}",
                    wire.events()
                );
                drop(refused);
                let live = get(&wire).await;
                assert_eq!(live.0, StreamId::new(3));
                let head = response_head(&mut wire.peer, StreamId::new(3), 200, true, Some(0));
                wire.data(head);
                until_event(&wire, "capacity_released(3)").await;
                drop(live);
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the drained session closes cleanly");
            let events = wire.events();
            assert_eq!(wire.log.count("ingress_error(1)"), 0, "{events:?}");
            assert_eq!(wire.log.count("ingress_message(3)"), 1, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
        })
    });
}

/// Runs one read that carries a malformed head for stream 1 and then the frames
/// `follow` builds. The malformed head is the stream's only ingress event: the
/// driver neither reports a peer reset nor accepts a later head for it, the
/// request is not unprocessed, and reading the response fails. A peer GOAWAY
/// drains the session itself (`peer_drains`); otherwise the test drains it.
async fn malformed_head_then(
    context: WorkerContext,
    peer_drains: bool,
    follow: impl FnOnce(&mut EventSession) -> Vec<u8>,
) -> EventSession {
    let (session, mut wire) = event_session(context, |_| {});
    let (run, ()) = futures::join!(session.run(), async {
        wire.settings();
        let mut live = get(&wire).await;
        assert_eq!(live.0, StreamId::new(1));
        let mut bytes = malformed_response_head(&mut wire, 1);
        bytes.extend(follow(&mut wire));
        wire.data(bytes);
        until_event(&wire, "ingress_error(1)").await;
        settle().await;
        let events = wire.events();
        assert_eq!(wire.log.count("ingress_error(1)"), 1, "{events:?}");
        assert_eq!(wire.log.count("ingress_message(1)"), 0, "{events:?}");
        assert!(
            !events.iter().any(|event| event.starts_with("peer_reset")),
            "ingress was rejected before any reset in the read: {events:?}"
        );
        assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
        assert!(
            !live.2.request_unprocessed(),
            "the peer answered the request, however badly: {events:?}"
        );
        assert_eq!(
            live.1
                .read_header_event()
                .await
                .err()
                .expect("the response fails instead of taking a later head")
                .code(),
            HttpErrorCode::PROTOCOL_ERROR,
            "the ingress failure applies, not a reset later in the read: {events:?}"
        );
        drop(live);
        if !peer_drains {
            wire.handle.close_when_idle().unwrap();
        }
        settle().await;
    });
    run.expect("the drained session closes cleanly");
    wire
}

/// A refusal in the same read as the malformed head before it does not make the
/// request retryable, and it is not reported after the ingress error.
#[test]
fn upstream_malformed_head_then_a_refusal_in_one_read_stays_processed() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire = malformed_head_then(context, false, |wire| {
                reset(wire, 1, H2ErrorCode::REFUSED_STREAM)
            })
            .await;
            assert!(
                wire.frames().resets.is_empty(),
                "the peer reset the stream, so this side does not reset it again: {:?}",
                wire.frames().resets
            );
        })
    });
}

/// A cancellation in the same read is likewise not a peer reset after the
/// ingress error that rejected the stream.
#[test]
fn upstream_malformed_head_then_a_cancellation_in_one_read_reports_no_reset() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                malformed_head_then(context, false, |wire| reset(wire, 1, H2ErrorCode::CANCEL))
                    .await;
            assert!(
                wire.frames().resets.is_empty(),
                "{:?}",
                wire.frames().resets
            );
        })
    });
}

/// A GOAWAY that excludes the stream still drains the session, but its refusal
/// does not follow the ingress error or make the answered request unprocessed.
#[test]
fn upstream_malformed_head_then_an_excluding_goaway_in_one_read_stays_processed() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                malformed_head_then(context, true, |wire| goaway(wire, 0, H2ErrorCode::NO_ERROR))
                    .await;
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "ingress_error(1)",
                        "peer_goaway(0)",
                        "drain_started(PeerGoaway)",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert!(
                wire.frames().resets.is_empty(),
                "{:?}",
                wire.frames().resets
            );
        })
    });
}

/// A valid head after the malformed one in the same read is not the response:
/// the driver does not report a message for it and resets the stream for the failure
/// that rejected its ingress.
#[test]
fn upstream_malformed_head_then_a_valid_head_in_one_read_rejects_the_valid_head() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire = malformed_head_then(context, false, |wire| {
                response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0))
            })
            .await;
            assert_eq!(
                wire.frames().resets,
                [(StreamId::new(1), H2ErrorCode::PROTOCOL_ERROR)],
                "{:?}",
                wire.events()
            );
            assert_eq!(
                wire.log.count("capacity_released(1)"),
                1,
                "{:?}",
                wire.events()
            );
        })
    });
}

/// A second malformed head in the same read does not report a second ingress
/// error for a stream whose ingress the first one already rejected.
#[test]
fn upstream_two_malformed_heads_in_one_read_report_one_ingress_error() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                malformed_head_then(context, false, |wire| malformed_response_head(wire, 1)).await;
            assert_eq!(
                wire.frames().resets,
                [(StreamId::new(1), H2ErrorCode::PROTOCOL_ERROR)],
                "{:?}",
                wire.events()
            );
        })
    });
}

/// A second final head carries END_STREAM and a reset follows it in the same
/// read. The source rejects that head, so its END_STREAM does not complete the
/// response successfully and the reset is not reported after the ingress error.
#[test]
fn upstream_source_rejected_end_stream_in_one_read_does_not_complete_the_response() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let mut live = get(&wire).await;
                let receipt = live.1.ingress_completion().unwrap();
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, false, None);
                wire.data(head);
                until_event(&wire, "ingress_message(1)").await;
                let mut first = live.1.read_header_event().await.unwrap();
                assert_eq!(first.headers_mut().status_code().unwrap(), 200);
                let mut bytes = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                bytes.extend(reset(&mut wire, 1, H2ErrorCode::CANCEL));
                wire.data(bytes);
                until_event(&wire, "ingress_error(1)").await;
                settle().await;
                let events = wire.events();
                assert_eq!(wire.log.count("ingress_message(1)"), 2, "{events:?}");
                assert_eq!(wire.log.count("ingress_error(1)"), 1, "{events:?}");
                assert!(
                    !events.iter().any(|event| event.starts_with("peer_reset")),
                    "ingress was rejected before the reset in the read: {events:?}"
                );
                assert!(
                    receipt.wait().await.is_err(),
                    "the rejected END_STREAM does not complete ingress: {events:?}"
                );
                assert!(
                    live.1.read_body_event(u32::MAX).await.is_err(),
                    "the body fails instead of ending cleanly: {events:?}"
                );
                assert!(!live.2.request_unprocessed(), "{events:?}");
                drop(live);
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the drained session closes cleanly");
            assert_eq!(
                wire.log.count("connection_failed"),
                0,
                "{:?}",
                wire.events()
            );
        })
    });
}

enum RejectedEndStreamEnding {
    LocalDrain,
    PeerDrain,
    Eof,
}

/// Runs one read that carries an empty DATA(END_STREAM) for stream 1, with a 103 head
/// before it when `informational`, and then the frames `follow` builds. The codec goes
/// straight to the end of the message, and the response source rejects that end without
/// a final head. The rejection is the stream's only ingress error, so the driver
/// reports neither a peer reset nor another message for later frames in the read, the
/// request is not unprocessed, and reading the response fails with the rejection.
/// `ending` is a local drain, the peer's GOAWAY, or EOF in the read itself.
async fn empty_end_stream_then(
    context: WorkerContext,
    informational: bool,
    ending: RejectedEndStreamEnding,
    follow: impl FnOnce(&mut EventSession) -> Vec<u8>,
) -> EventSession {
    let (session, mut wire) = event_session(context, |_| {});
    let messages = usize::from(informational);
    let (run, ()) = futures::join!(session.run(), async {
        wire.settings();
        let mut live = get(&wire).await;
        assert_eq!(live.0, StreamId::new(1));
        let receipt = live.1.ingress_completion().unwrap();
        let mut bytes = if informational {
            response_head(&mut wire.peer, StreamId::new(1), 103, false, None)
        } else {
            Vec::new()
        };
        // An empty DATA frame carrying END_STREAM.
        bytes.extend(raw_frame(FrameType::DATA, 0x1, 1, &[]));
        bytes.extend(follow(&mut wire));
        match ending {
            RejectedEndStreamEnding::Eof => wire.deliver(WireRead::Eof(bytes)),
            RejectedEndStreamEnding::LocalDrain | RejectedEndStreamEnding::PeerDrain => {
                wire.data(bytes)
            }
        }
        until_event(&wire, "ingress_error(1)").await;
        settle().await;
        let events = wire.events();
        assert_eq!(wire.log.count("ingress_error(1)"), 1, "{events:?}");
        assert_eq!(wire.log.count("ingress_message(1)"), messages, "{events:?}");
        assert!(
            !events.iter().any(|event| event.starts_with("peer_reset")),
            "ingress was rejected before any reset in the read: {events:?}"
        );
        assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
        assert!(
            wire.log.count("capacity_released(1)") <= 1,
            "capacity is released at most once: {events:?}"
        );
        assert!(
            !live.2.request_unprocessed(),
            "the peer answered the request, however badly: {events:?}"
        );
        assert!(
            receipt.wait().await.is_err(),
            "the rejected end of message does not complete ingress: {events:?}"
        );
        assert_eq!(
            live.1
                .read_header_event()
                .await
                .err()
                .expect("the response fails instead of taking a later head")
                .code(),
            HttpErrorCode::INVALID_STATE_TRANSITION,
            "the rejected end of message applies, not a later frame: {events:?}"
        );
        drop(live);
        if matches!(ending, RejectedEndStreamEnding::LocalDrain) {
            wire.handle.close_when_idle().unwrap();
        }
        settle().await;
    });
    run.expect("the session closes cleanly");
    let events = wire.events();
    assert_eq!(wire.log.count("ingress_error(1)"), 1, "{events:?}");
    assert_eq!(wire.log.count("ingress_message(1)"), messages, "{events:?}");
    assert!(
        !events.iter().any(|event| event.starts_with("peer_reset")),
        "ending the session does not add a peer reset: {events:?}"
    );
    assert_eq!(wire.log.count("capacity_released(1)"), 1, "{events:?}");
    wire
}

/// A refusal in the same read as the rejected end of message before it does not
/// make the request retryable, and it is not reported after the ingress error.
#[test]
fn upstream_empty_end_stream_then_a_refusal_in_one_read_stays_processed() {
    run_on_worker(|context| {
        Box::pin(async move {
            empty_end_stream_then(
                context,
                false,
                RejectedEndStreamEnding::LocalDrain,
                |wire| reset(wire, 1, H2ErrorCode::REFUSED_STREAM),
            )
            .await;
        })
    });
}

/// A NO_ERROR reset in the same read does not read as one after a whole response,
/// because the source rejected the end of message that preceded it.
#[test]
fn upstream_empty_end_stream_then_a_no_error_reset_in_one_read_reports_no_reset() {
    run_on_worker(|context| {
        Box::pin(async move {
            empty_end_stream_then(
                context,
                false,
                RejectedEndStreamEnding::LocalDrain,
                |wire| reset(wire, 1, H2ErrorCode::NO_ERROR),
            )
            .await;
        })
    });
}

/// A GOAWAY that excludes the stream still drains the session and is reported
/// itself, but its refusal does not follow the ingress error.
#[test]
fn upstream_empty_end_stream_then_an_excluding_goaway_in_one_read_stays_processed() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                empty_end_stream_then(context, false, RejectedEndStreamEnding::PeerDrain, |wire| {
                    goaway(wire, 0, H2ErrorCode::NO_ERROR)
                })
                .await;
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "ingress_error(1)",
                        "peer_goaway(0)",
                        "drain_started(PeerGoaway)",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert_eq!(wire.log.count("peer_goaway(0)"), 1, "{events:?}");
        })
    });
}

/// A valid head after the rejected end of message in the same read is not the
/// response, and the driver does not report a message for it.
#[test]
fn upstream_empty_end_stream_then_a_valid_head_in_one_read_rejects_the_valid_head() {
    run_on_worker(|context| {
        Box::pin(async move {
            empty_end_stream_then(
                context,
                false,
                RejectedEndStreamEnding::LocalDrain,
                |wire| response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0)),
            )
            .await;
        })
    });
}

/// EOF arrives with the rejected end of message, so the ingress error comes first,
/// in wire order, and the EOF is still reported.
#[test]
fn upstream_empty_end_stream_in_an_eof_read_reports_the_ingress_error() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                empty_end_stream_then(context, false, RejectedEndStreamEnding::Eof, |_| Vec::new())
                    .await;
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "ingress_error(1)",
                        "transport_eof",
                        "admission_closed",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert_eq!(wire.log.count("transport_eof"), 1, "{events:?}");
        })
    });
}

/// An informational head is a legitimate message, but it is not a final head: the
/// empty END_STREAM after it is still rejected, and a refusal later in the same
/// read is not reported.
#[test]
fn upstream_empty_end_stream_after_an_informational_head_then_a_refusal_in_one_read() {
    run_on_worker(|context| {
        Box::pin(async move {
            empty_end_stream_then(context, true, RejectedEndStreamEnding::LocalDrain, |wire| {
                reset(wire, 1, H2ErrorCode::REFUSED_STREAM)
            })
            .await;
        })
    });
}

/// The codec accepts a second final head, and the response source rejects it
/// because a final head already arrived. The stream is live throughout, so
/// the driver reports the message and then that stream's ingress error.
#[test]
fn upstream_observer_reports_a_head_the_response_source_rejects() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let live = get(&wire).await;
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, false, None);
                wire.data(head);
                until_event(&wire, "ingress_message(1)").await;
                settle().await;
                let before = wire.events().len();
                let second = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(second);
                until_event(&wire, "ingress_error(1)").await;
                let events = wire.events();
                assert_eq!(
                    events.get(before).map(String::as_str),
                    Some("ingress_message(1)"),
                    "{events:?}"
                );
                assert_eq!(
                    events.get(before + 1).map(String::as_str),
                    Some("ingress_error(1)"),
                    "{events:?}"
                );
                drop(live);
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the drained session closes cleanly");
            assert_eq!(
                wire.log.count("ingress_message(1)"),
                2,
                "{:?}",
                wire.events()
            );
            assert_eq!(wire.log.count("ingress_error(1)"), 1, "{:?}", wire.events());
            assert_eq!(
                wire.log.count("connection_failed"),
                0,
                "{:?}",
                wire.events()
            );
        })
    });
}

#[derive(Clone, Copy)]
enum DroppedSourceSetup {
    FinishedUpload,
    OpenUpload,
    Unclaimed,
}

/// Runs stream 1 until its upload settles, delivers a valid final head first when
/// `head_first`, and then drops the response source and queues the bytes `follow`
/// builds without awaiting between the two. The driver therefore parses those bytes
/// in the turn that also takes the source's completion, and its parse runs first. The
/// source was not read, so a pending read does not retain its shared state. An
/// unclaimed submission stays unpolled after the driver commits it, so dropping it
/// selects its cancellation and drops the source its status held.
async fn dropped_source_then(
    context: WorkerContext,
    setup: DroppedSourceSetup,
    head_first: bool,
    follow: impl FnOnce(&mut EventSession) -> Vec<u8>,
) -> EventSession {
    let (session, mut wire) = event_session(context, |_| {});
    let (run, ()) = futures::join!(session.run(), async {
        wire.settings();
        let (mut source, _control, mut submission) = match setup {
            DroppedSourceSetup::FinishedUpload => {
                let (stream, source, control) = get(&wire).await;
                assert_eq!(stream, StreamId::new(1));
                (Some(source), Some(control), None)
            }
            DroppedSourceSetup::OpenUpload => {
                let (body, _probe) = Upload::new(0, 1).held();
                let (stream, source, control) =
                    submit(&wire, request_head(HttpMethod::Post, false, None), body).await;
                assert_eq!(stream, StreamId::new(1));
                (Some(source), Some(control), None)
            }
            DroppedSourceSetup::Unclaimed => {
                let submission = wire.handle.reserve_request().unwrap().submit(
                    request_head(HttpMethod::Get, true, None),
                    HttpSourceHolder::empty(),
                    CancellationToken::never(),
                );
                (None, None, Some(submission))
            }
        };
        settle().await;
        let request_ends = match setup {
            DroppedSourceSetup::OpenUpload => 0,
            DroppedSourceSetup::FinishedUpload | DroppedSourceSetup::Unclaimed => 1,
        };
        assert_eq!(
            wire.log.count("request_end(1)"),
            request_ends,
            "{:?}",
            wire.events()
        );
        if head_first {
            let head = response_head(&mut wire.peer, StreamId::new(1), 200, false, None);
            wire.data(head);
            until_event(&wire, "ingress_message(1)").await;
            settle().await;
        }
        let bytes = follow(&mut wire);
        drop(source.take());
        drop(submission.take());
        wire.data(bytes);
        until_event(&wire, "capacity_released(1)").await;
        settle().await;
        wire.handle.close_when_idle().unwrap();
        settle().await;
    });
    run.expect("the drained session closes cleanly");
    wire
}

/// A stream whose response source the caller dropped is not a stream whose ingress
/// the peer broke. The driver reports the messages that arrived and releases the
/// capacity once, and the wire carries exactly `resets`.
fn assert_dropped_source_outcome(
    wire: &EventSession,
    messages: usize,
    resets: &[(StreamId, H2ErrorCode)],
) {
    let events = wire.events();
    assert_eq!(wire.log.count("ingress_error(1)"), 0, "{events:?}");
    assert_eq!(wire.log.count("ingress_error(connection)"), 0, "{events:?}");
    assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
    assert_eq!(wire.log.count("ingress_message(1)"), messages, "{events:?}");
    assert_eq!(wire.log.count("capacity_released(1)"), 1, "{events:?}");
    assert!(
        !events.iter().any(|event| event.starts_with("peer_reset")),
        "{events:?}"
    );
    assert_eq!(wire.frames().resets, resets, "{events:?}");
}

/// A valid final head carrying END_STREAM arrives after the caller dropped the
/// response source and before the owner poll takes that drop. The head is reported,
/// both directions are then complete, and cleanup retires the stream without a reset.
#[test]
fn upstream_a_dropped_response_source_does_not_reject_a_valid_head() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                dropped_source_then(context, DroppedSourceSetup::FinishedUpload, false, |wire| {
                    response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0))
                })
                .await;
            assert_dropped_source_outcome(&wire, 1, &[]);
        })
    });
}

/// Valid DATA carrying END_STREAM arrives for the same dropped source. The driver
/// returns the connection credit the bytes spent, which the run makes visible with
/// more than half the connection window, and cleanup still retires the stream
/// without a reset.
#[test]
fn upstream_a_dropped_response_source_does_not_reject_valid_data() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                dropped_source_then(context, DroppedSourceSetup::FinishedUpload, true, |wire| {
                    let body = vec![b'r'; 40_000];
                    let chunks: Vec<&[u8]> = body.chunks(16_384).collect();
                    let mut bytes = Vec::new();
                    for (index, chunk) in chunks.iter().enumerate() {
                        bytes.extend(peer_frame(
                            wire,
                            EgressFrame::Body {
                                stream: StreamId::new(1),
                                body: queue(chunk),
                                padding: None,
                                end_stream: index + 1 == chunks.len(),
                            },
                        ));
                    }
                    bytes
                })
                .await;
            assert_dropped_source_outcome(&wire, 1, &[]);
            let credit: u64 = wire
                .frames()
                .window_updates
                .iter()
                .filter(|(stream, _)| stream.is_unspecified())
                .map(|&(_, amount)| u64::from(amount))
                .sum();
            assert_eq!(credit, 40_000, "{:?}", wire.events());
        })
    });
}

/// Valid trailers end the response whose source the caller dropped. The driver
/// records that the wire ingress is complete, so cleanup retires the finished stream
/// without a reset.
#[test]
fn upstream_a_dropped_response_source_does_not_reject_valid_trailers() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                dropped_source_then(context, DroppedSourceSetup::FinishedUpload, true, |wire| {
                    let mut trailers = HttpHeaders::new();
                    trailers.add("grpc-status", "0");
                    peer_frame(
                        wire,
                        EgressFrame::Trailers {
                            stream: StreamId::new(1),
                            trailers: &trailers,
                        },
                    )
                })
                .await;
            assert_dropped_source_outcome(&wire, 1, &[]);
        })
    });
}

/// An empty DATA frame carrying END_STREAM goes straight to the end of the message,
/// so it reaches a dropped source only there. A finished upload then retires without
/// a reset.
#[test]
fn upstream_an_empty_end_stream_after_a_dropped_source_retires_a_finished_upload() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                dropped_source_then(context, DroppedSourceSetup::FinishedUpload, true, |_| {
                    raw_frame(FrameType::DATA, 0x1, 1, &[])
                })
                .await;
            assert_dropped_source_outcome(&wire, 1, &[]);
        })
    });
}

/// The same empty END_STREAM while the upload is still open leaves that upload for
/// the abandoned source's cleanup, which stops it with CANCEL. The driver does not
/// report an ingress error for the valid end of the response.
#[test]
fn upstream_an_empty_end_stream_after_a_dropped_source_cancels_an_open_upload() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire = dropped_source_then(context, DroppedSourceSetup::OpenUpload, true, |_| {
                raw_frame(FrameType::DATA, 0x1, 1, &[])
            })
            .await;
            assert_dropped_source_outcome(&wire, 1, &[(StreamId::new(1), H2ErrorCode::CANCEL)]);
            assert_eq!(wire.log.count("request_end(1)"), 0, "{:?}", wire.events());
        })
    });
}

/// Dropping a committed submission the caller never claimed selects its cancellation
/// and drops the held response source. A valid empty END_STREAM in the same turn
/// completes the wire ingress first, so cleanup reads both directions as complete and
/// retires the stream without the reset that the cancelled submission would
/// otherwise get.
#[test]
fn upstream_a_dropped_unclaimed_submission_retires_after_a_valid_end_stream() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire = dropped_source_then(context, DroppedSourceSetup::Unclaimed, true, |_| {
                raw_frame(FrameType::DATA, 0x1, 1, &[])
            })
            .await;
            assert_dropped_source_outcome(&wire, 1, &[]);
        })
    });
}

/// The driver records END_STREAM in its own stream state, so DATA after it keeps
/// its reset even with the response source gone. The valid end that came
/// first is not reported, and the late bytes are the stream's only ingress error.
#[test]
fn upstream_data_after_the_end_of_a_dropped_response_keeps_its_reset() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire = dropped_source_then(context, DroppedSourceSetup::OpenUpload, true, |wire| {
                let mut bytes = raw_frame(FrameType::DATA, 0x1, 1, &[]);
                bytes.extend(peer_frame(
                    wire,
                    EgressFrame::Body {
                        stream: StreamId::new(1),
                        body: queue(b"late"),
                        padding: None,
                        end_stream: false,
                    },
                ));
                bytes
            })
            .await;
            let events = wire.events();
            assert_eq!(wire.log.count("ingress_error(1)"), 1, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert_eq!(wire.log.count("capacity_released(1)"), 1, "{events:?}");
            assert_eq!(
                wire.frames().resets,
                [(StreamId::new(1), H2ErrorCode::STREAM_CLOSED)],
                "{events:?}"
            );
        })
    });
}

/// Trailers after END_STREAM keep their reset for the same reason DATA does.
#[test]
fn upstream_trailers_after_the_end_of_a_dropped_response_keep_their_reset() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire = dropped_source_then(context, DroppedSourceSetup::OpenUpload, true, |wire| {
                let mut bytes = raw_frame(FrameType::DATA, 0x1, 1, &[]);
                let mut trailers = HttpHeaders::new();
                trailers.add("grpc-status", "0");
                bytes.extend(peer_frame(
                    wire,
                    EgressFrame::Trailers {
                        stream: StreamId::new(1),
                        trailers: &trailers,
                    },
                ));
                bytes
            })
            .await;
            let events = wire.events();
            assert_eq!(wire.log.count("ingress_error(1)"), 1, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert_eq!(wire.log.count("capacity_released(1)"), 1, "{events:?}");
            assert_eq!(
                wire.frames().resets,
                [(StreamId::new(1), H2ErrorCode::STREAM_CLOSED)],
                "{events:?}"
            );
        })
    });
}

/// A caller that finishes a whole response and drops its source while the
/// upload stays open leaves the stream live. A head after END_STREAM then gets
/// the outcome that a live source gets: the driver reports its message and one
/// ingress error, and it resets the stream. That rejection covers the heads
/// that follow in the same read, so the driver does not report another message.
#[test]
fn upstream_late_heads_after_a_dropped_completed_response_report_one_ingress_error() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let (body, _probe) = Upload::new(0, 1).held();
                let (stream, mut source, control) =
                    submit(&wire, request_head(HttpMethod::Post, false, None), body).await;
                assert_eq!(stream, StreamId::new(1));
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                let mut response = source.read_header_event().await.unwrap();
                assert_eq!(response.headers_mut().status_code().unwrap(), 200);
                assert!(response.eom());
                settle().await;
                assert_eq!(
                    wire.log.count("request_end(1)"),
                    0,
                    "the upload stays open: {:?}",
                    wire.events()
                );
                let mut late = Vec::new();
                for _ in 0..3 {
                    late.extend(response_head(
                        &mut wire.peer,
                        StreamId::new(1),
                        200,
                        true,
                        Some(0),
                    ));
                }
                // The drop and the read land together, so the parse runs before
                // the owner poll that would clean the abandoned source up.
                drop(source);
                wire.data(late);
                until_event(&wire, "ingress_error(1)").await;
                settle().await;
                drop(control);
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the drained session closes cleanly");
            let events = wire.events();
            assert_eq!(wire.log.count("ingress_message(1)"), 2, "{events:?}");
            assert_eq!(wire.log.count("ingress_error(1)"), 1, "{events:?}");
            assert_eq!(wire.log.count("ingress_error(connection)"), 0, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert_eq!(wire.log.count("capacity_released(1)"), 1, "{events:?}");
            assert_eq!(wire.log.count("request_end(1)"), 0, "{events:?}");
            assert!(
                !events.iter().any(|event| event.starts_with("peer_reset")),
                "{events:?}"
            );
            assert_eq!(
                wire.frames().resets,
                [(StreamId::new(1), H2ErrorCode::INTERNAL_ERROR)],
                "{events:?}"
            );
        })
    });
}

/// The valid head that carries END_STREAM and a late head arrive in one read
/// for a dropped source whose upload already finished. The driver records the
/// end from the first head itself, so the late head gets the live-source
/// outcome here too, while the valid head that came first is not an error.
#[test]
fn upstream_a_late_head_in_the_read_that_ends_a_dropped_response_is_rejected() {
    run_on_worker(|context| {
        Box::pin(async move {
            let wire =
                dropped_source_then(context, DroppedSourceSetup::FinishedUpload, false, |wire| {
                    let mut bytes =
                        response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                    bytes.extend(response_head(
                        &mut wire.peer,
                        StreamId::new(1),
                        200,
                        true,
                        Some(0),
                    ));
                    bytes
                })
                .await;
            let events = wire.events();
            assert_eq!(wire.log.count("ingress_message(1)"), 2, "{events:?}");
            assert_eq!(wire.log.count("ingress_error(1)"), 1, "{events:?}");
            assert_eq!(wire.log.count("ingress_error(connection)"), 0, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert_eq!(wire.log.count("capacity_released(1)"), 1, "{events:?}");
            assert!(
                !events.iter().any(|event| event.starts_with("peer_reset")),
                "{events:?}"
            );
            assert_eq!(
                wire.frames().resets,
                [(StreamId::new(1), H2ErrorCode::INTERNAL_ERROR)],
                "{events:?}"
            );
        })
    });
}

/// One read carries a malformed head for a live stream and then a PING on a
/// stream, which fails the connection. Queueing the connection failure clears
/// the queued stream failure, but the driver already reported both, in wire
/// order.
#[test]
fn upstream_observer_reports_a_stream_and_connection_failure_in_one_parse() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let live = get(&wire).await;
                let mut bytes = malformed_response_head(&mut wire, 1);
                bytes.extend(raw_frame(FrameType::PING, 0, 1, &[0; 8]));
                wire.data(bytes);
                until_event(&wire, "connection_failed").await;
                drop(live);
                settle().await;
            });
            assert_eq!(
                run.expect_err("the protocol error fails the session")
                    .code(),
                HttpErrorCode::PROTOCOL_ERROR
            );
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "ingress_error(1)",
                        "ingress_error(connection)",
                        "connection_failed",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert_eq!(wire.log.count("ingress_error(1)"), 1, "{events:?}");
            assert_eq!(wire.log.count("ingress_error(connection)"), 1, "{events:?}");
        })
    });
}

/// A stream refused before its submitter takes the response names itself
/// in the release before delivery, its retirement, and the submission's
/// retirement after it, so an observer can keep the stream's evidence until
/// the submitter arrives and drop it after.
#[test]
fn upstream_observer_names_a_stream_released_before_delivery() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let submission = wire.handle.reserve_request().unwrap().submit(
                    request_head(HttpMethod::Get, true, None),
                    HttpSourceHolder::empty(),
                    CancellationToken::never(),
                );
                settle().await;
                assert_eq!(wire.frames().header_streams, [StreamId::new(1)]);
                let refused = reset(&mut wire, 1, H2ErrorCode::REFUSED_STREAM);
                wire.data(refused);
                until_event(&wire, "stream_retired(1)").await;
                assert!(
                    in_order(
                        &wire.events(),
                        &[
                            "capacity_released_before_delivery(1)",
                            "capacity_released(1)",
                            "stream_retired(1)",
                        ],
                    ),
                    "{:?}",
                    wire.events()
                );
                let error = submission.await.err().expect("the peer refused the stream");
                assert_eq!(error.code(), HttpErrorCode::REFUSED_STREAM);
                assert!(
                    in_order(
                        &wire.events(),
                        &[
                            "stream_retired(1)",
                            "released_submission_retired(1,ErrorTaken)"
                        ],
                    ),
                    "{:?}",
                    wire.events()
                );
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the finished session closes cleanly");
        })
    });
}

/// A malformed response head and a refusal of its stream in one read, while
/// the submitter has not taken the response: the peer bytes came first, so
/// the request stays processed, its committed response is delivered with
/// the ingress error, and the observer does not receive a peer reset. An
/// RST_STREAM(`REFUSED_STREAM`) and a GOAWAY whose last-stream-id is below
/// the stream behave the same.
#[test]
fn a_malformed_response_before_a_refusal_leaves_the_request_processed() {
    for goaway_refusal in [false, true] {
        run_on_worker(move |context| {
            Box::pin(async move {
                let (session, mut wire) = event_session(context, |_| {});
                let (run, ()) = futures::join!(session.run(), async {
                    wire.settings();
                    let submission = wire.handle.reserve_request().unwrap().submit(
                        request_head(HttpMethod::Get, true, None),
                        HttpSourceHolder::empty(),
                        CancellationToken::never(),
                    );
                    settle().await;
                    assert_eq!(wire.frames().header_streams, [StreamId::new(1)]);
                    let mut batch = server_duplicate_content_length_response();
                    batch.extend(if goaway_refusal {
                        goaway(&mut wire, 0, H2ErrorCode::NO_ERROR)
                    } else {
                        reset(&mut wire, 1, H2ErrorCode::REFUSED_STREAM)
                    });
                    wire.data(batch);
                    until_event(&wire, "ingress_error(1)").await;
                    settle().await;
                    assert!(
                        !submission.request_unprocessed(),
                        "the malformed response proves the peer processed the request"
                    );
                    assert_eq!(
                        wire.log.count("peer_reset(1,REFUSED_STREAM)"),
                        0,
                        "{:?}",
                        wire.events()
                    );
                    let (stream, mut source, control) = submission
                        .await
                        .expect("the committed response is delivered")
                        .into_source_parts();
                    assert_eq!(stream, StreamId::new(1));
                    assert!(!control.request_unprocessed());
                    let error = source
                        .read_header_event()
                        .await
                        .err()
                        .expect("the malformed response fails the source");
                    assert_eq!(error.code(), HttpErrorCode::PROTOCOL_ERROR);
                    drop((source, control));
                    if !goaway_refusal {
                        wire.handle.close_when_idle().unwrap();
                    }
                    settle().await;
                });
                run.expect("the finished session closes cleanly");
            })
        });
    }
}

/// Malformed heads for streams the driver does not hold -- a closed stream and many
/// fresh ids -- are not reported, so an observer does not accumulate an entry per id
/// and a future stream does not inherit a response it never received.
#[test]
fn upstream_observer_ignores_ingress_errors_of_unknown_streams() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let first = get(&wire).await;
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                until_event(&wire, "capacity_released(1)").await;
                drop(first);
                settle().await;
                let mut malformed = Vec::new();
                for stream in [1_u64, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 101, 10_001] {
                    let mut message = HttpMessage::new();
                    message.set_status_code(200).unwrap();
                    message
                        .headers_mut()
                        .add(HttpHeaderCode::ContentLength, b"100");
                    message
                        .headers_mut()
                        .add(HttpHeaderCode::ContentLength, b"200");
                    malformed.extend(peer_frame(
                        &mut wire,
                        EgressFrame::Headers {
                            stream: StreamId::new(stream),
                            message: &message,
                            end_stream: true,
                            extra_headers: None,
                        },
                    ));
                }
                wire.data(malformed);
                settle().await;
                assert!(
                    !wire
                        .events()
                        .iter()
                        .any(|event| event.starts_with("ingress_error")),
                    "an unknown stream does not get an observer entry: {:?}",
                    wire.events()
                );
                // Stream 3 was one of the fresh ids. It opens cleanly, and an
                // ingress error was not recorded against it before its response.
                let (stream, mut source, _control) = get(&wire).await;
                assert_eq!(stream, StreamId::new(3));
                let head = response_head(&mut wire.peer, stream, 200, true, Some(0));
                wire.data(head);
                let head = source.read_header_event().await.expect("the 200 head");
                assert_eq!(head.headers().response_status(), Some(200));
                until_event(&wire, "capacity_released(3)").await;
                assert_eq!(wire.log.count("ingress_error(3)"), 0, "{:?}", wire.events());
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the finished session closes cleanly");
        })
    });
}

/// An error GOAWAY is a connection ingress error, not a drain, and the GOAWAY itself is
/// reported before the failure it causes.
#[test]
fn upstream_observer_reports_an_error_goaway_as_a_failure() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let live = get(&wire).await;
                let error = goaway(&mut wire, 0, H2ErrorCode::INTERNAL_ERROR);
                wire.data(error);
                until_event(&wire, "connection_failed").await;
                drop(live);
                settle().await;
            });
            assert!(run.is_err());
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "peer_goaway(0)",
                        "peer_reset(1,REFUSED_STREAM)",
                        "ingress_error(connection)",
                        "connection_failed",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert!(
                !events
                    .iter()
                    .any(|event| event.starts_with("drain_started")),
                "{events:?}"
            );
        })
    });
}

/// EOF is reported after the bytes the read carried are parsed, in wire order, so a
/// reset in those bytes is a peer reset and not a transport failure that hides it. It
/// precedes the admission closing it causes. EOF is not a drain and not a connection
/// failure.
#[test]
fn upstream_observer_reports_eof_after_the_bytes_it_carried() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let live = get(&wire).await;
                let last = reset(&mut wire, 1, H2ErrorCode::CANCEL);
                wire.deliver(WireRead::Eof(last));
                until_event(&wire, "transport_eof").await;
                drop(live);
                settle().await;
            });
            run.expect("EOF after a reset stream closes cleanly");
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "peer_reset(1,CANCEL)",
                        "transport_eof",
                        "admission_closed",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert_eq!(wire.log.count("transport_eof"), 1, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert!(
                !events
                    .iter()
                    .any(|event| event.starts_with("drain_started")),
                "{events:?}"
            );
        })
    });
}

/// EOF carrying a complete head and then a truncated frame takes another turn to parse,
/// because the codec stops at the partial frame. The EOF still precedes the admission
/// closing and the incomplete stream failing, and the submission queued behind it does
/// not commit in between.
#[test]
fn upstream_observer_reports_truncated_eof_after_a_live_stream_in_wire_order() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let live = get(&wire).await;
                settle().await;
                let queued = wire.handle.reserve_request().unwrap().submit(
                    request_head(HttpMethod::Get, true, None),
                    HttpSourceHolder::empty(),
                    CancellationToken::never(),
                );
                let mut last = response_head(&mut wire.peer, StreamId::new(1), 103, false, None);
                last.extend_from_slice(&raw_frame(FrameType::PING, 0, 0, &[0; 8])[..12]);
                wire.deliver(WireRead::Eof(last));
                until_event(&wire, "transport_eof").await;
                let error = match queued.await {
                    Err(error) => error,
                    Ok(_) => panic!("the queued submission was committed after EOF"),
                };
                assert_eq!(error.code(), HttpErrorCode::TRANSPORT_EOF);
                drop(live);
                settle().await;
            });
            run.expect("EOF after a truncated frame closes cleanly");
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "ingress_message(1)",
                        "transport_eof",
                        "admission_closed",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert_eq!(wire.log.count("transport_eof"), 1, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert_eq!(
                wire.frames().header_streams,
                [StreamId::new(1)],
                "the queued request reached the wire"
            );
        })
    });
}

/// The same truncated EOF on an idle session, where the complete frame is a SETTINGS ACK
/// that does not produce egress: the session does not close idle in the turn that stops at the
/// partial frame, so the EOF and the admission closing it causes are still reported.
#[test]
fn upstream_observer_reports_truncated_eof_on_an_idle_session() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                settle().await;
                let mut last = raw_frame(FrameType::SETTINGS, 0x1, 0, &[]);
                last.extend_from_slice(&raw_frame(FrameType::PING, 0, 0, &[0; 8])[..12]);
                wire.deliver(WireRead::Eof(last));
                until_event(&wire, "transport_eof").await;
                settle().await;
            });
            run.expect("EOF after a truncated frame closes cleanly");
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &["transport_eof", "admission_closed", "session_destroyed"],
                ),
                "{events:?}"
            );
            assert_eq!(wire.log.count("transport_eof"), 1, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert!(
                !events
                    .iter()
                    .any(|event| event.starts_with("drain_started")),
                "{events:?}"
            );
            assert_eq!(wire.state.borrow().close, Some(FixtureClose::Closed));
        })
    });
}

/// An observer that panics on the EOF, or on the admission closing that follows it, is
/// contained without a drain: the session is already ending, so it does not report a
/// local drain or write a GOAWAY after the EOF.
#[test]
fn upstream_observer_panic_on_eof_does_not_drain_the_session() {
    run_on_worker(|context| {
        Box::pin(async move {
            for on_admission_closed in [false, true] {
                take_contained_panics();
                let (session, mut wire) = event_session(context.clone(), |_| {});
                let (run, ()) = futures::join!(session.run(), async {
                    wire.settings();
                    settle().await;
                    if on_admission_closed {
                        wire.log.panic_on_admission_closed.set(true);
                    } else {
                        wire.log.panic_on_eof.set(true);
                    }
                    wire.deliver(WireRead::Eof(Vec::new()));
                    settle().await;
                });
                run.expect("EOF closes cleanly after the observer panic");
                assert!(!take_contained_panics().is_empty());
                let events = wire.events();
                assert!(
                    in_order(
                        &events,
                        &["transport_eof", "admission_closed", "session_destroyed"],
                    ),
                    "{events:?}"
                );
                assert!(
                    !events
                        .iter()
                        .any(|event| event.starts_with("drain_started")),
                    "{events:?}"
                );
                assert!(wire.frames().goaways.is_empty(), "{events:?}");
            }
        })
    });
}

/// An observer callback cancels the session while an EOF read is being
/// parsed, either on the head the read carried or on the EOF itself. The
/// EOF is still reported in wire order, but the cancellation then decides
/// every outcome it reaches: the queued submission and both incomplete
/// streams fail with `CORO_CANCELLED`, rather than the first stream and the
/// queue taking `TRANSPORT_EOF` and the rest taking the cancellation.
#[test]
fn a_cancellation_during_an_eof_parse_fails_everything_it_reaches() {
    run_on_worker(|context| {
        Box::pin(async move {
            for on_eof in [false, true] {
                let (session, mut wire) = event_session(context.clone(), |_| {});
                // Weakly, since the admission a handle holds holds this observer.
                let handle = Rc::new(wire.handle.clone());
                *wire.log.handle.borrow_mut() = Some(Rc::downgrade(&handle));
                let (run, ()) = futures::join!(session.run(), async {
                    wire.settings();
                    let mut first = get(&wire).await;
                    let mut second = get(&wire).await;
                    assert_eq!((first.0, second.0), (StreamId::new(1), StreamId::new(3)));
                    settle().await;
                    // The submission is still queued when the driver next runs,
                    // so that turn reads and parses the EOF before it submits.
                    let queued = submit_get(&wire);
                    if on_eof {
                        wire.log.cancel_on_eof.set(true);
                    } else {
                        wire.log.cancel_on_message.set(true);
                    }
                    let head = response_head(&mut wire.peer, StreamId::new(1), 200, false, None);
                    wire.deliver(WireRead::Eof(head));
                    until_event(&wire, "admission_closed").await;
                    let error = queued.await.err().expect("the queued submission fails");
                    assert_eq!(
                        error.code(),
                        HttpErrorCode::CORO_CANCELLED,
                        "on_eof {on_eof}: {:?}",
                        wire.events()
                    );
                    for exchange in [&mut first, &mut second] {
                        let error = exchange
                            .1
                            .read_header_event()
                            .await
                            .err()
                            .expect("the cancellation fails the incomplete stream");
                        assert_eq!(
                            error.code(),
                            HttpErrorCode::CORO_CANCELLED,
                            "on_eof {on_eof}, stream {}: {:?}",
                            exchange.0.get(),
                            wire.events()
                        );
                    }
                    drop((first, second));
                    until_event(&wire, "session_destroyed").await;
                });
                assert_eq!(
                    run.expect_err("the cancellation ends the session").code(),
                    HttpErrorCode::CORO_CANCELLED,
                    "on_eof {on_eof}"
                );
                let events = wire.events();
                assert!(
                    in_order(
                        &events,
                        &[
                            "ingress_message(1)",
                            "transport_eof",
                            "connection_failed",
                            "admission_closed",
                            "stream_retired(1)",
                            "stream_retired(3)",
                            "session_destroyed",
                        ],
                    ),
                    "on_eof {on_eof}: {events:?}"
                );
                assert_eq!(wire.log.count("transport_eof"), 1, "{events:?}");
                assert_eq!(wire.log.count("connection_failed"), 1, "{events:?}");
                assert_eq!(wire.state.borrow().close, Some(FixtureClose::Reset));
            }
        })
    });
}

/// EOF arrives after a whole response while its upload is held, so the stream keeps
/// the run open. A `close_when_idle` in that window still reports its change, but it
/// does not turn the EOF into a local drain or write a GOAWAY. The upload then ends,
/// its stream retires and the run completes.
#[test]
fn close_when_idle_after_eof_does_not_drain_a_live_upstream_stream() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let gate = Arc::new(tokio::sync::Notify::new());
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let mut upload = Upload::new(4, 4);
                upload.gate = Some((0, Arc::clone(&gate)));
                let (body, _probe) = upload.held();
                let exchange =
                    submit(&wire, request_head(HttpMethod::Post, false, Some(4)), body).await;
                let completion = exchange.2.completion();
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                until_event(&wire, "ingress_message(1)").await;
                wire.deliver(WireRead::Eof(Vec::new()));
                until_event(&wire, "transport_eof").await;
                settle().await;
                assert!(
                    !wire.handle.is_finished(),
                    "the held upload keeps the run open"
                );
                assert!(
                    wire.handle.close_when_idle().unwrap(),
                    "the close still reports its change"
                );
                settle().await;
                let events = wire.events();
                assert!(
                    !events
                        .iter()
                        .any(|event| event.starts_with("drain_started")),
                    "{events:?}"
                );
                assert!(wire.frames().goaways.is_empty(), "{events:?}");
                assert!(!wire.handle.is_finished(), "the stream is still live");
                gate.notify_one();
                until_event(&wire, "request_end(1)").await;
                drop(exchange);
                assert_eq!(completion.wait().await, Ok(()));
                settle().await;
            });
            run.expect("EOF closes cleanly once the stream retires");
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "transport_eof",
                        "admission_closed",
                        "capacity_released(1)",
                        "request_end(1)",
                        "session_destroyed",
                    ],
                ),
                "{events:?}"
            );
            assert!(
                !events
                    .iter()
                    .any(|event| event.starts_with("drain_started")),
                "{events:?}"
            );
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert!(wire.frames().goaways.is_empty(), "{events:?}");
        })
    });
}

/// A session dropped unrun is finished when its observer takes `session_destroyed`, and
/// a handle that survives it keeps reporting that.
#[test]
fn an_unrun_upstream_session_is_finished_when_it_is_destroyed() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, wire) = event_session(context, |_| {});
            // Weakly, since the admission a handle holds holds this observer.
            let handle = Rc::new(wire.handle.clone());
            *wire.log.handle.borrow_mut() = Some(Rc::downgrade(&handle));
            drop(session);
            assert_eq!(wire.log.finished_when_destroyed.get(), Some(true));
            assert!(wire.handle.is_finished());
            assert_eq!(
                wire.log.count("session_destroyed"),
                1,
                "{:?}",
                wire.events()
            );
        })
    });
}

/// A transport read error fails the connection once, whatever drain preceded it.
#[test]
fn upstream_observer_reports_a_transport_failure_after_a_drain() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let live = get(&wire).await;
                wire.handle.close_when_idle().unwrap();
                until_event(&wire, "drain_started(Local)").await;
                wire.deliver(WireRead::Error(HttpErrorCode::TRANSPORT_READ_ERROR));
                until_event(&wire, "connection_failed").await;
                drop(live);
                settle().await;
            });
            assert!(run.is_err());
            let events = wire.events();
            assert!(
                in_order(
                    &events,
                    &[
                        "drain_started(Local)",
                        "connection_failed",
                        "session_destroyed"
                    ],
                ),
                "{events:?}"
            );
            assert_eq!(wire.log.count("connection_failed"), 1, "{events:?}");
            assert_eq!(wire.log.count("ingress_error(connection)"), 0, "{events:?}");
        })
    });
}

/// An observer that panics on a response head is contained and drains the session, as a
/// panic on a capacity callback does; the response itself still arrives.
#[test]
fn upstream_observer_panic_on_a_message_drains_the_session() {
    run_on_worker(|context| {
        Box::pin(async move {
            take_contained_panics();
            let (session, mut wire) = event_session(context, |_| {});
            wire.log.panic_on_message.set(true);
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let mut exchange = get(&wire).await;
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                let mut response = exchange.1.read_header_event().await.unwrap();
                assert_eq!(response.headers_mut().status_code().unwrap(), 200);
                until_event(&wire, "drain_started(Local)").await;
                drop(exchange);
                settle().await;
            });
            run.expect("the panic drain closes cleanly");
            assert!(!take_contained_panics().is_empty());
        })
    });
}

/// A read idle timeout drains with its own kind, which a caller counting local and peer
/// drains leaves out. Admission is already closed inside `drain_started`, as it is for
/// a caller's drain and a peer GOAWAY, so the callback cannot reserve a request.
#[test]
fn upstream_observer_reports_an_idle_timeout_drain() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |options| {
                options.io.read_timeout = Duration::from_secs(30);
            });
            // Weakly, since the admission a handle holds holds this observer.
            let handle = Rc::new(wire.handle.clone());
            *wire.log.handle.borrow_mut() = Some(Rc::downgrade(&handle));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                settle().await;
                host.advance(Duration::from_secs(30));
                settle().await;
            });
            run.expect("an idle drain closes cleanly");
            assert_eq!(
                wire.log.admission_closed_when_drain_started.get(),
                Some(true),
                "{:?}",
                wire.events()
            );
            assert!(
                in_order(
                    &wire.events(),
                    &[
                        "admission_closed",
                        "drain_started(IdleTimeout)",
                        "session_destroyed"
                    ],
                ),
                "{:?}",
                wire.events()
            );
        })
    });
}

fn ping_requests(wire: &EventSession) -> Vec<u64> {
    wire.frames().ping_requests
}

/// Answers the last probe with its own token.
fn ack_probe(wire: &mut EventSession) {
    let token = *ping_requests(wire).last().expect("a probe went out");
    let reply = peer_frame(wire, EgressFrame::PingReply { data: token });
    wire.data(reply);
}

fn peer_ping(wire: &mut EventSession, token: u64) {
    let ping = peer_frame(wire, EgressFrame::PingRequest { data: Some(token) });
    wire.data(ping);
}

/// Ingress arms the interval, a matching acknowledgement arms it again, and other ingress
/// and an acknowledgement of another token do not extend an outstanding probe. The timeout
/// drops the connection with a reset, does not write a GOAWAY, fails the live stream with
/// the probe error and reports the timeout once.
#[test]
fn upstream_ping_probes_run_on_ingress_and_drop_an_unanswered_peer() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let mut exchange = get(&wire).await;
                settle().await;
                host.advance(PROBE_INTERVAL - Duration::from_millis(1));
                settle().await;
                assert!(ping_requests(&wire).is_empty(), "the probe came early");
                host.advance(Duration::from_millis(1));
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1);
                // An acknowledgement of another token and a peer PING leave it outstanding.
                let stray = peer_frame(&mut wire, EgressFrame::PingReply { data: u64::MAX });
                wire.data(stray);
                settle().await;
                host.advance(PROBE_TIMEOUT - Duration::from_millis(1));
                peer_ping(&mut wire, 7);
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 0);
                // The matching acknowledgement, read in the turn the timeout fires in, wins.
                host.advance(Duration::from_millis(1));
                ack_probe(&mut wire);
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 0, "{:?}", wire.events());
                host.advance(PROBE_INTERVAL - Duration::from_millis(1));
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1, "the next probe came early");
                host.advance(Duration::from_millis(1));
                settle().await;
                let tokens = ping_requests(&wire);
                assert_eq!(tokens.len(), 2);
                assert_ne!(tokens[0], tokens[1], "each probe carries its own token");
                host.advance(PROBE_TIMEOUT);
                settle().await;
                let error = match exchange.1.read_header_event().await {
                    Err(error) => error,
                    Ok(_) => panic!("the drop fails the live stream"),
                };
                assert_eq!(error.code(), HttpErrorCode::DROPPED);
                assert!(is_ping_probe_timeout(&error), "{error:?}");
                drop(exchange);
                settle().await;
            });
            let error = run.expect_err("the probe timeout drops the session");
            assert!(is_ping_probe_timeout(&error), "{error:?}");
            assert_eq!(wire.state.borrow().close, Some(FixtureClose::Reset));
            assert!(wire.frames().goaways.is_empty(), "a drop writes no GOAWAY");
            let events = wire.events();
            assert_eq!(wire.log.count("ping_timeout"), 1, "{events:?}");
            assert!(
                in_order(
                    &events,
                    &["ping_timeout", "connection_failed", "session_destroyed"],
                ),
                "{events:?}"
            );
        })
    });
}

/// With the interval extended on ingress, bytes read partway through it start it
/// again, so an idle session that keeps receiving bytes from its peer is not probed.
/// A probe that does go out does not hold a drain open.
#[test]
fn upstream_ping_probe_interval_restarts_on_ingress() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                settle().await;
                host.advance(PROBE_INTERVAL - Duration::from_secs(1));
                peer_ping(&mut wire, 7);
                settle().await;
                host.advance(PROBE_INTERVAL - Duration::from_millis(1));
                settle().await;
                assert!(ping_requests(&wire).is_empty(), "ingress did not extend");
                host.advance(Duration::from_millis(1));
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1);
                // The outstanding probe does not keep an idle drained session alive.
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the drained idle session closes with a probe outstanding");
            assert_eq!(wire.log.count("ping_timeout"), 0);
        })
    });
}

/// An immediate probe goes out when the session starts, before any ingress or transaction,
/// and its acknowledgement arms the ordinary interval.
#[test]
fn upstream_ping_probe_can_go_out_at_the_start() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, true)));
            let (run, ()) = futures::join!(session.run(), async {
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1, "no immediate probe");
                wire.settings();
                ack_probe(&mut wire);
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 2);
                ack_probe(&mut wire);
                settle().await;
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the answered session closes cleanly");
            assert_eq!(wire.log.count("ping_timeout"), 0);
        })
    });
}

/// Without ingress extension, only a transaction runs the probes: a reservation starts
/// them, dropping the last reservation stops them, and the last stream finishing cancels
/// a probe already outstanding.
#[test]
fn upstream_ping_probes_follow_transactions_without_ingress_extension() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(false, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                settle().await;
                host.advance(PROBE_INTERVAL * 3);
                settle().await;
                assert!(ping_requests(&wire).is_empty(), "ingress armed a probe");
                let reservation = wire.handle.reserve_request().unwrap();
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1, "the reservation armed none");
                ack_probe(&mut wire);
                settle().await;
                drop(reservation);
                settle().await;
                host.advance(PROBE_INTERVAL * 3);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1, "the interval outlived it");
                let exchange = get(&wire).await;
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 2);
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                drop(exchange);
                settle().await;
                host.advance(PROBE_TIMEOUT + PROBE_INTERVAL * 3);
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 0, "{:?}", wire.events());
                assert_eq!(ping_requests(&wire).len(), 2);
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the session closes cleanly");
        })
    });
}

/// A zero interval disables the probes however the rest is set: it does not send a probe,
/// take a timer slot or make a host sleep, as a zero driver timeout does not.
#[test]
fn disabled_upstream_ping_probes_take_no_timer() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let wheel = context.host().wheel_timer().is_some();
            let disabled = PingProbeConfig {
                interval: Duration::ZERO,
                timeout: PROBE_TIMEOUT,
                extend_interval_on_ingress: true,
                immediate: true,
            };
            let (session, mut wire) = event_session(context, with_probes(disabled));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let exchange = get(&wire).await;
                settle().await;
                host.advance(PROBE_INTERVAL * 10);
                settle().await;
                assert!(ping_requests(&wire).is_empty());
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                drop(exchange);
                settle().await;
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the session closes cleanly");
            assert_eq!(host.sleeps(), 0, "disabled probes made a host sleep");
            if wheel {
                let stats = host.wheel_stats();
                assert_eq!(stats.scheduled, 0);
                assert_eq!(stats.live_slots, 0);
            }
        })
    });
}

/// A probe timeout resets a transport whose write is held and fails its streams at once;
/// the held native write is still joined before the run ends.
#[test]
fn upstream_ping_probe_timeout_resets_a_held_write() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let gate = Arc::new(tokio::sync::Notify::new());
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let mut exchange = get(&wire).await;
                settle().await;
                wire.state.borrow_mut().hold_write = Some(Arc::clone(&gate));
                peer_ping(&mut wire, 7);
                settle().await;
                assert!(
                    wire.state.borrow().held_write_started,
                    "the PING reply write is held"
                );
                host.advance(PROBE_INTERVAL);
                settle().await;
                host.advance(PROBE_TIMEOUT);
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 1, "{:?}", wire.events());
                assert_eq!(wire.state.borrow().close, Some(FixtureClose::Reset));
                assert!(
                    !wire.handle.is_finished(),
                    "the held write is not joined yet"
                );
                // The stream fails at once, while the native write is still held.
                let error = match exchange.1.read_header_event().await {
                    Err(error) => error,
                    Ok(_) => panic!("the drop fails the live stream"),
                };
                assert_eq!(error.code(), HttpErrorCode::DROPPED);
                assert!(is_ping_probe_timeout(&error), "{error:?}");
                assert!(
                    !wire.handle.is_finished(),
                    "the held write is not joined yet"
                );
                drop(exchange);
                gate.notify_one();
                settle().await;
            });
            let error = run.expect_err("the probe timeout drops the session");
            assert!(is_ping_probe_timeout(&error), "{error:?}");
        })
    });
}

/// Probes keep running while a failed connection's GOAWAY is held, so the timeout resets
/// a transport that would otherwise wait on that write. The run keeps the first error.
#[test]
fn upstream_ping_probe_timeout_resets_a_failed_connection_and_keeps_its_error() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let gate = Arc::new(tokio::sync::Notify::new());
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let exchange = get(&wire).await;
                settle().await;
                wire.state.borrow_mut().hold_write = Some(Arc::clone(&gate));
                wire.data(raw_frame(FrameType::PING, 0, 1, &[0; 8]));
                settle().await;
                assert_eq!(
                    wire.log.count("connection_failed"),
                    1,
                    "{:?}",
                    wire.events()
                );
                assert!(
                    wire.state.borrow().held_write_started,
                    "the failure GOAWAY write is held"
                );
                host.advance(PROBE_INTERVAL);
                settle().await;
                host.advance(PROBE_TIMEOUT);
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 1, "{:?}", wire.events());
                assert_eq!(wire.state.borrow().close, Some(FixtureClose::Reset));
                drop(exchange);
                gate.notify_one();
                settle().await;
            });
            let error = run.expect_err("the protocol error ends the session");
            assert_eq!(error.code(), HttpErrorCode::PROTOCOL_ERROR, "{error:?}");
            assert_eq!(wire.log.count("connection_failed"), 1);
        })
    });
}

/// A failed connection's held GOAWAY completes before the probe timeout that an
/// interval expiry armed while the write was held. That expiry leaves the timer
/// running, but it does not queue a wire PING behind the GOAWAY: the read is
/// cancelled, so an acknowledgement could not be processed, and the peer reads
/// the GOAWAY and then the FIN.
#[test]
fn upstream_ping_probe_expiry_does_not_write_behind_a_fatal_goaway() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let gate = Arc::new(tokio::sync::Notify::new());
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let exchange = get(&wire).await;
                settle().await;
                wire.state.borrow_mut().hold_write = Some(Arc::clone(&gate));
                wire.data(raw_frame(FrameType::PING, 0, 1, &[0; 8]));
                settle().await;
                assert_eq!(
                    wire.log.count("connection_failed"),
                    1,
                    "{:?}",
                    wire.events()
                );
                assert!(
                    wire.state.borrow().held_write_started,
                    "the failure GOAWAY write is held"
                );
                host.advance(PROBE_INTERVAL);
                settle().await;
                // The GOAWAY write finishes inside the probe timeout.
                gate.notify_one();
                settle().await;
                drop(exchange);
                settle().await;
            });
            let error = run.expect_err("the protocol error ends the session");
            assert_eq!(error.code(), HttpErrorCode::PROTOCOL_ERROR, "{error:?}");
            assert_eq!(wire.frames().goaways.len(), 1, "{:?}", wire.events());
            assert!(
                ping_requests(&wire).is_empty(),
                "a PING reached the wire behind the fatal GOAWAY"
            );
            assert_eq!(wire.state.borrow().close, Some(FixtureClose::Closed));
            assert_eq!(wire.log.count("ping_timeout"), 0, "{:?}", wire.events());
            assert_eq!(wire.log.count("connection_failed"), 1);
        })
    });
}

/// The peer's EOF arrives with its SETTINGS in the first turn of a session that
/// probes immediately. The complete frames are parsed first, and the probes stop
/// there: the session closes cleanly and does not write a PING that could not be
/// acknowledged, time one out, or report a connection failure.
#[test]
fn upstream_ping_probes_do_not_start_when_the_peer_ends_at_once() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, true)));
            let settings = arming_origin_settings(&mut wire.peer);
            wire.deliver(WireRead::Eof(settings));
            let (run, ()) = futures::join!(session.run(), async {
                settle().await;
                host.advance(PROBE_INTERVAL + PROBE_TIMEOUT);
                settle().await;
            });
            run.expect("immediate EOF closes cleanly");
            let events = wire.events();
            assert!(
                ping_requests(&wire).is_empty(),
                "a PING went out after transport_eof: {events:?}"
            );
            assert_eq!(wire.log.count("ping_timeout"), 0, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert!(
                in_order(
                    &events,
                    &["transport_eof", "admission_closed", "session_destroyed"],
                ),
                "{events:?}"
            );
            assert_eq!(wire.state.borrow().close, Some(FixtureClose::Closed));
        })
    });
}

/// The peer's EOF lands in the same turn as a probe timer firing, first with the
/// interval due and then with an outstanding probe's timeout due. The EOF beats
/// both: the interval does not write a PING after `transport_eof`, and the timeout
/// does not reset a connection that the EOF already ended cleanly.
#[test]
fn upstream_peer_eof_beats_a_probe_timer_firing_in_its_turn() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            for outstanding in [false, true] {
                let (session, mut wire) =
                    event_session(context.clone(), with_probes(probes(true, false)));
                let (run, ()) = futures::join!(session.run(), async {
                    wire.settings();
                    let exchange = get(&wire).await;
                    settle().await;
                    if outstanding {
                        host.advance(PROBE_INTERVAL);
                        settle().await;
                        assert_eq!(ping_requests(&wire).len(), 1);
                        host.advance(PROBE_TIMEOUT);
                    } else {
                        host.advance(PROBE_INTERVAL);
                    }
                    wire.deliver(WireRead::Eof(Vec::new()));
                    settle().await;
                    drop(exchange);
                    settle().await;
                });
                run.expect("EOF closes cleanly in the timer's turn");
                let events = wire.events();
                assert_eq!(
                    ping_requests(&wire).len(),
                    usize::from(outstanding),
                    "a PING went out after transport_eof: {events:?}"
                );
                assert_eq!(wire.log.count("ping_timeout"), 0, "{events:?}");
                assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
                assert!(
                    in_order(
                        &events,
                        &["transport_eof", "admission_closed", "session_destroyed"],
                    ),
                    "{events:?}"
                );
                assert_eq!(wire.state.borrow().close, Some(FixtureClose::Closed));
            }
        })
    });
}

/// An observer callback runs synchronously during a parse, and it can cancel
/// the session through a weak handle. When `ingress_message` does that in the
/// turn an outstanding probe's timeout fires in, the cancellation is the
/// connection's error: the probe does not time out, and the live stream fails
/// with `CORO_CANCELLED`.
#[test]
fn upstream_cancellation_from_an_observer_callback_beats_a_probe_timeout() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            // Weakly, since the admission a handle holds holds this observer.
            let handle = Rc::new(wire.handle.clone());
            *wire.log.handle.borrow_mut() = Some(Rc::downgrade(&handle));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let mut exchange = get(&wire).await;
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1, "a probe is outstanding");
                host.advance(PROBE_TIMEOUT - Duration::from_millis(1));
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 0, "{:?}", wire.events());
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, false, None);
                wire.log.cancel_on_message.set(true);
                // The timeout and the head land together, so the driver reads
                // and parses the head in the turn the timeout fires in.
                host.advance(Duration::from_millis(1));
                wire.data(head);
                settle().await;
                let error = exchange
                    .1
                    .read_header_event()
                    .await
                    .err()
                    .expect("the cancellation fails the live stream");
                assert_eq!(
                    error.code(),
                    HttpErrorCode::CORO_CANCELLED,
                    "{:?}",
                    wire.events()
                );
                drop(exchange);
                settle().await;
            });
            assert_eq!(
                run.expect_err("the cancellation ends the session").code(),
                HttpErrorCode::CORO_CANCELLED
            );
            let events = wire.events();
            assert_eq!(wire.log.count("ping_timeout"), 0, "{events:?}");
            assert_eq!(wire.log.count("ingress_message(1)"), 1, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 1, "{events:?}");
            assert_eq!(ping_requests(&wire).len(), 1, "{events:?}");
            assert_eq!(wire.state.borrow().close, Some(FixtureClose::Reset));
        })
    });
}

/// A whole response and then EOF leave a held upload keeping the run open, with
/// probes on. That half-closed stream can stay live for a long time, but its peer
/// cannot acknowledge a PING, so the interval and timeout passing during the hold
/// do not write one, reset the transport, or fail the connection. The upload ends
/// normally and the run closes cleanly.
#[test]
fn upstream_ping_probes_stay_off_a_held_upload_after_eof() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let gate = Arc::new(tokio::sync::Notify::new());
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let mut upload = Upload::new(4, 4);
                upload.gate = Some((0, Arc::clone(&gate)));
                let (body, _probe) = upload.held();
                let exchange =
                    submit(&wire, request_head(HttpMethod::Post, false, Some(4)), body).await;
                let completion = exchange.2.completion();
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                until_event(&wire, "ingress_message(1)").await;
                wire.deliver(WireRead::Eof(Vec::new()));
                until_event(&wire, "transport_eof").await;
                settle().await;
                assert!(
                    !wire.handle.is_finished(),
                    "the held upload keeps the run open"
                );
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert!(
                    ping_requests(&wire).is_empty(),
                    "a PING went out after transport_eof: {:?}",
                    wire.events()
                );
                host.advance(PROBE_TIMEOUT);
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 0, "{:?}", wire.events());
                assert_eq!(
                    wire.log.count("connection_failed"),
                    0,
                    "{:?}",
                    wire.events()
                );
                assert!(
                    !wire.handle.is_finished(),
                    "the held upload keeps the run open"
                );
                gate.notify_one();
                until_event(&wire, "request_end(1)").await;
                drop(exchange);
                assert_eq!(completion.wait().await, Ok(()));
                settle().await;
            });
            run.expect("EOF closes cleanly once the stream retires");
            let events = wire.events();
            assert!(ping_requests(&wire).is_empty(), "{events:?}");
            assert_eq!(wire.log.count("ping_timeout"), 0, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 0, "{events:?}");
            assert!(wire.frames().goaways.is_empty(), "{events:?}");
            assert_eq!(wire.state.borrow().close, Some(FixtureClose::Closed));
        })
    });
}

/// A nonzero interval with a zero timeout is refused when the session is built.
#[test]
fn upstream_ping_probes_refuse_a_zero_timeout() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (wire, _state, _readable) = Wire::new();
            let mut config = options(context, wire);
            config.http2.ping_probes = Some(PingProbeConfig {
                interval: PROBE_INTERVAL,
                timeout: Duration::ZERO,
                ..PingProbeConfig::default()
            });
            let error = match OwnedH2UpstreamSession::new(config) {
                Err(error) => error,
                Ok(_) => panic!("a zero probe timeout was accepted"),
            };
            assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
        })
    });
}

/// A draining session with a live stream keeps probing, so a tunnel left open by a drain
/// still finds a dead peer. With ingress extension, the last stream finishing cancels an
/// outstanding probe, and later ingress arms the interval again.
#[test]
fn upstream_ping_probes_run_through_a_drain_and_stop_at_the_last_stream() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let exchange = get(&wire).await;
                settle().await;
                wire.handle.close_when_idle().unwrap();
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(
                    ping_requests(&wire).len(),
                    1,
                    "the drain stopped the probes"
                );
                ack_probe(&mut wire);
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 2);
                // The last stream finishes with that probe outstanding.
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                drop(exchange);
                settle().await;
            });
            run.expect("the drained session closes when its stream finishes");
            assert_eq!(wire.log.count("ping_timeout"), 0);
        })
    });
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let exchange = get(&wire).await;
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1);
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                drop(exchange);
                settle().await;
                host.advance(PROBE_TIMEOUT + PROBE_INTERVAL * 3);
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 0, "{:?}", wire.events());
                assert_eq!(
                    ping_requests(&wire).len(),
                    1,
                    "an idle session kept probing"
                );
                peer_ping(&mut wire, 7);
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 2, "ingress did not rearm");
                ack_probe(&mut wire);
                settle().await;
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the session closes cleanly");
        })
    });
}

/// A GOAWAY after a local drain is still reported, the drain only the first, and a
/// cancellation after it still fails the connection once.
#[test]
fn upstream_observer_reports_a_goaway_after_a_drain_and_a_cancellation() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let live = get(&wire).await;
                wire.handle.close_when_idle().unwrap();
                until_event(&wire, "drain_started(Local)").await;
                let peer = goaway(&mut wire, 1, H2ErrorCode::NO_ERROR);
                wire.data(peer);
                until_event(&wire, "peer_goaway(1)").await;
                wire.handle.cancel();
                drop(live);
                settle().await;
            });
            assert_eq!(
                run.expect_err("the cancellation ends the session").code(),
                HttpErrorCode::CORO_CANCELLED
            );
            let events = wire.events();
            assert_eq!(wire.log.count("drain_started(Local)"), 1, "{events:?}");
            assert_eq!(wire.log.count("drain_started(PeerGoaway)"), 0, "{events:?}");
            assert_eq!(wire.log.count("connection_failed"), 1, "{events:?}");
            assert_eq!(wire.log.count("session_destroyed"), 1, "{events:?}");
        })
    });
}

/// The first transaction restarts an interval that ingress armed, so its probe goes out
/// one interval after the reservation, not at the deadline the interval already had. A
/// probe already outstanding keeps its own deadline when the first transaction starts.
#[test]
fn upstream_ping_probe_interval_restarts_at_the_first_transaction() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                settle().await;
                host.advance(PROBE_INTERVAL / 2);
                let reservation = wire.handle.reserve_request().unwrap();
                settle().await;
                // The deadline ingress armed passes without a probe.
                host.advance(PROBE_INTERVAL / 2);
                settle().await;
                assert!(
                    ping_requests(&wire).is_empty(),
                    "the probe kept the old deadline"
                );
                host.advance(PROBE_INTERVAL / 2 - Duration::from_millis(1));
                settle().await;
                assert!(ping_requests(&wire).is_empty(), "the probe came early");
                host.advance(Duration::from_millis(1));
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1);
                ack_probe(&mut wire);
                settle().await;
                drop(reservation);
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the answered session closes cleanly");
            assert_eq!(wire.log.count("ping_timeout"), 0);
        })
    });
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1);
                host.advance(PROBE_TIMEOUT / 2);
                let reservation = wire.handle.reserve_request().unwrap();
                settle().await;
                host.advance(PROBE_TIMEOUT / 2 - Duration::from_millis(1));
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 0, "{:?}", wire.events());
                host.advance(Duration::from_millis(1));
                settle().await;
                assert_eq!(
                    wire.log.count("ping_timeout"),
                    1,
                    "the reservation moved the outstanding probe: {:?}",
                    wire.events()
                );
                drop(reservation);
                settle().await;
            });
            let error = run.expect_err("the probe timeout drops the session");
            assert!(is_ping_probe_timeout(&error), "{error:?}");
        })
    });
}

/// A second committed transaction neither restarts nor postpones the interval the
/// first one armed, and the first stream retiring first does not cancel the probe
/// that is already outstanding: the open stream still takes its timeout on the
/// probe's original deadline.
#[test]
fn upstream_ping_probes_follow_overlapping_committed_transactions() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(false, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let first = get(&wire).await;
                assert_eq!(first.0, StreamId::new(1));
                let completion = first.2.completion();
                settle().await;
                host.advance(PROBE_INTERVAL / 2);
                let mut second = get(&wire).await;
                assert_eq!(second.0, StreamId::new(3));
                settle().await;
                host.advance(PROBE_INTERVAL / 2 - Duration::from_millis(1));
                settle().await;
                assert!(ping_requests(&wire).is_empty(), "the probe came early");
                host.advance(Duration::from_millis(1));
                settle().await;
                assert_eq!(
                    ping_requests(&wire).len(),
                    1,
                    "the second transaction moved the first interval"
                );
                let head = response_head(&mut wire.peer, StreamId::new(1), 200, true, Some(0));
                wire.data(head);
                drop(first);
                assert_eq!(completion.wait().await, Ok(()));
                assert_eq!(wire.handle.admitted_streams(), 1);
                host.advance(PROBE_TIMEOUT - Duration::from_millis(1));
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 0, "{:?}", wire.events());
                host.advance(Duration::from_millis(1));
                settle().await;
                assert_eq!(
                    wire.log.count("ping_timeout"),
                    1,
                    "the first stream retiring lost the outstanding probe: {:?}",
                    wire.events()
                );
                let error = match second.1.read_header_event().await {
                    Err(error) => error,
                    Ok(_) => panic!("the drop fails the open stream"),
                };
                assert_eq!(error.code(), HttpErrorCode::DROPPED);
                assert!(is_ping_probe_timeout(&error), "{error:?}");
                drop(second);
                settle().await;
            });
            let error = run.expect_err("the probe timeout drops the session");
            assert!(is_ping_probe_timeout(&error), "{error:?}");
            assert_eq!(wire.log.count("ping_timeout"), 1);
        })
    });
}

/// An acknowledgement of another token and other ingress leave an outstanding probe on
/// its original deadline: with the matching acknowledgement withheld, the timeout
/// still lands there.
#[test]
fn upstream_ping_probe_timeout_keeps_its_deadline_through_other_ingress() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(true, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let exchange = get(&wire).await;
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1);
                let stray = peer_frame(&mut wire, EgressFrame::PingReply { data: u64::MAX });
                wire.data(stray);
                settle().await;
                host.advance(PROBE_TIMEOUT - Duration::from_millis(1));
                peer_ping(&mut wire, 7);
                settle().await;
                assert_eq!(wire.log.count("ping_timeout"), 0, "{:?}", wire.events());
                host.advance(Duration::from_millis(1));
                settle().await;
                assert_eq!(
                    wire.log.count("ping_timeout"),
                    1,
                    "other ingress extended the probe: {:?}",
                    wire.events()
                );
                drop(exchange);
                settle().await;
            });
            let error = run.expect_err("the probe timeout drops the session");
            assert!(is_ping_probe_timeout(&error), "{error:?}");
        })
    });
}

/// The host clock panics when the first reservation arms the probes. The panic reaches
/// the caller, and the reservation it interrupted does not leave its admission slot or
/// its transaction behind: with ingress extension off, a later reservation probes and
/// stops as an ordinary first transaction does.
#[test]
fn a_panicking_host_clock_does_not_leak_the_reservation_that_armed_the_probes() {
    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(false, false)));
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                settle().await;
                let capacity = wire.handle.available_capacity();
                host.panic_on_next_now();
                let panic = catch_unwind(AssertUnwindSafe(|| {
                    let _ = wire.handle.reserve_request();
                }))
                .expect_err("the clock's panic reaches the caller");
                assert_eq!(panic.downcast_ref::<&str>(), Some(&"the host clock panics"));
                assert_eq!(wire.handle.available_capacity(), capacity);
                assert_eq!(wire.handle.admitted_streams(), 0);
                assert!(!wire.handle.has_outstanding_requests());
                settle().await;
                host.advance(PROBE_INTERVAL * 3);
                settle().await;
                assert!(
                    ping_requests(&wire).is_empty(),
                    "the interrupted transaction kept probing"
                );
                let reservation = wire.handle.reserve_request().unwrap();
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1, "probing did not restart");
                ack_probe(&mut wire);
                settle().await;
                drop(reservation);
                settle().await;
                host.advance(PROBE_INTERVAL * 3);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1, "the probes did not stop");
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the session closes cleanly");
            assert_eq!(wire.log.count("ping_timeout"), 0);
        })
    });
}

/// The driver's waker panics when the first reservation arms the probes and wakes it.
/// The panic reaches the caller, and the reservation it interrupted does not leave its
/// admission slot or its transaction behind: the session does not probe, and a later
/// reservation probes and stops as an ordinary first transaction does.
#[test]
fn a_panicking_driver_waker_does_not_leak_the_reservation_that_armed_the_probes() {
    struct ArmedWake {
        delegate: Waker,
        armed: Arc<std::sync::atomic::AtomicBool>,
    }

    impl std::task::Wake for ArmedWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            if self.armed.swap(false, Ordering::SeqCst) {
                panic!("the driver waker panics");
            }
            self.delegate.wake_by_ref();
        }
    }

    super::owned::on_both_hosts(|host, context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, with_probes(probes(false, false)));
            let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let wake_armed = Arc::clone(&armed);
            let mut run = Box::pin(session.run());
            let driven = poll_fn(move |context| {
                let waker = Waker::from(Arc::new(ArmedWake {
                    delegate: context.waker().clone(),
                    armed: Arc::clone(&wake_armed),
                }));
                run.as_mut().poll(&mut Context::from_waker(&waker))
            });
            let (run, ()) = futures::join!(driven, async {
                wire.settings();
                settle().await;
                let capacity = wire.handle.available_capacity();
                armed.store(true, Ordering::SeqCst);
                let panic = catch_unwind(AssertUnwindSafe(|| {
                    let _ = wire.handle.reserve_request();
                }))
                .expect_err("the waker's panic reaches the caller");
                assert_eq!(
                    panic.downcast_ref::<&str>(),
                    Some(&"the driver waker panics")
                );
                assert!(!armed.load(Ordering::SeqCst));
                assert_eq!(wire.handle.available_capacity(), capacity);
                assert_eq!(wire.handle.admitted_streams(), 0);
                assert!(!wire.handle.has_outstanding_requests());
                settle().await;
                host.advance(PROBE_INTERVAL * 3);
                settle().await;
                assert!(
                    ping_requests(&wire).is_empty(),
                    "the interrupted transaction kept probing"
                );
                let reservation = wire.handle.reserve_request().unwrap();
                settle().await;
                host.advance(PROBE_INTERVAL);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1);
                ack_probe(&mut wire);
                settle().await;
                drop(reservation);
                settle().await;
                host.advance(PROBE_INTERVAL * 3);
                settle().await;
                assert_eq!(ping_requests(&wire).len(), 1, "the probes did not stop");
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the session closes cleanly");
            assert_eq!(wire.log.count("ping_timeout"), 0);
        })
    });
}
