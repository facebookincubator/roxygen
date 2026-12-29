/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! An in-memory transport for the session tests: a connection whose streams record what the
//! session sent and did to them, and a pull sink with a set allowance.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Wake;
use std::task::Waker;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use mvfstr_driver::SinkError;
use mvfstr_proto::AppCode;
use mvfstr_proto::BufQueue;
use mvfstr_proto::CreditDue;
use mvfstr_proto::DatagramError;
use mvfstr_proto::Dir;
use mvfstr_proto::OpenError;
use mvfstr_proto::SendError;
use mvfstr_proto::SendOrder;
use mvfstr_proto::Side;
use mvfstr_proto::StreamError;
use mvfstr_proto::StreamId;
use mvfstr_proto::TlsFailure;
use mvfstr_proto::datagram::datagram_frame_len;

use crate::transport::DatagramPullSink;
use crate::transport::PullSink;
use crate::transport::SessionWake;
use crate::transport::Transport;
use crate::transport::TransportStream;

/// One stream of the fake connection.
#[derive(Debug)]
pub(crate) struct FakeStream {
    /// Received bytes not yet consumed.
    pub(crate) readable: BufQueue,
    /// Whether the peer's FIN arrived with every byte before it, which puts the receive half in
    /// Data Recvd. `TransportStream::peer_finished` reads false once STOP_SENDING was requested.
    pub(crate) peer_finished: bool,
    /// Bytes consumed so far: the credit returned.
    pub(crate) consumed: u64,
    /// The bytes `FakeConn::receive_bytes` queued last.
    pub(crate) received: Option<Bytes>,
    /// Whether `received` was the only handle to its bytes right after each `consume` that left
    /// nothing readable, which is when a transport frees or reuses the memory of the bytes.
    pub(crate) unique_at_consume: Vec<bool>,
    /// Bytes the session sent, through `send` or the pull sink.
    pub(crate) sent: Vec<u8>,
    /// The end in `sent` of each entry a harness pull staged, in order. The bytes after the last
    /// one count as one entry.
    pub(crate) entry_ends: Vec<u64>,
    pub(crate) finished: bool,
    pub(crate) reset: Option<u64>,
    /// The offset the session tracks for a `Progress` edge, until a reset cancels it.
    pub(crate) tracked: Option<u64>,
    pub(crate) stop_sending: Option<u64>,
    pub(crate) order: Option<SendOrder>,
    /// The code of the peer's STOP_SENDING, after which sends fail.
    pub(crate) peer_stopped: Option<u64>,
    /// The bytes `send` takes at most, per call.
    pub(crate) send_window: usize,
    /// The bytes `send_parts_within` takes before the stream's allowance runs out.
    pub(crate) capacity: usize,
    /// The allowance computations the session requested: `send_capacity` calls. A
    /// `send_parts_within` call carries an allowance and computes none.
    pub(crate) computations: Cell<usize>,
    /// The offset below which the peer acknowledged every byte, as a test sets it.
    pub(crate) acked: u64,
    /// How many times the producer was woken through the stream.
    pub(crate) producer_wakes: usize,
    /// The final size of the receive half that the transport reports once the stream is reaped,
    /// as a test sets it.
    pub(crate) final_size: Option<u64>,
    /// Whether the staged bytes and FIN are still unacknowledged, as in mvfstr's Data Sent.
    /// `reset` does not consult it: it allows a reset after the FIN either way.
    pub(crate) in_flight: bool,
}

impl FakeStream {
    fn new() -> Self {
        Self {
            readable: BufQueue::new(usize::MAX),
            peer_finished: false,
            consumed: 0,
            received: None,
            unique_at_consume: Vec::new(),
            sent: Vec::new(),
            entry_ends: Vec::new(),
            finished: false,
            reset: None,
            tracked: None,
            stop_sending: None,
            order: None,
            peer_stopped: None,
            send_window: usize::MAX,
            capacity: usize::MAX,
            computations: Cell::new(0),
            acked: 0,
            producer_wakes: 0,
            final_size: None,
            in_flight: false,
        }
    }

    fn check_send(&self) -> Result<(), SendError> {
        if let Some(code) = self.peer_stopped {
            return Err(SendError::Stopped {
                code: AppCode::from_u64(code),
            });
        }
        if self.finished || self.reset.is_some() {
            return Err(SendError::Ended);
        }
        Ok(())
    }
}

/// How the harness delivers the Opened, Readable and Finished edges of what a peer sends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DataEdges {
    /// Each edge on its own, as before the session turns coalescing on.
    Separate,
    /// Only the first of the edges each arrival makes pending, as a connection that takes a
    /// stream's pending data edges as one.
    Coalesced,
}

/// A datagram the session queued.
#[derive(Debug)]
pub(crate) struct FakeDatagram {
    pub(crate) parts: Vec<Bytes>,
    pub(crate) order: SendOrder,
    pub(crate) expiry: Option<Instant>,
}

/// The fake connection.
pub(crate) struct FakeConn {
    pub(crate) now: Instant,
    pub(crate) streams: BTreeMap<StreamId, FakeStream>,
    /// The session's calls of `coalesce_data_edges`.
    pub(crate) coalesce_requests: usize,
    /// How the harness delivers the data edges of what the peer sends, whatever
    /// `coalesce_requests` is, so that a test chooses the edges the session handles.
    pub(crate) data_edges: DataEdges,
    /// The side of the session, whose streams it opens. A server by default.
    pub(crate) side: Side,
    pub(crate) next_uni: u64,
    /// The unidirectional streams the peer permits the session to open.
    pub(crate) uni_limit: u64,
    pub(crate) next_bi: u64,
    /// The bidirectional streams the peer permits the session to open.
    pub(crate) bi_limit: u64,
    /// The opens that the peer's stream limit refused.
    pub(crate) open_refusals: usize,
    /// The ALPN protocol the handshake negotiated.
    pub(crate) alpn: Option<Vec<u8>>,
    /// The TLS error that made this endpoint close the connection.
    pub(crate) local_tls_error: Option<TlsFailure>,
    /// The send window of the unidirectional streams the session opens.
    pub(crate) uni_send_window: usize,
    pub(crate) closed: Option<u64>,
    pub(crate) shutdown: bool,
    /// Session wakes delivered through the connection handle.
    pub(crate) session_wakes: Arc<AtomicUsize>,
    /// How many of the next handle wakes are dropped, as by a full command queue.
    pub(crate) drop_wakes: Arc<AtomicUsize>,
    pub(crate) stream_wakes: Arc<Mutex<Vec<StreamId>>>,
    /// The wakers `stream_waker` created.
    pub(crate) stream_wakers: Cell<usize>,
    /// Received datagrams not yet read by the session.
    pub(crate) datagrams: VecDeque<Bytes>,
    /// The longest datagram the peer's transport takes.
    pub(crate) max_datagram_size: usize,
    /// Datagram waker firings.
    pub(crate) datagram_wakes: Arc<AtomicUsize>,
    /// The peer's max_datagram_frame_size transport parameter: by default 65535, as WebTransport
    /// clients send.
    pub(crate) peer_max_datagram_frame_size: u64,
    /// The newest RTT sample.
    pub(crate) rtt: Duration,
    /// The smoothed RTT.
    pub(crate) smoothed_rtt: Duration,
    /// The bidirectional streams the connection lets the client open in all.
    pub(crate) granted_bidi: u64,
    /// The datagrams the session queued through `send_datagram`.
    pub(crate) sent_datagrams: Vec<FakeDatagram>,
    /// The readable bytes of a stream that does not exist.
    empty: BufQueue,
}

impl FakeConn {
    pub(crate) fn new() -> Self {
        Self {
            now: Instant::now(),
            streams: BTreeMap::new(),
            coalesce_requests: 0,
            data_edges: DataEdges::Separate,
            side: Side::Server,
            next_uni: 0,
            uni_limit: 100,
            next_bi: 0,
            bi_limit: 100,
            open_refusals: 0,
            alpn: Some(b"h3".to_vec()),
            local_tls_error: None,
            uni_send_window: usize::MAX,
            closed: None,
            shutdown: false,
            session_wakes: Arc::new(AtomicUsize::new(0)),
            drop_wakes: Arc::new(AtomicUsize::new(0)),
            stream_wakes: Arc::new(Mutex::new(Vec::new())),
            stream_wakers: Cell::new(0),
            datagrams: VecDeque::new(),
            max_datagram_size: 1200,
            datagram_wakes: Arc::new(AtomicUsize::new(0)),
            peer_max_datagram_frame_size: 65535,
            rtt: Duration::from_millis(20),
            smoothed_rtt: Duration::from_millis(30),
            granted_bidi: 1000,
            sent_datagrams: Vec::new(),
            empty: BufQueue::new(0),
        }
    }

    /// Returns the stream, which must exist.
    pub(crate) fn get(&mut self, id: StreamId) -> &mut FakeStream {
        self.streams.get_mut(&id).expect("the stream exists")
    }

    /// Opens a peer stream, if new, and appends received bytes to it, unless the session sent
    /// STOP_SENDING, after which ingress is dropped.
    pub(crate) fn receive(&mut self, id: StreamId, bytes: &[u8]) {
        let stream = self.streams.entry(id).or_insert_with(FakeStream::new);
        if !bytes.is_empty() && stream.stop_sending.is_none() {
            stream
                .readable
                .push_bytes(Bytes::copy_from_slice(bytes))
                .expect("the queue is unbounded");
        }
    }

    /// Receives as `receive` does, but queues `bytes` without a copy and keeps a handle to them
    /// in `received`, which each later `consume` of the stream checks.
    pub(crate) fn receive_bytes(&mut self, id: StreamId, bytes: Bytes) {
        let stream = self.streams.entry(id).or_insert_with(FakeStream::new);
        if !bytes.is_empty() && stream.stop_sending.is_none() {
            stream
                .readable
                .push_bytes(bytes.clone())
                .expect("the queue is unbounded");
            stream.received = Some(bytes);
        }
    }

    pub(crate) fn session_wakes(&self) -> usize {
        self.session_wakes.load(Ordering::SeqCst)
    }

    /// Returns the streams whose wakers fired since the last call.
    pub(crate) fn take_stream_wakes(&self) -> Vec<StreamId> {
        std::mem::take(&mut *self.stream_wakes.lock().unwrap())
    }

    pub(crate) fn stream_waker_for(&self, id: StreamId) -> Waker {
        Waker::from(Arc::new(StreamWake {
            id,
            wakes: Arc::clone(&self.stream_wakes),
        }))
    }
}

struct StreamWake {
    id: StreamId,
    wakes: Arc<Mutex<Vec<StreamId>>>,
}

impl Wake for StreamWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.lock().unwrap().push(self.id);
    }
}

/// A connection handle that counts the wakes it delivers and drops as many as `drop_wakes` holds.
#[derive(Debug, Default)]
pub(crate) struct FakeHandle {
    pub(crate) wakes: Arc<AtomicUsize>,
    pub(crate) drop_wakes: Arc<AtomicUsize>,
}

impl SessionWake for FakeHandle {
    fn wake(&self) -> bool {
        let dropping = self.drop_wakes.load(Ordering::SeqCst);
        if dropping > 0 {
            self.drop_wakes.store(dropping - 1, Ordering::SeqCst);
            return false;
        }
        self.wakes.fetch_add(1, Ordering::SeqCst);
        true
    }
}

impl Transport for FakeConn {
    type Stream<'a> = &'a mut FakeStream;

    fn now(&self) -> Instant {
        self.now
    }

    fn alpn(&self) -> Option<&[u8]> {
        self.alpn.as_deref()
    }

    fn open_uni(&mut self, order: SendOrder) -> Result<StreamId, OpenError> {
        if self.closed.is_some() || self.shutdown {
            return Err(OpenError::Closed);
        }
        if self.next_uni >= self.uni_limit {
            self.open_refusals += 1;
            return Err(OpenError::StreamLimit);
        }
        let id = StreamId::new(self.side, Dir::Uni, self.next_uni).unwrap();
        self.next_uni += 1;
        let mut stream = FakeStream::new();
        stream.order = Some(order);
        stream.send_window = self.uni_send_window;
        self.streams.insert(id, stream);
        Ok(id)
    }

    fn openable_bi(&self) -> u64 {
        if self.closed.is_some() || self.shutdown {
            return 0;
        }
        self.bi_limit.saturating_sub(self.next_bi)
    }

    fn local_tls_error(&self) -> Option<&TlsFailure> {
        self.local_tls_error.as_ref()
    }

    fn open_bi(&mut self, order: SendOrder) -> Result<StreamId, OpenError> {
        if self.closed.is_some() || self.shutdown {
            return Err(OpenError::Closed);
        }
        if self.next_bi >= self.bi_limit {
            self.open_refusals += 1;
            return Err(OpenError::StreamLimit);
        }
        let id = StreamId::new(self.side, Dir::Bi, self.next_bi).unwrap();
        self.next_bi += 1;
        let mut stream = FakeStream::new();
        stream.order = Some(order);
        self.streams.insert(id, stream);
        Ok(id)
    }

    fn stream(&mut self, id: StreamId) -> Result<&mut FakeStream, StreamError> {
        self.streams.get_mut(&id).ok_or(StreamError::Closed)
    }

    fn readable(&self, id: StreamId) -> &BufQueue {
        self.streams
            .get(&id)
            .map_or(&self.empty, |stream| &stream.readable)
    }

    fn peer_finished(&self, id: StreamId) -> bool {
        self.streams
            .get(&id)
            .is_some_and(|stream| stream.peer_finished)
    }

    fn acked_end(&self, id: StreamId) -> u64 {
        self.streams.get(&id).map_or(0, |stream| stream.acked)
    }

    fn sent_end(&self, id: StreamId) -> u64 {
        self.streams
            .get(&id)
            .map_or(0, |stream| stream.sent.len() as u64)
    }

    /// The bytes sent from the oldest entry not wholly acknowledged on, a partly acknowledged
    /// entry counting whole, as mvfstr's send buffer counts them.
    fn buffered(&self, id: StreamId) -> usize {
        self.streams.get(&id).map_or(0, |stream| {
            let sent = stream.sent.len() as u64;
            let released = stream
                .entry_ends
                .iter()
                .copied()
                .chain([sent])
                .filter(|&end| end <= stream.acked)
                .max()
                .unwrap_or(0);
            (sent - released) as usize
        })
    }

    fn reaped_final_size(&self, id: StreamId) -> Option<u64> {
        self.streams.get(&id).and_then(|stream| stream.final_size)
    }

    fn stream_waker(&self, id: StreamId) -> Waker {
        self.stream_wakers.set(self.stream_wakers.get() + 1);
        self.stream_waker_for(id)
    }

    fn peer_max_datagram_frame_size(&self) -> u64 {
        self.peer_max_datagram_frame_size
    }

    fn latest_rtt(&self) -> Duration {
        self.rtt
    }

    fn smoothed_rtt(&self) -> Duration {
        self.smoothed_rtt
    }

    fn granted_bidi_streams(&self) -> u64 {
        self.granted_bidi
    }

    fn send_datagram(
        &mut self,
        parts: &[Bytes],
        order: SendOrder,
        expiry: Option<Instant>,
    ) -> Result<(), DatagramError> {
        self.sent_datagrams.push(FakeDatagram {
            parts: parts.to_vec(),
            order,
            expiry,
        });
        Ok(())
    }

    fn session_handle(&self) -> Box<dyn SessionWake> {
        Box::new(FakeHandle {
            wakes: Arc::clone(&self.session_wakes),
            drop_wakes: Arc::clone(&self.drop_wakes),
        })
    }

    fn coalesce_data_edges(&mut self) {
        self.coalesce_requests += 1;
    }

    fn read_datagram(&mut self) -> Option<Bytes> {
        self.datagrams.pop_front()
    }

    fn max_datagram_size(&self) -> usize {
        self.max_datagram_size
    }

    fn datagram_waker(&self) -> Waker {
        Waker::from(Arc::new(DatagramWake {
            wakes: Arc::clone(&self.datagram_wakes),
        }))
    }

    fn close(&mut self, code: AppCode, _reason: Bytes) {
        if self.closed.is_none() {
            self.closed = Some(code.0.into_inner());
        }
    }

    fn shutdown(&mut self) {
        self.shutdown = true;
    }
}

impl TransportStream for &mut FakeStream {
    fn readable(&self) -> &BufQueue {
        &self.readable
    }

    fn peer_finished(&self) -> bool {
        self.peer_finished && self.stop_sending.is_none()
    }

    fn consume(&mut self, n: usize) -> Result<CreditDue, StreamError> {
        if n > self.readable.chain_length() {
            return Err(StreamError::BeyondReadable);
        }
        self.readable.trim_start(n).unwrap();
        self.consumed += n as u64;
        if self.readable.is_empty()
            && let Some(received) = &self.received
        {
            self.unique_at_consume.push(received.is_unique());
        }
        Ok(CreditDue::NotDue)
    }

    fn send(&mut self, data: &mut Bytes) -> Result<usize, SendError> {
        self.check_send()?;
        let take = data.len().min(self.send_window);
        self.sent.extend_from_slice(&data.split_to(take));
        Ok(take)
    }

    fn send_capacity(&self) -> usize {
        self.computations.set(self.computations.get() + 1);
        if self.check_send().is_err() {
            0
        } else {
            self.capacity
        }
    }

    fn send_parts_within(
        &mut self,
        allowance: &mut usize,
        header: Bytes,
        shared: Bytes,
    ) -> Result<(), SendError> {
        let fresh = if self.check_send().is_err() {
            0
        } else {
            self.capacity
        };
        assert_eq!(*allowance, fresh, "the carried allowance went stale");
        self.check_send()?;
        let len = header.len() + shared.len();
        if len > *allowance {
            return Err(SendError::OverAllowance);
        }
        self.capacity -= len;
        *allowance -= len;
        self.sent.extend_from_slice(&header);
        self.sent.extend_from_slice(&shared);
        Ok(())
    }

    fn finish(&mut self) -> Result<(), SendError> {
        self.check_send()?;
        self.finished = true;
        Ok(())
    }

    /// Resets the send half, which a staged FIN does not prevent (Data Sent).
    fn reset(&mut self, code: AppCode) -> Result<(), SendError> {
        if self.reset.is_some() {
            return Err(SendError::Ended);
        }
        self.reset = Some(code.0.into_inner());
        self.tracked = None;
        Ok(())
    }

    fn track(&mut self, offset: u64) -> Result<(), SendError> {
        if let Some(code) = self.peer_stopped {
            return Err(SendError::Stopped {
                code: AppCode::from_u64(code),
            });
        }
        if self.reset.is_some() {
            return Err(SendError::Ended);
        }
        self.tracked = Some(offset);
        Ok(())
    }

    fn wake_producer(&mut self) {
        self.producer_wakes += 1;
    }

    /// Stops the receive half and drops its readable bytes, unless every byte up to the FIN has
    /// arrived (Data Recvd): then the bytes stay readable, and only consuming them ends the half.
    fn stop_sending(&mut self, code: AppCode) -> Result<(), StreamError> {
        if self.stop_sending.is_some() || self.peer_finished {
            return Err(StreamError::ReceiveEnded);
        }
        self.stop_sending = Some(code.0.into_inner());
        let left = self.readable.chain_length();
        self.readable.trim_start(left).unwrap();
        Ok(())
    }

    fn set_order(&mut self, order: SendOrder) {
        self.order = Some(order);
    }
}

struct DatagramWake {
    wakes: Arc<AtomicUsize>,
}

impl Wake for DatagramWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

/// A datagram sink with a set longest datagram and allowance. Like the driver's sink, it charges
/// each datagram its DATAGRAM frame's length, and records the datagrams it took.
#[derive(Debug)]
pub(crate) struct FakeDatagramSink {
    pub(crate) max_size: usize,
    pub(crate) allowance: usize,
    pub(crate) pushed: Vec<Bytes>,
    /// The wire order of each datagram taken.
    pub(crate) orders: Vec<SendOrder>,
    /// The parts of each datagram taken.
    pub(crate) parts: Vec<usize>,
    /// The error every push fails with, if any.
    pub(crate) refusal: Option<DatagramError>,
}

impl FakeDatagramSink {
    pub(crate) fn new(max_size: usize, allowance: usize) -> Self {
        Self {
            max_size,
            allowance,
            pushed: Vec::new(),
            orders: Vec::new(),
            parts: Vec::new(),
            refusal: None,
        }
    }
}

impl DatagramPullSink for FakeDatagramSink {
    fn max_size(&self) -> usize {
        self.max_size
    }

    fn allowance(&self) -> usize {
        self.allowance
    }

    fn push_parts(
        &mut self,
        parts: &[Bytes],
        order: SendOrder,
        _expiry: Option<Instant>,
    ) -> Result<(), DatagramError> {
        if let Some(error) = self.refusal {
            return Err(error);
        }
        let len: usize = parts.iter().map(Bytes::len).sum();
        let frame = datagram_frame_len(len);
        if frame > self.allowance {
            return Err(DatagramError::OverAllowance);
        }
        if len > self.max_size {
            return Err(DatagramError::TooLarge);
        }
        self.allowance -= frame;
        self.pushed.push(Bytes::from(parts.concat()));
        self.orders.push(order);
        self.parts.push(parts.len());
        Ok(())
    }
}

/// A pull sink with a set allowance.
#[derive(Debug)]
pub(crate) struct FakeSink {
    /// The time of the pull.
    pub(crate) now: Instant,
    pub(crate) allowance: usize,
    pub(crate) pushed: Vec<u8>,
    /// The `push` calls that staged their bytes.
    pub(crate) pushes: usize,
    /// The `push_parts` calls, with the length of each shared payload.
    pub(crate) parts: Vec<usize>,
    /// The length of each entry staged, when a test records them: a push stages one, and
    /// `push_parts` one for each part that is not empty.
    pub(crate) entries: Option<Vec<usize>>,
    /// The pushes the allowance refused, each of which has mvfstr mark the stream `Writable` once
    /// it has room.
    pub(crate) refused: usize,
    pub(crate) finished: bool,
    pub(crate) closed: bool,
}

impl FakeSink {
    pub(crate) fn new(allowance: usize) -> Self {
        Self {
            now: Instant::now(),
            allowance,
            pushed: Vec::new(),
            pushes: 0,
            parts: Vec::new(),
            entries: None,
            refused: 0,
            finished: false,
            closed: false,
        }
    }

    /// Records the entries of lengths `lens` that are not empty, if the test records entries.
    fn record(&mut self, lens: &[usize]) {
        if let Some(entries) = self.entries.as_mut() {
            entries.extend(lens.iter().copied().filter(|&len| len > 0));
        }
    }

    fn check(&mut self, len: usize) -> Result<(), SinkError> {
        if self.closed || self.finished {
            return Err(SinkError::Closed);
        }
        if len > self.allowance {
            self.refused += 1;
            return Err(SinkError::OverAllowance);
        }
        Ok(())
    }
}

impl PullSink for FakeSink {
    fn now(&self) -> Instant {
        self.now
    }

    fn allowance(&self) -> usize {
        if self.closed || self.finished {
            0
        } else {
            self.allowance
        }
    }

    fn push(&mut self, data: Bytes) -> Result<(), SinkError> {
        self.check(data.len())?;
        self.allowance -= data.len();
        self.pushed.extend_from_slice(&data);
        self.pushes += 1;
        self.record(&[data.len()]);
        Ok(())
    }

    fn push_parts(&mut self, header: Bytes, shared: Bytes) -> Result<(), SinkError> {
        self.check(header.len() + shared.len())?;
        self.allowance -= header.len() + shared.len();
        self.pushed.extend_from_slice(&header);
        self.pushed.extend_from_slice(&shared);
        self.parts.push(shared.len());
        self.record(&[header.len(), shared.len()]);
        Ok(())
    }

    fn finish(&mut self) -> Result<(), SinkError> {
        if self.closed || self.finished {
            return Err(SinkError::Closed);
        }
        self.finished = true;
        Ok(())
    }
}

/// A conversion from `u64` to an application code, for the fake's stream operations.
trait FromU64 {
    fn from_u64(code: u64) -> Self;
}

impl FromU64 for AppCode {
    fn from_u64(code: u64) -> Self {
        AppCode(mvfstr_proto::VarInt::from_u64(code).unwrap())
    }
}
