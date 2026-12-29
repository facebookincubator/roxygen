/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The transport seam: exactly the connection, stream and pull-sink operations the session uses.
//!
//! The session is written against these traits; the driver's [`Conn`], [`StreamMut`] and
//! [`SendSink`] implement them, and the tests implement them in memory. [`StreamSink`] stages a
//! response through a stream outside the driver's pull step. Dispatch is static, except for the
//! session handle, which other threads hold as a trait object as they would a `Waker`.

use std::cell::Cell;
use std::fmt::Debug;
use std::task::Waker;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use mvfstr_driver::Conn;
use mvfstr_driver::ConnHandle;
use mvfstr_driver::DatagramSink;
use mvfstr_driver::SendSink;
use mvfstr_driver::SinkError;
use mvfstr_proto::AppCode;
use mvfstr_proto::BufQueue;
use mvfstr_proto::Connection;
use mvfstr_proto::CreditDue;
use mvfstr_proto::DatagramError;
use mvfstr_proto::Dir;
use mvfstr_proto::OpenError;
use mvfstr_proto::SendError;
use mvfstr_proto::SendOrder;
use mvfstr_proto::StreamError;
use mvfstr_proto::StreamId;
use mvfstr_proto::StreamMut;
use mvfstr_proto::TlsFailure;

/// The connection operations of the session.
pub(crate) trait Transport {
    type Stream<'a>: TransportStream
    where
        Self: 'a;

    /// Returns the time the driver read when the current phase began.
    fn now(&self) -> Instant;

    /// Returns the ALPN protocol the handshake negotiated, if any.
    fn alpn(&self) -> Option<&[u8]>;

    /// Opens a unidirectional stream at `order` in the wire order.
    fn open_uni(&mut self, order: SendOrder) -> Result<StreamId, OpenError>;

    /// Opens a bidirectional stream at `order` in the wire order.
    fn open_bi(&mut self, order: SendOrder) -> Result<StreamId, OpenError>;

    /// Returns how many more bidirectional streams `open_bi` would open now: the peer's limit less
    /// the streams opened, or 0 once the connection is closing.
    fn openable_bi(&self) -> u64;

    /// Returns the TLS error that made this endpoint close the connection, if one did.
    fn local_tls_error(&self) -> Option<&TlsFailure>;

    /// Gives mutable access to an open stream.
    fn stream(&mut self, id: StreamId) -> Result<Self::Stream<'_>, StreamError>;

    /// Returns the in-order received bytes of stream `id` not yet consumed, none for a stream
    /// without a receive half here.
    fn readable(&self, id: StreamId) -> &BufQueue;

    /// Returns the final size of stream `id`'s receive half once the stream's `Closed` edge has
    /// reaped it, while the transport keeps it.
    fn reaped_final_size(&self, id: StreamId) -> Option<u64>;

    /// Returns whether the peer's FIN arrived on stream `id` with every byte before it, false for
    /// a stream that is not open.
    fn peer_finished(&self, id: StreamId) -> bool;

    /// Returns the offset below which the peer has acknowledged every byte of stream `id`, zero
    /// without a send half.
    fn acked_end(&self, id: StreamId) -> u64;

    /// Returns the offset after the highest byte sent on stream `id`, zero without a send half.
    fn sent_end(&self, id: StreamId) -> u64;

    /// Returns the bytes stream `id`'s send buffer pins: staged bytes and every entry from the
    /// oldest one not yet wholly acknowledged on; zero without a send half.
    fn buffered(&self, id: StreamId) -> usize;

    /// Returns a waker that puts stream `id` back on the pull-ready list.
    fn stream_waker(&self, id: StreamId) -> Waker;

    /// Returns the peer's max_datagram_frame_size (RFC 9221), 0 while it takes no DATAGRAM frame
    /// or its transport parameters have not arrived.
    fn peer_max_datagram_frame_size(&self) -> u64;

    /// Returns the newest RTT sample, zero before the first.
    fn latest_rtt(&self) -> Duration;

    /// Returns the smoothed RTT (RFC 9002), the initial RTT before the first sample.
    fn smoothed_rtt(&self) -> Duration;

    /// Returns how many bidirectional streams the connection lets the client open in all: the
    /// highest stream limit it advertised.
    fn granted_bidi_streams(&self) -> u64;

    /// Queues a datagram whose data is `parts` in order, to be sent at `order` in the wire order
    /// and dropped unsent once `expiry` passes. It queues all of it, the parts uncopied, or fails
    /// without queuing any of it.
    fn send_datagram(
        &mut self,
        parts: &[Bytes],
        order: SendOrder,
        expiry: Option<Instant>,
    ) -> Result<(), DatagramError>;

    /// Returns a handle, usable from any thread, that makes the driver run the session's
    /// `poll_session`.
    fn session_handle(&self) -> Box<dyn SessionWake>;

    /// Makes the connection take each stream's pending data edges as one, from the next edge on.
    fn coalesce_data_edges(&mut self);

    /// Takes the oldest received datagram not yet read, if any.
    fn read_datagram(&mut self) -> Option<Bytes>;

    /// Returns the longest datagram the connection takes, or 0 while the peer does not take
    /// DATAGRAM frames with data.
    fn max_datagram_size(&self) -> usize;

    /// Returns a waker that makes the driver poll the session's datagrams.
    fn datagram_waker(&self) -> Waker;

    /// Closes the connection with an application CONNECTION_CLOSE.
    fn close(&mut self, code: AppCode, reason: Bytes);

    /// Stops accepting new streams and lets open ones finish.
    fn shutdown(&mut self);
}

/// A handle that brings the driver to the session's `poll_session`, from any thread.
pub(crate) trait SessionWake: Debug + Send + Sync + 'static {
    /// Requests the wake. Returns false if it was dropped, as a `ConnHandle` wake is when the
    /// driver's command queue is full.
    fn wake(&self) -> bool;
}

/// The stream operations of the session.
pub(crate) trait TransportStream {
    /// Returns the in-order received bytes not yet consumed.
    fn readable(&self) -> &BufQueue;

    /// Returns whether the peer's FIN arrived with every byte before it. It can be true before the
    /// stream's `Finished` edge is delivered, and with coalesced data edges the FIN can come with
    /// an edge of another kind, without a `Finished` edge of its own.
    fn peer_finished(&self) -> bool;

    /// Consumes `n` readable bytes and returns their flow-control credit.
    fn consume(&mut self, n: usize) -> Result<CreditDue, StreamError>;

    /// Stages the longest prefix of `data` the allowance accepts.
    fn send(&mut self, data: &mut Bytes) -> Result<usize, SendError>;

    /// Returns how many bytes the stream accepts now.
    fn send_capacity(&self) -> usize;

    /// Stages a frame header and a shared payload without copying the payload, against
    /// `allowance`, the stream's allowance as read earlier in the same poll, and takes the staged
    /// bytes off it. It stages both or fails without staging either, leaving `allowance`
    /// unchanged. Only this stream may stage between the read and the call.
    fn send_parts_within(
        &mut self,
        allowance: &mut usize,
        header: Bytes,
        shared: Bytes,
    ) -> Result<(), SendError>;

    /// Ends the send half after the staged bytes.
    fn finish(&mut self) -> Result<(), SendError>;

    /// Abandons the send half with RESET_STREAM.
    fn reset(&mut self, code: AppCode) -> Result<(), SendError>;

    /// Tracks `offset`, for a `Progress` edge once the peer has acknowledged every byte below it.
    /// The FIN counts as the byte at the final size.
    fn track(&mut self, offset: u64) -> Result<(), SendError>;

    /// Puts the stream on the pull-ready list, as firing its waker does.
    fn wake_producer(&mut self);

    /// Sends STOP_SENDING to the peer and drops further ingress.
    fn stop_sending(&mut self, code: AppCode) -> Result<(), StreamError>;

    /// Moves the stream to a new place in the wire order.
    fn set_order(&mut self, order: SendOrder);
}

/// The pull sink a response's frames are staged through.
pub(crate) trait PullSink {
    /// Returns the time the driver read when the current phase began.
    fn now(&self) -> Instant;

    /// Returns how many bytes the stream accepts now.
    fn allowance(&self) -> usize;

    /// Stages all of `data`, or fails without staging any of it.
    fn push(&mut self, data: Bytes) -> Result<(), SinkError>;

    /// Stages a frame header and a shared payload without copying the payload. It stages both or
    /// fails without staging either.
    fn push_parts(&mut self, header: Bytes, shared: Bytes) -> Result<(), SinkError>;

    /// Ends the stream after the staged bytes.
    fn finish(&mut self) -> Result<(), SinkError>;
}

/// The sink a session's datagram poll queues datagrams through.
pub(crate) trait DatagramPullSink {
    /// Returns the longest datagram the connection takes now, or 0 while the peer does not take
    /// datagrams.
    fn max_size(&self) -> usize;

    /// Returns how many bytes of datagrams the sink takes now, each counted with its frame's type
    /// and Length.
    fn allowance(&self) -> usize;

    /// Queues one datagram made of `parts` in order, storing it whole or failing without
    /// storing any of it.
    fn push_parts(
        &mut self,
        parts: &[Bytes],
        order: SendOrder,
        expiry: Option<Instant>,
    ) -> Result<(), DatagramError>;
}

/// A pull sink over a stream, for a response produced outside the driver's pull step. It counts
/// the bytes it staged.
pub(crate) struct StreamSink<S> {
    stream: S,
    /// The time the driver read when the current phase began.
    now: Instant,
    staged: usize,
    /// The stream's allowance once read, less the bytes staged since, so that a response reads it
    /// once.
    allowance: Cell<Option<usize>>,
}

impl<S> StreamSink<S> {
    /// Creates a sink over `stream` in the phase that began at `now`.
    pub(crate) fn new(stream: S, now: Instant) -> Self {
        Self {
            stream,
            now,
            staged: 0,
            allowance: Cell::new(None),
        }
    }

    /// Returns the bytes staged through this sink.
    pub(crate) fn staged(&self) -> usize {
        self.staged
    }
}

impl<S: TransportStream> PullSink for StreamSink<S> {
    fn now(&self) -> Instant {
        self.now
    }

    fn allowance(&self) -> usize {
        if let Some(allowance) = self.allowance.get() {
            return allowance;
        }
        let allowance = self.stream.send_capacity();
        self.allowance.set(Some(allowance));
        allowance
    }

    fn push(&mut self, data: Bytes) -> Result<(), SinkError> {
        self.push_parts(data, Bytes::new())
    }

    fn push_parts(&mut self, header: Bytes, shared: Bytes) -> Result<(), SinkError> {
        let len = header.len() + shared.len();
        let mut allowance = self.allowance();
        let pushed = self
            .stream
            .send_parts_within(&mut allowance, header, shared);
        self.allowance.set(Some(allowance));
        pushed.map_err(SinkError::from)?;
        self.staged += len;
        Ok(())
    }

    fn finish(&mut self) -> Result<(), SinkError> {
        self.stream.finish().map_err(SinkError::from)?;
        self.allowance.set(Some(0));
        Ok(())
    }
}

impl Transport for Conn<'_> {
    type Stream<'a>
        = StreamMut<'a>
    where
        Self: 'a;

    fn now(&self) -> Instant {
        Conn::now(self)
    }

    fn alpn(&self) -> Option<&[u8]> {
        Connection::alpn(self)
    }

    fn open_uni(&mut self, order: SendOrder) -> Result<StreamId, OpenError> {
        Connection::open_stream(self, Dir::Uni, order)
    }

    fn open_bi(&mut self, order: SendOrder) -> Result<StreamId, OpenError> {
        Connection::open_stream(self, Dir::Bi, order)
    }

    fn openable_bi(&self) -> u64 {
        Connection::openable_streams(self, Dir::Bi)
    }

    fn local_tls_error(&self) -> Option<&TlsFailure> {
        Connection::local_tls_error(self)
    }

    fn stream(&mut self, id: StreamId) -> Result<StreamMut<'_>, StreamError> {
        Connection::stream(self, id)
    }

    fn readable(&self, id: StreamId) -> &BufQueue {
        Connection::readable(self, id)
    }

    fn reaped_final_size(&self, id: StreamId) -> Option<u64> {
        Connection::reaped_final_size(self, id)
    }

    fn peer_finished(&self, id: StreamId) -> bool {
        Connection::peer_finished(self, id)
    }

    fn acked_end(&self, id: StreamId) -> u64 {
        Connection::acked_end(self, id)
    }

    fn sent_end(&self, id: StreamId) -> u64 {
        Connection::sent_end(self, id)
    }

    fn buffered(&self, id: StreamId) -> usize {
        Connection::buffered(self, id)
    }

    fn stream_waker(&self, id: StreamId) -> Waker {
        Conn::stream_waker(self, id)
    }

    fn peer_max_datagram_frame_size(&self) -> u64 {
        Connection::peer_max_datagram_frame_size(self)
    }

    fn latest_rtt(&self) -> Duration {
        Connection::latest_rtt(self)
    }

    fn smoothed_rtt(&self) -> Duration {
        Connection::stats(self).smoothed_rtt
    }

    fn granted_bidi_streams(&self) -> u64 {
        Connection::local_max_streams(self, Dir::Bi)
    }

    fn send_datagram(
        &mut self,
        parts: &[Bytes],
        order: SendOrder,
        expiry: Option<Instant>,
    ) -> Result<(), DatagramError> {
        Connection::send_datagram(self, parts, order, expiry)
    }

    fn session_handle(&self) -> Box<dyn SessionWake> {
        Box::new(self.handle())
    }

    fn coalesce_data_edges(&mut self) {
        Connection::coalesce_data_edges(self, true);
    }

    fn read_datagram(&mut self) -> Option<Bytes> {
        Connection::read_datagram(self)
    }

    fn max_datagram_size(&self) -> usize {
        Connection::max_datagram_size(self)
    }

    fn datagram_waker(&self) -> Waker {
        Conn::datagram_waker(self)
    }

    fn close(&mut self, code: AppCode, reason: Bytes) {
        let now = Conn::now(self);
        Connection::close(self, now, code, reason);
    }

    fn shutdown(&mut self) {
        let now = Conn::now(self);
        Connection::shutdown(self, now);
    }
}

impl SessionWake for ConnHandle {
    fn wake(&self) -> bool {
        ConnHandle::wake(self).is_ok()
    }
}

impl TransportStream for StreamMut<'_> {
    fn readable(&self) -> &BufQueue {
        StreamMut::readable(self)
    }

    fn peer_finished(&self) -> bool {
        StreamMut::peer_finished(self)
    }

    fn consume(&mut self, n: usize) -> Result<CreditDue, StreamError> {
        StreamMut::consume(self, n)
    }

    fn send(&mut self, data: &mut Bytes) -> Result<usize, SendError> {
        StreamMut::send(self, data)
    }

    fn send_capacity(&self) -> usize {
        StreamMut::send_capacity(self)
    }

    fn send_parts_within(
        &mut self,
        allowance: &mut usize,
        header: Bytes,
        shared: Bytes,
    ) -> Result<(), SendError> {
        StreamMut::send_parts_within(self, allowance, header, shared)
    }

    fn finish(&mut self) -> Result<(), SendError> {
        StreamMut::finish(self)
    }

    fn reset(&mut self, code: AppCode) -> Result<(), SendError> {
        StreamMut::reset(self, code)
    }

    fn track(&mut self, offset: u64) -> Result<(), SendError> {
        StreamMut::track(self, offset)
    }

    fn wake_producer(&mut self) {
        StreamMut::wake_producer(self);
    }

    fn stop_sending(&mut self, code: AppCode) -> Result<(), StreamError> {
        StreamMut::stop_sending(self, code)
    }

    fn set_order(&mut self, order: SendOrder) {
        StreamMut::set_order(self, order);
    }
}

impl DatagramPullSink for DatagramSink<'_> {
    fn max_size(&self) -> usize {
        DatagramSink::max_size(self)
    }

    fn allowance(&self) -> usize {
        DatagramSink::allowance(self)
    }

    fn push_parts(
        &mut self,
        parts: &[Bytes],
        order: SendOrder,
        expiry: Option<Instant>,
    ) -> Result<(), DatagramError> {
        DatagramSink::push_parts(self, parts, order, expiry)
    }
}

impl PullSink for SendSink<'_> {
    fn now(&self) -> Instant {
        SendSink::now(self)
    }

    fn allowance(&self) -> usize {
        SendSink::allowance(self)
    }

    fn push(&mut self, data: Bytes) -> Result<(), SinkError> {
        SendSink::push(self, data)
    }

    fn push_parts(&mut self, header: Bytes, shared: Bytes) -> Result<(), SinkError> {
        SendSink::push_parts(self, header, shared)
    }

    fn finish(&mut self) -> Result<(), SinkError> {
        SendSink::finish(self)
    }
}

/// The connection as a WebTransport handler reaches it: the operations of [`Transport`] and
/// [`TransportStream`] by stream ID, in a form that can be a trait object, so that the public
/// session and stream views are not generic over the transport.
pub(crate) trait WtConn {
    fn now(&self) -> Instant;
    fn open(&mut self, dir: Dir, order: SendOrder) -> Result<StreamId, OpenError>;
    fn readable(&self, id: StreamId) -> &BufQueue;
    fn peer_finished(&self, id: StreamId) -> bool;
    fn consume(&mut self, id: StreamId, n: usize) -> Result<(), StreamError>;
    fn stop_sending(&mut self, id: StreamId, code: AppCode) -> Result<(), StreamError>;
    fn reset(&mut self, id: StreamId, code: AppCode) -> Result<(), SendError>;
    fn set_order(&mut self, id: StreamId, order: SendOrder);
    fn acked_end(&self, id: StreamId) -> u64;
    fn sent_end(&self, id: StreamId) -> u64;
    fn buffered(&self, id: StreamId) -> usize;
    fn track(&mut self, id: StreamId, offset: u64) -> Result<(), SendError>;
    fn wake_producer(&mut self, id: StreamId);
    fn stream_waker(&self, id: StreamId) -> Waker;
    fn smoothed_rtt(&self) -> Duration;
    fn max_datagram_size(&self) -> usize;
    fn send_datagram(
        &mut self,
        parts: &[Bytes],
        order: SendOrder,
        expiry: Option<Instant>,
    ) -> Result<(), DatagramError>;
}

impl<T: Transport> WtConn for T {
    fn now(&self) -> Instant {
        Transport::now(self)
    }

    fn open(&mut self, dir: Dir, order: SendOrder) -> Result<StreamId, OpenError> {
        match dir {
            Dir::Uni => Transport::open_uni(self, order),
            Dir::Bi => Transport::open_bi(self, order),
        }
    }

    fn readable(&self, id: StreamId) -> &BufQueue {
        Transport::readable(self, id)
    }

    fn peer_finished(&self, id: StreamId) -> bool {
        Transport::peer_finished(self, id)
    }

    fn consume(&mut self, id: StreamId, n: usize) -> Result<(), StreamError> {
        self.stream(id)?.consume(n).map(drop)
    }

    fn stop_sending(&mut self, id: StreamId, code: AppCode) -> Result<(), StreamError> {
        self.stream(id)?.stop_sending(code)
    }

    fn reset(&mut self, id: StreamId, code: AppCode) -> Result<(), SendError> {
        match self.stream(id) {
            Ok(mut stream) => stream.reset(code),
            Err(_) => Err(SendError::Ended),
        }
    }

    fn set_order(&mut self, id: StreamId, order: SendOrder) {
        if let Ok(mut stream) = self.stream(id) {
            stream.set_order(order);
        }
    }

    fn acked_end(&self, id: StreamId) -> u64 {
        Transport::acked_end(self, id)
    }

    fn sent_end(&self, id: StreamId) -> u64 {
        Transport::sent_end(self, id)
    }

    fn buffered(&self, id: StreamId) -> usize {
        Transport::buffered(self, id)
    }

    fn track(&mut self, id: StreamId, offset: u64) -> Result<(), SendError> {
        match self.stream(id) {
            Ok(mut stream) => stream.track(offset),
            Err(_) => Err(SendError::Ended),
        }
    }

    fn wake_producer(&mut self, id: StreamId) {
        if let Ok(mut stream) = self.stream(id) {
            stream.wake_producer();
        }
    }

    fn stream_waker(&self, id: StreamId) -> Waker {
        Transport::stream_waker(self, id)
    }

    fn smoothed_rtt(&self) -> Duration {
        Transport::smoothed_rtt(self)
    }

    fn max_datagram_size(&self) -> usize {
        Transport::max_datagram_size(self)
    }

    fn send_datagram(
        &mut self,
        parts: &[Bytes],
        order: SendOrder,
        expiry: Option<Instant>,
    ) -> Result<(), DatagramError> {
        Transport::send_datagram(self, parts, order, expiry)
    }
}
