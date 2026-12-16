/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Transport, configuration, and run outcome shared by the session drivers.

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use roxygen_core::buf_queue::BufQueue;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::rfc2616::BodyAllowed;
use roxygen_core::rfc2616::body_implied;
use roxygen_core::rfc2616::is_request_body_allowed;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::worker::WorkerContext;
use roxygen_transport::byte_event::ByteEventWriteFlags;
use roxygen_transport::byte_stream::ByteStreamTransport;
use roxygen_transport::byte_stream::LocalTransportFuture;
use roxygen_transport::byte_stream::OwnedReader;
use roxygen_transport::byte_stream::OwnedWriteQueue;
use roxygen_transport::byte_stream::PeerIdentity;
use roxygen_transport::byte_stream::TransportRead;
use roxygen_transport::byte_stream::TransportWriteError;
use roxygen_transport::byte_stream::WriteInfo;

const DEFAULT_BUFFER_LIMIT: usize = 1 << 20;
const DEFAULT_INGRESS_BUFFER_LIMIT: u32 = 65_535;
const DEFAULT_READ_SIZE: usize = 64 << 10;
const DEFAULT_READ_ALLOCATION_SIZE: usize = 4_000;
const DEFAULT_WRITE_SIZE: usize = 64 << 10;
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) type PanicPayload = Box<dyn std::any::Any + Send>;

pub(crate) fn capture_panic(first: &mut Option<PanicPayload>, callback: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(callback)) {
        if first.is_none() {
            *first = Some(payload);
        } else {
            roxygen_runtime::panic::discard_panic(payload);
        }
    }
}

pub(crate) fn resume_first_panic(first: Option<PanicPayload>) {
    if let Some(payload) = first {
        std::panic::resume_unwind(payload);
    }
}

/// One read returned by a [`SessionTransport`].
pub struct SessionRead {
    data: BufQueue,
    eof: bool,
}

impl SessionRead {
    pub fn new(data: BufQueue, eof: bool) -> Self {
        Self { data, eof }
    }

    pub fn bytes_read(&self) -> usize {
        self.data.chain_length()
    }

    pub const fn is_eof(&self) -> bool {
        self.eof
    }

    pub fn into_data(self) -> BufQueue {
        self.data
    }
}

/// One retired submission from a connection-owned write queue.
pub struct SessionWriteCompletion {
    pub requested_bytes: usize,
    pub result: Result<WriteInfo, TransportWriteError>,
}

/// An exclusive, bounded byte writer that reports write completions in order.
///
/// Operational failures, including zero-byte failures, also produce completions. A
/// full queue frees capacity only as the caller consumes completions.
pub trait SessionWriteQueue: 'static {
    /// Returns whether a write of `bytes` can start now.
    ///
    /// This reports capacity only. A terminal transport state does not make it return
    /// false, so the write is accepted and its error is delivered by `poll_complete`.
    ///
    /// A queue whose writes progress only while `poll_complete` is polled must withhold
    /// capacity while a write is outstanding. Owned HTTP/2 arms its writer for a submission
    /// only while it waits for the completion, and a `false` here counts as such a wait
    /// (`write_completion_needed`). An unarmed write on such a queue would stall until an
    /// unrelated wake polled the session. For the same reason, a submission that the transport
    /// refused should also withhold capacity until a poll consumes its failure receipt.
    fn can_write(&self, bytes: usize) -> bool;
    /// Consumes one capacity-admitted submission. An error means interface misuse.
    /// Transport rejection and cancellation are delivered by `poll_complete`.
    fn start_write(&mut self, data: BufQueue) -> Result<(), HttpError>;
    /// Registers the owner waker and consumes the next completion, in submission order.
    fn poll_complete(&mut self, context: &mut Context<'_>) -> Poll<SessionWriteCompletion>;
    /// Whether every submission's completion has been consumed. A finished write whose
    /// completion is still unconsumed keeps the queue busy.
    fn is_idle(&self) -> bool;
    /// Whether bytes submitted now would wait behind bytes the transport has not yet accepted:
    /// a transport write is outstanding, a whole transport write is already queued, or the
    /// transport cannot write anymore. Owned HTTP/2 keeps a downstream stream's write fence
    /// while this holds. The default returns `true`, which keeps that fence for every queue that
    /// does not implement this.
    fn is_saturated(&self) -> bool {
        true
    }
}

/// The native write queue of a TCP or TLS byte stream (`ByteStreamTransport::write_queue`), which
/// implements `is_saturated`. A timed queue always answers saturated, so every stream keeps its
/// write fence under a nonzero write timeout.
impl SessionWriteQueue for OwnedWriteQueue {
    fn can_write(&self, bytes: usize) -> bool {
        OwnedWriteQueue::can_write(self, bytes)
    }

    fn start_write(&mut self, data: BufQueue) -> Result<(), HttpError> {
        OwnedWriteQueue::start_write(self, data)
    }

    fn poll_complete(&mut self, context: &mut Context<'_>) -> Poll<SessionWriteCompletion> {
        OwnedWriteQueue::poll_complete(self, context).map(|completion| SessionWriteCompletion {
            requested_bytes: completion.requested_bytes,
            result: completion.result,
        })
    }

    fn is_idle(&self) -> bool {
        OwnedWriteQueue::is_idle(self)
    }

    fn is_saturated(&self) -> bool {
        self.is_timed() || OwnedWriteQueue::is_saturated(self)
    }
}

/// An exclusive, poll-based reader that lets a connection's owner read without a future per
/// read. One read runs at a time and returns `SessionTransport::read`'s results.
pub trait SessionReader: 'static {
    /// Starts a read of at most `maximum` bytes that first offers `allocation_size` bytes. Errors
    /// indicate interface misuse, such as a started read that has not been returned yet. Failures
    /// of the read itself are delivered by `poll_read`.
    fn start_read(&mut self, maximum: usize, allocation_size: usize) -> Result<(), HttpError>;
    /// Registers the owner waker and returns the started read's result once it is ready.
    fn poll_read(&mut self, context: &mut Context<'_>) -> Poll<Result<SessionRead, HttpError>>;

    /// Starts a read as `start_read` does and polls it immediately, as `poll_read` does.
    fn poll_start_read(
        &mut self,
        context: &mut Context<'_>,
        maximum: usize,
        allocation_size: usize,
    ) -> Poll<Result<SessionRead, HttpError>> {
        if let Err(error) = self.start_read(maximum, allocation_size) {
            return Poll::Ready(Err(error));
        }
        self.poll_read(context)
    }

    /// Whether the read last returned drained the transport: a read started now would pend, and
    /// the waker of the poll that returned it is woken once the transport is readable, closed,
    /// reset or dropped, or the reader's cancellation is requested. The owner then starts its
    /// next read only once that waker fires. The default returns `false`.
    fn is_drained(&self) -> bool {
        false
    }

    /// Whether the peer's FIN or RST has reached the transport, even behind bytes that a read
    /// has not returned yet. It does not consume data. The default returns `false`.
    fn peer_closed(&self) -> bool {
        false
    }
}

/// The native byte stream's poll-based reader (`ByteStreamTransport::reader`).
impl SessionReader for OwnedReader {
    fn start_read(&mut self, maximum: usize, allocation_size: usize) -> Result<(), HttpError> {
        OwnedReader::start_read(self, maximum, allocation_size)
    }

    fn poll_read(&mut self, context: &mut Context<'_>) -> Poll<Result<SessionRead, HttpError>> {
        OwnedReader::poll_read(self, context).map(session_read)
    }

    fn poll_start_read(
        &mut self,
        context: &mut Context<'_>,
        maximum: usize,
        allocation_size: usize,
    ) -> Poll<Result<SessionRead, HttpError>> {
        OwnedReader::poll_start_read(self, context, maximum, allocation_size).map(session_read)
    }

    fn is_drained(&self) -> bool {
        OwnedReader::is_drained(self)
    }

    fn peer_closed(&self) -> bool {
        OwnedReader::peer_closed(self)
    }
}

fn session_read(result: Result<TransportRead, HttpError>) -> Result<SessionRead, HttpError> {
    result.map(|read| {
        let eof = read.is_eof();
        SessionRead::new(read.into_data(), eof)
    })
}

/// Byte-stream surface used by the session drivers.
///
/// Every `ByteStreamTransport`, including `OwnedByteStream`, implements this
/// surface. The separate trait permits deterministic session tests without
/// exposing the transport crate's private I/O adapter. The drivers handle byte-event
/// registrations themselves, so a transport's own byte events are not used.
pub trait SessionTransport: 'static {
    /// Acquires an optional exclusive writer, which times its writes with
    /// `timeout`. Unsupported configurations retain the ordinary single-write
    /// API, including its timeout behavior.
    ///
    /// A queue may observe `cancellation` only when polled, as the native TCP
    /// and TLS queue does. A cancellation requested from another task then
    /// wakes the task that last polled the outstanding write.
    fn try_write_queue(
        &self,
        _context: &WorkerContext,
        _maximum_write_size: usize,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn SessionWriteQueue>>, HttpError> {
        Ok(None)
    }

    /// Acquires an optional poll-based reader, which reads with `timeout` and `cancellation`.
    /// Unsupported configurations retain `read`, including its timeout behavior.
    fn try_reader(
        &self,
        _context: &WorkerContext,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn SessionReader>>, HttpError> {
        Ok(None)
    }

    fn read(
        &self,
        context: &WorkerContext,
        maximum: usize,
        allocation_size: usize,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<SessionRead, HttpError>>;

    fn write(
        &self,
        context: &WorkerContext,
        data: BufQueue,
        flags: ByteEventWriteFlags,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>>;

    fn shutdown_write(&self, context: &WorkerContext) -> Result<(), HttpError>;
    fn close(&self, context: &WorkerContext) -> Result<(), HttpError>;
    fn close_with_reset(&self, context: &WorkerContext) -> Result<(), HttpError>;

    fn peer_identity(&self, _context: &WorkerContext) -> Result<Option<PeerIdentity>, HttpError> {
        Ok(None)
    }
}

impl<T: ByteStreamTransport> SessionTransport for T {
    fn try_write_queue(
        &self,
        context: &WorkerContext,
        maximum_write_size: usize,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn SessionWriteQueue>>, HttpError> {
        Ok(ByteStreamTransport::write_queue(
            self,
            context,
            maximum_write_size,
            timeout,
            cancellation,
        )?
        .map(|queue| Box::new(queue) as Box<dyn SessionWriteQueue>))
    }

    fn try_reader(
        &self,
        context: &WorkerContext,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn SessionReader>>, HttpError> {
        Ok(
            ByteStreamTransport::reader(self, context, timeout, cancellation)?
                .map(|reader| Box::new(reader) as Box<dyn SessionReader>),
        )
    }

    fn read(
        &self,
        context: &WorkerContext,
        maximum: usize,
        allocation_size: usize,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<SessionRead, HttpError>> {
        let read = ByteStreamTransport::read(
            self,
            context,
            maximum,
            allocation_size,
            timeout,
            cancellation,
        );
        Box::pin(async move {
            let mut read = read;
            let mut result = Some(read.as_mut().await);
            let mut first_panic = None;
            capture_panic(&mut first_panic, || drop(read));
            if first_panic.is_some() {
                capture_panic(&mut first_panic, || drop(result.take()));
                resume_first_panic(first_panic);
            }
            result.expect("read completed without a panic").map(|read| {
                let eof = read.is_eof();
                SessionRead::new(read.into_data(), eof)
            })
        })
    }

    fn write(
        &self,
        context: &WorkerContext,
        data: BufQueue,
        flags: ByteEventWriteFlags,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
        ByteStreamTransport::write_with_byte_events(
            self,
            context,
            data,
            flags,
            timeout,
            cancellation,
        )
    }

    fn shutdown_write(&self, context: &WorkerContext) -> Result<(), HttpError> {
        ByteStreamTransport::shutdown_write(self, context)
    }

    fn close(&self, context: &WorkerContext) -> Result<(), HttpError> {
        ByteStreamTransport::close(self, context)
    }

    fn close_with_reset(&self, context: &WorkerContext) -> Result<(), HttpError> {
        ByteStreamTransport::close_with_reset(self, context)
    }

    fn peer_identity(&self, context: &WorkerContext) -> Result<Option<PeerIdentity>, HttpError> {
        ByteStreamTransport::peer_identity(self, context)
    }
}

/// Byte-stream and per-stream options for the owned drivers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionConfig {
    /// Size limit of the ingress and egress buffers, and of an HTTP/1.1 stream's unread body.
    pub buffer_limit: usize,
    /// The buffered ingress bytes of an HTTP/1.1 stream at which parsing pauses.
    pub ingress_buffer_limit: u32,
    /// The most bytes one transport read returns.
    pub maximum_read_size: usize,
    /// The buffer size first offered to each transport read.
    pub read_allocation_size: usize,
    /// The most bytes in one transport write.
    pub maximum_write_size: usize,
    /// Idle timeout for each transport read. Zero disables it.
    pub read_timeout: Duration,
    /// Bounds each wait for a stream's body data. Zero disables it.
    pub stream_read_timeout: Duration,
    /// Bounds a stalled transport write and a wait for flow-control credit. Zero disables it.
    pub write_timeout: Duration,
    /// Drain unread downstream request bodies through EOM after a graceful consumer
    /// drop. The owned HTTP/1.1 downstream driver does not drain a dropped unfinished
    /// upload when the connection will not be reused after its response, including a
    /// rejected upgrade; a peer EOF by itself does not stop the drain, its accepted
    /// tunnels drain through EOF, and HTTP/2 and a reusable HTTP/1.1 connection keep it.
    pub drain_request_body_on_drop: bool,
    /// Keep downstream HTTP/1 admission open during a local drain until the next
    /// response can carry `Connection: close`. The owned HTTP/1.1 downstream driver applies
    /// it, the owned HTTP/1.1 upstream driver rejects it, and owned HTTP/2 ignores it.
    pub wait_for_http1_response_on_drain: bool,
    /// Fail a downstream HTTP/1.1 connection, as a reset does, when the peer's EOF
    /// arrives while a transaction other than an established tunnel is open. Reads continue
    /// past a request that closes the connection so that the EOF is seen. The owned HTTP/1.1
    /// downstream driver applies it and the owned HTTP/1.1 upstream driver
    /// rejects it. Owned HTTP/2 ignores it in both roles and checks
    /// `Http2SessionConfig::abort_streams_on_eof` instead.
    pub abort_exchanges_on_eof: bool,
    /// Deliver queued ingress before an abort. Off by default. When a stream's ingress is
    /// aborted (a peer reset, a transport EOF or read error, a connection error), the head
    /// and body events its source already queued reach the reader, in order, before the
    /// error, instead of being discarded. hyper's body channel and h2 also deliver received
    /// data before a later error. The upstream drivers support it, for HTTP/1.1 and
    /// HTTP/2 alike, and the downstream drivers reject it.
    pub deliver_ingress_before_abort: bool,
    /// Send bodiless upstream HTTP/1.1 requests without body framing. Off by default. A
    /// request whose head ends the message and carries neither `Content-Length` nor a
    /// chunked `Transfer-Encoding` goes out unframed, as hyper sends a request with an
    /// empty body, instead of `Transfer-Encoding: chunked` and an empty last chunk for a
    /// `POST` (`Http1xCodec::set_unframed_bodiless_requests`). Downstream and HTTP/2
    /// sessions ignore it, and the owned HTTP/1.1 upstream driver supports it.
    pub unframed_bodiless_http1_requests: bool,
    /// Abandon unwritten HTTP/1.1 output after a body-source error. Off by default.
    ///
    /// Set this when the transport has `OwnedByteStream::enable_non_abortive_close` enabled.
    /// After the head is serialized, a body-source error drops the output that is not yet
    /// written and the session closes immediately, as hyper drops its unflushed buffer and
    /// the I/O. Without it, that output drains to a peer that may have stopped reading.
    /// HTTP/2 sessions and the owned upstream drivers ignore it, and the owned HTTP/1.1
    /// downstream driver applies it.
    pub non_abortive_close: bool,
    /// Keep HTTP/2 request methods as exact, case-sensitive RFC tokens. Off by default.
    /// HTTP/1 always uses llhttp's recognized method table, independently of this option.
    pub exact_method_tokens: bool,
    /// Keep HTTP/2 header values exactly as decoded, as h2 and hyper do. Off by default.
    ///
    /// The codec stores every decoded field value with its surrounding spaces and tabs
    /// instead of trimming it (`Http2Codec::set_verbatim_field_values`), and checks values
    /// as h2 does, so it never accepts a value that h2 rejects. A value with DEL or a control
    /// byte other than HTAB is rejected. `content-length` must be decimal, and `te` may only be
    /// `trailers`. Sent heads are encoded with their values as stored. An empty
    /// `content-length` is kept, and its stream's body is checked against zero, as h2
    /// treats it. HTTP/1.1 sessions ignore this option and trim optional whitespace, as
    /// `httparse` does. The owned downstream HTTP/2 driver (`OwnedH2Session`) applies it,
    /// and the owned upstream HTTP/2 driver rejects it.
    pub verbatim_http2_header_values: bool,
    /// Add a `Date` header to each response that lacks one
    /// (`Http1xCodec::set_add_date_header_to_response`,
    /// `Http2Codec::set_add_date_header_to_response`). On by default. Upstream sessions ignore
    /// it, and the owned downstream drivers apply it.
    pub add_date_header_to_response: bool,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            buffer_limit: DEFAULT_BUFFER_LIMIT,
            ingress_buffer_limit: DEFAULT_INGRESS_BUFFER_LIMIT,
            maximum_read_size: DEFAULT_READ_SIZE,
            read_allocation_size: DEFAULT_READ_ALLOCATION_SIZE,
            maximum_write_size: DEFAULT_WRITE_SIZE,
            read_timeout: DEFAULT_IO_TIMEOUT,
            stream_read_timeout: DEFAULT_IO_TIMEOUT,
            write_timeout: DEFAULT_IO_TIMEOUT,
            drain_request_body_on_drop: false,
            wait_for_http1_response_on_drain: false,
            abort_exchanges_on_eof: false,
            deliver_ingress_before_abort: false,
            unframed_bodiless_http1_requests: false,
            non_abortive_close: false,
            exact_method_tokens: false,
            verbatim_http2_header_values: false,
            add_date_header_to_response: true,
        }
    }
}

impl SessionConfig {
    pub(crate) fn validate(self) -> Result<Self, HttpError> {
        if self.buffer_limit == 0
            || self.buffer_limit > i32::MAX as usize
            || self.ingress_buffer_limit == 0
            || self.ingress_buffer_limit as usize > self.buffer_limit
            || self.maximum_read_size == 0
            || self.maximum_read_size > self.buffer_limit
            || self.read_allocation_size == 0
            || self.maximum_write_size == 0
            || self.read_allocation_size > self.maximum_read_size
        {
            return Err(invalid_transition(b"invalid session I/O limits"));
        }
        Ok(self)
    }

    /// The most unread body an HTTP/1.1 codec may buffer for a stream before it calls
    /// `HttpCodecCallback::ingress_body_limit` again. It is the smallest of the body source's
    /// strict window, `buffer_limit`, and `read_allocation_size - 1` past
    /// `ingress_buffer_limit` (where parsing pauses), however large the read's buffers are.
    pub(crate) fn http1_ingress_body_ceiling(&self) -> usize {
        self.buffer_limit
            .min(self.ingress_buffer_limit as usize + self.read_allocation_size - 1)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RunSummary {
    pub bytes_read: u64,
    pub bytes_scheduled: u64,
    pub bytes_written: u64,
    pub reset: bool,
}

pub(crate) fn message_content_length(message: &roxygen_core::message::HttpMessage) -> Option<u64> {
    std::str::from_utf8(
        message
            .headers()
            .get_single_or_empty(HttpHeaderCode::ContentLength),
    )
    .ok()?
    .trim()
    .parse()
    .ok()
}

/// The length a downstream request's body is checked against: its
/// `content-length`, or zero for a present, empty one with `empty_is_zero`.
pub(crate) fn checked_content_length(
    message: &roxygen_core::message::HttpMessage,
    empty_is_zero: bool,
) -> Option<u64> {
    let headers = message.headers();
    if empty_is_zero
        && headers.number_of_values(HttpHeaderCode::ContentLength) == 1
        && headers
            .get_single_or_empty(HttpHeaderCode::ContentLength)
            .is_empty()
    {
        return Some(0);
    }
    message_content_length(message)
}

pub(crate) fn request_has_forbidden_body(message: &mut roxygen_core::message::HttpMessage) -> bool {
    message.is_request()
        && is_request_body_allowed(message.method().ok().flatten()) == BodyAllowed::NotAllowed
        && body_implied(message.headers())
}

pub(crate) fn invalid_transition(message: impl AsRef<[u8]>) -> HttpError {
    HttpError::with_message(HttpErrorCode::INVALID_STATE_TRANSITION, message)
}

/// The wire code for a source's `complete` error.
pub(crate) fn source_complete_reset_code(code: HttpErrorCode) -> HttpErrorCode {
    match code {
        HttpErrorCode::NO_ERROR | HttpErrorCode::CANCEL | HttpErrorCode::FLOW_CONTROL_ERROR => code,
        HttpErrorCode::CORO_CANCELLED | HttpErrorCode::READ_TIMEOUT => HttpErrorCode::CANCEL,
        HttpErrorCode::INVALID_STATE_TRANSITION => HttpErrorCode::MESSAGE_ERROR,
        HttpErrorCode::CONTENT_LENGTH_MISMATCH => HttpErrorCode::CONTENT_LENGTH_MISMATCH,
        _ => HttpErrorCode::INTERNAL_ERROR,
    }
}

#[cfg(test)]
mod read_retirement_tests {
    use std::future::Future;
    use std::future::poll_fn;
    use std::pin::Pin;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::task::Waker;

    use roxygen_core::message::SocketAddress;
    use roxygen_runtime::cancellation::CancellationSource;
    use roxygen_transport::byte_stream::ByteStreamTransport;
    use roxygen_transport::byte_stream::PeerIdentity;
    use roxygen_transport::byte_stream::TransportRead;
    use roxygen_transport::byte_stream::WriteInfo;

    use super::*;

    fn record_read_event(events: &Mutex<Vec<&'static str>>, event: &'static str) {
        events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(event);
    }

    #[derive(Debug, thiserror::Error)]
    #[error("blanket read cause")]
    struct BlanketReadCause {
        events: Arc<Mutex<Vec<&'static str>>>,
        panic_drop: bool,
    }

    impl Drop for BlanketReadCause {
        fn drop(&mut self) {
            record_read_event(&self.events, "cause_drop");
            if self.panic_drop {
                std::panic::panic_any(SecondaryReadPanic(Arc::clone(&self.events)));
            }
        }
    }

    struct SecondaryReadPanic(Arc<Mutex<Vec<&'static str>>>);

    impl Drop for SecondaryReadPanic {
        fn drop(&mut self) {
            record_read_event(&self.0, "secondary_payload_drop");
        }
    }

    struct BlanketReadFuture {
        events: Arc<Mutex<Vec<&'static str>>>,
        pending_first: bool,
        panic_poll: bool,
        panic_drop: bool,
        panic_cause: bool,
    }

    impl Future for BlanketReadFuture {
        type Output = Result<TransportRead, HttpError>;

        fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
            record_read_event(&self.events, "poll");
            if std::mem::take(&mut self.pending_first) {
                context.waker().wake_by_ref();
                return Poll::Pending;
            }
            if self.panic_poll {
                panic!("blanket read poll");
            }
            record_read_event(&self.events, "ready_error");
            Poll::Ready(Err(HttpError::new(HttpErrorCode::TRANSPORT_READ_ERROR)
                .with_cause(Arc::new(BlanketReadCause {
                    events: Arc::clone(&self.events),
                    panic_drop: self.panic_cause,
                }))))
        }
    }

    impl Drop for BlanketReadFuture {
        fn drop(&mut self) {
            record_read_event(&self.events, "child_drop");
            if self.panic_drop {
                panic!("blanket read child drop");
            }
        }
    }

    struct BlanketReadTransport {
        events: Arc<Mutex<Vec<&'static str>>>,
        pending_first: bool,
        panic_poll: bool,
        panic_drop: bool,
        panic_cause: bool,
    }

    impl ByteStreamTransport for BlanketReadTransport {
        fn read(
            &self,
            _context: &WorkerContext,
            _maximum: usize,
            _allocation_size: usize,
            _timeout: Duration,
            _cancellation: CancellationToken,
        ) -> LocalTransportFuture<Result<TransportRead, HttpError>> {
            record_read_event(&self.events, "admitted");
            Box::pin(BlanketReadFuture {
                events: Arc::clone(&self.events),
                pending_first: self.pending_first,
                panic_poll: self.panic_poll,
                panic_drop: self.panic_drop,
                panic_cause: self.panic_cause,
            })
        }

        fn write(
            &self,
            _context: &WorkerContext,
            _data: BufQueue,
            _timeout: Duration,
            _cancellation: CancellationToken,
        ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
            unreachable!("read-only fixture")
        }

        fn shutdown_write(&self, _context: &WorkerContext) -> Result<(), HttpError> {
            unreachable!("read-only fixture")
        }

        fn close(&self, _context: &WorkerContext) -> Result<(), HttpError> {
            unreachable!("read-only fixture")
        }

        fn close_with_reset(&self, _context: &WorkerContext) -> Result<(), HttpError> {
            unreachable!("read-only fixture")
        }

        fn local_address(&self, _context: &WorkerContext) -> Result<SocketAddress, HttpError> {
            unreachable!("read-only fixture")
        }

        fn peer_address(&self, _context: &WorkerContext) -> Result<SocketAddress, HttpError> {
            unreachable!("read-only fixture")
        }

        fn peer_identity(
            &self,
            _context: &WorkerContext,
        ) -> Result<Option<PeerIdentity>, HttpError> {
            unreachable!("read-only fixture")
        }
    }

    #[test]
    fn blanket_transport_read_destroys_child_and_ready_error() {
        let observations = crate::http1_tests::run_on_worker(|context| {
            Box::pin(async move {
                let mut observations = Vec::new();
                for pending_first in [false, true] {
                    for (panic_drop, panic_cause) in [(false, false), (true, false), (true, true)] {
                        let events = Arc::new(Mutex::new(Vec::with_capacity(9)));
                        let transport = BlanketReadTransport {
                            events: Arc::clone(&events),
                            pending_first,
                            panic_poll: false,
                            panic_drop,
                            panic_cause,
                        };
                        let cancellation = CancellationSource::new();
                        let mut read = SessionTransport::read(
                            &transport,
                            &context,
                            1,
                            1,
                            Duration::ZERO,
                            cancellation.token(),
                        );
                        let (panic_message, returned_code, output_drop_panicked) =
                            match catch_future_unwind(pin!(Some(read.as_mut()))).await {
                                Ok(result) => {
                                    record_read_event(&events, "output_returned");
                                    let code = result.as_ref().err().map(HttpError::code);
                                    let panicked =
                                        catch_unwind(AssertUnwindSafe(|| drop(result))).is_err();
                                    (None, code, panicked)
                                }
                                Err(payload) => {
                                    record_read_event(&events, "caught_panic");
                                    let matches = payload.downcast_ref::<&str>()
                                        == Some(&"blanket read child drop");
                                    drop(payload);
                                    (Some(matches), None, false)
                                }
                            };
                        let wrapper_drop_panicked =
                            catch_unwind(AssertUnwindSafe(|| drop(read))).is_err();
                        record_read_event(&events, "wrapper_dropped");
                        let events = events
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .clone();
                        observations.push((
                            pending_first,
                            panic_drop,
                            panic_cause,
                            panic_message,
                            returned_code,
                            output_drop_panicked,
                            wrapper_drop_panicked,
                            events,
                        ));
                    }
                }
                observations
            })
        });
        for (
            pending_first,
            panic_drop,
            panic_cause,
            panic_message,
            code,
            output_panicked,
            wrapper_panicked,
            events,
        ) in &observations
        {
            assert_eq!(
                *panic_message,
                panic_drop.then_some(true),
                "{observations:?}"
            );
            assert_eq!(
                *code,
                (!panic_drop).then_some(HttpErrorCode::TRANSPORT_READ_ERROR),
                "{observations:?}"
            );
            assert!(!output_panicked, "{observations:?}");
            assert!(!wrapper_panicked, "{observations:?}");
            assert_eq!(
                events
                    .iter()
                    .filter(|event| **event == "cause_drop")
                    .count(),
                1,
                "ready error must be destroyed: {observations:?}"
            );
            let mut expected = vec!["admitted", "poll"];
            if *pending_first {
                expected.push("poll");
            }
            expected.extend(["ready_error", "child_drop"]);
            if *panic_drop {
                expected.push("cause_drop");
                if *panic_cause {
                    expected.push("secondary_payload_drop");
                }
                expected.push("caught_panic");
            } else {
                expected.extend(["output_returned", "cause_drop"]);
            }
            expected.push("wrapper_dropped");
            assert_eq!(*events, expected, "{observations:?}");
        }
    }

    #[test]
    fn blanket_transport_read_poll_panic_and_abandonment_drop_child_once() {
        let observations = crate::http1_tests::run_on_worker(|context| {
            Box::pin(async move {
                let mut observations = Vec::new();
                for (polls, pending_first, panic_poll) in [
                    (0, false, false),
                    (1, true, false),
                    (1, false, true),
                    (2, true, true),
                ] {
                    let events = Arc::new(Mutex::new(Vec::with_capacity(7)));
                    let transport = BlanketReadTransport {
                        events: Arc::clone(&events),
                        pending_first,
                        panic_poll,
                        panic_drop: false,
                        panic_cause: false,
                    };
                    let cancellation = CancellationSource::new();
                    let mut read = SessionTransport::read(
                        &transport,
                        &context,
                        1,
                        1,
                        Duration::ZERO,
                        cancellation.token(),
                    );
                    let mut task_context = Context::from_waker(Waker::noop());
                    let mut pending_polls = 0;
                    let mut panic_message = None;
                    for _ in 0..polls {
                        match catch_unwind(AssertUnwindSafe(|| {
                            read.as_mut().poll(&mut task_context)
                        })) {
                            Ok(Poll::Pending) => pending_polls += 1,
                            Ok(Poll::Ready(result)) => {
                                record_read_event(&events, "unexpected_ready");
                                drop(result);
                                break;
                            }
                            Err(payload) => {
                                record_read_event(&events, "poll_panic_caught");
                                panic_message = Some(
                                    payload.downcast_ref::<&str>() == Some(&"blanket read poll"),
                                );
                                drop(payload);
                                break;
                            }
                        }
                    }
                    record_read_event(&events, "before_wrapper_drop");
                    let wrapper_panicked = catch_unwind(AssertUnwindSafe(|| drop(read))).is_err();
                    record_read_event(&events, "wrapper_dropped");
                    let events = events
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .clone();
                    observations.push((
                        polls,
                        panic_poll,
                        pending_polls,
                        panic_message,
                        wrapper_panicked,
                        events,
                    ));
                }
                observations
            })
        });
        for (polls, panic_poll, pending_polls, panic_message, wrapper_panicked, events) in
            &observations
        {
            assert_eq!(
                *panic_message,
                panic_poll.then_some(true),
                "{observations:?}"
            );
            assert_eq!(
                *pending_polls,
                polls - usize::from(*panic_poll),
                "{observations:?}"
            );
            assert!(!wrapper_panicked, "{observations:?}");
            let mut expected = vec!["admitted"];
            expected.extend(std::iter::repeat_n("poll", *polls));
            if *panic_poll {
                expected.extend(["child_drop", "poll_panic_caught", "before_wrapper_drop"]);
            } else {
                expected.extend(["before_wrapper_drop", "child_drop"]);
            }
            expected.push("wrapper_dropped");
            assert_eq!(*events, expected, "{observations:?}");
        }
    }

    async fn catch_future_unwind<F: Future>(
        mut slot: Pin<&mut Option<F>>,
    ) -> Result<F::Output, Box<dyn std::any::Any + Send>> {
        let result = poll_fn(|context| {
            catch_unwind(AssertUnwindSafe(|| {
                slot.as_mut()
                    .as_pin_mut()
                    .expect("polled after completion")
                    .poll(context)
            }))
            .map_or_else(|payload| Poll::Ready(Err(payload)), |poll| poll.map(Ok))
        })
        .await;
        let dropped = catch_unwind(AssertUnwindSafe(|| slot.set(None)));
        match (result, dropped) {
            (Err(payload), _) => Err(payload),
            (Ok(output), Ok(())) => Ok(output),
            (Ok(_), Err(payload)) => Err(payload),
        }
    }
}
