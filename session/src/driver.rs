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
use roxygen_core::byte_event::HttpByteEventRegistration;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::rfc2616::BodyAllowed;
use roxygen_core::rfc2616::body_implied;
use roxygen_core::rfc2616::is_request_body_allowed;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::worker::WorkerContext;
use roxygen_transport::byte_event::ByteEventWriteFlags;
use roxygen_transport::byte_stream::ByteEventCapability;
use roxygen_transport::byte_stream::ByteEventRegistrationError;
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

pub(crate) fn retain_first_panic(first: &mut Option<PanicPayload>, next: Option<PanicPayload>) {
    if first.is_none() {
        *first = next;
    } else if let Some(payload) = next {
        roxygen_runtime::panic::discard_panic(payload);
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
/// exposing the transport crate's private I/O adapter.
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

    fn byte_event_capability(
        &self,
        context: &WorkerContext,
    ) -> Result<ByteEventCapability, HttpError>;

    fn register_byte_event(
        &self,
        context: &WorkerContext,
        registration: HttpByteEventRegistration,
    ) -> Result<(), ByteEventRegistrationError>;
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

    fn byte_event_capability(
        &self,
        context: &WorkerContext,
    ) -> Result<ByteEventCapability, HttpError> {
        ByteStreamTransport::byte_event_capability(self, context)
    }

    fn register_byte_event(
        &self,
        context: &WorkerContext,
        registration: HttpByteEventRegistration,
    ) -> Result<(), ByteEventRegistrationError> {
        ByteStreamTransport::register_byte_event(self, context, registration)
    }
}

/// Byte-stream and per-stream options for `UniplexSession` and the owned drivers.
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
    /// it by the same rules, the owned HTTP/1.1 upstream driver rejects it, and owned HTTP/2
    /// ignores it.
    pub wait_for_http1_response_on_drain: bool,
    /// Fail a downstream HTTP/1.1 connection, as a reset does, when the peer's EOF
    /// arrives while a transaction other than an established tunnel is open. Reads continue
    /// past a request that closes the connection so that the EOF is seen. The owned HTTP/1.1
    /// downstream driver applies it by the same rules, the owned upstream drivers reject it,
    /// and owned HTTP/2 ignores it. HTTP/2 sessions use
    /// `Http2SessionConfig::abort_streams_on_eof`.
    pub abort_exchanges_on_eof: bool,
    /// Deliver queued ingress before an abort. Off by default. When a stream's ingress is
    /// aborted (a peer reset, a transport EOF or read error, a connection error), the head
    /// and body events its source already queued reach the reader, in order, before the
    /// error, instead of being discarded. hyper's body channel and h2 also deliver received
    /// data before a later error. Applies in both directions. The owned HTTP/1.1 upstream
    /// driver and the owned HTTP/2 driver's upstream role support it, and the other owned
    /// drivers reject it.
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
    /// downstream driver applies it by the same rules.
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
    /// `httparse` does. The owned downstream HTTP/2 driver (`OwnedH2Session`) applies it as
    /// a downstream session does, and the owned upstream HTTP/2 driver rejects it.
    pub verbatim_http2_header_values: bool,
    /// Add a `Date` header to each response that lacks one
    /// (`Http1xCodec::set_add_date_header_to_response`,
    /// `Http2Codec::set_add_date_header_to_response`). On by default. Upstream sessions ignore
    /// it, and the owned downstream drivers apply it as a downstream session does.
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
