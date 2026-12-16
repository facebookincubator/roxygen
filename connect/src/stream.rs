/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! `HttpConnectStream`, a CONNECT tunnel over a proxy session, with its
//! response head and explicit stream abort.
//!
//! The retained head is the `HttpMessage` the codec delivered, unchanged. A
//! common header name uses the case from the common-header table, and any
//! other name keeps the case the codec gave it. Match names case-insensitively.

use std::any::Any;
use std::cell::Cell;
use std::cell::OnceCell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::Write;
use std::future::Future;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::rc::Weak;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use roxygen_core::buf_queue::BufQueue;
use roxygen_core::connection::TransportEndpoint;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::exchange::ExchangeCompletion;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::http::HttpMethod;
use roxygen_core::ids::StreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::message::HttpMessage;
use roxygen_core::message::SocketAddress;
use roxygen_core::source::HttpSource;
use roxygen_core::source::LocalSourceFuture;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_core::stream_source::FlowControlState;
use roxygen_core::stream_source::HttpStreamSource;
use roxygen_core::stream_source::HttpStreamSourceCallback;
use roxygen_core::stream_source::HttpStreamSourceProducer;
use roxygen_core::stream_source::HttpStreamSourceSharedCallback;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::cancellation::CancellationWakeRegistration;
use roxygen_runtime::panic::discard_panic;
use roxygen_runtime::worker::WorkerContext;
use roxygen_runtime::worker::WorkerId;

use crate::async_transport::HttpConnectAsyncTransport;
use crate::session::ConnectAbort;
use crate::session::ConnectResponse;
use crate::session::ConnectSession;
use crate::session::LocalConnectFuture;

/// CONNECT request headers, added to the request in key order.
pub type RequestHeaderMap = BTreeMap<Box<[u8]>, Box<[u8]>>;

/// The default egress buffer size of a tunnel, in bytes.
pub const DEFAULT_EGRESS_BUFFER_SIZE: u32 = 256 * 1024;

type SendFuture = LocalConnectFuture<Result<ConnectResponse, HttpError>>;

/// A CONNECT tunnel established on a proxy session.
///
/// The tunnel's egress is a request body source committed to the proxy
/// session, and its ingress is the CONNECT response source. Dropping the
/// stream closes both directions and, for `connect_unique`, drains the
/// session. On an owned HTTP/2 session, closing a download that is still
/// open resets the stream with `CANCEL`, which can discard buffered upload;
/// an HTTP/1.1 tunnel discards what the proxy still sends instead.
pub struct HttpConnectStream {
    state: Rc<StreamState>,
    /// Drains the session `connect_unique` took, once, at drop.
    drain_session: Option<Box<dyn FnOnce()>>,
    /// The final 2xx CONNECT response head, until a caller takes it.
    pub(crate) connect_response: Option<Box<HttpMessage>>,
    /// The abort handle of the committed stream.
    abort: Option<ConnectAbort>,
    /// The committed exchange's completion, once the driver commits it.
    completion: Option<ExchangeCompletion>,
    /// Whether teardown aborts a committed stream instead of closing it.
    /// Cleared once the final head arrives.
    reset_on_cancel: bool,
}

struct StreamState {
    worker_id: WorkerId,
    egress_buffer_size: u32,
    local_address: SocketAddress,
    peer_address: SocketAddress,
    connected_peer_address: OnceCell<SocketAddress>,
    local_endpoint: TransportEndpoint,
    peer_endpoint: TransportEndpoint,
    connect_headers: RefCell<RequestHeaderMap>,
    egress: RefCell<Option<HttpStreamSourceProducer>>,
    egress_eom_seen: Cell<bool>,
    egress_error: OnceCell<HttpError>,
    ingress: RefCell<HttpSourceHolder>,
    user_session_id: OnceCell<Box<[u8]>>,
    callback: RefCell<Option<Weak<dyn HttpStreamSourceSharedCallback>>>,
}

impl StreamState {
    fn callback(&self) -> Option<Rc<dyn HttpStreamSourceSharedCallback>> {
        self.callback.borrow().as_ref().and_then(Weak::upgrade)
    }

    fn egress_producer(&self) -> Option<HttpStreamSourceProducer> {
        self.egress.borrow().clone()
    }

    fn can_read(&self) -> bool {
        self.ingress.borrow().readable()
    }

    fn can_write(&self) -> bool {
        self.egress.borrow().is_some()
            && !self.egress_eom_seen.get()
            && self.egress_error.get().is_none()
    }

    fn stop_ingress(&self, error: Option<HttpErrorCode>) {
        let mut ingress = std::mem::take(&mut *self.ingress.borrow_mut());
        ingress.clear(error);
    }

    fn shutdown_read(&self) {
        if self.can_read() {
            self.stop_ingress(None);
        }
    }

    fn shutdown_write(&self) {
        if self.can_write() {
            self.egress_eom();
        }
    }

    // Producer calls can run egress callbacks inline, so these methods make
    // them without holding a `RefCell` borrow of this state.
    fn egress_body(&self, body: BufQueue) -> FlowControlState {
        let Some(producer) = self.egress_producer() else {
            return FlowControlState::Error;
        };
        producer.body(body, 0, false)
    }

    fn egress_eom(&self) -> bool {
        let Some(producer) = self.egress_producer() else {
            return false;
        };
        self.egress_eom_seen.set(true);
        producer.eom()
    }

    fn egress_abort(&self, error: HttpErrorCode) -> bool {
        let Some(producer) = self.egress_producer() else {
            return false;
        };
        self.egress_eom_seen.set(true);
        producer.abort(error, b"")
    }
}

/// The egress source's callback. It holds the stream state weakly, so the
/// session's egress source and the installed callback do not keep the stream
/// alive.
struct EgressCallbacks {
    stream: Weak<StreamState>,
}

impl EgressCallbacks {
    fn callback(&self) -> Option<Rc<dyn HttpStreamSourceSharedCallback>> {
        self.stream.upgrade()?.callback()
    }
}

impl HttpStreamSourceCallback for EgressCallbacks {
    fn bytes_processed(&mut self, id: StreamId, amount: usize, to_acknowledge: usize) {
        if let Some(callback) = self.callback() {
            callback.bytes_processed(id, amount, to_acknowledge);
        }
    }

    fn window_open(&mut self, id: StreamId) {
        if let Some(callback) = self.callback() {
            callback.window_open(id);
        }
    }

    fn source_complete(&mut self, id: StreamId, error: Option<HttpError>) {
        let Some(stream) = self.stream.upgrade() else {
            return;
        };
        *stream.egress.borrow_mut() = None;
        if let Some(error) = &error {
            let _ = stream.egress_error.set(error.clone());
        }
        if let Some(callback) = stream.callback() {
            callback.source_complete(id, error);
        }
    }
}

fn cancelled() -> HttpError {
    HttpError::with_message(HttpErrorCode::CORO_CANCELLED, b"Cancelled")
}

/// Parses an `X-Connected-To` value as glibc `getaddrinfo(AI_NUMERICHOST)`
/// does and formats it as `inet_ntop` does. The value is read as a C string,
/// so it ends at the first NUL. A value with an IPv6 zone index is ignored
/// like an invalid value.
fn connected_peer(value: &[u8], port: u16) -> Option<SocketAddress> {
    let value = &value[..value
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(value.len())];
    let host = match inet_aton_exact(value) {
        Some(address) => address.to_string(),
        None => ipv6_presentation(std::str::from_utf8(value).ok()?.parse::<Ipv6Addr>().ok()?),
    };
    Some(SocketAddress::new(host, port))
}

/// Parses an IPv4 address as glibc `__inet_aton_exact` does. The text is one
/// to four dot-separated C integers. Each but the last is one byte, and the
/// last fills the remaining bytes.
fn inet_aton_exact(text: &[u8]) -> Option<Ipv4Addr> {
    let mut address = 0_u32;
    let mut rest = text;
    for part in 0_u32..4 {
        let (value, after) = c_number(rest)?;
        match after {
            [] if value <= u32::MAX >> (8 * part) => return Some(Ipv4Addr::from(address | value)),
            [b'.', next @ ..] if part < 3 && value <= 0xff => {
                address |= value << (24 - 8 * part);
                rest = next;
            }
            _ => return None,
        }
    }
    None
}

/// Parses a C integer as `strtoul(text, &end, 0)` does, except that `text`
/// must start with a digit. A `0x` prefix means hex, a leading `0` octal, and
/// anything else decimal. Values above `u32::MAX` fail, as `inet_aton` rejects
/// them.
fn c_number(text: &[u8]) -> Option<(u32, &[u8])> {
    if !text.first()?.is_ascii_digit() {
        return None;
    }
    let (radix, digits) = match text {
        [b'0', b'x' | b'X', next, ..] if next.is_ascii_hexdigit() => (16, &text[2..]),
        [b'0', ..] => (8, text),
        _ => (10, text),
    };
    let length = digits
        .iter()
        .take_while(|byte| char::from(**byte).is_digit(radix))
        .count();
    let value = digits[..length].iter().try_fold(0_u32, |value, byte| {
        value
            .checked_mul(radix)?
            .checked_add(char::from(*byte).to_digit(radix)?)
    })?;
    Some((value, &digits[length..]))
}

/// Formats an IPv6 address as glibc `inet_ntop(AF_INET6)` does. The first
/// longest run of two or more zero words becomes `::`. An address with
/// exactly six leading zero words, or five followed by `ffff`, ends in dotted
/// IPv4.
fn ipv6_presentation(address: Ipv6Addr) -> String {
    let words = address.segments();
    let mut best: Option<(usize, usize)> = None;
    let mut run: Option<(usize, usize)> = None;
    for (index, word) in words.iter().enumerate() {
        run = (*word == 0).then(|| run.map_or((index, 1), |(base, length)| (base, length + 1)));
        if let Some((base, length)) = run
            && length >= 2
            && best.is_none_or(|(_, best_length)| length > best_length)
        {
            best = Some((base, length));
        }
    }
    let mut text = String::new();
    for (index, word) in words.iter().enumerate() {
        if let Some((base, length)) = best
            && (base..base + length).contains(&index)
        {
            if index == base {
                text.push(':');
            }
            continue;
        }
        if index != 0 {
            text.push(':');
        }
        if index == 6
            && let Some((0, length)) = best
            && (length == 6 || (length == 5 && words[5] == 0xffff))
        {
            let [.., a, b, c, d] = address.octets();
            write!(text, "{}", Ipv4Addr::new(a, b, c, d)).expect("should write to a String");
            break;
        }
        write!(text, "{word:x}").expect("should write to a String");
    }
    if let Some((base, length)) = best
        && base + length == words.len()
    {
        text.push(':');
    }
    text
}

impl HttpConnectStream {
    /// Establishes a CONNECT tunnel to `authority` on a session that another
    /// owner, such as a pool, keeps.
    ///
    /// The stream does not keep the session and never drains it. Because the
    /// returned future cannot borrow `session`, this call reads the session,
    /// creates the egress source, checks `cancellation`, and calls
    /// `submit_connect` before returning. The future checks
    /// `cancellation` again on its first poll. `cancellation` covers the
    /// request commit and the wait for the final response head, never the
    /// established tunnel.
    #[expect(
        clippy::too_many_arguments,
        reason = "every argument is a distinct tunnel input with no natural grouping"
    )]
    pub fn connect<S: ConnectSession>(
        context: &WorkerContext,
        session: &S,
        reservation: S::Reservation,
        authority: &str,
        timeout: Duration,
        connect_headers: RequestHeaderMap,
        egress_buffer_size: u32,
        cancellation: CancellationToken,
    ) -> LocalConnectFuture<Result<HttpConnectStream, HttpError>> {
        Self::connect_inner(
            context,
            session,
            reservation,
            authority,
            timeout,
            connect_headers,
            egress_buffer_size,
            cancellation,
            false,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "connect's parameters plus reset_on_cancel"
    )]
    pub(crate) fn connect_inner<S: ConnectSession>(
        context: &WorkerContext,
        session: &S,
        reservation: S::Reservation,
        authority: &str,
        timeout: Duration,
        connect_headers: RequestHeaderMap,
        egress_buffer_size: u32,
        cancellation: CancellationToken,
        reset_on_cancel: bool,
    ) -> LocalConnectFuture<Result<HttpConnectStream, HttpError>> {
        let (mut stream, egress) = match Self::construct(
            context,
            session,
            connect_headers,
            egress_buffer_size,
            reset_on_cancel,
        ) {
            Ok(constructed) => constructed,
            Err(error) => return Box::pin(std::future::ready(Err(error))),
        };
        let (send, upstream_port) = match stream.begin_connect(
            context,
            session,
            egress,
            reservation,
            authority,
            &cancellation,
        ) {
            Ok(started) => started,
            Err(error) => return Box::pin(std::future::ready(Err(error))),
        };
        let authority: Box<str> = authority.into();
        Box::pin(async move {
            if cancellation.is_cancellation_requested() {
                drop(send);
                return Err(cancelled());
            }
            stream
                .finish_connect(send, &authority, upstream_port, timeout, &cancellation)
                .await?;
            Ok(stream)
        })
    }

    /// Establishes a CONNECT tunnel to `authority` and takes ownership of the
    /// session.
    ///
    /// Dropping the stream closes it and then drains the session, after
    /// success and after every failure. The returned future does not call a
    /// session method until it is first polled. `cancellation` covers the
    /// request commit and the wait for the final response head, never the
    /// established tunnel.
    #[expect(
        clippy::too_many_arguments,
        reason = "takes the same distinct tunnel inputs as connect"
    )]
    pub fn connect_unique<S: ConnectSession>(
        context: &WorkerContext,
        session: S,
        reservation: S::Reservation,
        authority: &str,
        timeout: Duration,
        connect_headers: RequestHeaderMap,
        egress_buffer_size: u32,
        cancellation: CancellationToken,
    ) -> LocalConnectFuture<Result<HttpConnectStream, HttpError>> {
        Self::connect_unique_inner(
            context,
            session,
            reservation,
            authority,
            timeout,
            connect_headers,
            egress_buffer_size,
            cancellation,
            false,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "connect_unique's parameters plus reset_on_cancel"
    )]
    pub(crate) fn connect_unique_inner<S: ConnectSession>(
        context: &WorkerContext,
        session: S,
        reservation: S::Reservation,
        authority: &str,
        timeout: Duration,
        connect_headers: RequestHeaderMap,
        egress_buffer_size: u32,
        cancellation: CancellationToken,
        reset_on_cancel: bool,
    ) -> LocalConnectFuture<Result<HttpConnectStream, HttpError>> {
        let context = context.clone();
        let authority: Box<str> = authority.into();
        Box::pin(async move {
            let session = Rc::new(session);
            let (mut stream, egress) = match Self::construct(
                &context,
                &*session,
                connect_headers,
                egress_buffer_size,
                reset_on_cancel,
            ) {
                Ok(constructed) => constructed,
                Err(error) => {
                    let _ = session.initiate_drain();
                    return Err(error);
                }
            };
            let owned = Rc::clone(&session);
            stream.drain_session = Some(Box::new(move || {
                let _ = owned.initiate_drain();
            }));
            let (send, upstream_port) = stream.begin_connect(
                &context,
                &*session,
                egress,
                reservation,
                &authority,
                &cancellation,
            )?;
            stream
                .finish_connect(send, &authority, upstream_port, timeout, &cancellation)
                .await?;
            Ok(stream)
        })
    }

    fn construct<S: ConnectSession>(
        context: &WorkerContext,
        session: &S,
        connect_headers: RequestHeaderMap,
        egress_buffer_size: u32,
        reset_on_cancel: bool,
    ) -> Result<(Self, HttpStreamSource), HttpError> {
        let worker_id = session.worker_id();
        let local_address = session.local_address();
        let peer_address = session.peer_address();
        let local_endpoint = session.local_endpoint();
        let peer_endpoint = session.peer_endpoint();
        let egress = HttpStreamSource::new_async_with_host(
            None,
            None,
            egress_buffer_size,
            context.host().clone(),
        )
        .map_err(|error| {
            HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, error.to_string())
        })?;
        let state = Rc::new(StreamState {
            worker_id,
            egress_buffer_size,
            local_address,
            peer_address,
            connected_peer_address: OnceCell::new(),
            local_endpoint,
            peer_endpoint,
            connect_headers: RefCell::new(connect_headers),
            egress: RefCell::new(Some(egress.producer())),
            egress_eom_seen: Cell::new(false),
            egress_error: OnceCell::new(),
            ingress: RefCell::new(HttpSourceHolder::empty()),
            user_session_id: OnceCell::new(),
            callback: RefCell::new(None),
        });
        egress.set_callback(Some(Box::new(EgressCallbacks {
            stream: Rc::downgrade(&state),
        })));
        Ok((
            Self {
                state,
                drain_session: None,
                connect_response: None,
                abort: None,
                completion: None,
                reset_on_cancel,
            },
            egress,
        ))
    }

    /// Builds the CONNECT request and commits it on the session.
    fn begin_connect<S: ConnectSession>(
        &self,
        context: &WorkerContext,
        session: &S,
        egress: HttpStreamSource,
        reservation: S::Reservation,
        authority: &str,
        cancellation: &CancellationToken,
    ) -> Result<(SendFuture, u16), HttpError> {
        assert_eq!(
            context.worker_id(),
            self.state.worker_id,
            "a CONNECT stream must be established on its proxy session's worker"
        );
        if cancellation.is_cancellation_requested() {
            return Err(cancelled());
        }
        let mut request = HttpMessage::new();
        request
            .set_method(HttpMethod::Connect)
            .expect("should set the method of a new message");
        request.set_http_version(1, 1);
        let upstream_port = match request.set_url(authority, false) {
            Ok(url) if url.valid() => url.port(),
            _ => 0,
        };
        let headers = request.headers_mut();
        headers.set(HttpHeaderCode::Host, authority);
        let connect_headers = std::mem::take(&mut *self.state.connect_headers.borrow_mut());
        for (name, value) in connect_headers {
            headers.add(&*name, value);
        }
        if let Some(producer) = self.state.egress_producer() {
            producer.headers(request, false);
        }
        let send = session.submit_connect(
            HttpSourceHolder::new(Box::new(egress)),
            reservation,
            cancellation.clone(),
        );
        Ok((send, upstream_port))
    }

    /// Waits for the final response head. A non-2xx head aborts the egress
    /// and fails the connect with `CONNECT_ERROR`.
    async fn finish_connect(
        &mut self,
        send: SendFuture,
        authority: &str,
        upstream_port: u16,
        timeout: Duration,
        cancellation: &CancellationToken,
    ) -> Result<(), HttpError> {
        let mut response = send.await?;
        self.abort = response.take_abort();
        self.completion = Some(response.completion);
        let completion = response.source.ingress_completion();
        *self.state.ingress.borrow_mut() = response.source;
        self.state.ingress.borrow_mut().set_read_timeout(timeout);
        let head = HeadWait {
            state: &self.state,
            registration: cancellation.wake_registration(),
            completion,
            read: None,
            parked: false,
        }
        .await?;
        self.reset_on_cancel = false;
        let status = head.headers().response_status().unwrap_or_default();
        if status / 100 != 2 {
            self.state.egress_abort(HttpErrorCode::CONNECT_ERROR);
            let rejected =
                ConnectRejected::new(authority.into(), status, head.into_boxed_headers());
            return Err(HttpError::with_message(
                HttpErrorCode::CONNECT_ERROR,
                format!("CONNECT to {authority} failed status={status}"),
            )
            .with_cause(Arc::new(rejected)));
        }
        let headers = head.headers().headers();
        if let Some(peer) = connected_peer(
            headers.get_single_or_empty(b"X-Connected-To"),
            upstream_port,
        ) {
            let _ = self.state.connected_peer_address.set(peer);
        }
        let user_session_id = headers.get_single_or_empty(b"X-FB-Fwdproxy-Request-ID");
        let _ = self.state.user_session_id.set(user_session_id.into());
        self.connect_response = Some(head.into_boxed_headers());
        Ok(())
    }

    /// Ends both directions: stops reading, then ends the egress with EOM.
    /// On an owned HTTP/2 session, stopping a download that is still open
    /// resets the stream with `CANCEL`, which can discard buffered upload
    /// instead of sending that EOM.
    pub fn close(&mut self) {
        self.shutdown_read();
        self.shutdown_write();
    }

    /// Whether the CONNECT response source is still readable.
    pub fn can_read(&self) -> bool {
        self.state.can_read()
    }

    /// Whether the egress source accepts more tunnel bytes.
    pub fn can_write(&self) -> bool {
        self.state.can_write()
    }

    /// Stops reading the CONNECT response source. On an owned HTTP/2
    /// session, stopping a download that is still open resets the stream
    /// with `CANCEL`, which can discard buffered upload; an HTTP/1.1 tunnel
    /// discards what the proxy still sends instead.
    pub fn shutdown_read(&mut self) {
        self.state.shutdown_read();
    }

    /// Ends the egress with EOM.
    pub fn shutdown_write(&mut self) {
        self.state.shutdown_write();
    }

    /// The `X-FB-Fwdproxy-Request-ID` bytes of the CONNECT response, or empty.
    pub fn extract_user_session_id(&self) -> &[u8] {
        self.state.user_session_id.get().map_or(&[], |id| &**id)
    }

    /// The proxy session's local address.
    pub fn local_address(&self) -> &SocketAddress {
        &self.state.local_address
    }

    /// The address from the CONNECT response's single numeric
    /// `X-Connected-To` field, with the authority's port. Falls back to the
    /// proxy session's peer address.
    pub fn peer_address(&self) -> &SocketAddress {
        self.state
            .connected_peer_address
            .get()
            .unwrap_or(&self.state.peer_address)
    }

    /// The error the egress source completed with, if any.
    pub fn egress_error(&self) -> Option<&HttpError> {
        self.state.egress_error.get()
    }

    /// The worker that owns the stream and its proxy session.
    pub fn worker_id(&self) -> WorkerId {
        self.state.worker_id
    }

    /// The tunnel exchange's completion, signalled when the driver removes
    /// its stream. Success does not mean the tunnel's bytes were flushed.
    pub fn completion(&self) -> ExchangeCompletion {
        self.completion
            .clone()
            .expect("an established tunnel's driver committed its stream")
    }

    /// The proxy session's local endpoint.
    pub(crate) fn local_endpoint(&self) -> &TransportEndpoint {
        &self.state.local_endpoint
    }

    /// The proxy session's immediate peer endpoint, never `X-Connected-To`.
    pub(crate) fn peer_endpoint(&self) -> &TransportEndpoint {
        &self.state.peer_endpoint
    }

    pub(crate) fn egress_buffer_size(&self) -> u32 {
        self.state.egress_buffer_size
    }

    pub(crate) fn egress_body(&self, body: BufQueue) -> FlowControlState {
        self.state.egress_body(body)
    }

    pub(crate) fn egress_eom(&self) -> bool {
        self.state.egress_eom()
    }

    pub(crate) fn egress_abort(&self, error: HttpErrorCode) -> bool {
        self.state.egress_abort(error)
    }

    /// Resets the stream with `CANCEL`, even after egress EOM, and closes both
    /// directions. The session resets the stream first, so the egress abort
    /// and the ingress stop that follow do not send a second reset. A panic
    /// from the session abort is returned after both directions are closed.
    #[must_use]
    pub(crate) fn abort_with_reset(&mut self) -> Option<Box<dyn Any + Send>> {
        let panic = self
            .abort
            .take()
            .and_then(|abort| catch_unwind(AssertUnwindSafe(|| abort.abort())).err());
        self.state.egress_abort(HttpErrorCode::CANCEL);
        self.state.stop_ingress(Some(HttpErrorCode::CANCEL));
        panic
    }

    /// Runs `operation` on the CONNECT response source holder.
    pub(crate) fn with_ingress_source<R>(
        &self,
        operation: impl FnOnce(&mut HttpSourceHolder) -> R,
    ) -> R {
        operation(&mut self.state.ingress.borrow_mut())
    }

    /// Installs the callback that egress source events are forwarded to. The
    /// slot does not own the callback.
    pub(crate) fn set_http_stream_source_callback(
        &self,
        callback: Option<Weak<dyn HttpStreamSourceSharedCallback>>,
    ) {
        *self.state.callback.borrow_mut() = callback;
    }
}

impl Drop for HttpConnectStream {
    fn drop(&mut self) {
        let panic = if self.reset_on_cancel && self.abort.is_some() {
            self.abort_with_reset()
        } else {
            self.close();
            None
        };
        if let Some(drain) = self.drain_session.take() {
            drain();
        }
        if let Some(payload) = panic {
            if std::thread::panicking() {
                discard_panic(payload);
            } else {
                resume_unwind(payload);
            }
        }
    }
}

/// The wait for the final CONNECT response head. Informational heads are
/// skipped.
///
/// Each poll first samples the caller's token through a wake registration, so
/// a cancellation from any thread wakes a parked wait. A header read that has
/// returned `Pending` is never polled after a sampled cancellation, because
/// polling it could consume a head that the cancellation supersedes.
struct HeadWait<'a> {
    state: &'a StreamState,
    registration: CancellationWakeRegistration,
    completion: Option<IngressCompletion>,
    read: Option<LocalSourceFuture<Result<HttpHeaderEvent, HttpError>>>,
    parked: bool,
}

impl HeadWait<'_> {
    fn cancel(&mut self) -> HttpError {
        drop(self.read.take());
        let committed = self
            .completion
            .as_ref()
            .and_then(IngressCompletion::snapshot);
        self.state.stop_ingress(Some(HttpErrorCode::CORO_CANCELLED));
        if let Some(Err(error)) = committed {
            return error;
        }
        let mut error = HttpError::with_message(HttpErrorCode::CORO_CANCELLED, b"Read cancelled");
        if let Some(Err(mut stopped)) = self
            .completion
            .as_ref()
            .and_then(IngressCompletion::snapshot)
        {
            error.set_http_message(stopped.take_http_message());
        }
        error
    }
}

impl Future for HeadWait<'_> {
    type Output = Result<HttpHeaderEvent, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let cancelled = this.registration.update_waker(context.waker());
        loop {
            if cancelled && this.parked {
                return Poll::Ready(Err(this.cancel()));
            }
            let state = this.state;
            let read = this
                .read
                .get_or_insert_with(|| state.ingress.borrow_mut().read_header_event());
            match read.as_mut().poll(context) {
                Poll::Pending => {
                    this.parked = true;
                    if !cancelled {
                        return Poll::Pending;
                    }
                }
                Poll::Ready(result) => {
                    this.read = None;
                    this.parked = false;
                    let mut event = match result {
                        Ok(event) => event,
                        Err(error) => return Poll::Ready(Err(error)),
                    };
                    if event.is_final().unwrap_or(true) {
                        return Poll::Ready(Ok(event));
                    }
                }
            }
        }
    }
}

/// Access to the final 2xx CONNECT response head that an established
/// [`HttpConnectStream`] retains.
pub trait ConnectResponseHeadExt {
    /// The retained head, until it is taken.
    fn connect_response(&self) -> Option<&HttpMessage>;

    /// Takes the retained head. Later calls return `None`.
    fn take_connect_response(&mut self) -> Option<HttpMessage>;
}

impl ConnectResponseHeadExt for HttpConnectStream {
    fn connect_response(&self) -> Option<&HttpMessage> {
        self.connect_response.as_deref()
    }

    fn take_connect_response(&mut self) -> Option<HttpMessage> {
        self.connect_response.take().map(|head| *head)
    }
}

/// The final non-2xx CONNECT response that failed a connect.
///
/// It is the cause of the `CONNECT_ERROR` `HttpError` and displays the same
/// message.
#[derive(Debug, thiserror::Error)]
#[error("CONNECT to {authority} failed status={status}")]
pub struct ConnectRejected {
    authority: Box<str>,
    status: u16,
    response: Box<HttpMessage>,
}

impl ConnectRejected {
    pub(crate) fn new(authority: Box<str>, status: u16, response: Box<HttpMessage>) -> Self {
        Self {
            authority,
            status,
            response,
        }
    }

    /// The CONNECT authority.
    pub fn authority(&self) -> &str {
        &self.authority
    }

    /// The final response status.
    pub fn status_code(&self) -> u16 {
        self.status
    }

    /// The final response head. Its body was discarded.
    pub fn response(&self) -> &HttpMessage {
        &self.response
    }
}

/// The rejection that failed a connect, if `error` is one.
///
/// Only a final non-2xx head yields one. A peer reset, `READ_TIMEOUT`,
/// cancellation, session failure, or dial failure does not, even when its code
/// is also `CONNECT_ERROR`.
pub fn connect_rejection(error: &HttpError) -> Option<&ConnectRejected> {
    error.source()?.downcast_ref()
}

/// Resets the stream of an established CONNECT tunnel.
pub trait ConnectAbortExt {
    /// Resets the tunnel's stream with `CANCEL` and closes both directions.
    ///
    /// The reset is sent even after the upload has half-closed, and while the
    /// response is still streaming. Pending and later reads fail with
    /// `CANCEL`, deferred and later writes fail, and waiting readers and
    /// writers wake. On HTTP/1.1 it starts the proxy session's drain, which
    /// ends the connection with a TCP reset, even after the upload has
    /// half-closed.
    ///
    /// The abort does not send a frame once the proxy's END_STREAM has arrived
    /// and the upload EOM was sent. It then discards the unread bytes. It also
    /// does not send a frame when either side already reset the stream, or
    /// when it is repeated. After a proxy reset, the transport's reads keep
    /// reporting the proxy's error code.
    ///
    /// Call it from owner-local code. The session records the cancel and
    /// resets the stream in its driver's next turn.
    ///
    /// # Panics
    ///
    /// If a waker that the abort runs panics, the panic resumes after both
    /// directions are closed.
    fn abort(&mut self);
}

impl ConnectAbortExt for HttpConnectStream {
    fn abort(&mut self) {
        if let Some(payload) = self.abort_with_reset() {
            resume_unwind(payload);
        }
    }
}

impl ConnectAbortExt for HttpConnectAsyncTransport {
    fn abort(&mut self) {
        self.abort_with_reset();
    }
}

/// Like [`HttpConnectStream::connect`], but resets the CONNECT stream with
/// `CANCEL` if the connect ends before the final response head.
///
/// The reset happens if the connect future is cancelled, fails, or is
/// dropped after the request is committed and before the final response head
/// is read. This holds even if the session has already marked the stream
/// upgraded.
///
/// The reset covers only the connect future. Once it returns the stream,
/// dropping the stream takes the default teardown, which resets a stream
/// whose download is still open. To discard an established stream that was
/// never handed on, reset it with [`ConnectAbortExt::abort`].
///
/// # Panics
///
/// If a waker that the reset runs panics, the teardown still finishes, and the
/// panic resumes from the drop that ran it. If that drop runs while the thread
/// is already unwinding, the panic is discarded instead.
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors HttpConnectStream::connect with the reset-on-cancel option"
)]
pub fn connect_with_reset_on_cancel<S: ConnectSession>(
    context: &WorkerContext,
    session: &S,
    reservation: S::Reservation,
    authority: &str,
    timeout: Duration,
    connect_headers: RequestHeaderMap,
    egress_buffer_size: u32,
    cancellation: CancellationToken,
) -> LocalConnectFuture<Result<HttpConnectStream, HttpError>> {
    HttpConnectStream::connect_inner(
        context,
        session,
        reservation,
        authority,
        timeout,
        connect_headers,
        egress_buffer_size,
        cancellation,
        true,
    )
}

/// Like [`HttpConnectStream::connect_unique`], with the reset-on-cancel
/// teardown of [`connect_with_reset_on_cancel`]. The session still drains.
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors HttpConnectStream::connect_unique with the reset-on-cancel option"
)]
pub fn connect_unique_with_reset_on_cancel<S: ConnectSession>(
    context: &WorkerContext,
    session: S,
    reservation: S::Reservation,
    authority: &str,
    timeout: Duration,
    connect_headers: RequestHeaderMap,
    egress_buffer_size: u32,
    cancellation: CancellationToken,
) -> LocalConnectFuture<Result<HttpConnectStream, HttpError>> {
    HttpConnectStream::connect_unique_inner(
        context,
        session,
        reservation,
        authority,
        timeout,
        connect_headers,
        egress_buffer_size,
        cancellation,
        true,
    )
}
