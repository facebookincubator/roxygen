/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A downstream owned driver for the proxy fixtures, configured the way the
//! server's acceptor configures one and recording the HTTP/2 frames at its
//! transport.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use roxygen_core::buf_queue::BufQueue;
use roxygen_core::connection::ConnectionContext;
use roxygen_core::connection::TransportSecurity;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::handler::HandlerSessionContext;
use roxygen_core::handler::HttpHandlerRef;
use roxygen_core::handler::LocalHandlerFuture;
use roxygen_core::http::CodecProtocol;
use roxygen_core::hybrid_source::HttpHybridSource;
use roxygen_core::ids::StreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::message::HttpMessage;
use roxygen_core::source_holder::HolderBodyRead;
use roxygen_core::source_holder::HolderHeaderRead;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_core::stream_source::HttpStreamSourceOwner;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::worker::WorkerContext;
use roxygen_server::acceptor::ServerSessionConfig;
use roxygen_session::driver::RunSummary;
use roxygen_session::driver::SessionConfig;
use roxygen_session::driver::SessionRead;
use roxygen_session::driver::SessionReader;
use roxygen_session::driver::SessionTransport;
use roxygen_session::driver::SessionWriteCompletion;
use roxygen_session::driver::SessionWriteQueue;
use roxygen_session::http2::Http2SessionConfig;
use roxygen_session::http2::StreamReceiveWindowMode;
use roxygen_session::owned::OwnedApplication;
use roxygen_session::owned::OwnedExchange;
use roxygen_transport::byte_event::ByteEventWriteFlags;
use roxygen_transport::byte_stream::ByteStreamTransport;
use roxygen_transport::byte_stream::LocalTransportFuture;
use roxygen_transport::byte_stream::OwnedByteStream;
use roxygen_transport::byte_stream::PeerIdentity;
use roxygen_transport::byte_stream::TransportWriteError;
use roxygen_transport::byte_stream::WriteInfo;
use tokio::sync::watch;

pub(crate) type PeerResets = Arc<Mutex<Vec<(StreamId, HttpErrorCode)>>>;

/// One owned proxy session on the test worker.
pub(crate) struct ProxyConnection {
    transport: Rc<dyn SessionTransport>,
    context: WorkerContext,
    completion: watch::Receiver<Option<Result<RunSummary, HttpError>>>,
    wire: WireLog,
}

impl ProxyConnection {
    /// The HTTP/2 frames this connection carried. Empty on HTTP/1.1, which
    /// has no frames to record.
    pub(crate) fn wire(&self) -> WireLog {
        self.wire.clone()
    }

    pub(crate) fn cancel(&self) {
        let _ = self.transport.close_with_reset(&self.context);
    }

    pub(crate) fn wait_closed(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<RunSummary, HttpError>> + 'static>> {
        let mut completion = self.completion.clone();
        Box::pin(async move {
            loop {
                if let Some(result) = completion.borrow().clone() {
                    return result;
                }
                completion.changed().await.map_err(|_| {
                    HttpError::with_message(
                        HttpErrorCode::INTERNAL_ERROR,
                        b"proxy session scope failed",
                    )
                })?;
            }
        })
    }
}

struct ProxyApp {
    handler: HttpHandlerRef,
    connection: Arc<ConnectionContext>,
    /// Where an HTTP/1.1 peer reset is recorded. HTTP/2 resets come from the
    /// wire, since the driver does not report every `RST_STREAM` it receives.
    resets: Option<PeerResets>,
    base: HandlerSessionContext,
    owner: std::rc::Rc<std::cell::RefCell<Option<roxygen_runtime::keep_alive::KeepAliveOwner<()>>>>,
}

enum ExchangeState {
    Awaiting,
    Handling(LocalHandlerFuture),
    Responding {
        response: HttpSourceHolder,
        header: Option<HolderHeaderRead>,
        body: Option<HolderBodyRead>,
    },
    Failed(HttpError),
}

struct ProxyExchange {
    stream: StreamId,
    handler: HttpHandlerRef,
    connection: Arc<ConnectionContext>,
    resets: Option<PeerResets>,
    base: HandlerSessionContext,
    state: ExchangeState,
}

impl OwnedApplication for ProxyApp {
    type Exchange = ProxyExchange;
    fn new_exchange(&self, stream: StreamId, _ingress: IngressCompletion) -> ProxyExchange {
        ProxyExchange {
            stream,
            handler: Rc::clone(&self.handler),
            connection: Arc::clone(&self.connection),
            resets: self.resets.clone(),
            base: self.base.clone(),
            state: ExchangeState::Awaiting,
        }
    }
}

impl ProxyExchange {
    fn poll_handler(&mut self, context: &mut Context<'_>) -> Poll<Result<(), HttpError>> {
        let ExchangeState::Handling(future) = &mut self.state else {
            return Poll::Ready(Ok(()));
        };
        let result = std::task::ready!(future.as_mut().poll(context));
        self.state = match result {
            Ok(response) => ExchangeState::Responding {
                response,
                header: None,
                body: None,
            },
            Err(error) => ExchangeState::Failed(error),
        };
        Poll::Ready(Ok(()))
    }
}

impl OwnedExchange for ProxyExchange {
    fn request(&mut self, head: Box<HttpMessage>, body: HttpStreamSourceOwner, eom: bool) {
        let head = match HttpHeaderEvent::from_boxed_headers(head, eom) {
            Ok(head) => head,
            Err(error) => {
                self.state = ExchangeState::Failed(HttpError::with_message(
                    HttpErrorCode::INTERNAL_ERROR,
                    error.to_string().as_bytes(),
                ));
                return;
            }
        };
        let source = if body.source().is_some() {
            HttpHybridSource::from_header_event(head, body.into_source_holder())
        } else {
            HttpHybridSource::from_header_event_only(head)
        }
        .with_stream_id(self.stream);
        let context = self
            .base
            .clone()
            .with_connection_context(Arc::clone(&self.connection))
            .expect("connection context");
        self.state = ExchangeState::Handling(
            self.handler
                .handle_request(context, HttpSourceHolder::new(Box::new(source))),
        );
    }

    fn poll_headers(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        std::task::ready!(self.poll_handler(context))?;
        match &mut self.state {
            ExchangeState::Responding {
                response, header, ..
            } => {
                if header.is_none() {
                    *header = Some(response.read_header_event_unboxed());
                }
                let read = header.as_mut().expect("header read");
                let result = std::task::ready!(Pin::new(read).poll(context));
                *header = None;
                Poll::Ready(result)
            }
            ExchangeState::Failed(error) => Poll::Ready(Err(error.clone())),
            _ => Poll::Pending,
        }
    }

    fn poll_body(
        &mut self,
        context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        match &mut self.state {
            ExchangeState::Responding { response, body, .. } => {
                if body.is_none() {
                    *body = Some(response.read_body_event_unboxed(maximum));
                }
                let read = body.as_mut().expect("body read");
                let result = std::task::ready!(Pin::new(read).poll(context));
                *body = None;
                Poll::Ready(result)
            }
            ExchangeState::Failed(error) => Poll::Ready(Err(error.clone())),
            _ => Poll::Pending,
        }
    }

    fn handler_active(&self) -> bool {
        matches!(self.state, ExchangeState::Handling(_))
    }

    fn cancel(&mut self, error: &HttpError, peer_reset: bool) {
        if peer_reset && let Some(resets) = &self.resets {
            resets
                .lock()
                .expect("resets")
                .push((self.stream, error.code()));
        }
    }

    fn response_complete(&mut self) {}
    fn complete(self) {}
}

/// Serves `handler` on a downstream owned driver with the session settings
/// `config` names, recording peer resets in `resets`.
pub(crate) fn serve_proxy(
    context: &WorkerContext,
    transport: OwnedByteStream,
    protocol: CodecProtocol,
    handler: HttpHandlerRef,
    config: &ServerSessionConfig,
    resets: PeerResets,
) -> Result<ProxyConnection, HttpError> {
    let limits = transport.limits(context)?;
    let connection = Arc::new(
        ConnectionContext::new(
            transport.local_endpoint(context)?,
            transport.peer_endpoint(context)?,
            TransportSecurity::Plaintext,
            ByteStreamTransport::peer_identity(&transport, context)?.map(PeerIdentity::into_shared),
        )
        .with_http_protocol(protocol),
    );
    let wire = WireLog::new(Arc::clone(&resets));
    let transport: Rc<dyn SessionTransport> = if protocol == CodecProtocol::Http2 {
        Rc::new(WireTransport {
            inner: transport,
            wire: wire.clone(),
        })
    } else {
        Rc::new(transport)
    };
    let mut io = SessionConfig {
        buffer_limit: config.connection_flow_control as usize,
        ingress_buffer_limit: config.stream_flow_control,
        maximum_read_size: config.stream_flow_control as usize,
        read_allocation_size: config.read_allocation_size,
        maximum_write_size: config.byte_stream_limits.maximum_write_size(),
        read_timeout: config.connection_idle_timeout,
        stream_read_timeout: config.stream_read_timeout,
        write_timeout: config.write_timeout,
        drain_request_body_on_drop: protocol == CodecProtocol::Http11,
        wait_for_http1_response_on_drain: false,
        abort_exchanges_on_eof: config.abort_exchanges_on_eof,
        deliver_ingress_before_abort: false,
        unframed_bodiless_http1_requests: false,
        non_abortive_close: config.non_abortive_close,
        exact_method_tokens: config.exact_method_tokens,
        verbatim_http2_header_values: config.verbatim_http2_header_values,
        add_date_header_to_response: config.add_date_header_to_response,
    };
    io.maximum_read_size = io.maximum_read_size.min(limits.maximum_read_size());
    io.read_allocation_size = io.read_allocation_size.min(limits.maximum_read_size());
    io.maximum_write_size = io.maximum_write_size.min(limits.maximum_write_size());
    let owner = roxygen_runtime::keep_alive::KeepAliveOwner::new(());
    let app = ProxyApp {
        handler,
        connection,
        resets: (protocol != CodecProtocol::Http2).then_some(resets),
        base: HandlerSessionContext::acquire(&owner).expect("keep alive"),
        owner: std::rc::Rc::new(std::cell::RefCell::new(Some(owner))),
    };
    let owner = std::rc::Rc::clone(&app.owner);
    let run: Pin<Box<dyn Future<Output = Result<RunSummary, HttpError>>>> = match protocol {
        CodecProtocol::Http2 => {
            let stream_receive_window = config
                .settings
                .iter()
                .rev()
                .find(|setting| setting.identifier == 4)
                .and_then(|setting| u32::try_from(setting.value).ok())
                .unwrap_or(config.stream_flow_control);
            let (session, _handle) = roxygen_session::owned_h2::OwnedH2Session::new(
                app,
                roxygen_session::owned_h2::OwnedH2Options {
                    context: context.clone(),
                    transport: Rc::clone(&transport),
                    io,
                    http2: Http2SessionConfig {
                        settings: config.settings.clone(),
                        connection_receive_window: config.connection_flow_control,
                        stream_receive_window,
                        stream_receive_window_mode: StreamReceiveWindowMode::PreserveConfigured,
                        rate_limits: config.http2_rate_limits,
                        goaway_timeout: config.goaway_timeout,
                        abort_streams_on_eof: config.abort_http2_streams_on_eof,
                        deadlines: config.owned_deadlines,
                        ..Http2SessionConfig::default()
                    },
                },
            )?;
            Box::pin(session.run())
        }
        _ => {
            let (session, _handle) = roxygen_session::owned_h1::OwnedH1Session::new(
                app,
                roxygen_session::owned_h1::OwnedH1Options {
                    context: context.clone(),
                    transport: Rc::clone(&transport),
                    io,
                    http1: roxygen_session::owned_h1::Http1DriverConfig {
                        deadlines: config.owned_deadlines,
                        ..roxygen_session::owned_h1::Http1DriverConfig::default()
                    },
                },
            )?;
            Box::pin(session.run())
        }
    };
    let (completed, completion) = watch::channel(None);
    context
        .register_scope(async move {
            let result = run.await;
            let owner = owner.borrow_mut().take();
            if let Some(mut owner) = owner {
                owner.finalize().await;
            }
            let _ = completed.send_replace(Some(result));
        })
        .map_err(|error| {
            HttpError::with_message(HttpErrorCode::DROPPED, error.to_string().as_bytes())
        })?
        .activate()
        .map_err(|error| {
            HttpError::with_message(HttpErrorCode::DROPPED, error.to_string().as_bytes())
        })?
        .detach();
    Ok(ProxyConnection {
        transport,
        context: context.clone(),
        completion,
        wire,
    })
}

/// The HTTP/2 frames one proxy connection carried, taken from the bytes at
/// its transport rather than from callbacks the driver may suppress. That
/// independence is the point: the driver ignores a reset for a stream it no
/// longer holds and suppresses a repeated cancellation, so only the wire can
/// show a duplicate `RST_STREAM` or one sent after a tunnel completed.
#[derive(Clone)]
pub(crate) struct WireLog(Arc<Mutex<WireState>>);

struct WireState {
    /// Shared with the fixture, which aggregates every connection's resets.
    resets: PeerResets,
    /// Unparsed bytes in each direction, and the client preface still to skip.
    ingress: Vec<u8>,
    preface: usize,
    egress: Vec<u8>,
    /// `WINDOW_UPDATE` credit the client returned, per stream.
    window_updates: Vec<(StreamId, u32)>,
    /// `DATA` bytes the proxy sent, per stream. The frame length is what flow
    /// control counts, padding included.
    data_sent: Vec<(StreamId, usize)>,
}

impl WireLog {
    fn new(resets: PeerResets) -> Self {
        Self(Arc::new(Mutex::new(WireState {
            resets,
            ingress: Vec::new(),
            preface: 24,
            egress: Vec::new(),
            window_updates: Vec::new(),
            data_sent: Vec::new(),
        })))
    }

    /// The flow-control credit the client returned for `stream` in all.
    pub(crate) fn stream_credit(&self, stream: StreamId) -> u64 {
        self.0
            .lock()
            .expect("wire")
            .window_updates
            .iter()
            .filter(|(id, _)| *id == stream)
            .map(|(_, credit)| u64::from(*credit))
            .sum()
    }

    /// The `DATA` bytes the proxy has put on the wire for `stream`.
    pub(crate) fn data_sent(&self, stream: StreamId) -> usize {
        self.0
            .lock()
            .expect("wire")
            .data_sent
            .iter()
            .filter(|(id, _)| *id == stream)
            .map(|(_, bytes)| *bytes)
            .sum()
    }

    fn feed_ingress(&self, bytes: &[u8]) {
        let mut state = self.0.lock().expect("wire");
        state.ingress.extend_from_slice(bytes);
        let skip = state.preface.min(state.ingress.len());
        state.ingress.drain(..skip);
        state.preface -= skip;
        for frame in take_frames(&mut state.ingress) {
            match frame.kind {
                3 if frame.payload.len() >= 4 => {
                    let code = u32::from_be_bytes(frame.payload[..4].try_into().expect("code"));
                    let code = HttpErrorCode::from_u16(u16::try_from(code).unwrap_or(u16::MAX));
                    state
                        .resets
                        .lock()
                        .expect("resets")
                        .push((frame.stream, code));
                }
                8 if frame.payload.len() >= 4 => {
                    let credit = u32::from_be_bytes(frame.payload[..4].try_into().expect("credit"))
                        & 0x7fff_ffff;
                    state.window_updates.push((frame.stream, credit));
                }
                _ => {}
            }
        }
    }

    fn feed_egress(&self, bytes: &[u8]) {
        let mut state = self.0.lock().expect("wire");
        state.egress.extend_from_slice(bytes);
        for frame in take_frames(&mut state.egress) {
            if frame.kind == 0 {
                state.data_sent.push((frame.stream, frame.length));
            }
        }
    }
}

struct Frame {
    kind: u8,
    stream: StreamId,
    length: usize,
    /// Kept only for the small frames the log decodes.
    payload: Vec<u8>,
}

/// Removes every whole frame from `buffer`, leaving a partial one in place.
fn take_frames(buffer: &mut Vec<u8>) -> Vec<Frame> {
    let mut frames = Vec::new();
    while buffer.len() >= 9 {
        let length =
            (usize::from(buffer[0]) << 16) | (usize::from(buffer[1]) << 8) | usize::from(buffer[2]);
        if buffer.len() < 9 + length {
            break;
        }
        let kind = buffer[3];
        let stream = u32::from_be_bytes(buffer[5..9].try_into().expect("stream")) & 0x7fff_ffff;
        let payload = if length <= 8 {
            buffer[9..9 + length].to_vec()
        } else {
            Vec::new()
        };
        buffer.drain(..9 + length);
        frames.push(Frame {
            kind,
            stream: StreamId::new(u64::from(stream)),
            length,
            payload,
        });
    }
    frames
}

/// A transport that records the HTTP/2 frames it carries and otherwise
/// forwards to the byte stream under it, reader and write queue included.
struct WireTransport {
    inner: OwnedByteStream,
    wire: WireLog,
}

struct WireReader {
    inner: Box<dyn SessionReader>,
    wire: WireLog,
}

impl WireReader {
    fn record(
        &self,
        poll: Poll<Result<SessionRead, HttpError>>,
    ) -> Poll<Result<SessionRead, HttpError>> {
        poll.map(|result| {
            result.map(|read| {
                let eof = read.is_eof();
                let data = read.into_data();
                for segment in data.segments() {
                    self.wire.feed_ingress(segment);
                }
                SessionRead::new(data, eof)
            })
        })
    }
}

impl SessionReader for WireReader {
    fn start_read(&mut self, maximum: usize, allocation_size: usize) -> Result<(), HttpError> {
        self.inner.start_read(maximum, allocation_size)
    }
    fn poll_read(&mut self, context: &mut Context<'_>) -> Poll<Result<SessionRead, HttpError>> {
        let poll = self.inner.poll_read(context);
        self.record(poll)
    }
    fn poll_start_read(
        &mut self,
        context: &mut Context<'_>,
        maximum: usize,
        allocation_size: usize,
    ) -> Poll<Result<SessionRead, HttpError>> {
        let poll = self
            .inner
            .poll_start_read(context, maximum, allocation_size);
        self.record(poll)
    }
    fn is_drained(&self) -> bool {
        self.inner.is_drained()
    }
    fn peer_closed(&self) -> bool {
        self.inner.peer_closed()
    }
}

struct WireWriteQueue {
    inner: Box<dyn SessionWriteQueue>,
    wire: WireLog,
}

impl SessionWriteQueue for WireWriteQueue {
    fn can_write(&self, bytes: usize) -> bool {
        self.inner.can_write(bytes)
    }
    fn start_write(&mut self, data: BufQueue) -> Result<(), HttpError> {
        for segment in data.segments() {
            self.wire.feed_egress(segment);
        }
        self.inner.start_write(data)
    }
    fn poll_complete(&mut self, context: &mut Context<'_>) -> Poll<SessionWriteCompletion> {
        self.inner.poll_complete(context)
    }
    fn is_idle(&self) -> bool {
        self.inner.is_idle()
    }
    fn is_saturated(&self) -> bool {
        self.inner.is_saturated()
    }
}

impl SessionTransport for WireTransport {
    fn try_write_queue(
        &self,
        context: &WorkerContext,
        maximum_write_size: usize,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn SessionWriteQueue>>, HttpError> {
        Ok(SessionTransport::try_write_queue(
            &self.inner,
            context,
            maximum_write_size,
            timeout,
            cancellation,
        )?
        .map(|inner| {
            Box::new(WireWriteQueue {
                inner,
                wire: self.wire.clone(),
            }) as Box<dyn SessionWriteQueue>
        }))
    }

    fn try_reader(
        &self,
        context: &WorkerContext,
        timeout: Duration,
        cancellation: CancellationToken,
    ) -> Result<Option<Box<dyn SessionReader>>, HttpError> {
        Ok(
            SessionTransport::try_reader(&self.inner, context, timeout, cancellation)?.map(
                |inner| {
                    Box::new(WireReader {
                        inner,
                        wire: self.wire.clone(),
                    }) as Box<dyn SessionReader>
                },
            ),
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
        let read = SessionTransport::read(
            &self.inner,
            context,
            maximum,
            allocation_size,
            timeout,
            cancellation,
        );
        let wire = self.wire.clone();
        Box::pin(async move {
            read.await.map(|read| {
                let eof = read.is_eof();
                let data = read.into_data();
                for segment in data.segments() {
                    wire.feed_ingress(segment);
                }
                SessionRead::new(data, eof)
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
        for segment in data.segments() {
            self.wire.feed_egress(segment);
        }
        SessionTransport::write(&self.inner, context, data, flags, timeout, cancellation)
    }

    fn shutdown_write(&self, context: &WorkerContext) -> Result<(), HttpError> {
        SessionTransport::shutdown_write(&self.inner, context)
    }
    fn close(&self, context: &WorkerContext) -> Result<(), HttpError> {
        SessionTransport::close(&self.inner, context)
    }
    fn close_with_reset(&self, context: &WorkerContext) -> Result<(), HttpError> {
        SessionTransport::close_with_reset(&self.inner, context)
    }
    fn peer_identity(&self, context: &WorkerContext) -> Result<Option<PeerIdentity>, HttpError> {
        SessionTransport::peer_identity(&self.inner, context)
    }
}
