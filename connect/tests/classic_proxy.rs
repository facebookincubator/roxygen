/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A downstream `UniplexSession` for the proxy fixtures that observe the
//! RST_STREAM frames a proxy session receives through a session lifecycle
//! observer.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;

use roxygen_core::connection::ConnectionContext;
use roxygen_core::connection::TransportSecurity;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::handler::HandlerSessionContext;
use roxygen_core::handler::HttpHandler;
use roxygen_core::handler::HttpHandlerRef;
use roxygen_core::handler::LocalHandlerFuture;
use roxygen_core::http::CodecProtocol;
use roxygen_core::http::TransportDirection;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::worker::WorkerContext;
use roxygen_server::acceptor::ServerSessionConfig;
use roxygen_session::driver::RunSummary;
use roxygen_session::driver::SessionConfig;
use roxygen_session::driver::SessionTransport;
use roxygen_session::http2::Http2SessionConfig;
use roxygen_session::http2::StreamReceiveWindowMode;
use roxygen_session::session::LifecycleObserver;
use roxygen_session::uniplex::UniplexSession;
use roxygen_transport::byte_stream::ByteStreamTransport;
use roxygen_transport::byte_stream::OwnedByteStream;
use roxygen_transport::byte_stream::PeerIdentity;
use tokio::sync::watch;

/// One classic proxy session on the test worker.
pub(crate) struct ClassicConnection {
    transport: Rc<dyn SessionTransport>,
    context: WorkerContext,
    completion: watch::Receiver<Option<Result<RunSummary, HttpError>>>,
}

impl ClassicConnection {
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
                        b"classic proxy session scope failed",
                    )
                })?;
            }
        })
    }
}

struct ConnectionHandler {
    handler: HttpHandlerRef,
    connection: Arc<ConnectionContext>,
}

impl HttpHandler for ConnectionHandler {
    fn handle_request(
        &self,
        context: HandlerSessionContext,
        request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        match context.with_connection_context(Arc::clone(&self.connection)) {
            Ok(context) => self.handler.handle_request(context, request),
            Err(error) => Box::pin(std::future::ready(Err(error))),
        }
    }
}

/// Serves `handler` on a downstream `UniplexSession` with the session
/// settings `config` names, and observes the session with `observer`.
pub(crate) fn serve_classic(
    context: &WorkerContext,
    transport: OwnedByteStream,
    protocol: CodecProtocol,
    handler: HttpHandlerRef,
    config: &ServerSessionConfig,
    observer: Rc<dyn LifecycleObserver>,
) -> Result<ClassicConnection, HttpError> {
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
    let transport: Rc<dyn SessionTransport> = Rc::new(transport);
    let mut io = SessionConfig {
        buffer_limit: config.connection_flow_control as usize,
        ingress_buffer_limit: config.stream_flow_control,
        maximum_read_size: config.stream_flow_control as usize,
        read_allocation_size: config.read_allocation_size,
        maximum_write_size: config.byte_stream_limits.maximum_write_size(),
        read_timeout: config.connection_idle_timeout,
        stream_read_timeout: config.stream_read_timeout,
        write_timeout: config.write_timeout,
        drain_request_body_on_drop: false,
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
    let handler: HttpHandlerRef = Rc::new(ConnectionHandler {
        handler,
        connection,
    });
    let (session, _handle) = match protocol {
        CodecProtocol::Http2 => UniplexSession::new_http2(
            context.clone(),
            TransportDirection::Downstream,
            Rc::clone(&transport),
            Some(handler),
            io,
            Http2SessionConfig {
                settings: config.settings.clone(),
                connection_receive_window: config.connection_flow_control,
                stream_receive_window: config
                    .settings
                    .iter()
                    .find(|setting| setting.identifier == 4)
                    .and_then(|setting| u32::try_from(setting.value).ok())
                    .unwrap_or(config.stream_flow_control),
                stream_receive_window_mode: StreamReceiveWindowMode::PreserveConfigured,
                max_concurrent_outgoing_streams: config.max_concurrent_outgoing_streams,
                rate_limits: config.http2_rate_limits,
                goaway_timeout: config.goaway_timeout,
                abort_streams_on_eof: config.abort_http2_streams_on_eof,
                ..Http2SessionConfig::default()
            },
        )?,
        _ => UniplexSession::new(
            context.clone(),
            TransportDirection::Downstream,
            Rc::clone(&transport),
            Some(handler),
            io,
        )?,
    };
    session.add_lifecycle_observer(observer)?;
    let (completed, completion) = watch::channel(None);
    context
        .register_scope(async move {
            let _ = completed.send_replace(Some(session.run().await));
        })
        .map_err(|error| {
            HttpError::with_message(HttpErrorCode::DROPPED, error.to_string().as_bytes())
        })?
        .activate()
        .map_err(|error| {
            HttpError::with_message(HttpErrorCode::DROPPED, error.to_string().as_bytes())
        })?
        .detach();
    Ok(ClassicConnection {
        transport,
        context: context.clone(),
        completion,
    })
}
