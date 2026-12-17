/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Owned client sessions on `roxygen_h3`'s owned HTTP/3 client.

use std::future::Future;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use mvfstr_proto::ClientConfig;
use roxygen_core::connection::ConnectionContext;
use roxygen_core::connection::TransportEndpoint;
use roxygen_core::connection::TransportSecurity;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::http::CodecProtocol;
use roxygen_core::message::SocketAddress;
use roxygen_h3::client::H3ClientEndpoint;
use roxygen_h3::client::H3ClientSettingsBuilder;
use roxygen_h3::client::OwnedH3UpstreamHandle;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::worker::WorkerContext;
use roxygen_session::driver::RunSummary;
use rustls::pki_types::ServerName;

use super::ConnectionMetadata;
use super::OwnedClientSession;
use super::Upstream;
use super::refusal;
use super::register;
use crate::connector::check_attachment_admission;
use crate::connector::client_error;

/// Where [`OwnedClientSession::connect_http3`] connects, and how.
#[derive(Clone, Debug)]
pub struct Http3ConnectParams {
    /// The server's UDP address.
    pub remote: SocketAddr,
    /// The name that the server's certificate must match, also sent as SNI.
    pub server_name: ServerName<'static>,
    /// The TLS config, QUIC versions and transport settings of the connection.
    pub config: Arc<ClientConfig>,
    /// The HTTP/3 settings of the connection. Their transport base and connect timeout come from
    /// `config` and `connect_timeout`. This wrapper does not offer a way to submit datagram
    /// hooks, so [`OwnedClientSession::connect_http3`] turns datagrams off whatever the
    /// builder set.
    pub settings: H3ClientSettingsBuilder,
    /// The most time that the handshake may take.
    pub connect_timeout: Duration,
}

impl OwnedClientSession {
    /// Opens an HTTP/3 connection to `params.remote` from `endpoint`, which runs on `context`'s
    /// worker, and starts a session on it once its handshake completes.
    ///
    /// The connection uses the TLS config and QUIC versions of `params.config`, and keeps its
    /// transport settings, such as its initial RTT and idle timeout, under the ones that HTTP/3
    /// needs, as `H3ClientSettingsBuilder::transport_base` describes. Its rustls config must offer
    /// ALPN `h3` and must not enable early data, which the client does not send; session
    /// resumption is the caller's choice. A TLS config or settings that HTTP/3 cannot use are
    /// refused with `INVALID_STATE_TRANSITION` before the connection opens.
    ///
    /// Cancelling `cancellation` before the handshake completes closes the connection and fails
    /// the call with `CORO_CANCELLED`. It does not affect the session. Dropping the future before
    /// it resolves also closes the connection.
    ///
    /// An error that the wire or the connection caused generally carries a
    /// `roxygen_h3::client::H3Failure` as its cause, read with `H3Failure::of`, with the
    /// raw error code when the event had one. Where there is a raw code, the error's code is
    /// the Roxygen code that the raw code maps to. The failure of a GOAWAY does not have a
    /// raw code, and neither does the refusal of a tunnel that the peer did not offer, whose
    /// kind is `H3FailureKind::ExtendedConnectNotOffered`. An IPv4-mapped IPv6
    /// `params.remote` is dialed as its IPv4 address.
    /// The connection context records the server's address, TLS and HTTP/3 as `HttpServer`
    /// records them for a QUIC connection, but its local endpoint is unknown, since the
    /// connection's socket binds the unspecified address.
    pub async fn connect_http3(
        context: &WorkerContext,
        endpoint: &H3ClientEndpoint,
        params: Http3ConnectParams,
        cancellation: CancellationToken,
    ) -> Result<Self, HttpError> {
        check_attachment_admission(context, &cancellation)?;
        check_tls(&params.config)?;
        // mvfstr reports an IPv4 datagram's source as IPv4, also on a dual-stack socket, so a
        // connection to an IPv4-mapped address would not match the server's datagrams.
        let remote = SocketAddr::new(params.remote.ip().to_canonical(), params.remote.port());
        let settings = params
            .settings
            .transport_base(Arc::clone(params.config.transport()))
            .connect_timeout(params.connect_timeout)
            .enable_datagrams(false)
            .build()
            .map_err(|error| refusal(format!("owned HTTP/3 client settings: {error}")))?;
        let handle = endpoint.connect(remote, params.server_name, params.config, &settings)?;
        let dialing = Dialing(Some(handle.clone()));
        handshake(&handle, &cancellation).await?;
        check_attachment_admission(context, &cancellation)?;
        // The run wakes only when the connection closes, so it does not report idle transitions
        // to a pool, which does not hold HTTP/3 sessions.
        let closed = handle.closed();
        let session = register(
            context,
            Upstream::Http3(handle),
            ConnectionMetadata {
                connection: connection(remote),
                tls_session_reused: false,
                transport_retirement: None,
            },
            CancellationToken::never(),
            None,
            async move { closed.await.map(|()| RunSummary::default()) },
        )?;
        dialing.disarm();
        Ok(session)
    }
}

/// Closes the connection of a dial that ends before its session starts, including one whose
/// future is dropped.
struct Dialing(Option<OwnedH3UpstreamHandle>);

impl Dialing {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for Dialing {
    fn drop(&mut self) {
        // `cancel` only queues the close for the session, so it is safe while the thread unwinds.
        if let Some(handle) = self.0.take() {
            handle.cancel();
        }
    }
}

/// Refuses a rustls config that enables early data or does not offer ALPN `h3`.
fn check_tls(config: &ClientConfig) -> Result<(), HttpError> {
    let Some(tls) = config.tls().rustls() else {
        return Ok(());
    };
    if tls.enable_early_data {
        return Err(refusal(
            "the owned HTTP/3 client does not send early data, which the TLS config enables",
        ));
    }
    if !tls.alpn_protocols.iter().any(|protocol| protocol == b"h3") {
        return Err(refusal(
            "the TLS config of an HTTP/3 connection must offer ALPN h3",
        ));
    }
    Ok(())
}

/// Waits for the handshake to complete, unless `cancellation` fires first.
async fn handshake(
    handle: &OwnedH3UpstreamHandle,
    cancellation: &CancellationToken,
) -> Result<(), HttpError> {
    let mut connected = pin!(handle.connected());
    let mut cancelled = cancellation.wake_registration();
    poll_fn(|context| {
        if cancelled.update_waker(context.waker()) {
            return Poll::Ready(Err(client_error(
                HttpErrorCode::CORO_CANCELLED,
                b"client connect cancelled",
            )));
        }
        connected.as_mut().poll(context)
    })
    .await
}

fn connection(remote: SocketAddr) -> Arc<ConnectionContext> {
    Arc::new(
        ConnectionContext::new(
            TransportEndpoint::Unknown,
            TransportEndpoint::Socket(SocketAddress::new(remote.ip().to_string(), remote.port())),
            TransportSecurity::Tls,
            None,
        )
        .with_http_protocol(CodecProtocol::Http3),
    )
}
