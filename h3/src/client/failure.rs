/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The typed cause of a client error.

use std::error::Error;
use std::sync::Arc;

use mvfstr_proto::CloseReason;
use mvfstr_proto::Initiator;
use mvfstr_proto::TlsFailure;
use mvfstr_proto::TransportErrorCode;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;

/// What failed in a request or connection of an HTTP/3 client.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum H3FailureKind {
    /// The server's certificate failed this client's verification.
    TlsVerification,
    /// The TLS handshake failed otherwise, on either side. A CRYPTO_ERROR close is a TLS failure
    /// whenever it comes, as when a server rejects the client's certificate after the client's
    /// handshake completed.
    Tls,
    /// The handshake did not complete within the connect timeout, or the connection timed out
    /// before it completed.
    Timeout,
    /// The server refused the connection with CONNECTION_REFUSED.
    Refused,
    /// The server does not support the QUIC version the client offered.
    Version,
    /// This endpoint could not create the connection, as when its socket fails.
    Io,
    /// The endpoint's driver has stopped or its worker is draining.
    WorkerLost,
    /// The driver dropped the session without closing its connection, as after a panic.
    SessionLost,
    /// The peer's GOAWAY failed the request, either by excluding its stream or by closing
    /// admission before the request had one. A caller decides whether a retry is safe from
    /// `request_unprocessed()`, not from this kind.
    Goaway,
    /// The peer's SETTINGS did not offer Extended CONNECT, so the peer did not process the
    /// request.
    ExtendedConnectNotOffered,
    /// The peer's SETTINGS did not offer HTTP Datagrams, or its transport does not take
    /// DATAGRAM frames, so the peer did not process a request with datagram hooks.
    DatagramsNotOffered,
    /// Either side reset or stopped the request's stream.
    Stream,
    /// The connection closed otherwise.
    Closed,
}

/// Whether a failure ended one request stream or the whole connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum H3FailureScope {
    Stream,
    Connection,
}

/// The HTTP/3 or QUIC cause of a client error: what failed, whether it ended a stream or
/// the connection, who ended it, and the raw error code when the event had one. An
/// `HttpError` that a wire or connection event caused generally carries one as its typed
/// cause, which [`H3Failure::of`] returns. Where there is a raw code, the error's own code
/// stays the Roxygen code that the raw code maps to. The failure of a GOAWAY does not have a
/// raw code, and neither does a capability refusal the client made itself:
/// [`H3FailureKind::ExtendedConnectNotOffered`] for a tunnel the peer did not offer, and
/// [`H3FailureKind::DatagramsNotOffered`] for datagrams it did not offer.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error(
    "HTTP/3 {kind:?} failure of the {scope:?} by {initiator:?}{}",
    code.map_or_else(String::new, |code| format!(", code {code:#x}"))
)]
pub struct H3Failure {
    kind: H3FailureKind,
    scope: H3FailureScope,
    initiator: Initiator,
    code: Option<u64>,
    close: Option<CloseReason>,
}

impl H3Failure {
    /// Returns the failure that caused `error`, if it carries one.
    pub fn of(error: &HttpError) -> Option<&H3Failure> {
        error.source()?.downcast_ref()
    }

    pub fn kind(&self) -> H3FailureKind {
        self.kind
    }

    pub fn scope(&self) -> H3FailureScope {
        self.scope
    }

    pub fn initiator(&self) -> Initiator {
        self.initiator
    }

    /// The raw code: the HTTP/3 or QPACK code of a reset, STOP_SENDING or application close, or
    /// the transport code of a transport close.
    pub fn code(&self) -> Option<u64> {
        self.code
    }

    /// How the connection closed, for a failure that its close caused.
    pub fn close_reason(&self) -> Option<&CloseReason> {
        self.close.as_ref()
    }

    pub(crate) fn new(
        kind: H3FailureKind,
        scope: H3FailureScope,
        initiator: Initiator,
        code: Option<u64>,
    ) -> Self {
        Self {
            kind,
            scope,
            initiator,
            code,
            close: None,
        }
    }

    /// A reset or STOP_SENDING of a request stream.
    pub(crate) fn stream(initiator: Initiator, code: Option<u64>) -> Self {
        Self::new(
            H3FailureKind::Stream,
            H3FailureScope::Stream,
            initiator,
            code,
        )
    }

    /// A connection failure that is not a close, such as a connect that failed.
    pub(crate) fn connection(kind: H3FailureKind, initiator: Initiator) -> Self {
        Self::new(kind, H3FailureScope::Connection, initiator, None)
    }

    /// The close of a connection. `connected` is whether its handshake had completed, and
    /// `local_tls` the TLS error that made this endpoint close it, if one did.
    pub(crate) fn closed(
        reason: CloseReason,
        initiator: Initiator,
        connected: bool,
        local_tls: Option<&TlsFailure>,
    ) -> Self {
        let kind = match (&reason, local_tls) {
            (_, Some(TlsFailure::Rustls(rustls::Error::InvalidCertificate(_)))) => {
                H3FailureKind::TlsVerification
            }
            (_, Some(_)) => H3FailureKind::Tls,
            (CloseReason::Transport { code, .. }, _) if code.crypto_alert().is_some() => {
                H3FailureKind::Tls
            }
            (CloseReason::Transport { code, .. }, _)
                if *code == TransportErrorCode::CONNECTION_REFUSED =>
            {
                H3FailureKind::Refused
            }
            (CloseReason::NoCommonVersion, _) => H3FailureKind::Version,
            (CloseReason::Silent, _)
                if !connected
                    && matches!(initiator, Initiator::IdleTimeout | Initiator::PtoLimit) =>
            {
                H3FailureKind::Timeout
            }
            _ => H3FailureKind::Closed,
        };
        let code = match &reason {
            CloseReason::Transport { code, .. } => Some(code.into_inner()),
            CloseReason::Application { code, .. } => Some(code.0.into_inner()),
            CloseReason::Silent | CloseReason::NoCommonVersion => None,
        };
        Self {
            close: Some(reason),
            ..Self::new(kind, H3FailureScope::Connection, initiator, code)
        }
    }

    /// Returns an error with `code` and `message` that this failure caused.
    pub(crate) fn error(self, code: HttpErrorCode, message: &[u8]) -> HttpError {
        HttpError::with_message(code, message).with_cause(Arc::new(self))
    }
}
