/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The proxy-session interface that CONNECT streams use.

use std::future::Future;
use std::pin::Pin;

use roxygen_core::connection::TransportEndpoint;
use roxygen_core::error::HttpError;
use roxygen_core::exchange::ExchangeCompletion;
use roxygen_core::ids::StreamId;
use roxygen_core::message::SocketAddress;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::worker::WorkerId;

/// An owner-local future returned by a CONNECT operation.
pub type LocalConnectFuture<T> = Pin<Box<dyn Future<Output = T> + 'static>>;

/// The one-use reset of a committed CONNECT stream.
///
/// Dropping it does not reset the stream.
pub struct ConnectAbort(Box<dyn FnOnce()>);

impl ConnectAbort {
    /// Wraps the session's reset of its committed stream.
    pub fn new(abort: impl FnOnce() + 'static) -> Self {
        Self(Box::new(abort))
    }

    /// Resets the stream with `CANCEL`, even after the request EOM was sent.
    /// A stream that has ended in both directions, one that either side
    /// already reset, and a session that has finished are left unchanged.
    pub fn abort(self) {
        (self.0)();
    }
}

/// A committed CONNECT request's response: its stream, its response source,
/// the exchange completion the driver signals when it removes the stream,
/// and the stream's abort.
pub struct ConnectResponse {
    pub stream: StreamId,
    pub source: HttpSourceHolder,
    pub completion: ExchangeCompletion,
    abort: Option<ConnectAbort>,
}

impl ConnectResponse {
    pub fn new(
        stream: StreamId,
        source: HttpSourceHolder,
        completion: ExchangeCompletion,
        abort: ConnectAbort,
    ) -> Self {
        Self {
            stream,
            source,
            completion,
            abort: Some(abort),
        }
    }

    pub(crate) fn take_abort(&mut self) -> Option<ConnectAbort> {
        self.abort.take()
    }
}

/// The proxy-session operations that
/// [`HttpConnectStream`](crate::stream::HttpConnectStream) uses: reserve an
/// admission slot, then submit the CONNECT request on it.
///
/// A reservation can also come from a pool that acquired the session, so
/// `connect` takes one rather than reserving its own. Each session type
/// names its own reservation, so a reservation of another session type does
/// not compile, and an implementation rejects a reservation of another
/// session of its type.
pub trait ConnectSession: 'static {
    /// One admission slot of this session, returned exactly once if it is
    /// not submitted.
    type Reservation: 'static;

    /// The worker that owns the session.
    fn worker_id(&self) -> WorkerId;

    /// The session's local address.
    fn local_address(&self) -> SocketAddress;

    /// The session's immediate peer address.
    fn peer_address(&self) -> SocketAddress;

    /// The session's local transport endpoint, which can be a Unix-domain name.
    fn local_endpoint(&self) -> TransportEndpoint;

    /// The session's immediate peer transport endpoint, which can be a
    /// Unix-domain name.
    fn peer_endpoint(&self) -> TransportEndpoint;

    /// Takes one admission slot.
    fn reserve_request(&self) -> Result<Self::Reservation, HttpError>;

    /// Submits `request` on `reservation`. The returned future resolves
    /// once the driver commits the request, with the response's fresh
    /// source, or fails with the CONNECT provably unprocessed: it was not
    /// sent, or the proxy refused its stream, with an RST_STREAM or a GOAWAY
    /// whose last-stream-id is below it.
    ///
    /// `cancellation` covers only the request-head read and the commit.
    /// Implementations must not attach it to the request body, which carries
    /// the tunnel's egress, or to the committed request. Dropping the future
    /// before it resolves cancels the submission, resetting the stream if
    /// the driver has already committed it.
    fn submit_connect(
        &self,
        request: HttpSourceHolder,
        reservation: Self::Reservation,
        cancellation: CancellationToken,
    ) -> LocalConnectFuture<Result<ConnectResponse, HttpError>>;

    /// Starts a graceful drain of the session.
    fn initiate_drain(&self) -> Result<bool, HttpError>;
}
