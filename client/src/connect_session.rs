/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! `roxygen_connect::session::ConnectSession` for the client sessions.

use std::future::Future;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

use roxygen_connect::session::ConnectAbort;
use roxygen_connect::session::ConnectResponse;
use roxygen_connect::session::ConnectSession;
use roxygen_connect::session::LocalConnectFuture;
use roxygen_core::connection::TransportEndpoint;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::http::CodecProtocol;
use roxygen_core::message::SocketAddress;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::cancellation::CancellationSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::cancellation::CancellationWakeRegistration;
use roxygen_runtime::worker::WorkerId;
use roxygen_session::experimental::UniplexResponseAbortExt;
use roxygen_session::session::RequestReservation;
use roxygen_session::uniplex::UniplexResponse;

use crate::connector::ClientSession;
use crate::connector::client_error;
use crate::owned::OwnedClientReservation;
use crate::owned::OwnedClientResponse;
use crate::owned::OwnedClientSession;
use crate::owned::OwnedClientSourceSubmission;

fn classic_response(mut response: UniplexResponse) -> ConnectResponse {
    let abort = response
        .take_stream_abort()
        .expect("a committed classic request carries its stream abort");
    ConnectResponse::new(
        response.stream,
        response.source,
        response.completion,
        ConnectAbort::new(move || abort.abort()),
    )
}

impl ConnectSession for ClientSession {
    type Reservation = RequestReservation;

    fn worker_id(&self) -> WorkerId {
        ClientSession::worker_id(self)
    }

    fn local_address(&self) -> SocketAddress {
        ClientSession::local_address(self).clone()
    }

    fn peer_address(&self) -> SocketAddress {
        ClientSession::peer_address(self).clone()
    }

    fn local_endpoint(&self) -> TransportEndpoint {
        self.connection_context().local_endpoint().clone()
    }

    fn peer_endpoint(&self) -> TransportEndpoint {
        self.connection_context().peer_endpoint().clone()
    }

    fn reserve_request(&self) -> Result<RequestReservation, HttpError> {
        ClientSession::reserve_request(self)
    }

    /// The returned future owns a session clone until it resolves, because
    /// dropping the last `ClientSession` drains the session, and a draining
    /// session rejects the uncommitted CONNECT.
    fn submit_connect(
        &self,
        request: HttpSourceHolder,
        reservation: RequestReservation,
        cancellation: CancellationToken,
    ) -> LocalConnectFuture<Result<ConnectResponse, HttpError>> {
        let session = self.clone();
        let send = self.send_reserved_request_inner(request, reservation, cancellation, None);
        Box::pin(async move {
            let response = send.await;
            drop(session);
            response.map(classic_response)
        })
    }

    fn initiate_drain(&self) -> Result<bool, HttpError> {
        ClientSession::initiate_drain(self)
    }
}

/// A CONNECT submission whose caller's cancellation covers the head read and
/// the commit, and does not cover what follows them.
///
/// The driver takes an internal token instead of the caller's. A cancellation
/// sampled before the head is submitted cancels that token first, so a ready
/// head does not reach the driver. Once submitted, each poll polls the
/// submission first, so a request the driver has committed is delivered
/// whatever the caller did meanwhile, and the internal token is cancelled
/// only while the submission is still pending, which is before the driver
/// serializes its HEADERS. A pending poll samples the caller's token again,
/// so a cancellation made during the head read stops the commit too. The
/// caller's token is sampled through a wake registration, so a
/// cancellation from any thread wakes a waiting submission.
struct ConnectSubmission {
    submission: OwnedClientSourceSubmission,
    registration: CancellationWakeRegistration,
    internal: CancellationSource,
    cancelled: bool,
}

impl Future for ConnectSubmission {
    type Output = Result<OwnedClientResponse, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let caller_cancelled = this.registration.update_waker(context.waker());
        // HTTP/1.1 and HTTP/2 only, so a submission without a completion
        // was not submitted and cannot be committed.
        if caller_cancelled && !this.cancelled && this.submission.completion().is_none() {
            this.cancelled = true;
            this.internal.request_cancellation();
        }
        loop {
            match Pin::new(&mut this.submission).poll(context) {
                Poll::Ready(result) => return Poll::Ready(result),
                Poll::Pending
                    if !this.cancelled
                        && (caller_cancelled
                            || this.registration.update_waker(context.waker())) =>
                {
                    this.cancelled = true;
                    this.internal.request_cancellation();
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl ConnectSession for OwnedClientSession {
    type Reservation = OwnedClientReservation;

    fn worker_id(&self) -> WorkerId {
        OwnedClientSession::worker_id(self)
    }

    fn local_address(&self) -> SocketAddress {
        OwnedClientSession::local_address(self).clone()
    }

    fn peer_address(&self) -> SocketAddress {
        OwnedClientSession::peer_address(self).clone()
    }

    fn local_endpoint(&self) -> TransportEndpoint {
        self.connection_context().local_endpoint().clone()
    }

    fn peer_endpoint(&self) -> TransportEndpoint {
        self.connection_context().peer_endpoint().clone()
    }

    fn reserve_request(&self) -> Result<OwnedClientReservation, HttpError> {
        OwnedClientSession::reserve_request(self)
    }

    /// An HTTP/3 session does not have an exchange completion, so it
    /// refuses the submission before it reaches the driver, returning the
    /// reservation's slot. HTTP/1.1 and HTTP/2 carry the tunnel.
    fn submit_connect(
        &self,
        request: HttpSourceHolder,
        reservation: OwnedClientReservation,
        cancellation: CancellationToken,
    ) -> LocalConnectFuture<Result<ConnectResponse, HttpError>> {
        if !self.owns_reservation(&reservation) {
            return Box::pin(std::future::ready(Err(client_error(
                HttpErrorCode::INTERNAL_ERROR,
                b"reservation does not belong to this session",
            ))));
        }
        if !matches!(
            self.protocol(),
            CodecProtocol::Http11 | CodecProtocol::Http2
        ) {
            return Box::pin(std::future::ready(Err(client_error(
                HttpErrorCode::INVALID_STATE_TRANSITION,
                b"owned client sessions carry CONNECT tunnels on HTTP/1.1 and HTTP/2 only",
            ))));
        }
        let internal = CancellationSource::new();
        let submission = ConnectSubmission {
            submission: reservation.submit_source(request, internal.token()),
            registration: cancellation.wake_registration(),
            internal,
            cancelled: false,
        };
        Box::pin(async move {
            let response = submission.await?;
            let completion = response
                .request
                .completion()
                .expect("an owned HTTP/1.1 or HTTP/2 request has an exchange completion");
            let request = response.request;
            Ok(ConnectResponse::new(
                response.stream,
                response.source.into_source_owner().into_source_holder(),
                completion,
                ConnectAbort::new(move || {
                    request.cancel(HttpError::with_message(
                        HttpErrorCode::CANCEL,
                        b"stream aborted",
                    ));
                }),
            ))
        })
    }

    fn initiate_drain(&self) -> Result<bool, HttpError> {
        OwnedClientSession::initiate_drain(self)
    }
}
