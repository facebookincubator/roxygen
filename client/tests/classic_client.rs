/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Requests on a classic `ClientSession`, for the tests of that session,
//! its pool and its transports. `HttpClient` sends on the owned session, so
//! those tests drive an exchange here, with `HttpClient`'s request source
//! and response policy. The requests are not logged.

use std::time::Duration;

use roxygen_core::error::HttpError;
use roxygen_core::source::HttpSource;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_session::session::RequestReservation;

use crate::RequestSpec;
use crate::Response;
use crate::ResponseVisitor;
use crate::SourceRequest;
use crate::connector::ClientSession;
use crate::connector::LocalClientFuture;

pub(crate) struct ClassicHttpClient;

impl ClassicHttpClient {
    pub(crate) fn request(
        session: &ClientSession,
        reservation: Option<RequestReservation>,
        spec: RequestSpec,
    ) -> LocalClientFuture<Result<Response, HttpError>> {
        let session = session.clone();
        Box::pin(async move {
            crate::validate_request_url(&spec.url)?;
            send(
                &session,
                reservation,
                crate::request_source(&spec)?,
                spec.timeout,
                spec.cancellation,
                spec.maximum_response_body,
                None,
            )
            .await
        })
    }

    /// `request` does not carry a reservation or a logger: a classic
    /// reservation is not the owned one its field holds.
    pub(crate) fn request_source(
        session: &ClientSession,
        request: SourceRequest,
    ) -> LocalClientFuture<Result<Response, HttpError>> {
        assert!(
            request.reservation.is_none(),
            "a classic source request does not take an owned reservation"
        );
        let session = session.clone();
        Box::pin(async move {
            send(
                &session,
                None,
                request.source,
                request.timeout,
                request.cancellation,
                request.maximum_response_body,
                request.visitor,
            )
            .await
        })
    }
}

async fn send(
    session: &ClientSession,
    reservation: Option<RequestReservation>,
    source: HttpSourceHolder,
    timeout: Duration,
    cancellation: CancellationToken,
    maximum_response_body: usize,
    visitor: Option<Box<dyn ResponseVisitor>>,
) -> Result<Response, HttpError> {
    let response_cancellation = cancellation.clone();
    let response = match reservation {
        Some(reservation) => {
            session
                .send_reserved_request(source, reservation, cancellation)
                .await
        }
        None => session.send_request(source, cancellation).await,
    }?;
    let mut source = response.source;
    if timeout != Duration::ZERO {
        source.set_read_timeout(timeout);
    }
    crate::read_response(
        source,
        maximum_response_body,
        visitor,
        response_cancellation,
    )
    .await
}
