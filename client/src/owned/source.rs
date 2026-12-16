/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A request submitted from its source, head first.

use std::future::Future;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::exchange::ExchangeCompletion;
use roxygen_core::source_holder::HolderHeaderRead;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::host::Host;
use roxygen_runtime::host::timer::Expiry;
use roxygen_runtime::host::timer::Timeout;
use roxygen_runtime::wait::CancellableBaton;
use roxygen_runtime::wait::CancellableWait;
use roxygen_runtime::wait::WaitStatus;
use roxygen_session::experimental::OwnedRequestProgressExt;

use super::OwnedClientReservation;
use super::OwnedClientResponse;
use super::OwnedClientSubmission;
use crate::connector::SessionHeadRead;
use crate::connector::client_error;

/// A request whose head is read from its source before its body is submitted:
/// a future of its response.
///
/// The head read starts on the first poll. It fails with `CORO_CANCELLED` when
/// the caller's token, the session's cancel or its attachment's cancellation
/// is requested, and a cancellation requested while the head is being read
/// wins over a head that arrives in the same poll. A head read that fails
/// retires the source before that check, as a `ClientSession`'s send does.
/// The cancellation waits are built only when the head is not ready, so a
/// source whose head is ready is submitted in the poll that read it, and that
/// poll does not build a cancellation wait.
///
/// A request that fails before its head arrives was never submitted, so it
/// does not report `request_unprocessed` or a sequence number, and its
/// reservation returns its slot. A connection that drains, or whose peer
/// closes it or sends GOAWAY, while the head is being read refuses the
/// request when it is submitted instead, unprocessed, with the sequence
/// number the driver fixes for it. Once submitted, the caller's token stays
/// attached to the request, as on an [`OwnedClientSubmission`].
///
/// Dropping it before the head arrives drops the source and returns the
/// reservation. Dropping it after the request is submitted and before it
/// resolves cancels the request, as dropping an [`OwnedClientSubmission`]
/// does. Dropping a resolved submission leaves the returned response usable.
pub struct OwnedClientSourceSubmission {
    state: State,
    commit_timeout: Duration,
}

/// `Failed` is a request that failed before it was submitted. Its error is
/// taken by the poll that returns it.
enum State {
    Unstarted(Pending),
    Reading(Reading),
    Submitted {
        submission: OwnedClientSubmission,
        resolved: bool,
        commit_timer: Option<Timeout>,
    },
    Failed(Option<HttpError>),
}

/// The source drops before the reservation returns its slot, as in `Reading`.
struct Pending {
    source: HttpSourceHolder,
    reservation: OwnedClientReservation,
    cancellation: CancellationToken,
}

/// Fields drop in declaration order: the head read, then the source it read,
/// then the reservation.
struct Reading {
    head: SessionHeadRead<HolderHeaderRead>,
    source: HttpSourceHolder,
    reservation: OwnedClientReservation,
    cancellation: CancellationToken,
    caller_wait: Option<CallerWait>,
}

/// The caller-cancellation wait of a pending head read. The wait drops before
/// its baton.
struct CallerWait {
    wait: Pin<Box<CancellableWait>>,
    #[cfg(test)]
    _live: crate::connector::head_wait_probe::LiveWaits,
    _baton: CancellableBaton,
}

impl OwnedClientSourceSubmission {
    pub(super) fn new(
        reservation: OwnedClientReservation,
        source: HttpSourceHolder,
        cancellation: CancellationToken,
        commit_timeout: Duration,
    ) -> Self {
        // A session cancelled before the send refuses it here, dropping the
        // source and the reservation, as `ClientSession::send_reserved_request`
        // does. The caller's token is checked by the head read, which polls
        // the source once first.
        if let Err(error) = reservation.session_cancellation.check() {
            return Self::failed(error);
        }
        Self {
            state: State::Unstarted(Pending {
                source,
                reservation,
                cancellation,
            }),
            commit_timeout,
        }
    }

    pub(super) fn failed(error: HttpError) -> Self {
        Self {
            state: State::Failed(Some(error)),
            commit_timeout: Duration::ZERO,
        }
    }

    /// The request's exchange completion, as on an [`OwnedClientSubmission`],
    /// once the head has been submitted. A request that was never submitted
    /// does not have one, and HTTP/3 sessions do not have one.
    pub fn completion(&self) -> Option<ExchangeCompletion> {
        match &self.state {
            State::Submitted { submission, .. } => submission.completion(),
            State::Unstarted(_) | State::Reading(_) | State::Failed(_) => None,
        }
    }
}

impl OwnedRequestProgressExt for OwnedClientSourceSubmission {
    fn request_unprocessed(&self) -> bool {
        match &self.state {
            State::Submitted { submission, .. } => submission.request_unprocessed(),
            State::Unstarted(_) | State::Reading(_) | State::Failed(_) => false,
        }
    }

    fn sequence_number(&self) -> Option<u64> {
        match &self.state {
            State::Submitted { submission, .. } => submission.sequence_number(),
            State::Unstarted(_) | State::Reading(_) | State::Failed(_) => None,
        }
    }
}

impl Future for OwnedClientSourceSubmission {
    type Output = Result<OwnedClientResponse, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            match std::mem::replace(&mut this.state, State::Failed(None)) {
                State::Unstarted(pending) => {
                    let Pending {
                        reservation,
                        mut source,
                        cancellation,
                    } = pending;
                    let head = SessionHeadRead::new(
                        reservation.session_cancellation.clone(),
                        source.read_header_event_unboxed(),
                    );
                    this.state = State::Reading(Reading {
                        head,
                        source,
                        reservation,
                        cancellation,
                        caller_wait: None,
                    });
                }
                State::Reading(mut reading) => match Pin::new(&mut reading.head).poll(context) {
                    Poll::Ready(result) => {
                        if result.is_err() {
                            reading.source.clear(None);
                        }
                        if reading.cancellation.is_cancellation_requested() {
                            return Poll::Ready(Err(caller_cancelled()));
                        }
                        let head = match result {
                            Ok(head) => head,
                            Err(error) => return Poll::Ready(Err(error)),
                        };
                        if let Err(error) = reading.reservation.session_cancellation.check() {
                            return Poll::Ready(Err(error));
                        }
                        let Reading {
                            source,
                            reservation,
                            cancellation,
                            ..
                        } = reading;
                        this.state = State::Submitted {
                            submission: reservation.submit(head, source, cancellation),
                            resolved: false,
                            commit_timer: None,
                        };
                    }
                    Poll::Pending => {
                        let wait = reading.caller_wait.get_or_insert_with(|| {
                            let baton = CancellableBaton::new();
                            CallerWait {
                                wait: Box::pin(baton.wait(reading.cancellation.clone())),
                                #[cfg(test)]
                                _live: crate::connector::head_wait_probe::LiveWaits::new(1),
                                _baton: baton,
                            }
                        });
                        if matches!(
                            wait.wait.as_mut().poll(context),
                            Poll::Ready(WaitStatus::Cancelled)
                        ) {
                            return Poll::Ready(Err(caller_cancelled()));
                        }
                        this.state = State::Reading(reading);
                        return Poll::Pending;
                    }
                },
                State::Submitted {
                    mut submission,
                    resolved,
                    mut commit_timer,
                } => {
                    assert!(
                        !resolved,
                        "an owned source submission was polled after it resolved"
                    );
                    // A submission that resolves here builds no timer. A queued
                    // one's timeout runs from the poll that submitted it.
                    let poll = Pin::new(&mut submission).poll(context);
                    if poll.is_ready() {
                        this.state = State::Submitted {
                            submission,
                            resolved: true,
                            commit_timer: None,
                        };
                        return poll;
                    }
                    let timeout = this.commit_timeout;
                    if !timeout.is_zero() {
                        let timer = commit_timer.get_or_insert_with(|| {
                            let host = Host::tokio();
                            let mut timer = Timeout::new(&host);
                            timer.schedule_at(host.deadline_after(timeout), context.waker());
                            timer
                        });
                        if timer.poll_expired(context) == Poll::Ready(Expiry::Elapsed) {
                            // The selected error keeps the queued request from
                            // committing once the connection unblocks.
                            let error = read_timed_out(timeout);
                            submission.cancel(error.clone());
                            this.state = State::Submitted {
                                submission,
                                resolved: true,
                                commit_timer: None,
                            };
                            return Poll::Ready(Err(error));
                        }
                    }
                    this.state = State::Submitted {
                        submission,
                        resolved: false,
                        commit_timer,
                    };
                    return Poll::Pending;
                }
                State::Failed(error) => {
                    return Poll::Ready(Err(
                        error.expect("an owned source submission was polled after it resolved")
                    ));
                }
            }
        }
    }
}

/// The error that a response read gives when its timeout passes.
fn read_timed_out(timeout: Duration) -> HttpError {
    client_error(
        HttpErrorCode::READ_TIMEOUT,
        format!("Read timeout after {}", timeout.as_millis()),
    )
}

fn caller_cancelled() -> HttpError {
    client_error(
        HttpErrorCode::CORO_CANCELLED,
        b"request header read cancelled",
    )
}
