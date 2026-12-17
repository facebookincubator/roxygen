/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The datagram hooks of one client request, and the futures that report each side's end.

use std::future::Future;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;

use bytes::Bytes;
use mvfstr_proto::Initiator;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_session::owned::OwnedDatagramSink;

use super::H3Failure;
use super::H3FailureKind;
use super::handle::Outcome;
use super::handle::contain;
use super::handle::resume;
use super::handle::wait;

/// The HTTP Datagrams (RFC 9297) of one Extended CONNECT request, in the shape of the
/// server's owned exchange hooks. The session owns the hooks on the connection's worker
/// and does not own datagram bytes at any point, so the caller's own queues are the only ones
/// in front of the transport.
///
/// The session does not pass the response head to the hooks. Datagrams follow the open
/// sides of the stream once the session has staged the whole request head. A datagram can
/// arrive before the final head, and the session polls the hooks whether or not a response
/// has arrived. A caller whose tunnel may carry datagrams only after a 2xx bounds both
/// directions itself, since the session does not queue either one. Outgoing datagrams
/// wait in the caller's queue until the task that reads the response source shares the
/// 2xx and fires the poll's waker. Incoming datagrams that arrive first need a bound of
/// their own, because the peer controls their rate and retaining a payload keeps its
/// backing buffer alive. The caller drops them, or keeps them only under a bound it
/// chooses, and it counts the drops wherever it counts its other drops. A non-2xx answer
/// is an ordinary response, and it ends datagrams only as its stream ends.
///
/// [`OwnedH3DatagramEnds`] reports how each side ended. These hooks are only the data.
/// They run in the session's callbacks, so they must not block, and a panic in one unwinds
/// to the QUIC driver, which tears the connection down. The dropped session still resolves
/// both ends.
pub trait OwnedH3DatagramHooks: 'static {
    /// Receives the payload of one datagram for this request, without its Quarter Stream
    /// ID. Datagrams are unreliable and unordered, and the session does not read what the
    /// payload starts with, so a context ID is the caller's. The session drains the whole
    /// batch the transport holds and calls this for each datagram it routes here, once it
    /// has staged the whole request head and while the response is still open. It drops a
    /// datagram that arrives before that head is staged, and it does not buffer the
    /// datagram for later. The same drop covers an unknown stream, a request that does
    /// not have hooks, and a stream whose receive side has ended. A received datagram
    /// does not cause a datagram poll. The default drops the datagram.
    fn datagram_received(&mut self, _payload: Bytes) {}

    /// Pushes the datagrams this request sends into `sink`. The session polls the hooks
    /// first once it has staged the whole request head, and later whenever the supplied
    /// context's waker fires. Staging is not transmission order, though: a datagram takes
    /// the request stream's send order, and the scheduler can put a datagram that ties with
    /// that order on the wire before a staged head that it is still holding. It polls
    /// only while the peer takes datagrams and the request stream's send side is open.
    /// `Ready` means the hooks may have more to send: the session polls them again without
    /// the context's waker firing, after the tunnels that were ready when it
    /// returned, whether or not the hooks pushed. If the session's pass over the ready
    /// tunnels did not push a datagram or find the sink full, it wakes the driver for that
    /// poll after the transport's other work, so hooks that keep returning `Ready` without
    /// pushing do not hold up that work, but they keep the driver from going idle.
    /// `Pending` means the hooks wait for that waker. The waker is the exchange's
    /// coalescing queue waker: firing it queues the tunnel and wakes the driver, and a
    /// second firing while the tunnel is queued does not queue it again. After a push
    /// fails with `DatagramPushError::Full`, the session polls the hooks again once the sink has
    /// room, whatever the poll returned, so the hooks keep the datagram that did not fit.
    /// A datagram that the sink refuses as too large will not fit later either, so the
    /// hooks should drop and count it instead of keeping it at the front. The default does
    /// not send datagrams.
    fn poll_datagrams(
        &mut self,
        _context: &mut Context<'_>,
        _sink: &mut dyn OwnedDatagramSink,
    ) -> Poll<()> {
        Poll::Pending
    }
}

/// How the two sides of a request's datagrams ended, as futures the caller awaits on the
/// connection's worker.
///
/// The sides end on their own, so there are two futures. A
/// tunnel can lose its send side to STOP_SENDING while its response stays open and
/// datagrams keep arriving, and its response can end while the upload and the datagram
/// polls go on. Each future resolves exactly once, with `Ok` for the FIN of its own side
/// and otherwise with the error the request itself reports, with a typed [`H3Failure`]
/// when one is present. An error that a wire or connection event caused generally
/// carries that failure, with the raw code when the event had one. A cause the caller
/// selected, a failed upload and a stopped reader keep their own error. A
/// STOP_SENDING, a reset or a GOAWAY that arrives before the session has reset the
/// stream for such an ending runs that reset instead, so neither side reports the
/// wire event's raw code. A reader stop counts from the call that installs it, even
/// while a read is still pending. A side that ended cleanly first keeps its clean
/// end when the stream later resets or the connection closes.
///
/// Together the futures cover every ending: a submission the session refused or failed
/// before commit, either FIN, STOP_SENDING, a reset by either side, a GOAWAY that
/// excludes the stream, the stream's close, a local cancellation, and the connection's
/// close or the session's drop. The futures are the terminal signal. The session
/// dropping the hooks is not one, so a caller should not wait for that drop to stop
/// queueing datagrams. A caller that treats the first ending as the end of its tunnel
/// selects over both futures and the response source, which is where the status arrives.
#[derive(Clone)]
pub struct OwnedH3DatagramEnds {
    state: Rc<EndState>,
}

impl OwnedH3DatagramEnds {
    /// Resolves once the session will not poll the hooks again. The upload's FIN is a
    /// clean end. STOP_SENDING, a reset, a refusal and a close fail it with the error
    /// that ended the send side. A wire event generally carries its raw code, unless a
    /// selected cause, a failed upload or a stopped reader came first.
    pub fn send_ended(&self) -> impl Future<Output = Result<(), HttpError>> + 'static {
        wait(Rc::clone(&self.state), |state| &state.send)
    }

    /// Resolves once the session will not deliver another datagram. The response's FIN is
    /// a clean end, whatever its status was. A response that failed, a reset, a refusal
    /// and a close fail it with the error that ended the receive side, under the same
    /// local-ending precedence as the send side.
    pub fn receive_ended(&self) -> impl Future<Output = Result<(), HttpError>> + 'static {
        wait(Rc::clone(&self.state), |state| &state.receive)
    }
}

/// The two outcomes that a request's datagram state and its caller's futures share.
#[derive(Default)]
pub(super) struct EndState {
    send: Outcome,
    receive: Outcome,
}

/// What a request with datagram hooks carries from its submission to its exchange.
pub(super) struct RequestDatagrams {
    pub(super) hooks: Box<dyn OwnedH3DatagramHooks>,
    ends: Rc<EndState>,
}

impl RequestDatagrams {
    /// Boxes the hooks of a submission, with the ends its caller awaits.
    pub(super) fn new(hooks: impl OwnedH3DatagramHooks) -> (Self, OwnedH3DatagramEnds) {
        let ends = Rc::new(EndState::default());
        (
            Self {
                hooks: Box::new(hooks),
                ends: Rc::clone(&ends),
            },
            OwnedH3DatagramEnds { state: ends },
        )
    }

    /// Ends the send side, unless it has ended. The first ending wins, so a FIN that the
    /// session staged first stays clean when the exchange later resets.
    pub(super) fn end_send(&self, result: Result<(), HttpError>) {
        self.ends.send.set(result);
    }

    /// Ends the receive side, unless it has ended.
    pub(super) fn end_receive(&self, result: Result<(), HttpError>) {
        self.ends.receive.set(result);
    }

    /// Ends both sides with `error`, for a request that never reached a stream. A waiter
    /// that panics unwinds once both outcomes are recorded.
    pub(super) fn end_both(&self, error: &HttpError) {
        let mut first = None;
        contain(&mut first, || self.end_send(Err(error.clone())));
        contain(&mut first, || self.end_receive(Err(error.clone())));
        resume(first);
    }
}

/// A request whose state goes without an ending the session named, as when a callback
/// panics through its teardown, still resolves both futures. An ending that the session
/// already reported wins, since an outcome is set once.
impl Drop for RequestDatagrams {
    fn drop(&mut self) {
        let error = H3Failure::connection(H3FailureKind::SessionLost, Initiator::Internal).error(
            HttpErrorCode::DROPPED,
            b"HTTP/3 datagram request was dropped",
        );
        self.end_both(&error);
    }
}
