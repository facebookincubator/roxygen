/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! HTTP Datagrams (RFC 9297): the queue of exchanges ready for a datagram poll, the wakers that
//! queue them, and the sink an exchange's poll pushes through.

use std::mem;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use bytes::Bytes;
use bytes::BytesMut;
use mvfstr_proto::DatagramError;
use mvfstr_proto::SendOrder;
use mvfstr_proto::StreamId;
use mvfstr_proto::datagram::MAX_PARTS;
use roxygen_session::owned::DatagramPushError;
use roxygen_session::owned::MAX_DATAGRAM_PARTS;
use roxygen_session::owned::OwnedDatagramSink;

use crate::codec::varint::encode_varint;
use crate::transport::DatagramPullSink;

const _: () = assert!(
    MAX_DATAGRAM_PARTS + 1 == MAX_PARTS,
    "a datagram is its Quarter Stream ID and the exchange's parts"
);

/// The exchanges ready for a datagram poll, in the order they became ready. Their wakers queue
/// them from any thread. An exchange is queued at most once and leaves the queue when the session
/// drops it, so the queue holds at most one entry for each exchange that carries datagrams.
#[derive(Default)]
pub(crate) struct DatagramQueue {
    ready: Mutex<Ready>,
    /// The connection's datagram waker, which the driver's datagram polls also carry. It is
    /// taken at the session's first callback.
    driver: OnceLock<Waker>,
}

#[derive(Default)]
struct Ready {
    ids: Vec<StreamId>,
    /// Whether the queue refuses exchanges for the rest of the connection.
    stopped: bool,
}

impl DatagramQueue {
    pub(crate) fn set_driver(&self, waker: Waker) {
        let _ = self.driver.set(waker);
    }

    pub(crate) fn wake_driver(&self) {
        if let Some(waker) = self.driver.get() {
            waker.wake_by_ref();
        }
    }

    /// Moves the queued exchanges into `into`, which the caller keeps empty between takes so
    /// that the two vectors trade their allocations.
    pub(crate) fn take(&self, into: &mut Vec<StreamId>) {
        debug_assert!(into.is_empty());
        mem::swap(&mut self.lock().ids, into);
    }

    /// Puts `rest`, taken exchanges that a poll did not reach, back at the front of the queue.
    /// Returns whether any exchange is queued.
    pub(crate) fn restore(&self, rest: impl Iterator<Item = StreamId>) -> bool {
        let mut ready = self.lock();
        if !ready.stopped {
            drop(ready.ids.splice(0..0, rest));
        }
        !ready.ids.is_empty()
    }

    /// Empties the queue and stops it taking exchanges, for the connection's life.
    pub(crate) fn stop(&self) {
        let mut ready = self.lock();
        ready.stopped = true;
        ready.ids = Vec::new();
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().ids.len()
    }

    /// Queues the exchange of `wake` at the back unless the queue stopped or the exchange is
    /// gone. Returns whether it did.
    fn push(&self, wake: &DatagramWake) -> bool {
        let mut ready = self.lock();
        if ready.stopped || wake.gone.load(Ordering::Relaxed) {
            return false;
        }
        ready.ids.push(wake.id);
        true
    }

    /// Takes the exchange of `wake` out of the queue for good. An exchange dropped soon after it
    /// was queued is near the back, so the search starts there.
    fn forget(&self, wake: &DatagramWake) {
        let mut ready = self.lock();
        wake.gone.store(true, Ordering::Relaxed);
        if wake.queued.swap(true, Ordering::SeqCst)
            && let Some(at) = ready.ids.iter().rposition(|&id| id == wake.id)
        {
            ready.ids.remove(at);
        }
    }

    fn lock(&self) -> MutexGuard<'_, Ready> {
        self.ready
            .lock()
            .expect("the datagram queue lock is never held across a panic")
    }
}

/// The waker of one exchange's datagram polls. Firing queues the exchange and wakes the driver,
/// unless the exchange is queued already or gone, or the queue stopped.
struct DatagramWake {
    id: StreamId,
    /// Whether the exchange is queued or in a poll's taken batch. The poll clears it before it
    /// polls the exchange, so a wake during or after that poll queues the exchange again.
    queued: AtomicBool,
    /// Whether the session dropped the exchange. It is read and written under the queue lock,
    /// so a wake that raced the drop does not queue the exchange after the drop removed it.
    gone: AtomicBool,
    queue: Arc<DatagramQueue>,
}

impl DatagramWake {
    /// Queues the exchange unless it is queued already. Returns whether it did.
    fn enqueue(&self) -> bool {
        !self.queued.swap(true, Ordering::SeqCst) && self.queue.push(self)
    }
}

impl Wake for DatagramWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.enqueue() {
            self.queue.wake_driver();
        }
    }
}

/// What an exchange that can carry datagrams keeps for them.
pub(crate) struct ExchangeDatagrams {
    wake: Arc<DatagramWake>,
    waker: Waker,
    /// The exchange's Quarter Stream ID, encoded once for all its datagrams.
    qsid: Bytes,
    /// The request's place in the wire order, which its datagrams take.
    order: SendOrder,
}

impl ExchangeDatagrams {
    /// Creates the datagram state of request stream `id`. The session queues the exchange for
    /// its first poll with [`wake`](Self::wake), at the point where its datagrams may go out.
    pub(crate) fn new(id: StreamId, order: SendOrder, queue: &Arc<DatagramQueue>) -> Self {
        let wake = Arc::new(DatagramWake {
            id,
            queued: AtomicBool::new(false),
            gone: AtomicBool::new(false),
            queue: Arc::clone(queue),
        });
        let mut qsid = BytesMut::new();
        encode_varint(&mut qsid, id.index())
            .expect("a quarter stream ID fits a variable-length integer");
        Self {
            waker: Waker::from(Arc::clone(&wake)),
            wake,
            qsid: qsid.freeze(),
            order,
        }
    }

    /// Queues the exchange for a datagram poll and wakes the driver, unless the exchange is
    /// queued already or gone, or the queue stopped.
    pub(crate) fn wake(&self) {
        self.waker.wake_by_ref();
    }

    /// Clears the queued flag of an exchange that a poll took from the queue and did not poll,
    /// so that a later [`wake`](Self::wake) queues it again.
    pub(crate) fn deferred(&self) {
        self.wake.queued.store(false, Ordering::SeqCst);
    }

    /// Polls the exchange once for datagrams to push into `sink`, through `poll`, and records
    /// in `pass` what the poll did. An exchange that returns `Ready`, or whose push found the
    /// sink full, is queued again at the back without waking the driver, which the session
    /// wakes when [`Pass::needs_wake`] holds.
    pub(crate) fn poll<S: DatagramPullSink>(
        &self,
        sink: &mut S,
        pass: &mut Pass,
        poll: impl FnOnce(&mut Context<'_>, &mut dyn OwnedDatagramSink) -> Poll<()>,
    ) {
        debug_assert!(!pass.full, "a pass ends at the first full push");
        self.wake.queued.store(false, Ordering::SeqCst);
        let mut exchange_sink = ExchangeSink {
            sink,
            qsid: &self.qsid,
            order: self.order,
            pass,
        };
        let poll = poll(&mut Context::from_waker(&self.waker), &mut exchange_sink);
        let pass = exchange_sink.pass;
        pass.ready |= poll.is_ready();
        if poll.is_ready() || pass.full {
            self.wake.enqueue();
        }
    }
}

/// What the exchange polls in one session datagram poll did. The session poll ends at the first
/// push that finds the sink full.
#[derive(Default)]
pub(crate) struct Pass {
    pushed: bool,
    ready: bool,
    full: bool,
}

impl Pass {
    /// Whether a push found the sink full.
    pub(crate) fn full(&self) -> bool {
        self.full
    }

    /// Whether an exchange returned `Ready` in a pass that did not push a datagram or find the
    /// sink full.
    pub(crate) fn needs_wake(&self) -> bool {
        self.ready && !self.pushed && !self.full
    }
}

impl Drop for ExchangeDatagrams {
    fn drop(&mut self) {
        self.wake.queue.forget(&self.wake);
    }
}

/// The sink of one exchange's datagram poll. It starts each datagram with the exchange's Quarter
/// Stream ID and records in its pass whether a push succeeded or found the sink full.
struct ExchangeSink<'a, S> {
    sink: &'a mut S,
    qsid: &'a Bytes,
    order: SendOrder,
    pass: &'a mut Pass,
}

impl<S: DatagramPullSink> OwnedDatagramSink for ExchangeSink<'_, S> {
    fn max_size(&self) -> usize {
        self.sink.max_size().saturating_sub(self.qsid.len())
    }

    fn push_parts(&mut self, parts: &[Bytes]) -> Result<(), DatagramPushError> {
        if parts.len() > MAX_DATAGRAM_PARTS
            || parts.iter().map(Bytes::len).sum::<usize>() > self.max_size()
        {
            return Err(DatagramPushError::TooLarge);
        }
        let mut datagram: [Bytes; MAX_PARTS] = Default::default();
        datagram[0] = self.qsid.clone();
        for (slot, part) in datagram[1..].iter_mut().zip(parts) {
            slot.clone_from(part);
        }
        let pushed = self
            .sink
            .push_parts(&datagram[..=parts.len()], self.order, None)
            .map_err(push_error);
        self.pass.pushed |= pushed.is_ok();
        self.pass.full |= pushed == Err(DatagramPushError::Full);
        pushed
    }
}

/// Returns the error an exchange sees for the transport's refusal of its datagram.
fn push_error(error: DatagramError) -> DatagramPushError {
    match error {
        DatagramError::OverAllowance => DatagramPushError::Full,
        DatagramError::TooLarge | DatagramError::TooManyParts => DatagramPushError::TooLarge,
        // The session pushes without an expiry, so `Expired` does not occur.
        DatagramError::Unsupported | DatagramError::Closed | DatagramError::Expired => {
            DatagramPushError::Closed
        }
    }
}
