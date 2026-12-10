/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! [`BufQueue`] holds bytes as a queue of shared `bytes::Bytes` segments, so splitting,
//! appending and trimming a body do not copy it. Each queue has a length limit.
//!
//! The crate depends only on `bytes` and `thiserror`, so protocol code that must not pull in an
//! async runtime can share Roxygen's byte container. `roxygen_core` re-exports it as
//! `roxygen_core::buf_queue`.

use std::cell::Cell;
use std::collections::VecDeque;
use std::collections::vec_deque::Iter;
use std::fmt;
use std::io::IoSlice;
use std::mem::ManuallyDrop;
use std::num::NonZeroU64;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use bytes::Buf;
use bytes::Bytes;
use bytes::BytesMut;
use thiserror::Error;

/// Maximum visible length and requested allocation for compact wire segments.
pub const COMPACT_WRITE_LIMIT: usize = 2048;

/// The largest compact segment that is exactly sized, which `Bytes` holds in
/// one allocation where a segment with room takes two.
const COMPACT_EXACT_GROWTH: usize = 128;

/// The smallest allocation of a compact segment larger than
/// `COMPACT_EXACT_GROWTH`.
const COMPACT_GROWTH_MINIMUM: usize = 512;

/// The allocation for a compact segment of `needed` bytes that replaces an
/// allocation of `allocation` bytes. A new segment passes `needed` for both.
fn compact_capacity(allocation: usize, needed: usize) -> usize {
    if needed <= COMPACT_EXACT_GROWTH {
        return needed;
    }
    allocation
        .saturating_mul(2)
        .clamp(COMPACT_GROWTH_MINIMUM, COMPACT_WRITE_LIMIT)
        .max(needed)
}

/// Whether the unique segment `tail` takes a compact copy of `incoming` bytes.
/// A full segment past 128 bytes is usually a payload, and the next payload
/// goes in after it by reference, so a larger copy would duplicate its bytes
/// for room that stays unused.
fn takes_compact_copy(tail: &BytesMut, incoming: usize) -> bool {
    let room = tail.capacity() - tail.len();
    tail.capacity() <= COMPACT_WRITE_LIMIT
        && (room >= incoming || room > 0 || tail.len() <= COMPACT_EXACT_GROWTH)
}

/// A segment of `capacity` bytes that holds `head`, `prefix` and the segments
/// of `body`, `needed` bytes in all.
fn compact_segment(
    capacity: usize,
    needed: usize,
    head: &[u8],
    prefix: &[u8],
    body: &BufQueue,
) -> Bytes {
    if capacity == needed {
        let mut exact = Vec::with_capacity(needed);
        exact.extend_from_slice(head);
        exact.extend_from_slice(prefix);
        body.segments()
            .for_each(|segment| exact.extend_from_slice(segment));
        return Bytes::from(exact);
    }
    let mut writable = BytesMut::with_capacity(capacity);
    writable.extend_from_slice(head);
    writable.extend_from_slice(prefix);
    body.segments()
        .for_each(|segment| writable.extend_from_slice(segment));
    // Sharing the buffer once lets `freeze` and later `try_into_mut` calls
    // reuse it without allocating.
    drop(writable.split_off(capacity));
    writable.freeze()
}

/// The error a [`BufQueue`] operation returns. A failed operation leaves its
/// queues unchanged.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum BufQueueError {
    /// A length past `usize::MAX`: `current` bytes plus `incoming` bytes.
    #[error("buffer length overflow: {current} existing bytes plus {incoming} incoming bytes")]
    LengthOverflow { current: usize, incoming: usize },
    /// A length over the `limit`: `current` queued bytes plus `incoming` bytes.
    #[error(
        "buffer limit {limit} exceeded: {current} existing bytes plus {incoming} incoming bytes"
    )]
    LimitExceeded {
        limit: usize,
        current: usize,
        incoming: usize,
    },
    /// A trim of `requested` bytes from a queue of only `available` bytes.
    #[error("cannot trim {requested} bytes from a buffer containing {available} bytes")]
    TrimUnderflow { requested: usize, available: usize },
    /// A [`BufQueue::coalesce`] of `length` bytes, over the maximum `limit`.
    #[error("cannot coalesce {length} bytes with an explicit maximum of {limit}")]
    CoalesceLimitExceeded { limit: usize, length: usize },
}

/// Per-segment steps that tests count on their own thread.
#[cfg(test)]
mod steps {
    use std::cell::Cell;
    use std::thread::LocalKey;

    std::thread_local! {
        /// Segments pushed through `Segments::push_back`.
        pub(super) static SEGMENT_PUSHES: Cell<usize> = const { Cell::new(0) };
        /// Segments that the general trim loop measures and pops.
        pub(super) static SEGMENT_TRIMS: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn count(counter: &'static LocalKey<Cell<usize>>) {
        counter.with(|count| count.set(count.get() + 1));
    }

    /// Runs `run` and returns its value and how often it took `counter`'s step.
    pub(super) fn counted<T>(
        counter: &'static LocalKey<Cell<usize>>,
        run: impl FnOnce() -> T,
    ) -> (T, usize) {
        let before = counter.with(Cell::get);
        let value = run();
        (value, counter.with(Cell::get) - before)
    }
}

/// A queue of immutable byte segments bounded by their visible logical length.
#[derive(Debug)]
pub struct BufQueue {
    segments: Segments,
    length: usize,
    limit: usize,
    backing: Backing,
}

// Queues move by value on every event; a larger queue adds copying to each move.
const _: () = assert!(size_of::<BufQueue>() <= 72);

/// A queue's backing-capacity bound and lineage.
///
/// Splits and shared clones of a queue share its lineage. The queue that the
/// lineage was assigned to, its trunk, keeps it through appends, so the trunk's
/// bound covers every allocation that the lineage's queues took from it.
/// Another queue keeps the lineage only through appends of its own lineage or
/// of no allocation. So among any queues of one lineage, the largest bound also
/// bounds the backing that they hold together.
#[derive(Clone, Copy, Debug)]
struct Backing {
    /// The bound, or `usize::MAX` when it is unknown.
    capacity: usize,
    /// 0 without a lineage, else the lineage id shifted left by one, plus
    /// [`TRUNK`] on the trunk.
    lineage: u64,
}

const TRUNK: u64 = 1;

/// Lineage ids that a thread takes from [`NEXT_LINEAGE_BLOCK`] at a time.
const LINEAGE_BLOCK: u64 = 1024;

/// The first id of the next block of lineage ids. A lineage keeps its id in 63
/// bits, which last 292 years at a billion ids a second.
static NEXT_LINEAGE_BLOCK: AtomicU64 = AtomicU64::new(1);

std::thread_local! {
    /// The next lineage id that this thread hands out, and the end of its block.
    static LINEAGE_IDS: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

fn next_lineage_id() -> u64 {
    LINEAGE_IDS.with(|ids| {
        let (mut next, mut end) = ids.get();
        if next == end {
            next = NEXT_LINEAGE_BLOCK.fetch_add(LINEAGE_BLOCK, Ordering::Relaxed);
            end = next + LINEAGE_BLOCK;
        }
        ids.set((next + 1, end));
        next
    })
}

impl Backing {
    const EMPTY: Self = Self::known(0);
    const UNKNOWN: Self = Self::known(usize::MAX);

    const fn known(capacity: usize) -> Self {
        Self {
            capacity,
            lineage: 0,
        }
    }

    fn bound(self) -> Option<usize> {
        (self.capacity != usize::MAX).then_some(self.capacity)
    }

    /// Makes this queue the trunk of a new lineage if its bound is known and
    /// nonzero and it has no lineage yet.
    fn assign_lineage(&mut self) {
        if self.lineage == 0 && self.capacity != 0 && self.capacity != usize::MAX {
            self.lineage = (next_lineage_id() << 1) | TRUNK;
        }
    }

    /// The backing of a split or shared clone of this queue.
    fn shared(self) -> Self {
        Self {
            capacity: self.capacity,
            lineage: self.lineage & !TRUNK,
        }
    }

    /// The backing once a queue with backing `other` is appended. The trunk
    /// keeps its lineage, and any other queue without an allocation takes the
    /// appended queue's lineage.
    fn append(self, other: Self) -> Self {
        let capacity = self.capacity.saturating_add(other.capacity);
        let lineage = if capacity == usize::MAX {
            0
        } else if self.lineage & TRUNK != 0 {
            self.lineage
        } else if self.capacity == 0 {
            other.lineage
        } else if other.capacity == 0 || self.lineage >> 1 == other.lineage >> 1 {
            self.lineage
        } else {
            0
        };
        Self { capacity, lineage }
    }
}

/// The smallest capacity `VecDeque` growth allocates for `Bytes` segments.
const MIN_SEGMENT_CAPACITY: usize = 4;

/// The most containers of [`MIN_SEGMENT_CAPACITY`] a thread keeps, bounding
/// them at 1 KiB per thread.
const KEPT_CONTAINERS: usize = 8;

/// The largest refill hint, bounding a hinted container at 2 KiB.
const MAX_SEGMENT_HINT: u16 = 64;

#[derive(Clone, Debug)]
enum Segments {
    /// At most one segment, plus the refill hint: the capacity of the last
    /// container that left this queue, capped at [`MAX_SEGMENT_HINT`]. Both
    /// variants carry the hint in the tag word's padding, adding no size.
    Inline(Bytes, u16),
    /// A container allocated at the smallest capacity, as without a hint. Only
    /// its first growth past that jumps to the hint, so fills of at most
    /// [`MIN_SEGMENT_CAPACITY`] segments allocate exactly as unhinted queues
    /// do, and such a fill leaves a small hint behind.
    Many(Container, u16),
}

/// A segment container. Dropping one of [`MIN_SEGMENT_CAPACITY`] releases its
/// segments and keeps the empty container on this thread, and the thread's
/// next container of that capacity is a kept one, so a queue that spills and
/// is dropped every event stops allocating its container.
///
/// Dropping a container moves its deque out, so the deque left behind, which
/// is never dropped, is always unallocated.
#[derive(Clone, Default)]
struct Container(ManuallyDrop<VecDeque<Bytes>>);

/// Empty containers of [`MIN_SEGMENT_CAPACITY`] that this thread keeps: the
/// first `count` slots, the most recently kept last.
struct KeptContainers {
    count: Cell<usize>,
    slots: [Cell<Option<VecDeque<Bytes>>>; KEPT_CONTAINERS],
}

std::thread_local! {
    static KEPT: KeptContainers = const {
        KeptContainers {
            count: Cell::new(0),
            slots: [const { Cell::new(None) }; KEPT_CONTAINERS],
        }
    };
}

impl KeptContainers {
    fn take(&self) -> Option<VecDeque<Bytes>> {
        let count = self.count.get().checked_sub(1)?;
        self.count.set(count);
        self.slots[count].take()
    }

    /// Moves `container` here and returns `true`, unless this thread already keeps
    /// `KEPT_CONTAINERS` containers.
    fn keep(&self, container: &mut VecDeque<Bytes>) -> bool {
        let count = self.count.get();
        let Some(slot) = self.slots.get(count) else {
            return false;
        };
        slot.set(Some(std::mem::take(container)));
        self.count.set(count + 1);
        true
    }
}

impl Container {
    fn with_capacity(capacity: usize) -> Self {
        if capacity == MIN_SEGMENT_CAPACITY
            && let Ok(Some(kept)) = KEPT.try_with(KeptContainers::take)
        {
            return Self(ManuallyDrop::new(kept));
        }
        Self(ManuallyDrop::new(VecDeque::with_capacity(capacity)))
    }

    fn into_inner(mut self) -> VecDeque<Bytes> {
        std::mem::take(&mut self.0)
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        release(&mut self.0);
    }
}

/// Drops a container's segments and frees it, except that this thread keeps
/// one of [`MIN_SEGMENT_CAPACITY`] when it has room. Either way an unallocated
/// container is left behind.
///
/// Out of line, so that the drop glue of `Segments` stays small enough to be
/// inlined.
#[inline(never)]
fn release(container: &mut VecDeque<Bytes>) {
    if container.capacity() == MIN_SEGMENT_CAPACITY {
        // Before the kept containers are touched, so a segment owner that
        // drops another queue cannot interleave with this keep. Through a
        // local, so a panicking segment drop still frees the container.
        if !container.is_empty() {
            let mut segments = std::mem::take(container);
            segments.clear();
            *container = segments;
        }
        // While this thread exits, its kept containers may already be gone.
        if KEPT.try_with(|kept| kept.keep(container)) == Ok(true) {
            return;
        }
    }
    drop(std::mem::take(container));
}

impl Deref for Container {
    type Target = VecDeque<Bytes>;

    fn deref(&self) -> &VecDeque<Bytes> {
        &self.0
    }
}

impl DerefMut for Container {
    fn deref_mut(&mut self) -> &mut VecDeque<Bytes> {
        &mut self.0
    }
}

impl fmt::Debug for Container {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, formatter)
    }
}

fn segment_hint(capacity: usize) -> u16 {
    capacity.min(usize::from(MAX_SEGMENT_HINT)) as u16
}

/// Makes room for `incoming` more segments. Growth reaches at least `hint`,
/// and otherwise follows `VecDeque`'s own doubling.
fn reserve_hinted(segments: &mut VecDeque<Bytes>, incoming: usize, hint: usize) {
    let needed = segments.len() + incoming;
    if needed > segments.capacity() {
        segments.reserve(needed.max(hint) - segments.len());
    }
}

impl Segments {
    fn push_back(&mut self, bytes: Bytes) {
        #[cfg(test)]
        steps::count(&steps::SEGMENT_PUSHES);
        match self {
            Self::Inline(segment, _) if segment.is_empty() => *segment = bytes,
            Self::Inline(segment, hint) => {
                let mut segments = Container::with_capacity(MIN_SEGMENT_CAPACITY);
                segments.push_back(std::mem::take(segment));
                segments.push_back(bytes);
                *self = Self::Many(segments, *hint);
            }
            Self::Many(segments, hint) => {
                reserve_hinted(segments, 1, usize::from(*hint));
                segments.push_back(bytes);
            }
        }
    }

    fn pop_front(&mut self) -> Option<Bytes> {
        match self {
            Self::Inline(segment, _) => (!segment.is_empty()).then(|| std::mem::take(segment)),
            Self::Many(segments, _) => segments.pop_front(),
        }
    }

    /// Makes room for `additional` more segments. An inline queue moves into a
    /// container of at least the smallest capacity.
    fn reserve(&mut self, additional: usize) {
        match self {
            Self::Inline(segment, hint) => {
                let queued = usize::from(!segment.is_empty());
                if queued + additional > 1 {
                    let capacity = (queued + additional).max(MIN_SEGMENT_CAPACITY);
                    let mut segments = Container::with_capacity(capacity);
                    if queued != 0 {
                        segments.push_back(std::mem::take(segment));
                    }
                    *self = Self::Many(segments, *hint);
                }
            }
            Self::Many(segments, hint) => reserve_hinted(segments, additional, usize::from(*hint)),
        }
    }

    /// Moves every segment out and leaves this queue unallocated. A departing
    /// container leaves its capacity behind as the refill hint.
    fn take(&mut self) -> Self {
        match self {
            Self::Inline(segment, _) => Self::Inline(std::mem::take(segment), 0),
            Self::Many(segments, _) => {
                let hint = segment_hint(segments.capacity());
                let mut taken = std::mem::replace(self, Self::Inline(Bytes::new(), hint));
                taken.set_hint(0);
                taken
            }
        }
    }

    fn departure_hint(&self) -> u16 {
        match self {
            Self::Inline(_, hint) => *hint,
            Self::Many(segments, _) => segment_hint(segments.capacity()),
        }
    }

    fn set_hint(&mut self, hint: u16) {
        match self {
            Self::Inline(_, own) | Self::Many(_, own) => *own = hint,
        }
    }

    /// Swaps `other`'s segments into this unallocated queue. Each queue keeps
    /// its own hint, except that a departing container sets `other`'s.
    fn adopt(&mut self, other: &mut Self) {
        let hint = self.departure_hint();
        let departing = other.departure_hint();
        std::mem::swap(self, other);
        self.set_hint(hint);
        other.set_hint(departing);
    }

    /// Moves the segments that hold the first `amount` bytes, splitting a
    /// boundary segment. `amount` must be nonzero and below the visible length.
    ///
    /// A multi-segment result takes one container sized for its segments, or
    /// takes this container when at most one segment remains here.
    fn split_to(&mut self, amount: usize) -> Self {
        let segments = match self {
            Self::Inline(segment, _) => return Self::Inline(segment.split_to(amount), 0),
            Self::Many(segments, _) => segments,
        };
        let mut remaining = amount;
        let whole = segments
            .iter()
            .position(|segment| {
                let covered = remaining != 0 && segment.len() <= remaining;
                if covered {
                    remaining -= segment.len();
                }
                !covered
            })
            .expect("a split below the visible length ends before the last segment");
        let partial = remaining != 0;
        let taken = whole + usize::from(partial);
        let boundary = "a split below the visible length leaves a segment";
        if taken == 1 {
            let segment = if partial {
                segments.front_mut().expect(boundary).split_to(remaining)
            } else {
                segments.pop_front().expect(boundary)
            };
            return Self::Inline(segment, 0);
        }
        if segments.len() - whole == 1 {
            let hint = segment_hint(segments.capacity());
            let mut prefix = std::mem::take(segments);
            let last = prefix.back_mut().expect(boundary);
            let rest = if partial {
                let head = last.split_to(remaining);
                std::mem::replace(last, head)
            } else {
                prefix.pop_back().expect(boundary)
            };
            *self = Self::Inline(rest, hint);
            return Self::Many(prefix, 0);
        }
        let mut prefix = Container::with_capacity(taken.max(MIN_SEGMENT_CAPACITY));
        prefix.extend(segments.drain(..whole));
        if partial {
            prefix.push_back(segments.front_mut().expect(boundary).split_to(remaining));
        }
        Self::Many(prefix, 0)
    }

    /// Before `source` is appended, makes sure that any container the append
    /// would allocate or grow has room for at least `preferred` segments. Appends
    /// that do not allocate keep their shape. An unallocated queue adopts the
    /// source container, and an inline segment moves into a source container with
    /// room.
    fn grow_for(&mut self, source: &Self, preferred: usize) {
        let incoming = match source {
            Self::Inline(..) => 1,
            Self::Many(segments, _) => segments.len(),
        };
        match (&mut *self, source) {
            (Self::Inline(segment, _), _) if segment.is_empty() => {}
            (Self::Inline(..), Self::Many(source, _)) if source.len() < source.capacity() => {}
            (Self::Inline(segment, hint), _) => {
                let capacity = (1 + incoming).max(preferred).max(MIN_SEGMENT_CAPACITY);
                let mut segments = Container::with_capacity(capacity);
                segments.push_back(std::mem::take(segment));
                *self = Self::Many(segments, *hint);
            }
            (Self::Many(segments, hint), _) if segments.capacity() != 0 => {
                reserve_hinted(segments, incoming, preferred.max(usize::from(*hint)));
            }
            (Self::Many(..), _) => {}
        }
    }

    /// Moves the segments that hold the first `amount` bytes to the back of
    /// `destination`, splitting a boundary segment. `amount` must be nonzero
    /// and below the visible length.
    fn move_prefix_to(&mut self, amount: usize, destination: &mut Self) {
        let segments = match self {
            Self::Inline(segment, _) => return destination.push_back(segment.split_to(amount)),
            Self::Many(segments, _) => segments,
        };
        let boundary = "a prefix below the visible length ends before the last segment";
        let mut remaining = amount;
        loop {
            let front = segments.front_mut().expect(boundary);
            if front.len() > remaining {
                destination.push_back(front.split_to(remaining));
                return;
            }
            remaining -= front.len();
            destination.push_back(segments.pop_front().expect(boundary));
            if remaining == 0 {
                return;
            }
        }
    }
}

#[derive(Clone, Debug)]
enum SegmentRefs<'a> {
    Inline(std::option::IntoIter<&'a Bytes>),
    Many(Iter<'a, Bytes>),
}

/// A borrowed iterator over a queue's immutable byte segments.
///
/// Cloning preserves the current position without copying payloads.
#[derive(Clone, Debug)]
pub struct BufQueueSegments<'a> {
    inner: SegmentRefs<'a>,
}

impl<'a> Iterator for BufQueueSegments<'a> {
    type Item = &'a Bytes;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            SegmentRefs::Inline(segments) => segments.next(),
            SegmentRefs::Many(segments) => segments.next(),
        }
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        match &mut self.inner {
            SegmentRefs::Inline(segments) => segments.nth(n),
            SegmentRefs::Many(segments) => segments.nth(n),
        }
    }

    fn count(self) -> usize {
        match self.inner {
            SegmentRefs::Inline(segments) => segments.count(),
            SegmentRefs::Many(segments) => segments.count(),
        }
    }

    fn last(self) -> Option<Self::Item> {
        match self.inner {
            SegmentRefs::Inline(segments) => segments.last(),
            SegmentRefs::Many(segments) => segments.last(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let length = self.len();
        (length, Some(length))
    }
}

impl ExactSizeIterator for BufQueueSegments<'_> {
    fn len(&self) -> usize {
        match &self.inner {
            SegmentRefs::Inline(segments) => segments.len(),
            SegmentRefs::Many(segments) => segments.len(),
        }
    }
}

enum IntoSegments {
    Inline(std::option::IntoIter<Bytes>),
    Many(std::collections::vec_deque::IntoIter<Bytes>),
}

impl Iterator for IntoSegments {
    type Item = Bytes;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline(segments) => segments.next(),
            Self::Many(segments) => segments.next(),
        }
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        match self {
            Self::Inline(segments) => segments.nth(n),
            Self::Many(segments) => segments.nth(n),
        }
    }

    fn count(self) -> usize {
        match self {
            Self::Inline(segments) => segments.count(),
            Self::Many(segments) => segments.count(),
        }
    }

    fn last(self) -> Option<Self::Item> {
        match self {
            Self::Inline(segments) => segments.last(),
            Self::Many(segments) => segments.last(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let length = self.len();
        (length, Some(length))
    }
}

impl ExactSizeIterator for IntoSegments {
    fn len(&self) -> usize {
        match self {
            Self::Inline(segments) => segments.len(),
            Self::Many(segments) => segments.len(),
        }
    }
}

impl BufQueue {
    /// Creates an empty queue without allocating. Adding bytes that would take
    /// its length past `limit` fails with [`BufQueueError::LimitExceeded`], or
    /// with [`BufQueueError::LengthOverflow`] if that length overflows `usize`.
    pub fn new(limit: usize) -> Self {
        Self {
            segments: Segments::Inline(Bytes::new(), 0),
            length: 0,
            limit,
            backing: Backing::EMPTY,
        }
    }

    /// Creates an empty queue whose segment container holds `segments`
    /// segments before it grows.
    pub fn with_segment_capacity(limit: usize, segments: usize) -> Self {
        Self {
            segments: if segments > 1 {
                Segments::Many(Container::with_capacity(segments), 0)
            } else {
                Segments::Inline(Bytes::new(), 0)
            },
            length: 0,
            limit,
            backing: Backing::EMPTY,
        }
    }

    /// Moves `bytes` into a queue while preserving its shared backing storage.
    ///
    /// Builds the queue in place, as [`new`](Self::new) then
    /// [`push_bytes`](Self::push_bytes) would leave it, so an inlined call
    /// whose `limit` is the segment's length cannot fail.
    #[inline]
    pub fn from_bytes(bytes: Bytes, limit: usize) -> Result<Self, BufQueueError> {
        let length = bytes.len();
        if length > limit {
            return Err(BufQueueError::LimitExceeded {
                limit,
                current: 0,
                incoming: length,
            });
        }
        if length == 0 {
            return Ok(Self::new(limit));
        }
        Ok(Self {
            segments: Segments::Inline(bytes, 0),
            length,
            limit,
            backing: Backing::UNKNOWN,
        })
    }

    /// Moves a vector without copying and records its full backing capacity.
    pub fn from_vec(bytes: Vec<u8>, limit: usize) -> Result<Self, BufQueueError> {
        let mut queue = Self::new(limit);
        queue.push_vec(bytes)?;
        Ok(queue)
    }

    /// Conservative backing-capacity bound, separate from logical admission.
    ///
    /// Arbitrary `Bytes` may hide a larger allocation and yield `None`. Shared
    /// splits and trims retain the original bound until the queue is empty.
    pub fn backing_capacity_upper_bound(&self) -> Option<usize> {
        self.backing.bound()
    }

    /// The lineage that this queue shares with queues split or cloned from the
    /// same queue, or `None` without one. Among any queues of one lineage, the
    /// largest [`backing_capacity_upper_bound`](Self::backing_capacity_upper_bound)
    /// also bounds the backing that they hold together, so a caller that retains
    /// several of them can charge that bound once.
    ///
    /// [`split_at_most`](Self::split_at_most) assigns a lineage to a queue whose
    /// bound is known and nonzero. Pushes and appends keep it only where that
    /// bound still holds, and an emptied queue has none.
    pub fn backing_lineage(&self) -> Option<NonZeroU64> {
        NonZeroU64::new(self.backing.lineage >> 1)
    }

    /// Copies `bytes` into a new immutable backing allocation.
    pub fn copy_from_slice(bytes: &[u8], limit: usize) -> Result<Self, BufQueueError> {
        let mut queue = Self::new(limit);
        queue.push_copy(bytes)?;
        Ok(queue)
    }

    /// Returns the number of bytes in the queue, summed over its segments.
    pub fn chain_length(&self) -> usize {
        self.length
    }

    /// Returns the length limit.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Changes the length limit. A limit below the queued length fails with
    /// [`BufQueueError::LimitExceeded`].
    pub fn set_limit(&mut self, limit: usize) -> Result<(), BufQueueError> {
        if limit < self.length {
            return Err(BufQueueError::LimitExceeded {
                limit,
                current: self.length,
                incoming: 0,
            });
        }
        self.limit = limit;
        Ok(())
    }

    /// Returns how many more bytes fit before the queue reaches its limit.
    pub fn remaining_capacity(&self) -> usize {
        self.limit - self.length
    }

    /// Returns `true` if the queue does not hold any bytes.
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// Returns the number of segments in the queue, 0 when it is empty.
    pub fn segment_count(&self) -> usize {
        match &self.segments {
            Segments::Inline(segment, _) => usize::from(!segment.is_empty()),
            Segments::Many(segments, _) => segments.len(),
        }
    }

    /// Returns the first segment, or `None` if the queue is empty.
    pub fn front(&self) -> Option<&Bytes> {
        match &self.segments {
            Segments::Inline(segment, _) => (!segment.is_empty()).then_some(segment),
            Segments::Many(segments, _) => segments.front(),
        }
    }

    /// Borrows each segment in queue order without copying or coalescing.
    pub fn segments(&self) -> BufQueueSegments<'_> {
        BufQueueSegments {
            inner: match &self.segments {
                Segments::Inline(segment, _) => {
                    SegmentRefs::Inline((!segment.is_empty()).then_some(segment).into_iter())
                }
                Segments::Many(segments, _) => SegmentRefs::Many(segments.iter()),
            },
        }
    }

    /// Borrows each segment as an `IoSlice` in queue order, for vectored I/O.
    pub fn iovecs(&self) -> impl ExactSizeIterator<Item = IoSlice<'_>> {
        self.segments()
            .map(|segment| IoSlice::new(segment.as_ref()))
    }

    /// Fills `dst` with the leading segments as `IoSlice`s, in queue order,
    /// and returns how many it filled. Slots past that count are unchanged.
    pub fn fill_iovecs<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        dst.iter_mut()
            .zip(self.iovecs())
            .for_each(|(slot, iovec)| *slot = iovec);
        dst.len().min(self.segment_count())
    }

    /// Appends `bytes` while preserving its shared backing storage.
    pub fn push_bytes(&mut self, bytes: Bytes) -> Result<(), BufQueueError> {
        let new_length = self.checked_new_length(bytes.len())?;
        self.push_checked(bytes, new_length, Backing::UNKNOWN);
        Ok(())
    }

    /// Appends `bytes` and records `capacity` as its backing bound, as
    /// [`push_vec`](Self::push_vec) records a vector's capacity.
    pub fn push_bytes_with_backing(
        &mut self,
        bytes: Bytes,
        capacity: usize,
    ) -> Result<(), BufQueueError> {
        let new_length = self.checked_new_length(bytes.len())?;
        self.push_checked(bytes, new_length, Backing::known(capacity));
        Ok(())
    }

    /// Appends static bytes, which retain no heap allocation.
    pub fn push_static(&mut self, bytes: &'static [u8]) -> Result<(), BufQueueError> {
        let new_length = self.checked_new_length(bytes.len())?;
        self.push_checked(Bytes::from_static(bytes), new_length, Backing::EMPTY);
        Ok(())
    }

    /// Appends a vector without copying and records its full backing capacity.
    pub fn push_vec(&mut self, bytes: Vec<u8>) -> Result<(), BufQueueError> {
        let new_length = self.checked_new_length(bytes.len())?;
        let capacity = bytes.capacity();
        self.push_checked(Bytes::from(bytes), new_length, Backing::known(capacity));
        Ok(())
    }

    /// Copies `bytes` into a new immutable backing allocation and appends it.
    pub fn push_copy(&mut self, bytes: &[u8]) -> Result<(), BufQueueError> {
        let new_length = self.checked_new_length(bytes.len())?;
        self.push_checked(
            Bytes::from(bytes.to_vec().into_boxed_slice()),
            new_length,
            Backing::known(bytes.len()),
        );
        Ok(())
    }

    /// Copies into the existing tail only when its backing is unique and has
    /// enough spare capacity. This does not grow the backing or add a segment.
    ///
    /// Returns `false` without changing visible bytes, pointers or bounds when
    /// the tail cannot accept the copy. Recovering a unique tail may replace
    /// ownership metadata even when it lacks capacity. Empty input succeeds.
    pub fn try_append_copy_to_tail(&mut self, bytes: &[u8]) -> Result<bool, BufQueueError> {
        let new_length = self.checked_new_length(bytes.len())?;
        if bytes.is_empty() {
            return Ok(true);
        }
        let tail = match &mut self.segments {
            Segments::Inline(segment, _) => segment,
            Segments::Many(segments, _) => {
                let Some(segment) = segments.back_mut() else {
                    return Ok(false);
                };
                segment
            }
        };
        if tail.is_empty() {
            return Ok(false);
        }
        match std::mem::take(tail).try_into_mut() {
            Ok(mut writable) => {
                let appended = bytes.len() <= writable.capacity() - writable.len();
                if appended {
                    writable.extend_from_slice(bytes);
                }
                *tail = writable.freeze();
                if appended {
                    self.length = new_length;
                }
                Ok(appended)
            }
            Err(original) => {
                *tail = original;
                Ok(false)
            }
        }
    }

    /// Copies a prefix and body into the last segment when that segment is
    /// unique and its capacity, from its first visible byte, is at most
    /// [`COMPACT_WRITE_LIMIT`], whatever backs the segments before it.
    ///
    /// The copy fills the segment's spare capacity or replaces the segment
    /// with a larger copy. Only a segment that has spare capacity or at most
    /// 128 visible bytes is replaced, so that a payload that fills its
    /// allocation is not copied. A segment that grows to at most 128 bytes is
    /// replaced with an exactly sized copy. A larger replacement allocates
    /// twice the old allocation and at least 512 bytes, at most
    /// [`COMPACT_WRITE_LIMIT`], so that a run of small appends copies each byte
    /// a bounded number of times. Returns `false` without changing visible
    /// bytes when the last segment cannot take the copy within
    /// [`COMPACT_WRITE_LIMIT`], although checking a unique segment may replace
    /// its ownership metadata. The body is borrowed and remains intact,
    /// including when output capacity is exceeded.
    pub fn try_append_compact_to_tail(
        &mut self,
        prefix: &[u8],
        body: &Self,
    ) -> Result<bool, BufQueueError> {
        let (incoming, new_length) = self.checked_compact_length(prefix, body)?;
        Ok(self.compact_into_tail(prefix, body, incoming, new_length))
    }

    /// Copies a prefix and body into the last segment as
    /// [`try_append_compact_to_tail`](Self::try_append_compact_to_tail) does,
    /// or else into a new segment. A new segment of at most 128 bytes is
    /// exactly sized. A larger one allocates twice the copy and at least 512
    /// bytes, at most [`COMPACT_WRITE_LIMIT`] unless the copy alone is larger,
    /// so that later appends fill it in place. The body is borrowed and remains
    /// intact, including when output capacity is exceeded.
    pub fn append_compact(&mut self, prefix: &[u8], body: &Self) -> Result<(), BufQueueError> {
        let (incoming, new_length) = self.checked_compact_length(prefix, body)?;
        if incoming == 0 || self.compact_into_tail(prefix, body, incoming, new_length) {
            return Ok(());
        }
        let capacity = compact_capacity(incoming, incoming);
        let segment = compact_segment(capacity, incoming, &[], prefix, body);
        self.push_checked(segment, new_length, Backing::known(capacity));
        Ok(())
    }

    fn checked_compact_length(
        &self,
        prefix: &[u8],
        body: &Self,
    ) -> Result<(usize, usize), BufQueueError> {
        let incoming =
            prefix
                .len()
                .checked_add(body.length)
                .ok_or(BufQueueError::LengthOverflow {
                    current: prefix.len(),
                    incoming: body.length,
                })?;
        Ok((incoming, self.checked_new_length(incoming)?))
    }

    /// The copy of [`try_append_compact_to_tail`](Self::try_append_compact_to_tail),
    /// after the caller has checked that `new_length` fits the limit.
    fn compact_into_tail(
        &mut self,
        prefix: &[u8],
        body: &Self,
        incoming: usize,
        new_length: usize,
    ) -> bool {
        let tail = match &mut self.segments {
            Segments::Inline(segment, _) => segment,
            Segments::Many(segments, _) => {
                let Some(segment) = segments.back_mut() else {
                    return false;
                };
                segment
            }
        };
        if tail.is_empty() || incoming > COMPACT_WRITE_LIMIT.saturating_sub(tail.len()) {
            return false;
        }
        let mut writable = match std::mem::take(tail).try_into_mut() {
            Ok(writable) if takes_compact_copy(&writable, incoming) => writable,
            Ok(writable) => {
                *tail = writable.freeze();
                return false;
            }
            Err(original) => {
                *tail = original;
                return false;
            }
        };
        if writable.capacity() - writable.len() < incoming {
            // The vector's capacity is the whole allocation, including any
            // offset that trimming left before the view.
            let bytes = Vec::<u8>::from(writable);
            let needed = bytes.len() + incoming;
            let capacity = compact_capacity(bytes.capacity(), needed);
            *tail = compact_segment(capacity, needed, &bytes, prefix, body);
            // The replaced tail was unique, so the bound of a trunk still
            // covers its lineage without it.
            self.backing = match self
                .backing
                .bound()
                .and_then(|bound| bound.checked_sub(bytes.capacity()))
            {
                Some(others) => Backing {
                    capacity: others,
                    ..self.backing
                }
                .append(Backing::known(capacity)),
                None => Backing::UNKNOWN,
            };
        } else {
            writable.extend_from_slice(prefix);
            body.segments()
                .for_each(|segment| writable.extend_from_slice(segment));
            *tail = writable.freeze();
        }
        self.length = new_length;
        true
    }

    /// Moves every segment from `other` on success and leaves both queues
    /// unchanged when this queue lacks capacity.
    pub fn append(&mut self, other: &mut Self) -> Result<(), BufQueueError> {
        let new_length = self.checked_new_length(other.length)?;
        self.backing = self.backing.append(other.backing);
        if !other.is_empty() {
            let unallocated = match &self.segments {
                Segments::Inline(segment, _) => segment.is_empty(),
                Segments::Many(segments, _) => segments.capacity() == 0,
            };
            if unallocated {
                self.segments.adopt(&mut other.segments);
            } else {
                match (&mut self.segments, &mut other.segments) {
                    (destination, Segments::Inline(segment, _)) => {
                        destination.push_back(std::mem::take(segment));
                    }
                    (Segments::Inline(segment, own), Segments::Many(source, _))
                        if source.len() < source.capacity() =>
                    {
                        let own = *own;
                        source.push_front(std::mem::take(segment));
                        let departing = segment_hint(source.capacity());
                        std::mem::swap(&mut self.segments, &mut other.segments);
                        self.segments.set_hint(own);
                        other.segments.set_hint(departing);
                    }
                    (Segments::Inline(segment, own), Segments::Many(source, _)) => {
                        let mut segments = Container::with_capacity(source.len() + 1);
                        segments.push_back(std::mem::take(segment));
                        segments.append(source);
                        self.segments = Segments::Many(segments, *own);
                    }
                    (Segments::Many(destination, hint), Segments::Many(source, _)) => {
                        reserve_hinted(destination, source.len(), usize::from(*hint));
                        destination.append(source);
                    }
                }
            }
        }
        self.length = new_length;
        other.length = 0;
        other.backing = Backing::EMPTY;
        Ok(())
    }

    /// Appends like [`append`](Self::append). When the move has to allocate or
    /// grow this queue's segment container, the container gets room for at
    /// least `segments` segments, so a queue that keeps coalescing grows once.
    pub fn append_with_growth_hint(
        &mut self,
        other: &mut Self,
        segments: u16,
    ) -> Result<(), BufQueueError> {
        if !other.is_empty() && self.checked_new_length(other.length).is_ok() {
            self.segments
                .grow_for(&other.segments, usize::from(segments));
        }
        self.append(other)
    }

    /// The segment container's capacity, capped at 64, for sizing a later
    /// queue that fills the same way. A queue without a container reports 0.
    pub fn segment_growth_hint(&self) -> u16 {
        match &self.segments {
            Segments::Inline(..) => 0,
            Segments::Many(segments, _) => segment_hint(segments.capacity()),
        }
    }

    /// Makes room for `segments` more segments, so that adding them does not
    /// grow the segment container.
    #[doc(hidden)]
    pub fn reserve_segments(&mut self, segments: usize) {
        self.segments.reserve(segments);
    }

    /// Keeps the first `length` bytes and drops the rest, cutting a boundary
    /// segment's view. A queue of at most `length` bytes is left unchanged. The
    /// backing bound stays as it was until the queue is empty.
    #[doc(hidden)]
    pub fn truncate(&mut self, length: usize) {
        while self.length > length {
            let excess = self.length - length;
            let back = match &mut self.segments {
                Segments::Inline(segment, _) => segment,
                Segments::Many(segments, _) => segments
                    .back_mut()
                    .expect("cached nonzero length requires a back segment"),
            };
            if back.len() > excess {
                back.truncate(back.len() - excess);
                self.length = length;
                return;
            }
            let back = match &mut self.segments {
                Segments::Inline(segment, _) => std::mem::take(segment),
                Segments::Many(segments, _) => segments
                    .pop_back()
                    .expect("cached nonzero length requires a back segment"),
            };
            self.length -= back.len();
            if self.is_empty() {
                self.backing = Backing::EMPTY;
            }
            drop(back);
        }
    }

    /// Moves at most `amount` front bytes of `other` onto this queue, sharing
    /// a split boundary segment's backing, and returns how many moved.
    ///
    /// Both queues end in the same state as after `other.split_at_most(amount)`
    /// followed by appending the result, including the conservative backing
    /// bounds, except that `other` is not assigned a backing lineage. When this
    /// queue lacks capacity, neither queue changes.
    pub fn append_prefix_from(
        &mut self,
        other: &mut Self,
        amount: usize,
    ) -> Result<usize, BufQueueError> {
        let amount = amount.min(other.length);
        if amount == 0 {
            return Ok(0);
        }
        if amount == other.length {
            self.append(other)?;
            return Ok(amount);
        }
        let new_length = self.checked_new_length(amount)?;
        other.segments.move_prefix_to(amount, &mut self.segments);
        self.length = new_length;
        other.length -= amount;
        self.backing = self.backing.append(other.backing.shared());
        Ok(amount)
    }

    /// Moves every segment out, leaving this queue empty. When a segment
    /// container leaves, the queue keeps its capacity as a hint, so a refill
    /// that outgrows the smallest container grows once instead of doubling.
    pub fn take(&mut self) -> Self {
        let taken = Self {
            segments: self.segments.take(),
            length: self.length,
            limit: self.limit,
            backing: self.backing,
        };
        self.length = 0;
        self.backing = Backing::EMPTY;
        taken
    }

    /// Returns a queue with the same bytes and limit whose segments share this
    /// queue's storage, so the payload is not copied. The clone shares this
    /// queue's backing lineage, if it has one.
    pub fn clone_shared(&self) -> Self {
        Self {
            segments: self.segments.clone(),
            length: self.length,
            limit: self.limit,
            backing: self.backing.shared(),
        }
    }

    /// Splits off the first `amount` bytes, or every byte if fewer are queued,
    /// into a queue with the same limit. A cut segment is shared, not copied.
    /// The split shares this queue's backing lineage, which this queue is
    /// assigned first if its backing bound is known and nonzero.
    pub fn split_at_most(&mut self, amount: usize) -> Self {
        if amount == 0 || self.is_empty() {
            return Self::new(self.limit);
        }
        self.backing.assign_lineage();
        if amount >= self.length {
            return self.take();
        }

        let segments = self.segments.split_to(amount);
        self.length -= amount;
        Self {
            segments,
            length: amount,
            limit: self.limit,
            backing: self.backing.shared(),
        }
    }

    /// Inlined, so that a caller in another crate makes one call, to the loop
    /// that the trim needs.
    #[inline]
    pub fn trim_start_at_most(&mut self, amount: usize) -> usize {
        let trim_length = amount.min(self.length);
        if trim_length == 0 {
            return 0;
        }
        if trim_length == self.length {
            self.release_segments();
        } else {
            self.trim_segments(trim_length);
        }
        trim_length
    }

    /// Trims the first `trim_length` bytes, measuring each segment against the
    /// amount left to trim.
    fn trim_segments(&mut self, trim_length: usize) {
        let mut remaining = trim_length;
        while remaining != 0 {
            #[cfg(test)]
            steps::count(&steps::SEGMENT_TRIMS);
            let mut segment = self
                .segments
                .pop_front()
                .expect("cached nonzero length requires a front segment");
            let consumed = remaining.min(segment.len());
            remaining -= consumed;
            self.length -= consumed;
            if self.is_empty() {
                self.backing = Backing::EMPTY;
            }
            if consumed < segment.len() {
                segment.advance(consumed);
                match &mut self.segments {
                    Segments::Inline(front, _) => *front = segment,
                    Segments::Many(segments, _) => segments.push_front(segment),
                }
            }
        }
    }

    /// Trims every segment, in order, as the general trim loop would, but
    /// without measuring each one against the amount left to trim. The queue
    /// keeps its container. A segment drop that panics leaves the segments
    /// after it queued and counted, as the general loop does.
    fn release_segments(&mut self) {
        match &mut self.segments {
            Segments::Inline(segment, _) => {
                let segment = std::mem::take(segment);
                self.length = 0;
                self.backing = Backing::EMPTY;
                drop(segment);
            }
            Segments::Many(segments, _) => {
                while let Some(segment) = segments.pop_front() {
                    self.length -= segment.len();
                    if self.length == 0 {
                        self.backing = Backing::EMPTY;
                    }
                    drop(segment);
                }
            }
        }
    }

    /// Removes the first `amount` bytes. Fails with
    /// [`BufQueueError::TrimUnderflow`] when the queue holds fewer.
    #[inline]
    pub fn trim_start(&mut self, amount: usize) -> Result<(), BufQueueError> {
        if amount > self.length {
            return Err(BufQueueError::TrimUnderflow {
                requested: amount,
                available: self.length,
            });
        }
        let trimmed = self.trim_start_at_most(amount);
        debug_assert_eq!(trimmed, amount);
        Ok(())
    }

    /// Returns the queued bytes as one `Bytes`, copying them unless the queue
    /// holds one segment. Fails with [`BufQueueError::CoalesceLimitExceeded`]
    /// when it holds more than `maximum` bytes.
    pub fn coalesce(&self, maximum: usize) -> Result<Bytes, BufQueueError> {
        if self.length > maximum {
            return Err(BufQueueError::CoalesceLimitExceeded {
                limit: maximum,
                length: self.length,
            });
        }
        if self.segment_count() == 1 {
            if let Some(segment) = self.front() {
                return Ok(segment.clone());
            }
        }

        let mut bytes = Vec::with_capacity(self.length);
        for segment in self.segments() {
            bytes.extend_from_slice(segment.as_ref());
        }
        Ok(Bytes::from(bytes.into_boxed_slice()))
    }

    /// Replaces multiple segments with one contiguous buffer.
    pub fn coalesce_in_place(&mut self) -> Result<(), BufQueueError> {
        if self.segment_count() <= 1 {
            return Ok(());
        }
        let bytes = self.coalesce(self.length)?;
        match &mut self.segments {
            Segments::Inline(segment, _) => *segment = bytes,
            Segments::Many(segments, _) => {
                segments.clear();
                segments.push_back(bytes);
            }
        }
        self.backing = Backing::known(self.length);
        Ok(())
    }

    /// Consumes the queue and returns its segments in queue order.
    pub fn into_bytes_segments(self) -> VecDeque<Bytes> {
        match self.segments {
            Segments::Inline(segment, _) => (!segment.is_empty())
                .then_some(segment)
                .into_iter()
                .collect(),
            Segments::Many(segments, _) => segments.into_inner(),
        }
    }

    /// Moves each segment in queue order without copying payloads or allocating
    /// a segment container. Dropping the iterator releases unconsumed segments.
    pub fn into_segment_iter(self) -> impl ExactSizeIterator<Item = Bytes> {
        match self.segments {
            Segments::Inline(segment, _) => {
                IntoSegments::Inline((!segment.is_empty()).then_some(segment).into_iter())
            }
            Segments::Many(segments, _) => IntoSegments::Many(segments.into_inner().into_iter()),
        }
    }

    fn checked_new_length(&self, incoming: usize) -> Result<usize, BufQueueError> {
        let new_length =
            self.length
                .checked_add(incoming)
                .ok_or(BufQueueError::LengthOverflow {
                    current: self.length,
                    incoming,
                })?;
        if new_length > self.limit {
            return Err(BufQueueError::LimitExceeded {
                limit: self.limit,
                current: self.length,
                incoming,
            });
        }
        Ok(new_length)
    }

    fn push_checked(&mut self, bytes: Bytes, new_length: usize, backing: Backing) {
        if bytes.is_empty() {
            return;
        }
        self.segments.push_back(bytes);
        self.length = new_length;
        self.backing = self.backing.append(backing);
    }
}

#[cfg(test)]
#[path = "../tests/segmented_buffer.rs"]
mod segmented_buffer_tests;

#[cfg(test)]
mod tests {
    use std::alloc::GlobalAlloc;
    use std::alloc::Layout;
    use std::alloc::System;
    use std::cell::Cell;
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::hint::black_box;
    use std::mem::ManuallyDrop;
    use std::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use bytes::Buf;
    use bytes::Bytes;

    use super::BufQueue;
    use super::Segments;
    use super::steps;

    static STATIC_BYTES: [u8; 20_000] = [0x5a; 20_000];

    /// A plain `take` without the refill hint, for comparison.
    fn reference_take(queue: &mut BufQueue) -> BufQueue {
        let limit = queue.limit;
        std::mem::replace(queue, BufQueue::new(limit))
    }

    /// A segment-by-segment split, for comparison with the bulk split.
    fn reference_split_at_most(queue: &mut BufQueue, amount: usize) -> BufQueue {
        if amount == 0 || queue.is_empty() {
            return BufQueue::new(queue.limit);
        }
        if amount >= queue.length {
            return reference_take(queue);
        }

        let split_length = amount;
        let mut result = BufQueue::new(queue.limit);
        result.backing = queue.backing.shared();
        let mut remaining = amount;
        while remaining != 0 {
            let mut segment = queue
                .segments
                .pop_front()
                .expect("cached nonzero length requires a front segment");
            if segment.len() <= remaining {
                remaining -= segment.len();
                result.segments.push_back(segment);
            } else {
                let prefix = segment.split_to(remaining);
                result.segments.push_back(prefix);
                match &mut queue.segments {
                    Segments::Inline(front, _) => *front = segment,
                    Segments::Many(segments, _) => segments.push_front(segment),
                }
                remaining = 0;
            }
        }

        queue.length -= split_length;
        result.length = split_length;
        result
    }

    /// An append that does not move an inline destination into the source
    /// container, for comparison.
    fn reference_append(
        queue: &mut BufQueue,
        other: &mut BufQueue,
    ) -> Result<(), super::BufQueueError> {
        let new_length = queue.checked_new_length(other.length)?;
        queue.backing = queue.backing.append(other.backing);
        if !other.is_empty() {
            let unallocated = match &queue.segments {
                Segments::Inline(segment, _) => segment.is_empty(),
                Segments::Many(segments, _) => segments.capacity() == 0,
            };
            if unallocated {
                std::mem::swap(&mut queue.segments, &mut other.segments);
            } else {
                match (&mut queue.segments, &mut other.segments) {
                    (destination, Segments::Inline(segment, _)) => {
                        destination.push_back(std::mem::take(segment));
                    }
                    (Segments::Inline(segment, _), Segments::Many(source, _)) => {
                        let mut segments = VecDeque::with_capacity(source.len() + 1);
                        segments.push_back(std::mem::take(segment));
                        segments.append(source);
                        queue.segments =
                            Segments::Many(super::Container(ManuallyDrop::new(segments)), 0);
                    }
                    (Segments::Many(destination, _), Segments::Many(source, _)) => {
                        destination.append(source);
                    }
                }
            }
        }
        queue.length = new_length;
        other.length = 0;
        other.backing = super::Backing::EMPTY;
        Ok(())
    }

    #[derive(Debug, Eq, PartialEq)]
    struct Observed {
        segments: Vec<(usize, usize)>,
        length: usize,
        limit: usize,
        backing_capacity: Option<usize>,
        segment_count: usize,
        front: Option<(usize, usize)>,
        iovecs: Vec<(usize, usize)>,
    }

    fn observe(queue: &BufQueue) -> Observed {
        let view = |bytes: &Bytes| (bytes.as_ptr() as usize, bytes.len());
        Observed {
            segments: queue.segments().map(view).collect(),
            length: queue.chain_length(),
            limit: queue.limit(),
            backing_capacity: queue.backing_capacity_upper_bound(),
            segment_count: queue.segment_count(),
            front: queue.front().map(view),
            iovecs: queue
                .iovecs()
                .map(|slice| (slice.as_ptr() as usize, slice.len()))
                .collect(),
        }
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, bound: usize) -> usize {
            (self.next() % bound as u64) as usize
        }

        fn range(&mut self, low: usize, high: usize) -> usize {
            low + self.below(high - low + 1)
        }
    }

    struct Owner(Vec<u8>);

    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }

    fn push_random_segment(rng: &mut Rng, queue: &mut BufQueue, max_length: usize) {
        let length = rng.range(1, max_length);
        let result = match rng.below(4) {
            0 => queue.push_static(&STATIC_BYTES[..length]),
            1 => {
                let mut bytes = Vec::with_capacity(length + rng.below(64));
                bytes.resize(length, 0xa5);
                queue.push_vec(bytes)
            }
            2 => queue.push_bytes(Bytes::from_owner(Owner(vec![0x3c; length]))),
            _ => queue.push_copy(&STATIC_BYTES[..length]),
        };
        result.expect("random segment must fit the test limit");
    }

    fn random_queue(rng: &mut Rng, max_segments: usize, max_length: usize) -> BufQueue {
        let mut queue = BufQueue::new(usize::MAX / 2);
        (0..rng.range(1, max_segments))
            .for_each(|_| push_random_segment(rng, &mut queue, max_length));
        queue
    }

    /// Amounts at, and one byte either side of, every segment boundary, plus
    /// zero, the full length and past it.
    fn split_amounts(queue: &BufQueue) -> Vec<usize> {
        let mut amounts = vec![0, 1, queue.chain_length(), queue.chain_length() + 1];
        let mut offset = 0;
        for segment in queue.segments() {
            offset += segment.len();
            amounts.extend([offset.saturating_sub(1), offset, offset + 1]);
        }
        amounts
    }

    fn assert_split_matches_reference(queue: &BufQueue, amount: usize) -> (BufQueue, BufQueue) {
        let mut actual = queue.clone_shared();
        let mut expected = queue.clone_shared();
        let actual_prefix = actual.split_at_most(amount);
        let expected_prefix = reference_split_at_most(&mut expected, amount);
        assert_eq!(
            observe(&actual_prefix),
            observe(&expected_prefix),
            "prefix of split at {amount}"
        );
        assert_eq!(
            observe(&actual),
            observe(&expected),
            "remainder of split at {amount}"
        );
        (actual, actual_prefix)
    }

    #[test]
    fn bulk_split_matches_reference_at_every_boundary() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for _ in 0..300 {
            let queue = random_queue(&mut rng, 40, 20_000);
            for amount in split_amounts(&queue) {
                assert_split_matches_reference(&queue, amount);
            }
        }
    }

    #[test]
    fn split_and_append_sequences_match_reference() {
        let mut rng = Rng(0x2545_f491_4f6c_dd1d);
        for _ in 0..200 {
            let mut actual = random_queue(&mut rng, 40, 2_000);
            let mut expected = actual.clone_shared();
            for step in 0..60 {
                match rng.below(6) {
                    0 => {
                        let amount = rng.below(actual.chain_length() + 2);
                        let mut actual_prefix = actual.split_at_most(amount);
                        let mut expected_prefix = reference_split_at_most(&mut expected, amount);
                        assert_eq!(
                            observe(&actual_prefix),
                            observe(&expected_prefix),
                            "step {step}"
                        );
                        // Refill the split-off prefix so that later operations
                        // exercise both representations again.
                        let mut extra = random_queue(&mut rng, 4, 200);
                        let mut extra_twin = extra.clone_shared();
                        actual_prefix.append(&mut extra).unwrap();
                        reference_append(&mut expected_prefix, &mut extra_twin).unwrap();
                        assert_eq!(
                            observe(&actual_prefix),
                            observe(&expected_prefix),
                            "step {step}"
                        );
                        assert_eq!(observe(&extra), observe(&extra_twin), "step {step}");
                        if rng.below(2) == 0 {
                            actual = actual_prefix;
                            expected = expected_prefix;
                        }
                    }
                    1 => {
                        let max_segments = if rng.below(2) == 0 { 1 } else { 12 };
                        let mut source = random_queue(&mut rng, max_segments, 2_000);
                        let mut source_twin = source.clone_shared();
                        if rng.below(2) == 0 {
                            // Append into the other queue, so an inline or
                            // single-segment destination meets a long source.
                            source.append(&mut actual).unwrap();
                            reference_append(&mut source_twin, &mut expected).unwrap();
                            assert_eq!(observe(&actual), observe(&expected), "step {step}");
                            actual = source;
                            expected = source_twin;
                        } else {
                            actual.append(&mut source).unwrap();
                            reference_append(&mut expected, &mut source_twin).unwrap();
                            assert_eq!(observe(&source), observe(&source_twin), "step {step}");
                        }
                    }
                    2 => {
                        let amount = rng.below(actual.chain_length() + 2);
                        assert_eq!(
                            actual.trim_start_at_most(amount),
                            expected.trim_start_at_most(amount)
                        );
                    }
                    3 => {
                        let taken = actual.take();
                        let expected_taken = expected.take();
                        assert_eq!(observe(&taken), observe(&expected_taken), "step {step}");
                        if rng.below(2) == 0 {
                            actual = taken;
                            expected = expected_taken;
                        }
                    }
                    4 => {
                        let mut rejected = BufQueue::new(usize::MAX / 2);
                        push_random_segment(&mut rng, &mut rejected, 20);
                        let mut rejected_twin = rejected.clone_shared();
                        let mut small = BufQueue::new(actual.chain_length());
                        let mut small_twin = BufQueue::new(expected.chain_length());
                        assert_eq!(
                            small
                                .append(&mut actual)
                                .and_then(|()| small.append(&mut rejected)),
                            reference_append(&mut small_twin, &mut expected).and_then(|()| {
                                reference_append(&mut small_twin, &mut rejected_twin)
                            }),
                        );
                        assert_eq!(observe(&small), observe(&small_twin), "step {step}");
                        assert_eq!(observe(&rejected), observe(&rejected_twin), "step {step}");
                        actual.append(&mut small).unwrap();
                        reference_append(&mut expected, &mut small_twin).unwrap();
                    }
                    _ => {
                        let length = rng.range(1, 500);
                        if rng.below(2) == 0 {
                            actual.push_static(&STATIC_BYTES[..length]).unwrap();
                            expected.push_static(&STATIC_BYTES[..length]).unwrap();
                        } else {
                            let pushed = Bytes::from(vec![0x7e; length]);
                            actual.push_bytes(pushed.clone()).unwrap();
                            expected.push_bytes(pushed).unwrap();
                        }
                    }
                }
                assert_eq!(observe(&actual), observe(&expected), "step {step}");
            }
        }
    }

    /// A `from_bytes` built from `new` and `push_bytes`, for comparison.
    fn reference_from_bytes(bytes: Bytes, limit: usize) -> Result<BufQueue, super::BufQueueError> {
        let mut queue = BufQueue::new(limit);
        queue.push_bytes(bytes)?;
        Ok(queue)
    }

    /// A segment owner that records when it is released.
    struct ReleaseFlag {
        bytes: &'static [u8],
        released: Arc<AtomicBool>,
    }

    impl AsRef<[u8]> for ReleaseFlag {
        fn as_ref(&self) -> &[u8] {
            self.bytes
        }
    }

    impl Drop for ReleaseFlag {
        fn drop(&mut self) {
            self.released.store(true, Ordering::SeqCst);
        }
    }

    /// A segment that holds a [`ReleaseFlag`] owner, with its flag.
    fn flagged_segment(bytes: &'static [u8]) -> (Bytes, Arc<AtomicBool>) {
        let released = Arc::new(AtomicBool::new(false));
        let owner = ReleaseFlag {
            bytes,
            released: released.clone(),
        };
        (Bytes::from_owner(owner), released)
    }

    #[test]
    fn from_bytes_stores_its_segment_without_a_segment_push() {
        // The HTTP/1.1 codec's ingress body: a view of a read, limited to its
        // own length.
        let read = Bytes::from(vec![0x42; 134]);
        let body = read.slice(4..132);
        let (queue, pushes) = steps::counted(&steps::SEGMENT_PUSHES, || {
            BufQueue::from_bytes(body.clone(), 128)
        });
        let queue = queue.expect("an exactly sized queue accepts its segment");
        assert_eq!(pushes, 0, "from_bytes stores its one segment in place");
        assert_eq!(
            queue
                .segments()
                .map(|segment| segment.as_ptr())
                .collect::<Vec<_>>(),
            [body.as_ptr()],
            "the queue shares the view's backing"
        );
    }

    #[test]
    fn from_bytes_matches_a_push_onto_a_new_queue() {
        let shared = Bytes::from(vec![0x42; 64]);
        let cases = [
            (shared.slice(8..40), 32),
            (shared.slice(8..40), 1 << 20),
            (shared.slice(8..40), 31),
            (shared.slice(8..40), 0),
            (Bytes::from_static(&STATIC_BYTES[..5]), 5),
            (Bytes::from(vec![1, 2, 3]), 3),
            (Bytes::from(Vec::with_capacity(16)), 0),
            (Bytes::from_owner(Owner(vec![9; 7])), 7),
            (Bytes::new(), 0),
            (Bytes::new(), 8),
            (shared.slice(8..8), 8),
        ];
        for (index, (bytes, limit)) in cases.into_iter().enumerate() {
            let actual = BufQueue::from_bytes(bytes.clone(), limit);
            let expected = reference_from_bytes(bytes, limit);
            match (actual, expected) {
                (Ok(actual), Ok(expected)) => {
                    assert_eq!(observe(&actual), observe(&expected), "case {index}");
                    assert_eq!(many_capacity(&actual), many_capacity(&expected));
                    assert_eq!(queue_hint(&actual), queue_hint(&expected), "case {index}");
                }
                (actual, expected) => assert_eq!(
                    actual.map(|queue| observe(&queue)).unwrap_err(),
                    expected.map(|queue| observe(&queue)).unwrap_err(),
                    "case {index}"
                ),
            }
        }
    }

    #[test]
    fn from_bytes_releases_an_empty_or_rejected_segment_at_once() {
        let (empty, released) = flagged_segment(b"");
        assert!(
            !released.load(Ordering::SeqCst),
            "the empty view holds its owner"
        );
        let queue = BufQueue::from_bytes(empty, 8).expect("an empty segment fits");
        assert!(
            released.load(Ordering::SeqCst),
            "the empty view is released"
        );
        assert_eq!(observe(&queue), observe(&BufQueue::new(8)));

        let (rejected, released) = flagged_segment(b"flagged");
        let error = BufQueue::from_bytes(rejected, 6).expect_err("7 bytes exceed 6");
        assert_eq!(
            error,
            super::BufQueueError::LimitExceeded {
                limit: 6,
                current: 0,
                incoming: 7,
            }
        );
        assert!(
            released.load(Ordering::SeqCst),
            "the rejected segment is released"
        );
    }

    /// A trim that always runs the general loop, for comparison with whole-queue
    /// trims.
    fn reference_trim_start_at_most(queue: &mut BufQueue, amount: usize) -> usize {
        let trim_length = amount.min(queue.length);
        let mut remaining = trim_length;
        while remaining != 0 {
            let mut segment = queue
                .segments
                .pop_front()
                .expect("cached nonzero length requires a front segment");
            let consumed = remaining.min(segment.len());
            remaining -= consumed;
            queue.length -= consumed;
            if queue.is_empty() {
                queue.backing = super::Backing::EMPTY;
            }
            if consumed < segment.len() {
                segment.advance(consumed);
                match &mut queue.segments {
                    Segments::Inline(front, _) => *front = segment,
                    Segments::Many(segments, _) => segments.push_front(segment),
                }
            }
        }
        trim_length
    }

    /// Builds a queue of static segments of `lengths` whose container, when
    /// it has one, starts at slot `rotation`, and which carries a refill hint
    /// when `hinted`. Equal arguments build equal twins, each with its own
    /// container.
    fn rotated_queue(lengths: &[usize], rotation: usize, hinted: bool) -> BufQueue {
        let mut queue = BufQueue::new(1 << 20);
        if hinted {
            refill(&mut queue, 9);
            drop(queue.take());
        }
        refill(&mut queue, rotation);
        let mut offset = 64;
        for length in lengths {
            queue
                .push_static(&STATIC_BYTES[offset..][..*length])
                .unwrap();
            offset += length;
        }
        queue.trim_start_at_most(rotation * 4);
        queue
    }

    /// Builds twin queues to trim, each with its own container.
    type TwinBuilder = Box<dyn Fn() -> (BufQueue, BufQueue)>;

    /// Twin builders: static queues of one to six segments with each container
    /// rotation, with and without a refill hint, and shared clones of random
    /// queues that mix every segment kind.
    fn trim_twins(rng: &mut Rng) -> Vec<TwinBuilder> {
        let mut twins: Vec<TwinBuilder> = Vec::new();
        for count in 1..=6 {
            let lengths: Vec<usize> = (0..count).map(|_| rng.range(1, 40)).collect();
            for rotation in 0..4 {
                for hinted in [false, true] {
                    let lengths = lengths.clone();
                    twins.push(Box::new(move || {
                        (
                            rotated_queue(&lengths, rotation, hinted),
                            rotated_queue(&lengths, rotation, hinted),
                        )
                    }));
                }
            }
        }
        for _ in 0..8 {
            let queue = random_queue(rng, 8, 300);
            twins.push(Box::new(move || {
                (queue.clone_shared(), queue.clone_shared())
            }));
        }
        twins
    }

    #[test]
    fn whole_trims_skip_the_general_trim_loop() {
        for count in [1, 3, 5] {
            let mut queue = four_byte_segments(count);
            let length = queue.chain_length();
            let (result, trims) =
                steps::counted(&steps::SEGMENT_TRIMS, || queue.trim_start(length));
            assert_eq!(result, Ok(()));
            assert_eq!(trims, 0, "trim_start of all {count} segments");
            assert!(queue.is_empty());

            let mut queue = four_byte_segments(count);
            let (trimmed, trims) = steps::counted(&steps::SEGMENT_TRIMS, || {
                queue.trim_start_at_most(length + 1)
            });
            assert_eq!(trimmed, length);
            assert_eq!(trims, 0, "trim_start_at_most past all {count} segments");
        }
        let mut queue = four_byte_segments(3);
        let (trimmed, trims) =
            steps::counted(&steps::SEGMENT_TRIMS, || queue.trim_start_at_most(6));
        assert_eq!(
            (trimmed, trims),
            (6, 2),
            "a partial trim still measures each segment it reaches"
        );
    }

    #[test]
    fn trims_match_the_reference_trim() {
        let mut rng = Rng(0x6a09_e667_f3bc_c908);
        for _ in 0..10 {
            for twins in trim_twins(&mut rng) {
                let (queue, _) = twins();
                for amount in split_amounts(&queue) {
                    let (mut actual, mut expected) = twins();
                    assert_eq!(
                        actual.trim_start_at_most(amount),
                        reference_trim_start_at_most(&mut expected, amount),
                        "trim of {amount}"
                    );
                    assert_trimmed_alike(&mut actual, &mut expected, amount);
                }
                for amount in [0, 1, queue.chain_length(), queue.chain_length() + 1] {
                    let (mut actual, mut expected) = twins();
                    let expected_result = if amount > expected.chain_length() {
                        Err(super::BufQueueError::TrimUnderflow {
                            requested: amount,
                            available: expected.chain_length(),
                        })
                    } else {
                        reference_trim_start_at_most(&mut expected, amount);
                        Ok(())
                    };
                    assert_eq!(actual.trim_start(amount), expected_result);
                    assert_trimmed_alike(&mut actual, &mut expected, amount);
                }
            }
        }
    }

    /// Asserts that two trimmed queues look alike, and still do after the
    /// same refill, split and take.
    fn assert_trimmed_alike(actual: &mut BufQueue, expected: &mut BufQueue, amount: usize) {
        assert_eq!(observe(actual), observe(expected), "trim of {amount}");
        assert_eq!(
            many_capacity(actual),
            many_capacity(expected),
            "trim of {amount}"
        );
        assert_eq!(queue_hint(actual), queue_hint(expected), "trim of {amount}");
        for length in [3, 5, 7] {
            actual.push_static(&STATIC_BYTES[..length]).unwrap();
            expected.push_static(&STATIC_BYTES[..length]).unwrap();
        }
        assert_eq!(observe(actual), observe(expected), "refill after {amount}");
        assert_eq!(
            many_capacity(actual),
            many_capacity(expected),
            "refill after {amount}"
        );
        let split = actual.chain_length() / 2;
        assert_eq!(
            observe(&actual.split_at_most(split)),
            observe(&expected.split_at_most(split)),
            "split after {amount}"
        );
        assert_eq!(
            observe(&actual.take()),
            observe(&expected.take()),
            "take after {amount}"
        );
        assert_eq!(
            queue_hint(actual),
            queue_hint(expected),
            "take after {amount}"
        );
    }

    #[test]
    fn whole_trims_release_every_segment_in_order() {
        for count in [1, 2, 5] {
            let (segments, flags): (Vec<_>, Vec<_>) =
                (0..count).map(|_| flagged_segment(b"flagged")).unzip();
            let mut queue = BufQueue::new(1 << 10);
            segments
                .into_iter()
                .for_each(|segment| queue.push_bytes(segment).unwrap());
            queue.trim_start(queue.chain_length()).unwrap();
            assert!(
                flags.iter().all(|flag| flag.load(Ordering::SeqCst)),
                "every one of {count} segments is released by the trim"
            );
            assert_eq!(observe(&queue), observe(&BufQueue::new(1 << 10)));
        }
    }

    /// A segment owner whose drop panics.
    struct PanickingOwner;

    impl AsRef<[u8]> for PanickingOwner {
        fn as_ref(&self) -> &[u8] {
            b"panics"
        }
    }

    impl Drop for PanickingOwner {
        fn drop(&mut self) {
            panic!("the segment owner's drop panics");
        }
    }

    /// A queue of a static segment, then `owners` segments whose owners are
    /// flagged, with the owner at `panicking` panicking instead, and the flags.
    fn queue_with_a_panicking_owner(
        owners: usize,
        panicking: usize,
    ) -> (BufQueue, Vec<Arc<AtomicBool>>) {
        let mut queue = BufQueue::new(1 << 10);
        queue.push_static(&STATIC_BYTES[..4]).unwrap();
        let flags = (0..owners)
            .map(|index| {
                let (segment, released) = if index == panicking {
                    (
                        Bytes::from_owner(PanickingOwner),
                        Arc::new(AtomicBool::new(false)),
                    )
                } else {
                    flagged_segment(b"flagged")
                };
                queue.push_bytes(segment).unwrap();
                released
            })
            .collect();
        (queue, flags)
    }

    #[test]
    fn a_whole_trim_whose_segment_drop_panics_stops_as_the_reference_trim_does() {
        for (owners, panicking) in [(1, 0), (3, 0), (3, 1), (3, 2)] {
            let (mut actual, actual_flags) = queue_with_a_panicking_owner(owners, panicking);
            let (mut expected, expected_flags) = queue_with_a_panicking_owner(owners, panicking);
            let length = actual.chain_length();
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| actual.trim_start(length)))
                .expect_err("a segment owner's drop panics");
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                reference_trim_start_at_most(&mut expected, length)
            }))
            .expect_err("a segment owner's drop panics");
            let case = format!("owner {panicking} of {owners} panics");
            let view = |queue: &BufQueue| {
                let mut observed = observe(queue);
                observed
                    .segments
                    .iter_mut()
                    .for_each(|(pointer, _)| *pointer = 0);
                observed
                    .front
                    .iter_mut()
                    .for_each(|(pointer, _)| *pointer = 0);
                observed
                    .iovecs
                    .iter_mut()
                    .for_each(|(pointer, _)| *pointer = 0);
                observed
            };
            assert_eq!(view(&actual), view(&expected), "{case}");
            let released = |flags: &[Arc<AtomicBool>]| -> Vec<bool> {
                flags
                    .iter()
                    .map(|flag| flag.load(Ordering::SeqCst))
                    .collect()
            };
            assert_eq!(released(&actual_flags), released(&expected_flags), "{case}");
            assert_eq!(
                actual.segment_count(),
                owners - panicking - 1,
                "{case}: the segments after the panicking one stay queued"
            );
        }
    }

    /// A queue holding only a segment whose owner panics, pushed onto a new
    /// queue or built in place by `from_bytes`.
    fn lone_panicking_queue(built_in_place: bool) -> BufQueue {
        let segment = Bytes::from_owner(PanickingOwner);
        if built_in_place {
            return BufQueue::from_bytes(segment, 1 << 10).unwrap();
        }
        let mut queue = BufQueue::new(1 << 10);
        queue.push_bytes(segment).unwrap();
        queue
    }

    #[test]
    fn a_whole_trim_of_a_lone_panicking_segment_resets_the_queue_before_the_panic_escapes() {
        for built_in_place in [false, true] {
            let case = if built_in_place {
                "built by from_bytes"
            } else {
                "pushed onto a new queue"
            };
            let mut actual = lone_panicking_queue(built_in_place);
            let mut expected = lone_panicking_queue(built_in_place);
            assert!(
                matches!(actual.segments, Segments::Inline(..)),
                "{case}: the lone segment is held inline"
            );
            assert_eq!(actual.chain_length(), 6, "{case}");
            catch_unwind(AssertUnwindSafe(|| actual.trim_start(6)))
                .expect_err("the segment owner's drop panics");
            catch_unwind(AssertUnwindSafe(|| {
                reference_trim_start_at_most(&mut expected, 6)
            }))
            .expect_err("the segment owner's drop panics");
            assert_eq!(actual.chain_length(), 0, "{case}: the length is reset");
            assert_eq!(
                actual.backing_capacity_upper_bound(),
                Some(0),
                "{case}: the backing bound is reset"
            );
            assert_eq!(actual.segment_count(), 0, "{case}");
            assert_eq!(observe(&actual), observe(&expected), "{case}");
        }
    }

    /// The refill hint that a queue's segments carry.
    fn queue_hint(queue: &BufQueue) -> u16 {
        match &queue.segments {
            Segments::Inline(_, hint) | Segments::Many(_, hint) => *hint,
        }
    }

    fn many_capacity(queue: &BufQueue) -> Option<usize> {
        match &queue.segments {
            Segments::Inline(..) => None,
            Segments::Many(segments, _) => Some(segments.capacity()),
        }
    }

    fn four_byte_segments(count: usize) -> BufQueue {
        let mut queue = BufQueue::new(64);
        (0..count).for_each(|index| queue.push_static(&STATIC_BYTES[index * 4..][..4]).unwrap());
        queue
    }

    fn five_segment_queue() -> BufQueue {
        four_byte_segments(5)
    }

    #[test]
    fn multi_segment_split_allocates_exactly_once() {
        // Results of up to four segments get VecDeque's smallest capacity;
        // longer results get exactly their segment count.
        for (count, amount, capacity) in
            [(5, 9, 4), (5, 12, 4), (5, 13, 4), (10, 21, 6), (10, 28, 7)]
        {
            let (remainder, prefix) =
                assert_split_matches_reference(&four_byte_segments(count), amount);
            assert_eq!(
                many_capacity(&prefix),
                Some(capacity),
                "split {count} at {amount}"
            );
            assert!(remainder.segment_count() >= 2, "split {count} at {amount}");
        }
    }

    #[test]
    fn split_leaving_one_segment_moves_the_source_container() {
        for amount in [16, 17, 19] {
            let mut queue = five_segment_queue();
            assert_split_matches_reference(&queue, amount);
            let capacity = many_capacity(&queue);
            let prefix = queue.split_at_most(amount);
            assert_eq!(many_capacity(&prefix), capacity, "split at {amount}");
            assert_eq!(many_capacity(&queue), None, "split at {amount}");
            assert_eq!(queue.segment_count(), 1, "split at {amount}");
        }
    }

    #[test]
    fn single_segment_split_does_not_allocate() {
        for amount in [1, 3, 4] {
            let (remainder, prefix) = assert_split_matches_reference(&five_segment_queue(), amount);
            assert_eq!(many_capacity(&prefix), None, "split at {amount}");
            assert!(remainder.segment_count() >= 4, "split at {amount}");
        }
    }

    #[test]
    fn inline_destination_append_reuses_the_source_container() {
        let mut destination = BufQueue::from_vec(b"head".to_vec(), 64).unwrap();
        let bound = destination.backing_capacity_upper_bound().unwrap();
        let mut source = five_segment_queue();
        let capacity = many_capacity(&source);
        let mut pointers: Vec<_> = destination
            .segments()
            .map(|segment| segment.as_ptr())
            .collect();
        pointers.extend(source.segments().map(|segment| segment.as_ptr()));

        destination.append(&mut source).unwrap();

        assert_eq!(many_capacity(&destination), capacity);
        assert_eq!(
            destination
                .segments()
                .map(|segment| segment.as_ptr())
                .collect::<Vec<_>>(),
            pointers,
        );
        assert_eq!(destination.chain_length(), 24);
        assert_eq!(destination.backing_capacity_upper_bound(), Some(bound));
        assert!(source.is_empty());
        assert_eq!(source.segment_count(), 0);
        assert_eq!(source.backing_capacity_upper_bound(), Some(0));
        assert_eq!(source.limit(), 64);
    }

    #[test]
    fn inline_destination_append_to_a_full_source_allocates_once() {
        let mut destination = BufQueue::from_vec(b"head".to_vec(), 64).unwrap();
        let mut source = four_byte_segments(4);
        assert_eq!(many_capacity(&source), Some(4));
        let mut pointers: Vec<_> = destination
            .segments()
            .map(|segment| segment.as_ptr())
            .collect();
        pointers.extend(source.segments().map(|segment| segment.as_ptr()));

        destination.append(&mut source).unwrap();

        assert_eq!(
            many_capacity(&destination),
            Some(5),
            "one exactly sized container, no regrowth"
        );
        assert_eq!(
            destination
                .segments()
                .map(|segment| segment.as_ptr())
                .collect::<Vec<_>>(),
            pointers,
        );
        assert_eq!(destination.chain_length(), 20);
        assert!(source.is_empty());
        assert_eq!(source.backing_capacity_upper_bound(), Some(0));
    }

    /// Moves a prefix with `append_prefix_from` and with `split_at_most` plus
    /// `append`, and checks both queues end in the same observable state. On
    /// error the moving side must leave its source untouched.
    fn assert_prefix_move_matches_split_and_append(
        destination: &mut BufQueue,
        source: &mut BufQueue,
        amount: usize,
    ) -> Result<usize, super::BufQueueError> {
        let original_destination = observe(destination);
        let original_source = observe(source);
        let mut expected = destination.clone_shared();
        let mut expected_source = source.clone_shared();
        let moved = destination.append_prefix_from(source, amount);
        let mut chunk = expected_source.split_at_most(amount);
        let expected_moved = chunk.chain_length();
        let expected_result = expected.append(&mut chunk).map(|()| expected_moved);
        assert_eq!(moved, expected_result, "move of {amount}");
        if moved.is_ok() {
            assert_eq!(observe(destination), observe(&expected), "move of {amount}");
            assert_eq!(
                observe(source),
                observe(&expected_source),
                "move of {amount}"
            );
        } else {
            assert_eq!(
                observe(destination),
                original_destination,
                "move of {amount}"
            );
            assert_eq!(observe(source), original_source, "move of {amount}");
        }
        moved
    }

    #[test]
    fn prefix_move_matches_split_and_append_at_every_boundary() {
        let mut rng = Rng(0x6a09_e667_f3bc_c909);
        for _ in 0..200 {
            let source = random_queue(&mut rng, 40, 20_000);
            for amount in split_amounts(&source) {
                for destination_segments in [0, 1, 3] {
                    let mut destination = if rng.below(2) == 0 {
                        BufQueue::new(usize::MAX / 2)
                    } else {
                        BufQueue::with_segment_capacity(usize::MAX / 2, 64)
                    };
                    (0..destination_segments)
                        .for_each(|_| push_random_segment(&mut rng, &mut destination, 100));
                    let mut source = source.clone_shared();
                    assert_prefix_move_matches_split_and_append(
                        &mut destination,
                        &mut source,
                        amount,
                    )
                    .unwrap();
                }
            }
        }
    }

    #[test]
    fn prefix_moves_that_exceed_capacity_move_nothing() {
        let mut rng = Rng(0xbb67_ae85_84ca_a73b);
        for _ in 0..200 {
            let source = random_queue(&mut rng, 12, 2_000);
            for amount in split_amounts(&source) {
                let moved = amount.min(source.chain_length());
                if moved == 0 {
                    continue;
                }
                let mut destination = BufQueue::new(moved + 3);
                destination.push_static(&STATIC_BYTES[..4]).unwrap();
                let mut source = source.clone_shared();
                let error = assert_prefix_move_matches_split_and_append(
                    &mut destination,
                    &mut source,
                    amount,
                )
                .unwrap_err();
                assert_eq!(
                    error,
                    super::BufQueueError::LimitExceeded {
                        limit: moved + 3,
                        current: 4,
                        incoming: moved,
                    }
                );
            }
        }
    }

    #[test]
    fn frame_sized_prefix_moves_match_split_and_append_until_exhausted() {
        let mut rng = Rng(0x3c6e_f372_fe94_f82b);
        for _ in 0..100 {
            let mut source = random_queue(&mut rng, 40, 20_000);
            let mut expected_source = source.clone_shared();
            let frame = rng.range(1, 20_000);
            let mut destination = BufQueue::with_segment_capacity(usize::MAX / 2, 8);
            let mut expected = BufQueue::new(usize::MAX / 2);
            while !source.is_empty() {
                let header = Bytes::from(vec![0x11; 9]);
                destination.push_bytes(header.clone()).unwrap();
                expected.push_bytes(header).unwrap();
                let moved = destination.append_prefix_from(&mut source, frame).unwrap();
                let mut chunk = expected_source.split_at_most(frame);
                assert_eq!(moved, chunk.chain_length());
                expected.append(&mut chunk).unwrap();
                assert_eq!(observe(&destination), observe(&expected));
                assert_eq!(observe(&source), observe(&expected_source));
            }
        }
    }

    #[test]
    fn presized_queue_is_observably_empty_and_does_not_regrow() {
        for segments in [0, 1] {
            let queue = BufQueue::with_segment_capacity(64, segments);
            assert_eq!(many_capacity(&queue), None);
            assert_eq!(observe(&queue), observe(&BufQueue::new(64)));
        }
        // One header plus eight 4-byte segments moved 6 bytes at a time: five
        // moves split a boundary and the last takes the remaining suffix.
        let mut queue = BufQueue::with_segment_capacity(64, 12);
        assert_eq!(many_capacity(&queue), Some(12));
        assert_eq!(observe(&queue), observe(&BufQueue::new(64)));
        assert!(!queue.try_append_copy_to_tail(b"x").unwrap());
        let mut source = four_byte_segments(8);
        queue.push_static(b"head").unwrap();
        while !source.is_empty() {
            queue.append_prefix_from(&mut source, 6).unwrap();
        }
        assert_eq!(queue.segment_count(), 12);
        assert_eq!(
            many_capacity(&queue),
            Some(12),
            "moves fill without regrowth"
        );
        assert_eq!(queue.chain_length(), 36);
    }

    fn inline_hint(queue: &BufQueue) -> Option<u16> {
        match &queue.segments {
            Segments::Inline(_, hint) => Some(*hint),
            Segments::Many(..) => None,
        }
    }

    fn many_hint(queue: &BufQueue) -> Option<u16> {
        match &queue.segments {
            Segments::Inline(..) => None,
            Segments::Many(_, hint) => Some(*hint),
        }
    }

    /// Pushes `count` 4-byte segments one at a time and returns the container
    /// capacity after each push.
    fn refill(queue: &mut BufQueue, count: usize) -> Vec<Option<usize>> {
        (0..count)
            .map(|index| {
                queue.push_static(&STATIC_BYTES[index * 4..][..4]).unwrap();
                many_capacity(queue)
            })
            .collect()
    }

    #[test]
    fn refill_cycles_match_reference() {
        // Long-lived queues drain by take or split and refill one segment at a
        // time, as transport ingress does. Only container capacity may differ.
        let mut rng = Rng(0x510e_527f_ade6_82d1);
        for _ in 0..100 {
            let mut actual = BufQueue::new(usize::MAX / 2);
            let mut expected = BufQueue::new(usize::MAX / 2);
            for step in 0..30 {
                let fill = if rng.below(4) == 0 {
                    rng.range(1, 3)
                } else {
                    rng.range(1, 90)
                };
                for _ in 0..fill {
                    let length = rng.range(1, 300);
                    if rng.below(2) == 0 {
                        actual.push_static(&STATIC_BYTES[..length]).unwrap();
                        expected.push_static(&STATIC_BYTES[..length]).unwrap();
                    } else {
                        let segment = Bytes::from(vec![0x42; length]);
                        actual.push_bytes(segment.clone()).unwrap();
                        expected.push_bytes(segment).unwrap();
                    }
                }
                let (mut drained, mut expected_drained) = if rng.below(3) == 0 {
                    (actual.take(), reference_take(&mut expected))
                } else {
                    let amount = rng.below(actual.chain_length() + 2);
                    (
                        actual.split_at_most(amount),
                        reference_split_at_most(&mut expected, amount),
                    )
                };
                assert_eq!(observe(&drained), observe(&expected_drained), "step {step}");
                assert_eq!(observe(&actual), observe(&expected), "step {step}");
                // The reader appends what it drained into its own queue.
                let mut sink = BufQueue::new(usize::MAX / 2);
                let mut expected_sink = BufQueue::new(usize::MAX / 2);
                if rng.below(2) == 0 {
                    sink.push_static(&STATIC_BYTES[..7]).unwrap();
                    expected_sink.push_static(&STATIC_BYTES[..7]).unwrap();
                }
                sink.append(&mut drained).unwrap();
                reference_append(&mut expected_sink, &mut expected_drained).unwrap();
                assert_eq!(observe(&sink), observe(&expected_sink), "step {step}");
                assert_eq!(observe(&drained), observe(&expected_drained), "step {step}");
                for queue in [&actual, &drained, &sink] {
                    assert!(
                        inline_hint(queue).is_none_or(|hint| hint <= 64),
                        "step {step}"
                    );
                }
            }
        }
    }

    /// Empties `queue` with `take` and returns the departed container's
    /// capacity.
    fn take_container(queue: &mut BufQueue) -> usize {
        many_capacity(&queue.take()).expect("a multi-segment queue has a container")
    }

    /// The capacities `refill` reports for `count` pushes into an empty queue
    /// with refill hint `hint`: the smallest container up to four segments,
    /// then one growth to the hint, then doubling.
    fn hinted_refill_capacities(hint: usize, count: usize) -> Vec<Option<usize>> {
        let mut capacity = 0;
        (1..=count)
            .map(|segments| {
                if segments < 2 {
                    return None;
                }
                capacity = match capacity {
                    0 => super::MIN_SEGMENT_CAPACITY,
                    full if segments > full => hint.max(2 * full),
                    room => room,
                };
                Some(capacity)
            })
            .collect()
    }

    #[test]
    fn taken_queue_refills_small_first_then_grows_once_to_its_last_container() {
        let mut queue = four_byte_segments(10);
        let departed = take_container(&mut queue);
        assert!(departed >= 10);
        assert_eq!(inline_hint(&queue), Some(departed as u16));
        assert_eq!(observe(&queue), observe(&BufQueue::new(64)));
        let capacities = refill(&mut queue, 10);
        assert_eq!(capacities, hinted_refill_capacities(departed, 10));
        assert_eq!(capacities[4], Some(departed), "one growth to the hint");
        assert_eq!(observe(&queue), observe(&four_byte_segments(10)));
        // A refill that fits the smallest container allocates only that and
        // leaves it behind as the hint.
        drop(queue.take());
        assert_eq!(refill(&mut queue, 3), [None, Some(4), Some(4)]);
        assert_eq!(take_container(&mut queue), 4);
        assert_eq!(inline_hint(&queue), Some(4));
        // Taking a single inline segment leaves no container behind, so the
        // hint of the last container stays.
        refill(&mut queue, 1);
        drop(queue.take());
        assert_eq!(inline_hint(&queue), Some(4));
    }

    #[test]
    fn small_refills_after_a_burst_allocate_as_unhinted_queues_do() {
        // After one 100-segment burst the hint is 64, but every later refill
        // of at most four segments allocates the same 4-segment container as
        // a queue that never had a hint.
        let mut hinted = BufQueue::new(1024);
        refill(&mut hinted, 100);
        drop(hinted.take());
        assert_eq!(inline_hint(&hinted), Some(64));
        for fill in 1..=4 {
            let mut plain = BufQueue::new(1024);
            assert_eq!(
                refill(&mut hinted, fill),
                refill(&mut plain, fill),
                "fill {fill}"
            );
            drop(hinted.take());
        }
        assert_eq!(inline_hint(&hinted), Some(4));
    }

    #[test]
    fn split_leaving_one_segment_refills_for_the_moved_container() {
        for amount in [36, 38] {
            let mut queue = four_byte_segments(10);
            let prefix = queue.split_at_most(amount);
            let moved = many_capacity(&prefix).expect("the prefix takes the container");
            assert_eq!(queue.segment_count(), 1, "split at {amount}");
            assert_eq!(inline_hint(&queue), Some(moved as u16), "split at {amount}");
            let capacities = refill(&mut queue, 9);
            assert_eq!(
                capacities,
                hinted_refill_capacities(moved, 10)[1..],
                "split at {amount}"
            );
        }
    }

    #[test]
    fn refill_hint_is_capped_at_sixty_four_segments() {
        let mut queue = BufQueue::new(1024);
        refill(&mut queue, 100);
        drop(queue.take());
        assert_eq!(inline_hint(&queue), Some(64));
        let capacities = refill(&mut queue, 65);
        assert_eq!(capacities, hinted_refill_capacities(64, 65));
        assert_eq!(capacities[63], Some(64));
        assert_eq!(capacities[64], Some(128));
    }

    #[test]
    fn new_split_and_taken_inline_queues_start_at_the_smallest_container() {
        let mut fresh = BufQueue::new(64);
        assert_eq!(inline_hint(&fresh), Some(0));
        assert_eq!(refill(&mut fresh, 2)[1], Some(4));
        let mut hinted = four_byte_segments(10);
        let departed = take_container(&mut hinted) as u16;
        refill(&mut hinted, 1);
        let mut prefix = hinted.split_at_most(2);
        assert_eq!(inline_hint(&prefix), Some(0));
        assert_eq!(inline_hint(&hinted), Some(departed));
        assert_eq!(refill(&mut prefix, 1)[0], Some(4));
        let mut taken = hinted.take();
        assert_eq!(inline_hint(&taken), Some(0));
        assert_eq!(inline_hint(&hinted), Some(departed));
        assert_eq!(refill(&mut taken, 1)[0], Some(4));
        let mut many = four_byte_segments(5);
        let mut single = many.split_at_most(4);
        assert_eq!(inline_hint(&single), Some(0));
        assert_eq!(refill(&mut single, 1)[0], Some(4));
    }

    #[test]
    fn append_keeps_each_queue_s_own_hint() {
        let mut destination = four_byte_segments(10);
        let departed = take_container(&mut destination);
        let mut single = BufQueue::from_vec(b"head".to_vec(), 64).unwrap();
        destination.append(&mut single).unwrap();
        assert_eq!(inline_hint(&destination), Some(departed as u16));
        assert_eq!(inline_hint(&single), Some(0));
        assert_eq!(
            refill(&mut destination, 9),
            hinted_refill_capacities(departed, 10)[1..]
        );
        // A source whose container moves keeps that container's capacity.
        let mut source = four_byte_segments(12);
        let capacity = many_capacity(&source).unwrap();
        let mut empty = BufQueue::new(64);
        empty.append(&mut source).unwrap();
        assert_eq!(inline_hint(&source), Some(capacity as u16));
        assert_eq!(empty.segment_count(), 12);
        let mut head = BufQueue::from_vec(b"head".to_vec(), 64).unwrap();
        let mut spare = five_segment_queue();
        let capacity = many_capacity(&spare).unwrap();
        head.append(&mut spare).unwrap();
        assert_eq!(inline_hint(&spare), Some(capacity as u16));
        assert_eq!(head.segment_count(), 6);
    }

    /// A queue holding two 4-byte segments in a 4-segment container whose
    /// refill hint is 64, from one earlier 100-segment burst.
    fn burst_hinted_pair() -> BufQueue {
        let mut queue = BufQueue::new(1024);
        refill(&mut queue, 100);
        drop(queue.take());
        refill(&mut queue, 2);
        assert_eq!(many_capacity(&queue), Some(4));
        assert_eq!(many_hint(&queue), Some(64));
        queue
    }

    #[test]
    fn appends_that_grow_a_hinted_container_grow_it_once_to_the_hint() {
        let mut destination = burst_hinted_pair();
        destination.append(&mut four_byte_segments(5)).unwrap();
        assert_eq!(many_capacity(&destination), Some(64));
        assert_eq!(destination.segment_count(), 7);
        // Appends that fit, or a hint the doubling already covers, grow as
        // without a hint.
        let mut fits = burst_hinted_pair();
        fits.append(&mut four_byte_segments(2)).unwrap();
        assert_eq!(many_capacity(&fits), Some(4));
        let mut plain = four_byte_segments(2);
        plain.append(&mut four_byte_segments(5)).unwrap();
        assert_eq!(many_capacity(&plain), Some(8));
        // An inline queue that moves into the source container keeps its own
        // hint for that container's growth.
        let mut head = BufQueue::new(1024);
        refill(&mut head, 100);
        drop(head.take());
        refill(&mut head, 1);
        let mut spare = five_segment_queue();
        assert_eq!(many_capacity(&spare), Some(8));
        head.append(&mut spare).unwrap();
        assert_eq!(many_capacity(&head), Some(8));
        assert_eq!(many_hint(&head), Some(64));
        assert_eq!(inline_hint(&spare), Some(8));
        refill(&mut head, 3);
        assert_eq!(many_capacity(&head), Some(64));
        // A taken container leaves its capacity as this queue's hint and
        // carries no hint of its own.
        let mut queue = burst_hinted_pair();
        let taken = queue.take();
        assert_eq!(many_hint(&taken), Some(0));
        assert_eq!(inline_hint(&queue), Some(4));
    }

    #[test]
    fn the_refill_hint_does_not_grow_the_queue() {
        use std::mem::size_of;
        assert_eq!(
            size_of::<Segments>(),
            size_of::<VecDeque<Bytes>>() + size_of::<usize>()
        );
        assert_eq!(
            size_of::<BufQueue>(),
            size_of::<Segments>() + 4 * size_of::<usize>()
        );
    }

    /// A random queue whose container, when it has one, may have spare room.
    fn random_append_side(rng: &mut Rng) -> BufQueue {
        match rng.below(6) {
            0 => BufQueue::new(usize::MAX / 2),
            1 => {
                let mut queue = BufQueue::new(usize::MAX / 2);
                push_random_segment(rng, &mut queue, 300);
                queue
            }
            2 => {
                let segments = rng.range(1, 12);
                let mut queue =
                    BufQueue::with_segment_capacity(usize::MAX / 2, segments + rng.below(8));
                (0..segments).for_each(|_| push_random_segment(rng, &mut queue, 300));
                queue
            }
            _ => random_queue(rng, 40, 300),
        }
    }

    #[test]
    fn append_with_growth_hint_matches_append() {
        let mut rng = Rng(0x3c6e_f372_fe94_f82b);
        for case in 0..2_000 {
            let destination = random_append_side(&mut rng);
            let source = random_append_side(&mut rng);
            let hint = match rng.below(3) {
                0 => 0,
                1 => rng.range(1, 64) as u16,
                _ => rng.range(65, 300) as u16,
            };
            let (mut actual, mut actual_source) =
                (destination.clone_shared(), source.clone_shared());
            let (mut expected, mut expected_source) =
                (destination.clone_shared(), source.clone_shared());
            actual
                .append_with_growth_hint(&mut actual_source, hint)
                .unwrap();
            reference_append(&mut expected, &mut expected_source).unwrap();
            assert_eq!(observe(&actual), observe(&expected), "case {case}");
            assert_eq!(
                observe(&actual_source),
                observe(&expected_source),
                "case {case}"
            );
        }
    }

    #[test]
    fn append_with_growth_hint_changes_nothing_when_the_limit_is_exceeded() {
        let mut destination = BufQueue::from_vec(vec![1; 8], 10).unwrap();
        let mut source = four_byte_segments(3);
        let (before, source_before) = (observe(&destination), observe(&source));
        let error = destination
            .append_with_growth_hint(&mut source, 32)
            .unwrap_err();
        assert!(matches!(
            error,
            super::BufQueueError::LimitExceeded { limit: 10, .. }
        ));
        assert_eq!(observe(&destination), before);
        assert_eq!(observe(&source), source_before);
        assert_eq!(many_capacity(&destination), None, "no container was grown");
    }

    #[test]
    fn growth_hint_sizes_a_growing_container_once() {
        // A 4-segment container that keeps receiving two-segment sources
        // grows once to the hint and then takes 32 segments without growing;
        // without a hint it doubles 4 -> 8 -> 16 -> 32.
        let filled = |count| {
            let mut queue = BufQueue::new(1024);
            refill(&mut queue, count);
            queue
        };
        let pair = || four_byte_segments(2);
        let mut hinted = filled(4);
        let mut plain = filled(4);
        assert_eq!(many_capacity(&hinted), Some(4));
        let (mut hinted_capacities, mut plain_capacities) = (Vec::new(), Vec::new());
        while hinted.segment_count() < 32 {
            hinted.append_with_growth_hint(&mut pair(), 32).unwrap();
            plain.append(&mut pair()).unwrap();
            hinted_capacities.push(many_capacity(&hinted).unwrap());
            plain_capacities.push(many_capacity(&plain).unwrap());
        }
        assert!(hinted_capacities.iter().all(|capacity| *capacity == 32));
        assert_eq!(
            plain_capacities,
            [8, 8, 16, 16, 16, 16, 32, 32, 32, 32, 32, 32, 32, 32]
        );
        assert_eq!(observe(&hinted).length, observe(&plain).length);
        // Past the hint, growth doubles as usual.
        hinted.append_with_growth_hint(&mut pair(), 32).unwrap();
        assert_eq!(many_capacity(&hinted), Some(64));
    }

    #[test]
    fn growth_hint_allocates_only_where_append_would() {
        // An unallocated destination adopts the source container.
        let mut empty = BufQueue::new(1024);
        let mut source = four_byte_segments(5);
        let capacity = many_capacity(&source);
        empty.append_with_growth_hint(&mut source, 64).unwrap();
        assert_eq!(many_capacity(&empty), capacity);
        // An inline segment moves into a source container with room.
        let mut single = BufQueue::from_vec(b"head".to_vec(), 1024).unwrap();
        let mut roomy = four_byte_segments(5);
        let capacity = many_capacity(&roomy);
        assert!(capacity > Some(5));
        single.append_with_growth_hint(&mut roomy, 64).unwrap();
        assert_eq!(many_capacity(&single), capacity);
        // A container with room keeps its capacity.
        let mut destination = four_byte_segments(5);
        let capacity = many_capacity(&destination);
        destination
            .append_with_growth_hint(&mut four_byte_segments(2), 64)
            .unwrap();
        assert_eq!(many_capacity(&destination), capacity);
        // An inline destination that must allocate gets the hinted size, for
        // an inline source and for a full source container alike.
        let mut single = BufQueue::from_vec(b"head".to_vec(), 1024).unwrap();
        single
            .append_with_growth_hint(&mut BufQueue::from_vec(b"tail".to_vec(), 4).unwrap(), 16)
            .unwrap();
        assert_eq!(many_capacity(&single), Some(16));
        let mut single = BufQueue::from_vec(b"head".to_vec(), 1024).unwrap();
        let mut full = four_byte_segments(4);
        assert_eq!(many_capacity(&full), Some(4));
        single.append_with_growth_hint(&mut full, 16).unwrap();
        assert_eq!(many_capacity(&single), Some(16));
        assert_eq!(single.segment_count(), 5);
    }

    #[test]
    fn segment_growth_hint_is_the_capped_container_capacity() {
        assert_eq!(BufQueue::new(8).segment_growth_hint(), 0);
        assert_eq!(
            BufQueue::from_vec(b"one".to_vec(), 8)
                .unwrap()
                .segment_growth_hint(),
            0
        );
        let ten = BufQueue::with_segment_capacity(1024, 10);
        assert_eq!(ten.segment_growth_hint(), 10);
        let mut many = BufQueue::new(1024);
        refill(&mut many, 100);
        assert!(many_capacity(&many).unwrap() > 64);
        assert_eq!(many.segment_growth_hint(), 64);
    }

    #[test]
    fn reserved_segments_are_pushed_with_at_most_one_allocation() {
        let observable = std_allocations_observable();
        // (segments queued, container capacity, allocations): an empty queue,
        // one inline segment, a full container, and a container with room.
        for (queued, capacity, expected) in [(0, 0, 1), (1, 0, 1), (4, 0, 1), (2, 16, 0)] {
            let mut queue = BufQueue::with_segment_capacity(64, capacity);
            (0..queued).for_each(|_| queue.push_static(b"head").unwrap());
            let ((), allocations) = count_allocations(|| {
                queue.reserve_segments(9);
                (0..9).for_each(|_| queue.push_static(b"push").unwrap());
            });
            assert_eq!(queue.segment_count(), queued + 9);
            assert_eq!(queue.chain_length(), 4 * (queued + 9));
            if observable {
                assert_eq!(
                    allocations, expected,
                    "{queued} queued, capacity {capacity}"
                );
            } else {
                eprintln!("allocation count needs a statically linked std; counted {allocations}");
            }
        }
    }

    #[test]
    fn truncate_keeps_what_a_split_of_the_same_length_takes() {
        let mut rng = Rng(0x7a3c_91d2_4b5e_0f68);
        for _ in 0..200 {
            let queue = random_queue(&mut rng, 6, 40);
            for length in split_amounts(&queue) {
                let mut truncated = queue.clone_shared();
                truncated.truncate(length);
                let mut expected = queue.clone_shared();
                let expected = expected.split_at_most(length);
                let (actual, expected) = (observe(&truncated), observe(&expected));
                assert_eq!(actual.segments, expected.segments, "length {length}");
                assert_eq!(actual.length, expected.length, "length {length}");
                assert_eq!(actual.limit, queue.limit(), "length {length}");
                assert_eq!(actual.iovecs, expected.iovecs, "length {length}");
                if length == 0 {
                    assert_eq!(actual.backing_capacity, Some(0));
                } else {
                    assert_eq!(actual.backing_capacity, observe(&queue).backing_capacity);
                }
            }
        }
    }

    #[test]
    fn truncate_restores_a_queue_that_writes_extended() {
        for queued in [0, 1, 3] {
            // Static segments, then a unique tail with spare capacity.
            let mut queue = four_byte_segments(queued.max(1) - 1);
            if queued != 0 {
                let mut tail = Vec::with_capacity(64);
                tail.extend_from_slice(b"tail");
                queue.push_vec(tail).unwrap();
            }
            queue.set_limit(1024).unwrap();
            let before = observe(&queue);
            let before_bytes = queue.segments().flatten().copied().collect::<Vec<_>>();

            assert_eq!(
                queue.try_append_copy_to_tail(b"copied").unwrap(),
                queued != 0
            );
            queue.push_static(b"payload").unwrap();
            queue.push_vec(vec![7; 10]).unwrap();
            queue.truncate(before.length);

            let after = observe(&queue);
            assert_eq!(after.segments, before.segments, "{queued} queued");
            assert_eq!(after.length, before.length, "{queued} queued");
            assert_eq!(after.segment_count, before.segment_count, "{queued} queued");
            assert_eq!(
                queue.segments().flatten().copied().collect::<Vec<_>>(),
                before_bytes,
                "{queued} queued"
            );
            queue.truncate(before.length + 1);
            assert_eq!(observe(&queue).segments, before.segments, "{queued} queued");
        }
    }

    /// Counts heap allocations made on a thread while its counter is enabled,
    /// and checks whether one watched allocation is freed. It serves every test
    /// in this crate and only counts inside [`count_allocations`] and
    /// [`frees_allocation`].
    struct CountingAllocator;

    std::thread_local! {
        static COUNTING: Cell<bool> = const { Cell::new(false) };
        static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
        static WATCHED: Cell<usize> = const { Cell::new(0) };
        static WATCHED_FREED: Cell<bool> = const { Cell::new(false) };
    }

    fn record_allocation() {
        if COUNTING.with(Cell::get) {
            ALLOCATIONS.with(|count| count.set(count.get() + 1));
        }
    }

    fn record_free(pointer: *mut u8) {
        if COUNTING.with(Cell::get) && WATCHED.with(Cell::get) == pointer as usize {
            WATCHED_FREED.with(|freed| freed.set(true));
        }
    }

    // SAFETY: every method passes its arguments unchanged to the same `System`
    // method, so `System` upholds the `GlobalAlloc` contract. Counting touches
    // only const-initialized thread-local cells, which neither allocate nor
    // register destructors.
    unsafe impl GlobalAlloc for CountingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            record_allocation();
            // SAFETY: this call's caller upheld `alloc`'s layout precondition.
            unsafe { System.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            record_allocation();
            // SAFETY: this call's caller upheld `alloc_zeroed`'s layout
            // precondition.
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            record_allocation();
            // SAFETY: `pointer` came from this allocator, which is `System`,
            // with `layout`, and this call's caller upheld `realloc`'s size
            // precondition.
            unsafe { System.realloc(pointer, layout, new_size) }
        }

        unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
            record_free(pointer);
            // SAFETY: `pointer` came from this allocator, which is `System`,
            // with `layout`.
            unsafe { System.dealloc(pointer, layout) }
        }
    }

    #[global_allocator]
    static ALLOCATOR: CountingAllocator = CountingAllocator;

    /// Runs `run` and returns its value and the allocations it made on this
    /// thread, reallocations included.
    fn count_allocations<T>(run: impl FnOnce() -> T) -> (T, usize) {
        ALLOCATIONS.with(|count| count.set(0));
        COUNTING.with(|counting| counting.set(true));
        let value = run();
        COUNTING.with(|counting| counting.set(false));
        (value, ALLOCATIONS.with(Cell::get))
    }

    /// Runs `run` and returns whether it freed the allocation at `address` on
    /// this thread.
    fn frees_allocation(address: usize, run: impl FnOnce()) -> bool {
        WATCHED.with(|watched| watched.set(address));
        WATCHED_FREED.with(|freed| freed.set(false));
        COUNTING.with(|counting| counting.set(true));
        run();
        COUNTING.with(|counting| counting.set(false));
        WATCHED_FREED.with(Cell::get)
    }

    /// Whether this build's std allocates through [`ALLOCATOR`]. With a
    /// dynamically linked std, std's own allocations, including `Vec` growth,
    /// bypass it.
    fn std_allocations_observable() -> bool {
        count_allocations(|| drop(black_box(Vec::<u8>::with_capacity(4_096)))).1 == 1
    }

    /// The address of the queue's segment container, which the queue fills.
    fn container_address(queue: &BufQueue) -> Option<usize> {
        match &queue.segments {
            Segments::Inline(..) => None,
            Segments::Many(segments, _) => {
                assert_eq!(segments.len(), segments.capacity(), "a full container");
                let (front, back) = segments.as_slices();
                [front, back]
                    .into_iter()
                    .filter(|slots| !slots.is_empty())
                    .map(|slots| slots.as_ptr() as usize)
                    .min()
            }
        }
    }

    /// An allocation the size of a smallest segment container, which a freed
    /// container's memory would serve.
    fn container_sized_allocation() -> Vec<Bytes> {
        black_box(Vec::with_capacity(super::MIN_SEGMENT_CAPACITY))
    }

    fn chunk_body() -> BufQueue {
        BufQueue::from_bytes(Bytes::from_static(&STATIC_BYTES[..128]), 1 << 20).unwrap()
    }

    /// Frames a chunked body event as `Http1xCodec::generate` does: the
    /// chunk-size line, the body, then CRLF, in a fresh queue.
    fn frame_chunk(prefix: Bytes, mut body: BufQueue) -> BufQueue {
        let mut framed = BufQueue::new(prefix.len() + body.chain_length() + 2);
        framed.push_bytes(prefix).unwrap();
        framed.append(&mut body).unwrap();
        framed.push_static(b"\r\n").unwrap();
        framed
    }

    /// Appends a framed chunked body event to `egress` and takes the egress
    /// queue for a write, as the owned HTTP/1.1 session does.
    fn write_chunk_event(egress: &mut BufQueue, prefix: Bytes, body: BufQueue) -> BufQueue {
        let mut framed = frame_chunk(prefix, body);
        egress.append(&mut framed).unwrap();
        egress.split_at_most(usize::MAX)
    }

    #[test]
    fn chunked_body_events_reuse_their_segment_container() {
        let mut egress = BufQueue::new(1 << 20);
        let mut written =
            write_chunk_event(&mut egress, Bytes::from_static(b"80\r\n"), chunk_body());
        assert_eq!(many_capacity(&written), Some(4));
        written.trim_start(written.chain_length()).unwrap();
        drop(written);
        // The chunk-size lines and bodies are the codec's and the producer's
        // allocations, made before counting.
        let events: Vec<_> = (0..8)
            .map(|_| (Bytes::from(b"80\r\n".to_vec()), chunk_body()))
            .collect();
        let ((), allocations) = count_allocations(|| {
            events.into_iter().for_each(|(prefix, body)| {
                // The transport writes the taken queue, trims it, and drops it.
                let mut data = write_chunk_event(&mut egress, prefix, body);
                data.trim_start(data.chain_length()).unwrap();
            });
        });
        if std_allocations_observable() {
            assert_eq!(allocations, 0, "8 chunked body events after the first");
        } else {
            eprintln!("allocation count needs a statically linked std; counted {allocations}");
        }
    }

    #[test]
    fn a_spill_reuses_the_container_a_drained_queue_dropped() {
        let mut first = four_byte_segments(4);
        assert_eq!(many_capacity(&first), Some(4));
        let address = container_address(&first);
        first.trim_start(first.chain_length()).unwrap();
        drop(first);
        let decoy = container_sized_allocation();
        let second = four_byte_segments(4);
        assert_eq!(container_address(&second), address);
        assert_eq!(many_capacity(&second), Some(4));
        assert_eq!(observe(&second), observe(&four_byte_segments(4)));
        drop(decoy);
    }

    #[test]
    fn a_dropped_queue_releases_its_segments_before_its_container_is_reused() {
        let owned = Bytes::from(vec![7_u8; 16]);
        let mut first = four_byte_segments(3);
        first.push_bytes(owned.clone()).unwrap();
        assert_eq!(many_capacity(&first), Some(4));
        let address = container_address(&first);
        assert!(!owned.is_unique(), "the queue shares the segment");
        drop(first);
        assert!(
            owned.is_unique(),
            "dropping the queue releases its segments"
        );
        let decoy = container_sized_allocation();
        let second = four_byte_segments(4);
        assert_eq!(container_address(&second), address);
        assert_eq!(observe(&second), observe(&four_byte_segments(4)));
        drop(decoy);
    }

    #[test]
    fn at_most_eight_dropped_containers_are_kept_per_thread() {
        drop((0..20).map(|_| four_byte_segments(2)).collect::<Vec<_>>());
        let mut spilled = Vec::with_capacity(20);
        let ((), allocations) =
            count_allocations(|| spilled.extend((0..20).map(|_| four_byte_segments(2))));
        assert!(spilled.iter().all(|queue| many_capacity(queue) == Some(4)));
        if std_allocations_observable() {
            assert_eq!(allocations, 12, "8 of 20 spills reuse a kept container");
        } else {
            eprintln!("allocation count needs a statically linked std; counted {allocations}");
        }
    }

    #[test]
    fn compact_appends_behind_a_payload_allocate_per_segment() {
        let mut output = BufQueue::with_segment_capacity(1 << 20, 4);
        output.push_bytes(Bytes::from(vec![b'p'; 4096])).unwrap();
        let frame = BufQueue::from_bytes(Bytes::from_static(&STATIC_BYTES[..40]), 40).unwrap();
        let ((), allocations) = count_allocations(|| {
            (0..100).for_each(|_| output.append_compact(b"", &frame).unwrap());
        });
        assert_eq!(output.segment_count(), 3);
        assert_eq!(output.chain_length(), 4096 + 100 * 40);
        if std_allocations_observable() {
            // Each of the two compact segments takes exact copies of 40, 80 and 120 bytes, then
            // 512, 1024 and 2048 bytes with room, each of those with its shared header.
            assert_eq!(
                allocations, 18,
                "100 copies behind a payload of unknown backing"
            );
        } else {
            eprintln!("allocation count needs a statically linked std; counted {allocations}");
        }
    }

    #[test]
    fn spills_get_the_smallest_container_after_larger_ones_drop() {
        let eight = five_segment_queue();
        assert_eq!(many_capacity(&eight), Some(8));
        drop(eight);
        drop(BufQueue::with_segment_capacity(64, 16));
        let queue = four_byte_segments(2);
        assert_eq!(many_capacity(&queue), Some(4));
        let presized = BufQueue::with_segment_capacity(64, 6);
        assert_eq!(many_capacity(&presized), Some(6));
    }

    /// A segment owner whose drop panics.
    struct PanicsOnDrop;

    impl AsRef<[u8]> for PanicsOnDrop {
        fn as_ref(&self) -> &[u8] {
            b"owned"
        }
    }

    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            panic!("the segment owner's drop panics");
        }
    }

    #[test]
    fn a_container_whose_segment_drop_panics_is_still_freed() {
        let mut queue = four_byte_segments(3);
        queue.push_bytes(Bytes::from_owner(PanicsOnDrop)).unwrap();
        assert_eq!(many_capacity(&queue), Some(4));
        let address = container_address(&queue).unwrap();
        let freed = frees_allocation(address, || {
            catch_unwind(AssertUnwindSafe(|| drop(queue))).expect_err("the segment drop panics");
        });
        if std_allocations_observable() {
            assert!(freed, "the container is freed while the panic unwinds");
        } else {
            eprintln!("the free needs a statically linked std; observed {freed}");
        }
    }

    std::thread_local! {
        static HELD_UNTIL_EXIT: RefCell<Option<BufQueue>> = const { RefCell::new(None) };
    }

    #[test]
    fn queues_dropped_while_their_thread_exits_free_their_containers() {
        std::thread::spawn(|| {
            // This local registers its destructor first, so it runs after the
            // destructors of locals that the queues below touch.
            HELD_UNTIL_EXIT.with(|held| *held.borrow_mut() = Some(four_byte_segments(2)));
            drop(four_byte_segments(2));
        })
        .join()
        .expect("the thread exits cleanly");
    }

    /// Leaves `count` used containers of the smallest capacity behind on this
    /// thread. Each held segments that wrapped around its end, and every other
    /// one still holds them when dropped.
    fn drop_used_small_containers(count: usize) {
        let used: Vec<_> = (0..count)
            .map(|index| {
                let mut queue = four_byte_segments(4);
                queue.trim_start(8).unwrap();
                queue.push_static(&STATIC_BYTES[400..404]).unwrap();
                queue.push_static(&STATIC_BYTES[404..408]).unwrap();
                assert_eq!(many_capacity(&queue), Some(4));
                if index % 2 == 0 {
                    queue.trim_start(queue.chain_length()).unwrap();
                }
                queue
            })
            .collect();
        drop(used);
    }

    type Step = (Observed, Option<usize>, Option<u16>, Option<u16>, u16);

    /// Every way a queue gets a container of the smallest capacity, followed by
    /// growth, splits, takes and refills, observed after each step.
    /// `before_step` runs before each step.
    fn small_container_steps(before_step: &mut dyn FnMut()) -> Vec<Step> {
        let mut steps = Vec::new();
        let mut step = |run: &mut dyn FnMut() -> Vec<BufQueue>| {
            before_step();
            let queues = run();
            steps.extend(queues.iter().map(|queue| {
                (
                    observe(queue),
                    many_capacity(queue),
                    inline_hint(queue),
                    many_hint(queue),
                    queue.segment_growth_hint(),
                )
            }));
        };
        // Pushes spill at the second segment, then grow.
        (2..=6).for_each(|count| step(&mut || vec![four_byte_segments(count)]));
        // Presized for four segments, then grown.
        step(&mut || {
            let presized = BufQueue::with_segment_capacity(1024, 4);
            let mut refilled = BufQueue::with_segment_capacity(1024, 4);
            refill(&mut refilled, 5);
            vec![presized, refilled]
        });
        // Splits whose prefix holds two to four segments, whole or partial.
        [8, 9, 13, 16].into_iter().for_each(|amount| {
            step(&mut || {
                let mut queue = four_byte_segments(10);
                let prefix = queue.split_at_most(amount);
                vec![prefix, queue]
            });
        });
        // An inline destination appending a full three-segment container.
        step(&mut || {
            let mut full = BufQueue::with_segment_capacity(1024, 3);
            refill(&mut full, 3);
            let mut single =
                BufQueue::from_bytes(Bytes::from_static(&STATIC_BYTES[200..204]), 1024).unwrap();
            single.append(&mut full).unwrap();
            vec![single, full]
        });
        // A hinted append of one inline segment to another.
        step(&mut || {
            let mut single =
                BufQueue::from_bytes(Bytes::from_static(&STATIC_BYTES[300..304]), 1024).unwrap();
            let mut other =
                BufQueue::from_bytes(Bytes::from_static(&STATIC_BYTES[304..308]), 4).unwrap();
            single.append_with_growth_hint(&mut other, 4).unwrap();
            vec![single, other]
        });
        // A take, then refills that use the departed capacity as their hint.
        step(&mut || {
            let mut queue = four_byte_segments(3);
            let taken = queue.take();
            refill(&mut queue, 6);
            vec![taken, queue]
        });
        // Chunked body events through an egress queue holding a response head.
        let mut egress = BufQueue::new(1 << 20);
        egress
            .push_static(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
            .unwrap();
        (0..3).for_each(|_| {
            step(&mut || {
                let mut data =
                    write_chunk_event(&mut egress, Bytes::from_static(b"80\r\n"), chunk_body());
                let observed = data.clone_shared();
                data.trim_start(data.chain_length()).unwrap();
                vec![observed, data, egress.clone_shared()]
            });
        });
        steps
    }

    #[test]
    fn kept_containers_behave_as_fresh_ones() {
        // Holding eight spilled queues before each step empties this thread's
        // kept containers, so the step's containers are freshly allocated.
        let fresh = std::thread::spawn(|| {
            let mut held = Vec::new();
            small_container_steps(&mut || held.extend((0..8).map(|_| four_byte_segments(2))))
        })
        .join()
        .unwrap();
        // Dropping eight used containers before each step makes the step reuse
        // them.
        let reused = small_container_steps(&mut || drop_used_small_containers(8));
        assert_eq!(reused.len(), fresh.len());
        reused
            .iter()
            .zip(&fresh)
            .enumerate()
            .for_each(|(index, (reused, fresh))| assert_eq!(reused, fresh, "observation {index}"));
    }
}
