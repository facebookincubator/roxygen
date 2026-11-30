/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::collections::btree_map::Entry as MapEntry;

use roxygen_core::ids::StreamId;
use roxygen_core::priority::HttpPriority;

const URGENCY_LEVELS: usize = 8;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct OrderedStream {
    order_id: u32,
    stream: StreamId,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PriorityEntry {
    priority: HttpPriority,
    // Stays set while the entry is paused, although it then sits in neither queue.
    enqueued: bool,
}

#[derive(Default)]
struct UrgencyLevel {
    ordered: BTreeSet<OrderedStream>,
    incremental: VecDeque<StreamId>,
}

#[derive(Default)]
pub(crate) struct PriorityQueue {
    /// Allocated when the urgency first receives a queued stream, and kept afterwards.
    levels: [Option<Box<UrgencyLevel>>; URGENCY_LEVELS],
    nonempty_urgencies: u8,
    /// The only queued stream, held outside the urgency queues while they are empty.
    solo: Option<(StreamId, HttpPriority)>,
}

/// RFC 9218 scheduler used by an HTTP/2 session.
///
/// Non-incremental work is ordered before incremental work at the same
/// urgency. Incremental work is round-robin and rotates only after bytes were
/// consumed for the selected stream.
#[derive(Default)]
pub struct Http2PriorityScheduler {
    entries: BTreeMap<StreamId, PriorityEntry>,
    queues: PriorityQueue,
}

impl Http2PriorityScheduler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, stream: StreamId, priority: HttpPriority) -> bool {
        let MapEntry::Vacant(entry) = self.entries.entry(stream) else {
            return false;
        };
        entry.insert(PriorityEntry {
            priority,
            enqueued: false,
        });
        true
    }

    pub fn update(&mut self, stream: StreamId, priority: HttpPriority) -> bool {
        let Some(entry) = self.entries.get_mut(&stream) else {
            return false;
        };
        self.queues.update(stream, entry, priority);
        true
    }

    pub fn enqueue(&mut self, stream: StreamId) -> bool {
        let Some(entry) = self.entries.get_mut(&stream) else {
            return false;
        };
        self.queues.enqueue(stream, entry)
    }

    pub fn pause(&mut self, stream: StreamId, paused: bool) -> bool {
        let Some(mut priority) = self.priority(stream) else {
            return false;
        };
        priority.paused = paused;
        self.update(stream, priority)
    }

    pub fn next(&self) -> Option<StreamId> {
        self.queues.head()
    }

    pub fn next_matching(&self, eligible: impl FnMut(StreamId) -> bool) -> Option<StreamId> {
        self.queues.next_matching(eligible)
    }

    pub fn consume(&mut self, stream: StreamId, bytes: usize) -> bool {
        let Some(entry) = self.entries.get(&stream) else {
            return false;
        };
        self.queues.consume(stream, entry, bytes)
    }

    pub fn dequeue(&mut self, stream: StreamId) -> bool {
        let Some(entry) = self.entries.get_mut(&stream) else {
            return false;
        };
        self.queues.dequeue(stream, entry)
    }

    pub fn remove(&mut self, stream: StreamId) -> bool {
        let Some(mut entry) = self.entries.remove(&stream) else {
            return false;
        };
        self.queues.dequeue(stream, &mut entry);
        true
    }

    pub fn priority(&self, stream: StreamId) -> Option<HttpPriority> {
        self.entries.get(&stream).map(|entry| entry.priority)
    }

    pub fn contains(&self, stream: StreamId) -> bool {
        self.entries.contains_key(&stream)
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The streams held in the urgency queues.
    #[cfg(test)]
    pub(crate) fn urgency_queue_entries_for_test(&self) -> usize {
        self.queues
            .levels
            .iter()
            .flatten()
            .map(|level| level.ordered.len() + level.incremental.len())
            .sum()
    }

    /// The urgency levels that hold an allocation.
    #[cfg(test)]
    pub(crate) fn allocated_urgency_levels_for_test(&self) -> usize {
        self.queues.levels.iter().flatten().count()
    }
}

impl PriorityQueue {
    pub(crate) fn update(
        &mut self,
        stream: StreamId,
        entry: &mut PriorityEntry,
        priority: HttpPriority,
    ) {
        let previous = *entry;
        if previous.enqueued {
            self.remove(stream, previous.priority);
        }
        entry.priority = priority;
        if previous.enqueued && !priority.paused {
            self.insert(stream, priority, false);
            entry.enqueued = true;
        }
    }

    pub(crate) fn enqueue(&mut self, stream: StreamId, entry: &mut PriorityEntry) -> bool {
        self.enqueue_at(stream, entry, false)
    }

    /// `enqueue`, but ahead of the incremental streams already queued at the stream's urgency.
    pub(crate) fn enqueue_front(&mut self, stream: StreamId, entry: &mut PriorityEntry) -> bool {
        self.enqueue_at(stream, entry, true)
    }

    fn enqueue_at(&mut self, stream: StreamId, entry: &mut PriorityEntry, front: bool) -> bool {
        if entry.enqueued || entry.priority.paused {
            return false;
        }
        self.insert(stream, entry.priority, front);
        entry.enqueued = true;
        true
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.nonempty_urgencies == 0 && self.solo.is_none()
    }

    /// Equivalent to `next_matching(|_| true)`.
    pub(crate) fn head(&self) -> Option<StreamId> {
        if let Some((stream, _)) = self.solo {
            return Some(stream);
        }
        let mut urgencies = self.nonempty_urgencies;
        while urgencies != 0 {
            let urgency = urgencies.trailing_zeros() as usize;
            urgencies &= urgencies - 1;
            let Some(level) = self.levels[urgency].as_deref() else {
                continue;
            };
            if let Some(entry) = level.ordered.first() {
                return Some(entry.stream);
            }
            if let Some(stream) = level.incremental.front() {
                return Some(*stream);
            }
        }
        None
    }

    pub(crate) fn next_matching(
        &self,
        mut eligible: impl FnMut(StreamId) -> bool,
    ) -> Option<StreamId> {
        if let Some((stream, _)) = self.solo {
            return eligible(stream).then_some(stream);
        }
        let mut urgencies = self.nonempty_urgencies;
        while urgencies != 0 {
            let urgency = urgencies.trailing_zeros() as usize;
            urgencies &= urgencies - 1;
            let Some(level) = self.levels[urgency].as_deref() else {
                continue;
            };
            if let Some(stream) = level
                .ordered
                .iter()
                .map(|entry| entry.stream)
                .find(|stream| eligible(*stream))
            {
                return Some(stream);
            }
            if let Some(stream) = level
                .incremental
                .iter()
                .copied()
                .find(|stream| eligible(*stream))
            {
                return Some(stream);
            }
        }
        None
    }

    pub(crate) fn consume(
        &mut self,
        stream: StreamId,
        entry: &PriorityEntry,
        bytes: usize,
    ) -> bool {
        if !entry.enqueued || bytes == 0 || !entry.priority.incremental || self.solo.is_some() {
            return entry.enqueued;
        }
        let urgency = usize::from(entry.priority.urgency.min(7));
        let Some(level) = self.levels[urgency].as_deref_mut() else {
            return true;
        };
        let queue = &mut level.incremental;
        if let Some(position) = queue.iter().position(|queued| *queued == stream) {
            queue.remove(position);
            queue.push_back(stream);
        }
        true
    }

    pub(crate) fn dequeue(&mut self, stream: StreamId, entry: &mut PriorityEntry) -> bool {
        if !entry.enqueued {
            return false;
        }
        self.remove(stream, entry.priority);
        entry.enqueued = false;
        true
    }

    fn insert(&mut self, stream: StreamId, priority: HttpPriority, front: bool) {
        if self.nonempty_urgencies == 0 {
            match self.solo.take() {
                None => {
                    self.solo = Some((stream, priority));
                    return;
                }
                Some((solo, solo_priority)) => self.insert_queued(solo, solo_priority, false),
            }
        }
        self.insert_queued(stream, priority, front);
    }

    fn insert_queued(&mut self, stream: StreamId, priority: HttpPriority, front: bool) {
        let urgency = usize::from(priority.urgency.min(7));
        let level = self.levels[urgency].get_or_insert_with(Box::default);
        if priority.incremental {
            if front {
                level.incremental.push_front(stream);
            } else {
                level.incremental.push_back(stream);
            }
        } else {
            level.ordered.insert(OrderedStream {
                order_id: priority.order_id,
                stream,
            });
        }
        self.nonempty_urgencies |= 1 << urgency;
    }

    fn remove(&mut self, stream: StreamId, priority: HttpPriority) {
        if let Some((solo, _)) = self.solo {
            if solo == stream {
                self.solo = None;
            }
            return;
        }
        let urgency = usize::from(priority.urgency.min(7));
        let Some(level) = self.levels[urgency].as_deref_mut() else {
            return;
        };
        if priority.incremental {
            let queue = &mut level.incremental;
            if queue.front() == Some(&stream) {
                queue.pop_front();
            } else if let Some(index) = queue.iter().position(|queued| *queued == stream) {
                queue.remove(index);
            }
        } else {
            level.ordered.remove(&OrderedStream {
                order_id: priority.order_id,
                stream,
            });
        }
        if level.ordered.is_empty() && level.incremental.is_empty() {
            self.nonempty_urgencies &= !(1 << urgency);
        }
    }
}
