/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::collections::BTreeSet;
use std::collections::VecDeque;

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

/// RFC 9218 scheduler used by an HTTP/2 session.
///
/// Non-incremental work is ordered before incremental work at the same
/// urgency. Incremental work is round-robin and rotates only after bytes were
/// consumed for the selected stream.
#[derive(Default)]
pub(crate) struct PriorityQueue {
    /// Allocated when the urgency first receives a queued stream, and kept afterwards.
    levels: [Option<Box<UrgencyLevel>>; URGENCY_LEVELS],
    nonempty_urgencies: u8,
    /// The only queued stream, held outside the urgency queues while they are empty.
    solo: Option<(StreamId, HttpPriority)>,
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

    /// The stream the scheduler would send next.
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::btree_map::Entry as MapEntry;

    use super::*;

    /// The queue as the owned HTTP/2 driver holds it: one `PriorityEntry`
    /// per stream beside the `PriorityQueue` they are queued in.
    #[derive(Default)]
    struct Driver {
        entries: BTreeMap<StreamId, PriorityEntry>,
        queue: PriorityQueue,
    }

    impl Driver {
        fn insert(&mut self, stream: StreamId, priority: HttpPriority) -> bool {
            let MapEntry::Vacant(entry) = self.entries.entry(stream) else {
                return false;
            };
            entry.insert(PriorityEntry {
                priority,
                enqueued: false,
            });
            true
        }

        fn update(&mut self, stream: StreamId, priority: HttpPriority) -> bool {
            let Some(entry) = self.entries.get_mut(&stream) else {
                return false;
            };
            self.queue.update(stream, entry, priority);
            true
        }

        fn enqueue(&mut self, stream: StreamId) -> bool {
            let Some(entry) = self.entries.get_mut(&stream) else {
                return false;
            };
            self.queue.enqueue(stream, entry)
        }

        fn pause(&mut self, stream: StreamId, paused: bool) -> bool {
            let Some(mut priority) = self.entries.get(&stream).map(|entry| entry.priority) else {
                return false;
            };
            priority.paused = paused;
            self.update(stream, priority)
        }

        fn head(&self) -> Option<StreamId> {
            self.queue.head()
        }

        fn consume(&mut self, stream: StreamId, bytes: usize) -> bool {
            let Some(entry) = self.entries.get(&stream) else {
                return false;
            };
            self.queue.consume(stream, entry, bytes)
        }

        fn dequeue(&mut self, stream: StreamId) -> bool {
            let Some(entry) = self.entries.get_mut(&stream) else {
                return false;
            };
            self.queue.dequeue(stream, entry)
        }

        /// The driver's stream removal: dequeue the entry, then drop it.
        fn remove(&mut self, stream: StreamId) -> bool {
            let Some(mut entry) = self.entries.remove(&stream) else {
                return false;
            };
            self.queue.dequeue(stream, &mut entry);
            true
        }

        /// The queued streams in selection order, read from the queues.
        fn order(&self) -> Vec<StreamId> {
            if let Some((stream, _)) = self.queue.solo {
                return vec![stream];
            }
            self.queue
                .levels
                .iter()
                .flatten()
                .flat_map(|level| {
                    level
                        .ordered
                        .iter()
                        .map(|entry| entry.stream)
                        .chain(level.incremental.iter().copied())
                })
                .collect()
        }

        fn urgency_queue_entries(&self) -> usize {
            self.queue
                .levels
                .iter()
                .flatten()
                .map(|level| level.ordered.len() + level.incremental.len())
                .sum()
        }

        fn allocated_urgency_levels(&self) -> usize {
            self.queue.levels.iter().flatten().count()
        }
    }

    #[test]
    fn priority_scheduler_orders_nonincremental_before_incremental() {
        let mut scheduler = Driver::default();
        let incremental = StreamId::new(1);
        let ordered = StreamId::new(3);
        assert!(scheduler.insert(
            incremental,
            HttpPriority::from_urgency_and_incremental(2, true),
        ));
        assert!(scheduler.insert(
            ordered,
            HttpPriority::from_urgency_and_incremental(2, false),
        ));
        assert!(scheduler.enqueue(incremental));
        assert!(scheduler.enqueue(ordered));
        assert_eq!(scheduler.head(), Some(ordered));
        assert!(scheduler.dequeue(ordered));
        assert_eq!(scheduler.head(), Some(incremental));
    }

    #[test]
    fn priority_scheduler_rotates_only_after_incremental_bytes() {
        let mut scheduler = Driver::default();
        let first = StreamId::new(1);
        let second = StreamId::new(3);
        for stream in [first, second] {
            assert!(scheduler.insert(stream, HttpPriority::from_urgency_and_incremental(3, true)));
            assert!(scheduler.enqueue(stream));
        }
        assert_eq!(scheduler.head(), Some(first));
        assert!(scheduler.consume(first, 0));
        assert_eq!(scheduler.head(), Some(first));
        assert!(scheduler.consume(first, 1));
        assert_eq!(scheduler.head(), Some(second));
    }

    #[test]
    fn priority_scheduler_orders_shared_urgency_by_order_id() {
        let mut scheduler = Driver::default();
        let late = StreamId::new(1);
        let early = StreamId::new(3);
        let middle = StreamId::new(5);
        for (stream, order_id) in [(late, 9), (early, 1), (middle, 5)] {
            assert!(scheduler.insert(stream, HttpPriority::new(1, false, order_id, false, 0)));
        }

        assert!(scheduler.enqueue(late));
        assert_eq!(
            scheduler.head(),
            Some(late),
            "a lone stream heads its urgency"
        );
        assert!(scheduler.enqueue(early));
        assert!(scheduler.enqueue(middle));
        assert_eq!(scheduler.head(), Some(early), "lowest order id goes first");
        assert_eq!(
            scheduler.order(),
            [early, middle, late],
            "the rest follow in order-id order"
        );

        assert!(scheduler.dequeue(early));
        assert!(scheduler.dequeue(middle));
        assert_eq!(scheduler.head(), Some(late));
        assert!(scheduler.dequeue(late));
        assert_eq!(scheduler.head(), None, "a drained urgency selects nothing");

        assert!(scheduler.enqueue(middle));
        assert_eq!(
            scheduler.head(),
            Some(middle),
            "a drained urgency accepts new work"
        );
        assert!(scheduler.remove(middle));
        assert_eq!(scheduler.head(), None);
    }

    #[test]
    fn priority_scheduler_dequeues_incremental_streams_anywhere() {
        let mut scheduler = Driver::default();
        let first = StreamId::new(1);
        let second = StreamId::new(3);
        let third = StreamId::new(5);
        for stream in [first, second, third] {
            assert!(scheduler.insert(stream, HttpPriority::from_urgency_and_incremental(3, true)));
            assert!(scheduler.enqueue(stream));
        }

        assert!(scheduler.dequeue(second));
        assert_eq!(
            scheduler.head(),
            Some(first),
            "removing a later stream keeps the head"
        );
        assert_eq!(scheduler.order(), [first, third]);
        assert!(scheduler.dequeue(first));
        assert_eq!(
            scheduler.head(),
            Some(third),
            "removing the head promotes the next"
        );
        assert!(
            !scheduler.dequeue(first),
            "a dequeued stream is not queued twice"
        );
        assert!(scheduler.dequeue(third));
        assert_eq!(scheduler.head(), None);
    }

    #[test]
    fn priority_scheduler_preserves_occupancy_and_selection_order() {
        let mut scheduler = Driver::default();
        let urgent = StreamId::new(1);
        let ordered = StreamId::new(3);
        let earlier = StreamId::new(5);
        let incremental = StreamId::new(7);
        let tail = StreamId::new(9);
        assert!(scheduler.queue.is_empty());
        for (stream, priority) in [
            (tail, HttpPriority::new(7, true, 0, false, 0)),
            (incremental, HttpPriority::new(6, true, 0, false, 0)),
            (ordered, HttpPriority::new(6, false, 20, false, 0)),
            (earlier, HttpPriority::new(6, false, 10, false, 0)),
            (urgent, HttpPriority::new(1, false, 0, false, 0)),
        ] {
            assert!(scheduler.insert(stream, priority));
        }
        assert!(scheduler.queue.is_empty(), "an entry alone queues nothing");
        assert_eq!(scheduler.head(), None);
        for stream in [tail, incremental, ordered, earlier, urgent] {
            assert!(scheduler.enqueue(stream));
        }

        assert_eq!(
            scheduler.order(),
            [urgent, earlier, ordered, incremental, tail]
        );
        assert_eq!(scheduler.head(), Some(urgent));

        assert!(scheduler.pause(urgent, true));
        assert!(!scheduler.enqueue(urgent));
        assert_eq!(scheduler.head(), Some(earlier));
        assert!(scheduler.pause(earlier, true));
        assert_eq!(scheduler.head(), Some(ordered));
        assert!(scheduler.update(earlier, HttpPriority::new(6, false, 30, true, 0)));
        assert!(!scheduler.enqueue(earlier));
        assert!(scheduler.pause(earlier, false));
        assert_eq!(scheduler.order(), [ordered, earlier, incremental, tail]);

        assert!(scheduler.dequeue(incremental));
        assert_eq!(scheduler.head(), Some(ordered));
        assert!(scheduler.enqueue(incremental));
        assert!(scheduler.remove(ordered));
        assert_eq!(scheduler.head(), Some(earlier));
        assert!(scheduler.remove(earlier));
        assert_eq!(scheduler.head(), Some(incremental));
        assert!(scheduler.remove(incremental));
        assert_eq!(scheduler.head(), Some(tail));
        assert!(scheduler.pause(urgent, false));
        assert_eq!(scheduler.head(), Some(urgent));
        assert!(scheduler.dequeue(urgent));
        assert_eq!(scheduler.head(), Some(tail));
        assert!(scheduler.remove(tail));
        assert_eq!(scheduler.head(), None);
        assert!(scheduler.queue.is_empty());
        assert!(scheduler.remove(urgent));
        assert!(scheduler.queue.is_empty());
    }

    /// A reference model of the queue's selection order: a flat list sorted at
    /// each query. Lower urgency goes first. Within one urgency, non-incremental streams go by
    /// `(order_id, stream)`, then incremental streams in the order they were queued or last
    /// rotated. Paused streams keep their enqueue intent but are not selectable.
    #[derive(Default)]
    struct SchedulerModel {
        entries: Vec<SchedulerModelEntry>,
        next_sequence: u64,
    }

    struct SchedulerModelEntry {
        stream: StreamId,
        priority: HttpPriority,
        enqueued: bool,
        sequence: u64,
    }

    impl SchedulerModel {
        fn entry(&mut self, stream: StreamId) -> Option<&mut SchedulerModelEntry> {
            self.entries.iter_mut().find(|entry| entry.stream == stream)
        }

        fn sequence(&mut self) -> u64 {
            self.next_sequence += 1;
            self.next_sequence
        }

        fn insert(&mut self, stream: StreamId, priority: HttpPriority) -> bool {
            if self.entry(stream).is_some() {
                return false;
            }
            self.entries.push(SchedulerModelEntry {
                stream,
                priority,
                enqueued: false,
                sequence: 0,
            });
            true
        }

        fn update(&mut self, stream: StreamId, priority: HttpPriority) -> bool {
            let sequence = self.sequence();
            let Some(entry) = self.entry(stream) else {
                return false;
            };
            entry.priority = priority;
            entry.sequence = sequence;
            true
        }

        fn enqueue(&mut self, stream: StreamId) -> bool {
            let sequence = self.sequence();
            let Some(entry) = self.entry(stream) else {
                return false;
            };
            if entry.enqueued || entry.priority.paused {
                return false;
            }
            entry.enqueued = true;
            entry.sequence = sequence;
            true
        }

        fn consume(&mut self, stream: StreamId, bytes: usize) -> bool {
            let sequence = self.sequence();
            let Some(entry) = self.entry(stream) else {
                return false;
            };
            if entry.enqueued && bytes != 0 && entry.priority.incremental && !entry.priority.paused
            {
                entry.sequence = sequence;
            }
            entry.enqueued
        }

        fn dequeue(&mut self, stream: StreamId) -> bool {
            let Some(entry) = self.entry(stream) else {
                return false;
            };
            std::mem::replace(&mut entry.enqueued, false)
        }

        fn remove(&mut self, stream: StreamId) -> bool {
            let before = self.entries.len();
            self.entries.retain(|entry| entry.stream != stream);
            self.entries.len() != before
        }

        /// The selectable streams in selection order.
        fn order(&self) -> Vec<StreamId> {
            let mut queued: Vec<_> = self
                .entries
                .iter()
                .filter(|entry| entry.enqueued && !entry.priority.paused)
                .collect();
            queued.sort_by_key(|entry| {
                let within = if entry.priority.incremental {
                    (1, 0, 0, entry.sequence)
                } else {
                    (0, entry.priority.order_id, entry.stream.get(), 0)
                };
                (entry.priority.urgency.min(7), within)
            });
            queued.into_iter().map(|entry| entry.stream).collect()
        }
    }

    /// The queue selects streams in the reference model's order through every
    /// sequence of operations a session issues, from one queued stream to many: inserting,
    /// enqueueing, pausing, priority updates, incremental rotation, dequeueing and removal.
    #[test]
    fn priority_scheduler_matches_its_reference_model() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut random = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for round in 0..64 {
            let mut scheduler = Driver::default();
            let mut model = SchedulerModel::default();
            let streams = 1 + random(6);
            for step in 0..400 {
                let stream = StreamId::new(2 * random(streams) + 1);
                let priority = HttpPriority::new(
                    random(3) as u8 * 3,
                    random(2) == 0,
                    random(4) as u32,
                    random(8) == 0,
                    0,
                );
                let (operation, scheduled, modeled) = match random(9) {
                    0 | 1 => (
                        "insert",
                        scheduler.insert(stream, priority),
                        model.insert(stream, priority),
                    ),
                    2..=4 => ("enqueue", scheduler.enqueue(stream), model.enqueue(stream)),
                    5 => (
                        "update",
                        scheduler.update(stream, priority),
                        model.update(stream, priority),
                    ),
                    6 => {
                        let bytes = random(2) as usize;
                        (
                            "consume",
                            scheduler.consume(stream, bytes),
                            model.consume(stream, bytes),
                        )
                    }
                    7 => ("dequeue", scheduler.dequeue(stream), model.dequeue(stream)),
                    _ => ("remove", scheduler.remove(stream), model.remove(stream)),
                };
                let at = format!("round {round}, step {step}: {operation} {stream:?}");
                assert_eq!(scheduled, modeled, "{at}");
                let order = model.order();
                assert_eq!(scheduler.head(), order.first().copied(), "{at}");
                assert_eq!(scheduler.order(), order, "{at}");
                assert_eq!(scheduler.queue.is_empty(), order.is_empty(), "{at}");
            }
        }
    }

    /// A lone queued stream, ordered or incremental, stays out of the urgency queues through
    /// selection, consumption and a priority update. A second queued stream moves both into them.
    #[test]
    fn priority_scheduler_keeps_a_lone_queued_stream_out_of_the_urgency_queues() {
        let mut scheduler = Driver::default();
        let ordered = StreamId::new(1);
        let incremental = StreamId::new(3);
        let priority = HttpPriority::from_urgency_and_incremental;
        assert!(scheduler.insert(ordered, priority(3, false)));
        assert!(scheduler.insert(incremental, priority(3, true)));

        assert!(scheduler.enqueue(ordered));
        assert_eq!(scheduler.head(), Some(ordered));
        assert!(scheduler.consume(ordered, 1));
        assert!(scheduler.update(ordered, priority(1, false)));
        assert_eq!(
            scheduler.urgency_queue_entries(),
            0,
            "the only queued stream is held outside the urgency queues"
        );

        assert!(scheduler.enqueue(incremental));
        assert_eq!(
            scheduler.urgency_queue_entries(),
            2,
            "a second queued stream moves both streams into the urgency queues"
        );
        assert_eq!(scheduler.head(), Some(ordered));
        assert!(scheduler.dequeue(ordered));
        assert!(scheduler.dequeue(incremental));
        assert_eq!(scheduler.urgency_queue_entries(), 0);

        assert!(scheduler.enqueue(incremental));
        assert_eq!(scheduler.head(), Some(incremental));
        assert_eq!(
            scheduler.urgency_queue_entries(),
            0,
            "a lone incremental stream is held outside the urgency queues too"
        );
        assert!(scheduler.remove(incremental));
        assert_eq!(scheduler.head(), None);
    }

    /// The queue holds its urgency levels out of line. A lone queued stream allocates none, and
    /// a level that a second queued stream allocates is kept and reused after it drains.
    #[test]
    fn priority_scheduler_allocates_an_urgency_level_on_first_use() {
        let size = size_of::<PriorityQueue>();
        assert!(size < 128, "the queue takes {size} bytes inline");

        let mut scheduler = Driver::default();
        let first = StreamId::new(1);
        let second = StreamId::new(3);
        let urgent = StreamId::new(5);
        let priority = HttpPriority::from_urgency_and_incremental;
        assert!(scheduler.insert(first, priority(3, true)));
        assert!(scheduler.insert(second, priority(3, false)));
        assert!(scheduler.insert(urgent, priority(1, true)));

        assert!(scheduler.enqueue(first));
        assert!(scheduler.consume(first, 1));
        assert!(scheduler.dequeue(first));
        assert!(scheduler.enqueue(first));
        assert!(scheduler.update(first, priority(5, false)));
        assert_eq!(scheduler.head(), Some(first));
        assert_eq!(
            scheduler.allocated_urgency_levels(),
            0,
            "a lone queued stream allocates no urgency level"
        );

        assert!(scheduler.update(first, priority(3, true)));
        assert!(scheduler.enqueue(second));
        assert_eq!(scheduler.head(), Some(second));
        assert_eq!(
            scheduler.allocated_urgency_levels(),
            1,
            "two streams at one urgency share its level"
        );
        assert!(scheduler.dequeue(second));
        assert!(scheduler.dequeue(first));
        assert_eq!(scheduler.head(), None);
        assert_eq!(
            scheduler.allocated_urgency_levels(),
            1,
            "a drained level stays allocated"
        );

        assert!(scheduler.enqueue(first));
        assert!(scheduler.enqueue(second));
        assert!(scheduler.enqueue(urgent));
        assert_eq!(scheduler.head(), Some(urgent));
        assert_eq!(scheduler.allocated_urgency_levels(), 2);
        for stream in [urgent, second, first] {
            assert!(scheduler.remove(stream));
        }
        assert_eq!(scheduler.head(), None);
        assert_eq!(scheduler.allocated_urgency_levels(), 2);
    }
}
