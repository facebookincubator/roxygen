/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The queue of a pool's waiting acquisitions.
//!
//! A slab of nodes doubly linked in arrival order, like the pool's session list. A waiter's
//! id names its node, so a cancelled waiter or a session's claimer leaves the queue in
//! constant time. A waiter credited to a pending connect is also linked into that credit's
//! list, in the same order, so that taking a connect's waiters does not pass over the
//! others. Freed nodes are reused before the slab grows.

use std::cell::Cell;
use std::rc::Rc;

use super::ConnectCredit;
use super::Waiter;

/// The first and last node of a list.
#[derive(Clone, Copy, Default)]
struct Ends {
    head: Option<u32>,
    tail: Option<u32>,
}

/// Links of one list through a node.
#[derive(Clone, Copy, Default)]
struct Links {
    prev: Option<u32>,
    next: Option<u32>,
}

/// The queued waiters credited to one pending connect.
#[derive(Default)]
pub(super) struct CreditList(Cell<Ends>);

struct Node {
    /// `None` while the node is free; a free node's `order.next` links the free list.
    waiter: Option<Rc<Waiter>>,
    /// How many times the node has been reused, so that an id names one waiter.
    generation: u32,
    order: Links,
    credit: Links,
}

/// The links of a node that one list runs through.
type Through = fn(&mut Node) -> &mut Links;

pub(super) struct WaiterQueue {
    nodes: Vec<Node>,
    free: Option<u32>,
    order: Ends,
    len: usize,
}

/// A waiter's id: its node's index in the low 32 bits, and the node's generation above.
fn waiter_id(index: u32, generation: u32) -> u64 {
    (u64::from(generation) << 32) | u64::from(index)
}

fn index_of(id: u64) -> u32 {
    id as u32
}

fn link_back(nodes: &mut [Node], ends: &mut Ends, index: u32, through: Through) {
    let prev = ends.tail;
    *through(&mut nodes[index as usize]) = Links { prev, next: None };
    match prev {
        Some(prev) => through(&mut nodes[prev as usize]).next = Some(index),
        None => ends.head = Some(index),
    }
    ends.tail = Some(index);
}

fn unlink(nodes: &mut [Node], ends: &mut Ends, index: u32, through: Through) {
    let Links { prev, next } = std::mem::take(through(&mut nodes[index as usize]));
    match prev {
        Some(prev) => through(&mut nodes[prev as usize]).next = next,
        None => ends.head = next,
    }
    match next {
        Some(next) => through(&mut nodes[next as usize]).prev = prev,
        None => ends.tail = prev,
    }
}

impl WaiterQueue {
    pub(super) const fn new() -> Self {
        Self {
            nodes: Vec::new(),
            free: None,
            order: Ends {
                head: None,
                tail: None,
            },
            len: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Queues a new waiter, credited to `credit`, at the back of the queue and of the
    /// credit's list.
    pub(super) fn push_back(&mut self, credit: Option<Rc<ConnectCredit>>) -> Rc<Waiter> {
        let index = match self.free {
            Some(index) => {
                let node = &mut self.nodes[index as usize];
                self.free = node.order.next;
                node.generation += 1;
                index
            }
            None => {
                let index =
                    u32::try_from(self.nodes.len()).expect("a pool holds fewer than 2^32 waiters");
                self.nodes.push(Node {
                    waiter: None,
                    generation: 0,
                    order: Links::default(),
                    credit: Links::default(),
                });
                index
            }
        };
        let id = waiter_id(index, self.nodes[index as usize].generation);
        let waiter = Rc::new(Waiter::new(id, credit));
        self.nodes[index as usize].waiter = Some(Rc::clone(&waiter));
        link_back(&mut self.nodes, &mut self.order, index, |node| {
            &mut node.order
        });
        if let Some(credit) = &waiter.credit {
            let mut ends = credit.queued.0.get();
            link_back(&mut self.nodes, &mut ends, index, |node| &mut node.credit);
            credit.queued.0.set(ends);
        }
        self.len += 1;
        waiter
    }

    /// Unlinks the node from its lists and frees it, returning its waiter.
    fn detach(&mut self, index: u32) -> Rc<Waiter> {
        let waiter = self.nodes[index as usize]
            .waiter
            .take()
            .expect("a linked node holds its waiter");
        unlink(&mut self.nodes, &mut self.order, index, |node| {
            &mut node.order
        });
        if let Some(credit) = &waiter.credit {
            let mut ends = credit.queued.0.get();
            unlink(&mut self.nodes, &mut ends, index, |node| &mut node.credit);
            credit.queued.0.set(ends);
        }
        self.len -= 1;
        // A node whose generation is spent is not reused, so that an id never names two
        // waiters.
        let node = &mut self.nodes[index as usize];
        if node.generation < u32::MAX {
            node.order.next = self.free;
            self.free = Some(index);
        }
        waiter.queued.set(false);
        waiter
    }

    /// Removes the waiter that `id` names, if it is still queued.
    pub(super) fn remove(&mut self, id: u64) -> Option<Rc<Waiter>> {
        let index = index_of(id);
        self.nodes
            .get(index as usize)?
            .waiter
            .as_ref()
            .filter(|waiter| waiter.id == id)?;
        Some(self.detach(index))
    }

    /// Removes up to `count` waiters from the front, in order.
    pub(super) fn take_front(&mut self, count: usize) -> Vec<Rc<Waiter>> {
        let mut taken = Vec::with_capacity(count.min(self.len));
        while taken.len() < count
            && let Some(index) = self.order.head
        {
            taken.push(self.detach(index));
        }
        taken
    }

    /// Removes the waiters credited to `credit`, in order.
    pub(super) fn take_credited(&mut self, credit: &ConnectCredit) -> Vec<Rc<Waiter>> {
        let mut taken = Vec::new();
        while let Some(index) = credit.queued.0.get().head {
            taken.push(self.detach(index));
        }
        taken
    }

    /// Removes the first waiter that `matches`.
    pub(super) fn take_first(
        &mut self,
        mut matches: impl FnMut(&Waiter) -> bool,
    ) -> Option<Rc<Waiter>> {
        let mut cursor = self.order.head;
        while let Some(index) = cursor {
            let node = &self.nodes[index as usize];
            if matches(
                node.waiter
                    .as_ref()
                    .expect("a linked node holds its waiter"),
            ) {
                return Some(self.detach(index));
            }
            #[cfg(test)]
            SEARCH_SKIPS.set(SEARCH_SKIPS.get() + 1);
            cursor = node.order.next;
        }
        None
    }

    /// The ids of the queued waiters, in order.
    #[cfg(test)]
    fn ids(&self) -> Vec<u64> {
        self.ids_through(self.order, |node| node.order)
    }

    /// The ids of the queued waiters credited to `credit`, in order.
    #[cfg(test)]
    fn credited_ids(&self, credit: &ConnectCredit) -> Vec<u64> {
        self.ids_through(credit.queued.0.get(), |node| node.credit)
    }

    #[cfg(test)]
    fn ids_through(&self, ends: Ends, through: fn(&Node) -> Links) -> Vec<u64> {
        let mut ids = Vec::new();
        let mut cursor = ends.head;
        while let Some(index) = cursor {
            let node = &self.nodes[index as usize];
            ids.push(node.waiter.as_ref().expect("a linked node").id);
            cursor = through(node).next;
        }
        ids
    }
}

#[cfg(test)]
thread_local! {
    /// This thread's waiters that searches of a pool's waiter queue passed over.
    static SEARCH_SKIPS: Cell<u64> = const { Cell::new(0) };
}

/// Takes this thread's count of waiters that searches of a pool's waiter queue passed over,
/// resetting it.
#[cfg(test)]
pub(crate) fn take_waiter_search_skips_for_test() -> u64 {
    SEARCH_SKIPS.replace(0)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;

    fn credit() -> Rc<ConnectCredit> {
        Rc::new(ConnectCredit {
            waiters: Cell::new(0),
            queued: CreditList::default(),
        })
    }

    /// A deterministic xorshift generator.
    struct Random(u64);

    impl Random {
        fn below(&mut self, bound: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            usize::try_from(self.0 % u64::try_from(bound).unwrap()).unwrap()
        }
    }

    /// Random sequences of pushes, cancels, front takes, credited takes and searches leave
    /// the queue and each credit's list in the same order as a `VecDeque` model.
    #[test]
    fn fifo_order_survives_interleaved_cancels_and_credits() {
        let credits = [credit(), credit(), credit()];
        let mut queue = WaiterQueue::new();
        // Each queued waiter with its credit's index, in order.
        let mut model: VecDeque<(Rc<Waiter>, Option<usize>)> = VecDeque::new();
        let mut random = Random(0x9e37_79b9_7f4a_7c15);
        take_waiter_search_skips_for_test();
        for _ in 0..4000 {
            let len = model.len();
            match random.below(8) {
                0..=2 => {
                    let credited = random.below(credits.len() + 1);
                    let credit = credits.get(credited).cloned();
                    let waiter = queue.push_back(credit);
                    assert!(waiter.queued.get());
                    model.push_back((waiter, (credited < credits.len()).then_some(credited)));
                }
                3 if len > 0 => {
                    let (waiter, _) = model.remove(random.below(len)).unwrap();
                    let removed = queue.remove(waiter.id).expect("a queued waiter");
                    assert!(Rc::ptr_eq(&removed, &waiter));
                    assert!(!waiter.queued.get());
                    assert!(queue.remove(waiter.id).is_none());
                }
                4 => {
                    let count = random.below(4);
                    let taken = queue.take_front(count);
                    let expected: Vec<_> = model.drain(..count.min(len)).collect();
                    assert_eq!(taken.len(), expected.len());
                    for (taken, (expected, _)) in taken.iter().zip(&expected) {
                        assert!(Rc::ptr_eq(taken, expected));
                        assert!(!taken.queued.get());
                    }
                }
                5 => {
                    let credited = random.below(credits.len());
                    let taken = queue.take_credited(&credits[credited]);
                    let (expected, kept): (VecDeque<_>, _) = std::mem::take(&mut model)
                        .into_iter()
                        .partition(|(_, own)| *own == Some(credited));
                    model = kept;
                    let expected: Vec<_> =
                        expected.into_iter().map(|(waiter, _)| waiter.id).collect();
                    let taken: Vec<_> = taken.iter().map(|waiter| waiter.id).collect();
                    assert_eq!(taken, expected);
                }
                6 => {
                    let uncredited = queue.take_first(|waiter| waiter.credit.is_none());
                    let position = model.iter().position(|(_, own)| own.is_none());
                    assert_eq!(
                        uncredited.map(|waiter| waiter.id),
                        position.map(|position| model.remove(position).unwrap().0.id)
                    );
                }
                _ => {}
            }
            let ids: Vec<_> = model.iter().map(|(waiter, _)| waiter.id).collect();
            assert_eq!(queue.ids(), ids);
            assert_eq!(queue.len(), model.len());
            assert_eq!(queue.is_empty(), model.is_empty());
            for (index, credit) in credits.iter().enumerate() {
                let credited: Vec<_> = model
                    .iter()
                    .filter(|(_, own)| *own == Some(index))
                    .map(|(waiter, _)| waiter.id)
                    .collect();
                assert_eq!(queue.credited_ids(credit), credited);
            }
        }
        // The searches for an uncredited waiter passed over credited ones.
        assert!(take_waiter_search_skips_for_test() > 0);
    }

    /// A removal by id takes only the waiter the id named, not a later waiter in its node.
    #[test]
    fn an_id_names_only_its_own_waiter() {
        let mut queue = WaiterQueue::new();
        let first = queue.push_back(None);
        assert!(queue.remove(first.id).is_some());
        let second = queue.push_back(None);
        assert_eq!(index_of(first.id), index_of(second.id));
        assert_ne!(first.id, second.id);
        assert!(queue.remove(first.id).is_none());
        assert!(second.queued.get());
        assert!(queue.remove(second.id).is_some());
        assert!(queue.remove(u64::MAX).is_none());
    }

    /// A node whose generation is spent leaves the free list, so its last id stays unique.
    #[test]
    fn a_node_whose_generation_is_spent_is_not_reused() {
        let mut queue = WaiterQueue::new();
        let waiter = queue.push_back(None);
        queue.nodes[0].generation = u32::MAX;
        drop(queue.take_front(1));
        assert!(queue.remove(waiter.id).is_none());
        let next = queue.push_back(None);
        assert_eq!(index_of(next.id), 1);
        assert_eq!(queue.nodes.len(), 2);
    }
}
