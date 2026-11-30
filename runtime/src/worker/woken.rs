/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Per-cleanup wakers for the non-hosted driver's woken-only cleanup polling.
//!
//! Each activated cleanup gets its own `Send + Sync` waker. A wake records the
//! cleanup's `(slot, id)` once in a ready list, and an open driver pass, after
//! its commands, polls only the cleanups that it drains from the ready lists.
//! A wake from another thread uses the worker's locked list and wakes the
//! driver. A wake on the owner thread uses an owner-local list without the
//! lock. Between passes the first such wake wakes the driver; during a pass
//! these wakes do not wake it, and a pass that leaves entries in that list
//! wakes the driver as it ends. A pass drains the locked list first. The
//! cleanup's `queued` flag is cleared immediately before each poll and set by
//! a wake, as `FuturesUnordered` does, so a wake that races a poll is never
//! lost and a cleanup appears in the lists at most once.

use std::cell::Cell;
use std::cell::RefCell;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Wake;
use std::task::Waker;

use super::PanicPayload;
use super::WorkerId;
use super::WorkerShared;

thread_local! {
    /// The owner-local ready list of the open non-hosted worker that this
    /// thread drives. A second such worker on the thread uses only the locked
    /// list.
    static OWNER_READY: RefCell<Option<Rc<OwnerReady>>> = const { RefCell::new(None) };
}

/// A cleanup's registry key. Identifiers are never reused, so a stale entry
/// never resolves to the cleanup that reused its slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ReadyEntry {
    pub(super) slot: usize,
    pub(super) id: u64,
}

/// One cleanup's waker.
pub(super) struct CleanupWakeNode {
    entry: ReadyEntry,
    /// Set by a wake, cleared by the driver immediately before it polls the
    /// cleanup, and latched set once the cleanup finishes.
    pub(super) queued: AtomicBool,
    shared: Arc<WorkerShared>,
}

impl Wake for CleanupWakeNode {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.queued.swap(true, Ordering::SeqCst) {
            return;
        }
        if !OwnerReady::push(self.shared.id, self.entry) {
            self.shared.push_ready_cleanup(self.entry);
        }
    }
}

/// A cleanup's wake node and the waker used for each of its polls.
pub(super) struct WokenHandle {
    pub(super) node: Arc<CleanupWakeNode>,
    pub(super) waker: Waker,
}

/// The ready list for wakes on a worker's owner thread.
struct OwnerReady {
    worker: WorkerId,
    entries: RefCell<Vec<ReadyEntry>>,
    /// The waker of the driver's latest pass.
    driver: RefCell<Option<Waker>>,
    /// Set while a pass runs and once the driver has been woken for a queued
    /// entry since then. A push then does not wake the driver.
    due: Cell<bool>,
}

impl OwnerReady {
    /// Queues `entry` if this thread drives `worker`, waking the driver
    /// unless it is due to drain the list.
    fn push(worker: WorkerId, entry: ReadyEntry) -> bool {
        let owner = OWNER_READY.try_with(|slot| {
            slot.borrow()
                .as_ref()
                .filter(|owner| owner.worker == worker)
                .cloned()
        });
        let Ok(Some(owner)) = owner else {
            return false;
        };
        owner.entries.borrow_mut().push(entry);
        if !owner.due.replace(true)
            && let Some(driver) = owner.driver.borrow().as_ref()
        {
            driver.wake_by_ref();
        }
        true
    }
}

/// The owner-local half of woken-only cleanup polling.
pub(super) struct WokenCleanups {
    /// The drained list, empty between passes. Each pass moves both ready
    /// lists into it, so it keeps the capacity of the largest batch.
    pub(super) spare: RefCell<Vec<ReadyEntry>>,
    owner: Rc<OwnerReady>,
}

impl WokenCleanups {
    /// Creates the owner-local half on the owner thread, which takes the
    /// thread's owner-local ready list unless another open worker holds it.
    pub(super) fn new(shared: &WorkerShared) -> Self {
        let owner = Rc::new(OwnerReady {
            worker: shared.id,
            entries: RefCell::new(Vec::new()),
            driver: RefCell::new(None),
            due: Cell::new(false),
        });
        let _ = OWNER_READY.try_with(|slot| {
            slot.borrow_mut().get_or_insert_with(|| Rc::clone(&owner));
        });
        Self {
            spare: RefCell::new(Vec::new()),
            owner,
        }
    }

    pub(super) fn handle_for(
        &self,
        shared: &Arc<WorkerShared>,
        slot: usize,
        id: u64,
    ) -> WokenHandle {
        let node = Arc::new(CleanupWakeNode {
            entry: ReadyEntry { slot, id },
            queued: AtomicBool::new(false),
            shared: Arc::clone(shared),
        });
        WokenHandle {
            waker: Waker::from(Arc::clone(&node)),
            node,
        }
    }

    /// Starts a driver pass whose waker is `waker`.
    pub(super) fn begin_pass(&self, waker: &Waker) {
        let owner = &self.owner;
        owner.due.set(true);
        if !owner
            .driver
            .borrow()
            .as_ref()
            .is_some_and(|stored| stored.will_wake(waker))
        {
            let replaced = owner.driver.replace(Some(waker.clone()));
            drop(replaced);
        }
    }

    /// Ends a driver pass that left the worker running. Entries still queued
    /// wake the driver once.
    pub(super) fn end_pass(&self, waker: &Waker) {
        if self.owner.entries.borrow().is_empty() {
            self.owner.due.set(false);
        } else {
            waker.wake_by_ref();
        }
    }

    /// Appends the owner-thread wakes to `batch`.
    pub(super) fn take_owner_ready(&self, batch: &mut Vec<ReadyEntry>) {
        batch.append(&mut self.owner.entries.borrow_mut());
    }

    /// Hands later owner-thread wakes to the locked list, which a closed
    /// worker discards, and drops the queued entries and the driver's waker.
    pub(super) fn close(&self) -> Option<PanicPayload> {
        let _ = OWNER_READY.try_with(|slot| {
            let mut slot = slot.borrow_mut();
            if slot
                .as_ref()
                .is_some_and(|owner| Rc::ptr_eq(owner, &self.owner))
            {
                *slot = None;
            }
        });
        self.owner.entries.take();
        let driver = self.owner.driver.take();
        catch_unwind(AssertUnwindSafe(|| drop(driver))).err()
    }

    /// The owner-thread wakes awaiting the next drain and their list's
    /// capacity.
    #[cfg(test)]
    pub(super) fn owner_ready(&self) -> (usize, usize) {
        let entries = self.owner.entries.borrow();
        (entries.len(), entries.capacity())
    }

    /// Whether this worker holds its thread's owner-local ready list.
    #[cfg(test)]
    pub(super) fn holds_owner_ready(&self) -> bool {
        OWNER_READY.with_borrow(|slot| {
            slot.as_ref()
                .is_some_and(|owner| Rc::ptr_eq(owner, &self.owner))
        })
    }
}
