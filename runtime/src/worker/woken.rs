/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Per-task wakers for the non-hosted driver's woken-only polling of commands
//! and cleanups.
//!
//! Each command and each activated cleanup gets its own `Send + Sync` waker. A
//! wake records the task's `(slot, id)` once in a ready list of its kind. An
//! open driver pass polls the commands it admits and those it drains from the
//! command lists, and then only the cleanups it drains from the cleanup lists.
//! A wake from another thread uses the worker's locked lists and wakes the
//! driver. A wake on the owner thread uses owner-local lists without the lock.
//! Between passes the first such wake wakes the driver; during a pass these
//! wakes do not wake it, and a pass that leaves entries in those lists wakes
//! the driver as it ends. A pass drains the locked list of a kind first. The
//! task's `queued` flag is cleared immediately before each poll and set by a
//! wake, as `FuturesUnordered` does, so a wake that races a poll is never lost
//! and a task appears in the lists at most once.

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
    /// The owner-local ready lists of the open non-hosted worker that this
    /// thread drives. A second such worker on the thread uses only the locked
    /// lists.
    static OWNER_READY: RefCell<Option<Rc<OwnerReady>>> = const { RefCell::new(None) };
}

/// A command's or cleanup's registry key. Identifiers are never reused, so a
/// stale entry never resolves to the task that reused its slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ReadyEntry {
    pub(crate) slot: usize,
    pub(crate) id: u64,
}

/// Which ready lists a wake node's entry joins.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReadyKind {
    Command,
    Cleanup,
}

/// One command's or cleanup's waker.
pub(crate) struct WakeNode {
    entry: ReadyEntry,
    kind: ReadyKind,
    /// Set by a wake, cleared by the driver immediately before it polls the
    /// task, and latched set once the task finishes or is dropped.
    pub(crate) queued: AtomicBool,
    shared: Arc<WorkerShared>,
}

impl Wake for WakeNode {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.queued.swap(true, Ordering::SeqCst) {
            return;
        }
        if !OwnerReady::push(self.shared.id, self.kind, self.entry) {
            self.shared.push_ready(self.kind, self.entry);
        }
    }
}

/// A task's wake node and the waker used for each of its polls.
pub(crate) struct WokenHandle {
    pub(crate) node: Arc<WakeNode>,
    pub(crate) waker: Waker,
}

impl WokenHandle {
    fn new(shared: &Arc<WorkerShared>, kind: ReadyKind, entry: ReadyEntry, queued: bool) -> Self {
        let node = Arc::new(WakeNode {
            entry,
            kind,
            queued: AtomicBool::new(queued),
            shared: Arc::clone(shared),
        });
        Self {
            waker: Waker::from(Arc::clone(&node)),
            node,
        }
    }
}

/// The ready lists for wakes on a worker's owner thread.
struct OwnerReady {
    worker: WorkerId,
    commands: RefCell<Vec<ReadyEntry>>,
    cleanups: RefCell<Vec<ReadyEntry>>,
    /// The waker of the driver's latest pass.
    driver: RefCell<Option<Waker>>,
    /// Set while a pass runs and once the driver has been woken for a queued
    /// entry since then. A push then does not wake the driver.
    due: Cell<bool>,
}

impl OwnerReady {
    /// Queues `entry` if this thread drives `worker`, waking the driver
    /// unless it is due to drain the lists.
    fn push(worker: WorkerId, kind: ReadyKind, entry: ReadyEntry) -> bool {
        let owner = OWNER_READY.try_with(|slot| {
            slot.borrow()
                .as_ref()
                .filter(|owner| owner.worker == worker)
                .cloned()
        });
        let Ok(Some(owner)) = owner else {
            return false;
        };
        match kind {
            ReadyKind::Command => owner.commands.borrow_mut().push(entry),
            ReadyKind::Cleanup => owner.cleanups.borrow_mut().push(entry),
        }
        if !owner.due.replace(true)
            && let Some(driver) = owner.driver.borrow().as_ref()
        {
            driver.wake_by_ref();
        }
        true
    }
}

/// The owner-local half of woken-only command and cleanup polling.
pub(super) struct WokenTasks {
    /// The drained cleanup list, empty between passes. Each pass moves both
    /// cleanup ready lists into it, so it keeps the capacity of the largest
    /// batch.
    pub(super) spare: RefCell<Vec<ReadyEntry>>,
    owner: Rc<OwnerReady>,
}

impl WokenTasks {
    /// Creates the owner-local half on the owner thread, which takes the
    /// thread's owner-local ready lists unless another open worker holds them.
    pub(super) fn new(shared: &WorkerShared) -> Self {
        let owner = Rc::new(OwnerReady {
            worker: shared.id,
            commands: RefCell::new(Vec::new()),
            cleanups: RefCell::new(Vec::new()),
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
        WokenHandle::new(shared, ReadyKind::Cleanup, ReadyEntry { slot, id }, false)
    }

    /// The handle of a command that the driver polls in the pass that admits
    /// it, so its flag starts set.
    pub(super) fn command_handle(
        &self,
        shared: &Arc<WorkerShared>,
        entry: ReadyEntry,
    ) -> WokenHandle {
        WokenHandle::new(shared, ReadyKind::Command, entry, true)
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
        if self.owner.commands.borrow().is_empty() && self.owner.cleanups.borrow().is_empty() {
            self.owner.due.set(false);
        } else {
            waker.wake_by_ref();
        }
    }

    /// Appends the owner-thread command wakes to `batch`.
    pub(super) fn take_owner_commands(&self, batch: &mut Vec<ReadyEntry>) {
        batch.append(&mut self.owner.commands.borrow_mut());
    }

    /// Appends the owner-thread cleanup wakes to `batch`.
    pub(super) fn take_owner_ready(&self, batch: &mut Vec<ReadyEntry>) {
        batch.append(&mut self.owner.cleanups.borrow_mut());
    }

    /// Hands later owner-thread wakes to the locked lists, which a closed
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
        self.owner.commands.take();
        self.owner.cleanups.take();
        let driver = self.owner.driver.take();
        catch_unwind(AssertUnwindSafe(|| drop(driver))).err()
    }

    /// The owner-thread cleanup wakes awaiting the next drain and their
    /// list's capacity.
    #[cfg(test)]
    pub(super) fn owner_ready(&self) -> (usize, usize) {
        let entries = self.owner.cleanups.borrow();
        (entries.len(), entries.capacity())
    }

    /// The owner-thread command wakes awaiting the next drain.
    #[cfg(test)]
    pub(super) fn owner_commands(&self) -> usize {
        self.owner.commands.borrow().len()
    }

    /// Whether this worker holds its thread's owner-local ready lists.
    #[cfg(test)]
    pub(super) fn holds_owner_ready(&self) -> bool {
        OWNER_READY.with_borrow(|slot| {
            slot.as_ref()
                .is_some_and(|owner| Rc::ptr_eq(owner, &self.owner))
        })
    }
}
