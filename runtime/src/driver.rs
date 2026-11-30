/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::future::Future;
use std::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::thread::ThreadId;

use crate::host::Host;
use crate::observability::TerminalOutcome;
use crate::task_group::IdSlab;
use crate::task_group::TaskGroup;
use crate::thread::current_id;
use crate::worker::CommandTask;
use crate::worker::PanicPayload;
use crate::worker::PassStats;
use crate::worker::ReadyEntry;
use crate::worker::WokenHandle;
use crate::worker::WorkerCommand;
use crate::worker::WorkerContext;
use crate::worker::WorkerCreateError;
use crate::worker::WorkerHandle;
use crate::worker::WorkerState;
use crate::worker::discard_panic;
use crate::worker::retain_first_panic;

/// A command that the driver polls itself, with its own waker.
struct DrivenCommand {
    task: Pin<Box<CommandTask>>,
    wake: WokenHandle,
}

/// Latches the flag before the task drops, so a later wake of a finished,
/// panicked or discarded command does not queue an entry.
impl Drop for DrivenCommand {
    fn drop(&mut self) {
        self.wake.node.queued.store(true, Ordering::Release);
    }
}

/// Owner-thread driver for one bounded worker command queue.
///
/// The driver is deliberately `!Send`: all factories, local futures, and their
/// destruction remain on the thread that created it.
pub struct WorkerDriver {
    handle: WorkerHandle,
    context: WorkerContext,
    /// Commands keyed by admission order.
    tasks: IdSlab<DrivenCommand>,
    next_command_id: u64,
    /// Commands due a poll, because they were woken or are new, popped from
    /// the back. A pass that unwinds leaves the rest, and the next pass polls
    /// them before the commands it adds, each group in admission order.
    ready: Vec<ReadyEntry>,
    hosted_tasks: Option<TaskGroup>,
    /// Commands taken in one pass, empty between passes.
    intake: Vec<WorkerCommand>,
    owner_thread: ThreadId,
    complete: bool,
    shutdown_started: bool,
    shutdown_panic: Option<PanicPayload>,
    cancellation_span: Option<crate::observability::OperationSpan>,
    _not_send: PhantomData<Rc<()>>,
}

impl WorkerDriver {
    /// Creates a driver that polls commands and activated cleanups itself.
    ///
    /// Each pass polls only the commands that were woken and those it admits,
    /// each at most once and in admission order, after any that a pass that
    /// unwound did not reach. Then it polls only the cleanups that were woken,
    /// each at most once, and those woken from any one thread in wake order.
    /// Shutdown drops every command in admission order and polls every
    /// unfinished cleanup in registration order.
    pub fn new(command_capacity: usize) -> Result<(WorkerHandle, Self), WorkerCreateError> {
        Self::create(command_capacity, None)
    }

    /// Creates a driver that runs each command and activated cleanup as its
    /// own host task.
    ///
    /// The returned driver must itself be driven on the host's owner thread until
    /// shutdown completes. Command admission and cleanup ownership stay with the
    /// driver.
    pub fn with_host(
        command_capacity: usize,
        host: Host,
    ) -> Result<(WorkerHandle, Self), WorkerCreateError> {
        assert_eq!(current_id(), host.owner_thread());
        Self::create(command_capacity, Some(host))
    }

    fn create(
        command_capacity: usize,
        host: Option<Host>,
    ) -> Result<(WorkerHandle, Self), WorkerCreateError> {
        let owner_thread = current_id();
        let handle = WorkerHandle::new(command_capacity, owner_thread)?;
        let context = match &host {
            Some(host) => WorkerContext::with_host(handle.clone(), host.clone()),
            None => WorkerContext::new(handle.clone()),
        };
        Ok((
            handle.clone(),
            Self {
                handle,
                context,
                tasks: IdSlab::new(),
                next_command_id: 0,
                ready: Vec::new(),
                hosted_tasks: host.map(TaskGroup::with_host),
                intake: Vec::new(),
                owner_thread,
                complete: false,
                shutdown_started: false,
                shutdown_panic: None,
                cancellation_span: None,
                _not_send: PhantomData,
            },
        ))
    }

    pub fn handle(&self) -> &WorkerHandle {
        &self.handle
    }

    /// Borrows the owner-local context before transferring the driver to its host.
    pub fn context(&self) -> &WorkerContext {
        &self.context
    }

    pub fn owner_thread(&self) -> ThreadId {
        self.owner_thread
    }

    fn record_shutdown_panic(&mut self, panic: Option<PanicPayload>) {
        retain_first_panic(&mut self.shutdown_panic, panic);
    }

    fn start_shutdown(&mut self) {
        if self.shutdown_started {
            return;
        }
        self.shutdown_started = true;
        match catch_unwind(AssertUnwindSafe(|| {
            self.handle.shared.start_cancellation_span()
        })) {
            Ok(span) => self.cancellation_span = Some(span),
            Err(payload) => self.record_shutdown_panic(Some(payload)),
        }
        let queued = self.handle.shared.take_commands_for_shutdown();
        for command in queued {
            let result = catch_unwind(AssertUnwindSafe(|| drop(command)));
            self.record_shutdown_panic(result.err());
        }
        let commands = std::mem::take(&mut self.tasks).into_sorted();
        // Latched first, since dropping a command may wake a later one.
        for (_, command) in &commands {
            command.wake.node.queued.store(true, Ordering::Release);
        }
        for (_, command) in commands {
            let result = catch_unwind(AssertUnwindSafe(|| drop(command)));
            self.record_shutdown_panic(result.err());
        }
        // Discards the dropped commands' pending wakes, owner-thread ones too.
        self.context.take_owner_commands(&mut self.ready);
        self.ready = Vec::new();
        if let Some(tasks) = &mut self.hosted_tasks {
            tasks.abort_all();
            while let Some(completion) = tasks.try_join_next() {
                if let Err(error) = completion.result
                    && error != crate::task_group::TaskGroupError::TaskCancelled
                {
                    retain_first_panic(&mut self.shutdown_panic, Some(Box::new(error)));
                }
                completion.discard();
            }
        }
        let cleanup_panic = self.context.drain_cleanups();
        self.record_shutdown_panic(cleanup_panic);
    }

    fn finish_shutdown(&mut self) {
        if let Some(mut cancellation) = self.cancellation_span.take() {
            let outcome = if self.shutdown_panic.is_some() {
                TerminalOutcome::Failure
            } else {
                TerminalOutcome::Success
            };
            let result = catch_unwind(AssertUnwindSafe(|| cancellation.complete(outcome)));
            self.record_shutdown_panic(result.err());
        }
        let owner_panic = self.context.close_owner_ready();
        self.record_shutdown_panic(owner_panic);
        let close_panic = self.handle.shared.mark_closed();
        self.complete = true;
        self.record_shutdown_panic(close_panic);
        if let Some(payload) = self.shutdown_panic.take() {
            resume_unwind(payload);
        }
    }

    /// Publishes `pass` itself before completing, since completion may unwind.
    fn poll_shutdown(&mut self, context: &mut Context<'_>, pass: &mut PassStats) -> Poll<()> {
        self.start_shutdown();
        let cleanup = self.context.poll_cleanup_tasks(context, true);
        cleanup.add_to(pass);
        self.record_shutdown_panic(cleanup.panic);
        if !cleanup.complete {
            return Poll::Pending;
        }
        self.publish_pass(pass);
        self.finish_shutdown();
        Poll::Ready(())
    }

    fn publish_pass(&self, pass: &PassStats) {
        self.handle
            .shared
            .poll_counters()
            .record_pass(pass, self.hosted_tasks.is_none());
    }

    fn abort_and_close(&mut self) {
        if self.complete {
            return;
        }
        let preparation = catch_unwind(AssertUnwindSafe(|| self.start_shutdown()));
        self.record_shutdown_panic(preparation.err());
        let retirement = catch_unwind(AssertUnwindSafe(|| self.context.abort_cleanup_tasks()));
        self.record_shutdown_panic(match retirement {
            Ok(panic) => panic,
            Err(payload) => Some(payload),
        });
        self.finish_shutdown();
    }
}

impl WorkerDriver {
    fn poll_pass(&mut self, context: &mut Context<'_>, pass: &mut PassStats) -> Poll<()> {
        if self.handle.state() != WorkerState::Open {
            self.handle.shared.register_driver_waker(context.waker());
            return self.poll_shutdown(context, pass);
        }

        #[cfg(test)]
        crate::worker::run_driver_intake_hook(&self.handle);
        let carried = self.ready.len();
        self.handle
            .shared
            .take_open_commands(context.waker(), &mut self.intake, &mut self.ready);
        self.context.take_owner_commands(&mut self.ready);
        for command in self.intake.drain(..) {
            let task = command.into_command(self.context.clone());
            if let Some(tasks) = &mut self.hosted_tasks {
                tasks
                    .spawn_command(task)
                    .expect("open worker retains command admission");
            } else {
                let entry = ReadyEntry {
                    slot: self.tasks.vacant_slot(),
                    id: self.next_command_id,
                };
                self.next_command_id += 1;
                let wake = self.context.command_handle(entry);
                let task = Box::pin(task);
                self.tasks.insert(entry.id, DrivenCommand { task, wake });
                self.ready.push(entry);
            }
        }
        let mut failure = None;
        if let Some(tasks) = &mut self.hosted_tasks {
            while let Poll::Ready(Some(completion)) = tasks.poll_join_next(context) {
                if let Err(error) = completion.result {
                    failure.get_or_insert(error);
                }
                completion.discard();
            }
        }
        if let Some(error) = failure {
            self.record_shutdown_panic(Some(Box::new(error)));
            self.handle.begin_shutdown();
        }

        if self.handle.state() != WorkerState::Open {
            return self.poll_shutdown(context, pass);
        }

        let newest_first = |left: &ReadyEntry, right: &ReadyEntry| right.id.cmp(&left.id);
        let (unreached, added) = self.ready.split_at_mut(carried);
        unreached.sort_unstable_by(newest_first);
        added.sort_unstable_by(newest_first);
        self.ready.rotate_left(carried);
        while let Some(entry) = self.ready.pop() {
            // Out of the slab while polled, so a panic drops it as it unwinds.
            let Some(mut command) = self.tasks.remove(entry.slot, entry.id) else {
                continue;
            };
            command.wake.node.queued.swap(false, Ordering::SeqCst);
            pass.command_polls += 1;
            let mut command_context = Context::from_waker(&command.wake.waker);
            if command
                .task
                .as_mut()
                .poll(&mut command_context)
                .is_pending()
            {
                // The freed slot is reused first, so the entry stays valid.
                let slot = self.tasks.insert(entry.id, command);
                debug_assert_eq!(slot, entry.slot);
            }
        }

        let cleanup = self.context.poll_cleanup_tasks(context, false);
        cleanup.add_to(pass);
        pass.budget_exhausted = !tokio::task::coop::has_budget_remaining();
        if cleanup.panic.is_some() {
            self.record_shutdown_panic(cleanup.panic);
            let shutdown = catch_unwind(AssertUnwindSafe(|| self.handle.begin_shutdown()));
            self.record_shutdown_panic(shutdown.err());
        }

        if self.handle.state() != WorkerState::Open {
            self.poll_shutdown(context, pass)
        } else {
            Poll::Pending
        }
    }
}

impl Future for WorkerDriver {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        debug_assert_eq!(current_id(), self.owner_thread);
        if self.complete {
            return Poll::Ready(());
        }
        self.handle.shared.poll_counters().record_driver_poll();
        self.context.begin_woken_pass(context.waker());
        let mut pass = PassStats::default();
        let polled = match catch_unwind(AssertUnwindSafe(|| self.poll_pass(context, &mut pass))) {
            Ok(polled) => polled,
            Err(payload) => {
                // A command the pass did not reach, or an owner-thread wake
                // that it queued, still wakes the driver.
                let ended = catch_unwind(AssertUnwindSafe(|| {
                    if self.ready.is_empty() {
                        self.context.end_woken_pass(context.waker());
                    } else {
                        context.waker().wake_by_ref();
                    }
                }));
                if let Err(panic) = ended {
                    discard_panic(panic);
                }
                resume_unwind(payload);
            }
        };
        if polled.is_pending() {
            self.publish_pass(&pass);
            self.context.end_woken_pass(context.waker());
        }
        polled
    }
}

impl Drop for WorkerDriver {
    fn drop(&mut self) {
        debug_assert_eq!(current_id(), self.owner_thread);
        let unwinding = std::thread::panicking();
        let shutdown = catch_unwind(AssertUnwindSafe(|| self.handle.begin_shutdown()));
        self.record_shutdown_panic(shutdown.err());
        let retirement = catch_unwind(AssertUnwindSafe(|| self.abort_and_close()));
        self.record_shutdown_panic(retirement.err());
        if let Some(payload) = self.shutdown_panic.take() {
            if unwinding {
                discard_panic(payload);
            } else {
                resume_unwind(payload);
            }
        }
    }
}
