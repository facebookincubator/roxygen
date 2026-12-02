/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Tests for the bounded teardown of the workers that the last runtime drop, or a restart,
//! retires.

use std::future::Future;
use std::future::pending;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use roxygen_runtime::worker::ContainedPanicScope;
use roxygen_runtime::worker::WorkerContext;

use crate::ExplicitError;
use crate::ExplicitRuntime;
use crate::SlotState;
use crate::exchange::TestPause;
use crate::exchange_tests::support::HANG_GUARD;
use crate::exchange_tests::support::ReleaseOnDrop;
use crate::exchange_tests::support::block_on;
use crate::exchange_tests::support::config;
use crate::exchange_tests::support::eventually;
use crate::exchange_tests::support::live_threads;
use crate::exchange_tests::support::start;
use crate::exchange_tests::support::wait_until;
use crate::runtime::RuntimeHooks;
use crate::runtime::TeardownStep;

/// The teardown grace of the tests that run it out.
const GRACE: Duration = Duration::from_millis(500);

/// How far past its bound a teardown may end on a loaded host.
const SLACK: Duration = Duration::from_secs(1);

fn start_with_grace(workers: usize, prefix: &'static str, grace: Duration) -> ExplicitRuntime {
    let hooks = Arc::new(RuntimeHooks::default());
    *hooks.teardown_grace.lock().unwrap() = grace;
    ExplicitRuntime::start_with_hooks(config(workers, 64, prefix), hooks).expect("runtime starts")
}

/// Registers a cleanup task on the slot's worker that runs `work()` once the worker quiesces.
fn on_quiesce<F, Work>(runtime: &ExplicitRuntime, slot: usize, work: F)
where
    F: FnOnce() -> Work + Send + 'static,
    Work: Future<Output = ()> + 'static,
{
    let call = runtime
        .worker_handle(slot)
        .expect("published worker")
        .call(move |context| {
            let quiescing = context.quiescing();
            context
                .register_cleanup_task(async move {
                    quiescing.await;
                    work().await;
                })
                .expect("cleanup reserved")
                .activate()
                .expect("cleanup activated")
                .detach();
        })
        .expect("command admitted");
    block_on(call).expect("cleanup registered");
}

/// Registers a cleanup task on the slot's worker that, once the worker quiesces, waits for
/// `barrier`, which a test never releases before the teardown under test. Returns a flag that
/// the task sets when it is dropped.
fn hold_after_quiescing(
    runtime: &ExplicitRuntime,
    slot: usize,
    barrier: &TestPause,
) -> Arc<AtomicBool> {
    let dropped = Arc::new(AtomicBool::new(false));
    let guard = SetOnDrop(Arc::clone(&dropped));
    let barrier = barrier.clone();
    on_quiesce(runtime, slot, move || async move {
        let _guard = guard;
        barrier.pause().await;
    });
    dropped
}

struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Blocks the slot's worker thread until the returned sender is dropped.
fn block_worker(runtime: &ExplicitRuntime, slot: usize) -> mpsc::Sender<()> {
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (started_tx, started_rx) = mpsc::channel();
    runtime
        .worker_handle(slot)
        .expect("published worker")
        .submit(move |_| {
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(HANG_GUARD);
        })
        .expect("block admitted");
    started_rx.recv_timeout(HANG_GUARD).expect("block started");
    release_tx
}

/// A caller's waker that blocks the thread that wakes it until its pause is released.
struct HoldingWaker(TestPause);

impl Wake for HoldingWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.pause_blocking();
    }
}

/// A job run polled once, and the caller runtime that its deadline sleep is registered with.
/// The run drops first, so dropping the caller does not fire a timer that wakes the run's waker.
struct WaitingRun {
    _run: Pin<Box<dyn Future<Output = Result<(), ExplicitError>> + Send>>,
    _caller: tokio::runtime::Runtime,
}

/// Starts a job run on `slot`'s runner, which must be restarting, and polls it once with a
/// waker that holds whichever thread wakes it until `hold` is released.
fn wait_for_restart_holding_the_waker(
    runtime: &ExplicitRuntime,
    slot: usize,
    hold: &TestPause,
) -> WaitingRun {
    let runner = runtime.job_runner();
    assert_eq!(runner.slot(), slot);
    let mut run: Pin<Box<dyn Future<Output = Result<(), ExplicitError>> + Send>> =
        Box::pin(async move {
            runner
                .run(Instant::now() + HANG_GUARD * 3, |_| async {})
                .await
        });
    let caller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("caller runtime");
    let waker = Waker::from(Arc::new(HoldingWaker(hold.clone())));
    let poll = {
        let _entered = caller.enter();
        run.as_mut().poll(&mut Context::from_waker(&waker))
    };
    assert!(
        matches!(poll, Poll::Pending),
        "the run waits for the restart"
    );
    WaitingRun {
        _run: run,
        _caller: caller,
    }
}

/// Drops `runtime` on a helper thread and returns how long the drop took. If the drop has not
/// returned within the hang guard, releases `holds` before joining the helper, and then fails.
fn timed_drop(runtime: ExplicitRuntime, holds: &[&TestPause]) -> Duration {
    let started = Instant::now();
    let dropper = thread::spawn(move || {
        drop(runtime);
        started.elapsed()
    });
    let returned = eventually(|| dropper.is_finished());
    if !returned {
        holds.iter().for_each(|hold| hold.release());
    }
    let elapsed = dropper.join().expect("the drop does not panic");
    assert!(returned, "the drop did not return within the hang guard");
    elapsed
}

/// Drops a runtime on a helper thread. When dropped, it releases `holds` and joins the helper.
struct Dropper {
    thread: Option<JoinHandle<()>>,
    holds: Vec<TestPause>,
}

impl Dropper {
    fn start(runtime: ExplicitRuntime, holds: &[&TestPause]) -> Self {
        Self {
            thread: Some(thread::spawn(move || drop(runtime))),
            holds: holds.iter().copied().cloned().collect(),
        }
    }
}

impl Drop for Dropper {
    fn drop(&mut self) {
        self.holds.iter().for_each(TestPause::release);
        if let Some(thread) = self.thread.take() {
            let joined = thread.join();
            if !thread::panicking() {
                joined.expect("the drop does not panic");
            }
        }
    }
}

fn assert_within_grace(elapsed: Duration, grace: Duration, what: &str) {
    assert!(elapsed >= grace, "{what} took {elapsed:?}");
    assert!(elapsed < grace + SLACK, "{what} took {elapsed:?}");
}

#[test]
fn the_last_drop_tears_its_workers_down_concurrently() {
    // One after another, these four teardowns would take at least 2 s.
    let runtime = start(4, "tdc");
    let hooks = Arc::clone(runtime.hooks());
    let finished = Arc::new(AtomicUsize::new(0));
    for slot in 0..4 {
        let finished = Arc::clone(&finished);
        on_quiesce(&runtime, slot, move || async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            finished.fetch_add(1, Ordering::SeqCst);
        });
    }
    let started = Instant::now();
    drop(runtime);
    let elapsed = started.elapsed();
    assert_eq!(
        finished.load(Ordering::SeqCst),
        4,
        "every cleanup ran to its end"
    );
    assert!(
        elapsed < Duration::from_millis(1200),
        "the drop took {elapsed:?}"
    );
    let bounds = (0..4).map(TeardownStep::Bound);
    let joins = (0..4).map(TeardownStep::Join);
    assert_eq!(
        *hooks.teardown_steps.lock().unwrap(),
        bounds.chain(joins).collect::<Vec<_>>(),
        "every worker's teardown is bounded before any worker is joined"
    );
}

#[test]
fn the_last_drop_ends_every_stuck_teardown_at_one_deadline() {
    // A deadline per join, each taken when the previous join ended, would make this drop take
    // at least four graces.
    let runtime = start_with_grace(4, "tdg", GRACE);
    let barrier = TestPause::new();
    let _release = ReleaseOnDrop(barrier.clone());
    let dropped: Vec<_> = (0..4)
        .map(|slot| hold_after_quiescing(&runtime, slot, &barrier))
        .collect();
    let elapsed = timed_drop(runtime, &[&barrier]);
    assert_eq!(barrier.reached(), 4, "every cleanup was held");
    assert_within_grace(elapsed, GRACE, "the drop");
    wait_until("each held cleanup's drop", || {
        dropped.iter().all(|dropped| dropped.load(Ordering::SeqCst))
    });
    wait_until("the worker threads' exit", || live_threads("tdg") == 0);
}

/// Holds slot `stuck`'s cleanup forever, and a run that waits for slot `waiting`'s held restart
/// with a waker that holds the thread that wakes it. The last drop's shutdown flag wakes that run
/// on the dropping thread, and the stuck cleanup must still end at the drop's deadline.
fn assert_the_last_drop_bounds_every_worker_before_it_wakes_a_caller(
    stuck: usize,
    waiting: usize,
    prefix: &'static str,
) {
    let runtime = start_with_grace(2, prefix, GRACE);
    let barrier = TestPause::new();
    let _release_barrier = ReleaseOnDrop(barrier.clone());
    let dropped = hold_after_quiescing(&runtime, stuck, &barrier);
    let spawn = TestPause::new();
    let _release_spawn = ReleaseOnDrop(spawn.clone());
    *runtime.hooks().spawn_pause.lock().unwrap() = Some(spawn.clone());
    runtime
        .worker_handle(waiting)
        .expect("published worker")
        .begin_shutdown();
    for slot in 0..waiting {
        assert_eq!(runtime.job_runner().slot(), slot);
    }
    let hold = TestPause::new();
    let _release_hold = ReleaseOnDrop(hold.clone());
    let run = wait_for_restart_holding_the_waker(&runtime, waiting, &hold);
    spawn.wait_reached(1);

    let started = Instant::now();
    let dropper = Dropper::start(runtime, &[&hold, &spawn, &barrier]);
    hold.wait_reached(1);
    wait_until("the held cleanup's drop at the drop's deadline", || {
        dropped.load(Ordering::SeqCst)
    });
    let elapsed = started.elapsed();
    assert_eq!(barrier.reached(), 1, "the cleanup was held");
    assert_within_grace(elapsed, GRACE, "cutting the cleanup");
    assert_eq!(
        hold.reached(),
        1,
        "the waker still holds the dropping thread"
    );
    hold.release();
    spawn.release();
    drop(dropper);
    drop(run);
    wait_until("every thread's exit", || live_threads(prefix) == 0);
}

#[test]
fn the_last_drop_bounds_an_earlier_slots_worker_before_it_wakes_a_later_slots_caller() {
    assert_the_last_drop_bounds_every_worker_before_it_wakes_a_caller(0, 1, "tdw");
}

#[test]
fn the_last_drop_bounds_a_later_slots_worker_before_it_wakes_an_earlier_slots_caller() {
    assert_the_last_drop_bounds_every_worker_before_it_wakes_a_caller(1, 0, "tdv");
}

#[test]
fn a_last_drop_on_a_workers_own_thread_ends_another_slots_stuck_teardown_at_its_deadline() {
    // A job on slot 0 drops the last runtime clone on slot 0's owner thread, which the drop
    // does not join, while slot 1's cleanup never ends.
    let runtime = start_with_grace(2, "tdo", GRACE);
    let barrier = TestPause::new();
    let _release = ReleaseOnDrop(barrier.clone());
    let dropped = hold_after_quiescing(&runtime, 1, &barrier);
    let runner = runtime.job_runner();
    assert_eq!(runner.slot(), 0);
    let (elapsed_tx, elapsed) = mpsc::channel();
    let caller = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("caller runtime");
    let run = caller.spawn(async move {
        runner
            .run(Instant::now() + HANG_GUARD * 3, move |_| async move {
                let started = Instant::now();
                drop(runtime);
                let _ = elapsed_tx.send(started.elapsed());
            })
            .await
    });
    let elapsed = elapsed
        .recv_timeout(HANG_GUARD)
        .expect("the drop on the worker's thread returns");
    assert_within_grace(elapsed, GRACE, "the drop");
    assert_eq!(barrier.reached(), 1, "the cleanup was held");
    wait_until("slot 1's held cleanup's drop", || {
        dropped.load(Ordering::SeqCst)
    });
    let _ = caller.block_on(run).expect("run task");
    wait_until("every thread's exit", || live_threads("tdo") == 0);
}

#[test]
fn the_last_drop_bounds_a_retiring_worker_and_its_restart_by_its_own_deadline() {
    // The restart publishes and wakes a run with a waker that holds the restart thread before
    // the restart joins the old worker, whose cleanup never ends.
    let runtime = start_with_grace(1, "tdp", GRACE);
    let barrier = TestPause::new();
    let _release_barrier = ReleaseOnDrop(barrier.clone());
    let dropped = hold_after_quiescing(&runtime, 0, &barrier);
    let spawn = TestPause::new();
    let _release_spawn = ReleaseOnDrop(spawn.clone());
    *runtime.hooks().spawn_pause.lock().unwrap() = Some(spawn.clone());
    runtime
        .worker_handle(0)
        .expect("published worker")
        .begin_shutdown();
    let hold = TestPause::new();
    let _release_hold = ReleaseOnDrop(hold.clone());
    let run = wait_for_restart_holding_the_waker(&runtime, 0, &hold);
    spawn.release();
    hold.wait_reached(1);

    let elapsed = timed_drop(runtime, &[&hold, &barrier]);
    assert_within_grace(elapsed, GRACE, "the drop");
    wait_until("the old worker's held cleanup's drop", || {
        dropped.load(Ordering::SeqCst)
    });
    assert_eq!(barrier.reached(), 1, "the cleanup was held");
    assert_eq!(
        hold.reached(),
        1,
        "the waker still holds the restart thread"
    );
    hold.release();
    drop(run);
    wait_until("every thread's exit", || live_threads("tdp") == 0);
}

#[test]
fn a_restart_that_publishes_during_the_last_drop_bounds_its_old_worker_by_the_drops_deadline() {
    // The drop is held after it bounds slot 0's worker, and slot 1's restart publishes before the
    // drop reaches slot 1. A long grace keeps a cut at the drop's past deadline apart from one a
    // grace after the publication on a loaded host.
    const LONG_GRACE: Duration = Duration::from_secs(2);
    let runtime = start_with_grace(2, "tdl", LONG_GRACE);
    let barrier = TestPause::new();
    let _release_barrier = ReleaseOnDrop(barrier.clone());
    let dropped = hold_after_quiescing(&runtime, 1, &barrier);
    let spawn = TestPause::new();
    let _release_spawn = ReleaseOnDrop(spawn.clone());
    *runtime.hooks().spawn_pause.lock().unwrap() = Some(spawn.clone());
    runtime
        .worker_handle(1)
        .expect("published worker")
        .begin_shutdown();
    assert!(!runtime.is_healthy(), "the query admits slot 1's restart");
    spawn.wait_reached(1);
    let bound = TestPause::new();
    let _release_bound = ReleaseOnDrop(bound.clone());
    *runtime.hooks().teardown_bound_pause.lock().unwrap() = Some(bound.clone());

    let dropper = Dropper::start(runtime, &[&bound, &spawn, &barrier]);
    bound.wait_reached(1);
    // The drop's deadline passes while it is held before slot 1.
    thread::sleep(LONG_GRACE);
    let released = Instant::now();
    spawn.release();
    wait_until("slot 1's old worker's held cleanup's drop", || {
        dropped.load(Ordering::SeqCst)
    });
    let cut = released.elapsed();
    assert!(
        cut < LONG_GRACE / 2,
        "the cleanup ran {cut:?} past the publication"
    );
    assert_eq!(bound.reached(), 1, "the drop is still held before slot 1");
    bound.release();
    drop(dropper);
    wait_until("every thread's exit", || live_threads("tdl") == 0);
}

#[test]
fn the_last_drop_stops_waiting_for_a_stalled_restart_at_its_deadline() {
    let runtime = start_with_grace(1, "tds", GRACE);
    let spawn = TestPause::new();
    let _release = ReleaseOnDrop(spawn.clone());
    *runtime.hooks().spawn_pause.lock().unwrap() = Some(spawn.clone());
    runtime
        .worker_handle(0)
        .expect("published worker")
        .begin_shutdown();
    assert!(!runtime.is_healthy(), "the query admits a restart");
    spawn.wait_reached(1);
    let elapsed = timed_drop(runtime, &[&spawn]);
    assert_within_grace(elapsed, GRACE, "the drop");
    // The restart finds the shutdown flag, drops the worker it started and exits.
    spawn.release();
    wait_until("the restart thread's exit", || live_threads("tds") == 0);
}

#[test]
fn a_restart_stops_joining_an_old_worker_whose_cleanup_never_ends_at_the_grace() {
    let runtime = start_with_grace(1, "tdr", GRACE);
    let barrier = TestPause::new();
    let _release = ReleaseOnDrop(barrier.clone());
    let dropped = hold_after_quiescing(&runtime, 0, &barrier);
    let started = Instant::now();
    runtime
        .worker_handle(0)
        .expect("published worker")
        .begin_shutdown();
    assert!(!runtime.is_healthy(), "the query admits a restart");
    wait_until("the restart's join of the old worker", || {
        runtime.stats().restarts_joining == 1
    });
    assert!(runtime.is_healthy(), "the restart published a new worker");
    wait_until("the end of that join", || {
        runtime.stats().restarts_joining == 0
    });
    let elapsed = started.elapsed();
    assert_eq!(barrier.reached(), 1, "the cleanup was held");
    assert!(
        dropped.load(Ordering::SeqCst),
        "the held cleanup was dropped"
    );
    assert_within_grace(elapsed, GRACE, "the join");
}

#[test]
fn an_old_worker_thread_that_outlives_its_grace_keeps_its_slot_capped() {
    const WINDOW: Duration = Duration::from_millis(300);
    let mut capped = config(1, 8, "tdk");
    capped.max_restarts_per_minute = 1;
    let hooks = Arc::new(RuntimeHooks::default());
    *hooks.cap_window.lock().unwrap() = WINDOW;
    *hooks.teardown_grace.lock().unwrap() = GRACE;
    let runtime = ExplicitRuntime::start_with_hooks(capped, hooks).expect("runtime starts");
    let release = block_worker(&runtime, 0);
    runtime
        .worker_handle(0)
        .expect("published worker")
        .begin_shutdown();
    assert!(!runtime.is_healthy(), "the query admits a restart");
    wait_until("the restart's publication", || runtime.is_healthy());
    thread::sleep(WINDOW.max(GRACE) + Duration::from_millis(300));

    // Both the window and the old worker's grace have passed, but its thread has not finished.
    runtime
        .worker_handle(0)
        .expect("published worker")
        .begin_shutdown();
    assert_eq!(runtime.slot_state(0), SlotState::Capped);
    assert_eq!(runtime.stats().restarts_joining, 1);
    drop(release);
    wait_until("the old worker's thread to finish", || {
        runtime.stats().restarts_joining == 0
    });
    assert_eq!(runtime.slot_state(0), SlotState::Closed);
    assert!(!runtime.is_healthy(), "the query admits a restart");
    wait_until("the second restart's publication", || runtime.is_healthy());
    assert_eq!(runtime.stats().restarts, 2);
}

/// Records a contained panic as it is dropped, between two waits on the test.
struct RecordsWhenDropped {
    worker: WorkerContext,
    entered: mpsc::Sender<()>,
    record: mpsc::Receiver<()>,
    recorded: mpsc::Sender<()>,
    finish: mpsc::Receiver<()>,
}

impl Drop for RecordsWhenDropped {
    fn drop(&mut self) {
        let _ = self.entered.send(());
        let _ = self.record.recv_timeout(HANG_GUARD);
        self.worker
            .record_contained_panic(ContainedPanicScope::Driver, "test", None, &"injected");
        let _ = self.recorded.send(());
        let _ = self.finish.recv_timeout(HANG_GUARD);
    }
}

#[test]
fn a_panic_that_an_old_worker_contains_after_its_grace_is_counted() {
    let runtime = start_with_grace(1, "tdn", GRACE);
    let (entered_tx, entered) = mpsc::channel();
    let (record, record_rx) = mpsc::channel();
    let (recorded_tx, recorded) = mpsc::channel();
    let (finish, finish_rx) = mpsc::channel();
    let call = runtime
        .worker_handle(0)
        .expect("published worker")
        .call(move |context| {
            let guard = RecordsWhenDropped {
                worker: context.clone(),
                entered: entered_tx,
                record: record_rx,
                recorded: recorded_tx,
                finish: finish_rx,
            };
            context
                .register_cleanup_task(async move {
                    let _guard = guard;
                    pending::<()>().await;
                })
                .expect("cleanup reserved")
                .activate()
                .expect("cleanup activated")
                .detach();
        })
        .expect("command admitted");
    block_on(call).expect("cleanup registered");
    runtime
        .worker_handle(0)
        .expect("published worker")
        .begin_shutdown();
    assert!(!runtime.is_healthy(), "the query admits a restart");
    entered
        .recv_timeout(HANG_GUARD)
        .expect("the old worker drops its cleanup at the grace");
    // The restart's join of the old worker ended at the grace too; the panic comes after it.
    thread::sleep(Duration::from_millis(100));
    record.send(()).expect("the cleanup waits to record");
    recorded
        .recv_timeout(HANG_GUARD)
        .expect("the panic recorded");
    assert_eq!(runtime.stats().contained_panics, 1);
    assert_eq!(runtime.stats().restarts_joining, 1);
    finish.send(()).expect("the cleanup waits to finish");
    wait_until("the old worker's thread to finish", || {
        runtime.stats().restarts_joining == 0
    });
    assert_eq!(runtime.stats().contained_panics, 1);
}
