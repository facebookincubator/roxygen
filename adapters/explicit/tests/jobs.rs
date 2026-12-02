/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Tests for `JobRunner`: caller jobs on a pinned slot, under the admission, restart, deadline,
//! cancellation and panic handling that sends use.

use std::future::Future;
use std::future::pending;
use std::future::poll_fn;
use std::future::ready;
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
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
use std::time::Duration;
use std::time::Instant;

use futures::channel::oneshot;
use roxygen_runtime::cancellation::CancellationToken;

use crate::ErrorKind;
use crate::ExplicitError;
use crate::ExplicitRuntime;
use crate::JobContext;
use crate::JobRunner;
use crate::Phase;
use crate::SlotState;
use crate::exchange::TestPause;
use crate::exchange_tests::support::HANG_GUARD;
use crate::exchange_tests::support::ReleaseOnDrop;
use crate::exchange_tests::support::TestServer;
use crate::exchange_tests::support::block_on;
use crate::exchange_tests::support::config;
use crate::exchange_tests::support::plain_target;
use crate::exchange_tests::support::request;
use crate::exchange_tests::support::start;
use crate::exchange_tests::support::wait_until;
use crate::runtime::ExplicitRuntimeConfig;

fn in_a_while() -> Instant {
    Instant::now() + HANG_GUARD
}

fn caller() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("caller runtime")
}

fn force_close(runtime: &ExplicitRuntime, slot: usize) {
    runtime
        .worker_handle(slot)
        .expect("published worker")
        .begin_shutdown();
}

/// Blocks the slot's worker thread until the returned sender is dropped.
fn hold_worker(runtime: &ExplicitRuntime, slot: usize) -> mpsc::Sender<()> {
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (started_tx, started_rx) = mpsc::channel();
    runtime
        .worker_handle(slot)
        .expect("published worker")
        .submit(move |_| {
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(HANG_GUARD);
        })
        .expect("hold admitted");
    started_rx.recv_timeout(HANG_GUARD).expect("hold started");
    release_tx
}

/// Spawns `work` as a co-hosted task inside its worker's scope.
fn spawn_cohosted<F, T>(runtime: &ExplicitRuntime, work: F) -> tokio::task::JoinHandle<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let executor = block_on(runtime.cohost_executor().unwrap()).unwrap();
    let local = executor.clone();
    let _entered = executor.enter();
    tokio::spawn(async move { local.scope(work).await })
}

fn sleep_past(deadline: Instant) {
    while Instant::now() <= deadline {
        thread::sleep(deadline.saturating_duration_since(Instant::now()));
    }
}

async fn poll_once<F: Future + ?Sized>(mut work: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(work.as_mut().poll(context))).await
}

/// A job that only records that it ran.
fn flagged(
    ran: &Arc<AtomicBool>,
) -> impl FnOnce(JobContext) -> std::future::Ready<()> + Send + use<> {
    let ran = Arc::clone(ran);
    move |_| {
        ran.store(true, Ordering::SeqCst);
        ready(())
    }
}

async fn cancelled(token: &CancellationToken) {
    let mut registration = token.wake_registration();
    poll_fn(|context| {
        if registration.update_waker(context.waker()) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

#[derive(Default)]
struct WakeFlag(AtomicBool);

impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn summary(error: &ExplicitError) -> (Phase, ErrorKind, bool) {
    (error.phase, error.kind, error.reached_wire)
}

/// Counts its drops into `drops`. With `panics`, the drop then panics unless the thread is
/// already unwinding.
#[derive(Debug)]
struct DropProbe {
    drops: Arc<AtomicUsize>,
    panics: bool,
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        if self.panics && !thread::panicking() {
            panic!("injected panic in a drop");
        }
    }
}

fn probe(drops: &Arc<AtomicUsize>, panics: bool) -> DropProbe {
    DropProbe {
        drops: Arc::clone(drops),
        panics,
    }
}

/// A job whose closure captures a value that panics when dropped.
fn panicking_capture(
    drops: &Arc<AtomicUsize>,
) -> impl FnOnce(JobContext) -> std::future::Ready<()> + Send + use<> {
    let capture = probe(drops, true);
    move |_| {
        drop(capture);
        ready(())
    }
}

/// A future that is ready with its output at its first poll and panics when dropped.
struct PanicsWhenDropped<Output>(Option<Output>);

impl<Output: Unpin> Future for PanicsWhenDropped<Output> {
    type Output = Output;

    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Output> {
        Poll::Ready(self.0.take().expect("polled once"))
    }
}

impl<Output> Drop for PanicsWhenDropped<Output> {
    fn drop(&mut self) {
        if !thread::panicking() {
            panic!("injected panic dropping the job's future");
        }
    }
}

/// A future that is ready at its first poll. Its drop signals `dropping` and then waits for
/// `release` to send or drop.
struct WaitsWhenDropped {
    dropping: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}

impl Future for WaitsWhenDropped {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }
}

impl Drop for WaitsWhenDropped {
    fn drop(&mut self) {
        let _ = self.dropping.send(());
        let _ = self.release.recv_timeout(HANG_GUARD);
    }
}

#[test]
fn a_job_returns_its_output_from_its_slots_owner_thread() {
    let runtime = start(2, "job-output");
    let runner = runtime.job_runner();
    let owner = runtime
        .worker_handle(runner.slot())
        .expect("published worker")
        .owner_thread();
    let deadline = in_a_while();
    let output = block_on(runner.run(deadline, |job| async move {
        // The job's future does not have to be Send.
        let value = Rc::new(7);
        tokio::task::yield_now().await;
        (
            job.worker.owner_thread(),
            thread::current().id(),
            job.deadline,
            *value,
        )
    }))
    .expect("job output");
    assert_eq!(output, (owner, owner, deadline, 7));
    let stats = runtime.stats();
    assert_eq!(
        (stats.sends, stats.sends_in_flight, stats.queued_us.count),
        (0, 0, 0),
        "a job is not a send and does not record a timing histogram"
    );
}

#[test]
fn job_runners_and_their_runs_are_send() {
    fn send<Value: Send>(_: &Value) {}
    fn send_sync<Value: Send + Sync + 'static>() {}
    send_sync::<JobRunner>();
    let runtime = start(1, "job-send");
    let runner = runtime.job_runner();
    let run = runner.run(in_a_while(), |_| async {
        let local = Rc::new(());
        tokio::task::yield_now().await;
        drop(local);
    });
    send(&run);
}

#[test]
fn job_runners_pin_slots_as_clients_do() {
    let runtime = start(3, "job-pin");
    let target = plain_target("127.0.0.1:1".parse().unwrap());
    let slots = [
        runtime.job_runner().slot(),
        runtime.client(target).slot(),
        runtime.job_runner().slot(),
        runtime.job_runner().slot(),
    ];
    assert_eq!(
        slots,
        [0, 1, 2, 0],
        "runners and clients share one round robin"
    );
}

#[test]
fn a_cohost_scope_pins_its_job_runners_to_its_worker() {
    let runtime = start(2, "job-cohost");
    let slots: Vec<_> = (0..4)
        .map(|_| {
            let local = runtime.clone();
            block_on(spawn_cohosted(&runtime, async move {
                let owner = thread::current().id();
                let runner = local.job_runner();
                let slot = runner.slot();
                assert_eq!(local.worker_handle(slot).unwrap().owner_thread(), owner);
                let ran_on = runner
                    .run(in_a_while(), |_| async { thread::current().id() })
                    .await
                    .expect("job output");
                assert_eq!(ran_on, owner);
                slot
            }))
            .unwrap()
        })
        .collect();
    assert_eq!(slots, [0, 1, 0, 1]);
}

#[test]
fn jobs_and_sends_share_max_sends_in_flight() {
    let runtime = ExplicitRuntime::start(ExplicitRuntimeConfig {
        max_sends_in_flight: NonZeroUsize::new(2).unwrap(),
        ..config(1, 8, "job-bound")
    })
    .expect("runtime");
    let caller = caller();
    let (started_tx, started) = mpsc::channel();
    let parked: Vec<_> = (0..2)
        .map(|_| {
            let (release, released) = oneshot::channel::<()>();
            let started_tx = started_tx.clone();
            let runner = runtime.job_runner();
            let run = caller.spawn(async move {
                runner
                    .run(in_a_while(), move |_| async move {
                        let _ = started_tx.send(());
                        let _ = released.await;
                    })
                    .await
            });
            (release, run)
        })
        .collect();
    for _ in 0..2 {
        started
            .recv_timeout(HANG_GUARD)
            .expect("a parked job started");
    }
    assert_eq!(runtime.stats().sends_in_flight, 2);

    let ran = Arc::new(AtomicBool::new(false));
    let error = caller
        .block_on(runtime.job_runner().run(in_a_while(), flagged(&ran)))
        .expect_err("in-flight bound");
    assert_eq!(
        (error.phase, error.kind, error.reached_wire, &*error.detail),
        (
            Phase::Submit,
            ErrorKind::Overloaded,
            false,
            "the slot's sends in flight are at max_sends_in_flight"
        )
    );
    let mut client = runtime.client(plain_target("127.0.0.1:1".parse().unwrap()));
    let error = caller
        .block_on(client.send(request("localhost", "/", HANG_GUARD)))
        .expect_err("a send meets the same bound");
    assert_eq!(error.kind, ErrorKind::Overloaded);
    assert_eq!(runtime.stats().overloads, 2);

    for (release, run) in parked {
        let _ = release.send(());
        caller.block_on(run).expect("run task").expect("parked job");
    }
    assert!(!ran.load(Ordering::SeqCst));
    assert_eq!(runtime.stats().sends_in_flight, 0);
}

#[test]
fn a_full_command_queue_overloads_a_job() {
    let runtime = ExplicitRuntime::start(config(1, 1, "job-queue")).expect("runtime");
    let release = hold_worker(&runtime, 0);
    runtime
        .worker_handle(0)
        .expect("published worker")
        .submit(|_| {})
        .expect("filler admitted");
    let ran = Arc::new(AtomicBool::new(false));
    let error =
        block_on(runtime.job_runner().run(in_a_while(), flagged(&ran))).expect_err("queue full");
    assert_eq!(
        (error.phase, error.kind, error.reached_wire, &*error.detail),
        (
            Phase::Submit,
            ErrorKind::Overloaded,
            false,
            "the worker's command queue is full"
        )
    );
    let stats = runtime.stats();
    assert_eq!((stats.overloads, stats.sends_in_flight), (1, 0));
    drop(release);
    assert!(!ran.load(Ordering::SeqCst));
}

#[test]
fn a_job_whose_deadline_passes_in_the_queue_times_out_without_running() {
    let runtime = start(1, "job-late");
    let runner = runtime.job_runner();
    let ran = Arc::new(AtomicBool::new(false));
    let budget = Duration::from_millis(200);
    let release = hold_worker(&runtime, 0);
    let error = block_on(runner.run(Instant::now() + budget, flagged(&ran)))
        .expect_err("expired in the queue");
    assert_eq!(
        (error.phase, error.kind, error.code, error.reached_wire),
        (Phase::Submit, ErrorKind::Timeout, None, false)
    );
    assert!(error.timings.queued >= budget / 2, "{:?}", error.timings);
    drop(release);
    wait_until("the claimed job's command to finish", || {
        ran.load(Ordering::SeqCst) || !runtime.hooks().job_errors.lock().unwrap().is_empty()
    });
    assert!(!ran.load(Ordering::SeqCst));
    assert_eq!(runtime.stats().queued_us.count, 0);
}

#[test]
fn a_cohosted_job_whose_deadline_passes_before_it_starts_times_out_without_running() {
    let runtime = start(1, "job-late-cohost");
    let local = runtime.clone();
    let ran = Arc::new(AtomicBool::new(false));
    let job = flagged(&ran);
    let job_ran = Arc::clone(&ran);
    let budget = Duration::from_millis(200);
    let error = block_on(spawn_cohosted(&runtime, async move {
        let hooks = Arc::clone(local.hooks());
        let runner = local.job_runner();
        let deadline = Instant::now() + budget;
        let mut run = pin!(runner.run(deadline, job));
        assert!(poll_once(run.as_mut()).await.is_pending());
        // The worker's thread stays in this task, so the job cannot start before its deadline.
        sleep_past(deadline);
        // The worker then starts the job, which fails its deadline check before running it.
        while hooks.job_errors.lock().unwrap().is_empty() && !job_ran.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        let error = run.await.expect_err("expired before it started");
        assert_eq!(
            hooks.caller_sleeps.load(Ordering::SeqCst),
            0,
            "a run polled only on its worker's thread"
        );
        error
    }))
    .unwrap();
    assert_eq!(
        (error.phase, error.kind, error.code, error.reached_wire),
        (Phase::Submit, ErrorKind::Timeout, None, false)
    );
    assert!(error.timings.queued >= budget / 2, "{:?}", error.timings);
    assert!(!ran.load(Ordering::SeqCst));
    assert_eq!(runtime.slot_state(0), SlotState::Open);
    let stats = runtime.stats();
    assert_eq!((stats.queued_us.count, stats.panics), (0, 0));
}

#[test]
fn a_started_job_that_outlives_its_deadline_returns_its_output() {
    let runtime = start(1, "job-overrun");
    let runner = runtime.job_runner();
    let caller = caller();
    let deadline = Instant::now() + Duration::from_millis(100);
    let output = caller
        .block_on(runner.run(deadline, move |job| async move {
            let overrun = job.deadline + Duration::from_millis(100);
            job.worker.host().sleep_until(overrun).await;
            7
        }))
        .expect("a started job enforces its deadline itself");
    assert_eq!(output, 7);
    assert!(Instant::now() > deadline);
    assert_eq!(
        runtime.hooks().caller_sleeps.load(Ordering::SeqCst),
        1,
        "the run armed its deadline sleep"
    );
}

#[test]
fn a_started_jobs_context_reports_its_queue_delay() {
    let runtime = start(1, "job-queued");
    let caller = caller();
    let release = hold_worker(&runtime, 0);
    let runner = runtime.job_runner();
    let before_run = Instant::now();
    let run = caller.spawn(async move { runner.run(in_a_while(), |job| ready(job.queued)).await });
    wait_until("the job to queue", || {
        runtime.worker_handle(0).unwrap().queued_commands() == 1
    });
    let held = Duration::from_millis(100);
    thread::sleep(held);
    drop(release);
    let queued = caller.block_on(run).expect("run task").expect("job output");
    assert!(
        queued >= held && queued <= before_run.elapsed(),
        "{queued:?}"
    );
}

#[test]
fn a_job_panic_fails_as_panicked_and_its_worker_keeps_serving() {
    let runtime = start(1, "job-panic");
    let runner = runtime.job_runner();

    let error = block_on(runner.run(in_a_while(), |_| -> std::future::Ready<()> {
        panic!("injected panic building the job")
    }))
    .expect_err("panic");
    assert_eq!(
        summary(&error),
        (Phase::Connect, ErrorKind::Panicked, false)
    );
    assert_eq!(
        &*error.detail,
        "the job panicked on its worker: injected panic building the job"
    );
    let error = block_on(runner.run(in_a_while(), |_| -> std::future::Ready<()> {
        std::panic::panic_any(7_u32)
    }))
    .expect_err("panic");
    assert_eq!(&*error.detail, "the job panicked on its worker");

    for reached in [false, true] {
        let error = block_on(runner.run(in_a_while(), move |job| async move {
            if reached {
                job.reached_wire();
            }
            tokio::task::yield_now().await;
            panic!("injected panic in the job");
        }))
        .expect_err("panic");
        let phase = if reached { Phase::Read } else { Phase::Connect };
        assert_eq!(
            summary(&error),
            (phase, ErrorKind::Panicked, reached),
            "reached: {reached}"
        );
    }

    assert_eq!(runtime.stats().panics, 4);
    assert_eq!(runtime.slot_state(0), SlotState::Open);
    assert_eq!(block_on(runner.run(in_a_while(), |_| ready(1))).unwrap(), 1);
    assert_eq!(runtime.stats().restarts, 0);
}

#[test]
fn a_ready_job_future_that_panics_when_dropped_does_not_leak_its_output() {
    let runtime = start(1, "job-future-drop");
    let drops = Arc::new(AtomicUsize::new(0));
    let output = probe(&drops, false);
    let error = block_on(
        runtime
            .job_runner()
            .run(in_a_while(), move |_| PanicsWhenDropped(Some(output))),
    )
    .expect_err("the future's drop panicked");
    assert_eq!(
        summary(&error),
        (Phase::Connect, ErrorKind::Panicked, false)
    );
    assert_eq!(
        &*error.detail,
        "the job panicked on its worker: injected panic dropping the job's future"
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1, "the output drops once");
    assert_eq!(runtime.stats().panics, 1);
    assert_eq!(runtime.slot_state(0), SlotState::Open);
}

#[test]
fn an_abandoned_jobs_output_that_panics_when_dropped_leaves_the_worker_serving() {
    let runtime = start(1, "job-output-drop");
    let caller = caller();
    // A send stays in flight on the worker until the server answers.
    let answer = TestPause::new();
    let mut server = {
        let answer = answer.clone();
        TestServer::plain(move |mut conn| {
            conn.read_request();
            answer.pause_blocking();
            let _ = conn.write(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
            conn.sees_close(HANG_GUARD);
        })
    };
    server.release_on_drop(answer.clone());
    let mut client = runtime.client(plain_target(server.address));
    let send =
        caller.spawn(async move { client.send(request("localhost", "/", HANG_GUARD)).await });
    answer.wait_reached(1);

    // The run is dropped while its job runs, and the job then returns a value that panics when
    // dropped.
    let drops = Arc::new(AtomicUsize::new(0));
    let output = probe(&drops, true);
    let (started_tx, started) = mpsc::channel();
    let (release, released) = oneshot::channel::<()>();
    let runner = runtime.job_runner();
    let run = caller.spawn(async move {
        runner
            .run(in_a_while(), move |_| async move {
                let _ = started_tx.send(());
                let _ = released.await;
                output
            })
            .await
    });
    started.recv_timeout(HANG_GUARD).expect("the job started");
    run.abort();
    assert!(caller.block_on(run).expect_err("aborted").is_cancelled());
    let _ = release.send(());
    wait_until("the abandoned output to drop", || {
        drops.load(Ordering::SeqCst) == 1
    });

    answer.release();
    let response = caller
        .block_on(send)
        .expect("send task")
        .expect("the send outlives the panic");
    assert_eq!(response.status, 200);
    wait_until("the panic to count", || runtime.stats().panics == 1);
    assert_eq!(runtime.slot_state(0), SlotState::Open);
    assert_eq!(runtime.stats().restarts, 0);
    assert_eq!(
        block_on(runtime.job_runner().run(in_a_while(), |_| ready(1))).unwrap(),
        1
    );
}

#[test]
fn dropping_a_run_cancels_its_unfinished_jobs_token() {
    let runtime = start(1, "job-cancel");
    let runner = runtime.job_runner();
    let (started_tx, started) = mpsc::channel();
    let (cancelled_tx, saw_cancel) = mpsc::channel();
    block_on(async {
        let run = tokio::spawn(async move {
            runner
                .run(in_a_while(), move |job| async move {
                    let _ = started_tx.send(());
                    cancelled(&job.cancellation).await;
                    let _ = cancelled_tx.send(());
                })
                .await
        });
        tokio::task::spawn_blocking(move || started.recv_timeout(HANG_GUARD))
            .await
            .expect("blocking wait")
            .expect("the job started");
        run.abort();
        assert!(run.await.expect_err("aborted").is_cancelled());
    });
    saw_cancel
        .recv_timeout(HANG_GUARD)
        .expect("the job saw its token cancelled");
    wait_until("the run's admission to end", || {
        runtime.stats().sends_in_flight == 0
    });
    assert_eq!(runtime.stats().caller_cancellations, 1);

    // A run dropped after its job finished, with its output not yet taken, leaves the token alone.
    let runner = runtime.job_runner();
    let (token_tx, token) = mpsc::channel();
    let (release, released) = oneshot::channel::<()>();
    let caller = caller();
    let mut run = Box::pin(runner.run(in_a_while(), move |job| async move {
        let _ = token_tx.send(job.cancellation.clone());
        let _ = released.await;
    }));
    let woken = Arc::new(WakeFlag::default());
    let poll = {
        let _entered = caller.enter();
        run.as_mut()
            .poll(&mut Context::from_waker(&Waker::from(Arc::clone(&woken))))
    };
    // The job does not return until its release, so the first poll is pending.
    assert!(poll.is_pending());
    let token = token.recv_timeout(HANG_GUARD).expect("the job ran");
    let _ = release.send(());
    wait_until("the job's output to arrive", || {
        woken.0.load(Ordering::SeqCst)
    });
    drop(run);
    assert!(!token.is_cancellation_requested());
    assert_eq!(runtime.stats().caller_cancellations, 1);
}

#[test]
fn a_run_dropped_while_its_returned_jobs_future_drops_leaves_the_token_alone() {
    let runtime = start(1, "job-returned-drop");
    let runner = runtime.job_runner();
    let caller = caller();
    let (token_tx, token) = mpsc::channel();
    let (dropping_tx, dropping) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let mut run = Box::pin(runner.run(in_a_while(), move |job| {
        let _ = token_tx.send(job.cancellation.clone());
        WaitsWhenDropped {
            dropping: dropping_tx,
            release: release_rx,
        }
    }));
    let poll = {
        let _entered = caller.enter();
        run.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    };
    // The worker holds the job's result until the future's drop is released.
    assert!(poll.is_pending());
    let token = token.recv_timeout(HANG_GUARD).expect("the job ran");
    dropping
        .recv_timeout(HANG_GUARD)
        .expect("the returned job's future is dropping");
    drop(run);
    assert!(!token.is_cancellation_requested());
    assert_eq!(runtime.stats().caller_cancellations, 0);
    drop(release);
    wait_until("the run's admission to end", || {
        runtime.stats().sends_in_flight == 0
    });
    assert!(runtime.hooks().job_errors.lock().unwrap().is_empty());
}

#[test]
fn a_run_waits_for_its_slots_restart_and_runs_on_the_new_worker() {
    let runtime = start(1, "job-restart");
    let runner = runtime.job_runner();
    let old_owner = runtime.worker_handle(0).unwrap().owner_thread();
    let pause = TestPause::new();
    let _release = ReleaseOnDrop(pause.clone());
    *runtime.hooks().spawn_pause.lock().unwrap() = Some(pause.clone());
    force_close(&runtime, 0);
    let caller = caller();
    let run = caller.spawn(async move {
        runner
            .run(in_a_while(), |_| async { thread::current().id() })
            .await
    });
    pause.wait_reached(1);
    thread::sleep(Duration::from_millis(50));
    assert!(!run.is_finished(), "the run waits for the restart");
    assert_eq!(runtime.slot_state(0), SlotState::Restarting);
    pause.release();
    let ran_on = caller.block_on(run).expect("run task").expect("job output");
    let new_owner = runtime.worker_handle(0).unwrap().owner_thread();
    assert_ne!(new_owner, old_owner);
    assert_eq!(ran_on, new_owner);
    assert_eq!(runtime.stats().restarts, 1);
}

#[test]
fn a_run_whose_worker_closes_before_its_submission_runs_its_job_once_on_the_new_worker() {
    let runtime = start(1, "job-retry");
    let old_owner = runtime.worker_handle(0).unwrap().owner_thread();
    let runs = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let capture = probe(&drops, false);
    let job_runs = Arc::clone(&runs);
    // The worker that the run observes open rejects its first submission as closed.
    runtime
        .hooks()
        .close_before_submit
        .store(true, Ordering::SeqCst);
    let ran_on = block_on(runtime.job_runner().run(in_a_while(), move |_| {
        job_runs.fetch_add(1, Ordering::SeqCst);
        drop(capture);
        ready(thread::current().id())
    }))
    .expect("the job runs after the restart");
    assert!(!runtime.hooks().close_before_submit.load(Ordering::SeqCst));
    let new_owner = runtime.worker_handle(0).unwrap().owner_thread();
    assert_ne!(new_owner, old_owner);
    assert_eq!(ran_on, new_owner);
    assert_eq!(
        (runs.load(Ordering::SeqCst), drops.load(Ordering::SeqCst)),
        (1, 1),
        "the closure runs once and its captures drop once"
    );
    let stats = runtime.stats();
    assert_eq!(
        (stats.restarts, stats.panics, stats.worker_losses),
        (1, 0, 0)
    );
}

#[test]
fn a_run_on_a_slot_at_its_restart_cap_fails_as_worker_lost() {
    let runtime = ExplicitRuntime::start(ExplicitRuntimeConfig {
        max_restarts_per_minute: 0,
        ..config(1, 8, "job-cap")
    })
    .expect("runtime");
    let runner = runtime.job_runner();
    force_close(&runtime, 0);
    let ran = Arc::new(AtomicBool::new(false));
    let error = block_on(runner.run(in_a_while(), flagged(&ran))).expect_err("capped");
    assert_eq!(
        (error.phase, error.kind, error.reached_wire, &*error.detail),
        (
            Phase::Submit,
            ErrorKind::WorkerLost,
            false,
            "the slot's worker is closed at its restart cap"
        )
    );
    assert_eq!(runtime.stats().worker_losses, 1);
    assert!(!ran.load(Ordering::SeqCst));
}

#[test]
fn a_refused_runs_closure_that_panics_when_dropped_still_returns_its_error() {
    /// Expects a run of `panicking_capture` refused, with its capture dropped once.
    fn refused(runtime: &ExplicitRuntime) -> (ErrorKind, Box<str>, u64) {
        let drops = Arc::new(AtomicUsize::new(0));
        let error = block_on(
            runtime
                .job_runner()
                .run(in_a_while(), panicking_capture(&drops)),
        )
        .expect_err("refused");
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        (error.kind, error.detail, runtime.stats().panics)
    }

    let bounded = ExplicitRuntime::start(ExplicitRuntimeConfig {
        max_sends_in_flight: NonZeroUsize::new(1).unwrap(),
        ..config(1, 8, "job-refused-bound")
    })
    .expect("runtime");
    let caller = caller();
    let (release, released) = oneshot::channel::<()>();
    let (started_tx, started) = mpsc::channel();
    let runner = bounded.job_runner();
    let parked = caller.spawn(async move {
        runner
            .run(in_a_while(), move |_| async move {
                let _ = started_tx.send(());
                let _ = released.await;
            })
            .await
    });
    started
        .recv_timeout(HANG_GUARD)
        .expect("the parked job started");
    assert_eq!(
        refused(&bounded),
        (
            ErrorKind::Overloaded,
            "the slot's sends in flight are at max_sends_in_flight".into(),
            1
        )
    );
    let _ = release.send(());
    caller
        .block_on(parked)
        .expect("run task")
        .expect("parked job");

    let queue = ExplicitRuntime::start(config(1, 1, "job-refused-queue")).expect("runtime");
    let hold = hold_worker(&queue, 0);
    queue
        .worker_handle(0)
        .expect("published worker")
        .submit(|_| {})
        .expect("filler admitted");
    assert_eq!(
        refused(&queue),
        (
            ErrorKind::Overloaded,
            "the worker's command queue is full".into(),
            1
        )
    );
    drop(hold);

    let capped = ExplicitRuntime::start(ExplicitRuntimeConfig {
        max_restarts_per_minute: 0,
        ..config(1, 8, "job-refused-cap")
    })
    .expect("runtime");
    force_close(&capped, 0);
    assert_eq!(
        refused(&capped),
        (
            ErrorKind::WorkerLost,
            "the slot's worker is closed at its restart cap".into(),
            1
        )
    );
}

#[test]
fn an_unpolled_run_contains_its_closures_drop_panic_and_admits_nothing() {
    let runtime = start(1, "job-unpolled-drop");
    let runner = runtime.job_runner();
    let drops = Arc::new(AtomicUsize::new(0));
    let run = runner.run(in_a_while(), panicking_capture(&drops));
    let dropped = catch_unwind(AssertUnwindSafe(|| drop(run)));
    assert!(
        dropped.is_ok(),
        "the capture's panic does not reach the caller"
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1, "the capture drops once");
    let stats = runtime.stats();
    assert_eq!(
        (
            stats.panics,
            stats.sends_in_flight,
            stats.overloads,
            stats.caller_cancellations
        ),
        (1, 0, 0, 0),
        "the drop's panic counts, and the run was neither admitted nor submitted"
    );
    assert_eq!(runtime.worker_handle(0).unwrap().queued_commands(), 0);
}

#[test]
fn an_unstarted_jobs_closure_that_panics_when_dropped_counts_and_leaves_its_worker_open() {
    let runtime = start(1, "job-unstarted-drop");
    let caller = caller();
    let drops = Arc::new(AtomicUsize::new(0));

    // Claimed at its deadline while queued.
    let hold = hold_worker(&runtime, 0);
    let error = block_on(runtime.job_runner().run(
        Instant::now() + Duration::from_millis(100),
        panicking_capture(&drops),
    ))
    .expect_err("expired in the queue");
    assert_eq!(
        (error.phase, error.kind),
        (Phase::Submit, ErrorKind::Timeout)
    );
    drop(hold);
    wait_until("the claimed job's closure to drop", || {
        drops.load(Ordering::SeqCst) == 1
    });
    wait_until("its panic to count", || runtime.stats().panics == 1);

    // Dropped while queued.
    let hold = hold_worker(&runtime, 0);
    let job = panicking_capture(&drops);
    let runner = runtime.job_runner();
    let run = caller.spawn(async move { runner.run(in_a_while(), job).await });
    wait_until("the job to queue", || {
        runtime.worker_handle(0).unwrap().queued_commands() == 1
    });
    run.abort();
    assert!(caller.block_on(run).expect_err("aborted").is_cancelled());
    assert_eq!(runtime.stats().caller_cancellations, 1);
    drop(hold);
    wait_until("the dropped run's closure to drop", || {
        drops.load(Ordering::SeqCst) == 2
    });
    wait_until("its panic to count", || runtime.stats().panics == 2);

    assert_eq!(runtime.slot_state(0), SlotState::Open);
    assert_eq!(runtime.stats().restarts, 0);
    assert_eq!(
        block_on(runtime.job_runner().run(in_a_while(), |_| ready(1))).unwrap(),
        1
    );
}

#[test]
fn a_job_its_worker_drops_fails_as_worker_lost() {
    let runtime = start(1, "job-lost");
    let caller = caller();

    let hold = hold_worker(&runtime, 0);
    let ran = Arc::new(AtomicBool::new(false));
    let job = flagged(&ran);
    let runner = runtime.job_runner();
    let run = caller.spawn(async move { runner.run(in_a_while(), job).await });
    wait_until("the job to queue", || {
        runtime.worker_handle(0).unwrap().queued_commands() == 1
    });
    force_close(&runtime, 0);
    drop(hold);
    let error = caller
        .block_on(run)
        .expect("run task")
        .expect_err("worker lost");
    assert_eq!(
        summary(&error),
        (Phase::Submit, ErrorKind::WorkerLost, false)
    );
    assert!(!ran.load(Ordering::SeqCst));

    for reached in [false, true] {
        let (started_tx, started) = mpsc::channel();
        let runner = runtime.job_runner();
        let run = caller.spawn(async move {
            runner
                .run(in_a_while(), move |job| async move {
                    if reached {
                        job.reached_wire();
                    }
                    let _ = started_tx.send(());
                    pending::<()>().await;
                })
                .await
        });
        started.recv_timeout(HANG_GUARD).expect("the job started");
        force_close(&runtime, 0);
        let error = caller
            .block_on(run)
            .expect("run task")
            .expect_err("worker lost");
        let phase = if reached { Phase::Read } else { Phase::Connect };
        assert_eq!(
            summary(&error),
            (phase, ErrorKind::WorkerLost, reached),
            "reached: {reached}"
        );
    }
    assert_eq!(runtime.stats().worker_losses, 3);
}
