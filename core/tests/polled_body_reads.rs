/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Tests for `HttpSource::poll_body_event` and `HttpSource::poll_header_event` through
//! `HttpSourceHolder`.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::panic_any;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::thread::ThreadId;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use roxygen_runtime::host::Host;
use roxygen_runtime::host::LocalFuture;
use roxygen_runtime::host::LocalHost;
use roxygen_runtime::host::TokioHost;

use crate::alloc_count::count_allocations;
use crate::alloc_count::std_allocations_observable;
use crate::buf_queue::BufQueue;
use crate::error::HttpError;
use crate::error::HttpErrorCode;
use crate::events::HttpBodyEvent;
use crate::events::HttpBodyEventType;
use crate::events::HttpHeaderEvent;
use crate::fixed_source::HttpFixedSource;
use crate::http::HttpMethod;
use crate::hybrid_source::HttpHybridSource;
use crate::ids::StreamId;
use crate::message::HttpMessage;
use crate::source::HttpSource;
use crate::source::LocalSourceFuture;
use crate::source_holder::HolderBodyRead;
use crate::source_holder::HttpSourceHolder;
use crate::source_holder::SourceReleaseError;
use crate::stream_source::DeferredReadTimeout;
use crate::stream_source::FlowControlState;
use crate::stream_source::HttpIngressBody;
use crate::stream_source::HttpResponseSource;
use crate::stream_source::HttpStreamSourceProducer;
use crate::stream_source::HttpStreamSourceSharedCallback;

#[derive(Default)]
struct Log {
    /// The `maximum` of every `poll_body_event` call.
    polls: RefCell<Vec<u32>>,
    /// `read_body_event` calls.
    reads: Cell<usize>,
    stops: RefCell<Vec<Option<HttpErrorCode>>>,
    drops: Cell<usize>,
}

/// Serves scripted body results, one per `poll_body_event` call (a `Pending`
/// entry serves one poll) or per `read_body_event` call.
struct ScriptedSource {
    log: Rc<Log>,
    polls_body_events: bool,
    script: VecDeque<Poll<Result<HttpBodyEvent, HttpError>>>,
    exhausted_panic: Option<&'static str>,
}

impl ScriptedSource {
    fn new(
        log: &Rc<Log>,
        polls_body_events: bool,
        script: impl IntoIterator<Item = Poll<Result<HttpBodyEvent, HttpError>>>,
    ) -> Box<Self> {
        Box::new(Self {
            log: Rc::clone(log),
            polls_body_events,
            script: script.into_iter().collect(),
            exhausted_panic: None,
        })
    }

    /// Makes the call after the last scripted result panic with `message`.
    #[cfg(panic = "unwind")]
    fn panicking_when_exhausted(mut self: Box<Self>, message: &'static str) -> Box<Self> {
        self.exhausted_panic = Some(message);
        self
    }

    fn next(&mut self) -> Poll<Result<HttpBodyEvent, HttpError>> {
        if self.script.is_empty()
            && let Some(message) = self.exhausted_panic
        {
            panic_any(message);
        }
        self.script.pop_front().expect("a scripted body result")
    }
}

impl HttpSource for ScriptedSource {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(std::future::ready(Err(HttpError::with_message(
            HttpErrorCode::INVALID_STATE_TRANSITION,
            b"body-only test source",
        ))))
    }

    fn read_body_event(
        &mut self,
        _maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        self.log.reads.set(self.log.reads.get() + 1);
        match self.next() {
            Poll::Ready(result) => Box::pin(std::future::ready(result)),
            Poll::Pending => Box::pin(std::future::pending()),
        }
    }

    fn stop_reading(&mut self, error: Option<HttpErrorCode>) {
        self.log.stops.borrow_mut().push(error);
    }

    fn polls_body_events(&self) -> bool {
        self.polls_body_events
    }

    fn poll_body_event(
        &mut self,
        _context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        self.log.polls.borrow_mut().push(maximum);
        self.next()
    }
}

impl Drop for ScriptedSource {
    fn drop(&mut self) {
        self.log.drops.set(self.log.drops.get() + 1);
    }
}

fn body(bytes: &'static [u8], eom: bool) -> Poll<Result<HttpBodyEvent, HttpError>> {
    Poll::Ready(Ok(HttpBodyEvent::body(
        BufQueue::from_bytes(Bytes::from_static(bytes), bytes.len()).expect("body fits"),
        eom,
    )))
}

fn poll<F: Future + Unpin>(read: &mut F) -> Poll<F::Output> {
    Pin::new(read).poll(&mut Context::from_waker(Waker::noop()))
}

fn bytes_of(event: &HttpBodyEvent) -> Vec<u8> {
    event
        .as_body()
        .expect("a body event")
        .segments()
        .flat_map(|segment| segment.iter().copied())
        .collect()
}

#[test]
fn a_polling_source_serves_holder_body_reads_in_place() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(
        &log,
        true,
        [body(b"first", false), Poll::Pending, body(b"last", true)],
    ));

    let mut first = holder.read_body_event_unboxed(7);
    let Poll::Ready(Ok(event)) = poll(&mut first) else {
        panic!("the first read is ready");
    };
    assert_eq!(bytes_of(&event), b"first");
    assert!(!event.eom());

    let mut last = holder.read_body_event_unboxed(5);
    assert!(poll(&mut last).is_pending());
    assert_eq!(
        holder.release().err(),
        Some(SourceReleaseError::ReadInProgress),
        "a pending read keeps its admission"
    );
    let Poll::Ready(Ok(event)) = poll(&mut last) else {
        panic!("the second poll is ready");
    };
    assert_eq!(bytes_of(&event), b"last");
    assert!(event.eom());

    assert_eq!(
        *log.polls.borrow(),
        [7, 5, 5],
        "every poll reaches the source"
    );
    assert_eq!(log.reads.get(), 0, "no boxed read was made");
    assert!(!holder.readable(), "the terminal event consumed the source");
    assert_eq!(log.drops.get(), 1);
    assert!(log.stops.borrow().is_empty());
}

#[test]
fn a_source_that_does_not_poll_keeps_its_boxed_reads() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(&log, false, [body(b"only", true)]));
    let mut read = holder.read_body_event_unboxed(7);
    let Poll::Ready(Ok(event)) = poll(&mut read) else {
        panic!("the boxed read is ready");
    };
    assert_eq!(bytes_of(&event), b"only");
    assert_eq!(log.reads.get(), 1);
    assert!(log.polls.borrow().is_empty());
}

#[test]
fn an_in_place_error_is_terminal() {
    let log = Rc::new(Log::default());
    let error = HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, b"failed");
    let mut holder =
        HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Ready(Err(error))]));
    let mut read = holder.read_body_event_unboxed(7);
    let Poll::Ready(Err(error)) = poll(&mut read) else {
        panic!("the error is returned");
    };
    assert_eq!(error.code(), HttpErrorCode::INTERNAL_ERROR);
    assert_eq!(*log.polls.borrow(), [7]);
    assert_eq!(log.reads.get(), 0);
    assert!(!holder.readable());
    assert_eq!(log.drops.get(), 1);
    assert!(
        log.stops.borrow().is_empty(),
        "a finished source is not stopped"
    );
}

#[test]
fn a_pending_in_place_read_of_a_cleared_source_fails_without_polling_it() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    let mut read = holder.read_body_event_unboxed(7);
    assert!(poll(&mut read).is_pending());
    holder.clear(Some(HttpErrorCode::CANCEL));
    assert_eq!(*log.stops.borrow(), [Some(HttpErrorCode::CANCEL)]);
    assert_eq!(log.drops.get(), 1);
    let Poll::Ready(Err(error)) = poll(&mut read) else {
        panic!("the read of a cleared source fails");
    };
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    assert_eq!(
        *log.polls.borrow(),
        [7],
        "the cleared source is not polled again"
    );
}

#[test]
fn dropping_a_pending_in_place_read_releases_admission() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(
        &log,
        true,
        [Poll::Pending, body(b"after", true)],
    ));
    let mut abandoned = holder.read_body_event_unboxed(7);
    assert!(poll(&mut abandoned).is_pending());
    drop(abandoned);
    let mut read = holder.read_body_event_unboxed(9);
    let Poll::Ready(Ok(event)) = poll(&mut read) else {
        panic!("a new read is admitted and served");
    };
    assert_eq!(bytes_of(&event), b"after");
    assert_eq!(*log.polls.borrow(), [7, 9]);
}

#[test]
fn in_place_reads_reach_a_polling_source_through_a_holder_used_as_a_source() {
    let log = Rc::new(Log::default());
    let inner = HttpSourceHolder::new(ScriptedSource::new(
        &log,
        true,
        [Poll::Pending, body(b"through", true)],
    ));
    assert!(inner.polls_body_events());
    let mut outer = HttpSourceHolder::new(Box::new(inner));
    let mut read = outer.read_body_event_unboxed(7);
    assert!(poll(&mut read).is_pending());
    let Poll::Ready(Ok(event)) = poll(&mut read) else {
        panic!("the inner source's event arrives");
    };
    assert_eq!(bytes_of(&event), b"through");
    assert_eq!(*log.polls.borrow(), [7, 7]);
    assert_eq!(log.reads.get(), 0);
    assert_eq!(
        log.drops.get(),
        1,
        "the terminal event consumed the inner source"
    );
    assert!(!outer.readable());
}

/// A hybrid source whose head, a 200 response, comes before `upstream`'s body.
fn hybrid_over(upstream: HttpSourceHolder) -> HttpHybridSource {
    let Poll::Ready(Ok(head)) = header(false) else {
        unreachable!("the scripted head is ready");
    };
    HttpHybridSource::from_header_event(head, upstream)
}

#[test]
fn a_hybrid_over_a_source_that_does_not_poll_keeps_its_boxed_reads() {
    let log = Rc::new(Log::default());
    let upstream = HttpSourceHolder::new(ScriptedSource::new(&log, false, [body(b"only", true)]));
    let hybrid = hybrid_over(upstream);
    assert!(!hybrid.polls_body_events());
    let mut holder = HttpSourceHolder::new(Box::new(hybrid));
    let mut read = holder.read_body_event_unboxed(7);
    let Poll::Ready(Ok(event)) = poll(&mut read) else {
        panic!("the boxed read is ready");
    };
    assert_eq!(bytes_of(&event), b"only");
    assert_eq!(log.reads.get(), 1);
    assert!(log.polls.borrow().is_empty());
}

/// A holder polls a hybrid's body in place through its upstream holder when the
/// upstream source polls, so the read does not allocate.
#[test]
fn a_holder_reads_a_hybrid_body_from_a_polling_upstream_without_allocating() {
    let fixed = HttpFixedSource::make_fixed_body(
        BufQueue::from_bytes(Bytes::from_static(b"body"), 4).expect("body fits"),
    );
    let upstream = HttpSourceHolder::new(Box::new(fixed));
    let mut holder = HttpSourceHolder::new(Box::new(hybrid_over(upstream)));
    let (polled, allocations) = count_allocations(|| poll(&mut holder.read_body_event_unboxed(7)));
    let Poll::Ready(Ok(event)) = polled else {
        panic!("the body is ready");
    };
    assert_eq!(bytes_of(&event), b"body");
    assert!(event.eom());
    assert!(!holder.readable(), "the terminal event consumed the hybrid");
    if std_allocations_observable() {
        assert_eq!(allocations, 0);
    } else {
        eprintln!("allocation counts need a statically linked std");
    }
}

#[test]
fn in_place_reads_reach_a_polling_source_through_a_hybrid_source() {
    let log = Rc::new(Log::default());
    let upstream = HttpSourceHolder::new(ScriptedSource::new(
        &log,
        true,
        [Poll::Pending, body(b"through", true)],
    ));
    let hybrid = hybrid_over(upstream);
    assert!(hybrid.polls_body_events());
    let mut outer = HttpSourceHolder::new(Box::new(hybrid));
    let mut read = outer.read_body_event_unboxed(7);
    assert!(poll(&mut read).is_pending());
    let Poll::Ready(Ok(event)) = poll(&mut read) else {
        panic!("the upstream source's event arrives");
    };
    assert_eq!(bytes_of(&event), b"through");
    assert_eq!(*log.polls.borrow(), [7, 7]);
    assert_eq!(log.reads.get(), 0);
    assert_eq!(
        log.drops.get(),
        1,
        "the terminal event consumed the upstream source"
    );
    assert!(!outer.readable());
}

/// A pending holder read of a hybrid that is dropped keeps no clone of its
/// task, so stopping the hybrid afterwards wakes nothing.
#[test]
fn dropping_a_pending_read_of_a_hybrid_releases_its_task() {
    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let log = Rc::new(Log::default());
    let upstream = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    let mut outer = HttpSourceHolder::new(Box::new(hybrid_over(upstream)));
    let mut read = outer.read_body_event_unboxed(7);
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(read);
    assert_eq!(Arc::strong_count(&wake), 2, "no task clone was kept");
    outer.clear(Some(HttpErrorCode::CANCEL));
    assert_eq!(wake.wakes(), 0, "stopping the hybrid woke nothing");
    assert_eq!(*log.stops.borrow(), [Some(HttpErrorCode::CANCEL)]);
    assert_eq!(log.drops.get(), 1);
}

/// A holder read pending on a hybrid is woken once when the holder clears it,
/// and its next poll fails without reaching the upstream source.
#[test]
fn a_pending_read_of_a_hybrid_is_woken_once_when_its_holder_clears() {
    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let log = Rc::new(Log::default());
    let upstream = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    let mut outer = HttpSourceHolder::new(Box::new(hybrid_over(upstream)));
    let mut read = outer.read_body_event_unboxed(7);
    let mut context = Context::from_waker(&waker);
    assert!(Pin::new(&mut read).poll(&mut context).is_pending());
    outer.clear(Some(HttpErrorCode::CANCEL));
    assert_eq!(wake.wakes(), 1);
    assert_eq!(*log.stops.borrow(), [Some(HttpErrorCode::CANCEL)]);
    let Poll::Ready(Err(error)) = Pin::new(&mut read).poll(&mut context) else {
        panic!("the read of a cleared hybrid fails");
    };
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    assert_eq!(*log.polls.borrow(), [7]);
}

/// Without an upstream, or over an empty holder, a hybrid does not poll its
/// body, and a direct body poll fails with a body read's `DROPPED` error.
#[test]
fn a_hybrid_without_an_upstream_source_fails_a_body_poll_as_a_read() {
    for only in [false, true] {
        let mut hybrid = if only {
            let Poll::Ready(Ok(head)) = header(true) else {
                unreachable!("the scripted head is ready");
            };
            HttpHybridSource::from_header_event_only(head)
        } else {
            hybrid_over(HttpSourceHolder::empty())
        };
        assert!(!hybrid.polls_body_events(), "only {only}");
        let Poll::Ready(Err(error)) =
            hybrid.poll_body_event(&mut Context::from_waker(Waker::noop()), 7)
        else {
            panic!("only {only}: the poll fails at once");
        };
        assert_eq!(error.code(), HttpErrorCode::DROPPED, "only {only}");
        assert_eq!(error.message(), b"HTTP source is no longer readable");
    }
}

#[test]
fn a_holder_with_an_active_read_refuses_to_be_polled_as_a_source() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    let mut read = holder.read_body_event_unboxed(7);
    assert!(poll(&mut read).is_pending());
    let Poll::Ready(Err(error)) =
        holder.poll_body_event(&mut Context::from_waker(Waker::noop()), 9)
    else {
        panic!("a second consumer is refused");
    };
    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
    assert_eq!(*log.polls.borrow(), [7], "the source is not polled for it");
}

/// Starts a read of its own holder from inside its poll, and records the
/// error that read returns.
struct ReentrantSource {
    holder: Rc<RefCell<Option<HttpSourceHolder>>>,
    refused: Rc<Cell<Option<HttpErrorCode>>>,
}

impl HttpSource for ReentrantSource {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(std::future::pending())
    }

    fn read_body_event(
        &mut self,
        _maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        Box::pin(std::future::pending())
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {}

    fn polls_body_events(&self) -> bool {
        true
    }

    fn poll_body_event(
        &mut self,
        _context: &mut Context<'_>,
        _maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        let mut nested = self
            .holder
            .borrow_mut()
            .as_mut()
            .expect("the holder is installed")
            .read_body_event_unboxed(1);
        let Poll::Ready(Err(error)) = poll(&mut nested) else {
            panic!("the nested read is refused at once");
        };
        self.refused.set(Some(error.code()));
        body(b"", true)
    }
}

#[test]
fn a_read_started_from_inside_an_in_place_poll_is_refused() {
    let slot = Rc::new(RefCell::new(None));
    let refused = Rc::new(Cell::new(None));
    let holder = HttpSourceHolder::new(Box::new(ReentrantSource {
        holder: Rc::clone(&slot),
        refused: Rc::clone(&refused),
    }));
    *slot.borrow_mut() = Some(holder);
    let mut read = slot
        .borrow_mut()
        .as_mut()
        .expect("the holder is installed")
        .read_body_event_unboxed(7);
    let Poll::Ready(Ok(event)) = poll(&mut read) else {
        panic!("the outer read completes");
    };
    assert!(event.eom());
    assert_eq!(refused.get(), Some(HttpErrorCode::INVALID_STATE_TRANSITION));
    drop(read);
    drop(slot.borrow_mut().take());
}

/// How a test makes a pending in-place read's source generation unavailable.
#[derive(Clone, Copy, Debug)]
enum Invalidation {
    Clear,
    StopReading,
    Replace,
    Destroy,
}

/// Awaits, on a Tokio executor, an in-place read of a source that returns
/// `Pending` without keeping the waker (as a source that drops its underlying
/// operation when stopped does), invalidates the source's generation with
/// `invalidation` once the read is pending, and returns the read's error code,
/// or `None` if the executor never polled the read again within a bound.
fn awaited_read_after(invalidation: Invalidation) -> (Option<HttpErrorCode>, Rc<Log>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async move {
        let log = Rc::new(Log::default());
        let mut holder = Some(HttpSourceHolder::new(ScriptedSource::new(
            &log,
            true,
            [Poll::Pending],
        )));
        let read = holder
            .as_mut()
            .expect("the holder is live")
            .read_body_event_unboxed(7);
        let reader = tokio::task::spawn_local(read);
        while log.polls.borrow().is_empty() {
            tokio::task::yield_now().await;
        }
        let live = holder.as_mut().expect("the holder is live");
        match invalidation {
            Invalidation::Clear => live.clear(Some(HttpErrorCode::CANCEL)),
            Invalidation::StopReading => {
                HttpSource::stop_reading(live, Some(HttpErrorCode::CANCEL));
            }
            Invalidation::Replace => live.set_source(ScriptedSource::new(&log, true, [])),
            Invalidation::Destroy => drop(holder.take()),
        }
        let code = tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .ok()
            .map(|joined| {
                joined
                    .expect("the reader task finishes")
                    .err()
                    .expect("the read fails")
                    .code()
            });
        drop(holder);
        (code, log)
    })
}

/// A pending in-place read whose generation goes away is woken and fails
/// `DROPPED`, whether the generation is cleared, stopped, replaced or
/// destroyed; the executor alone drives it.
#[test]
fn a_pending_in_place_read_is_woken_when_its_source_generation_goes_away() {
    for invalidation in [
        Invalidation::Clear,
        Invalidation::StopReading,
        Invalidation::Replace,
        Invalidation::Destroy,
    ] {
        let (code, log) = awaited_read_after(invalidation);
        assert_eq!(
            code,
            Some(HttpErrorCode::DROPPED),
            "{invalidation:?}: the reader is woken and fails"
        );
        assert_eq!(
            *log.polls.borrow(),
            [7],
            "{invalidation:?}: the stopped source is not polled again"
        );
        assert_eq!(
            log.drops.get(),
            match invalidation {
                Invalidation::Replace => 2,
                _ => 1,
            },
            "{invalidation:?}: every source generation is dropped"
        );
    }
}

/// The same through a holder used as another holder's source: clearing the
/// outer holder wakes the outer read pending in place on the inner source.
#[test]
fn a_pending_in_place_read_through_a_holder_is_woken_when_the_outer_holder_clears() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let log = Rc::new(Log::default());
        let inner = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
        let mut outer = HttpSourceHolder::new(Box::new(inner));
        let reader = tokio::task::spawn_local(outer.read_body_event_unboxed(7));
        while log.polls.borrow().is_empty() {
            tokio::task::yield_now().await;
        }
        outer.clear(Some(HttpErrorCode::CANCEL));
        let error = tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("the reader is woken")
            .expect("the reader task finishes")
            .err()
            .expect("the read fails");
        assert_eq!(error.code(), HttpErrorCode::DROPPED);
        assert_eq!(*log.stops.borrow(), [Some(HttpErrorCode::CANCEL)]);
        assert_eq!(log.drops.get(), 1);
    });
}

/// How a test ends the generation of a holder whose poll as a source is pending.
#[derive(Clone, Copy, Debug)]
enum HolderInvalidation {
    Clear,
    StopReading,
    Replace,
    Release,
    Destroy,
}

impl HolderInvalidation {
    /// Ends the holder's generation; a replacement serves `b"replacement"`.
    fn apply(self, holder: &RefCell<Option<HttpSourceHolder>>, log: &Rc<Log>) {
        if let Self::Destroy = self {
            drop(holder.borrow_mut().take());
            return;
        }
        let mut holder = holder.borrow_mut();
        let holder = holder.as_mut().expect("the holder is live");
        match self {
            Self::Clear => holder.clear(Some(HttpErrorCode::CANCEL)),
            Self::StopReading => HttpSource::stop_reading(holder, Some(HttpErrorCode::CANCEL)),
            Self::Replace => {
                holder.set_source(ScriptedSource::new(log, true, [body(b"replacement", true)]));
            }
            Self::Release => {
                let released = holder.release().expect("no holder read is active");
                drop(released.expect("the holder had a source"));
            }
            Self::Destroy => unreachable!("handled above"),
        }
    }
}

/// Forwards a body poll to a holder that other code can also reach, as a
/// source wrapping a shared holder does.
struct Forwarding(Rc<RefCell<Option<HttpSourceHolder>>>);

impl HttpSource for Forwarding {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        Box::pin(std::future::pending())
    }

    fn read_body_event(
        &mut self,
        _maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        Box::pin(std::future::pending())
    }

    fn stop_reading(&mut self, error: Option<HttpErrorCode>) {
        if let Some(holder) = self.0.borrow_mut().as_mut() {
            HttpSource::stop_reading(holder, error);
        }
    }

    fn polls_body_events(&self) -> bool {
        true
    }

    fn poll_body_event(
        &mut self,
        context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        match self.0.borrow_mut().as_mut() {
            Some(holder) => holder.poll_body_event(context, maximum),
            None => Poll::Ready(Err(HttpError::with_message(
                HttpErrorCode::DROPPED,
                b"the shared holder is gone",
            ))),
        }
    }
}

/// What a consumer polling a shared holder as a source saw after the holder's
/// generation ended while its poll was pending.
struct ForwardedOutcome {
    /// The consumer's result, or `None` if the executor never polled it again
    /// within a bound.
    result: Option<Result<Vec<u8>, HttpErrorCode>>,
    log: Rc<Log>,
    /// The holder's next poll as a source after that result, when it is live.
    next: Option<Result<Vec<u8>, HttpErrorCode>>,
}

fn outcome_of(result: Result<HttpBodyEvent, HttpError>) -> Result<Vec<u8>, HttpErrorCode> {
    result
        .map(|event| bytes_of(&event))
        .map_err(|error| error.code())
}

/// Awaits, on a Tokio executor, a read of a holder used as a source by
/// `through_outer_holder`: either a consumer polling the shared holder itself
/// (`HttpSource::poll_body_event`), or an outer holder's in-place read of a
/// `Forwarding` source over it. The shared holder's source returns `Pending`
/// without keeping the waker; once that poll is pending, `invalidation` ends the
/// shared holder's generation through the shared handle.
fn forwarded_read_after(
    invalidation: HolderInvalidation,
    through_outer_holder: bool,
) -> ForwardedOutcome {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async move {
        let log = Rc::new(Log::default());
        let shared = Rc::new(RefCell::new(Some(HttpSourceHolder::new(
            ScriptedSource::new(&log, true, [Poll::Pending]),
        ))));
        let mut outer = None;
        let reader = if through_outer_holder {
            let outer = outer.insert(HttpSourceHolder::new(Box::new(Forwarding(Rc::clone(
                &shared,
            )))));
            let read = outer.read_body_event_unboxed(7);
            tokio::task::spawn_local(async move { outcome_of(read.await) })
        } else {
            let mut forwarding = Forwarding(Rc::clone(&shared));
            tokio::task::spawn_local(async move {
                outcome_of(
                    std::future::poll_fn(|context| forwarding.poll_body_event(context, 7)).await,
                )
            })
        };
        while log.polls.borrow().is_empty() {
            tokio::task::yield_now().await;
        }
        invalidation.apply(&shared, &log);
        let result = tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .ok()
            .map(|joined| joined.expect("the reader task finishes"));
        let next = shared.borrow_mut().as_mut().map(|holder| {
            let Poll::Ready(result) =
                holder.poll_body_event(&mut Context::from_waker(Waker::noop()), 9)
            else {
                panic!("the next poll is ready");
            };
            outcome_of(result)
        });
        drop(outer);
        drop(shared.borrow_mut().take());
        ForwardedOutcome { result, log, next }
    })
}

fn assert_forwarded_read_fails(invalidation: HolderInvalidation, through_outer_holder: bool) {
    let ForwardedOutcome { result, log, next } =
        forwarded_read_after(invalidation, through_outer_holder);
    let case = format!("{invalidation:?}, through an outer holder: {through_outer_holder}");
    assert_eq!(
        result,
        Some(Err(HttpErrorCode::DROPPED)),
        "{case}: the pending reader is woken and fails, never served by a replacement"
    );
    assert_eq!(
        *log.polls.borrow(),
        match invalidation {
            HolderInvalidation::Replace => vec![7, 9],
            _ => vec![7],
        },
        "{case}: the ended source is not polled again; only a later read reaches a replacement"
    );
    let expected_next = match invalidation {
        HolderInvalidation::Replace => Some(Ok(b"replacement".to_vec())),
        HolderInvalidation::Destroy => None,
        _ => Some(Err(HttpErrorCode::DROPPED)),
    };
    assert_eq!(next, expected_next, "{case}: the next read");
    assert_eq!(
        log.drops.get(),
        match invalidation {
            HolderInvalidation::Replace => 2,
            _ => 1,
        },
        "{case}: every source generation is dropped"
    );
    if matches!(invalidation, HolderInvalidation::Release) {
        assert!(
            log.stops.borrow().is_empty(),
            "release transfers the source unstopped"
        );
    }
}

/// A consumer polling a holder as a source (`HttpSource::poll_body_event`) is
/// registered like an in-place read: when the polled generation is cleared,
/// stopped, replaced, released or destroyed by another owner of the holder, the
/// consumer is woken and its read fails `DROPPED`, and a replacement source is
/// left to a later read. The executor alone drives the consumer.
#[test]
fn a_pending_poll_of_a_shared_holder_is_woken_when_its_generation_goes_away() {
    for invalidation in [
        HolderInvalidation::Clear,
        HolderInvalidation::StopReading,
        HolderInvalidation::Replace,
        HolderInvalidation::Release,
        HolderInvalidation::Destroy,
    ] {
        assert_forwarded_read_fails(invalidation, false);
    }
}

/// The same for an outer holder's in-place read of a forwarding source over
/// an independently reachable inner holder: ending the inner holder's
/// generation leaves the outer generation intact, and still wakes and fails
/// the outer read.
#[test]
fn a_pending_in_place_read_through_a_forwarding_source_is_woken_when_the_inner_holder_ends() {
    for invalidation in [
        HolderInvalidation::Clear,
        HolderInvalidation::StopReading,
        HolderInvalidation::Replace,
    ] {
        assert_forwarded_read_fails(invalidation, true);
    }
}

struct WakerCallbacks {
    on_wake: Option<Box<dyn FnOnce()>>,
    on_drop: Option<Box<dyn FnOnce()>>,
}

thread_local! {
    static WAKER_CALLBACKS: RefCell<Option<WakerCallbacks>> = const { RefCell::new(None) };
}

/// A waker whose wake and last drop run owner-local callbacks (kept in TLS, so
/// the waker itself holds only thread-safe data), as a custom executor's waker
/// may run code that reaches the holder.
struct OwnerWaker(ThreadId);

impl Wake for OwnerWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        assert_eq!(self.0, std::thread::current().id());
        let callback = WAKER_CALLBACKS.with(|callbacks| {
            callbacks
                .borrow_mut()
                .as_mut()
                .and_then(|callbacks| callbacks.on_wake.take())
        });
        if let Some(callback) = callback {
            callback();
        }
    }
}

impl Drop for OwnerWaker {
    fn drop(&mut self) {
        assert_eq!(self.0, std::thread::current().id());
        let callbacks = WAKER_CALLBACKS.with(|callbacks| callbacks.borrow_mut().take());
        if let Some(callback) = callbacks.and_then(|callbacks| callbacks.on_drop) {
            callback();
        }
    }
}

fn owner_waker(on_wake: Option<Box<dyn FnOnce()>>, on_drop: Option<Box<dyn FnOnce()>>) -> Waker {
    WAKER_CALLBACKS.with(|callbacks| {
        let mut callbacks = callbacks.borrow_mut();
        assert!(callbacks.is_none(), "one owner waker at a time");
        *callbacks = Some(WakerCallbacks { on_wake, on_drop });
    });
    Waker::from(Arc::new(OwnerWaker(std::thread::current().id())))
}

/// Whether the holder's state was mutably borrowed when `probe` ran.
fn borrowed_during(probe: &dyn Fn() -> bool) -> bool {
    catch_unwind(AssertUnwindSafe(probe)).is_err()
}

/// A stale cached waker, left by a finished in-place read, whose destructor
/// panics is dropped only after the retired generation was stopped and
/// dropped, outside the holder's borrow, for a clear and for a replacement.
#[test]
fn cached_waker_drop_panic_does_not_skip_clear_retirement() {
    for replace in [false, true] {
        let log = Rc::new(Log::default());
        let mut holder = HttpSourceHolder::new(ScriptedSource::new(
            &log,
            true,
            [Poll::Pending, body(b"more", false)],
        ));
        let probe = holder.readable_probe();
        let observation = Rc::new(Cell::new(None));
        let on_drop_observation = Rc::clone(&observation);
        let on_drop_log = Rc::clone(&log);
        let woken = Rc::new(Cell::new(false));
        let on_wake = Rc::clone(&woken);
        let waker = owner_waker(
            Some(Box::new(move || on_wake.set(true))),
            Some(Box::new(move || {
                on_drop_observation.set(Some((
                    probe(),
                    on_drop_log.stops.borrow().len(),
                    on_drop_log.drops.get(),
                )));
                panic!("cached reader drop");
            })),
        );
        let mut read = holder.read_body_event_unboxed(7);
        assert!(
            Pin::new(&mut read)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        assert!(matches!(poll(&mut read), Poll::Ready(Ok(_))));
        drop(read);

        let successor = Rc::new(Log::default());
        let panic = catch_unwind(AssertUnwindSafe(|| {
            if replace {
                holder.set_source(ScriptedSource::new(&successor, true, []));
            } else {
                holder.clear(Some(HttpErrorCode::CANCEL));
            }
        }))
        .expect_err("the cached reader destructor panics");
        let expected_stop = if replace {
            None
        } else {
            Some(HttpErrorCode::CANCEL)
        };
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"cached reader drop"));
        assert_eq!(
            observation.get(),
            Some((replace, 1, 1)),
            "replace {replace}: (readable, stops, drops) when the cached waker drops"
        );
        assert!(!woken.get(), "a completed read is not woken");
        assert_eq!(*log.stops.borrow(), [expected_stop], "replace {replace}");
        assert_eq!(log.drops.get(), 1);
        assert_eq!(holder.readable(), replace);
        holder.clear(None);
        assert_eq!(log.drops.get(), 1);
    }
}

/// A terminal event or error drops the generation's cached waker after its
/// source, outside the holder's borrow, for a read and for a forwarded poll.
#[test]
fn terminal_read_drops_cached_waker_after_source_outside_holder_borrow() {
    for forwarded in [false, true] {
        for error in [false, true] {
            let log = Rc::new(Log::default());
            let last = if error {
                Poll::Ready(Err(HttpError::new(HttpErrorCode::INTERNAL_ERROR)))
            } else {
                body(b"last", true)
            };
            let mut holder =
                HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending, last]));
            let probe = holder.readable_probe();
            let observation = Rc::new(Cell::new(None));
            let on_drop_observation = Rc::clone(&observation);
            let on_drop_log = Rc::clone(&log);
            let waker = owner_waker(
                None,
                Some(Box::new(move || {
                    on_drop_observation.set(Some((
                        probe(),
                        on_drop_log.stops.borrow().len(),
                        on_drop_log.drops.get(),
                    )));
                })),
            );
            let result = if forwarded {
                assert!(
                    holder
                        .poll_body_event(&mut Context::from_waker(&waker), 7)
                        .is_pending()
                );
                drop(waker);
                holder.poll_body_event(&mut Context::from_waker(Waker::noop()), 7)
            } else {
                let mut read = holder.read_body_event_unboxed(7);
                assert!(
                    Pin::new(&mut read)
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                drop(waker);
                poll(&mut read)
            };
            let Poll::Ready(result) = result else {
                panic!("the terminal read completes");
            };
            assert_eq!(result.is_err(), error);
            assert_eq!(
                observation.get(),
                Some((false, 0, 1)),
                "forwarded {forwarded}, error {error}: (readable, stops, drops) at the waker's drop"
            );
            assert!(!holder.readable());
        }
    }
}

/// A pending read that registers a new task drops the task it replaces
/// outside the holder's borrow, so that destructor may replace the source and
/// start a read of the successor; the old read then fails, and the successor
/// keeps its admission.
#[test]
fn replacing_pending_waker_can_replace_source_without_retiring_successor() {
    let old_log = Rc::new(Log::default());
    let new_log = Rc::new(Log::default());
    let holder = Rc::new(RefCell::new(HttpSourceHolder::new(ScriptedSource::new(
        &old_log,
        true,
        [Poll::Pending, Poll::Pending],
    ))));
    let successor = Rc::new(RefCell::new(None));
    let on_drop_holder = Rc::clone(&holder);
    let on_drop_successor = Rc::clone(&successor);
    let on_drop_log = Rc::clone(&new_log);
    let waker = owner_waker(
        None,
        Some(Box::new(move || {
            let mut holder = on_drop_holder.borrow_mut();
            holder.set_source(ScriptedSource::new(
                &on_drop_log,
                true,
                [Poll::Pending, body(b"new", true)],
            ));
            let mut read = holder.read_body_event_unboxed(9);
            assert!(poll(&mut read).is_pending());
            *on_drop_successor.borrow_mut() = Some(read);
        })),
    );
    let mut old = holder.borrow_mut().read_body_event_unboxed(7);
    assert!(
        Pin::new(&mut old)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    let Poll::Ready(Err(error)) = poll(&mut old) else {
        panic!("the old generation was replaced during reader registration");
    };
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    drop(old);
    let mut rejected = holder.borrow_mut().read_body_event_unboxed(1);
    let Poll::Ready(Err(error)) = poll(&mut rejected) else {
        panic!("the successor still owns admission");
    };
    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
    let mut next = successor
        .borrow_mut()
        .take()
        .expect("the callback admitted a read");
    let Poll::Ready(Ok(event)) = poll(&mut next) else {
        panic!("the successor completes");
    };
    assert_eq!(bytes_of(&event), b"new");
    assert_eq!(*old_log.stops.borrow(), [None]);
    assert_eq!(old_log.drops.get(), 1);
    assert!(new_log.stops.borrow().is_empty());
    assert_eq!(new_log.drops.get(), 1);
}

/// The same holds for a forwarded poll: the task a pending poll replaces is
/// dropped outside the holder's borrow, and the poll stays registered.
#[test]
fn a_forwarded_poll_drops_the_task_it_replaces_outside_the_holder_borrow() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(
        &log,
        true,
        [Poll::Pending, Poll::Pending],
    ));
    let probe = holder.readable_probe();
    let borrowed = Rc::new(Cell::new(None));
    let on_drop_borrowed = Rc::clone(&borrowed);
    let waker = owner_waker(
        None,
        Some(Box::new(move || {
            on_drop_borrowed.set(Some(borrowed_during(&*probe)));
        })),
    );
    assert!(
        holder
            .poll_body_event(&mut Context::from_waker(&waker), 7)
            .is_pending()
    );
    drop(waker);
    assert!(
        holder
            .poll_body_event(&mut Context::from_waker(Waker::noop()), 7)
            .is_pending()
    );
    assert_eq!(
        borrowed.get(),
        Some(false),
        "the replaced task is dropped with the holder's state free"
    );
    assert_eq!(*log.polls.borrow(), [7, 7]);
}

/// Dropping a pending read releases its admission before its task is dropped,
/// so that destructor can start the next read of the same generation.
#[test]
fn pending_read_waker_drop_can_admit_same_generation_successor() {
    let log = Rc::new(Log::default());
    let holder = Rc::new(RefCell::new(HttpSourceHolder::new(ScriptedSource::new(
        &log,
        true,
        [Poll::Pending, Poll::Pending, body(b"next", true)],
    ))));
    let successor = Rc::new(RefCell::new(None));
    let on_drop_holder = Rc::clone(&holder);
    let on_drop_successor = Rc::clone(&successor);
    let waker = owner_waker(
        None,
        Some(Box::new(move || {
            let mut read = on_drop_holder.borrow_mut().read_body_event_unboxed(9);
            assert!(poll(&mut read).is_pending());
            *on_drop_successor.borrow_mut() = Some(read);
        })),
    );
    let mut old = holder.borrow_mut().read_body_event_unboxed(7);
    assert!(
        Pin::new(&mut old)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    drop(old);
    let mut rejected = holder.borrow_mut().read_body_event_unboxed(1);
    let Poll::Ready(Err(error)) = poll(&mut rejected) else {
        panic!("the reentrant read still owns admission");
    };
    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
    let mut next = successor
        .borrow_mut()
        .take()
        .expect("the callback admitted a read");
    let Poll::Ready(Ok(event)) = poll(&mut next) else {
        panic!("the successor completes");
    };
    assert_eq!(bytes_of(&event), b"next");
    assert_eq!(*log.polls.borrow(), [7, 9, 9]);
    assert!(log.stops.borrow().is_empty());
    assert_eq!(log.drops.get(), 1);
}

/// If waking a pending forwarded poll panics during a release, the source is
/// stopped and dropped instead of returned, and the panic resumes.
#[test]
fn release_wake_panic_stops_and_drops_detached_source() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    let probe = holder.readable_probe();
    let observation = Rc::new(Cell::new(None));
    let on_wake_observation = Rc::clone(&observation);
    let waker = owner_waker(
        Some(Box::new(move || {
            on_wake_observation.set(Some(probe()));
            panic!("released reader wake");
        })),
        None,
    );
    assert!(
        holder
            .poll_body_event(&mut Context::from_waker(&waker), 7)
            .is_pending()
    );
    drop(waker);
    let panic = catch_unwind(AssertUnwindSafe(|| holder.release()))
        .err()
        .expect("the released reader wake panics");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"released reader wake"));
    assert_eq!(observation.get(), Some(false));
    assert_eq!(*log.stops.borrow(), [None]);
    assert_eq!(log.drops.get(), 1);
    assert!(!holder.readable());
    assert!(holder.release().expect("no admitted read").is_none());
}

/// A retired pending read's task is woken and dropped in separate panic
/// containment, after the source is stopped and dropped: a wake that panics
/// and a drop that panics do not abort the process, and the first panic wins.
#[test]
fn pending_read_wake_and_drop_panics_follow_source_retirement() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    let probe = holder.readable_probe();
    let observation = Rc::new(Cell::new(None));
    let on_wake_observation = Rc::clone(&observation);
    let on_wake_log = Rc::clone(&log);
    let reader_dropped = Rc::new(Cell::new(false));
    let on_drop = Rc::clone(&reader_dropped);
    let waker = owner_waker(
        Some(Box::new(move || {
            on_wake_observation.set(Some((
                probe(),
                on_wake_log.stops.borrow().len(),
                on_wake_log.drops.get(),
            )));
            panic!("retired reader wake");
        })),
        Some(Box::new(move || {
            on_drop.set(true);
            panic!("retired reader drop");
        })),
    );
    let mut read = holder.read_body_event_unboxed(7);
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    let panic = catch_unwind(AssertUnwindSafe(|| {
        holder.clear(Some(HttpErrorCode::CANCEL))
    }))
    .expect_err("the retired reader wake panics");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"retired reader wake"));
    assert!(
        reader_dropped.get(),
        "reader destruction was attempted after wake panicked"
    );
    assert_eq!(observation.get(), Some((false, 1, 1)));
    assert_eq!(*log.stops.borrow(), [Some(HttpErrorCode::CANCEL)]);
    assert_eq!(log.drops.get(), 1);
    let Poll::Ready(Err(error)) = poll(&mut read) else {
        panic!("the read was invalidated before waking its reader");
    };
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
}

/// Dropping a pending read whose task's destructor panics releases admission
/// first and resumes the panic; while the thread is already unwinding, the
/// destructor's panic is contained instead of aborting the process.
#[test]
fn a_dropped_pending_read_contains_its_task_drop_panic_while_unwinding() {
    for unwinding in [false, true] {
        let log = Rc::new(Log::default());
        let mut holder = HttpSourceHolder::new(ScriptedSource::new(
            &log,
            true,
            [Poll::Pending, body(b"after", true)],
        ));
        let waker = owner_waker(None, Some(Box::new(|| panic!("abandoned reader drop"))));
        let mut read = holder.read_body_event_unboxed(7);
        assert!(
            Pin::new(&mut read)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        let panic = catch_unwind(AssertUnwindSafe(move || {
            let _read = read;
            if unwinding {
                panic!("already unwinding");
            }
        }))
        .expect_err("a panic leaves the drop");
        let expected = if unwinding {
            "already unwinding"
        } else {
            "abandoned reader drop"
        };
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&expected),
            "unwinding {unwinding}"
        );
        let mut next = holder.read_body_event_unboxed(9);
        let Poll::Ready(Ok(event)) = poll(&mut next) else {
            panic!("unwinding {unwinding}: the dropped read released admission");
        };
        assert_eq!(bytes_of(&event), b"after");
        assert!(log.stops.borrow().is_empty());
    }
}

/// Counts wakes; its strong count shows whether a poll kept a clone of the task.
#[derive(Default)]
struct CountingWake(std::sync::atomic::AtomicUsize);

impl Wake for CountingWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl CountingWake {
    fn wakes(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// The holder's owner polls its source in place, with each poll's `maximum`,
/// and no read future; a terminal event consumes the source unstopped.
#[test]
fn an_exclusive_poll_serves_a_polling_source_in_place() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(
        &log,
        true,
        [body(b"first", false), Poll::Pending, body(b"last", true)],
    ));
    let mut context = Context::from_waker(Waker::noop());
    let Poll::Ready(Ok(event)) = holder.poll_body_event_exclusive(&mut context, 7) else {
        panic!("the first poll is ready");
    };
    assert_eq!(bytes_of(&event), b"first");
    assert!(
        holder
            .poll_body_event_exclusive(&mut context, 5)
            .is_pending()
    );
    let Poll::Ready(Ok(event)) = holder.poll_body_event_exclusive(&mut context, 6) else {
        panic!("the third poll is ready");
    };
    assert_eq!(bytes_of(&event), b"last");
    assert!(event.eom());
    assert_eq!(*log.polls.borrow(), [7, 5, 6]);
    assert_eq!(log.reads.get(), 0, "no boxed read was made");
    assert!(!holder.readable(), "the terminal event consumed the source");
    assert_eq!(log.drops.get(), 1);
    assert!(log.stops.borrow().is_empty());
    let Poll::Ready(Err(error)) = holder.poll_body_event_exclusive(&mut context, 7) else {
        panic!("a consumed holder fails");
    };
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    assert_eq!(*log.polls.borrow(), [7, 5, 6]);
}

#[test]
fn an_exclusive_poll_error_is_terminal() {
    let log = Rc::new(Log::default());
    let error = HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, b"failed");
    let mut holder =
        HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Ready(Err(error))]));
    let Poll::Ready(Err(error)) =
        holder.poll_body_event_exclusive(&mut Context::from_waker(Waker::noop()), 7)
    else {
        panic!("the error is returned");
    };
    assert_eq!(error.code(), HttpErrorCode::INTERNAL_ERROR);
    assert!(!holder.readable());
    assert_eq!(log.drops.get(), 1);
    assert!(log.stops.borrow().is_empty());
}

#[test]
fn an_exclusive_poll_of_an_empty_holder_fails_dropped() {
    let mut holder = HttpSourceHolder::empty();
    let Poll::Ready(Err(error)) =
        holder.poll_body_event_exclusive(&mut Context::from_waker(Waker::noop()), 7)
    else {
        panic!("an empty holder fails");
    };
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
}

/// Only the owner can end the generation that an exclusive poll polls, so a
/// `Pending` exclusive poll does not keep a clone of its task. Ending the
/// generation does not wake anything, and a source that the owner installs after
/// that poll serves the next one. A forwarded poll still registers its task.
#[test]
fn a_pending_exclusive_poll_registers_no_task_and_leaves_no_orphan() {
    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    assert!(
        holder
            .poll_body_event_exclusive(&mut Context::from_waker(&waker), 7)
            .is_pending()
    );
    assert_eq!(Arc::strong_count(&wake), 2, "no task clone was kept");
    holder.set_source(ScriptedSource::new(&log, true, [body(b"successor", true)]));
    assert_eq!(wake.wakes(), 0, "ending the generation woke nothing");
    let Poll::Ready(Ok(event)) =
        holder.poll_body_event_exclusive(&mut Context::from_waker(&waker), 9)
    else {
        panic!("the owner's replacement serves the next poll");
    };
    assert_eq!(bytes_of(&event), b"successor");
    assert_eq!(*log.polls.borrow(), [7, 9]);
    assert_eq!(*log.stops.borrow(), [None]);

    let mut forwarded = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    assert!(
        forwarded
            .poll_body_event(&mut Context::from_waker(&waker), 7)
            .is_pending()
    );
    assert_eq!(
        Arc::strong_count(&wake),
        3,
        "a forwarded poll registers its task"
    );
    drop(forwarded);
    assert_eq!(wake.wakes(), 1);
}

/// While anything else could reach the holder's state (a read future or
/// another handle) or a forwarded poll is pending, an exclusive poll is the
/// forwarded poll, with its guarantees.
#[test]
fn an_exclusive_poll_keeps_the_forwarded_poll_guarantees_otherwise() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(
        &log,
        true,
        [Poll::Pending, body(b"read", true)],
    ));
    let mut read = holder.read_body_event_unboxed(7);
    assert!(poll(&mut read).is_pending());
    let Poll::Ready(Err(error)) =
        holder.poll_body_event_exclusive(&mut Context::from_waker(Waker::noop()), 9)
    else {
        panic!("a holder with an active read refuses");
    };
    assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
    assert_eq!(*log.polls.borrow(), [7], "the source is not polled for it");
    assert!(matches!(poll(&mut read), Poll::Ready(Ok(_))));
    drop(read);

    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    assert!(
        holder
            .poll_body_event(&mut Context::from_waker(Waker::noop()), 7)
            .is_pending()
    );
    holder.set_source(ScriptedSource::new(
        &log,
        true,
        [body(b"replacement", true)],
    ));
    let Poll::Ready(Err(error)) =
        holder.poll_body_event_exclusive(&mut Context::from_waker(Waker::noop()), 9)
    else {
        panic!("the orphaned forwarded poll fails once");
    };
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    let Poll::Ready(Ok(event)) =
        holder.poll_body_event_exclusive(&mut Context::from_waker(Waker::noop()), 9)
    else {
        panic!("then the replacement serves");
    };
    assert_eq!(bytes_of(&event), b"replacement");

    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(ScriptedSource::new(&log, true, [Poll::Pending]));
    let probe = holder.readable_probe();
    assert!(
        holder
            .poll_body_event_exclusive(&mut Context::from_waker(&waker), 7)
            .is_pending()
    );
    assert_eq!(
        Arc::strong_count(&wake),
        3,
        "with another handle to the state, the poll registers its task"
    );
    holder.clear(Some(HttpErrorCode::CANCEL));
    assert_eq!(
        wake.wakes(),
        1,
        "and is woken when the generation goes away"
    );
    assert!(!probe());
}

/// An in-place read whose source poll panics consumes the generation as an
/// error does. The source is dropped without `stop_reading`. Then the task that
/// its earlier `Pending` poll registered is dropped outside the holder's borrow,
/// and the panic continues.
#[cfg(panic = "unwind")]
#[test]
fn a_panicking_in_place_read_retires_its_source_without_stop_reading() {
    let log = Rc::new(Log::default());
    let mut holder = HttpSourceHolder::new(
        ScriptedSource::new(&log, true, [Poll::Pending]).panicking_when_exhausted("in-place poll"),
    );
    let probe = holder.readable_probe();
    let observation = Rc::new(Cell::new(None));
    let on_drop_observation = Rc::clone(&observation);
    let on_drop_log = Rc::clone(&log);
    let waker = owner_waker(
        None,
        Some(Box::new(move || {
            on_drop_observation.set(Some((probe(), on_drop_log.drops.get())));
        })),
    );
    let mut read = holder.read_body_event_unboxed(7);
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);

    let panic =
        catch_unwind(AssertUnwindSafe(|| drop(poll(&mut read)))).expect_err("the poll panics");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"in-place poll"));
    assert_eq!(
        observation.get(),
        Some((false, 1)),
        "(readable, drops) when the registered task drops"
    );
    assert!(log.stops.borrow().is_empty());
    assert_eq!(log.drops.get(), 1);
    drop(read);
    assert!(!holder.readable());
    let Poll::Ready(Err(error)) = poll(&mut holder.read_body_event_unboxed(9)) else {
        panic!("the consumed holder has nothing to read");
    };
    assert_eq!(error.code(), HttpErrorCode::DROPPED);
    drop(holder);
    assert!(log.stops.borrow().is_empty());
    assert_eq!(log.drops.get(), 1);
    assert_eq!(*log.polls.borrow(), [7, 7]);
}

#[cfg(panic = "unwind")]
#[derive(Clone, Copy, Debug)]
enum SourcePoll {
    Exclusive,
    Forwarded,
    ThroughOuterHolder,
}

/// A source poll that panics under an exclusive poll, or under the holder
/// polled as a source (directly, or by an outer holder's in-place read),
/// consumes the source as a panicking read does.
#[cfg(panic = "unwind")]
#[test]
fn a_panicking_exclusive_or_forwarded_poll_retires_its_source() {
    for path in [
        SourcePoll::Exclusive,
        SourcePoll::Forwarded,
        SourcePoll::ThroughOuterHolder,
    ] {
        let log = Rc::new(Log::default());
        let source = ScriptedSource::new(&log, true, []).panicking_when_exhausted("source poll");
        let mut holder = match path {
            SourcePoll::Exclusive | SourcePoll::Forwarded => HttpSourceHolder::new(source),
            SourcePoll::ThroughOuterHolder => {
                HttpSourceHolder::new(Box::new(HttpSourceHolder::new(source)))
            }
        };
        let poll_holder = |holder: &mut HttpSourceHolder| {
            let mut context = Context::from_waker(Waker::noop());
            match path {
                SourcePoll::Exclusive => holder.poll_body_event_exclusive(&mut context, 7),
                SourcePoll::Forwarded => holder.poll_body_event(&mut context, 7),
                SourcePoll::ThroughOuterHolder => poll(&mut holder.read_body_event_unboxed(7)),
            }
        };

        let panic = catch_unwind(AssertUnwindSafe(|| drop(poll_holder(&mut holder))))
            .expect_err("the source poll panics");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"source poll"),
            "{path:?}"
        );
        assert!(log.stops.borrow().is_empty(), "{path:?}");
        assert_eq!(
            log.drops.get(),
            1,
            "{path:?}: dropped before the panic continues"
        );
        assert!(!holder.readable(), "{path:?}");
        let Poll::Ready(Err(error)) = poll_holder(&mut holder) else {
            panic!("{path:?}: the next poll fails");
        };
        assert_eq!(error.code(), HttpErrorCode::DROPPED, "{path:?}");
        drop(holder);
        assert!(log.stops.borrow().is_empty(), "{path:?}");
        assert_eq!(log.drops.get(), 1, "{path:?}");
        assert_eq!(*log.polls.borrow(), [7], "{path:?}");
    }
}

#[derive(Default)]
struct HeaderLog {
    polls: Cell<usize>,
    reads: Cell<usize>,
    stops: Cell<usize>,
    drops: Cell<usize>,
}

/// Serves scripted header results, one per `poll_header_event` call.
struct ScriptedHeaderSource {
    log: Rc<HeaderLog>,
    script: VecDeque<Poll<Result<HttpHeaderEvent, HttpError>>>,
}

impl ScriptedHeaderSource {
    fn new(
        log: &Rc<HeaderLog>,
        script: impl IntoIterator<Item = Poll<Result<HttpHeaderEvent, HttpError>>>,
    ) -> Box<Self> {
        Box::new(Self {
            log: Rc::clone(log),
            script: script.into_iter().collect(),
        })
    }
}

impl HttpSource for ScriptedHeaderSource {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        self.log.reads.set(self.log.reads.get() + 1);
        Box::pin(std::future::pending())
    }

    fn read_body_event(
        &mut self,
        _maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        unreachable!("the test reads only headers")
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {
        self.log.stops.set(self.log.stops.get() + 1);
    }

    fn polls_header_events(&self) -> bool {
        true
    }

    fn poll_header_event(
        &mut self,
        _context: &mut Context<'_>,
    ) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        self.log.polls.set(self.log.polls.get() + 1);
        self.script.pop_front().expect("a scripted header result")
    }
}

impl Drop for ScriptedHeaderSource {
    fn drop(&mut self) {
        self.log.drops.set(self.log.drops.get() + 1);
    }
}

fn header(eom: bool) -> Poll<Result<HttpHeaderEvent, HttpError>> {
    let mut message = HttpMessage::new();
    message.set_status_code(200).expect("a valid status");
    Poll::Ready(Ok(
        HttpHeaderEvent::new(message, eom).expect("a final header")
    ))
}

#[test]
fn a_polling_source_serves_holder_header_reads_in_place() {
    for eom in [false, true] {
        let log = Rc::new(HeaderLog::default());
        let mut holder = HttpSourceHolder::new(ScriptedHeaderSource::new(
            &log,
            [Poll::Pending, header(eom)],
        ));
        let mut read = holder.read_header_event_unboxed();
        assert!(poll(&mut read).is_pending());
        assert_eq!(
            holder.release().err(),
            Some(SourceReleaseError::ReadInProgress),
            "a pending read keeps its admission"
        );
        let Poll::Ready(Ok(event)) = poll(&mut read) else {
            panic!("eom {eom}: the second poll is ready");
        };
        assert_eq!(event.eom(), eom);
        assert_eq!(
            log.polls.get(),
            2,
            "eom {eom}: every poll reaches the source"
        );
        assert_eq!(log.reads.get(), 0, "eom {eom}: no boxed read was made");
        assert_eq!(
            holder.readable(),
            !eom,
            "only a terminal header consumes the source"
        );
        assert_eq!(log.drops.get(), usize::from(eom));
        assert_eq!(log.stops.get(), 0);
    }
}

#[test]
fn a_pending_in_place_header_read_fails_once_its_generation_goes_away() {
    for replace in [false, true] {
        let log = Rc::new(HeaderLog::default());
        let mut holder = HttpSourceHolder::new(ScriptedHeaderSource::new(&log, [Poll::Pending]));
        let mut read = holder.read_header_event_unboxed();
        assert!(poll(&mut read).is_pending());
        let successor = Rc::new(HeaderLog::default());
        if replace {
            holder.set_source(ScriptedHeaderSource::new(&successor, [header(true)]));
        } else {
            holder.clear(Some(HttpErrorCode::CANCEL));
        }
        assert_eq!(log.stops.get(), 1, "replace {replace}");
        assert_eq!(log.drops.get(), 1, "replace {replace}");
        let Poll::Ready(Err(error)) = poll(&mut read) else {
            panic!("replace {replace}: the read of a retired source fails");
        };
        assert_eq!(error.code(), HttpErrorCode::DROPPED);
        assert_eq!(log.polls.get(), 1, "the retired source is not polled again");
        assert_eq!(
            successor.polls.get(),
            0,
            "the successor waits for its own read"
        );
        assert_eq!(holder.readable(), replace);
    }
}

/// [`awaited_read_after`] for an in-place header read.
fn awaited_header_read_after(invalidation: Invalidation) -> (Option<HttpErrorCode>, Rc<HeaderLog>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async move {
        let log = Rc::new(HeaderLog::default());
        let mut holder = Some(HttpSourceHolder::new(ScriptedHeaderSource::new(
            &log,
            [Poll::Pending],
        )));
        let read = holder
            .as_mut()
            .expect("the holder is live")
            .read_header_event_unboxed();
        let reader = tokio::task::spawn_local(read);
        while log.polls.get() == 0 {
            tokio::task::yield_now().await;
        }
        let live = holder.as_mut().expect("the holder is live");
        match invalidation {
            Invalidation::Clear => live.clear(Some(HttpErrorCode::CANCEL)),
            Invalidation::StopReading => {
                HttpSource::stop_reading(live, Some(HttpErrorCode::CANCEL));
            }
            Invalidation::Replace => live.set_source(ScriptedHeaderSource::new(&log, [])),
            Invalidation::Destroy => drop(holder.take()),
        }
        let code = tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .ok()
            .map(|joined| {
                joined
                    .expect("the reader task finishes")
                    .err()
                    .expect("the read fails")
                    .code()
            });
        drop(holder);
        (code, log)
    })
}

/// A pending in-place header read whose generation goes away is woken and fails
/// `DROPPED`, as a body read does.
#[test]
fn a_pending_in_place_header_read_is_woken_when_its_source_generation_goes_away() {
    for invalidation in [
        Invalidation::Clear,
        Invalidation::StopReading,
        Invalidation::Replace,
        Invalidation::Destroy,
    ] {
        let (code, log) = awaited_header_read_after(invalidation);
        assert_eq!(
            code,
            Some(HttpErrorCode::DROPPED),
            "{invalidation:?}: the reader is woken and fails"
        );
        assert_eq!(
            log.polls.get(),
            1,
            "{invalidation:?}: the stopped source is not polled again"
        );
        let generations = match invalidation {
            Invalidation::Replace => 2,
            _ => 1,
        };
        assert_eq!(
            (log.stops.get(), log.drops.get()),
            (generations, generations),
            "{invalidation:?}: every source generation is stopped and dropped"
        );
    }
}

/// Which callback of an owned request's body source panics, after it records
/// its event.
#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum CallbackPanic {
    #[default]
    Never,
    BytesProcessed,
    SourceComplete,
}

/// Records the completions of an owned request's body source.
#[derive(Default)]
struct Completions {
    errors: RefCell<Vec<Option<HttpErrorCode>>>,
    panic: CallbackPanic,
    /// Runs at each completion, after the completion is recorded.
    on_complete: RefCell<Option<Box<dyn Fn()>>>,
}

impl HttpStreamSourceSharedCallback for Completions {
    fn bytes_processed(&self, _id: StreamId, _amount: usize, _to_acknowledge: usize) {
        if self.panic == CallbackPanic::BytesProcessed {
            panic_any("flow control");
        }
    }

    fn source_complete(&self, _id: StreamId, error: Option<HttpError>) {
        self.errors
            .borrow_mut()
            .push(error.map(|error| error.code()));
        if let Some(on_complete) = self.on_complete.borrow().as_ref() {
            on_complete();
        }
        if self.panic == CallbackPanic::SourceComplete {
            panic_any("source completion");
        }
    }
}

/// A Tokio host that counts its live sleeps, which are the armed read timers of
/// a source's waits. Unless `fires`, a sleep never fires and keeps no waker.
struct SleepCountingHost {
    sleeps: Rc<Cell<usize>>,
    fires: bool,
}

/// One live sleep of a [`SleepCountingHost`], counted until it fires or is dropped.
struct LiveSleep(Rc<Cell<usize>>);

impl Drop for LiveSleep {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

impl LocalHost for SleepCountingHost {
    fn spawn_local(&self, future: LocalFuture) {
        TokioHost.spawn_local(future);
    }

    fn now(&self) -> Instant {
        TokioHost.now()
    }

    fn sleep_until(&self, deadline: Instant) -> LocalFuture {
        self.sleeps.set(self.sleeps.get() + 1);
        let live = LiveSleep(Rc::clone(&self.sleeps));
        if !self.fires {
            return Box::pin(async move {
                let _live = live;
                std::future::pending::<()>().await;
            });
        }
        let sleep = TokioHost.sleep_until(deadline);
        Box::pin(async move {
            sleep.await;
            drop(live);
        })
    }

    fn yield_to_io(&self) -> LocalFuture {
        TokioHost.yield_to_io()
    }
}

const READ_TIMEOUT: Duration = Duration::from_secs(1);

/// The holders through which a test reads the request body of an owned driver.
#[derive(Clone, Copy, Debug)]
enum OwnedChain {
    /// A holder of the request source, as a session-level application reads it.
    Direct,
    /// The request that the server's handler adapter gives a handler: a holder
    /// of a hybrid source that supplies the head before the body of the request
    /// source's own holder.
    Handler,
    /// An echo response: a holder of a hybrid source that supplies a 200 head
    /// before the body of that handler request.
    Echo,
}

const CHAINS: [OwnedChain; 3] = [OwnedChain::Direct, OwnedChain::Handler, OwnedChain::Echo];

/// The request body source that an owned driver builds, after its head.
struct OwnedBody {
    body: HttpIngressBody,
    head: HttpMessage,
    producer: HttpStreamSourceProducer,
    completions: Rc<Completions>,
    sleeps: Rc<Cell<usize>>,
}

/// An owned request body whose source has a read timeout of `read_timeout`,
/// unless it is zero.
fn owned_body(read_timeout: Duration, panic: CallbackPanic) -> OwnedBody {
    owned_body_with_timers(read_timeout, panic, true)
}

/// [`owned_body`] on a host whose read timers fire only if `timers_fire`.
fn owned_body_with_timers(
    read_timeout: Duration,
    panic: CallbackPanic,
    timers_fire: bool,
) -> OwnedBody {
    let completions = Rc::new(Completions {
        panic,
        ..Completions::default()
    });
    let sleeps = Rc::new(Cell::new(0));
    let body = HttpIngressBody::new_shared(
        StreamId::new(1),
        Rc::clone(&completions) as Rc<dyn HttpStreamSourceSharedCallback>,
        65_535,
        Host::new(Rc::new(SleepCountingHost {
            sleeps: Rc::clone(&sleeps),
            fires: timers_fire,
        })),
    )
    .expect("a valid receive window");
    let mut head = HttpMessage::new();
    head.set_method(HttpMethod::Post).expect("a valid method");
    head.set_url(b"/upload", false).expect("a valid URL");
    assert!(body.initialize_body_only(&mut head, false));
    let producer = body.producer();
    if !read_timeout.is_zero() {
        assert!(producer.set_read_timeout(read_timeout));
    }
    OwnedBody {
        body,
        head,
        producer,
        completions,
        sleeps,
    }
}

struct OwnedRequest {
    holder: HttpSourceHolder,
    producer: HttpStreamSourceProducer,
    completions: Rc<Completions>,
    sleeps: Rc<Cell<usize>>,
}

impl OwnedBody {
    fn read_through(self, chain: OwnedChain) -> OwnedRequest {
        let source = self.body.into_source_owner().into_source_holder();
        let holder = match chain {
            OwnedChain::Direct => source,
            OwnedChain::Handler | OwnedChain::Echo => {
                let head = HttpHeaderEvent::new(self.head, false).expect("a request head");
                let request = HttpSourceHolder::new(Box::new(HttpHybridSource::from_header_event(
                    head, source,
                )));
                match chain {
                    OwnedChain::Echo => HttpSourceHolder::new(Box::new(hybrid_over(request))),
                    _ => request,
                }
            }
        };
        OwnedRequest {
            holder,
            producer: self.producer,
            completions: self.completions,
            sleeps: self.sleeps,
        }
    }
}

fn owned_request(chain: OwnedChain) -> OwnedRequest {
    owned_body(READ_TIMEOUT, CallbackPanic::Never).read_through(chain)
}

fn token() -> BufQueue {
    BufQueue::from_bytes(Bytes::from_static(b"token"), 5).expect("body fits")
}

/// Reads the suspend that an empty request returns first, so that the next read
/// waits.
fn take_suspend(holder: &mut HttpSourceHolder) {
    let Poll::Ready(Ok(suspend)) = poll(&mut holder.read_body_event_unboxed(16)) else {
        panic!("the first empty read suspends");
    };
    assert_eq!(suspend.event_type(), HttpBodyEventType::Suspend);
}

/// Takes the first suspend, then starts a read that waits, polled with `waker`.
fn waiting_read(holder: &mut HttpSourceHolder, waker: &Waker) -> HolderBodyRead {
    take_suspend(holder);
    let mut read = holder.read_body_event_unboxed(16);
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(waker))
            .is_pending()
    );
    read
}

fn run_paused(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("test runtime")
        .block_on(async move {
            tokio::time::pause();
            test.await;
        });
}

/// A consumer that clears its owned request while a body read waits leaves the
/// read to observe the stop. The read keeps the source state and its timer, and
/// defers the source's completion, until its next poll returns the stop's error.
#[test]
fn a_read_waiting_on_a_cleared_owned_request_observes_the_stop() {
    run_paused(async {
        for chain in CHAINS {
            let OwnedRequest {
                mut holder,
                producer,
                completions,
                sleeps,
            } = owned_request(chain);
            let wake = Arc::new(CountingWake::default());
            let waker = Waker::from(Arc::clone(&wake));
            let mut read = waiting_read(&mut holder, &waker);
            assert_eq!(
                sleeps.get(),
                1,
                "{chain:?}: the waiting read armed its timer"
            );

            holder.clear(Some(HttpErrorCode::CANCEL));
            assert!(
                completions.errors.borrow().is_empty(),
                "{chain:?}: the waiting read defers the completion"
            );
            assert_eq!(sleeps.get(), 1, "{chain:?}");
            assert!(
                producer.is_live(),
                "{chain:?}: the read keeps the source state"
            );
            assert_eq!(wake.wakes(), 1, "{chain:?}: the stop woke the read once");

            let Poll::Ready(Err(error)) =
                Pin::new(&mut read).poll(&mut Context::from_waker(&waker))
            else {
                panic!("{chain:?}: the woken read fails");
            };
            assert_eq!(error.code(), HttpErrorCode::CANCEL, "{chain:?}");
            assert_eq!(
                *completions.errors.borrow(),
                [Some(HttpErrorCode::CANCEL)],
                "{chain:?}"
            );
            assert_eq!(sleeps.get(), 0, "{chain:?}");
            assert!(
                !producer.is_live(),
                "{chain:?}: the read released the source state"
            );
        }
    });
}

/// A read of an owned request that is cleared before the read's first poll
/// does not hold the source, which completes at the stop. The read's first
/// poll then fails with the stop's error.
#[test]
fn a_read_of_an_owned_request_cleared_before_its_first_poll_fails_with_the_stop() {
    run_paused(async {
        for chain in CHAINS {
            let OwnedRequest {
                mut holder,
                producer,
                completions,
                sleeps,
            } = owned_request(chain);
            let mut read = holder.read_body_event_unboxed(16);
            holder.clear(Some(HttpErrorCode::CANCEL));
            assert_eq!(
                *completions.errors.borrow(),
                [Some(HttpErrorCode::CANCEL)],
                "{chain:?}: the source completes at the stop"
            );
            assert!(
                producer.is_live(),
                "{chain:?}: the read keeps the source state"
            );

            let Poll::Ready(Err(error)) = poll(&mut read) else {
                panic!("{chain:?}: the read fails at once");
            };
            assert_eq!(error.code(), HttpErrorCode::CANCEL, "{chain:?}");
            assert_eq!(
                *completions.errors.borrow(),
                [Some(HttpErrorCode::CANCEL)],
                "{chain:?}"
            );
            assert_eq!(sleeps.get(), 0, "{chain:?}");
            assert!(!producer.is_live(), "{chain:?}");
        }
    });
}

/// A consumer that replaces its owned request's source while a body read waits
/// can read the replacement at once. The waiting read then fails as a stop
/// without an error makes a read fail: "Abandoned reading", or "Stopped
/// reading" for a source that drains on drop.
#[test]
fn a_read_waiting_on_a_replaced_owned_request_observes_the_stop() {
    run_paused(async {
        for chain in CHAINS {
            for drain in [false, true] {
                let body = owned_body(READ_TIMEOUT, CallbackPanic::Never);
                let _drain = drain.then(|| body.body.drain_on_drop());
                let OwnedRequest {
                    mut holder,
                    completions,
                    ..
                } = body.read_through(chain);
                let mut read = waiting_read(&mut holder, Waker::noop());
                holder.set_source(Box::new(HttpFixedSource::make_fixed_body(
                    BufQueue::from_bytes(Bytes::from_static(b"next"), 4).expect("body fits"),
                )));
                let Poll::Ready(Ok(event)) = poll(&mut holder.read_body_event_unboxed(16)) else {
                    panic!("{chain:?}, drain {drain}: the replacement is read at once");
                };
                assert_eq!(bytes_of(&event), b"next", "{chain:?}, drain {drain}");
                assert!(
                    completions.errors.borrow().is_empty(),
                    "{chain:?}, drain {drain}: the waiting read defers the completion"
                );

                let Poll::Ready(Err(error)) = poll(&mut read) else {
                    panic!("{chain:?}, drain {drain}: the waiting read fails");
                };
                assert_eq!(error.code(), HttpErrorCode::NO_ERROR, "{chain:?}");
                let message: &[u8] = if drain {
                    b"Stopped reading"
                } else {
                    b"Abandoned reading"
                };
                assert_eq!(error.message(), message, "{chain:?}, drain {drain}");
                let completed: &[Option<HttpErrorCode>] = if drain {
                    &[]
                } else {
                    &[Some(HttpErrorCode::NO_ERROR)]
                };
                assert_eq!(
                    *completions.errors.borrow(),
                    completed,
                    "{chain:?}, drain {drain}"
                );
            }
        }
    });
}

/// Dropping an owned request's holder while a body read waits stops the source
/// as clearing it without an error does.
#[test]
fn a_read_waiting_on_a_dropped_owned_request_holder_observes_the_stop() {
    run_paused(async {
        for chain in CHAINS {
            let OwnedRequest {
                mut holder,
                producer,
                completions,
                sleeps,
            } = owned_request(chain);
            let mut read = waiting_read(&mut holder, Waker::noop());
            drop(holder);
            assert!(
                completions.errors.borrow().is_empty(),
                "{chain:?}: the waiting read defers the completion"
            );
            assert_eq!(sleeps.get(), 1, "{chain:?}");
            assert!(
                producer.is_live(),
                "{chain:?}: the read keeps the source state"
            );

            let Poll::Ready(Err(error)) = poll(&mut read) else {
                panic!("{chain:?}: the waiting read fails");
            };
            assert_eq!(
                (error.code(), error.message()),
                (HttpErrorCode::NO_ERROR, &b"Abandoned reading"[..]),
                "{chain:?}"
            );
            assert_eq!(
                *completions.errors.borrow(),
                [Some(HttpErrorCode::NO_ERROR)],
                "{chain:?}"
            );
            assert_eq!(sleeps.get(), 0, "{chain:?}");
            assert!(!producer.is_live(), "{chain:?}");
        }
    });
}

/// A handler that drops a waiting body read of an owned request ends the
/// source's read at once: the read timer is disarmed and the source completes
/// as soon as it can, and a read of the source released from the holder is
/// admitted.
#[test]
fn a_dropped_owned_request_read_ends_the_source_read_at_once() {
    run_paused(async {
        for chain in CHAINS {
            let OwnedRequest {
                mut holder,
                producer,
                completions,
                sleeps,
            } = owned_request(chain);
            let read = waiting_read(&mut holder, Waker::noop());
            assert_eq!(
                sleeps.get(),
                1,
                "{chain:?}: the waiting read armed its timer"
            );
            assert!(producer.abort(HttpErrorCode::TRANSPORT_READ_ERROR, b"gone"));
            assert!(
                completions.errors.borrow().is_empty(),
                "{chain:?}: the waiting read holds the source"
            );

            drop(read);
            assert_eq!(
                sleeps.get(),
                0,
                "{chain:?}: dropping the read disarmed its timer"
            );
            assert_eq!(
                *completions.errors.borrow(),
                [None],
                "{chain:?}: dropping the read completed the source"
            );

            let mut source = holder
                .release()
                .expect("no read is active")
                .expect("the holder held the source");
            let Poll::Ready(Err(error)) = poll(&mut source.read_body_event(16)) else {
                panic!("{chain:?}: a read of the released source fails with the abort");
            };
            assert_eq!(
                error.code(),
                HttpErrorCode::TRANSPORT_READ_ERROR,
                "{chain:?}"
            );
            assert_eq!(*completions.errors.borrow(), [None], "{chain:?}");
        }
    });
}

/// After a waiting body read of an owned request is dropped, with or without a
/// read timeout, a read of the source released from the holder waits, and the
/// next body wakes it.
#[test]
fn a_read_after_a_dropped_owned_request_read_is_woken_by_the_next_body() {
    run_paused(async {
        for chain in CHAINS {
            for read_timeout in [READ_TIMEOUT, Duration::ZERO] {
                let OwnedRequest {
                    mut holder,
                    producer,
                    completions,
                    sleeps,
                } = owned_body(read_timeout, CallbackPanic::Never).read_through(chain);
                drop(waiting_read(&mut holder, Waker::noop()));
                assert_eq!(sleeps.get(), 0, "{chain:?}, {read_timeout:?}");
                assert!(
                    completions.errors.borrow().is_empty(),
                    "{chain:?}, {read_timeout:?}"
                );

                let mut source = holder
                    .release()
                    .expect("no read is active")
                    .expect("the holder held the source");
                let wake = Arc::new(CountingWake::default());
                let waker = Waker::from(Arc::clone(&wake));
                let mut context = Context::from_waker(&waker);
                let mut read = source.read_body_event(16);
                assert!(
                    read.as_mut().poll(&mut context).is_pending(),
                    "{chain:?}, {read_timeout:?}: the read is admitted and waits"
                );
                assert_eq!(producer.body(token(), 0, false), FlowControlState::Open);
                assert_eq!(
                    wake.wakes(),
                    1,
                    "{chain:?}, {read_timeout:?}: the body woke the read"
                );
                let Poll::Ready(Ok(event)) = read.as_mut().poll(&mut context) else {
                    panic!("{chain:?}, {read_timeout:?}: the woken read returns the body");
                };
                assert_eq!(bytes_of(&event), b"token", "{chain:?}, {read_timeout:?}");
            }
        }
    });
}

/// A body read of an owned request that returns the terminal event completes
/// the source once and empties every holder. Dropping the outer holder
/// afterwards does not stop the source again.
#[test]
fn a_terminal_owned_request_read_completes_the_source_once() {
    run_paused(async {
        for chain in CHAINS {
            let OwnedRequest {
                mut holder,
                producer,
                completions,
                sleeps,
            } = owned_request(chain);
            assert_eq!(producer.body(token(), 0, true), FlowControlState::Open);
            let Poll::Ready(Ok(event)) = poll(&mut holder.read_body_event_unboxed(16)) else {
                panic!("{chain:?}: the queued body is read");
            };
            assert_eq!(bytes_of(&event), b"token", "{chain:?}");
            assert!(event.eom(), "{chain:?}");
            assert_eq!(*completions.errors.borrow(), [None], "{chain:?}");
            assert!(
                !holder.readable(),
                "{chain:?}: the terminal event consumed the request"
            );
            assert!(
                !producer.is_live(),
                "{chain:?}: every holder dropped the source"
            );

            drop(holder);
            assert_eq!(
                *completions.errors.borrow(),
                [None],
                "{chain:?}: the source was not stopped again"
            );
            assert_eq!(sleeps.get(), 0, "{chain:?}");
        }
    });
}

/// A body read of an owned request that waits past the source's read timeout
/// fails with `READ_TIMEOUT`, which completes the source and ends the request.
#[test]
fn an_owned_request_read_times_out_while_it_waits() {
    run_paused(async {
        for chain in CHAINS {
            let OwnedRequest {
                mut holder,
                producer,
                completions,
                sleeps,
            } = owned_request(chain);
            let start = tokio::time::Instant::now();
            let read = waiting_read(&mut holder, Waker::noop());
            assert_eq!(sleeps.get(), 1, "{chain:?}");

            let Err(error) = read.await else {
                panic!("{chain:?}: the read times out");
            };
            assert!(start.elapsed() >= READ_TIMEOUT, "{chain:?}");
            assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT, "{chain:?}");
            assert_eq!(error.message(), b"Read timeout after 1000", "{chain:?}");
            assert_eq!(
                *completions.errors.borrow(),
                [Some(HttpErrorCode::READ_TIMEOUT)],
                "{chain:?}"
            );
            assert_eq!(sleeps.get(), 0, "{chain:?}");
            assert!(!holder.readable(), "{chain:?}: the error ended the request");
            assert!(
                !producer.is_live(),
                "{chain:?}: every holder dropped the source"
            );
        }
    });
}

/// A handler's read of a request whose source holder still has a read of its
/// own fails as a second read of that holder does, which ends the request and
/// stops the source.
#[test]
fn a_handler_read_over_a_request_holder_with_an_active_read_fails() {
    run_paused(async {
        let OwnedBody {
            body,
            head,
            producer,
            completions,
            ..
        } = owned_body(READ_TIMEOUT, CallbackPanic::Never);
        let mut source = body.into_source_owner().into_source_holder();
        let mut earlier = source.read_body_event_unboxed(16);
        let head = HttpHeaderEvent::new(head, false).expect("a request head");
        let mut holder =
            HttpSourceHolder::new(Box::new(HttpHybridSource::from_header_event(head, source)));
        let Poll::Ready(Err(error)) = poll(&mut holder.read_body_event_unboxed(16)) else {
            panic!("the handler's read fails at once");
        };
        assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
        assert_eq!(error.message(), b"HTTP source already has an active read");
        assert!(!holder.readable(), "the error ended the request");
        assert_eq!(
            *completions.errors.borrow(),
            [Some(HttpErrorCode::NO_ERROR)]
        );

        let Poll::Ready(Err(error)) = poll(&mut earlier) else {
            panic!("the earlier read fails with the stop");
        };
        assert_eq!(
            (error.code(), error.message()),
            (HttpErrorCode::NO_ERROR, &b"Abandoned reading"[..])
        );
        assert_eq!(
            *completions.errors.borrow(),
            [Some(HttpErrorCode::NO_ERROR)]
        );
        assert!(!producer.is_live());
    });
}

/// A source callback that panics during a body read of an owned request
/// unwinds out of the read. The panic consumes the request, the source
/// completes once, and the source state is dropped.
#[cfg(panic = "unwind")]
#[test]
fn a_panicking_source_callback_unwinds_out_of_an_owned_request_read() {
    run_paused(async {
        for chain in CHAINS {
            for (panic, message, completion) in [
                (CallbackPanic::SourceComplete, "source completion", None),
                (
                    CallbackPanic::BytesProcessed,
                    "flow control",
                    Some(HttpErrorCode::NO_ERROR),
                ),
            ] {
                let OwnedRequest {
                    mut holder,
                    producer,
                    completions,
                    ..
                } = owned_body(READ_TIMEOUT, panic).read_through(chain);
                assert_eq!(producer.body(token(), 0, true), FlowControlState::Open);
                let mut read = holder.read_body_event_unboxed(16);
                let Err(payload) = catch_unwind(AssertUnwindSafe(|| poll(&mut read))) else {
                    panic!("{chain:?}: the callback's panic unwinds out of the read");
                };
                assert_eq!(payload.downcast_ref::<&str>(), Some(&message), "{chain:?}");
                assert_eq!(
                    *completions.errors.borrow(),
                    [completion],
                    "{chain:?}, {message}"
                );
                assert!(
                    !holder.readable(),
                    "{chain:?}, {message}: the panic consumed the request"
                );
                assert!(
                    !producer.is_live(),
                    "{chain:?}, {message}: the source state was dropped"
                );
            }
        }
    });
}

/// A waker whose destructor panics when a waiting body read of an owned request
/// replaces it unwinds out of the read. With or without a read timeout, the
/// read releases its wait, its timer and every waker it kept before the panic
/// consumes the request and the source completes.
#[cfg(panic = "unwind")]
#[test]
fn a_waker_panic_while_an_owned_request_read_waits_releases_the_wait() {
    run_paused(async {
        for chain in CHAINS {
            for read_timeout in [READ_TIMEOUT, Duration::ZERO] {
                let OwnedRequest {
                    mut holder,
                    producer,
                    completions,
                    sleeps,
                } = owned_body_with_timers(read_timeout, CallbackPanic::Never, false)
                    .read_through(chain);
                let first = owner_waker(None, Some(Box::new(|| panic!("waker drop"))));
                let mut read = waiting_read(&mut holder, &first);
                // The read's wait keeps the only remaining reference to the first
                // waker, because the host's read timers keep none.
                drop(first);
                let wake = Arc::new(CountingWake::default());
                let next = Waker::from(Arc::clone(&wake));
                let at_completion = Rc::new(Cell::new(None));
                let observed = Rc::clone(&at_completion);
                let live_sleeps = Rc::clone(&sleeps);
                let references = Arc::downgrade(&wake);
                *completions.on_complete.borrow_mut() = Some(Box::new(move || {
                    observed.set(Some((live_sleeps.get(), references.strong_count())));
                }));

                let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
                    Pin::new(&mut read).poll(&mut Context::from_waker(&next))
                })) else {
                    panic!(
                        "{chain:?}, {read_timeout:?}: the waker's panic unwinds out of the read"
                    );
                };
                assert_eq!(
                    payload.downcast_ref::<&str>(),
                    Some(&"waker drop"),
                    "{chain:?}, {read_timeout:?}"
                );
                assert_eq!(
                    *completions.errors.borrow(),
                    [Some(HttpErrorCode::NO_ERROR)],
                    "{chain:?}, {read_timeout:?}"
                );
                assert_eq!(
                    at_completion.get(),
                    Some((0, 2)),
                    "{chain:?}, {read_timeout:?}: (live timers, references to the next waker) when \
                     the source completes"
                );
                assert_eq!(
                    wake.wakes(),
                    0,
                    "{chain:?}, {read_timeout:?}: the source's stop does not wake the failed read"
                );
                assert!(
                    !holder.readable(),
                    "{chain:?}, {read_timeout:?}: the panic consumed the request"
                );
                assert!(!producer.is_live(), "{chain:?}, {read_timeout:?}");
            }
        }
    });
}

/// The response source that an owned client builds, read through a holder.
struct OwnedResponse {
    holder: HttpSourceHolder,
    producer: HttpStreamSourceProducer,
    completions: Rc<Completions>,
    sleeps: Rc<Cell<usize>>,
}

/// An owned response whose source has a read timeout of `read_timeout`, unless
/// it is zero.
fn owned_response(read_timeout: Duration) -> OwnedResponse {
    let completions = Rc::new(Completions::default());
    let sleeps = Rc::new(Cell::new(0));
    let source = HttpResponseSource::new_shared(
        StreamId::new(1),
        Rc::clone(&completions) as Rc<dyn HttpStreamSourceSharedCallback>,
        65_535,
        Host::new(Rc::new(SleepCountingHost {
            sleeps: Rc::clone(&sleeps),
            fires: true,
        })),
    )
    .expect("a valid receive window");
    let producer = source.producer();
    if !read_timeout.is_zero() {
        assert!(producer.set_read_timeout(read_timeout));
    }
    OwnedResponse {
        holder: source.into_source_owner().into_source_holder(),
        producer,
        completions,
        sleeps,
    }
}

fn ok_response() -> HttpMessage {
    let mut head = HttpMessage::new();
    head.set_status_code(200).expect("a valid status");
    head
}

/// A consumer that clears its owned response while a head read waits leaves
/// the read to observe the stop, with or without a read timeout. The read keeps
/// the source state and its timer, and defers the source's completion, until
/// its next poll returns the stop's error.
#[test]
fn a_head_read_waiting_on_a_cleared_owned_response_observes_the_stop() {
    run_paused(async {
        for read_timeout in [READ_TIMEOUT, Duration::ZERO] {
            let OwnedResponse {
                mut holder,
                producer,
                completions,
                sleeps,
            } = owned_response(read_timeout);
            let timers = usize::from(!read_timeout.is_zero());
            let wake = Arc::new(CountingWake::default());
            let waker = Waker::from(Arc::clone(&wake));
            let mut context = Context::from_waker(&waker);
            let mut read = holder.read_header_event_unboxed();
            assert!(
                Pin::new(&mut read).poll(&mut context).is_pending(),
                "{read_timeout:?}"
            );
            assert_eq!(sleeps.get(), timers, "{read_timeout:?}");

            holder.clear(Some(HttpErrorCode::CANCEL));
            assert!(
                completions.errors.borrow().is_empty(),
                "{read_timeout:?}: the waiting read defers the completion"
            );
            assert_eq!(sleeps.get(), timers, "{read_timeout:?}");
            assert!(
                producer.is_live(),
                "{read_timeout:?}: the read keeps the source state"
            );
            assert_eq!(
                wake.wakes(),
                1,
                "{read_timeout:?}: the stop woke the read once"
            );

            let Poll::Ready(Err(error)) = Pin::new(&mut read).poll(&mut context) else {
                panic!("{read_timeout:?}: the woken read fails");
            };
            assert_eq!(error.code(), HttpErrorCode::CANCEL, "{read_timeout:?}");
            assert_eq!(
                *completions.errors.borrow(),
                [Some(HttpErrorCode::CANCEL)],
                "{read_timeout:?}"
            );
            assert_eq!(sleeps.get(), 0, "{read_timeout:?}");
            assert!(
                !producer.is_live(),
                "{read_timeout:?}: the read released the source state"
            );
        }
    });
}

/// Dropping a waiting head read of an owned response ends the source's read at
/// once, with or without a read timeout: the read timer is disarmed, and a head
/// read of the source released from the holder waits until the head wakes it.
#[test]
fn a_head_read_after_a_dropped_owned_response_head_read_is_woken_by_the_head() {
    run_paused(async {
        for read_timeout in [READ_TIMEOUT, Duration::ZERO] {
            let OwnedResponse {
                mut holder,
                producer,
                completions,
                sleeps,
            } = owned_response(read_timeout);
            let mut read = holder.read_header_event_unboxed();
            assert!(poll(&mut read).is_pending(), "{read_timeout:?}");
            drop(read);
            assert_eq!(
                sleeps.get(),
                0,
                "{read_timeout:?}: dropping the read disarmed its timer"
            );
            assert!(completions.errors.borrow().is_empty(), "{read_timeout:?}");

            let mut source = holder
                .release()
                .expect("no read is active")
                .expect("the holder held the source");
            let wake = Arc::new(CountingWake::default());
            let waker = Waker::from(Arc::clone(&wake));
            let mut context = Context::from_waker(&waker);
            let mut read = source.read_header_event();
            assert!(
                read.as_mut().poll(&mut context).is_pending(),
                "{read_timeout:?}: the read is admitted and waits"
            );
            assert!(producer.headers(ok_response(), false));
            assert_eq!(wake.wakes(), 1, "{read_timeout:?}: the head woke the read");
            let Poll::Ready(Ok(mut event)) = read.as_mut().poll(&mut context) else {
                panic!("{read_timeout:?}: the woken read returns the head");
            };
            assert_eq!(
                event.headers_mut().status_code(),
                Ok(200),
                "{read_timeout:?}"
            );
        }
    });
}

/// A head read of an owned response that returns a terminal head completes the
/// source once and empties the holder. Dropping the holder afterwards does not
/// stop the source again.
#[test]
fn a_terminal_owned_response_head_read_completes_the_source_once() {
    run_paused(async {
        let OwnedResponse {
            mut holder,
            producer,
            completions,
            sleeps,
        } = owned_response(READ_TIMEOUT);
        assert!(producer.headers(ok_response(), true));
        let Poll::Ready(Ok(event)) = poll(&mut holder.read_header_event_unboxed()) else {
            panic!("the queued head is read");
        };
        assert!(event.eom());
        assert_eq!(*completions.errors.borrow(), [None]);
        assert!(
            !holder.readable(),
            "the terminal head consumed the response"
        );
        assert!(!producer.is_live(), "the holder dropped the source");

        drop(holder);
        assert_eq!(
            *completions.errors.borrow(),
            [None],
            "the source was not stopped again"
        );
        assert_eq!(sleeps.get(), 0);
    });
}

/// A read timeout armed while a head read of an owned response waits, as an
/// owned client arms it when its request ends, wakes the read once, and the
/// read then times out after the timeout.
#[test]
fn a_timeout_armed_while_an_owned_response_head_read_waits_times_it_out() {
    run_paused(async {
        let OwnedResponse {
            mut holder,
            producer,
            completions,
            sleeps,
        } = owned_response(Duration::ZERO);
        assert!(producer.defer_read_timeout(DeferredReadTimeout::DeferUpdates(READ_TIMEOUT)));
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut context = Context::from_waker(&waker);
        let mut read = holder.read_header_event_unboxed();
        assert!(Pin::new(&mut read).poll(&mut context).is_pending());
        assert_eq!(sleeps.get(), 0, "the untimed read arms no timer");

        let start = tokio::time::Instant::now();
        assert!(producer.arm_read_timeout());
        assert_eq!(wake.wakes(), 1, "arming the timeout woke the read");
        assert!(Pin::new(&mut read).poll(&mut context).is_pending());
        assert_eq!(sleeps.get(), 1, "the woken read armed its timer");

        let Err(error) = read.await else {
            panic!("the read times out");
        };
        assert!(start.elapsed() >= READ_TIMEOUT);
        assert_eq!(error.code(), HttpErrorCode::READ_TIMEOUT);
        assert_eq!(error.message(), b"Read timeout after 1000");
        assert_eq!(
            *completions.errors.borrow(),
            [Some(HttpErrorCode::READ_TIMEOUT)]
        );
        assert_eq!(sleeps.get(), 0);
        assert!(!holder.readable(), "the error ended the response");
        assert!(!producer.is_live(), "the holder dropped the source");
    });
}
