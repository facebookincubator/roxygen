/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Adapts the server's `HttpHandler` to the owned drivers' `OwnedApplication`.
//!
//! Each exchange invokes the handler when its request head arrives and polls the
//! handler future and the response source inline from the driver's poll, with no
//! task per request. A request without a body is first offered to
//! `HttpHandler::respond_now`, whose whole response the exchange holds inline. The
//! owned HTTP/1.1 and HTTP/2 session wrappers and the HTTP/3 listener share it.
//!
//! The exchanges of one connection share its handler and base context, and an
//! exchange clones the context only for a request it passes to `handle_request`.
//! That context carries the exchange's `ExchangeCompletion`, which retirement
//! signals after it clears the response or drops the handler future. A driver
//! that retires an exchange without waiting for its writes completes it then.
//! A panic in the cleanup, from the response source or its reads, or in a
//! finished handler future's destructor leaves the completion unconfirmed, as
//! does retirement that begins during an unwind.

use std::any::Any;
use std::cell::RefCell;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;

use roxygen_core::buf_queue::BufQueue;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::exchange::ExchangeCompletion;
use roxygen_core::exchange::ExchangeCompletionError;
use roxygen_core::exchange::ExchangeCompletionObserver;
use roxygen_core::exchange::LocalExchangeCompletionFuture;
use roxygen_core::fixed_source::get_error_response;
use roxygen_core::handler::HandlerSessionContext;
use roxygen_core::handler::HttpHandlerRef;
use roxygen_core::handler::LocalHandlerFuture;
use roxygen_core::hybrid_source::HttpHybridSource;
use roxygen_core::ids::StreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::message::HttpMessage;
use roxygen_core::source::HttpSource;
use roxygen_core::source_holder::HolderBodyRead;
use roxygen_core::source_holder::HolderHeaderRead;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_core::stream_source::HttpStreamSourceOwner;
use roxygen_runtime::panic::discard_panic;
use roxygen_session::owned::OwnedApplication;
use roxygen_session::owned::OwnedExchange;
use tokio::sync::watch;

/// Turns a handler failure into an error response that closes the connection: `408` for a
/// read timeout, `500` otherwise.
fn handler_response(
    result: Result<HttpSourceHolder, HttpError>,
) -> Result<HttpSourceHolder, HttpError> {
    let (status, body): (u16, &[u8]) = match &result {
        Ok(response) if response.readable() => return result,
        Ok(_) => (500, b"handler returned no response"),
        Err(error) if error.code() == HttpErrorCode::READ_TIMEOUT => (408, b""),
        Err(error) => (500, error.message()),
    };
    get_error_response(status, body)
        .map(|source| HttpSourceHolder::new(Box::new(source)))
        .map_err(|error| failure(error.to_string().as_bytes()))
}

fn handler_panic_error() -> HttpError {
    HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, b"request handler panicked")
}

pub(crate) fn failure(message: &[u8]) -> HttpError {
    HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, message)
}

fn failed_handler(error: HttpError) -> LocalHandlerFuture {
    Box::pin(std::future::ready(Err(error)))
}

type CompletionResult = Result<(), ExchangeCompletionError>;

enum CompletionObservation {
    Pending,
    Waiting(watch::Sender<Option<CompletionResult>>),
    Complete(CompletionResult),
}

/// One handled exchange's completion, shared by the exchange and every
/// completion its handler context hands out. The watch channel is built only
/// when a waiter arrives before retirement.
struct CompletionState(RefCell<CompletionObservation>);

impl CompletionState {
    fn new() -> Self {
        Self(RefCell::new(CompletionObservation::Pending))
    }

    fn signal(&self, result: CompletionResult) {
        let publisher = {
            let mut state = self.0.borrow_mut();
            if matches!(*state, CompletionObservation::Complete(_)) {
                return;
            }
            // The result is stored before any waiter wakes, so a waker that
            // observes the completion while it wakes sees it.
            match std::mem::replace(&mut *state, CompletionObservation::Complete(result)) {
                CompletionObservation::Waiting(publisher) => Some(publisher),
                _ => None,
            }
        };
        if let Some(publisher) = publisher {
            publisher.send_replace(Some(result));
        }
    }
}

impl ExchangeCompletionObserver for CompletionState {
    fn wait(&self) -> LocalExchangeCompletionFuture {
        let mut receiver = match &mut *self.0.borrow_mut() {
            CompletionObservation::Complete(result) => {
                return Box::pin(std::future::ready(*result));
            }
            CompletionObservation::Waiting(publisher) => publisher.subscribe(),
            state @ CompletionObservation::Pending => {
                let (publisher, receiver) = watch::channel(None);
                *state = CompletionObservation::Waiting(publisher);
                receiver
            }
        };
        Box::pin(async move {
            loop {
                if let Some(result) = *receiver.borrow_and_update() {
                    return result;
                }
                if receiver.changed().await.is_err() {
                    return Err(ExchangeCompletionError::CleanupUnconfirmed);
                }
            }
        })
    }
}

type PanicPayload = Box<dyn Any + Send>;

/// Runs an operation on the response source or one of its reads. A panic
/// leaves the exchange's cleanup unconfirmed and resumes, whether the holder
/// retired the source or the read during the unwind and discarded a
/// secondary cleanup panic, or a read's destructor panicked itself.
fn unconfirmed_on_panic<T>(unconfirmed: &mut bool, operation: impl FnOnce() -> T) -> T {
    struct Guard<'a> {
        unconfirmed: &'a mut bool,
        armed: bool,
    }

    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            if self.armed && std::thread::panicking() {
                *self.unconfirmed = true;
            }
        }
    }

    let mut guard = Guard {
        unconfirmed,
        armed: true,
    };
    let result = operation();
    guard.armed = false;
    result
}

/// Runs one cleanup step, keeping the first panic any step reports.
fn capture_panic(first: &mut Option<PanicPayload>, cleanup: impl FnOnce()) {
    if let Err(panic) = catch_unwind(AssertUnwindSafe(cleanup)) {
        if first.is_none() {
            *first = Some(panic);
        } else {
            discard_panic(panic);
        }
    }
}

/// The handler and base context that the exchanges of one connection share.
struct Shared {
    handler: HttpHandlerRef,
    base: HandlerSessionContext,
}

/// Invokes the server's handler for each exchange of one connection.
pub(crate) struct HandlerApplication {
    shared: Rc<Shared>,
}

impl HandlerApplication {
    pub(crate) fn new(handler: HttpHandlerRef, base: HandlerSessionContext) -> Self {
        Self {
            shared: Rc::new(Shared { handler, base }),
        }
    }

    fn exchange(&self, stream: StreamId) -> HandlerExchange {
        HandlerExchange {
            shared: Rc::clone(&self.shared),
            stream,
            state: ExchangeState::AwaitingRequest,
            completion: None,
            cleanup_unconfirmed: false,
        }
    }
}

impl OwnedApplication for HandlerApplication {
    type Exchange = HandlerExchange;

    fn new_exchange(&self, stream: StreamId, _ingress: IngressCompletion) -> HandlerExchange {
        self.exchange(stream)
    }

    fn new_exchange_with(
        &self,
        stream: StreamId,
        _ingress: impl FnOnce() -> IngressCompletion,
    ) -> HandlerExchange {
        self.exchange(stream)
    }
}

/// A started response body read.
enum BodyRead {
    /// A read from a source that polls its body events in place. It is polled through the
    /// exclusively owned holder with the allowance it started with.
    InPlace(u32),
    /// A read through the source's read future, held inline.
    Future(HolderBodyRead),
}

enum ExchangeState {
    AwaitingRequest,
    Handling(LocalHandlerFuture),
    Responding {
        response: HttpSourceHolder,
        header_read: Option<HolderHeaderRead>,
        body_read: Option<BodyRead>,
    },
    /// A response from `respond_now`, read as `HttpFixedSource` reads. The head
    /// is taken by the header poll, and the body by the poll that ends it.
    Fixed {
        head: Option<Box<HttpMessage>>,
        body: Option<BufQueue>,
    },
    Retired,
}

pub(crate) struct HandlerExchange {
    shared: Rc<Shared>,
    stream: StreamId,
    state: ExchangeState,
    completion: Option<Rc<CompletionState>>,
    cleanup_unconfirmed: bool,
}

impl HandlerExchange {
    /// Polls the handler future until it returns the response source.
    fn poll_handler(&mut self, context: &mut Context<'_>) -> Poll<Result<(), HttpError>> {
        loop {
            match &mut self.state {
                ExchangeState::Handling(future) => {
                    let result =
                        match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(context))) {
                            Ok(Poll::Pending) => return Poll::Pending,
                            Ok(Poll::Ready(result)) => result,
                            Err(panic) => {
                                discard_panic(panic);
                                Err(handler_panic_error())
                            }
                        };
                    let handler = std::mem::replace(&mut self.state, ExchangeState::Retired);
                    let drop_result = catch_unwind(AssertUnwindSafe(|| drop(handler)));
                    let drop_panicked = drop_result.is_err();
                    self.cleanup_unconfirmed |= drop_panicked;
                    if let Err(panic) = drop_result {
                        discard_panic(panic);
                    }
                    let result = match result {
                        Ok(response) if drop_panicked => {
                            if let Err(panic) = catch_unwind(AssertUnwindSafe(|| drop(response))) {
                                self.cleanup_unconfirmed = true;
                                discard_panic(panic);
                            }
                            Err(handler_panic_error())
                        }
                        result => result,
                    };
                    self.state = ExchangeState::Responding {
                        response: handler_response(result)?,
                        header_read: None,
                        body_read: None,
                    };
                }
                ExchangeState::Responding { .. } => return Poll::Ready(Ok(())),
                ExchangeState::AwaitingRequest
                | ExchangeState::Fixed { .. }
                | ExchangeState::Retired => {
                    return Poll::Ready(Err(HttpError::with_message(
                        HttpErrorCode::INVALID_STATE_TRANSITION,
                        b"owned exchange polled without a request",
                    )));
                }
            }
        }
    }

    /// Clears the response or drops the handler future, then signals the
    /// exchange's completion. Each cleanup step runs even when an earlier
    /// one panics. A handler future's destructor panic is contained and a
    /// response cleanup panic reaches the driver, and either leaves the
    /// completion unconfirmed. Retirement that begins during an unwind does
    /// the same, because the holder discards a cleanup panic then.
    fn retire(&mut self, error: Option<HttpErrorCode>) {
        let mut panic = None;
        let mut unconfirmed = self.cleanup_unconfirmed || std::thread::panicking();
        match std::mem::replace(&mut self.state, ExchangeState::Retired) {
            ExchangeState::Responding {
                mut response,
                header_read,
                body_read,
            } => {
                capture_panic(&mut panic, || drop(header_read));
                capture_panic(&mut panic, || drop(body_read));
                capture_panic(&mut panic, || response.clear(error));
                capture_panic(&mut panic, || drop(response));
                unconfirmed |= panic.is_some();
            }
            ExchangeState::Handling(future) => {
                if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(future))) {
                    unconfirmed = true;
                    discard_panic(payload);
                }
            }
            state @ (ExchangeState::Fixed { .. }
            | ExchangeState::AwaitingRequest
            | ExchangeState::Retired) => {
                capture_panic(&mut panic, || drop(state));
                unconfirmed |= panic.is_some();
            }
        }
        if let Some(completion) = self.completion.take() {
            let result = if unconfirmed {
                Err(ExchangeCompletionError::CleanupUnconfirmed)
            } else {
                Ok(())
            };
            capture_panic(&mut panic, || completion.signal(result));
        }
        if let Some(panic) = panic {
            if std::thread::panicking() {
                discard_panic(panic);
            } else {
                resume_unwind(panic);
            }
        }
    }

    /// Offers a request without a body to `respond_now`, under the same unwind
    /// boundary as `handle_request`. Returns the head when `respond_now`
    /// returns `None`.
    fn try_respond_now(&mut self, mut head: Box<HttpMessage>) -> Option<Box<HttpMessage>> {
        let handler = &self.shared.handler;
        let response = match catch_unwind(AssertUnwindSafe(|| handler.respond_now(&head))) {
            Ok(None) => return Some(head),
            Ok(Some(response)) => response,
            Err(panic) => {
                discard_panic(panic);
                Err(handler_panic_error())
            }
        };
        self.state = match response {
            Ok(response) => {
                let (response, body) = response.into_parts();
                *head = response;
                ExchangeState::Fixed {
                    head: Some(head),
                    body: Some(body),
                }
            }
            Err(error) => ExchangeState::Handling(failed_handler(error)),
        };
        None
    }
}

impl Drop for HandlerExchange {
    fn drop(&mut self) {
        if self.completion.is_some() {
            self.retire(None);
        }
    }
}

fn fixed_header(
    head: Option<Box<HttpMessage>>,
    body: &Option<BufQueue>,
) -> Result<HttpHeaderEvent, HttpError> {
    let head = head.ok_or_else(|| {
        HttpError::with_message(
            HttpErrorCode::INVALID_STATE_TRANSITION,
            b"response header was already read",
        )
    })?;
    HttpHeaderEvent::from_boxed_headers(head, body.as_ref().is_none_or(BufQueue::is_empty))
        .map_err(|error| failure(error.to_string().as_bytes()))
}

/// Returns `Poll` so that the event is built in place in `poll_body`'s return
/// value.
fn fixed_body(body: &mut Option<BufQueue>, maximum: u32) -> Poll<Result<HttpBodyEvent, HttpError>> {
    if let Some(rest) = body
        && rest.chain_length() > maximum as usize
    {
        let data = rest.split_at_most(maximum as usize);
        return Poll::Ready(Ok(HttpBodyEvent::body(data, false)));
    }
    let data = body.take().ok_or_else(|| {
        HttpError::with_message(HttpErrorCode::DROPPED, b"HTTP source is no longer readable")
    })?;
    Poll::Ready(Ok(HttpBodyEvent::body(data, true)))
}

impl OwnedExchange for HandlerExchange {
    fn request(&mut self, head: Box<HttpMessage>, body: HttpStreamSourceOwner, eom: bool) {
        assert!(
            matches!(self.state, ExchangeState::AwaitingRequest),
            "an exchange receives one request"
        );
        let head = if eom {
            match self.try_respond_now(head) {
                Some(head) => head,
                None => return,
            }
        } else {
            head
        };
        let future = match HttpHeaderEvent::from_boxed_headers(head, eom) {
            Ok(head) => {
                let source = if body.source().is_some() {
                    HttpHybridSource::from_header_event(head, body.into_source_holder())
                } else {
                    HttpHybridSource::from_header_event_only(head)
                }
                .with_stream_id(self.stream);
                let request = HttpSourceHolder::new(Box::new(source));
                let completion = Rc::new(CompletionState::new());
                self.completion = Some(Rc::clone(&completion));
                let Shared { handler, base } = &*self.shared;
                match base
                    .clone()
                    .with_exchange_completion(ExchangeCompletion::new(completion))
                {
                    Ok(context) => catch_unwind(AssertUnwindSafe(|| {
                        handler.handle_request(context, request)
                    }))
                    .unwrap_or_else(|panic| {
                        discard_panic(panic);
                        failed_handler(handler_panic_error())
                    }),
                    Err(error) => failed_handler(error),
                }
            }
            Err(error) => failed_handler(failure(error.to_string().as_bytes())),
        };
        self.state = ExchangeState::Handling(future);
    }

    fn poll_headers(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        if let ExchangeState::Fixed { head, body } = &mut self.state {
            return Poll::Ready(fixed_header(head.take(), body));
        }
        std::task::ready!(self.poll_handler(context))?;
        let HandlerExchange {
            state,
            cleanup_unconfirmed,
            ..
        } = self;
        let ExchangeState::Responding {
            response,
            header_read,
            ..
        } = state
        else {
            unreachable!("a polled handler leaves a response");
        };
        if header_read.is_none() {
            *header_read = Some(unconfirmed_on_panic(cleanup_unconfirmed, || {
                response.read_header_event_unboxed()
            }));
        }
        let read = header_read.as_mut().expect("the header read was started");
        let poll = unconfirmed_on_panic(cleanup_unconfirmed, || Pin::new(read).poll(context));
        let result = std::task::ready!(poll);
        let read = header_read.take();
        unconfirmed_on_panic(cleanup_unconfirmed, || drop(read));
        Poll::Ready(result)
    }

    fn poll_body(
        &mut self,
        context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        let HandlerExchange {
            state,
            cleanup_unconfirmed,
            ..
        } = self;
        let (response, body_read) = match state {
            ExchangeState::Responding {
                response,
                body_read,
                ..
            } => (response, body_read),
            ExchangeState::Fixed { body, .. } => return fixed_body(body, maximum),
            _ => {
                return Poll::Ready(Err(HttpError::with_message(
                    HttpErrorCode::INVALID_STATE_TRANSITION,
                    b"owned body polled before its head",
                )));
            }
        };
        // A pending read keeps the allowance it started with. While it waits, the
        // driver serializes no more output for this exchange, so the allowance can
        // only grow.
        if body_read.is_none() {
            *body_read = Some(unconfirmed_on_panic(cleanup_unconfirmed, || {
                if response.polls_body_events() {
                    BodyRead::InPlace(maximum)
                } else {
                    BodyRead::Future(response.read_body_event_unboxed(maximum))
                }
            }));
        }
        let read = body_read.as_mut().expect("the body read was started");
        let poll = unconfirmed_on_panic(cleanup_unconfirmed, || match read {
            BodyRead::InPlace(maximum) => response.poll_body_event_exclusive(context, *maximum),
            BodyRead::Future(read) => Pin::new(read).poll(context),
        });
        let result = std::task::ready!(poll);
        let read = body_read.take();
        unconfirmed_on_panic(cleanup_unconfirmed, || drop(read));
        Poll::Ready(result)
    }

    fn handler_active(&self) -> bool {
        matches!(self.state, ExchangeState::Handling(_))
    }

    fn fixed_response_len(&self) -> Option<usize> {
        match &self.state {
            ExchangeState::Fixed {
                head: Some(_),
                body,
            } => Some(body.as_ref().map_or(0, BufQueue::chain_length)),
            _ => None,
        }
    }

    fn cancel(&mut self, error: &HttpError, _peer_reset: bool) {
        self.retire(Some(error.code()));
    }

    fn response_complete(&mut self) {}

    fn complete(mut self) {
        self.retire(None);
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::cell::RefCell;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::Wake;
    use std::task::Waker;

    use bytes::Bytes;
    use roxygen_core::buf_queue::BufQueue;
    use roxygen_core::exchange::ExchangeCompletion;
    use roxygen_core::exchange::ExchangeCompletionError;
    use roxygen_core::handler::FixedResponse;
    use roxygen_core::handler::HttpHandler;
    use roxygen_core::source::LocalSourceFuture;
    use roxygen_core::stream_source::HttpStreamSource;
    use roxygen_runtime::keep_alive::KeepAliveOwner;

    use super::*;

    const AVAILABLE: &[u8] = b"0123456789";

    /// Returns `Pending` once for each body read, then at most `maximum` bytes of
    /// `AVAILABLE`, through `poll_body_event` when `polling`, or else through the
    /// read future, which keeps the `maximum` its read started with.
    struct OnePendingBody {
        polling: bool,
        primed: Rc<Cell<bool>>,
        maxima: Rc<RefCell<Vec<u32>>>,
    }

    fn poll_once_pending(
        primed: &Cell<bool>,
        context: &mut Context<'_>,
        maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        if !primed.replace(false) {
            primed.set(true);
            context.waker().wake_by_ref();
            return Poll::Pending;
        }
        let size = AVAILABLE.len().min(maximum as usize);
        let body = BufQueue::from_bytes(Bytes::from_static(&AVAILABLE[..size]), size)
            .expect("the body fits its queue");
        Poll::Ready(Ok(HttpBodyEvent::body(body, true)))
    }

    impl HttpSource for OnePendingBody {
        fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
            unreachable!("the exchange is already responding")
        }

        fn read_body_event(
            &mut self,
            maximum: u32,
        ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
            assert!(
                !self.polling,
                "a polling source is never read through a future"
            );
            self.maxima.borrow_mut().push(maximum);
            let primed = Rc::clone(&self.primed);
            Box::pin(std::future::poll_fn(move |context| {
                poll_once_pending(&primed, context, maximum)
            }))
        }

        fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {}

        fn polls_body_events(&self) -> bool {
            self.polling
        }

        fn poll_body_event(
            &mut self,
            context: &mut Context<'_>,
            maximum: u32,
        ) -> Poll<Result<HttpBodyEvent, HttpError>> {
            self.maxima.borrow_mut().push(maximum);
            poll_once_pending(&self.primed, context, maximum)
        }
    }

    struct NoHandler;

    impl HttpHandler for NoHandler {
        fn handle_request(
            &self,
            _context: HandlerSessionContext,
            _request: HttpSourceHolder,
        ) -> LocalHandlerFuture {
            unreachable!("the exchange is already responding")
        }
    }

    /// Finalizes `owner`, which no reference may still hold.
    fn finalize(mut owner: KeepAliveOwner<()>) {
        let mut context = Context::from_waker(std::task::Waker::noop());
        let finalized = std::pin::pin!(owner.finalize()).poll(&mut context);
        assert!(finalized.is_ready(), "no reference remains");
    }

    /// The references on `owner` besides its own.
    fn references(owner: &KeepAliveOwner<()>) -> u64 {
        owner.num_keep_alives() - 1
    }

    /// Builds an exchange in `state` whose base context holds a reference on
    /// `owner`.
    fn exchange_in(owner: &KeepAliveOwner<()>, state: ExchangeState) -> HandlerExchange {
        HandlerExchange {
            shared: Rc::new(Shared {
                handler: Rc::new(NoHandler),
                base: HandlerSessionContext::acquire(owner).expect("the owner accepts work"),
            }),
            stream: StreamId::new(1),
            state,
            completion: None,
            cleanup_unconfirmed: false,
        }
    }

    /// A body read pending when the driver's allowance grows still returns at
    /// most the allowance it started with, polled in place or read through a
    /// future.
    #[test]
    fn a_pending_body_read_keeps_the_allowance_it_started_with() {
        for polling in [false, true] {
            let maxima = Rc::new(RefCell::new(Vec::new()));
            let source = OnePendingBody {
                polling,
                primed: Rc::new(Cell::new(false)),
                maxima: Rc::clone(&maxima),
            };
            let owner = KeepAliveOwner::new(());
            let mut exchange = exchange_in(
                &owner,
                ExchangeState::Responding {
                    response: HttpSourceHolder::new(Box::new(source)),
                    header_read: None,
                    body_read: None,
                },
            );
            let mut context = Context::from_waker(std::task::Waker::noop());
            assert!(exchange.poll_body(&mut context, 3).is_pending());
            let Poll::Ready(Ok(event)) = exchange.poll_body(&mut context, 8) else {
                panic!("polling {polling}: the pending read completes");
            };
            assert_eq!(
                event.as_body().expect("a body event").chain_length(),
                3,
                "polling {polling}: the read's starting allowance"
            );
            let expected: &[u32] = if polling { &[3, 3] } else { &[3] };
            assert_eq!(*maxima.borrow(), expected, "polling {polling}");
            let Poll::Ready(Err(error)) = exchange.poll_body(&mut context, 8) else {
                panic!("polling {polling}: the consumed response fails the next read");
            };
            assert_eq!(error.code(), HttpErrorCode::DROPPED, "polling {polling}");
            exchange.complete();
            finalize(owner);
        }
    }

    fn fixed_exchange(owner: &KeepAliveOwner<()>, body: &'static [u8]) -> HandlerExchange {
        let body = BufQueue::from_bytes(Bytes::from_static(body), body.len())
            .expect("the body fits its queue");
        fixed_exchange_of(owner, body)
    }

    fn fixed_exchange_of(owner: &KeepAliveOwner<()>, body: BufQueue) -> HandlerExchange {
        let mut head = HttpMessage::new();
        head.set_status_code(200).expect("a response head");
        exchange_in(
            owner,
            ExchangeState::Fixed {
                head: Some(Box::new(head)),
                body: Some(body),
            },
        )
    }

    /// The backing of `AVAILABLE`, which counts its drops.
    struct CountedBacking(Arc<AtomicUsize>);

    impl AsRef<[u8]> for CountedBacking {
        fn as_ref(&self) -> &[u8] {
            AVAILABLE
        }
    }

    impl Drop for CountedBacking {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A queue of `AVAILABLE` with a known backing bound, over a backing that
    /// adds one to `drops` when it is dropped.
    fn counted_body(drops: &Arc<AtomicUsize>) -> BufQueue {
        let mut body = BufQueue::new(AVAILABLE.len());
        let backing = Bytes::from_owner(CountedBacking(Arc::clone(drops)));
        body.push_bytes_with_backing(backing, AVAILABLE.len())
            .expect("the body fits its queue");
        body
    }

    /// A poll whose allowance covers the rest of a fixed body ends the message
    /// with the responder's queue as it was. The queue is not split, so it
    /// keeps its backing bound and does not gain a backing lineage. An empty
    /// body ends the message at any allowance.
    #[test]
    fn a_fixed_body_that_fits_the_allowance_is_handed_out_whole() {
        let owner = KeepAliveOwner::new(());
        let mut context = Context::from_waker(std::task::Waker::noop());
        let drops = Arc::new(AtomicUsize::new(0));
        for (index, maximum) in [10, 11, u32::MAX].into_iter().enumerate() {
            let mut exchange = fixed_exchange_of(&owner, counted_body(&drops));
            let Poll::Ready(Ok(event)) = exchange.poll_body(&mut context, maximum) else {
                panic!("maximum {maximum}: a body event is ready");
            };
            assert!(event.eom(), "maximum {maximum}");
            let data = event.as_body().expect("a body event");
            assert_eq!(
                data.coalesce(usize::MAX).expect("data"),
                AVAILABLE,
                "maximum {maximum}"
            );
            assert_eq!(data.backing_capacity_upper_bound(), Some(AVAILABLE.len()));
            assert_eq!(data.backing_lineage(), None, "maximum {maximum}");
            let Poll::Ready(Err(error)) = exchange.poll_body(&mut context, maximum) else {
                panic!("maximum {maximum}: the consumed response fails the next read");
            };
            assert_eq!(error.code(), HttpErrorCode::DROPPED);
            exchange.complete();
            assert_eq!(
                drops.load(Ordering::Relaxed),
                index,
                "the event holds the body"
            );
            drop(event);
            assert_eq!(drops.load(Ordering::Relaxed), index + 1);
        }

        for maximum in [0, 8] {
            let mut exchange = fixed_exchange(&owner, b"");
            let Poll::Ready(Ok(event)) = exchange.poll_body(&mut context, maximum) else {
                panic!("maximum {maximum}: a body event is ready");
            };
            assert!(event.eom(), "maximum {maximum}");
            assert!(event.as_body().expect("a body event").is_empty());
            exchange.complete();
        }
        finalize(owner);
    }

    /// Cancelling or completing a fixed exchange drops its unread body once,
    /// before the call returns. A piece that was already read shares the
    /// backing, which is dropped with the last of them.
    #[test]
    fn retiring_a_fixed_exchange_drops_its_body_once() {
        let owner = KeepAliveOwner::new(());
        let drops = Arc::new(AtomicUsize::new(0));
        let error = HttpError::with_message(HttpErrorCode::CANCEL, b"reset");

        let mut cancelled = fixed_exchange_of(&owner, counted_body(&drops));
        cancelled.cancel(&error, true);
        assert_eq!(drops.load(Ordering::Relaxed), 1, "cancel drops the body");
        assert!(matches!(cancelled.state, ExchangeState::Retired));
        cancelled.complete();
        assert_eq!(drops.load(Ordering::Relaxed), 1, "the body is dropped once");

        fixed_exchange_of(&owner, counted_body(&drops)).complete();
        assert_eq!(drops.load(Ordering::Relaxed), 2, "complete drops the body");

        let mut context = Context::from_waker(std::task::Waker::noop());
        let mut partial = fixed_exchange_of(&owner, counted_body(&drops));
        let Poll::Ready(Ok(piece)) = partial.poll_body(&mut context, 4) else {
            panic!("a body event is ready");
        };
        assert!(!piece.eom());
        partial.cancel(&error, false);
        assert_eq!(
            drops.load(Ordering::Relaxed),
            2,
            "the piece holds the backing"
        );
        drop(piece);
        assert_eq!(drops.load(Ordering::Relaxed), 3);
        partial.complete();
        assert_eq!(drops.load(Ordering::Relaxed), 3);
        finalize(owner);
    }

    /// A fixed response splits its body by each poll's allowance and ends the
    /// message with its last byte, or with its head when the body is empty. A
    /// poll after the end fails as a consumed response source does.
    #[test]
    fn a_fixed_response_splits_its_body_by_the_allowance() {
        let owner = KeepAliveOwner::new(());
        let mut context = Context::from_waker(std::task::Waker::noop());
        let mut exchange = fixed_exchange(&owner, AVAILABLE);
        let Poll::Ready(Ok(head)) = exchange.poll_headers(&mut context) else {
            panic!("the head is ready");
        };
        assert!(!head.eom());
        assert_eq!(head.headers().response_status(), Some(200));
        let mut events = Vec::new();
        for maximum in [4, 0, 4, 100] {
            let Poll::Ready(Ok(event)) = exchange.poll_body(&mut context, maximum) else {
                panic!("a body event is ready");
            };
            let data = event.as_body().expect("a body event");
            events.push((
                data.coalesce(usize::MAX).expect("data").to_vec(),
                event.eom(),
            ));
        }
        assert_eq!(
            events,
            [
                (b"0123".to_vec(), false),
                (Vec::new(), false),
                (b"4567".to_vec(), false),
                (b"89".to_vec(), true),
            ]
        );
        let Poll::Ready(Err(error)) = exchange.poll_body(&mut context, 8) else {
            panic!("the consumed response fails the next read");
        };
        assert_eq!(error.code(), HttpErrorCode::DROPPED);
        let Poll::Ready(Err(error)) = exchange.poll_headers(&mut context) else {
            panic!("the head is read once");
        };
        assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
        assert!(!exchange.handler_active());
        exchange.complete();

        let mut exchange = fixed_exchange(&owner, b"");
        let Poll::Ready(Ok(head)) = exchange.poll_headers(&mut context) else {
            panic!("the head is ready");
        };
        assert!(head.eom(), "an empty body ends the message with its head");
        exchange.cancel(
            &HttpError::with_message(HttpErrorCode::CANCEL, b"reset"),
            true,
        );
        assert!(matches!(exchange.state, ExchangeState::Retired));
        drop(exchange);
        finalize(owner);
    }

    /// Answers from `respond_now` while `answer` is set, and otherwise keeps
    /// each context that `handle_request` receives.
    #[derive(Default)]
    struct AnswerOrKeep {
        answer: Cell<bool>,
        kept: RefCell<Vec<HandlerSessionContext>>,
    }

    impl HttpHandler for AnswerOrKeep {
        fn respond_now(&self, _request: &HttpMessage) -> Option<Result<FixedResponse, HttpError>> {
            self.answer.get().then(|| {
                let mut head = HttpMessage::new();
                head.set_status_code(204).expect("a response head");
                Ok(FixedResponse::new(head, BufQueue::new(0)))
            })
        }

        fn handle_request(
            &self,
            context: HandlerSessionContext,
            _request: HttpSourceHolder,
        ) -> LocalHandlerFuture {
            self.kept.borrow_mut().push(context);
            failed_handler(failure(b"kept"))
        }
    }

    fn request_without_body(exchange: &mut HandlerExchange) {
        request(exchange, true);
    }

    fn request(exchange: &mut HandlerExchange, eom: bool) {
        let mut head = HttpMessage::new();
        head.set_method(roxygen_core::http::HttpMethod::Get)
            .expect("a request head");
        let body =
            HttpStreamSource::new_async(Some(StreamId::new(1)), None, 8).expect("a body source");
        exchange.request(Box::new(head), HttpStreamSourceOwner::new(body), eom);
    }

    /// Answers from `respond_now` with a 200 that carries `AVAILABLE`.
    struct AnswerAvailable;

    impl HttpHandler for AnswerAvailable {
        fn respond_now(&self, _request: &HttpMessage) -> Option<Result<FixedResponse, HttpError>> {
            let mut head = HttpMessage::new();
            head.set_status_code(200).expect("a response head");
            let body = BufQueue::from_bytes(Bytes::from_static(AVAILABLE), AVAILABLE.len())
                .expect("the body fits its queue");
            Some(Ok(FixedResponse::new(head, body)))
        }

        fn handle_request(
            &self,
            _context: HandlerSessionContext,
            _request: HttpSourceHolder,
        ) -> LocalHandlerFuture {
            failed_handler(failure(b"handled"))
        }
    }

    /// Only a `respond_now` response whose head is unread reports its body's length. A request
    /// with a body goes to `handle_request` and reports nothing, as does an exchange before its
    /// request.
    #[test]
    fn fixed_response_len_reports_only_an_unread_respond_now_response() {
        let owner = KeepAliveOwner::new(());
        let base = HandlerSessionContext::acquire(&owner).expect("the owner accepts work");
        let application = HandlerApplication::new(Rc::new(AnswerAvailable), base);
        let mut context = Context::from_waker(std::task::Waker::noop());

        let mut answered = application.exchange(StreamId::new(1));
        assert_eq!(answered.fixed_response_len(), None, "before the request");
        request_without_body(&mut answered);
        assert_eq!(answered.fixed_response_len(), Some(AVAILABLE.len()));
        let Poll::Ready(Ok(head)) = answered.poll_headers(&mut context) else {
            panic!("the answer's head is ready");
        };
        assert!(!head.eom());
        assert_eq!(
            answered.fixed_response_len(),
            None,
            "after the head is read"
        );
        answered.complete();

        let mut handled = application.exchange(StreamId::new(1));
        request(&mut handled, false);
        assert!(handled.handler_active());
        assert_eq!(handled.fixed_response_len(), None, "a handled request");
        handled.complete();
        drop(application);
        finalize(owner);
    }

    /// A request answered by `respond_now` takes no keep-alive reference, and
    /// `handle_request` receives a clone of the connection's base context that
    /// keeps the owner referenced until the handler drops it. The base itself is
    /// released with the application and the last of its exchanges.
    #[test]
    fn only_a_handled_request_clones_the_base_context() {
        let owner = KeepAliveOwner::new(());
        let handler = Rc::new(AnswerOrKeep::default());
        let base =
            HandlerSessionContext::acquire_with_peer_identity(&owner, Some(Rc::from(&b"peer"[..])))
                .expect("the owner accepts work");
        let application = HandlerApplication::new(handler.clone(), base);
        assert_eq!(references(&owner), 1);

        handler.answer.set(true);
        let mut answered = application.exchange(StreamId::new(1));
        request_without_body(&mut answered);
        assert_eq!(references(&owner), 1);
        let mut context = Context::from_waker(std::task::Waker::noop());
        let Poll::Ready(Ok(head)) = answered.poll_headers(&mut context) else {
            panic!("the answer's head is ready");
        };
        assert_eq!(head.headers().response_status(), Some(204));
        assert!(head.eom());
        answered.complete();

        handler.answer.set(false);
        let mut handled = application.exchange(StreamId::new(1));
        request_without_body(&mut handled);
        assert_eq!(references(&owner), 2);
        assert_eq!(handler.kept.borrow()[0].peer_identity(), Some(&b"peer"[..]));
        assert!(handled.handler_active());
        handled.complete();
        assert_eq!(references(&owner), 2, "the handler keeps its context");
        handler.kept.borrow_mut().clear();
        assert_eq!(references(&owner), 1);

        let unrequested = application.exchange(StreamId::new(1));
        drop(application);
        assert_eq!(references(&owner), 1, "an exchange keeps the base");
        drop(unrequested);
        assert_eq!(references(&owner), 0);
        finalize(owner);
    }

    /// What a completion test's handler does with its request.
    #[derive(Clone, Copy)]
    enum CompletionBehavior {
        /// Returns a response whose head is ready and whose body never arrives.
        Respond,
        /// Never returns a response.
        Pending,
        /// Panics in the handler call itself.
        PanicCall,
        /// Panics when its future is polled.
        PanicPoll,
        /// Never returns, from a future whose destructor panics.
        PendingDropPanic,
        /// Returns a response whose `stop_reading` panics.
        StopPanic,
        /// Returns a response from a future whose destructor panics. The
        /// discarded response panics in `stop_reading` as well.
        ReadyOkDropPanic,
        /// Fails from a future whose destructor panics.
        ReadyErrDropPanic,
        /// Returns a response source that panics at one point.
        Source(SourcePanic),
    }

    /// Where a `CompletionSource` panics.
    #[derive(Clone, Copy, Debug)]
    enum SourcePanic {
        None,
        Stop,
        HeaderStart,
        HeaderPoll,
        HeaderReadDrop,
        PollsBody,
        BodyStart,
        BodyFuturePoll,
        BodyReadDrop,
        BodyPoll,
    }

    /// A future that is ready with its result and panics when it is dropped.
    struct DropPanicFuture<T>(Option<T>);

    impl<T: Unpin> Future for DropPanicFuture<T> {
        type Output = T;

        fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<T> {
            Poll::Ready(self.get_mut().0.take().expect("polled once"))
        }
    }

    impl<T> Drop for DropPanicFuture<T> {
        fn drop(&mut self) {
            panic!("future destructor panicked");
        }
    }

    #[derive(Default)]
    struct CompletionProbe {
        future_drops: AtomicUsize,
        source_stops: AtomicUsize,
        source_drops: AtomicUsize,
    }

    struct CompletionSource {
        probe: Arc<CompletionProbe>,
        panic: SourcePanic,
    }

    impl HttpSource for CompletionSource {
        fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
            assert!(
                !matches!(self.panic, SourcePanic::HeaderStart),
                "response source header read panicked"
            );
            if matches!(self.panic, SourcePanic::HeaderPoll) {
                return Box::pin(async { panic!("response header read poll panicked") });
            }
            let mut head = HttpMessage::new();
            head.set_status_code(200).expect("a response head");
            let head = Ok(HttpHeaderEvent::new(head, false).expect("a final head"));
            if matches!(self.panic, SourcePanic::HeaderReadDrop) {
                Box::pin(DropPanicFuture(Some(head)))
            } else {
                Box::pin(std::future::ready(head))
            }
        }

        fn read_body_event(
            &mut self,
            _maximum: u32,
        ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
            assert!(
                !matches!(self.panic, SourcePanic::BodyStart),
                "response source body read panicked"
            );
            if matches!(self.panic, SourcePanic::BodyFuturePoll) {
                Box::pin(async { panic!("response body read poll panicked") })
            } else if matches!(self.panic, SourcePanic::BodyReadDrop) {
                Box::pin(DropPanicFuture(Some(Ok(HttpBodyEvent::body(
                    BufQueue::new(0),
                    false,
                )))))
            } else {
                Box::pin(std::future::pending())
            }
        }

        fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {
            self.probe.source_stops.fetch_add(1, Ordering::Relaxed);
            assert!(
                !matches!(self.panic, SourcePanic::Stop),
                "response source stop panicked"
            );
        }

        fn polls_body_events(&self) -> bool {
            assert!(
                !matches!(self.panic, SourcePanic::PollsBody),
                "response source polls_body_events panicked"
            );
            matches!(self.panic, SourcePanic::BodyPoll)
        }

        fn poll_body_event(
            &mut self,
            _context: &mut Context<'_>,
            _maximum: u32,
        ) -> Poll<Result<HttpBodyEvent, HttpError>> {
            panic!("response source body poll panicked")
        }
    }

    impl Drop for CompletionSource {
        fn drop(&mut self) {
            self.probe.source_drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A handler future that never finishes and records its drop.
    struct PendingHandler {
        probe: Arc<CompletionProbe>,
        drop_panic: bool,
    }

    impl Future for PendingHandler {
        type Output = Result<HttpSourceHolder, HttpError>;

        fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
            Poll::Pending
        }
    }

    impl Drop for PendingHandler {
        fn drop(&mut self) {
            self.probe.future_drops.fetch_add(1, Ordering::Relaxed);
            assert!(!self.drop_panic, "handler future destructor panicked");
        }
    }

    /// Keeps each context's exchange completion and answers in the way that `behavior` selects.
    struct CompletionHandler {
        behavior: CompletionBehavior,
        completions: Rc<RefCell<Vec<ExchangeCompletion>>>,
        probe: Arc<CompletionProbe>,
    }

    impl HttpHandler for CompletionHandler {
        fn handle_request(
            &self,
            context: HandlerSessionContext,
            _request: HttpSourceHolder,
        ) -> LocalHandlerFuture {
            self.completions.borrow_mut().push(
                context
                    .exchange_completion()
                    .expect("the bridge attaches an exchange completion")
                    .clone(),
            );
            let probe = Arc::clone(&self.probe);
            let source = |panic| {
                HttpSourceHolder::new(Box::new(CompletionSource {
                    probe: Arc::clone(&probe),
                    panic,
                }))
            };
            match self.behavior {
                CompletionBehavior::Respond
                | CompletionBehavior::StopPanic
                | CompletionBehavior::Source(_) => {
                    let panic = match self.behavior {
                        CompletionBehavior::StopPanic => SourcePanic::Stop,
                        CompletionBehavior::Source(panic) => panic,
                        _ => SourcePanic::None,
                    };
                    Box::pin(std::future::ready(Ok(source(panic))))
                }
                CompletionBehavior::ReadyOkDropPanic => {
                    Box::pin(DropPanicFuture(Some(Ok(source(SourcePanic::Stop)))))
                }
                CompletionBehavior::ReadyErrDropPanic => {
                    Box::pin(DropPanicFuture(Some(Err(failure(b"handler failed")))))
                }
                CompletionBehavior::Pending | CompletionBehavior::PendingDropPanic => {
                    Box::pin(PendingHandler {
                        probe,
                        drop_panic: matches!(self.behavior, CompletionBehavior::PendingDropPanic),
                    })
                }
                CompletionBehavior::PanicCall => panic!("handler call panicked"),
                CompletionBehavior::PanicPoll => {
                    Box::pin(async { panic!("handler future panicked") })
                }
            }
        }
    }

    /// An application whose handler answers in the way that `behavior`
    /// selects, with the completions it keeps and its probe.
    fn completion_application(
        owner: &KeepAliveOwner<()>,
        behavior: CompletionBehavior,
    ) -> (
        HandlerApplication,
        Rc<RefCell<Vec<ExchangeCompletion>>>,
        Arc<CompletionProbe>,
    ) {
        let completions = Rc::new(RefCell::new(Vec::new()));
        let probe = Arc::new(CompletionProbe::default());
        let handler = Rc::new(CompletionHandler {
            behavior,
            completions: Rc::clone(&completions),
            probe: Arc::clone(&probe),
        });
        let base = HandlerSessionContext::acquire(owner).expect("the owner accepts work");
        (HandlerApplication::new(handler, base), completions, probe)
    }

    fn completion_result(
        completion: &ExchangeCompletion,
    ) -> Poll<Result<(), ExchangeCompletionError>> {
        let mut wait = completion.wait();
        wait.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    }

    /// Records how many response sources had been dropped when it was woken.
    struct WakeProbe {
        probe: Arc<CompletionProbe>,
        source_drops: AtomicUsize,
        wakes: AtomicUsize,
    }

    impl Wake for WakeProbe {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.source_drops.store(
                self.probe.source_drops.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
            self.wakes.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A handled request's completion stays pending while its response is
    /// live, and retirement clears the response before it wakes a waiter.
    /// Every waiter, including one that starts later, sees the same result,
    /// and retiring a second exchange does not complete the first again.
    #[test]
    fn completion_waits_for_the_response_to_clear() {
        let owner = KeepAliveOwner::new(());
        let (application, completions, probe) =
            completion_application(&owner, CompletionBehavior::Respond);
        let mut exchange = application.exchange(StreamId::new(1));
        request_without_body(&mut exchange);
        let completion = completions.borrow()[0].clone();
        assert_eq!(completion_result(&completion), Poll::Pending);

        let wake = Arc::new(WakeProbe {
            probe: Arc::clone(&probe),
            source_drops: AtomicUsize::new(0),
            wakes: AtomicUsize::new(0),
        });
        let mut first = completion.wait();
        let mut second = completion.wait();
        assert!(
            first
                .as_mut()
                .poll(&mut Context::from_waker(&Waker::from(Arc::clone(&wake))))
                .is_pending()
        );
        assert!(
            second
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        let mut context = Context::from_waker(Waker::noop());
        let Poll::Ready(Ok(head)) = exchange.poll_headers(&mut context) else {
            panic!("the response head is ready");
        };
        assert_eq!(head.headers().response_status(), Some(200));
        assert!(exchange.poll_body(&mut context, 8).is_pending());
        assert_eq!(completion_result(&completion), Poll::Pending);
        assert_eq!(probe.source_drops.load(Ordering::Relaxed), 0);

        // As a driver retiring the exchange without waiting for its writes
        // does: the unread rest of the response is cleared, not flushed.
        exchange.complete();
        assert_eq!(probe.source_stops.load(Ordering::Relaxed), 1);
        assert_eq!(probe.source_drops.load(Ordering::Relaxed), 1);
        assert_eq!(
            wake.source_drops.load(Ordering::Relaxed),
            1,
            "the response cleared before the waiter woke"
        );
        assert!(wake.wakes.load(Ordering::Relaxed) >= 1);
        assert_eq!(
            first.as_mut().poll(&mut context),
            Poll::Ready(Ok(())),
            "a waiter from before retirement"
        );
        assert_eq!(second.as_mut().poll(&mut context), Poll::Ready(Ok(())));
        assert_eq!(completion_result(&completion), Poll::Ready(Ok(())));

        let mut next = application.exchange(StreamId::new(1));
        request_without_body(&mut next);
        let next_completion = completions.borrow()[1].clone();
        assert_eq!(completion_result(&next_completion), Poll::Pending);
        next.complete();
        assert_eq!(completion_result(&next_completion), Poll::Ready(Ok(())));
        drop(application);
        finalize(owner);
    }

    /// A waker that observes the completion while retirement wakes it sees the
    /// stored result at once, confirmed or unconfirmed, and the observation
    /// does not panic on the publisher's borrow.
    #[test]
    fn completion_can_be_observed_during_notification() {
        thread_local! {
            static RECEIPT: RefCell<Option<ExchangeCompletion>> = const { RefCell::new(None) };
            static OBSERVED: Cell<Option<Result<(), ExchangeCompletionError>>> =
                const { Cell::new(None) };
            static PANICKED: Cell<bool> = const { Cell::new(false) };
        }

        struct ReentrantWake;

        impl Wake for ReentrantWake {
            fn wake(self: Arc<Self>) {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    let receipt =
                        RECEIPT.with(|slot| slot.borrow().as_ref().expect("test receipt").clone());
                    let Poll::Ready(result) = completion_result(&receipt) else {
                        panic!("the stored result is visible while a waiter wakes");
                    };
                    OBSERVED.with(|observed| observed.set(Some(result)));
                }));
                PANICKED.with(|panicked| panicked.set(panicked.get() || result.is_err()));
            }
        }

        for (behavior, expected) in [
            (CompletionBehavior::Respond, Ok(())),
            (
                CompletionBehavior::PendingDropPanic,
                Err(ExchangeCompletionError::CleanupUnconfirmed),
            ),
        ] {
            let owner = KeepAliveOwner::new(());
            let (application, completions, _probe) = completion_application(&owner, behavior);
            let mut exchange = application.exchange(StreamId::new(1));
            request_without_body(&mut exchange);
            let completion = completions.borrow()[0].clone();
            RECEIPT.with(|slot| *slot.borrow_mut() = Some(completion.clone()));
            OBSERVED.with(|observed| observed.set(None));
            PANICKED.with(|panicked| panicked.set(false));
            let waker = Waker::from(Arc::new(ReentrantWake));
            let mut wait = completion.wait();
            assert!(
                wait.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            if expected.is_ok() {
                exchange.complete();
            } else {
                exchange.cancel(
                    &HttpError::with_message(HttpErrorCode::CANCEL, b"reset"),
                    false,
                );
                drop(exchange);
            }
            RECEIPT.with(|slot| slot.borrow_mut().take());
            PANICKED.with(|panicked| assert!(!panicked.get(), "observer reentry panicked"));
            OBSERVED.with(|observed| assert_eq!(observed.get(), Some(expected)));
            assert_eq!(
                wait.as_mut().poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(expected)
            );
            drop(application);
            finalize(owner);
        }
    }

    /// Cancelling an exchange whose handler is still running drops its
    /// future and completes it, and the completion that a reset stream
    /// leaves behind does not wait for a `complete` that never comes.
    /// Dropping an exchange that a driver did not retire clears its response and
    /// completes it the same way.
    #[test]
    fn completion_signals_on_cancel_and_on_drop() {
        let owner = KeepAliveOwner::new(());
        let (application, completions, probe) =
            completion_application(&owner, CompletionBehavior::Pending);
        let mut exchange = application.exchange(StreamId::new(1));
        request_without_body(&mut exchange);
        let completion = completions.borrow()[0].clone();
        assert!(exchange.handler_active());
        exchange.cancel(
            &HttpError::with_message(HttpErrorCode::CANCEL, b"reset"),
            true,
        );
        assert_eq!(probe.future_drops.load(Ordering::Relaxed), 1);
        assert_eq!(completion_result(&completion), Poll::Ready(Ok(())));
        exchange.complete();
        assert_eq!(probe.future_drops.load(Ordering::Relaxed), 1);
        drop(application);

        let (application, completions, probe) =
            completion_application(&owner, CompletionBehavior::Respond);
        let mut exchange = application.exchange(StreamId::new(1));
        request_without_body(&mut exchange);
        let completion = completions.borrow()[0].clone();
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(
            exchange.poll_headers(&mut context),
            Poll::Ready(Ok(_))
        ));
        drop(exchange);
        assert_eq!(probe.source_stops.load(Ordering::Relaxed), 1);
        assert_eq!(probe.source_drops.load(Ordering::Relaxed), 1);
        assert_eq!(completion_result(&completion), Poll::Ready(Ok(())));
        drop(application);
        finalize(owner);
    }

    /// A handler that panics in its call or in its future is answered with
    /// an error response, and its cleanup still confirms: the completion
    /// reports the retirement, not the exchange's outcome.
    #[test]
    fn completion_confirms_after_a_handler_panic() {
        for behavior in [CompletionBehavior::PanicCall, CompletionBehavior::PanicPoll] {
            let owner = KeepAliveOwner::new(());
            let (application, completions, _probe) = completion_application(&owner, behavior);
            let mut exchange = application.exchange(StreamId::new(1));
            request_without_body(&mut exchange);
            let completion = completions.borrow()[0].clone();
            let mut context = Context::from_waker(Waker::noop());
            let Poll::Ready(Ok(head)) = exchange.poll_headers(&mut context) else {
                panic!("the panic is answered with an error response");
            };
            assert_eq!(head.headers().response_status(), Some(500));
            assert_eq!(completion_result(&completion), Poll::Pending);
            exchange.complete();
            assert_eq!(completion_result(&completion), Poll::Ready(Ok(())));
            drop(application);
            finalize(owner);
        }
    }

    /// A panic in the cleanup itself leaves the completion unconfirmed. A
    /// handler future's destructor panic stays contained, and a
    /// response source's stop panic still reaches the driver, after the
    /// source has been dropped and the completion has been signalled.
    #[test]
    fn completion_is_unconfirmed_when_the_cleanup_panics() {
        let owner = KeepAliveOwner::new(());
        let (application, completions, probe) =
            completion_application(&owner, CompletionBehavior::PendingDropPanic);
        let mut exchange = application.exchange(StreamId::new(1));
        request_without_body(&mut exchange);
        let completion = completions.borrow()[0].clone();
        exchange.cancel(
            &HttpError::with_message(HttpErrorCode::CANCEL, b"reset"),
            false,
        );
        assert_eq!(probe.future_drops.load(Ordering::Relaxed), 1);
        assert_eq!(
            completion_result(&completion),
            Poll::Ready(Err(ExchangeCompletionError::CleanupUnconfirmed))
        );
        drop(exchange);
        drop(application);

        let (application, completions, probe) =
            completion_application(&owner, CompletionBehavior::StopPanic);
        let mut exchange = application.exchange(StreamId::new(1));
        request_without_body(&mut exchange);
        let completion = completions.borrow()[0].clone();
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(
            exchange.poll_headers(&mut context),
            Poll::Ready(Ok(_))
        ));
        let retired = catch_unwind(AssertUnwindSafe(|| exchange.complete()));
        assert!(retired.is_err(), "the stop panic reaches the driver");
        assert_eq!(probe.source_drops.load(Ordering::Relaxed), 1);
        assert_eq!(
            completion_result(&completion),
            Poll::Ready(Err(ExchangeCompletionError::CleanupUnconfirmed))
        );
        drop(application);
        finalize(owner);
    }

    /// A handler future that panics when it is dropped after it finished
    /// leaves the completion unconfirmed, whether it returned a response or
    /// an error. The exchange is still answered with a 500, and a discarded
    /// response that panics as it is dropped does not change that.
    #[test]
    fn completion_is_unconfirmed_when_a_ready_handler_future_panics_on_drop() {
        for (behavior, source_drops) in [
            (CompletionBehavior::ReadyOkDropPanic, 1),
            (CompletionBehavior::ReadyErrDropPanic, 0),
        ] {
            let owner = KeepAliveOwner::new(());
            let (application, completions, probe) = completion_application(&owner, behavior);
            let mut exchange = application.exchange(StreamId::new(1));
            request_without_body(&mut exchange);
            let completion = completions.borrow()[0].clone();
            let mut context = Context::from_waker(Waker::noop());
            let Poll::Ready(Ok(head)) = exchange.poll_headers(&mut context) else {
                panic!("the destructor panic is answered with an error response");
            };
            assert_eq!(head.headers().response_status(), Some(500));
            assert_eq!(probe.source_drops.load(Ordering::Relaxed), source_drops);
            assert_eq!(completion_result(&completion), Poll::Pending);
            exchange.complete();
            assert_eq!(
                completion_result(&completion),
                Poll::Ready(Err(ExchangeCompletionError::CleanupUnconfirmed))
            );
            drop(application);
            finalize(owner);
        }
    }

    /// A panic from the response source before retirement leaves the
    /// completion unconfirmed and still reaches the driver, at the start of
    /// a header or body read, in `polls_body_events`, in a read future's
    /// poll or destructor, and in a body poll in place. The holder has
    /// already retired the source or the read during several of those
    /// unwinds.
    #[test]
    fn completion_is_unconfirmed_when_a_response_read_panics() {
        for panic in [
            SourcePanic::HeaderStart,
            SourcePanic::HeaderPoll,
            SourcePanic::HeaderReadDrop,
            SourcePanic::PollsBody,
            SourcePanic::BodyStart,
            SourcePanic::BodyFuturePoll,
            SourcePanic::BodyReadDrop,
            SourcePanic::BodyPoll,
        ] {
            let owner = KeepAliveOwner::new(());
            let (application, completions, probe) =
                completion_application(&owner, CompletionBehavior::Source(panic));
            let mut exchange = application.exchange(StreamId::new(1));
            request_without_body(&mut exchange);
            let completion = completions.borrow()[0].clone();
            let mut context = Context::from_waker(Waker::noop());
            let panicked = if matches!(
                panic,
                SourcePanic::HeaderStart | SourcePanic::HeaderPoll | SourcePanic::HeaderReadDrop
            ) {
                catch_unwind(AssertUnwindSafe(|| exchange.poll_headers(&mut context))).is_err()
            } else {
                assert!(matches!(
                    exchange.poll_headers(&mut context),
                    Poll::Ready(Ok(_))
                ));
                catch_unwind(AssertUnwindSafe(|| exchange.poll_body(&mut context, 8))).is_err()
            };
            assert!(panicked, "{panic:?}: the source panic reaches the driver");
            assert_eq!(completion_result(&completion), Poll::Pending);
            exchange.complete();
            assert_eq!(probe.source_drops.load(Ordering::Relaxed), 1);
            assert_eq!(
                completion_result(&completion),
                Poll::Ready(Err(ExchangeCompletionError::CleanupUnconfirmed))
            );
            drop(application);
            finalize(owner);
        }
    }

    /// Retirement that begins during an unwind leaves the completion
    /// unconfirmed. The holder discards the response source's stop panic
    /// while the thread is already panicking, so a dropped exchange cannot
    /// confirm a cleanup that it did not observe.
    #[test]
    fn completion_is_unconfirmed_when_retirement_begins_during_an_unwind() {
        let owner = KeepAliveOwner::new(());
        let (application, completions, probe) =
            completion_application(&owner, CompletionBehavior::StopPanic);
        let mut exchange = application.exchange(StreamId::new(1));
        request_without_body(&mut exchange);
        let completion = completions.borrow()[0].clone();
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(
            exchange.poll_headers(&mut context),
            Poll::Ready(Ok(_))
        ));
        let unwound = catch_unwind(AssertUnwindSafe(move || {
            let _exchange = exchange;
            panic!("the driver panicked");
        }));
        assert!(unwound.is_err(), "the driver's panic resumes");
        assert_eq!(probe.source_stops.load(Ordering::Relaxed), 1);
        assert_eq!(probe.source_drops.load(Ordering::Relaxed), 1);
        assert_eq!(
            completion_result(&completion),
            Poll::Ready(Err(ExchangeCompletionError::CleanupUnconfirmed))
        );
        drop(application);
        finalize(owner);
    }
}
