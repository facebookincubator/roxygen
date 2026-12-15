/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Owner-local sessions on established transports, without listener ownership.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use roxygen_core::connection::ConnectionContext;
use roxygen_core::connection::TransportSecurity;
use roxygen_core::connection::UpstreamOrigin;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::handler::FixedResponse;
use roxygen_core::handler::HandlerSessionContext;
use roxygen_core::handler::HttpHandler;
use roxygen_core::handler::HttpHandlerRef;
use roxygen_core::handler::LocalHandlerFuture;
use roxygen_core::http::CodecProtocol;
use roxygen_core::message::HttpMessage;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::cancellation::CancellationSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::cancellation::CancellationWakeRegistration;
use roxygen_runtime::worker::WorkerContext;
use roxygen_runtime::worker::WorkerHandle;
use roxygen_runtime::worker::WorkerQuiescing;
use roxygen_session::driver::RunSummary;
use roxygen_transport::byte_stream::OwnedByteStream;
use tokio::sync::watch;

use crate::acceptor::AcceptedConnectionObserver;
use crate::acceptor::AcceptedTransport;
use crate::acceptor::AcceptorConfig;
use crate::acceptor::NewConnectionFilter;
use crate::acceptor::RunFuture;
use crate::acceptor::ServerSessionConfig;
use crate::acceptor::SessionAttachment;
use crate::acceptor::SessionControl;
use crate::acceptor::attach_session;
use crate::acceptor::connection_info;

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct CompletionPauseForTest {
    pub(crate) entered: tokio::sync::oneshot::Sender<()>,
    pub(crate) release: tokio::sync::oneshot::Receiver<()>,
}

/// Options for [`serve_transport`]: the wire protocol, trusted security and routing data,
/// and the server policies to apply. Attachment does not emit handshake or worker-lifecycle
/// notifications.
pub struct ServeTransportOptions {
    #[cfg(test)]
    pub(crate) completion_pause_for_test: Option<CompletionPauseForTest>,
    pub protocol: CodecProtocol,
    pub security: TransportSecurity,
    pub upstream_origin: Option<UpstreamOrigin>,
    pub session: ServerSessionConfig,
    pub new_connection_filter: Option<Arc<dyn NewConnectionFilter>>,
    pub connection_observer: Option<Arc<dyn AcceptedConnectionObserver>>,
    pub zero_copy_enable_threshold: usize,
    /// Cancels this connection and its exchanges, independently of worker admission.
    pub cancellation: CancellationToken,
}

impl ServeTransportOptions {
    /// Creates options for the given wire protocol and immediate-hop security, with defaults
    /// for everything else.
    pub fn new(protocol: CodecProtocol, security: TransportSecurity) -> Self {
        Self {
            #[cfg(test)]
            completion_pause_for_test: None,
            protocol,
            security,
            upstream_origin: None,
            session: ServerSessionConfig::default(),
            new_connection_filter: None,
            connection_observer: None,
            zero_copy_enable_threshold: 0,
            cancellation: CancellationToken::never(),
        }
    }
}

/// Controls admission and cancellation for one downstream session on the local worker.
/// Dropping it before the session finishes cancels the session. The worker still owns and
/// joins the session cleanup.
pub struct ServerConnection {
    control: SessionControl,
    cancellation: CancellationSource,
    connection: Arc<ConnectionContext>,
    completion: watch::Receiver<Option<Result<RunSummary, HttpError>>>,
}

impl ServerConnection {
    /// Returns the connection's metadata, which can be shared across threads and grants no
    /// control over the session.
    pub fn connection_context(&self) -> &Arc<ConnectionContext> {
        &self.connection
    }

    /// Closes session admission and lets accepted exchanges finish.
    pub fn initiate_drain(&self) -> Result<bool, HttpError> {
        match catch_unwind(AssertUnwindSafe(|| self.control.try_drain())) {
            Ok(Ok(changed)) => Ok(changed),
            Ok(Err(error)) => {
                self.cancel();
                Err(error)
            }
            Err(_) => {
                self.cancel();
                Err(connection_error(
                    HttpErrorCode::INTERNAL_ERROR,
                    b"session drain callback panicked",
                ))
            }
        }
    }

    /// Cancels the session immediately and resets its transport, even after the worker stops
    /// admitting work.
    pub fn cancel(&self) {
        self.cancellation.request_cancellation();
        let _ = catch_unwind(AssertUnwindSafe(|| self.control.force_stop()));
    }

    #[cfg(test)]
    pub(crate) fn terminal_state_for_test(&self) -> (bool, bool) {
        (
            self.control.is_finished(),
            self.cancellation.token().is_cancellation_requested(),
        )
    }

    /// Waits for the session to finish and returns its result. Dropping the future does not
    /// affect the session. A transport flush or shutdown that is still scheduled is joined by
    /// runtime quiescence, not by this future.
    pub fn wait_closed(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<RunSummary, HttpError>> + 'static>> {
        let mut completion = self.completion.clone();
        Box::pin(async move {
            loop {
                if let Some(result) = completion.borrow().clone() {
                    return result;
                }
                completion.changed().await.map_err(|_| {
                    connection_error(
                        HttpErrorCode::INTERNAL_ERROR,
                        b"server session scope failed",
                    )
                })?;
            }
        })
    }
}

impl Drop for ServerConnection {
    fn drop(&mut self) {
        if self.completion.borrow().is_none() {
            let _ = catch_unwind(AssertUnwindSafe(|| self.cancel()));
        }
    }
}

/// Serves a transport that the caller has already established on this worker.
///
/// Must be called on the worker's owner thread. Admission filters and observers see the
/// transport's real endpoints and peer identity. Immediate-hop security and upstream origin
/// are trusted configuration from `options`, never inferred from headers. The caller keeps
/// its I/O reactor running until the runtime quiesces. Attachment does not authenticate the
/// supplied identity.
pub fn serve_transport(
    worker: &WorkerContext,
    transport: OwnedByteStream,
    handler: HttpHandlerRef,
    options: ServeTransportOptions,
) -> Result<ServerConnection, HttpError> {
    #[cfg(test)]
    let completion_pause = options.completion_pause_for_test;
    check_admission(worker, &options.cancellation)?;
    if !matches!(
        options.protocol,
        CodecProtocol::Http11 | CodecProtocol::Http2
    ) {
        return Err(connection_error(
            HttpErrorCode::CONNECT_ERROR,
            b"unsupported attachment protocol",
        ));
    }
    let limits = transport.limits(worker)?;
    let transport = AcceptedTransport::ByteStream(transport);
    let connection = Arc::new(
        transport
            .connection_context(worker, options.security, options.upstream_origin)?
            .with_http_protocol(options.protocol),
    );
    let cancellation = CancellationSource::new();
    let handler = Rc::new(AdmissionHandler {
        handler,
        worker: worker.handle().clone(),
        external: options.cancellation.clone(),
        local: cancellation.token(),
    });
    let config = AcceptorConfig {
        plaintext_protocol: options.protocol,
        session: options.session,
        connection_filter: options.new_connection_filter,
        tls: None,
        tls_observer: None,
        connection_observer: options.connection_observer,
        zero_copy_threshold: options.zero_copy_enable_threshold,
    };
    let failures = Arc::new(Mutex::new(None));
    let accepted = attach_session(
        transport,
        SessionAttachment {
            context: worker,
            handler,
            config: &config,
            connection: connection_info(options.protocol, Arc::clone(&connection)),
            draining: None,
            transport_limits: Some(limits),
            worker_index: 0,
            callback_failure: &failures,
        },
    )?;
    check_admission(worker, &options.cancellation)?;
    let (completed, completion) = watch::channel(None);
    let control = accepted.control.clone();
    let external = options.cancellation;
    let local = cancellation.token();
    let quiescing = worker.quiescing();
    let registration = worker
        .register_scope(async move {
            let result =
                ServerSessionRun::new(control, external, local, quiescing, accepted.run).await;
            #[cfg(test)]
            if let Some(pause) = completion_pause {
                let _ = pause.entered.send(());
                let _ = pause.release.await;
            }
            let _ = completed.send_replace(Some(result));
        })
        .map_err(|error| connection_error(HttpErrorCode::DROPPED, error.to_string().as_bytes()))?;
    registration
        .activate()
        .map_err(|error| connection_error(HttpErrorCode::DROPPED, error.to_string().as_bytes()))?
        .detach();
    Ok(ServerConnection {
        control: accepted.control,
        cancellation,
        connection,
        completion,
    })
}

fn check_admission(
    worker: &WorkerContext,
    cancellation: &CancellationToken,
) -> Result<(), HttpError> {
    if !worker.is_owner_thread() {
        return Err(connection_error(
            HttpErrorCode::INVALID_STATE_TRANSITION,
            b"server attachment requires its worker owner thread",
        ));
    }
    if cancellation.is_cancellation_requested() {
        return Err(connection_error(
            HttpErrorCode::CORO_CANCELLED,
            b"server attachment cancelled",
        ));
    }
    if !worker.handle().is_accepting() || worker.is_cancelled() {
        return Err(connection_error(
            HttpErrorCode::DROPPED,
            b"server admission closed",
        ));
    }
    Ok(())
}

#[cfg(all(target_os = "linux", feature = "http3"))]
pub(crate) fn bind_connection(
    handler: HttpHandlerRef,
    connection: Arc<ConnectionContext>,
) -> HttpHandlerRef {
    Rc::new(ConnectionHandler {
        handler,
        connection,
    })
}

#[cfg(all(target_os = "linux", feature = "http3"))]
struct ConnectionHandler {
    handler: HttpHandlerRef,
    connection: Arc<ConnectionContext>,
}

#[cfg(all(target_os = "linux", feature = "http3"))]
impl HttpHandler for ConnectionHandler {
    fn handle_request(
        &self,
        context: HandlerSessionContext,
        request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        match context.with_connection_context(Arc::clone(&self.connection)) {
            Ok(context) => self.handler.handle_request(context, request),
            Err(error) => Box::pin(std::future::ready(Err(error))),
        }
    }

    /// The HTTP/3 session builds its base context without a peer identity or a
    /// connection context, and its connections do not carry a peer identity, so
    /// the metadata check in `handle_request` passes for every request that it
    /// offers here.
    fn respond_now(&self, request: &HttpMessage) -> Option<Result<FixedResponse, HttpError>> {
        self.handler.respond_now(request)
    }
}

struct AdmissionHandler {
    handler: HttpHandlerRef,
    worker: WorkerHandle,
    external: CancellationToken,
    local: CancellationToken,
}

impl AdmissionHandler {
    fn admits(&self) -> bool {
        self.worker.is_accepting()
            && !self.external.is_cancellation_requested()
            && !self.local.is_cancellation_requested()
    }
}

impl HttpHandler for AdmissionHandler {
    fn handle_request(
        &self,
        context: HandlerSessionContext,
        request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        if !self.admits() {
            return Box::pin(std::future::ready(Err(connection_error(
                HttpErrorCode::DROPPED,
                b"server request admission closed",
            ))));
        }
        self.handler.handle_request(context, request)
    }

    /// With admission closed, the request goes to `handle_request`, which fails
    /// it with the admission error.
    fn respond_now(&self, request: &HttpMessage) -> Option<Result<FixedResponse, HttpError>> {
        if !self.admits() {
            return None;
        }
        self.handler.respond_now(request)
    }
}

/// Polls one served session while watching its cancellation and worker quiescence.
/// External cancellation takes precedence over local cancellation, and either over
/// quiescence. A cancellation that arrives after quiescence still aborts. The
/// cancellation listeners are updated only when the task's waker changes, so each wake
/// checks their flags, then polls the quiescence signal and the session.
///
/// Fields drop in declaration order: the stop observers, then the session
/// future, then its control.
struct ServerSessionRun {
    quiescing: WorkerQuiescing,
    local_listener: CancellationWakeRegistration,
    external_listener: CancellationWakeRegistration,
    running: RunFuture,
    control: SessionControl,
    external: CancellationToken,
    local: CancellationToken,
    /// The waker both cancellation listeners hold.
    waker: Option<Waker>,
    draining: bool,
    aborting: bool,
    failure: Option<HttpError>,
}

impl ServerSessionRun {
    fn new(
        control: SessionControl,
        external: CancellationToken,
        local: CancellationToken,
        quiescing: WorkerQuiescing,
        running: RunFuture,
    ) -> Self {
        Self {
            quiescing,
            local_listener: local.wake_registration(),
            external_listener: external.wake_registration(),
            running,
            control,
            external,
            local,
            waker: None,
            draining: false,
            aborting: false,
            failure: None,
        }
    }

    fn poll_stop(&mut self, context: &mut Context<'_>) {
        if !self.aborting
            && !self
                .waker
                .as_ref()
                .is_some_and(|registered| registered.will_wake(context.waker()))
        {
            self.register(context.waker());
        }
        loop {
            if !self.aborting && self.external.is_cancellation_requested() {
                self.abort(b"server connection cancelled");
            } else if !self.aborting && self.local.is_cancellation_requested() {
                self.abort(b"server connection dropped or cancelled");
            } else if !self.draining && Pin::new(&mut self.quiescing).poll(context).is_ready() {
                self.draining = true;
                self.failure = self.stop(false);
                continue;
            }
            return;
        }
    }

    /// Points both cancellation listeners at `waker`, and caches it only once
    /// both hold it. If a listener is already cancelled, the update stops and
    /// the flag checks in `poll_stop` abort.
    #[inline(never)]
    fn register(&mut self, waker: &Waker) {
        drop(self.waker.take());
        #[cfg(test)]
        record_cancellation_listener_update();
        if self.external_listener.update_waker(waker) {
            return;
        }
        #[cfg(test)]
        record_cancellation_listener_update();
        if self.local_listener.update_waker(waker) {
            return;
        }
        self.waker = Some(waker.clone());
    }

    fn abort(&mut self, message: &[u8]) {
        self.aborting = true;
        self.draining = true;
        self.failure = Some(connection_error(HttpErrorCode::CORO_CANCELLED, message));
        let _ = self.stop(true);
    }

    fn stop(&self, reset: bool) -> Option<HttpError> {
        if self.control.is_finished() {
            return None;
        }
        let result = catch_unwind(AssertUnwindSafe(|| self.control.try_drain()));
        let failure = match result {
            Ok(Ok(_)) => None,
            Ok(Err(error)) => Some(error),
            Err(_) => Some(connection_error(
                HttpErrorCode::INTERNAL_ERROR,
                b"server drain callback panicked",
            )),
        };
        if reset || failure.is_some() {
            let _ = catch_unwind(AssertUnwindSafe(|| self.control.force_stop()));
        }
        failure
    }
}

impl Future for ServerSessionRun {
    type Output = Result<RunSummary, HttpError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.poll_stop(context);
        let result = std::task::ready!(this.running.as_mut().poll(context));
        Poll::Ready(this.failure.take().map_or(result, Err))
    }
}

#[cfg(test)]
thread_local! {
    static CANCELLATION_LISTENER_UPDATES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn record_cancellation_listener_update() {
    CANCELLATION_LISTENER_UPDATES.with(|count| count.set(count.get() + 1));
}

/// How many times server session runs on this thread updated a cancellation
/// listener.
#[cfg(test)]
pub(crate) fn cancellation_listener_updates_for_test() -> usize {
    CANCELLATION_LISTENER_UPDATES.with(std::cell::Cell::get)
}

/// Awaits `run` as `serve_transport`'s scope does, observing `external` and
/// `local` cancellation and `context`'s quiescence.
#[cfg(test)]
pub(crate) fn run_session_for_test(
    context: &WorkerContext,
    control: SessionControl,
    external: CancellationToken,
    local: CancellationToken,
    run: RunFuture,
) -> Pin<Box<dyn Future<Output = Result<RunSummary, HttpError>>>> {
    let quiescing = context.quiescing();
    Box::pin(async move { ServerSessionRun::new(control, external, local, quiescing, run).await })
}

fn connection_error(code: HttpErrorCode, message: &[u8]) -> HttpError {
    HttpError::with_message(code, message)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::time::Duration;

    use roxygen_core::buf_queue::BufQueue;
    use roxygen_core::fixed_source::HttpFixedSource;
    use roxygen_runtime::keep_alive::KeepAliveOwner;
    use roxygen_runtime::managed::RuntimeConfig;
    use roxygen_runtime::managed::RuntimeOwner;

    use super::*;

    /// Answers through either method and counts the calls that reach it.
    struct Counted(Rc<Cell<usize>>);

    impl HttpHandler for Counted {
        fn handle_request(
            &self,
            _context: HandlerSessionContext,
            _request: HttpSourceHolder,
        ) -> LocalHandlerFuture {
            self.0.set(self.0.get() + 1);
            Box::pin(std::future::ready(Ok(HttpSourceHolder::new(Box::new(
                HttpFixedSource::make_fixed_response(200, None).expect("a response"),
            )))))
        }

        fn respond_now(&self, _request: &HttpMessage) -> Option<Result<FixedResponse, HttpError>> {
            self.0.set(self.0.get() + 1);
            Some(Ok(FixedResponse::new(HttpMessage::new(), BufQueue::new(0))))
        }
    }

    /// Once external cancellation, local cancellation or the worker closes
    /// admission, `respond_now` leaves the request to `handle_request`, which
    /// fails it with the admission error before the wrapped handler.
    #[test]
    fn closed_admission_leaves_the_request_to_handle_request() {
        let mut owner = RuntimeOwner::start(RuntimeConfig {
            workers: 1,
            command_capacity: 4,
        })
        .expect("owner starts");
        let runtime = owner.handle();
        let worker = runtime.worker(0).expect("worker exists");
        let mut keep_alive = KeepAliveOwner::new(());
        let request = HttpMessage::new();
        for closing in ["external", "local", "worker"] {
            let reached = Rc::new(Cell::new(0));
            let external = CancellationSource::new();
            let local = CancellationSource::new();
            let admission = AdmissionHandler {
                handler: Rc::new(Counted(Rc::clone(&reached))),
                worker: worker.clone(),
                external: external.token(),
                local: local.token(),
            };
            assert!(
                matches!(admission.respond_now(&request), Some(Ok(_))),
                "{closing}: an open admission forwards"
            );
            match closing {
                "external" => assert!(external.request_cancellation()),
                "local" => assert!(local.request_cancellation()),
                _ => drop(runtime.quiesce(Duration::from_secs(10))),
            }
            assert!(admission.respond_now(&request).is_none(), "{closing}");
            let context = HandlerSessionContext::acquire(&keep_alive).expect("a context");
            let mut handled = admission.handle_request(context, HttpSourceHolder::empty());
            let Poll::Ready(Err(error)) = handled
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("{closing}: the request fails at once");
            };
            assert_eq!(error.code(), HttpErrorCode::DROPPED, "{closing}");
            assert_eq!(error.message(), b"server request admission closed");
            assert_eq!(
                reached.get(),
                1,
                "{closing}: only the open call is forwarded"
            );
        }
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("application runtime")
            .block_on(async {
                keep_alive.finalize().await;
                runtime.quiesce(Duration::from_secs(10)).await
            })
            .expect("the worker quiesces");
        assert_eq!(owner.join().expect("physical join").workers_forced, 0);
    }
}
