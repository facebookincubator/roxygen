/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Serves an accepted HTTP/2 connection on the owned driver.

use std::rc::Rc;
use std::sync::Arc;

use roxygen_core::connection::ConnectionContext;
use roxygen_core::error::HttpError;
use roxygen_core::handler::HandlerSessionContext;
use roxygen_core::handler::HttpHandlerRef;
use roxygen_runtime::keep_alive::KeepAliveOwner;
use roxygen_runtime::worker::WorkerContext;
use roxygen_session::driver::SessionConfig;
use roxygen_session::driver::SessionTransport;
use roxygen_session::http2::Http2SessionConfig;
use roxygen_session::owned::OwnedApplication;
use roxygen_session::owned_h2::OwnedH2Handle;
use roxygen_session::owned_h2::OwnedH2Options;
use roxygen_session::owned_h2::OwnedH2Session;

use super::handler_application::HandlerApplication;
use super::handler_application::failure;
use super::owned_run::OwnedDriver;
use super::owned_run::OwnedRun;
use super::owned_run::OwnedSession;
use super::owned_run::RunFinished;

/// One owned HTTP/2 connection and the worker cleanup that retires it.
pub(crate) type OwnedHttp2Session<A> = OwnedSession<OwnedH2Session<A>>;

impl<A: OwnedApplication> OwnedDriver for OwnedH2Session<A> {
    type Handle = OwnedH2Handle;

    const PANIC_SITE: &'static str = "owned_http2_run";

    fn cancel(handle: &OwnedH2Handle) {
        handle.cancel();
    }

    fn run(self) -> impl OwnedRun {
        OwnedH2Session::run(self)
    }
}

impl OwnedHttp2Session<HandlerApplication> {
    /// A session that serves `handler` with contexts that carry `connection`. The cleanup
    /// finalizes those contexts once every one is released.
    pub(crate) fn new(
        context: &WorkerContext,
        transport: Rc<dyn SessionTransport>,
        handler: HttpHandlerRef,
        connection: &Arc<ConnectionContext>,
        io: SessionConfig,
        http2: Http2SessionConfig,
    ) -> Result<(Self, OwnedH2Handle, RunFinished), HttpError> {
        let options = OwnedH2Options {
            context: context.clone(),
            transport,
            io,
            http2,
        };
        Self::with_cleanup(context, move || {
            let mut owner = KeepAliveOwner::new_for_worker((), context.handle())
                .map_err(|error| failure(error.to_string().as_bytes()))?;
            let base = HandlerSessionContext::acquire_with_peer_identity(
                &owner,
                connection.peer_identity().map(Rc::from),
            )
            .map_err(|error| failure(error.to_string().as_bytes()))?
            .with_connection_context(Arc::clone(connection))?;
            Ok((
                Some(Box::pin(async move { owner.finalize().await })),
                move |_: &RunFinished| {
                    OwnedH2Session::new_with(options, |_| HandlerApplication::new(handler, base))
                },
            ))
        })
    }
}

impl<A: OwnedApplication> OwnedHttp2Session<A> {
    /// A session whose application `make` builds from its handle and its finished flag, which
    /// is set once the run has ended, however it ended, with no finalization for its cleanup
    /// to run.
    pub(crate) fn new_with(
        context: &WorkerContext,
        options: OwnedH2Options,
        make: impl FnOnce(&OwnedH2Handle, &RunFinished) -> A,
    ) -> Result<(Self, OwnedH2Handle, RunFinished), HttpError> {
        Self::with_cleanup(context, move || {
            Ok((None, move |finished: &RunFinished| {
                OwnedH2Session::new_with(options, |handle| make(handle, finished))
            }))
        })
    }
}
