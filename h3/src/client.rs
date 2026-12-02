/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! An experimental owned HTTP/3 client over mvfstr (RFC 9114). Its API may change.
//!
//! [`H3ClientEndpoint`] runs one client-only endpoint driver on a Roxygen worker, and opens each
//! connection with an [`OwnedH3UpstreamSession`]. The [`OwnedH3UpstreamHandle`] it returns has the
//! admission contract of Roxygen's owned HTTP/1.1 and HTTP/2 upstream sessions: reserve a slot,
//! submit a head, and read the response from an `HttpResponseSource` that the caller owns. The
//! handle and its requests are owner-local, and every call queues work for the session and wakes
//! it, without entering the driver.
//!
//! Once the handshake completes, the session checks that it negotiated ALPN `h3` and opens its
//! control stream with SETTINGS. It does not advertise a QPACK dynamic table or blocked streams, so
//! it does not open either QPACK stream, and it never permits a server push. It honors the peer's
//! limit on field sections. Each request is a bidirectional stream that carries only a head, with
//! the `https` scheme, and the session returns a response's stream credit only as its reader
//! consumes the body. The session does not write before the handshake completes, so it does not
//! send early data.
//!
//! Each connection opens its own UDP socket, so the endpoint's sockets keep small buffers. A
//! connection's local address is unspecified: its socket binds the unspecified address.

mod handle;
mod session;

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use mvfstr_driver::ConnInfo;
use mvfstr_driver::DriverConnectError;
use mvfstr_driver::DriverError;
use mvfstr_driver::EndpointDriver;
use mvfstr_driver::EndpointHandle;
use mvfstr_driver::QuicApplication;
use mvfstr_driver::Refusal;
use mvfstr_io::MmsgBackend;
use mvfstr_io::MmsgOptions;
use mvfstr_proto::ClientConfig;
use mvfstr_proto::ConnOptions;
use mvfstr_proto::EndpointConfig;
use mvfstr_proto::TransportConfig;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_runtime::host::Host;
use roxygen_runtime::worker::WorkerContext;
use rustls::crypto::SecureRandom;
use rustls::pki_types::ServerName;

pub use self::handle::OwnedH3ExclusiveResponse;
pub use self::handle::OwnedH3ExclusiveSubmission;
pub use self::handle::OwnedH3UpstreamHandle;
pub use self::handle::OwnedH3UpstreamRequest;
pub use self::handle::OwnedH3UpstreamReservation;
pub use self::session::OwnedH3UpstreamSession;
use crate::H3ConfigError;
use crate::codec::VARINT_MAX;

/// The receive window of each response with the default transport settings.
const RESPONSE_WINDOW: u64 = 64 << 10;

/// The settings of the connections a client opens.
#[derive(Clone, Debug)]
pub struct H3ClientSettings {
    max_field_section_size: u64,
    max_concurrent_requests: u32,
    response_window: u32,
    transport: Arc<TransportConfig>,
}

impl H3ClientSettings {
    pub fn builder() -> H3ClientSettingsBuilder {
        H3ClientSettingsBuilder::default()
    }

    /// Returns the connection options that carry the transport settings.
    pub(crate) fn conn_options(&self) -> ConnOptions {
        ConnOptions {
            transport: Some(Arc::clone(&self.transport)),
            ..ConnOptions::default()
        }
    }
}

impl Default for H3ClientSettings {
    fn default() -> Self {
        Self::builder()
            .build()
            .expect("the default settings are valid")
    }
}

/// A builder for [`H3ClientSettings`].
#[derive(Clone, Debug)]
pub struct H3ClientSettingsBuilder {
    max_field_section_size: u64,
    max_concurrent_requests: u32,
    transport: Option<Arc<TransportConfig>>,
}

impl Default for H3ClientSettingsBuilder {
    fn default() -> Self {
        Self {
            max_field_section_size: 64 << 10,
            max_concurrent_requests: 100,
            transport: None,
        }
    }
}

impl H3ClientSettingsBuilder {
    /// Sets the largest response head or trailer section accepted, advertised as
    /// SETTINGS_MAX_FIELD_SECTION_SIZE. RFC 9114 counts each field's name and value plus 32 bytes.
    /// The interim (1xx) heads of one response count against it together, whether or not they were
    /// read. 64 KiB by default.
    pub fn max_field_section_size(mut self, bytes: u64) -> Self {
        self.max_field_section_size = bytes;
        self
    }

    /// Sets the most requests a connection admits at once. 100 by default.
    pub fn max_concurrent_requests(mut self, requests: u32) -> Self {
        self.max_concurrent_requests = requests;
        self
    }

    /// Sets the transport settings of the connections. Their initial credit for the streams the
    /// client opens is each response's receive window. They do not permit server-initiated
    /// bidirectional streams, and they permit at least 3 unidirectional streams, for the server's
    /// control and QPACK streams. Their connection receive window, `max_data`, holds the stream
    /// windows of `max_concurrent_requests` responses at once, an autotuned stream window counting
    /// at its ceiling, so that unread responses cannot stall the one being read. By default
    /// mvfstr's, with 8 unidirectional streams, a 64 KiB response window, and a connection window
    /// of that many response windows, or mvfstr's 1 MiB if that is larger.
    pub fn transport(mut self, transport: Arc<TransportConfig>) -> Self {
        self.transport = Some(transport);
        self
    }

    pub fn build(self) -> Result<H3ClientSettings, H3ConfigError> {
        let check = |ok: bool, field| {
            if ok {
                Ok(())
            } else {
                Err(H3ConfigError::OutOfRange { field })
            }
        };
        check(
            (1..=VARINT_MAX).contains(&self.max_field_section_size),
            "max_field_section_size",
        )?;
        check(self.max_concurrent_requests > 0, "max_concurrent_requests")?;
        let transport = match self.transport {
            Some(transport) => transport,
            None => TransportConfig::builder()
                .max_streams_bidi(0)
                .max_streams_uni(8)
                .max_stream_data_bidi_local(RESPONSE_WINDOW)
                .max_data(
                    (u64::from(self.max_concurrent_requests) * RESPONSE_WINDOW)
                        .max(TransportConfig::default().max_data()),
                )
                .build()
                .map_err(H3ConfigError::Transport)?,
        };
        check(
            transport.max_streams_uni() >= 3,
            "transport.max_streams_uni",
        )?;
        check(
            transport.max_streams_bidi() == 0,
            "transport.max_streams_bidi",
        )?;
        // The response source keeps its window as a signed 32-bit value.
        let response_window = u32::try_from(transport.max_stream_data_bidi_local())
            .ok()
            .filter(|window| (1..=i32::MAX as u32).contains(window));
        let Some(response_window) = response_window else {
            return Err(H3ConfigError::OutOfRange {
                field: "transport.max_stream_data_bidi_local",
            });
        };
        let stream_window = transport
            .max_stream_data_autotune()
            .unwrap_or(0)
            .max(transport.max_stream_data_bidi_local());
        check(
            transport.max_data()
                >= u64::from(self.max_concurrent_requests).saturating_mul(stream_window),
            "transport.max_data",
        )?;
        Ok(H3ClientSettings {
            max_field_section_size: self.max_field_section_size,
            max_concurrent_requests: self.max_concurrent_requests,
            response_window,
            transport,
        })
    }
}

/// The application of a client-only endpoint driver: it refuses every connection attempt, and its
/// sessions are the connections that the endpoint opens.
#[derive(Debug, Default)]
pub struct H3ClientApplication;

impl QuicApplication for H3ClientApplication {
    type Session = OwnedH3UpstreamSession;

    fn accept(
        &mut self,
        _info: &ConnInfo,
        _options: &mut ConnOptions,
    ) -> Result<OwnedH3UpstreamSession, Refusal> {
        Err(Refusal::Ignore)
    }
}

/// A client-only endpoint driver on a Roxygen worker, from which HTTP/3 connections open. It is
/// owner-local. The driver runs in the worker's cleanup scope until the worker shuts down, and
/// dropping the endpoint does not stop the driver or its connections, so a worker keeps one
/// endpoint for all of its connections.
pub struct H3ClientEndpoint {
    driver: EndpointHandle<H3ClientApplication, MmsgBackend>,
    host: Host,
}

impl H3ClientEndpoint {
    /// Starts the driver on `worker`, on the worker's thread, with a stateless reset key from
    /// `random`, such as the random source of the TLS config's crypto provider.
    pub fn spawn(worker: &WorkerContext, random: &dyn SecureRandom) -> Result<Self, HttpError> {
        let mut reset_key = [0; 32];
        random.fill(&mut reset_key).map_err(|_| {
            HttpError::with_message(
                HttpErrorCode::INTERNAL_ERROR,
                b"the crypto provider's random source failed",
            )
        })?;
        let config = EndpointConfig::builder(reset_key)
            .build()
            .map_err(|error| internal(&error))?;
        // A connection's socket allocates its buffers whole: 4 receive buffers of 64 KiB, which
        // hold any GRO run, and 64 transmit slots.
        let options = MmsgOptions {
            rx_batch: 4,
            rx_buffer: 65_536,
            tx_slots: 64,
            tx_batch: 32,
            ..MmsgOptions::default()
        };
        let driver = EndpointDriver::<_, MmsgBackend>::builder(config, H3ClientApplication)
            .backend_options(options)
            .spawn(worker)
            .map_err(|error| match error {
                DriverError::Registration(_) => worker_lost(),
                other => internal(&other),
            })?;
        Ok(Self {
            driver,
            host: worker.host().clone(),
        })
    }

    /// Opens a connection to `remote`, verifying `server_name`, with `config` and `settings`.
    /// Await [`OwnedH3UpstreamHandle::connected`] for the handshake, which fails unless it
    /// negotiates ALPN `h3`. Fails with `CONNECT_ERROR` if the rustls config of `config` enables
    /// early data, or if the socket or connection cannot be created, and with `DROPPED` once the
    /// endpoint's driver has stopped or its worker is draining. Session resumption is the
    /// caller's choice, made in the rustls config.
    pub fn connect(
        &self,
        remote: SocketAddr,
        server_name: ServerName<'static>,
        config: Arc<ClientConfig>,
        settings: &H3ClientSettings,
    ) -> Result<OwnedH3UpstreamHandle, HttpError> {
        if config
            .tls()
            .rustls()
            .is_some_and(|tls| tls.enable_early_data)
        {
            return Err(HttpError::with_message(
                HttpErrorCode::CONNECT_ERROR,
                b"the HTTP/3 client does not send early data, which the TLS config enables",
            ));
        }
        let (session, handle) = OwnedH3UpstreamSession::new(settings, self.host.clone());
        let conn = self
            .driver
            .connect(
                remote,
                server_name,
                config,
                settings.conn_options(),
                session,
            )
            .map_err(connect_error)?;
        handle.set_session_wake(Box::new(conn));
        Ok(handle)
    }
}

/// Maps a failed connect to its error. `NotConnected` means that the driver has stopped or its
/// worker is draining.
pub(crate) fn connect_error(error: DriverConnectError) -> HttpError {
    match error {
        DriverConnectError::Io(error) if error.kind() == io::ErrorKind::NotConnected => {
            worker_lost()
        }
        error => HttpError::with_message(HttpErrorCode::CONNECT_ERROR, error.to_string()),
    }
}

fn worker_lost() -> HttpError {
    HttpError::with_message(
        HttpErrorCode::DROPPED,
        b"the HTTP/3 endpoint's driver has stopped or its worker is draining",
    )
}

fn internal(error: &dyn std::fmt::Display) -> HttpError {
    HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, error.to_string())
}
