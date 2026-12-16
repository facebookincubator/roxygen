/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! HTTP/2 session configuration, PING probes, flood limits, and scheduling.

pub(crate) mod protocol;
pub mod rate_limit;
pub(crate) mod scheduler;

use std::error::Error;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use roxygen_codec::CodecSetting;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_http2::hpack::HeaderIndexingStrategy;

use self::rate_limit::Http2RateLimitConfig;
use crate::owned::OwnedConnectionDeadlines;

pub const DEFAULT_STREAM_WINDOW: u32 = 65_535;
pub const DEFAULT_MAX_CONCURRENT_STREAMS: u32 = 100;

/// Selects how the session derives its inbound per-stream flow-control window.
///
/// The owned drivers support either mode, and advertise a non-default
/// `stream_receive_window` when no `INITIAL_WINDOW_SIZE` setting is configured.
/// They reject a preserved window that differs from an advertised one.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum StreamReceiveWindowMode {
    /// Mirror the final advertised `INITIAL_WINDOW_SIZE` setting.
    #[default]
    MirrorAdvertisedSettings,
    /// Keep the explicitly configured session window.
    PreserveConfigured,
}

/// HTTP/2 options for the owned HTTP/2 drivers.
#[derive(Clone)]
pub struct Http2SessionConfig {
    /// SETTINGS entries sent to the peer.
    pub settings: Vec<CodecSetting>,
    /// The connection-level receive window.
    pub connection_receive_window: u32,
    /// The per-stream receive window.
    pub stream_receive_window: u32,
    /// How `stream_receive_window` relates to an advertised `INITIAL_WINDOW_SIZE`.
    pub stream_receive_window_mode: StreamReceiveWindowMode,
    /// The maximum number of concurrent locally initiated streams.
    pub max_concurrent_outgoing_streams: u32,
    /// Flood limits on frames the peer sends.
    pub rate_limits: Http2RateLimitConfig,
    /// Chooses which header fields HPACK adds to the dynamic table.
    pub header_indexing_strategy: Option<Rc<dyn HeaderIndexingStrategy>>,
    /// Whether a graceful drain sends two GOAWAY frames: one with the maximum stream ID,
    /// then the final one after `goaway_timeout`.
    pub double_goaway_drain: bool,
    /// The wait between the first and the final GOAWAY of a double-GOAWAY drain.
    pub goaway_timeout: Duration,
    /// PING probes that detect an unresponsive peer. `None` (the default) disables them.
    /// The owned downstream driver rejects a nonzero interval; the owned upstream driver
    /// runs them and reports a timeout to its observer.
    pub ping_probes: Option<PingProbeConfig>,
    /// Fail the whole connection with `TRANSPORT_EOF` when the peer's EOF arrives while a
    /// stream is open. Downstream only; off by default.
    ///
    /// A stream is open while its response END_STREAM is unserialized or its request head is
    /// still arriving. When this is off, only the streams with an incomplete request fail.
    /// `OwnedH2UpstreamSession::new` rejects it.
    pub abort_streams_on_eof: bool,
    /// The connection deadlines of a downstream `OwnedH2Session`; none by default.
    /// `OwnedH2UpstreamSession` ignores them. For a session that
    /// `roxygen_server` hosts, `ServerSessionConfig::owned_deadlines` is their only source and
    /// replaces this value.
    pub deadlines: OwnedConnectionDeadlines,
}

impl Default for Http2SessionConfig {
    fn default() -> Self {
        Self {
            settings: Vec::new(),
            connection_receive_window: DEFAULT_STREAM_WINDOW,
            stream_receive_window: DEFAULT_STREAM_WINDOW,
            stream_receive_window_mode: StreamReceiveWindowMode::default(),
            max_concurrent_outgoing_streams: DEFAULT_MAX_CONCURRENT_STREAMS,
            rate_limits: Http2RateLimitConfig::default(),
            header_indexing_strategy: None,
            double_goaway_drain: true,
            goaway_timeout: Duration::from_secs(1),
            ping_probes: None,
            abort_streams_on_eof: false,
            deadlines: OwnedConnectionDeadlines::default(),
        }
    }
}

/// HTTP/2 PING probes that detect a dead peer on one session.
///
/// When the interval expires with no probe outstanding, the session sends a
/// PING. If that probe is still unanswered `timeout` later, the session drops
/// the connection with an error that [`is_ping_probe_timeout`] recognizes.
/// The session's first transaction restarts the interval unless a probe is
/// outstanding. Upstream, a transaction is a reservation, from when it is taken,
/// or the exchange it becomes. The last
/// transaction ending cancels the interval and any outstanding probe. A
/// matching reply clears the probe and restarts the
/// interval. Reads (with `extend_interval_on_ingress`) and replies arm the
/// interval whether or not a transaction is open, so an idle session keeps
/// probing while its peer replies, until it closes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PingProbeConfig {
    /// Time from arming the interval to sending a probe. Zero disables probing.
    pub interval: Duration,
    /// How long a probe may go unanswered before the connection is dropped.
    /// Must be nonzero when `interval` is nonzero.
    pub timeout: Duration,
    /// Arms or restarts the interval on every read, whatever the transaction
    /// count, unless a probe is outstanding.
    pub extend_interval_on_ingress: bool,
    /// Sends the first probe when the session starts.
    pub immediate: bool,
}

impl Default for PingProbeConfig {
    fn default() -> Self {
        Self {
            interval: Duration::ZERO,
            timeout: Duration::ZERO,
            extend_interval_on_ingress: true,
            immediate: false,
        }
    }
}

static NEXT_SESSION_PING_TOKEN: AtomicU64 = AtomicU64::new(1);

/// The token of the next PING a session sends, probe or manual, so an acknowledgement
/// matches only the PING it answers.
pub(crate) fn next_ping_token() -> u64 {
    NEXT_SESSION_PING_TOKEN.fetch_add(1, Ordering::Relaxed)
}

/// Marks the error of a probe drop. Stream failures rewrite the error's
/// message but keep its cause.
#[derive(Debug, thiserror::Error)]
#[error("Ping probe timed out")]
struct PingProbeTimedOut;

/// The error with which an unanswered probe drops the connection.
pub(crate) fn ping_probe_timeout_error() -> HttpError {
    HttpError::with_message(HttpErrorCode::DROPPED, b"Ping probe timed out")
        .with_cause(Arc::new(PingProbeTimedOut))
}

/// Whether `error` means the connection was dropped because a PING probe
/// went unanswered.
///
/// Such an error has code `DROPPED` and a private marker as its direct cause.
/// The session's run result and each failed stream's response carry it. The
/// message is not part of the contract (stream errors rewrite it), so an error
/// rebuilt from its code and message is not recognized. Only `error` itself is
/// checked: unwrap an error that wraps it, such as `roxygen_connect`'s
/// `TRANSPORT_READ_ERROR`, through [`Error::source`] first. A failed stream's
/// request-body completion carries only `DROPPED` and is not recognized.
pub fn is_ping_probe_timeout(error: &HttpError) -> bool {
    error.code() == HttpErrorCode::DROPPED
        && error
            .source()
            .is_some_and(|cause| cause.is::<PingProbeTimedOut>())
}
