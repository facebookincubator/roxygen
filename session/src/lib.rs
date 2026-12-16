/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! HTTP/1.1 and HTTP/2 connection drivers, each owned by one worker thread.
//!
//! A driver runs one connection from one poll-driven future and does not spawn a task per
//! request. It runs the codec, keeps each stream's state, applies flow control and
//! timeouts, and moves header and body events between the connection and the
//! application. A downstream driver
//! serves each request with an [`OwnedExchange`] from the application's
//! [`OwnedApplication`], and an upstream driver sends the requests that a caller reserves
//! and submits. Most applications use `roxygen_server` and `roxygen_client`, which start
//! drivers on the connections they accept and dial.
//!
//! The main entry points:
//!
//! - [`driver`] holds [`SessionTransport`], which every [`ByteStreamTransport`] implements,
//!   the [`SessionConfig`] that sets a session's buffer sizes and timeouts, and the
//!   [`RunSummary`] a run returns.
//! - [`owned`] holds the protocol-neutral contracts: the application and exchange, the
//!   upstream observer, connection deadlines, and `OwnedRequestProgressExt`, which reports
//!   whether a request failed unprocessed.
//! - [`owned_h1`] and [`owned_h2`] are the HTTP/1.1 and HTTP/2 drivers.
//!   [`OwnedH1UpstreamSession`] and [`OwnedH2UpstreamSession`] are their client sides.
//! - [`http2`] holds [`Http2SessionConfig`], the flood limits, and the PING probes that
//!   detect a dead peer.
//!
//! [`ByteStreamTransport`]: roxygen_transport::byte_stream::ByteStreamTransport
//! [`Http2SessionConfig`]: http2::Http2SessionConfig
//! [`OwnedApplication`]: owned::OwnedApplication
//! [`OwnedExchange`]: owned::OwnedExchange
//! [`OwnedH1UpstreamSession`]: owned_h1::OwnedH1UpstreamSession
//! [`OwnedH2UpstreamSession`]: owned_h2::OwnedH2UpstreamSession
//! [`RunSummary`]: driver::RunSummary
//! [`SessionConfig`]: driver::SessionConfig
//! [`SessionTransport`]: driver::SessionTransport

pub mod driver;
pub mod http2;
pub mod owned;
pub mod owned_h1;
pub mod owned_h2;

pub use owned::DeadlineExpiry;
pub use owned::OwnedConnectionDeadlines;

#[cfg(test)]
#[path = "../tests/http2.rs"]
mod http2_tests;

#[cfg(test)]
#[path = "../tests/http1.rs"]
mod http1_tests;

#[cfg(test)]
#[path = "../tests/external_host.rs"]
mod external_host_tests;

#[cfg(test)]
#[path = "../tests/external_byte_stream.rs"]
mod external_byte_stream_tests;

#[cfg(test)]
#[path = "../tests/message_copies.rs"]
mod message_copies_tests;

#[cfg(test)]
#[path = "../tests/ping_probes.rs"]
mod ping_probes_tests;
