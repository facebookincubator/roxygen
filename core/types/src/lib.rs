/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The HTTP types that Roxygen's codecs, sessions and applications share: messages and their
//! headers, methods, URLs, priorities, stream IDs, flow-control windows and errors.
//!
//! The crate depends only on `thiserror`. It does not perform I/O or use an async runtime, so a
//! codec or client on any platform can use the same types as Roxygen. `roxygen_core` re-exports
//! each module under the same name.
//!
//! - [`message::HttpMessage`] is a request or response head, with its [`headers::HttpHeaders`].
//! - [`url::ParseUrl`] parses a URL, and [`priority`] reads and writes the `Priority` header.
//! - [`error::HttpError`] carries an [`error::HttpErrorCode`].
//! - [`http`] holds methods and codec protocols, [`ids`] stream IDs, and [`flow_control`] the
//!   HTTP/2 flow-control window.

pub mod error;
pub mod flow_control;
pub mod headers;
pub mod http;
pub mod ids;
pub mod message;
mod owned_bytes;
pub mod priority;
pub mod url;

#[cfg(test)]
#[path = "../tests/alloc_count.rs"]
mod alloc_count;

#[cfg(test)]
#[path = "../tests/flow_control.rs"]
mod flow_control_tests;

#[cfg(test)]
#[path = "../tests/errors.rs"]
mod errors_tests;

#[cfg(test)]
#[path = "../tests/http_headers.rs"]
mod http_headers_tests;

#[cfg(test)]
#[path = "../tests/http_message.rs"]
mod http_message_tests;

#[cfg(test)]
#[path = "../tests/http_types.rs"]
mod http_types_tests;

#[cfg(test)]
#[path = "../tests/http_priority.rs"]
mod http_priority_tests;

#[cfg(test)]
#[path = "../tests/url.rs"]
mod url_tests;
