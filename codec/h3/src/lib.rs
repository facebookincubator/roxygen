/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! HTTP/3 framing (RFC 9114), with the QPACK stream types of RFC 9204, for an HTTP/3 endpoint on
//! any QUIC transport. It does not perform I/O, and each of its decoders keeps only the state of
//! one stream.
//!
//! - [`UniStreamHeaderDecoder`] reads the header that starts each unidirectional stream the peer
//!   opens: its type, and a push stream's push ID. [`UniStreamHeader::encode`] writes one.
//! - [`FrameDecoder`] parses the frames of one stream from input split at any point, and checks
//!   them against the stream's kind and the local role. DATA payloads come out as they arrive,
//!   as views of the input when it is `Bytes`.
//! - [`Frame::encode`] writes a frame. [`encode_frame_header`] writes only a type and length, for a
//!   payload that is sent as its own buffer.
//! - [`Settings`] holds the parameters of a SETTINGS frame, and [`H3ErrorCode`] the error codes.
//! - [`varint`] reads and writes QUIC variable-length integers, such as the quarter stream ID that
//!   starts an HTTP datagram.
//! - [`CapsuleDecoder`] parses the capsules (RFC 9297) of a WebTransport session's data stream,
//!   and [`Capsule::encode`] writes one. [`WtBidiHeader`] reads and writes the header of a
//!   WebTransport bidirectional stream.
//! - The `grease` constructors pick reserved values of the form `0x1f * N + 0x21`, which a peer
//!   must ignore, for exercising its handling of unknown values.

mod capsule;
mod decoder;
mod error;
mod frame;
mod settings;
mod stream;
pub mod varint;

pub use capsule::Capsule;
pub use capsule::CapsuleDecoder;
pub use capsule::CapsuleError;
pub use capsule::CapsuleType;
pub use capsule::MAX_CLOSE_REASON;
pub use decoder::FrameDecoder;
pub use decoder::FrameLimits;
pub use decoder::Role;
pub use decoder::StreamKind;
pub use error::DecodeError;
pub use error::EncodeError;
pub use error::H3ErrorCode;
pub use frame::Frame;
pub use frame::FrameType;
pub use frame::encode_frame_header;
pub use frame::frame_header_len;
pub use settings::SettingId;
pub use settings::Settings;
pub use stream::BidiStart;
pub use stream::StreamType;
pub use stream::UniStreamHeader;
pub use stream::UniStreamHeaderDecoder;
pub use stream::WtBidiHeader;
pub use varint::VARINT_MAX;

#[cfg(test)]
#[path = "../tests/errors.rs"]
mod errors_contract;

#[cfg(test)]
#[path = "../tests/varint.rs"]
mod varint_contract;

#[cfg(test)]
#[path = "../tests/frames.rs"]
mod frames_contract;

#[cfg(test)]
#[path = "../tests/settings.rs"]
mod settings_contract;

#[cfg(test)]
#[path = "../tests/stream_types.rs"]
mod stream_types_contract;

#[cfg(test)]
#[path = "../tests/capsules.rs"]
mod capsules_contract;
