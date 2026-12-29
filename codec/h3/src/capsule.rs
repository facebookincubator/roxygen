/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::fmt;

use bytes::Buf;

use crate::varint::VARINT_MAX;
use crate::varint::VarIntReader;
use crate::varint::decode_varint;

/// A capsule type (RFC 9297). Unknown peer-provided values stay representable.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct CapsuleType(u64);

impl CapsuleType {
    pub const WT_MAX_DATA: Self = Self(0x190b_4d3d);
    pub const WT_MAX_STREAMS_BIDI: Self = Self(0x190b_4d3f);
    pub const WT_MAX_STREAMS_UNI: Self = Self(0x190b_4d40);
    pub const WT_DATA_BLOCKED: Self = Self(0x190b_4d41);
    pub const WT_STREAMS_BLOCKED_BIDI: Self = Self(0x190b_4d43);
    pub const WT_STREAMS_BLOCKED_UNI: Self = Self(0x190b_4d44);

    /// Returns the type `value`, or `None` if it does not fit a QUIC variable-length integer.
    pub const fn new(value: u64) -> Option<Self> {
        if value <= VARINT_MAX {
            Some(Self(value))
        } else {
            None
        }
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

/// A capsule of the WebTransport data stream, as [`CapsuleDecoder`] yields it. The flow-control
/// capsules of draft-ietf-webtrans-http3-17 carry their one value; any other capsule is skipped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Capsule {
    MaxData(u64),
    MaxStreamsBidi(u64),
    MaxStreamsUni(u64),
    DataBlocked(u64),
    StreamsBlockedBidi(u64),
    StreamsBlockedUni(u64),
    /// A capsule of another type, whose value was skipped.
    Other(CapsuleType),
}

/// Why a data stream does not hold valid capsules. RFC 9297 treats either as a malformed message,
/// H3_MESSAGE_ERROR on HTTP/3.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapsuleError {
    /// A flow-control capsule whose value is not exactly one variable-length integer.
    Malformed(CapsuleType),
    /// A data stream that ends inside a capsule.
    Truncated,
}

impl fmt::Display for CapsuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(capsule_type) => {
                write!(f, "malformed capsule of type {:#x}", capsule_type.as_u64())
            }
            Self::Truncated => f.write_str("the data stream ends inside a capsule"),
        }
    }
}

impl std::error::Error for CapsuleError {}

/// An incremental parser for the capsules of one data stream, from input split at any point.
/// A skipped capsule's value is not buffered.
#[derive(Debug, Default)]
pub struct CapsuleDecoder {
    state: State,
    /// Whether flow-control capsules are skipped as other capsules are.
    skip_flow_control: bool,
    varint: VarIntReader,
    /// The part of a flow-control capsule's value that has arrived.
    value: [u8; 8],
    filled: usize,
}

#[derive(Clone, Copy, Debug, Default)]
enum State {
    #[default]
    Type,
    Length(CapsuleType),
    Value {
        capsule_type: CapsuleType,
        make: fn(u64) -> Capsule,
        len: usize,
    },
    Skip {
        capsule_type: CapsuleType,
        remaining: u64,
    },
    Failed(CapsuleError),
}

impl CapsuleDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a decoder that skips the flow-control capsules as any other, yielding them as
    /// [`Capsule::Other`], for a session without flow control.
    pub fn skipping_flow_control() -> Self {
        Self {
            skip_flow_control: true,
            ..Self::default()
        }
    }

    /// Consumes bytes from `input` up to the end of the next capsule and returns it. Returns
    /// `Ok(None)` once `input` is empty; a capsule that `input` ends inside is kept and completed
    /// by later calls. After an error it returns the same error.
    pub fn decode<B: Buf>(&mut self, input: &mut B) -> Result<Option<Capsule>, CapsuleError> {
        let result = self.decode_next(input);
        if let Err(error) = result {
            self.state = State::Failed(error);
        }
        result
    }

    /// Checks that the data stream may end here, when the peer has ended it cleanly. After an
    /// error it returns that error.
    pub fn finish(&self) -> Result<(), CapsuleError> {
        match self.state {
            State::Failed(error) => Err(error),
            State::Type if !self.varint.is_partial() => Ok(()),
            _ => Err(CapsuleError::Truncated),
        }
    }

    fn decode_next<B: Buf>(&mut self, input: &mut B) -> Result<Option<Capsule>, CapsuleError> {
        loop {
            match self.state {
                State::Failed(error) => return Err(error),
                State::Type => {
                    let Some(value) = self.varint.read(input) else {
                        return Ok(None);
                    };
                    self.state = State::Length(CapsuleType(value));
                }
                State::Length(capsule_type) => {
                    let Some(len) = self.varint.read(input) else {
                        return Ok(None);
                    };
                    let flow_control =
                        flow_control(capsule_type).filter(|_| !self.skip_flow_control);
                    self.state = match flow_control {
                        // The value is one integer, of 1, 2, 4 or 8 bytes.
                        Some(make) if (1..=8).contains(&len) => State::Value {
                            capsule_type,
                            make,
                            len: len as usize,
                        },
                        Some(_) => return Err(CapsuleError::Malformed(capsule_type)),
                        None => State::Skip {
                            capsule_type,
                            remaining: len,
                        },
                    };
                }
                State::Value {
                    capsule_type,
                    make,
                    len,
                } => {
                    let n = input.chunk().len().min(len - self.filled);
                    if n == 0 {
                        return Ok(None);
                    }
                    self.value[self.filled..self.filled + n].copy_from_slice(&input.chunk()[..n]);
                    input.advance(n);
                    self.filled += n;
                    if self.filled < len {
                        continue;
                    }
                    self.filled = 0;
                    self.state = State::Type;
                    return match decode_varint(&self.value[..len]) {
                        Some((value, used)) if used == len => Ok(Some(make(value))),
                        _ => Err(CapsuleError::Malformed(capsule_type)),
                    };
                }
                State::Skip {
                    capsule_type,
                    remaining,
                } => {
                    let n = remaining.min(input.remaining() as u64);
                    input.advance(n as usize);
                    if n < remaining {
                        self.state = State::Skip {
                            capsule_type,
                            remaining: remaining - n,
                        };
                        return Ok(None);
                    }
                    self.state = State::Type;
                    return Ok(Some(Capsule::Other(capsule_type)));
                }
            }
        }
    }
}

/// Returns how to make the capsule of a flow-control type from its value.
fn flow_control(capsule_type: CapsuleType) -> Option<fn(u64) -> Capsule> {
    Some(match capsule_type {
        CapsuleType::WT_MAX_DATA => Capsule::MaxData,
        CapsuleType::WT_MAX_STREAMS_BIDI => Capsule::MaxStreamsBidi,
        CapsuleType::WT_MAX_STREAMS_UNI => Capsule::MaxStreamsUni,
        CapsuleType::WT_DATA_BLOCKED => Capsule::DataBlocked,
        CapsuleType::WT_STREAMS_BLOCKED_BIDI => Capsule::StreamsBlockedBidi,
        CapsuleType::WT_STREAMS_BLOCKED_UNI => Capsule::StreamsBlockedUni,
        _ => return None,
    })
}
