/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::fmt;

use bytes::Buf;
use bytes::BufMut;
use bytes::Bytes;

use crate::EncodeError;
use crate::varint::VARINT_MAX;
use crate::varint::VarIntReader;
use crate::varint::decode_varint;
use crate::varint::put_varint;
use crate::varint::varint_len;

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
    pub const WT_CLOSE_SESSION: Self = Self(0x2843);
    pub const WT_DRAIN_SESSION: Self = Self(0x78ae);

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
/// capsules of draft-ietf-webtrans-http3-17 carry their one value, and the session capsules their
/// fields; any other capsule is skipped.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Capsule {
    MaxData(u64),
    MaxStreamsBidi(u64),
    MaxStreamsUni(u64),
    DataBlocked(u64),
    StreamsBlockedBidi(u64),
    StreamsBlockedUni(u64),
    /// WT_CLOSE_SESSION: the session ends with the application's error code and a reason of at
    /// most 1024 bytes of UTF-8.
    CloseSession {
        code: u32,
        reason: Bytes,
    },
    /// WT_DRAIN_SESSION: the session is asked to end soon.
    DrainSession,
    /// A capsule of another type, whose value was skipped.
    Other(CapsuleType),
}

impl Capsule {
    /// Appends the encoded capsule to `buf`. Fails with [`EncodeError::ValueTooLarge`] for a
    /// value above [`VARINT_MAX`] or a close reason over 1024 bytes, and with
    /// [`EncodeError::KnownCapsuleType`] for an [`Other`](Self::Other) capsule of a type that
    /// decodes into another variant. On error `buf` is unchanged.
    pub fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        let (capsule_type, value) = match *self {
            Self::MaxData(value) => (CapsuleType::WT_MAX_DATA, value),
            Self::MaxStreamsBidi(value) => (CapsuleType::WT_MAX_STREAMS_BIDI, value),
            Self::MaxStreamsUni(value) => (CapsuleType::WT_MAX_STREAMS_UNI, value),
            Self::DataBlocked(value) => (CapsuleType::WT_DATA_BLOCKED, value),
            Self::StreamsBlockedBidi(value) => (CapsuleType::WT_STREAMS_BLOCKED_BIDI, value),
            Self::StreamsBlockedUni(value) => (CapsuleType::WT_STREAMS_BLOCKED_UNI, value),
            Self::CloseSession { code, ref reason } => {
                if reason.len() as u64 > MAX_CLOSE_REASON {
                    return Err(EncodeError::ValueTooLarge);
                }
                put_varint(buf, CapsuleType::WT_CLOSE_SESSION.0);
                put_varint(buf, 4 + reason.len() as u64);
                buf.put_u32(code);
                buf.put_slice(reason);
                return Ok(());
            }
            Self::DrainSession => {
                put_varint(buf, CapsuleType::WT_DRAIN_SESSION.0);
                put_varint(buf, 0);
                return Ok(());
            }
            Self::Other(capsule_type) => {
                if flow_control(capsule_type).is_some()
                    || matches!(
                        capsule_type,
                        CapsuleType::WT_CLOSE_SESSION | CapsuleType::WT_DRAIN_SESSION
                    )
                {
                    return Err(EncodeError::KnownCapsuleType(capsule_type));
                }
                put_varint(buf, capsule_type.0);
                put_varint(buf, 0);
                return Ok(());
            }
        };
        if value > VARINT_MAX {
            return Err(EncodeError::ValueTooLarge);
        }
        put_varint(buf, capsule_type.0);
        put_varint(buf, varint_len(value) as u64);
        put_varint(buf, value);
        Ok(())
    }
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
    /// The part of a WT_CLOSE_SESSION capsule's value that has arrived.
    close: Vec<u8>,
}

/// The longest reason a WT_CLOSE_SESSION capsule carries.
pub const MAX_CLOSE_REASON: u64 = 1024;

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
    /// The value of a WT_CLOSE_SESSION capsule, `len` bytes, buffered whole.
    Close {
        len: usize,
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
                    match capsule_type {
                        // An error code of 4 bytes and a reason.
                        CapsuleType::WT_CLOSE_SESSION
                            if (4..=4 + MAX_CLOSE_REASON).contains(&len) =>
                        {
                            self.close.clear();
                            self.state = State::Close { len: len as usize };
                            continue;
                        }
                        CapsuleType::WT_DRAIN_SESSION if len == 0 => {
                            self.state = State::Type;
                            return Ok(Some(Capsule::DrainSession));
                        }
                        CapsuleType::WT_CLOSE_SESSION | CapsuleType::WT_DRAIN_SESSION => {
                            return Err(CapsuleError::Malformed(capsule_type));
                        }
                        _ => {}
                    }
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
                State::Close { len } => {
                    while self.close.len() < len && input.has_remaining() {
                        let n = input.chunk().len().min(len - self.close.len());
                        self.close.extend_from_slice(&input.chunk()[..n]);
                        input.advance(n);
                    }
                    if self.close.len() < len {
                        return Ok(None);
                    }
                    self.state = State::Type;
                    let (code, reason) = self.close.split_at(4);
                    if std::str::from_utf8(reason).is_err() {
                        return Err(CapsuleError::Malformed(CapsuleType::WT_CLOSE_SESSION));
                    }
                    return Ok(Some(Capsule::CloseSession {
                        code: u32::from_be_bytes(code.try_into().expect("the code is 4 bytes")),
                        reason: Bytes::copy_from_slice(reason),
                    }));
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
