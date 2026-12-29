/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use bytes::Buf;
use bytes::BufMut;

use crate::DecodeError;
use crate::EncodeError;
use crate::FrameType;
use crate::Role;
use crate::varint;
use crate::varint::VARINT_MAX;
use crate::varint::VarIntReader;
use crate::varint::decode_varint;
use crate::varint::put_varint;

/// A unidirectional stream type. Unknown peer-provided values stay representable.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct StreamType(u64);

impl StreamType {
    pub const CONTROL: Self = Self(0x00);
    pub const PUSH: Self = Self(0x01);
    /// The QPACK encoder stream (RFC 9204).
    pub const QPACK_ENCODER: Self = Self(0x02);
    /// The QPACK decoder stream (RFC 9204).
    pub const QPACK_DECODER: Self = Self(0x03);
    /// A WebTransport unidirectional stream (draft-ietf-webtrans-http3).
    pub const WEBTRANSPORT: Self = Self(0x54);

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

    /// Returns a type read from the wire, which always fits.
    const fn from_wire(value: u64) -> Self {
        Self(value)
    }

    /// Returns a reserved type chosen by `random`, for streams that exercise a peer's handling
    /// of unknown stream types. Small values of `random` give short encodings.
    pub const fn grease(random: u64) -> Self {
        Self(varint::grease(random))
    }

    /// Returns whether this is a reserved type of the form `0x1f * N + 0x21`.
    pub const fn is_grease(self) -> bool {
        varint::is_grease(self.0)
    }
}

/// The header that starts a unidirectional stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UniStreamHeader {
    Control,
    /// A push stream, which fulfils the promise of `push_id`.
    Push {
        push_id: u64,
    },
    QpackEncoder,
    QpackDecoder,
    /// A WebTransport stream of the session whose ID is `session_id`.
    WebTransport {
        session_id: u64,
    },
    /// A reserved or unknown type. The receiver discards the rest of the stream or stops reading
    /// it, and never treats it as a connection error.
    Unknown(StreamType),
}

impl UniStreamHeader {
    /// Appends the encoded header to `buf`. Fails with [`EncodeError::ValueTooLarge`] for a push
    /// ID above [`VARINT_MAX`], and with [`EncodeError::KnownStreamType`] for an
    /// [`Unknown`](Self::Unknown) header that holds a type this crate defines. On error `buf` is
    /// unchanged. Panics if `buf` is too small and cannot grow.
    pub fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        match *self {
            Self::Push { push_id: id } | Self::WebTransport { session_id: id }
                if id > VARINT_MAX =>
            {
                return Err(EncodeError::ValueTooLarge);
            }
            Self::Unknown(
                stream_type @ (StreamType::CONTROL
                | StreamType::PUSH
                | StreamType::QPACK_ENCODER
                | StreamType::QPACK_DECODER
                | StreamType::WEBTRANSPORT),
            ) => return Err(EncodeError::KnownStreamType(stream_type)),
            _ => {}
        }
        put_varint(buf, self.stream_type().0);
        if let Self::Push { push_id: id } | Self::WebTransport { session_id: id } = self {
            put_varint(buf, *id);
        }
        Ok(())
    }

    pub fn stream_type(&self) -> StreamType {
        match *self {
            Self::Control => StreamType::CONTROL,
            Self::Push { .. } => StreamType::PUSH,
            Self::QpackEncoder => StreamType::QPACK_ENCODER,
            Self::QpackDecoder => StreamType::QPACK_DECODER,
            Self::WebTransport { .. } => StreamType::WEBTRANSPORT,
            Self::Unknown(stream_type) => stream_type,
        }
    }
}

/// An incremental parser for the header of a unidirectional stream that the peer opened.
#[derive(Debug)]
pub struct UniStreamHeaderDecoder {
    role: Role,
    state: HeaderState,
    varint: VarIntReader,
}

#[derive(Clone, Copy, Debug)]
enum HeaderState {
    Type,
    PushId,
    SessionId,
    Done,
    Failed(DecodeError),
}

impl UniStreamHeaderDecoder {
    pub fn new(role: Role) -> Self {
        Self {
            role,
            state: HeaderState::Type,
            varint: VarIntReader::default(),
        }
    }

    /// Consumes the header's bytes from `input` and returns the header once complete, leaving
    /// the stream's later bytes in `input`. Returns `Ok(None)` if `input` ends first; later calls
    /// continue the header. Fails with [`DecodeError::UnexpectedStream`] when a server reads the
    /// type of a push stream, since only servers push. After the header or an error, it stops
    /// consuming input and returns `Ok(None)` or the same error.
    pub fn decode<B: Buf>(
        &mut self,
        input: &mut B,
    ) -> Result<Option<UniStreamHeader>, DecodeError> {
        loop {
            let header = match self.state {
                HeaderState::Done => return Ok(None),
                HeaderState::Failed(error) => return Err(error),
                HeaderState::Type => {
                    let Some(value) = self.varint.read(input) else {
                        return Ok(None);
                    };
                    match StreamType::from_wire(value) {
                        StreamType::CONTROL => UniStreamHeader::Control,
                        // Only servers push.
                        StreamType::PUSH if self.role == Role::Server => {
                            let error = DecodeError::UnexpectedStream(StreamType::PUSH);
                            self.state = HeaderState::Failed(error);
                            return Err(error);
                        }
                        StreamType::PUSH => {
                            self.state = HeaderState::PushId;
                            continue;
                        }
                        StreamType::QPACK_ENCODER => UniStreamHeader::QpackEncoder,
                        StreamType::QPACK_DECODER => UniStreamHeader::QpackDecoder,
                        StreamType::WEBTRANSPORT => {
                            self.state = HeaderState::SessionId;
                            continue;
                        }
                        stream_type => UniStreamHeader::Unknown(stream_type),
                    }
                }
                HeaderState::PushId => {
                    let Some(push_id) = self.varint.read(input) else {
                        return Ok(None);
                    };
                    UniStreamHeader::Push { push_id }
                }
                HeaderState::SessionId => {
                    let Some(session_id) = self.varint.read(input) else {
                        return Ok(None);
                    };
                    UniStreamHeader::WebTransport { session_id }
                }
            };
            self.state = HeaderState::Done;
            return Ok(Some(header));
        }
    }
}

/// The header of a WebTransport bidirectional stream: the WT_STREAM signal, where a request
/// stream's first frame type would be, then the ID of the session the stream belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WtBidiHeader {
    pub session_id: u64,
}

/// How a bidirectional stream that the peer opened starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BidiStart {
    /// The bytes that tell have not all arrived.
    Incomplete,
    /// A request stream: its first frame type is not the WT_STREAM signal.
    Request,
    /// A WebTransport stream, whose header is the first `len` bytes.
    WebTransport { header: WtBidiHeader, len: usize },
}

impl WtBidiHeader {
    /// The WT_STREAM signal.
    pub const SIGNAL: u64 = FrameType::WT_STREAM.as_u64();

    /// Appends the encoded header to `buf`. Fails with [`EncodeError::ValueTooLarge`] for a
    /// session ID above [`VARINT_MAX`], leaving `buf` unchanged.
    pub fn encode<B: BufMut>(&self, buf: &mut B) -> Result<(), EncodeError> {
        if self.session_id > VARINT_MAX {
            return Err(EncodeError::ValueTooLarge);
        }
        put_varint(buf, Self::SIGNAL);
        put_varint(buf, self.session_id);
        Ok(())
    }

    /// Reads how a bidirectional stream the peer opened starts from its first bytes, which it
    /// does not consume.
    pub fn parse(bytes: &[u8]) -> BidiStart {
        let Some((signal, used)) = decode_varint(bytes) else {
            return BidiStart::Incomplete;
        };
        if signal != Self::SIGNAL {
            return BidiStart::Request;
        }
        match decode_varint(&bytes[used..]) {
            Some((session_id, len)) => BidiStart::WebTransport {
                header: Self { session_id },
                len: used + len,
            },
            None => BidiStart::Incomplete,
        }
    }
}
