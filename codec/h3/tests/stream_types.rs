/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use bytes::BytesMut;

use crate::BidiStart;
use crate::DecodeError;
use crate::EncodeError;
use crate::H3ErrorCode;
use crate::Role;
use crate::StreamType;
use crate::UniStreamHeader;
use crate::UniStreamHeaderDecoder;
use crate::VARINT_MAX;
use crate::WtBidiHeader;

#[test]
fn unidirectional_stream_headers_round_trip() {
    let cases: [(UniStreamHeader, &[u8]); 7] = [
        (UniStreamHeader::Control, b"\x00"),
        (UniStreamHeader::Push { push_id: 5 }, b"\x01\x05"),
        (
            UniStreamHeader::Push {
                push_id: VARINT_MAX,
            },
            b"\x01\xff\xff\xff\xff\xff\xff\xff\xff",
        ),
        (UniStreamHeader::QpackEncoder, b"\x02"),
        (UniStreamHeader::QpackDecoder, b"\x03"),
        (UniStreamHeader::Unknown(StreamType::grease(0)), b"\x21"),
        // A WebTransport stream, with its session's ID.
        (
            UniStreamHeader::WebTransport { session_id: 4 },
            b"\x40\x54\x04",
        ),
    ];
    assert!(StreamType::grease(0).is_grease());
    for (header, wire) in cases {
        let mut buf = BytesMut::new();
        header.encode(&mut buf).unwrap();
        assert_eq!(&buf[..], wire, "{header:?}");

        // The stream's first frame follows the header and stays in the input.
        buf.extend_from_slice(b"\x04\x00");
        let mut input = buf.freeze();
        let mut decoder = UniStreamHeaderDecoder::new(Role::Client);
        assert_eq!(decoder.decode(&mut input), Ok(Some(header)));
        assert_eq!(&input[..], b"\x04\x00", "{header:?}");
        assert_eq!(decoder.decode(&mut input), Ok(None));
        assert_eq!(input.len(), 2, "a finished decoder consumes nothing");
    }
}

#[test]
fn stream_headers_decode_when_split_at_every_byte() {
    for header in [
        UniStreamHeader::Push { push_id: 1 << 40 },
        UniStreamHeader::WebTransport {
            session_id: 1 << 40,
        },
    ] {
        decodes_when_split(header);
    }
}

fn decodes_when_split(header: UniStreamHeader) {
    let mut wire = BytesMut::new();
    header.encode(&mut wire).unwrap();
    let header_len = wire.len();
    wire.extend_from_slice(b"\x01\x00");
    let wire = wire.freeze();
    for cut in 0..=wire.len() {
        let mut decoder = UniStreamHeaderDecoder::new(Role::Client);
        let mut first = wire.slice(..cut);
        let mut second = wire.slice(cut..);
        let mut decoded = decoder.decode(&mut first).unwrap();
        if decoded.is_none() {
            assert!(first.is_empty(), "cut at {cut}");
            decoded = decoder.decode(&mut second).unwrap();
        }
        assert_eq!(decoded, Some(header), "cut at {cut}");
        assert_eq!(
            first.len() + second.len(),
            wire.len() - header_len,
            "cut at {cut}"
        );
    }
    let mut decoder = UniStreamHeaderDecoder::new(Role::Client);
    let mut decoded = None;
    for byte in &wire[..header_len] {
        assert_eq!(decoded, None);
        decoded = decoder.decode(&mut &[*byte][..]).unwrap();
    }
    assert_eq!(decoded, Some(header));
}

#[test]
fn a_server_rejects_push_streams() {
    // The type alone is enough; the push ID never arrives.
    let mut decoder = UniStreamHeaderDecoder::new(Role::Server);
    let error = decoder.decode(&mut &b"\x01"[..]).unwrap_err();
    assert_eq!(error, DecodeError::UnexpectedStream(StreamType::PUSH));
    assert_eq!(error.code(), H3ErrorCode::STREAM_CREATION_ERROR);
    assert_eq!(
        decoder.decode(&mut &b"\x05"[..]),
        Err(error),
        "the error is kept"
    );

    for (wire, header) in [
        (&b"\x00"[..], UniStreamHeader::Control),
        (b"\x02", UniStreamHeader::QpackEncoder),
        (b"\x03", UniStreamHeader::QpackDecoder),
        (b"\x21", UniStreamHeader::Unknown(StreamType::grease(0))),
        (
            b"\x40\x54\x00",
            UniStreamHeader::WebTransport { session_id: 0 },
        ),
    ] {
        let mut decoder = UniStreamHeaderDecoder::new(Role::Server);
        assert_eq!(decoder.decode(&mut &wire[..]), Ok(Some(header)));
    }
}

#[test]
fn stream_headers_that_would_not_decode_as_given_are_not_encoded() {
    let cases = [
        (
            UniStreamHeader::Push {
                push_id: VARINT_MAX + 1,
            },
            EncodeError::ValueTooLarge,
        ),
        (
            UniStreamHeader::Unknown(StreamType::CONTROL),
            EncodeError::KnownStreamType(StreamType::CONTROL),
        ),
        (
            UniStreamHeader::Unknown(StreamType::PUSH),
            EncodeError::KnownStreamType(StreamType::PUSH),
        ),
        (
            UniStreamHeader::Unknown(StreamType::QPACK_DECODER),
            EncodeError::KnownStreamType(StreamType::QPACK_DECODER),
        ),
        (
            UniStreamHeader::Unknown(StreamType::WEBTRANSPORT),
            EncodeError::KnownStreamType(StreamType::WEBTRANSPORT),
        ),
        (
            UniStreamHeader::WebTransport {
                session_id: VARINT_MAX + 1,
            },
            EncodeError::ValueTooLarge,
        ),
    ];
    for (header, error) in cases {
        let mut buf = BytesMut::new();
        assert_eq!(header.encode(&mut buf), Err(error), "{header:?}");
        assert!(buf.is_empty(), "{header:?}");
    }
}

#[test]
fn webtransport_bidirectional_streams_start_with_the_signal_and_the_session_id() {
    let mut wire = BytesMut::new();
    WtBidiHeader { session_id: 8 }.encode(&mut wire).unwrap();
    assert_eq!(&wire[..], b"\x40\x41\x08");
    wire.extend_from_slice(b"\x00\x01");
    let header = WtBidiHeader { session_id: 8 };
    assert_eq!(
        WtBidiHeader::parse(&wire),
        BidiStart::WebTransport { header, len: 3 }
    );
    for end in 0..3 {
        assert_eq!(
            WtBidiHeader::parse(&wire[..end]),
            BidiStart::Incomplete,
            "{end}"
        );
    }
    // The signal in a longer encoding than it needs, and a session ID not yet complete.
    assert_eq!(
        WtBidiHeader::parse(b"\x80\x00\x00\x41\x04"),
        BidiStart::WebTransport {
            header: WtBidiHeader { session_id: 4 },
            len: 5
        }
    );
    assert_eq!(WtBidiHeader::parse(b"\x40\x41\x40"), BidiStart::Incomplete);
    // A request stream starts with a frame type: HEADERS, DATA or a reserved type.
    for start in [&b"\x01\x00"[..], b"\x00", b"\x21\x00", b"\x40\x40"] {
        assert_eq!(WtBidiHeader::parse(start), BidiStart::Request, "{start:x?}");
    }
    let mut out = BytesMut::new();
    assert_eq!(
        WtBidiHeader {
            session_id: VARINT_MAX + 1
        }
        .encode(&mut out),
        Err(EncodeError::ValueTooLarge)
    );
    assert!(out.is_empty());
}
