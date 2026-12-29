/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The capsules of a WebTransport data stream (RFC 9297, draft-ietf-webtrans-http3-17).

use bytes::Bytes;
use bytes::BytesMut;

use crate::Capsule;
use crate::CapsuleDecoder;
use crate::CapsuleError;
use crate::CapsuleType;
use crate::VARINT_MAX;
use crate::varint::put_varint;

/// Encodes a capsule of type `capsule_type` around `value`.
pub(crate) fn capsule(capsule_type: u64, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    put_varint(&mut out, capsule_type);
    put_varint(&mut out, value.len() as u64);
    out.extend_from_slice(value);
    out
}

pub(crate) fn varint(value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    put_varint(&mut out, value);
    out
}

/// Feeds `parts` in order and collects every capsule, or the first error.
fn decode_parts(parts: &[&[u8]]) -> Result<Vec<Capsule>, CapsuleError> {
    let mut decoder = CapsuleDecoder::new();
    let mut capsules = Vec::new();
    for part in parts {
        let mut input = Bytes::copy_from_slice(part);
        while let Some(capsule) = decoder.decode(&mut input)? {
            capsules.push(capsule);
        }
        assert!(
            input.is_empty(),
            "a decode that returns None consumes its input"
        );
    }
    decoder.finish()?;
    Ok(capsules)
}

#[test]
fn capsules_decode_from_input_split_anywhere() {
    let mut stream = Vec::new();
    stream.extend(capsule(0x190b_4d3d, &varint(1000)));
    stream.extend(capsule(0x190b_4d3f, &varint(4)));
    stream.extend(capsule(0x2843, &[0, 0, 0, 7, b'b', b'y', b'e']));
    stream.extend(capsule(0x78ae, &[]));
    stream.extend(capsule(0x190b_4d40, &varint(1 << 60)));
    stream.extend(capsule(0x190b_4d41, &varint(7)));
    stream.extend(capsule(0x190b_4d43, &varint(0)));
    stream.extend(capsule(0x190b_4d44, &varint(1)));
    // A reserved type with an empty value, and a value in a longer encoding than it needs.
    stream.extend(capsule(0x21, &[]));
    stream.extend(capsule(0x190b_4d3d, &[0xc0, 0, 0, 0, 0, 0, 0x10, 0x00]));
    let expected = vec![
        Capsule::MaxData(1000),
        Capsule::MaxStreamsBidi(4),
        Capsule::CloseSession {
            code: 7,
            reason: Bytes::from_static(b"bye"),
        },
        Capsule::DrainSession,
        Capsule::MaxStreamsUni(1 << 60),
        Capsule::DataBlocked(7),
        Capsule::StreamsBlockedBidi(0),
        Capsule::StreamsBlockedUni(1),
        Capsule::Other(CapsuleType::new(0x21).unwrap()),
        Capsule::MaxData(4096),
    ];

    assert_eq!(decode_parts(&[&stream]).unwrap(), expected);
    for split in 0..=stream.len() {
        let (first, second) = stream.split_at(split);
        assert_eq!(
            decode_parts(&[first, second]).unwrap(),
            expected,
            "split at {split}"
        );
    }
    let bytes: Vec<&[u8]> = stream.chunks(1).collect();
    assert_eq!(decode_parts(&bytes).unwrap(), expected);
}

#[test]
fn flow_control_capsules_hold_exactly_one_integer() {
    let max_data = CapsuleType::WT_MAX_DATA;
    let cases: [&[u8]; 4] = [
        // Empty, and longer than any integer.
        &[],
        &[0; 9],
        // A one-byte integer followed by another byte, and the first byte of a two-byte one.
        &[0x05, 0x00],
        &[0x40],
    ];
    for value in cases {
        let stream = capsule(max_data.as_u64(), value);
        assert_eq!(
            decode_parts(&[&stream]),
            Err(CapsuleError::Malformed(max_data)),
            "{value:x?}"
        );
    }

    // After an error the decoder consumes nothing and returns the same error.
    let mut decoder = CapsuleDecoder::new();
    let mut input = Bytes::from(capsule(max_data.as_u64(), &[]));
    assert!(decoder.decode(&mut input).is_err());
    let mut more = Bytes::from(capsule(max_data.as_u64(), &varint(1)));
    let unread = more.len();
    assert_eq!(
        decoder.decode(&mut more),
        Err(CapsuleError::Malformed(max_data))
    );
    assert_eq!(more.len(), unread);
    assert_eq!(decoder.finish(), Err(CapsuleError::Malformed(max_data)));
}

#[test]
fn a_data_stream_that_ends_inside_a_capsule_is_truncated() {
    let mut stream = capsule(0x190b_4d3d, &varint(1 << 20));
    let boundary = stream.len();
    stream.extend(capsule(0x2843, &[0, 0, 0, 0, b'x']));
    for end in 0..stream.len() {
        let result = decode_parts(&[&stream[..end]]);
        if end == 0 || end == boundary {
            assert!(result.is_ok(), "end {end}");
        } else {
            assert_eq!(result, Err(CapsuleError::Truncated), "end {end}");
        }
    }
    assert_eq!(decode_parts(&[&stream]).unwrap().len(), 2);
}

#[test]
fn session_capsules_are_parsed_also_without_flow_control() {
    let stream = [
        capsule(0x190b_4d3d, &varint(1000)),
        capsule(0x2843, &[0xff, 0xff, 0xff, 0xfe]),
        capsule(0x78ae, &[]),
    ]
    .concat();
    let mut decoder = CapsuleDecoder::skipping_flow_control();
    let mut input = Bytes::from(stream);
    let mut capsules = Vec::new();
    while let Some(capsule) = decoder.decode(&mut input).unwrap() {
        capsules.push(capsule);
    }
    assert_eq!(
        capsules,
        [
            Capsule::Other(CapsuleType::WT_MAX_DATA),
            Capsule::CloseSession {
                code: 0xffff_fffe,
                reason: Bytes::new(),
            },
            Capsule::DrainSession,
        ]
    );
}

#[test]
fn close_and_drain_capsules_must_be_well_formed() {
    let close = CapsuleType::WT_CLOSE_SESSION;
    let longest = [&[0, 0, 0, 1][..], &[b'a'; 1024]].concat();
    let reason = Bytes::copy_from_slice(&longest[4..]);
    assert_eq!(
        decode_parts(&[&capsule(close.as_u64(), &longest)]),
        Ok(vec![Capsule::CloseSession { code: 1, reason }])
    );
    let too_long = [&longest[..], b"a"].concat();
    for value in [
        // No room for the error code, a reason over 1024 bytes, and a reason that is not UTF-8.
        &[0, 0, 0][..],
        &too_long,
        &[0, 0, 0, 1, 0xc3],
    ] {
        assert_eq!(
            decode_parts(&[&capsule(close.as_u64(), value)]),
            Err(CapsuleError::Malformed(close)),
            "{:x?}",
            &value[..value.len().min(8)]
        );
    }
    let drain = CapsuleType::WT_DRAIN_SESSION;
    assert_eq!(
        decode_parts(&[&capsule(drain.as_u64(), &[0])]),
        Err(CapsuleError::Malformed(drain))
    );
}

#[test]
fn capsules_encode_as_they_decode() {
    let capsules = [
        Capsule::MaxData(1 << 30),
        Capsule::MaxStreamsBidi(4),
        Capsule::MaxStreamsUni(1 << 60),
        Capsule::DataBlocked(7),
        Capsule::StreamsBlockedBidi(0),
        Capsule::StreamsBlockedUni(1),
        Capsule::CloseSession {
            code: 0x0102_0304,
            reason: Bytes::from_static("adieu \u{1f44b}".as_bytes()),
        },
        Capsule::DrainSession,
    ];
    let mut wire = BytesMut::new();
    for capsule in &capsules {
        capsule.encode(&mut wire).unwrap();
    }
    assert_eq!(
        &wire[..4],
        &[0x80 | 0x19, 0x0b, 0x4d, 0x3d],
        "WT_MAX_DATA leads"
    );
    assert_eq!(decode_parts(&[&wire]).unwrap(), capsules);
    assert_eq!(
        &capsule(0x2843, &[0, 0, 0, 9, b'x'])[..],
        &{
            let mut out = BytesMut::new();
            Capsule::CloseSession {
                code: 9,
                reason: Bytes::from_static(b"x"),
            }
            .encode(&mut out)
            .unwrap();
            out
        }[..]
    );

    // A capsule that would not decode as given is not encoded.
    let long = Bytes::from(vec![b'a'; 1025]);
    for bad in [
        Capsule::CloseSession {
            code: 0,
            reason: long,
        },
        Capsule::MaxData(VARINT_MAX + 1),
        Capsule::Other(CapsuleType::WT_MAX_DATA),
    ] {
        let mut out = BytesMut::new();
        assert!(bad.encode(&mut out).is_err(), "{bad:?}");
        assert!(out.is_empty(), "{bad:?}");
    }
}
