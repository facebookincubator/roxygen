/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The capsules of a WebTransport data stream (RFC 9297, draft-ietf-webtrans-http3-17).

use bytes::Bytes;

use crate::Capsule;
use crate::CapsuleDecoder;
use crate::CapsuleError;
use crate::CapsuleType;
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
    // WT_CLOSE_SESSION is not a flow-control capsule: its value is skipped.
    stream.extend(capsule(0x2843, &[0, 0, 0, 7, b'b', b'y', b'e']));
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
        Capsule::Other(CapsuleType::new(0x2843).unwrap()),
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
