/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Capsule and variable-length integer bytes for the session tests, built through the codec's
//! public API.

use crate::codec::varint::encode_varint;

/// Encodes a capsule of type `capsule_type` around `value`.
pub(crate) fn capsule(capsule_type: u64, value: &[u8]) -> Vec<u8> {
    let mut out = varint(capsule_type);
    out.extend(varint(value.len() as u64));
    out.extend_from_slice(value);
    out
}

pub(crate) fn varint(value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    encode_varint(&mut out, value).expect("the value fits a variable-length integer");
    out
}
