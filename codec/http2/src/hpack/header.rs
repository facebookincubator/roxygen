/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::borrow::Cow;
#[cfg(test)]
use std::cell::Cell;
use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use roxygen_core_types::headers::HttpCommonHeaders;
use roxygen_core_types::headers::HttpHeaderCode;
use roxygen_core_types::headers::HttpHeaderName;

#[cfg(test)]
thread_local! {
    static NAME_BUFFERS: Cell<usize> = const { Cell::new(0) };
    static COMMON_NAME_HASHES: Cell<usize> = const { Cell::new(0) };
}

/// The bytes of a `HeaderName`. Every form compares, hashes and prints as its bytes.
enum NameBytes {
    /// A common name's lowercase spelling from the generated table.
    Static(&'static [u8]),
    /// An uncommon name. Its clones share its one allocation, so a table entry takes the name of
    /// a field or of another entry without a copy.
    Shared(Arc<[u8]>),
    /// An uncommon name lowercased into the buffer given to `HeaderName::new_in_buffer`.
    Buffer(Vec<u8>),
}

impl NameBytes {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Static(bytes) => bytes,
            Self::Shared(bytes) => bytes,
            Self::Buffer(bytes) => bytes,
        }
    }
}

impl Clone for NameBytes {
    /// A buffer's clone is shared, so only `HeaderName::new_in_buffer` makes a `Buffer`.
    fn clone(&self) -> Self {
        match self {
            Self::Static(bytes) => Self::Static(bytes),
            Self::Shared(bytes) => Self::Shared(Arc::clone(bytes)),
            Self::Buffer(bytes) => {
                #[cfg(test)]
                HeaderName::record_name_buffer();
                Self::Shared(Arc::from(bytes.as_slice()))
            }
        }
    }
}

impl PartialEq for NameBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for NameBytes {}

impl PartialOrd for NameBytes {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for NameBytes {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

impl Hash for NameBytes {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl fmt::Debug for NameBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_slice(), formatter)
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct HeaderName {
    bytes: NameBytes,
    code: HttpHeaderCode,
}

impl HeaderName {
    pub fn new(name: impl AsRef<[u8]>) -> Self {
        let name = name.as_ref();
        #[cfg(test)]
        Self::record_common_name_hash();
        let code = HttpCommonHeaders::hash(name);
        if code.as_u8() >= HttpHeaderCode::COMMON_OFFSET {
            Self::from_code(code)
        } else {
            Self::other_unchecked(name)
        }
    }

    /// Builds an uncommon name, lowercased into one buffer, for a name the caller has already
    /// classified as `HttpHeaderCode::Other`. It does not classify `name` again.
    pub(crate) fn other_unchecked(name: &[u8]) -> Self {
        #[cfg(test)]
        Self::record_name_buffer();
        Self {
            bytes: NameBytes::Shared(name.iter().map(u8::to_ascii_lowercase).collect()),
            code: HttpHeaderCode::Other,
        }
    }

    /// Builds a name like `new`, but lowercases an uncommon name into `buffer`, cleared first,
    /// instead of a new allocation. That leaves `buffer` empty until `into_name_buffer` gives it
    /// back; a common name leaves `buffer` untouched.
    pub(crate) fn new_in_buffer(name: &[u8], buffer: &mut Vec<u8>) -> Self {
        #[cfg(test)]
        Self::record_common_name_hash();
        let code = HttpCommonHeaders::hash(name);
        if code.as_u8() >= HttpHeaderCode::COMMON_OFFSET {
            return Self::from_code(code);
        }
        let mut bytes = std::mem::take(buffer);
        bytes.clear();
        bytes.extend_from_slice(name);
        make_ascii_lowercase_wide(&mut bytes);
        Self {
            bytes: NameBytes::Buffer(bytes),
            code: HttpHeaderCode::Other,
        }
    }

    /// Gives back the buffer of a name built by `new_in_buffer`, or `None` for a common name.
    pub(crate) fn into_name_buffer(self) -> Option<Vec<u8>> {
        match self.bytes {
            NameBytes::Buffer(bytes) => Some(bytes),
            NameBytes::Static(_) | NameBytes::Shared(_) => None,
        }
    }

    pub fn from_code(code: HttpHeaderCode) -> Self {
        assert!(
            code.as_u8() >= HttpHeaderCode::COMMON_OFFSET,
            "HPACK header codes must identify a generated common name"
        );
        Self {
            bytes: NameBytes::Static(HttpCommonHeaders::name(
                code,
                roxygen_core_types::headers::HttpCommonHeaderTable::Lowercase,
            )),
            code,
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.bytes.as_slice()
    }

    pub fn code(&self) -> HttpHeaderCode {
        self.code
    }

    pub fn is_common_header(&self) -> bool {
        self.code.as_u8() >= HttpHeaderCode::COMMON_OFFSET
    }

    pub fn len(&self) -> usize {
        self.as_bytes().len()
    }

    pub fn is_empty(&self) -> bool {
        self.as_bytes().is_empty()
    }

    /// Counts one heap buffer allocated to hold header-name bytes.
    #[cfg(test)]
    pub(crate) fn record_name_buffer() {
        NAME_BUFFERS.set(NAME_BUFFERS.get() + 1);
    }

    /// Counts one name-classifying (`HttpCommonHeaders::hash`) call made from this crate.
    #[cfg(test)]
    pub(crate) fn record_common_name_hash() {
        COMMON_NAME_HASHES.set(COMMON_NAME_HASHES.get() + 1);
    }

    /// Returns how many header-name buffers this thread has allocated since the last call.
    #[cfg(test)]
    pub(crate) fn take_name_buffers() -> usize {
        NAME_BUFFERS.take()
    }

    /// Returns how many name-classifying calls this thread has made since the last call.
    #[cfg(test)]
    pub(crate) fn take_common_name_hashes() -> usize {
        COMMON_NAME_HASHES.take()
    }
}

/// Lowercases ASCII letters in place in fixed 16- and 8-byte steps, which compile to vector
/// operations: whole 16-byte chunks, then one 16-byte window that ends at the last byte, or two
/// 8-byte windows for 8 to 15 bytes. A window may overlap bytes already lowercased, which is
/// harmless because lowercasing is idempotent. Shorter names take the byte loop.
fn make_ascii_lowercase_wide(bytes: &mut [u8]) {
    if bytes.len() >= 16 {
        let (chunks, tail) = bytes.as_chunks_mut::<16>();
        let ragged = !tail.is_empty();
        chunks.as_flattened_mut().make_ascii_lowercase();
        if ragged && let Some(last) = bytes.last_chunk_mut::<16>() {
            last.make_ascii_lowercase();
        }
    } else if bytes.len() >= 8 {
        if let Some(first) = bytes.first_chunk_mut::<8>() {
            first.make_ascii_lowercase();
        }
        if let Some(last) = bytes.last_chunk_mut::<8>() {
            last.make_ascii_lowercase();
        }
    } else {
        bytes.make_ascii_lowercase();
    }
}

impl fmt::Display for HeaderName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", String::from_utf8_lossy(self.as_bytes()))
    }
}

impl From<HttpHeaderCode> for HeaderName {
    fn from(code: HttpHeaderCode) -> Self {
        Self::from_code(code)
    }
}

impl From<&str> for HeaderName {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}

impl From<&[u8]> for HeaderName {
    fn from(name: &[u8]) -> Self {
        Self::new(name)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, PartialOrd, Ord)]
pub struct HpackHeader {
    pub name: HeaderName,
    pub value: Box<[u8]>,
}

impl HpackHeader {
    pub const ENTRY_OVERHEAD: u32 = 32;

    pub fn new(name: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Self {
        Self {
            name: HeaderName::new(name),
            value: value.as_ref().to_vec().into_boxed_slice(),
        }
    }

    pub fn from_name(name: HeaderName, value: impl AsRef<[u8]>) -> Self {
        Self {
            name,
            value: value.as_ref().to_vec().into_boxed_slice(),
        }
    }

    pub fn real_bytes(&self) -> u32 {
        Self::real_bytes_for(self.name.len(), self.value.len())
    }

    pub fn real_bytes_for(name_size: usize, value_size: usize) -> u32 {
        u32::try_from(name_size.saturating_add(value_size)).unwrap_or(u32::MAX)
    }

    pub fn bytes(&self) -> u32 {
        Self::bytes_for(self.name.len(), self.value.len())
    }

    pub fn bytes_for(name_size: usize, value_size: usize) -> u32 {
        Self::ENTRY_OVERHEAD.saturating_add(Self::real_bytes_for(name_size, value_size))
    }

    pub(crate) fn as_parts(&self) -> (&HeaderName, &[u8]) {
        (&self.name, &self.value)
    }

    pub fn has_value(&self) -> bool {
        !self.value.is_empty()
    }
}

impl fmt::Display for HpackHeader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}: {}",
            self.name,
            String::from_utf8_lossy(&self.value)
        )
    }
}

pub(crate) struct EncodeHeader<'a> {
    name: HeaderName,
    value: Cow<'a, [u8]>,
}

impl<'a> EncodeHeader<'a> {
    pub(crate) fn borrowed(name: HeaderName, value: &'a [u8]) -> Self {
        Self {
            name,
            value: Cow::Borrowed(value),
        }
    }

    pub(crate) fn as_parts(&self) -> (&HeaderName, &[u8]) {
        (&self.name, &self.value)
    }

    pub(crate) fn into_owned(self) -> HpackHeader {
        HpackHeader {
            name: self.name,
            value: self.value.into_owned().into_boxed_slice(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Header<'a> {
    pub code: HttpHeaderCode,
    pub name: &'a [u8],
    pub value: &'a [u8],
}

impl<'a> Header<'a> {
    pub fn new(name: HttpHeaderName<'a>, value: &'a [u8]) -> Self {
        match name {
            HttpHeaderName::Code(code) => Self {
                code,
                name: HttpCommonHeaders::name(
                    code,
                    roxygen_core_types::headers::HttpCommonHeaderTable::Lowercase,
                ),
                value,
            },
            HttpHeaderName::Name(name) => Self {
                code: HttpCommonHeaders::hash(name),
                name,
                value,
            },
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct HeaderPiece<'a> {
    bytes: Cow<'a, [u8]>,
    multi_valued: bool,
}

impl<'a> HeaderPiece<'a> {
    pub fn borrowed(bytes: &'a [u8], multi_valued: bool) -> Self {
        Self {
            bytes: Cow::Borrowed(bytes),
            multi_valued,
        }
    }

    pub fn owned(bytes: impl Into<Vec<u8>>, multi_valued: bool) -> Self {
        Self {
            bytes: Cow::Owned(bytes.into()),
            multi_valued,
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.bytes.as_ref()
    }

    pub fn is_owned(&self) -> bool {
        matches!(self.bytes, Cow::Owned(_))
    }

    pub fn is_multi_valued(&self) -> bool {
        self.multi_valued
    }
}
