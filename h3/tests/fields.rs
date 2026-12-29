/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::Cell;
use std::cell::RefCell;
use std::thread::LocalKey;
use std::time::Duration;
use std::time::Instant;

use roxygen_qpack::StringLiteral;
use roxygen_qpack::instructions::EncoderInstruction;

use super::*;

/// A field line's name and value, and the static table reference passed with it to the encoder.
type EncodedLine = (Vec<u8>, Vec<u8>, StaticRef);

thread_local! {
    /// The number of literal field names that the request builder classified on this thread.
    pub(super) static NAME_CHECKS: Cell<usize> = const { Cell::new(0) };
    /// The number of field values that the request builder checked on this thread.
    pub(super) static VALUE_CHECKS: Cell<usize> = const { Cell::new(0) };
    /// The number of request authorities that the request builder checked on this thread.
    pub(super) static AUTHORITY_CHECKS: Cell<usize> = const { Cell::new(0) };
    /// The number of times a finished request head read its `host` header back on this thread.
    pub(super) static HOST_READ_BACKS: Cell<usize> = const { Cell::new(0) };
    /// The lines that response and trailer encoding passed to QPACK on this thread.
    static ENCODED_LINES: RefCell<Vec<EncodedLine>> = const { RefCell::new(Vec::new()) };
}

pub(super) fn count(counter: &'static LocalKey<Cell<usize>>) {
    counter.set(counter.get() + 1);
}

pub(super) fn record_encoded_line(line: &FieldLine<'_>, static_ref: StaticRef) {
    ENCODED_LINES.with_borrow_mut(|lines| {
        lines.push((line.name.to_vec(), line.value.to_vec(), static_ref));
    });
}

/// The reference request builder, which ignores the static table entries that QPACK resolves and
/// checks every name and value. Its value and authority rules are its own copies, so that the
/// builder under test is compared with fixed rules.
mod reference {
    use std::net::Ipv6Addr;

    use roxygen_core::headers::HttpCommonHeaders;
    use roxygen_core::headers::HttpHeaderCode;
    use roxygen_core::http::HttpHeaderSize;
    use roxygen_core::http::HttpMethod;
    use roxygen_core::http::Method as MethodToken;
    use roxygen_core::message::HttpMessage;
    use roxygen_qpack::Decoder;
    use roxygen_qpack::FieldLine;

    use super::super::ConnectForms;
    use super::super::FieldError;
    use super::super::Method;
    use super::super::Path;
    use super::super::RequestHead;
    use super::super::Scheme;
    use super::super::connection_specific;
    use super::super::line_size;
    use super::super::parse_content_length;
    use super::super::valid_name;
    use super::super::valid_scheme;
    use super::super::valid_token;

    /// Returns whether `value` follows the field-content rule of RFC 9110: it does not contain a
    /// control character other than HTAB, or start or end with SP or HTAB.
    pub(super) fn valid_value(value: &[u8]) -> bool {
        let inner = |byte: Option<&u8>| !matches!(byte, Some(b' ' | b'\t'));
        inner(value.first())
            && inner(value.last())
            && value
                .iter()
                .all(|&byte| (byte >= 0x20 || byte == b'\t') && byte != 0x7f)
    }

    /// The parts that a valid URI authority has.
    #[derive(Clone, Copy, Debug)]
    pub(super) struct Authority {
        pub(super) userinfo: bool,
        /// Whether the host is not empty.
        pub(super) host: bool,
        /// Whether a port that is not empty follows the host.
        pub(super) port: bool,
    }

    /// Parses a URI authority (RFC 3986), which may be empty: an optional userinfo, a host that
    /// is an IP literal in brackets or a registered name, and an optional port. `None` if `value`
    /// is not one.
    pub(super) fn parse_authority(value: &[u8]) -> Option<Authority> {
        let (userinfo, host_port) = match value.iter().rposition(|&byte| byte == b'@') {
            Some(at) => (Some(&value[..at]), &value[at + 1..]),
            None => (None, value),
        };
        let (host, port) = match host_port.strip_prefix(b"[") {
            // The colons of an IPv6 literal do not start the port.
            Some(rest) => {
                let close = rest.iter().position(|&byte| byte == b']')?;
                let literal = &rest[..close];
                let port = match &rest[close + 1..] {
                    [] => None,
                    [b':', port @ ..] => Some(port),
                    _ => return None,
                };
                if !ip_literal(literal) {
                    return None;
                }
                (literal, port)
            }
            None => {
                let (host, port) = match host_port.iter().position(|&byte| byte == b':') {
                    Some(colon) => (&host_port[..colon], Some(&host_port[colon + 1..])),
                    None => (host_port, None),
                };
                if !uri_chars(host, b"") {
                    return None;
                }
                (host, port)
            }
        };
        let valid = userinfo.is_none_or(|userinfo| uri_chars(userinfo, b":"))
            && port.is_none_or(|port| port.iter().all(u8::is_ascii_digit));
        valid.then_some(Authority {
            userinfo: userinfo.is_some(),
            host: !host.is_empty(),
            port: port.is_some_and(|port| !port.is_empty()),
        })
    }

    /// Returns whether `literal`, the text inside an IP literal's brackets, is an IPv6 address or
    /// an IPvFuture.
    fn ip_literal(literal: &[u8]) -> bool {
        let [b'v' | b'V', future @ ..] = literal else {
            return str::from_utf8(literal).is_ok_and(|text| text.parse::<Ipv6Addr>().is_ok());
        };
        let Some(dot) = future.iter().position(|&byte| byte == b'.') else {
            return false;
        };
        let (version, address) = (&future[..dot], &future[dot + 1..]);
        !version.is_empty()
            && version.iter().all(u8::is_ascii_hexdigit)
            && !address.is_empty()
            && !address.contains(&b'%')
            && uri_chars(address, b":")
    }

    /// Returns whether `value` holds only unreserved characters, sub-delims, percent-encoded
    /// octets and the `extra` bytes (RFC 3986).
    fn uri_chars(value: &[u8], extra: &[u8]) -> bool {
        let mut rest = value;
        while let [byte, tail @ ..] = rest {
            rest = tail;
            if *byte == b'%' {
                let [high, low, tail @ ..] = rest else {
                    return false;
                };
                if !high.is_ascii_hexdigit() || !low.is_ascii_hexdigit() {
                    return false;
                }
                rest = tail;
            } else if !(byte.is_ascii_alphanumeric()
                || b"-._~!$&'()*+,;=".contains(byte)
                || extra.contains(byte))
            {
                return false;
            }
        }
        true
    }

    pub(super) fn decode_request(
        decoder: &mut Decoder,
        block: &[u8],
        max_size: u64,
        connect: ConnectForms,
    ) -> Result<RequestHead, FieldError> {
        let mut builder = RequestBuilder::new(max_size, connect);
        decoder
            .decode_field_section(block, |line| builder.field(line))
            .map_err(FieldError::Qpack)?;
        builder.finish(block.len())
    }

    /// The state of a request head while its field lines arrive.
    struct RequestBuilder {
        message: Box<HttpMessage>,
        max_size: u64,
        size: u64,
        method: Option<Method>,
        scheme: Option<Scheme>,
        path: Option<Path>,
        authority: Option<bool>,
        /// Whether a `host` header arrived.
        host: bool,
        regular: bool,
        content_length: Option<u64>,
        malformed: bool,
        connect: ConnectForms,
        protocol: bool,
    }

    impl RequestBuilder {
        fn new(max_size: u64, connect: ConnectForms) -> Self {
            Self {
                message: Box::new(HttpMessage::new()),
                max_size,
                size: 0,
                method: None,
                scheme: None,
                path: None,
                authority: None,
                host: false,
                regular: false,
                content_length: None,
                malformed: false,
                connect,
                protocol: false,
            }
        }

        /// Applies one field line. After the first error the rest are only decoded, so that QPACK
        /// errors still surface.
        fn field(&mut self, line: FieldLine<'_>) {
            if self.malformed {
                return;
            }
            self.size = self.size.saturating_add(line_size(&line));
            let ok = self.size <= self.max_size
                && valid_value(line.value)
                && if line.name.starts_with(b":") {
                    self.pseudo(line.name, line.value)
                } else {
                    self.regular(line.name, line.value)
                };
            self.malformed = !ok;
        }

        fn pseudo(&mut self, name: &[u8], value: &[u8]) -> bool {
            if self.regular {
                return false;
            }
            match name {
                b":method" if self.method.is_none() => {
                    // Methods are case-sensitive (RFC 9110): the token is kept as sent, and only
                    // the exact spellings are CONNECT and OPTIONS.
                    let Some(method) = MethodToken::from_exact_token(value) else {
                        return false;
                    };
                    self.method = Some(match method.recognized() {
                        Some(HttpMethod::Connect) => Method::Connect,
                        Some(HttpMethod::Options) => Method::Options,
                        Some(HttpMethod::Head) => Method::Head,
                        _ => Method::Other,
                    });
                    self.message.set_method(method).is_ok()
                }
                b":scheme" if self.scheme.is_none() => {
                    if !valid_scheme(value) {
                        return false;
                    }
                    // Schemes are case-insensitive (RFC 3986).
                    let secure = value.eq_ignore_ascii_case(b"https");
                    if secure {
                        self.message.set_secure(true);
                    }
                    self.scheme = Some(if secure || value.eq_ignore_ascii_case(b"http") {
                        Scheme::Http
                    } else {
                        Scheme::Other
                    });
                    true
                }
                b":authority" if self.authority.is_none() => {
                    self.authority = Some(value.is_empty());
                    if !value.is_empty() {
                        self.message.headers_mut().add(HttpHeaderCode::Host, value);
                    }
                    true
                }
                b":path" if self.path.is_none() => {
                    let path = match value {
                        b"" => Path::Empty,
                        b"*" => Path::Asterisk,
                        // RFC 9114 requires the path and query of the target URI, so another form,
                        // a fragment or whitespace is malformed.
                        [b'/', ..]
                            if value
                                .iter()
                                .all(|&byte| byte > 0x20 && byte != 0x7f && byte != b'#') =>
                        {
                            Path::Origin
                        }
                        _ => return false,
                    };
                    self.path = Some(path);
                    path == Path::Empty || self.message.set_url(value, false).is_ok()
                }
                b":protocol" if self.connect.extended && !self.protocol => {
                    if !valid_token(value) {
                        return false;
                    }
                    self.message.set_upgrade_protocol(value);
                    self.protocol = true;
                    true
                }
                // Duplicates, `:status`, `:protocol` when Extended CONNECT is not offered, and
                // undefined pseudo-header fields.
                _ => false,
            }
        }

        fn regular(&mut self, name: &[u8], value: &[u8]) -> bool {
            self.regular = true;
            if !valid_name(name) {
                return false;
            }
            let code = HttpCommonHeaders::hash(name);
            match code {
                HttpHeaderCode::Te => {
                    if !value.eq_ignore_ascii_case(b"trailers") {
                        return false;
                    }
                }
                code if connection_specific(code) => return false,
                HttpHeaderCode::ContentLength => {
                    let Some(length) = parse_content_length(value) else {
                        return false;
                    };
                    match self.content_length {
                        Some(previous) if previous != length => return false,
                        Some(_) => return true,
                        None => self.content_length = Some(length),
                    }
                }
                HttpHeaderCode::Host => {
                    if let Some(authority_empty) = self.authority {
                        // RFC 9114 requires `host` to equal `:authority` when both are present.
                        let authority = self.message.headers().get_single_or_empty(code);
                        return !authority_empty && authority == value;
                    }
                    if self.host {
                        return false;
                    }
                    self.host = true;
                }
                _ => {}
            }
            if code == HttpHeaderCode::Other {
                self.message.headers_mut().add_uncommon(name, value);
            } else {
                self.message.headers_mut().add(code, value);
            }
            true
        }

        fn finish(mut self, encoded_len: usize) -> Result<RequestHead, FieldError> {
            if self.malformed {
                return Err(FieldError::Malformed);
            }
            // `:authority`, or else `host`: the two have been checked to agree when both arrived.
            let host = self
                .message
                .headers()
                .get_single_or_empty(HttpHeaderCode::Host);
            let Some(authority) = parse_authority(host) else {
                return Err(FieldError::Malformed);
            };
            // RFC 9110 and RFC 9114 require the authority of an http or https URI, or of CONNECT,
            // to have a host and to omit userinfo.
            let named = authority.host && !authority.userinfo;
            let complete = match (self.method, self.scheme, self.path) {
                // Extended CONNECT names a target URI, whose authority need not carry a port
                // (RFC 9220).
                (Some(Method::Connect), Some(Scheme::Http), Some(Path::Origin))
                    if self.protocol =>
                {
                    self.authority == Some(false) && named
                }
                // CONNECT names only an authority, with the host and port (RFC 9114).
                (Some(Method::Connect), None, None) if !self.protocol => {
                    self.authority == Some(false) && named && authority.port
                }
                (Some(Method::Connect), Some(Scheme::Http), Some(Path::Origin))
                    if self.connect.scheme_and_path && !self.protocol =>
                {
                    self.authority == Some(false) && named && authority.port
                }
                (Some(method), Some(scheme), Some(path))
                    if method != Method::Connect && !self.protocol =>
                {
                    let target = match path {
                        Path::Origin => true,
                        Path::Asterisk => method == Method::Options,
                        Path::Empty => false,
                    };
                    target && (scheme != Scheme::Http || named)
                }
                _ => false,
            };
            if !complete {
                return Err(FieldError::Malformed);
            }
            let headers = self.message.headers_mut();
            if headers.number_of_values(HttpHeaderCode::Cookie) > 1 {
                // Cookie crumbs reach the application as one value, as RFC 9114 requires.
                let cookie = headers.combine(HttpHeaderCode::Cookie, b"; ");
                headers.set(HttpHeaderCode::Cookie, cookie);
            }
            self.message.set_http_version(1, 1);
            self.message.set_advanced_protocol_string(b"h3");
            let encoded = u32::try_from(encoded_len).unwrap_or(u32::MAX);
            self.message.set_ingress_header_size(HttpHeaderSize {
                compressed: encoded,
                uncompressed: u32::try_from(self.size).unwrap_or(u32::MAX),
                compressed_block: encoded,
            });
            Ok(RequestHead {
                message: self.message,
                content_length: self.content_length,
                connect: self.method == Some(Method::Connect),
                head_request: self.method == Some(Method::Head),
                authority: self.authority == Some(false),
            })
        }
    }
}

/// An encoded field section that a test builds line by line, choosing each line's representation.
struct Block(Vec<u8>);

impl Block {
    fn new() -> Self {
        // Required Insert Count 0 and Delta Base 0.
        Self(vec![0, 0])
    }

    fn integer(&mut self, first: u8, prefix_bits: u8, value: usize) {
        let max = (1usize << prefix_bits) - 1;
        if value < max {
            self.0.push(first | value as u8);
            return;
        }
        self.0.push(first | max as u8);
        let mut rest = value - max;
        while rest >= 0x80 {
            self.0.push(0x80 | (rest & 0x7f) as u8);
            rest >>= 7;
        }
        self.0.push(rest as u8);
    }

    /// Appends an Indexed Field Line for a static table entry.
    fn indexed(&mut self, index: u8) {
        self.integer(0b1100_0000, 6, usize::from(index));
    }

    /// Appends a Literal Field Line with a static Name Reference and a raw value.
    fn name_ref(&mut self, index: u8, value: &[u8]) {
        self.integer(0b0101_0000, 4, usize::from(index));
        self.integer(0, 7, value.len());
        self.0.extend_from_slice(value);
    }

    /// Appends a Literal Field Line with Literal Name, both raw.
    fn literal(&mut self, name: &[u8], value: &[u8]) {
        self.integer(0b0010_0000, 3, name.len());
        self.0.extend_from_slice(name);
        self.integer(0, 7, value.len());
        self.0.extend_from_slice(value);
    }

    /// Starts a section that may reference the first dynamic table entry of a decoder from
    /// [`one_entry_decoder`]: Required Insert Count 1 (encoded 2 under a 4,096-byte maximum) and
    /// Base 1.
    fn after_one_insert() -> Self {
        Self(vec![2, 0])
    }

    /// Appends an Indexed Field Line for the dynamic table entry just below the Base.
    fn dynamic(&mut self) {
        self.0.push(0b1000_0000);
    }
}

/// Returns a decoder with a 4,096-byte dynamic table that holds the entry `insert` adds.
fn one_entry_decoder(insert: EncoderInstruction<'_>) -> Decoder {
    let mut decoder = Decoder::with_max_capacity(4096);
    let mut instructions = Vec::new();
    EncoderInstruction::SetDynamicTableCapacity(4096).encode(&mut instructions);
    insert.encode(&mut instructions);
    let fed = decoder.feed_encoder_stream(&instructions);
    assert_eq!(fed.ok(), Some(instructions.len()));
    decoder
}

fn raw(data: &[u8]) -> StringLiteral<'_> {
    StringLiteral {
        huffman: false,
        data,
    }
}

/// The outcome of decoding a request head, comparable across builders. The message is compared
/// by its debug form without its creation time, and by the wire order its `priority` sets.
#[derive(Debug, Eq, PartialEq)]
enum Outcome {
    Accepted {
        message: String,
        order: SendOrder,
        content_length: Option<u64>,
        connect: bool,
        head_request: bool,
        authority: bool,
    },
    Refused(FieldError),
}

fn outcome(result: Result<RequestHead, FieldError>) -> Outcome {
    match result {
        Ok(head) => {
            let message = format!("{:?}", head.message);
            let start = message
                .find("start_time: ")
                .expect("the message has a start time");
            let end = message
                .find("destination_address: ")
                .expect("and a destination");
            Outcome::Accepted {
                message: format!("{}{}", &message[..start], &message[end..]),
                order: request_order(&head.message),
                content_length: head.content_length,
                connect: head.connect,
                head_request: head.head_request,
                authority: head.authority,
            }
        }
        Err(error) => Outcome::Refused(error),
    }
}

const VALUES: &[&[u8]] = &[
    b"",
    b"GET",
    b"POST",
    b"CONNECT",
    b"OPTIONS",
    b"HEAD",
    b"get",
    b"G T",
    b"https",
    b"http",
    b"HTTPS",
    b"ftp",
    b"1http",
    b"/",
    b"*",
    b"/index.html?q=1",
    b"/a#b",
    b"/a b",
    b"x",
    b"example.com",
    b"example.com:443",
    b"[::1]:8443",
    b"[v1.x]",
    b"[::1",
    b"u@example.com",
    b"example.com:",
    b"0",
    b"42",
    b"-1",
    b"18446744073709551616",
    b"trailers",
    b"Trailers",
    b" lead",
    b"trail ",
    b"\tlead",
    b"trail\t",
    b" ",
    b"\t",
    b"a\tb",
    b"a\x00b",
    b"\x01ab",
    b"a\x1fb",
    b"ab\n",
    b"\rab",
    b"a\x7fb",
    b"\x7fab",
    b"ab\x7f",
    b"\x80\xff",
    b"a\x80",
    b"\xffb",
    b"u=1, i",
    b"u=0",
    b"i, u=6, o=9",
    b"u=8",
    b"text/plain",
    b"/a?b",
    b"/a?b?c",
    b"/?",
    b"/#",
    b"/a?b#c",
    b"/\x80?\xff",
    b"/a\x7f",
    b"/a\tb",
    b"/a?b c",
    b"u:p@h",
    b"[fe80::1%25eth0]",
    b"Example.COM:8443",
    b" example.com",
    b"example.com ",
    b"/a?",
    b"/a/b?c=d&e=f",
    b"/%7e?x",
    b"/\x80\x9f\xc0\xff?\xa0=\xfe",
    b"/a/b?c=d&e=f&g=h&i=jkl",
    b"/a/b?c=d&e=f&g=h&i=jklm",
    &LONG_PATH,
];

/// A 255-byte origin-form path with a query, in which a later `?` is part of the query.
const LONG_PATH: [u8; 255] = {
    let mut path = [b'x'; 255];
    path[0] = b'/';
    path[100] = b'/';
    path[160] = b'?';
    path[200] = b'=';
    path[220] = b'&';
    path[240] = b'?';
    path
};

/// Authorities that the request builder must accept or refuse as before, in `:authority`, in
/// `host`, or in both: userinfo, ports, percent-encoding, IP literals, case, and whitespace at
/// either end.
const AUTHORITIES: &[&[u8]] = &[
    b"u:p@h",
    b"u:pw@h:80",
    b"a@b@c",
    b"h:1:2",
    b":80",
    b"h:",
    b"%41b",
    b"a%4",
    b"[::1]x",
    b"[v1.x]:80",
    b"[fe80::1%25eth0]",
    b"Example.COM:8443",
    b" example.com",
    b"example.com ",
    b"\texample.com",
    b"example.com\t",
    b"example.com",
    b"localhost:8443",
    b"[::1]:8443",
    b"u@x",
    b"",
];

const NAMES: &[&[u8]] = &[
    b":method",
    b":scheme",
    b":authority",
    b":path",
    b":status",
    b":protocol",
    b":Method",
    b":",
    b":foo",
    b"host",
    b"Host",
    b"content-length",
    b"te",
    b"connection",
    b"keep-alive",
    b"transfer-encoding",
    b"upgrade",
    b"proxy-connection",
    b"cookie",
    b"x-custom",
    b"X-Custom",
    b"",
    b"bad name",
    b"user-agent",
    b"accept",
    b"priority",
    b"link",
];

/// Decodes `block` with both builders and checks that they agree. Returns whether it was
/// accepted.
fn compare(block: &[u8], max_size: u64) -> bool {
    compare_with(block, max_size, ConnectForms::default())
}

/// [`compare`], with the CONNECT forms in `connect` accepted.
fn compare_with(block: &[u8], max_size: u64, connect: ConnectForms) -> bool {
    let expected = outcome(reference::decode_request(
        &mut Decoder::new(),
        block,
        max_size,
        connect,
    ));
    let actual = outcome(decode_request(
        &mut Decoder::new(),
        0,
        block,
        max_size,
        Instant::now(),
        connect,
    ));
    assert_eq!(
        actual, expected,
        "{block:02x?} under {max_size} with {connect:?}"
    );
    matches!(actual, Outcome::Accepted { .. })
}

const STRICT: ConnectForms = ConnectForms {
    extended: false,
    scheme_and_path: false,
};
const EXTENDED: ConnectForms = ConnectForms {
    extended: true,
    scheme_and_path: false,
};
const LENIENT: ConnectForms = ConnectForms {
    extended: false,
    scheme_and_path: true,
};
const EXTENDED_AND_LENIENT: ConnectForms = ConnectForms {
    extended: true,
    scheme_and_path: true,
};

/// The pseudo-header fields of a request head. A field that is `None` is left out.
#[derive(Clone, Copy)]
struct Pseudo<'a> {
    method: &'a [u8],
    scheme: Option<&'a [u8]>,
    authority: Option<&'a [u8]>,
    path: Option<&'a [u8]>,
    protocol: Option<&'a [u8]>,
}

impl Pseudo<'_> {
    /// Encodes the fields, each under its static name, and `:protocol`, which the static table
    /// lacks, under a literal name.
    fn block(&self) -> Block {
        let mut block = Block::new();
        block.name_ref(15, self.method);
        for (index, value) in [(22, self.scheme), (0, self.authority), (1, self.path)] {
            if let Some(value) = value {
                block.name_ref(index, value);
            }
        }
        if let Some(protocol) = self.protocol {
            block.literal(b":protocol", protocol);
        }
        block
    }

    /// Decodes the fields with the builder under test, accepting the CONNECT forms in `connect`.
    fn decode(&self, connect: ConnectForms) -> Result<RequestHead, FieldError> {
        let block = self.block();
        decode_request(
            &mut Decoder::new(),
            0,
            &block.0,
            u64::MAX,
            Instant::now(),
            connect,
        )
    }

    /// Returns whether both builders accept the fields under `connect`.
    fn accepted(&self, connect: ConnectForms) -> bool {
        compare_with(&self.block().0, u64::MAX, connect)
    }

    /// Returns these fields as changed by `edit`.
    fn with(mut self, edit: impl FnOnce(&mut Self)) -> Self {
        edit(&mut self);
        self
    }
}

/// A CONNECT that names only an authority with a host and port, as RFC 9114 requires.
const CONNECT: Pseudo<'static> = Pseudo {
    method: b"CONNECT",
    scheme: None,
    authority: Some(b"example.com:443"),
    path: None,
    protocol: None,
};

/// A CONNECT that also carries a scheme and an origin-form path, as clients built on the `h3`
/// crate send it.
const CONNECT_WITH_SCHEME_AND_PATH: Pseudo<'static> = Pseudo {
    scheme: Some(b"https"),
    path: Some(b"/"),
    ..CONNECT
};

/// An Extended CONNECT, whose authority does not carry a port.
const CONNECT_UDP: Pseudo<'static> = Pseudo {
    method: b"CONNECT",
    scheme: Some(b"https"),
    authority: Some(b"example.com"),
    path: Some(b"/.well-known/masque/udp/192.0.2.6/443/"),
    protocol: Some(b"connect-udp"),
};

#[test]
fn a_connect_with_a_scheme_or_path_is_malformed_by_default() {
    assert_eq!(ConnectForms::default(), STRICT);
    assert!(CONNECT.accepted(STRICT));
    let scheme_only = CONNECT_WITH_SCHEME_AND_PATH.with(|p| p.path = None);
    let path_only = CONNECT_WITH_SCHEME_AND_PATH.with(|p| p.scheme = None);
    for request in [CONNECT_WITH_SCHEME_AND_PATH, scheme_only, path_only] {
        // Offering Extended CONNECT does not loosen the form of a CONNECT without `:protocol`.
        for connect in [STRICT, EXTENDED] {
            assert!(
                !request.accepted(connect),
                "scheme {:?}, path {:?} under {connect:?}",
                request.scheme,
                request.path
            );
        }
    }
}

#[test]
fn the_lenient_connect_form_names_an_authority_with_a_port() {
    for connect in [LENIENT, EXTENDED_AND_LENIENT] {
        assert!(
            CONNECT_WITH_SCHEME_AND_PATH.accepted(connect),
            "{connect:?}"
        );
        assert!(
            CONNECT.accepted(connect),
            "the RFC 9114 form under {connect:?}"
        );
    }
    let http = Pseudo {
        scheme: Some(b"http"),
        path: Some(b"/a?b"),
        ..CONNECT_WITH_SCHEME_AND_PATH
    };
    assert!(http.accepted(LENIENT), "http and a query");
    let Ok(head) = CONNECT_WITH_SCHEME_AND_PATH.decode(LENIENT) else {
        panic!("the lenient form is accepted");
    };
    assert!(head.connect);
    assert_eq!(head.message.upgrade_protocol(), None);
    assert_eq!(
        head.message
            .headers()
            .get_single_or_empty(HttpHeaderCode::Host),
        b"example.com:443"
    );

    let refused: &[(&str, fn(&mut Pseudo<'_>))] = &[
        ("an authority without a port", |p| {
            p.authority = Some(b"example.com")
        }),
        ("an empty authority", |p| p.authority = Some(b"")),
        ("no authority", |p| p.authority = None),
        ("an authority with userinfo", |p| {
            p.authority = Some(b"u@example.com:443")
        }),
        ("an empty path", |p| p.path = Some(b"")),
        ("an asterisk path", |p| p.path = Some(b"*")),
        ("a scheme without a path", |p| p.path = None),
        ("a path without a scheme", |p| p.scheme = None),
        ("an ftp scheme", |p| p.scheme = Some(b"ftp")),
        ("a :protocol without Extended CONNECT", |p| {
            p.protocol = Some(b"connect-udp")
        }),
    ];
    for &(case, edit) in refused {
        let request = CONNECT_WITH_SCHEME_AND_PATH.with(edit);
        assert!(!request.accepted(LENIENT), "{case}");
    }
}

#[test]
fn extended_connect_names_a_target_uri_and_a_token_protocol() {
    for connect in [EXTENDED, EXTENDED_AND_LENIENT] {
        assert!(CONNECT_UDP.accepted(connect), "{connect:?}");
    }
    let Ok(head) = CONNECT_UDP.decode(EXTENDED) else {
        panic!("an Extended CONNECT is accepted when offered");
    };
    assert!(head.connect);
    assert_eq!(head.message.upgrade_protocol(), Some(&b"connect-udp"[..]));
    let websocket = Pseudo {
        scheme: Some(b"http"),
        authority: Some(b"example.com:8080"),
        path: Some(b"/chat?room=1"),
        protocol: Some(b"websocket"),
        ..CONNECT_UDP
    };
    assert!(websocket.accepted(EXTENDED), "http, a port and a query");

    // `:protocol` is a malformed pseudo-header field unless Extended CONNECT is offered.
    for connect in [STRICT, LENIENT] {
        assert!(!CONNECT_UDP.accepted(connect), "not offered: {connect:?}");
    }

    let refused: &[(&str, fn(&mut Pseudo<'_>))] = &[
        ("an empty path", |p| p.path = Some(b"")),
        ("an asterisk path", |p| p.path = Some(b"*")),
        ("no path", |p| p.path = None),
        ("no scheme", |p| p.scheme = None),
        ("an ftp scheme", |p| p.scheme = Some(b"ftp")),
        ("no authority", |p| p.authority = None),
        ("an empty authority", |p| p.authority = Some(b"")),
        ("an authority with userinfo", |p| {
            p.authority = Some(b"u@example.com")
        }),
        ("a :protocol that is not a token", |p| {
            p.protocol = Some(b"connect udp")
        }),
        ("an empty :protocol", |p| p.protocol = Some(b"")),
        ("a :protocol on a GET", |p| p.method = b"GET"),
    ];
    for &(case, edit) in refused {
        let request = CONNECT_UDP.with(edit);
        assert!(!request.accepted(EXTENDED_AND_LENIENT), "{case}");
    }
    let authority_alone = Pseudo {
        protocol: CONNECT_UDP.protocol,
        ..CONNECT
    };
    assert!(
        !authority_alone.accepted(EXTENDED_AND_LENIENT),
        "an authority alone"
    );
    let mut duplicate = CONNECT_UDP.block();
    duplicate.literal(b":protocol", b"websocket");
    assert!(
        !compare_with(&duplicate.0, u64::MAX, EXTENDED),
        "a duplicate :protocol"
    );
}

#[test]
fn connect_forms_agree_with_the_reference_builder() {
    let mut accepted = [0usize; 4];
    let forms = [STRICT, EXTENDED, LENIENT, EXTENDED_AND_LENIENT];
    for (count, connect) in accepted.iter_mut().zip(forms) {
        for method in [&b"CONNECT"[..], b"GET", b"OPTIONS"] {
            for scheme in [None, Some(&b"https"[..]), Some(b"http"), Some(b"ftp")] {
                for authority in [
                    None,
                    Some(&b"example.com:443"[..]),
                    Some(b"example.com"),
                    Some(b""),
                    Some(b"u@example.com:443"),
                ] {
                    for path in [None, Some(&b""[..]), Some(b"/"), Some(b"*"), Some(b"/a?b")] {
                        for protocol in [None, Some(&b"connect-udp"[..]), Some(b"a b")] {
                            let request = Pseudo {
                                method,
                                scheme,
                                authority,
                                path,
                                protocol,
                            };
                            *count += usize::from(request.accepted(connect));
                        }
                    }
                }
            }
        }
    }
    let [strict, extended, lenient, both] = accepted;
    assert!(
        strict < extended && strict < lenient,
        "{strict} strict, {extended} extended, {lenient} lenient"
    );
    // Extended CONNECT adds only heads with `:protocol`, and the lenient form only heads
    // without one.
    assert_eq!(both + strict, extended + lenient);
}

/// Appends a random line in a random representation.
fn random_line(block: &mut Block, next: &mut impl FnMut() -> u64) {
    let value = VALUES[(next() as usize) % VALUES.len()];
    match next() % 3 {
        0 => block.indexed((next() % 99) as u8),
        1 => block.name_ref((next() % 99) as u8, value),
        _ => block.literal(NAMES[(next() as usize) % NAMES.len()], value),
    }
}

/// Appends a pseudo-header line for `name` and `value` in a random representation that encodes
/// them: the static entry when one matches, a reference to the static name, or literals.
fn random_pseudo(block: &mut Block, name: &[u8], value: &[u8], next: &mut impl FnMut() -> u64) {
    let entries = roxygen_qpack::STATIC_TABLE;
    let full = entries.iter().position(|&(n, v)| n == name && v == value);
    let named = entries.iter().position(|&(n, _)| n == name);
    match (next() % 3, full, named) {
        (0, Some(index), _) => block.indexed(index as u8),
        (0 | 1, _, Some(index)) => block.name_ref(index as u8, value),
        _ => block.literal(name, value),
    }
}

#[test]
fn the_request_builder_accepts_and_rejects_what_it_did_before() {
    let mut state = 0x9114_0412_5eed_u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let sizes = [u64::MAX, 4096, 160, 100];
    let mut accepted = 0;
    // Each static entry, and each static name with each value, after a valid request's
    // pseudo-header fields and before them.
    for index in 0..99u8 {
        let mut lines: Vec<Block> = vec![Block::new(), Block::new()];
        lines[0].indexed(index);
        lines[1].name_ref(index, b"v");
        for value in VALUES {
            let mut line = Block::new();
            line.name_ref(index, value);
            lines.push(line);
        }
        for line in lines {
            for before in [false, true] {
                let mut block = Block::new();
                if before {
                    block.0.extend_from_slice(&line.0[2..]);
                }
                block.indexed(17);
                block.indexed(23);
                block.name_ref(0, b"example.com");
                block.name_ref(1, b"/index.html");
                if !before {
                    block.0.extend_from_slice(&line.0[2..]);
                }
                accepted += usize::from(compare(&block.0, u64::MAX));
            }
        }
    }
    // Each static `:method` and `:scheme` entry in place of the request's own line, and CONNECT
    // with only an authority. Only CONNECT with a scheme and a path is refused.
    for index in 15..=23u8 {
        let (method, scheme) = if index <= 21 {
            (index, 23)
        } else {
            (17, index)
        };
        let mut block = Block::new();
        block.indexed(method);
        block.indexed(scheme);
        block.name_ref(0, b"example.com");
        block.name_ref(1, b"/index.html");
        assert_eq!(compare(&block.0, u64::MAX), index != 15, "{index}");
    }
    let mut connect = Block::new();
    connect.indexed(15);
    connect.name_ref(0, b"example.com:443");
    assert!(compare(&connect.0, u64::MAX));
    // OPTIONS in the asterisk form keeps the URL parser's reading of `*`: an empty path, which
    // reads as "/".
    let mut options = Block::new();
    options.indexed(19);
    options.indexed(23);
    options.name_ref(0, b"example.com");
    options.name_ref(1, b"*");
    assert!(compare(&options.0, u64::MAX), "OPTIONS * is accepted");
    let Ok(mut head) = decode_request(
        &mut Decoder::new(),
        0,
        &options.0,
        u64::MAX,
        Instant::now(),
        ConnectForms::default(),
    ) else {
        panic!("OPTIONS * is accepted");
    };
    assert_eq!(head.message.url().unwrap(), b"*");
    assert_eq!(head.message.path().unwrap(), b"/");
    assert_eq!(head.message.query_string().unwrap(), b"");
    // Each authority in `:authority` alone, beside a `host` header with the same value or
    // another, in `host` alone or twice, and in CONNECT form. GET goes under http and https,
    // whose URIs need a named authority, and under ftp, whose URIs do not. `:authority` comes
    // under its static name and as a literal.
    let mut authority_outcomes = [0usize; 2];
    for &authority in AUTHORITIES {
        let other: &[u8] = b"example.com";
        let forms: [(bool, &[&[u8]]); 5] = [
            (true, &[]),
            (true, &[authority]),
            (true, &[other]),
            (false, &[authority]),
            (false, &[authority, authority]),
        ];
        let mut blocks = Vec::new();
        for scheme in [Some(23u8), Some(22), None] {
            for (with_authority, hosts) in forms {
                for literal in [false, true] {
                    if literal && !with_authority {
                        continue;
                    }
                    let mut block = Block::new();
                    block.indexed(17);
                    match scheme {
                        Some(index) => block.indexed(index),
                        None => block.name_ref(22, b"ftp"),
                    }
                    if with_authority && literal {
                        block.literal(b":authority", authority);
                    } else if with_authority {
                        block.name_ref(0, authority);
                    }
                    block.name_ref(1, b"/");
                    for host in hosts {
                        block.literal(b"host", host);
                    }
                    blocks.push(block);
                }
            }
        }
        for (with_authority, hosts) in [forms[0], forms[1], forms[3]] {
            for literal in [false, true] {
                if literal && !with_authority {
                    continue;
                }
                let mut block = Block::new();
                block.indexed(15);
                if with_authority && literal {
                    block.literal(b":authority", authority);
                } else if with_authority {
                    block.name_ref(0, authority);
                }
                for host in hosts {
                    block.literal(b"host", host);
                }
                blocks.push(block);
            }
        }
        for block in blocks {
            authority_outcomes[usize::from(compare(&block.0, u64::MAX))] += 1;
        }
    }
    let [refused, accepted_authorities] = authority_outcomes;
    assert!(
        refused > 100 && accepted_authorities > 100,
        "{refused} refused, {accepted_authorities} accepted"
    );
    // Random requests: mostly the four pseudo-header fields of a request, in random
    // representations and sometimes another order, then random lines.
    for round in 0..30_000 {
        let mut block = Block::new();
        if round % 4 != 0 {
            let method = [
                b"GET".as_slice(),
                b"POST",
                b"CONNECT",
                b"OPTIONS",
                b"HEAD",
                b"DELETE",
                b"PUT",
                b"PATCH",
            ][(next() % 8) as usize];
            let scheme = [b"https".as_slice(), b"http", b"ftp"][(next() % 3) as usize];
            let authority = [
                b"example.com".as_slice(),
                b"example.com:443",
                b"",
                b"u@x",
                b"Example.COM:8443",
                b" example.com",
            ][(next() % 6) as usize];
            let paths: [&[u8]; 15] = [
                b"/",
                b"/index.html",
                b"*",
                b"",
                b"/?q=1",
                b"/a?b#c",
                b"/a?",
                b"/?",
                b"/a?b?c",
                b"/a/b?c=d&e=f",
                b"/%7e?x",
                b"/\x80\x9f\xc0\xff?\xa0=\xfe",
                b"/a/b?c=d&e=f&g=h&i=jkl",
                b"/a/b?c=d&e=f&g=h&i=jklm",
                &LONG_PATH,
            ];
            let path = paths[(next() as usize) % paths.len()];
            let mut pseudo = vec![
                (b":method".as_slice(), method),
                (b":scheme", scheme),
                (b":authority", authority),
                (b":path", path),
            ];
            if next() % 4 == 0 {
                let (a, b) = ((next() % 4) as usize, (next() % 4) as usize);
                pseudo.swap(a, b);
            }
            if method == b"CONNECT" && next() % 2 == 0 {
                pseudo.retain(|(name, _)| *name == b":method" || *name == b":authority");
            }
            for (name, value) in pseudo {
                random_pseudo(&mut block, name, value, &mut next);
            }
        }
        for _ in 0..next() % 5 {
            random_line(&mut block, &mut next);
        }
        let max_size = sizes[(next() as usize) % sizes.len()];
        accepted += usize::from(compare(&block.0, max_size));
    }
    // Both acceptance and refusal are well represented.
    assert!(accepted > 3000, "{accepted} accepted");
}

#[test]
fn every_static_entry_decodes_to_the_code_of_its_name() {
    for index in 0..99u8 {
        let mut block = Block::new();
        block.indexed(index);
        block.name_ref(index, b"v");
        let mut lines = 0;
        Decoder::new()
            .decode_resolved_section(&block.0, |line, static_ref| {
                let (StaticRef::Entry(resolved) | StaticRef::Name(resolved)) = static_ref else {
                    panic!("{index}: {static_ref:?}");
                };
                assert_eq!(resolved, index);
                assert_eq!(
                    STATIC_CODES[usize::from(resolved)],
                    HttpCommonHeaders::hash(line.name),
                    "{index}: {:?}",
                    String::from_utf8_lossy(line.name)
                );
                lines += 1;
            })
            .unwrap();
        assert_eq!(lines, 2);
    }
}

#[test]
fn a_static_name_is_not_checked_again_nor_a_static_value() {
    for index in 0..99u8 {
        let (name, _) = roxygen_qpack::STATIC_TABLE[usize::from(index)];
        let mut entry = Block::new();
        entry.indexed(index);
        let mut static_name = Block::new();
        static_name.name_ref(index, b"v");
        let mut literal = Block::new();
        literal.literal(name, b"v");
        // Name checks and value checks for each representation of a line with this name. A
        // pseudo-header value is checked only by its own grammar, which is narrower than field
        // content.
        let values = usize::from(!name.starts_with(b":"));
        for (block, checks) in [
            (entry, (0, 0)),
            (static_name, (0, values)),
            (literal, (1, values)),
        ] {
            NAME_CHECKS.set(0);
            VALUE_CHECKS.set(0);
            let _ = decode_request(
                &mut Decoder::new(),
                0,
                &block.0,
                u64::MAX,
                Instant::now(),
                ConnectForms::default(),
            );
            assert_eq!(
                (NAME_CHECKS.get(), VALUE_CHECKS.get()),
                checks,
                "{index}: {block:02x?}",
                block = block.0
            );
        }
    }
}

#[test]
fn decode_request_stamps_the_reading_it_is_given() {
    // Ahead of the clock, so that a clock read cannot produce it.
    let reading = Instant::now() + Duration::from_secs(3600);
    let mut block = Block::new();
    block.indexed(17);
    block.indexed(23);
    block.name_ref(0, b"example.com");
    block.name_ref(1, b"/index.html");
    let Ok(head) = decode_request(
        &mut Decoder::new(),
        0,
        &block.0,
        u64::MAX,
        reading,
        ConnectForms::default(),
    ) else {
        panic!("a GET with its four pseudo-header fields is valid");
    };
    assert_eq!(head.message.start_time(), reading);
}

/// Returns a seeded xorshift generator.
fn xorshift(seed: u64) -> impl FnMut() -> u64 {
    let mut state = seed;
    move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    }
}

/// Returns a random byte: mostly visible ASCII, often SP, HTAB or a byte above 0x7f, and
/// sometimes any byte.
fn random_value_byte(next: &mut impl FnMut() -> u64) -> u8 {
    match next() % 16 {
        0 => next() as u8,
        1 => b' ',
        2 => b'\t',
        3 => 0x80 | next() as u8,
        _ => b'!' + (next() % 94) as u8,
    }
}

/// The pieces that random authorities and paths are built from.
const PIECES: &[&[u8]] = &[
    b"a",
    b"Z",
    b"0",
    b"9",
    b".",
    b"-",
    b"~",
    b"!",
    b"=",
    b":",
    b"@",
    b"[",
    b"]",
    b"%",
    b"v",
    b"f",
    b"/",
    b"?",
    b"#",
    b" ",
    b"\t",
    b"\x7f",
    b"_$&'()*+,;",
    b"%41",
    b"%4",
    b"%zz",
    b"::1",
    b"fe80::1",
    b"1.2.3.4",
    b"v1.x",
    b"[::1]",
    b"[v7.a:b]",
    b":8443",
    b"localhost",
    b"Example.COM",
    b"u:pw@",
    b"a=1&b=2",
    b"\x00",
    b"\x80",
    b"\xff",
    b"\"",
];

/// Returns a random value of at most `max` bytes, made of `PIECES` and random bytes.
fn random_pieces(next: &mut impl FnMut() -> u64, max: u64) -> Vec<u8> {
    let len = (next() % (max + 1)) as usize;
    let mut value = Vec::new();
    while value.len() < len {
        if next().is_multiple_of(4) {
            value.push(random_value_byte(next));
        } else {
            value.extend_from_slice(PIECES[(next() as usize) % PIECES.len()]);
        }
    }
    value.truncate(len);
    value
}

/// Returns whether field content may hold `byte` (RFC 9110): HTAB, SP, visible ASCII, or a byte
/// above 0x7f.
fn content_byte(byte: u8) -> bool {
    byte == b'\t' || (b' '..=b'~').contains(&byte) || byte >= 0x80
}

/// Returns whether `value` is a field value: content bytes, without SP or HTAB at either end.
fn field_value(value: &[u8]) -> bool {
    let edge = |byte: Option<&u8>| byte.is_none_or(|&byte| byte != b' ' && byte != b'\t');
    value.iter().all(|&byte| content_byte(byte)) && edge(value.first()) && edge(value.last())
}

#[test]
fn the_value_table_matches_the_field_content_rule() {
    for byte in 0..=255u8 {
        assert_eq!(
            BYTE_CLASSES[usize::from(byte)] & FIELD_CONTENT != 0,
            content_byte(byte),
            "{byte:#04x}"
        );
    }
    // Each byte alone and at each position of a 3-byte value, then random values.
    let mut values = vec![Vec::new()];
    for byte in 0..=255u8 {
        values.push(vec![byte]);
        for at in 0..3 {
            let mut value = b"abc".to_vec();
            value[at] = byte;
            values.push(value);
        }
    }
    let mut next = xorshift(0x9110_5f1e_1d00_c0de);
    for _ in 0..20_000 {
        let len = (next() % 65) as usize;
        values.push((0..len).map(|_| random_value_byte(&mut next)).collect());
    }
    let mut outcomes = [0usize; 2];
    for value in &values {
        let expected = field_value(value);
        assert_eq!(reference::valid_value(value), expected, "{value:02x?}");
        assert_eq!(valid_value(value), expected, "{value:02x?}");
        outcomes[usize::from(expected)] += 1;
    }
    let [refused, accepted] = outcomes;
    assert!(
        refused > 5000 && accepted > 5000,
        "{refused} refused, {accepted} accepted"
    );
}

#[test]
fn the_path_reg_name_and_digit_classes_match_their_rules() {
    for byte in 0..=255u8 {
        let classes = BYTE_CLASSES[usize::from(byte)];
        let rules = [
            (
                "path",
                PATH_BYTE,
                byte > 0x20 && byte != 0x7f && byte != b'#',
            ),
            (
                "reg-name",
                REG_NAME,
                byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=".contains(&byte),
            ),
            ("digit", DIGIT, byte.is_ascii_digit()),
        ];
        for (name, class, expected) in rules {
            assert_eq!(
                classes & class != 0,
                expected,
                "{byte:#04x} as a {name} byte"
            );
        }
    }
}

#[test]
fn each_pseudo_header_grammar_implies_a_valid_field_value() {
    let grammars: [(&str, fn(&[u8]) -> bool); 5] = [
        (":method", |value| {
            MethodToken::from_exact_token(value).is_some()
        }),
        (":scheme", valid_scheme),
        (":authority", |value| check_authority(value).is_some()),
        (":path", |value| check_path(value).is_some()),
        (":protocol", valid_token),
    ];
    // Every value of up to 2 bytes, then random values.
    let mut values = vec![Vec::new()];
    values.extend((0..=255u8).map(|byte| vec![byte]));
    values.extend((0..=u16::MAX).map(|pair| pair.to_be_bytes().to_vec()));
    let mut next = xorshift(0x9114_9110_3986_0001);
    values.extend((0..20_000).map(|_| random_pieces(&mut next, 24)));
    for (name, accepts) in grammars {
        let mut accepted = 0;
        for value in values.iter().filter(|value| accepts(value)) {
            assert!(
                reference::valid_value(value),
                "{name} accepts {value:02x?}, which is not a valid field value"
            );
            accepted += 1;
        }
        assert!(accepted > 1000, "{name} accepts {accepted} values");
    }
}

#[test]
fn the_path_check_matches_the_path_rule_and_finds_the_first_question_mark() {
    let mut values = vec![Vec::new()];
    values.extend((0..=255u8).map(|byte| vec![b'/', byte]));
    values.extend((0..=u16::MAX).map(|pair| pair.to_be_bytes().to_vec()));
    let mut next = xorshift(0x9114_0412_0000_002f);
    values.extend((0..20_000).map(|_| random_pieces(&mut next, 40)));
    let mut outcomes = [0usize; 2];
    for value in &values {
        let valid = value
            .iter()
            .all(|&byte| byte > 0x20 && byte != 0x7f && byte != b'#');
        let path_len = value
            .iter()
            .position(|&byte| byte == b'?')
            .unwrap_or(value.len());
        assert_eq!(check_path(value), valid.then_some(path_len), "{value:02x?}");
        outcomes[usize::from(valid)] += 1;
    }
    let [refused, accepted] = outcomes;
    assert!(
        refused > 5000 && accepted > 5000,
        "{refused} refused, {accepted} accepted"
    );
}

/// The alphabet of the exhaustive authority comparison: letters of both cases, digits and marks
/// of a registered name, `:`, `@`, brackets, `%`, the letter of an IPvFuture and a hex letter,
/// a byte outside the authority grammar, and SP, HTAB and DEL.
const AUTHORITY_ALPHABET: &[u8; 20] = b"aZ09.-~!=:@[]%vf/ \t\x7f";

#[test]
fn the_one_pass_authority_check_matches_parse_authority() {
    // Every string of up to 4 bytes from the alphabet, then named and random authorities.
    let mut values = Vec::new();
    for len in 0..=4 {
        for mut index in 0..AUTHORITY_ALPHABET.len().pow(len) {
            let value: Vec<u8> = (0..len)
                .map(|_| {
                    let byte = AUTHORITY_ALPHABET[index % AUTHORITY_ALPHABET.len()];
                    index /= AUTHORITY_ALPHABET.len();
                    byte
                })
                .collect();
            values.push(value);
        }
    }
    assert_eq!(values.len(), 168_421);
    values.extend(AUTHORITIES.iter().map(|value| value.to_vec()));
    values.push(b"u:pw@h".to_vec());
    let mut next = xorshift(0x3986_0003_2000_0040);
    values.extend((0..50_000).map(|_| random_pieces(&mut next, 40)));
    let mut mismatches = Vec::new();
    let mut accepted = 0;
    for value in &values {
        let actual = check_authority(value).map(|parts| (parts.userinfo, parts.host, parts.port));
        let expected =
            reference::parse_authority(value).map(|parts| (parts.userinfo, parts.host, parts.port));
        accepted += usize::from(expected.is_some());
        if actual != expected {
            mismatches.push((
                String::from_utf8_lossy(value).into_owned(),
                actual,
                expected,
            ));
        }
    }
    assert!(
        mismatches.is_empty(),
        "{} of {} authorities differ in (userinfo, host, port), first: {:?}",
        mismatches.len(),
        values.len(),
        &mismatches[..mismatches.len().min(8)]
    );
    assert!(accepted > 10_000, "{accepted} accepted");
}

/// h2load's request head, in nghttp3's field line order.
const H2LOAD_HEAD: [(&[u8], &[u8]); 5] = [
    (b":path", b"/baseline2?a=1&b=1"),
    (b":scheme", b"https"),
    (b":authority", b"localhost:8443"),
    (b":method", b"GET"),
    (b"user-agent", b"h2load nghttp2/1.69.0"),
];

/// Decodes the request head `block` and returns the value checks, authority checks and `host`
/// read-backs that it took. Panics unless the head is accepted.
fn head_checks(decoder: &mut Decoder, block: &[u8]) -> (usize, usize, usize) {
    VALUE_CHECKS.set(0);
    AUTHORITY_CHECKS.set(0);
    HOST_READ_BACKS.set(0);
    let head = decode_request(
        decoder,
        0,
        block,
        u64::MAX,
        Instant::now(),
        ConnectForms::default(),
    );
    assert!(head.is_ok(), "{block:02x?}");
    (
        VALUE_CHECKS.get(),
        AUTHORITY_CHECKS.get(),
        HOST_READ_BACKS.get(),
    )
}

#[test]
fn a_request_head_checks_its_authority_once_and_never_reads_the_host_back() {
    // In each connection's first window, `:scheme` and `:method` are static entries, and the
    // other lines are literals under static names.
    let mut first_window = Block::new();
    first_window.name_ref(1, H2LOAD_HEAD[0].1);
    first_window.indexed(23);
    first_window.name_ref(0, H2LOAD_HEAD[2].1);
    first_window.indexed(17);
    first_window.name_ref(95, H2LOAD_HEAD[4].1);
    // Later heads refer to dynamic entries for `:authority` and `user-agent`: Required Insert
    // Count 2 and Base 2, `:authority` at relative index 1 and `user-agent` at 0.
    let mut dynamic = Decoder::with_max_capacity(4096);
    let mut instructions = Vec::new();
    let insert = |index, value| EncoderInstruction::InsertWithNameReference {
        static_table: true,
        name_index: index,
        value: StringLiteral {
            huffman: false,
            data: value,
        },
    };
    for instruction in [
        EncoderInstruction::SetDynamicTableCapacity(4096),
        insert(0, H2LOAD_HEAD[2].1),
        insert(95, H2LOAD_HEAD[4].1),
    ] {
        instruction.encode(&mut instructions);
    }
    let fed = dynamic.feed_encoder_stream(&instructions);
    assert_eq!(fed.ok(), Some(instructions.len()));
    let mut indexed = vec![0x03, 0x00, 0x51, H2LOAD_HEAD[0].1.len() as u8];
    indexed.extend_from_slice(H2LOAD_HEAD[0].1);
    indexed.extend_from_slice(&[0xd7, 0x81, 0xd1, 0x80]);
    let mut literal = Block::new();
    for (name, value) in H2LOAD_HEAD {
        literal.literal(name, value);
    }
    // `:authority` with a `host` header that repeats it, and `host` alone.
    let mut both = Block::new();
    both.indexed(17);
    both.indexed(23);
    both.name_ref(0, b"example.com");
    both.name_ref(1, b"/");
    both.literal(b"host", b"example.com");
    let mut host = Block::new();
    host.indexed(17);
    host.indexed(23);
    host.name_ref(1, b"/");
    host.literal(b"host", b"example.com");

    let checks = [
        (
            "first window",
            head_checks(&mut Decoder::new(), &first_window.0),
        ),
        ("dynamic entries", head_checks(&mut dynamic, &indexed)),
        (
            "literal names",
            head_checks(&mut Decoder::new(), &literal.0),
        ),
        (
            "authority and host",
            head_checks(&mut Decoder::new(), &both.0),
        ),
        ("host alone", head_checks(&mut Decoder::new(), &host.0)),
    ];
    // Only `user-agent` or `host` is checked as a field value, and the authority once, when it
    // arrives.
    let expected = checks.map(|(head, _)| (head, (1, 1, 0)));
    assert_eq!(
        checks, expected,
        "(value checks, authority checks, host read-backs) per head"
    );
}

#[test]
fn every_reference_to_a_dynamic_entry_decodes_as_on_a_fresh_decoder() {
    #[derive(Debug)]
    enum Kind {
        Request,
        Response,
        Trailers,
    }

    let start = Instant::now();
    let (mut accepted, mut refused) = (0, 0);
    // An entry with `value` for each name the request builder is tested with, and for each static
    // name.
    let inserts = |value: &'static [u8]| {
        let literal_names =
            NAMES
                .iter()
                .map(move |name| EncoderInstruction::InsertWithLiteralName {
                    name: raw(name),
                    value: raw(value),
                });
        let static_names = (0..99).map(move |index| EncoderInstruction::InsertWithNameReference {
            static_table: true,
            name_index: index,
            value: raw(value),
        });
        literal_names.chain(static_names)
    };
    let section = |kind, lines: &dyn Fn(&mut Block)| {
        let mut block = Block::after_one_insert();
        lines(&mut block);
        (kind, block.0)
    };
    let get = |block: &mut Block| {
        block.indexed(17);
        block.indexed(23);
        block.name_ref(0, b"example.com");
        block.name_ref(1, b"/");
    };
    let refused_line = |block: &mut Block| block.literal(b"X-Bad", b"v");
    // Request heads with the entry after the pseudo-header fields of a valid GET, before them, in
    // place of its `:authority`, and after a line that the builder refuses; response heads with
    // the entry after `:status`, before it, and after a refused line; and trailer sections with
    // the entry alone and after a refused line.
    let sections = [
        section(Kind::Request, &|block| {
            get(block);
            block.dynamic();
        }),
        section(Kind::Request, &|block| {
            block.dynamic();
            get(block);
        }),
        section(Kind::Request, &|block| {
            block.indexed(17);
            block.indexed(23);
            block.dynamic();
            block.name_ref(1, b"/");
        }),
        section(Kind::Request, &|block| {
            refused_line(block);
            block.dynamic();
        }),
        section(Kind::Response, &|block| {
            block.indexed(25);
            block.dynamic();
        }),
        section(Kind::Response, &|block| {
            block.dynamic();
            block.indexed(25);
        }),
        section(Kind::Response, &|block| {
            refused_line(block);
            block.dynamic();
        }),
        section(Kind::Trailers, &|block| block.dynamic()),
        section(Kind::Trailers, &|block| {
            refused_line(block);
            block.dynamic();
        }),
    ];
    // Whether a section is accepted, and its outcome in a comparable form.
    let decode = |decoder: &mut Decoder, (kind, block): &(Kind, Vec<u8>)| match kind {
        Kind::Request => {
            let result = outcome(decode_request(
                decoder,
                0,
                block,
                u64::MAX,
                start,
                ConnectForms::default(),
            ));
            (
                matches!(result, Outcome::Accepted { .. }),
                format!("{result:?}"),
            )
        }
        Kind::Response => {
            let result = decode_response(decoder, 0, block, u64::MAX, start, false);
            (result.is_ok(), format!("{result:?}"))
        }
        Kind::Trailers => {
            let result = decode_trailers(decoder, 0, block, u64::MAX);
            (result.is_ok(), format!("{result:?}"))
        }
    };
    for value in VALUES {
        for insert in inserts(value) {
            let entry = format!("{insert:?}");
            let fresh: Vec<_> = sections
                .iter()
                .map(|section| decode(&mut one_entry_decoder(insert), section))
                .collect();
            // On a decoder that decoded any one section, each section in turn decodes as on a
            // fresh decoder.
            for first in &sections {
                let mut decoder = one_entry_decoder(insert);
                decode(&mut decoder, first);
                for (section, expected) in sections.iter().zip(&fresh) {
                    assert_eq!(
                        &decode(&mut decoder, section),
                        expected,
                        "{entry}: {section:?} after {first:?} and the sections listed before it"
                    );
                }
            }
            for (ok, _) in &fresh {
                if *ok {
                    accepted += 1;
                } else {
                    refused += 1;
                }
            }
        }
    }
    // Both acceptance and refusal are well represented.
    assert!(
        accepted > 4000 && refused > 4000,
        "{accepted} accepted, {refused} refused"
    );
}

#[test]
fn a_dynamic_entry_is_checked_on_its_first_reference_only() {
    // A GET whose only line outside the static table and the pseudo-header fields is the entry.
    let mut block = Block::after_one_insert();
    block.indexed(17);
    block.indexed(23);
    block.name_ref(0, b"example.com");
    block.name_ref(1, b"/");
    block.dynamic();
    // Whether two heads on one connection are accepted, and the name and value checks of each.
    let checks = |insert| {
        let mut decoder = one_entry_decoder(insert);
        [(); 2].map(|()| {
            NAME_CHECKS.set(0);
            VALUE_CHECKS.set(0);
            let head = decode_request(
                &mut decoder,
                0,
                &block.0,
                u64::MAX,
                Instant::now(),
                ConnectForms::default(),
            );
            (head.is_ok(), NAME_CHECKS.get(), VALUE_CHECKS.get())
        })
    };
    let literal = |name, value| EncoderInstruction::InsertWithLiteralName {
        name: raw(name),
        value: raw(value),
    };
    assert_eq!(
        checks(literal(b"x-custom", b"value")),
        [(true, 1, 1), (true, 0, 0)],
        "a literal name"
    );
    let user_agent = EncoderInstruction::InsertWithNameReference {
        static_table: true,
        name_index: 95,
        value: raw(b"h2load nghttp2/1.69.0"),
    };
    assert_eq!(
        checks(user_agent),
        [(true, 0, 1), (true, 0, 0)],
        "a static name"
    );
    // A malformed entry is checked, and refused, on every reference.
    assert_eq!(
        checks(literal(b"x-custom", b"trail ")),
        [(false, 1, 1), (false, 1, 1)],
        "a value that ends with a space"
    );
    assert_eq!(
        checks(literal(b"X-Custom", b"value")),
        [(false, 1, 0), (false, 1, 0)],
        "an uppercase name"
    );
}

#[test]
fn a_dynamic_trailer_entry_is_checked_on_its_first_reference_only() {
    let mut block = Block::after_one_insert();
    block.dynamic();
    let mut decoder = one_entry_decoder(EncoderInstruction::InsertWithLiteralName {
        name: raw(b"x-checksum"),
        value: raw(b"abc"),
    });
    let checks = [(); 2].map(|()| {
        VALUE_CHECKS.set(0);
        let trailers = decode_trailers(&mut decoder, 0, &block.0, u64::MAX);
        (trailers.is_ok(), VALUE_CHECKS.get())
    });
    assert_eq!(
        checks,
        [(true, 1), (true, 0)],
        "(accepted, value checks) per section"
    );
}

#[test]
fn a_dynamic_response_entry_is_checked_on_its_first_reference_only() {
    let mut block = Block::after_one_insert();
    block.indexed(25);
    block.dynamic();
    let mut decoder = one_entry_decoder(EncoderInstruction::InsertWithNameReference {
        static_table: true,
        name_index: 92,
        value: raw(b"roxygen"),
    });
    let checks = [(); 2].map(|()| {
        VALUE_CHECKS.set(0);
        let head = decode_response(&mut decoder, 0, &block.0, u64::MAX, Instant::now(), false);
        (head.is_ok(), VALUE_CHECKS.get())
    });
    assert_eq!(
        checks,
        [(true, 1), (true, 0)],
        "(accepted, value checks) per head"
    );
}

#[test]
fn a_checked_dynamic_entry_still_counts_toward_the_size_limit() {
    let entry = EncoderInstruction::InsertWithLiteralName {
        name: raw(b"x-custom"),
        value: raw(b"value"),
    };
    // A request head, a response head and a trailer section that each end with the entry, and
    // their sizes, with 32 bytes of overhead per line.
    let entry_size = 8 + 5 + 32;
    let mut request = Block::after_one_insert();
    request.indexed(17);
    request.indexed(23);
    request.name_ref(0, b"example.com");
    request.name_ref(1, b"/");
    request.dynamic();
    let request_size = (7 + 3 + 32) + (7 + 5 + 32) + (10 + 11 + 32) + (5 + 1 + 32) + entry_size;
    let mut response = Block::after_one_insert();
    response.indexed(25);
    response.dynamic();
    let response_size = (7 + 3 + 32) + entry_size;
    let mut trailers = Block::after_one_insert();
    trailers.dynamic();
    // On one decoder, the section under a limit of its size, which checks the entry, then of one
    // byte less, then of its size again: the error and the value checks of each.
    let under_limits = |size: u64, decode: &dyn Fn(&mut Decoder, u64) -> Option<FieldError>| {
        let mut decoder = one_entry_decoder(entry);
        [size, size - 1, size].map(|max_size| {
            VALUE_CHECKS.set(0);
            (decode(&mut decoder, max_size), VALUE_CHECKS.get())
        })
    };
    let expected = [(None, 1), (Some(FieldError::Malformed), 0), (None, 0)];
    assert_eq!(
        under_limits(request_size, &|decoder, max_size| {
            decode_request(
                decoder,
                0,
                &request.0,
                max_size,
                Instant::now(),
                ConnectForms::default(),
            )
            .err()
        }),
        expected,
        "a request head"
    );
    assert_eq!(
        under_limits(response_size, &|decoder, max_size| {
            decode_response(decoder, 0, &response.0, max_size, Instant::now(), false).err()
        }),
        expected,
        "a response head"
    );
    assert_eq!(
        under_limits(entry_size, &|decoder, max_size| {
            decode_trailers(decoder, 0, &trailers.0, max_size).err()
        }),
        expected,
        "a trailer section"
    );
}

#[test]
fn a_dynamic_entry_past_the_size_limit_is_checked_on_its_next_reference() {
    // A malformed entry: its value holds CR LF.
    let entry = EncoderInstruction::InsertWithLiteralName {
        name: raw(b"x-custom"),
        value: raw(b"a\r\nb"),
    };
    // A request head, a response head and a trailer section that each end with the entry, and
    // their sizes, with 32 bytes of overhead per line.
    let entry_size = 8 + 4 + 32;
    let mut request = Block::after_one_insert();
    request.indexed(17);
    request.indexed(23);
    request.name_ref(0, b"example.com");
    request.name_ref(1, b"/");
    request.dynamic();
    let request_size = (7 + 3 + 32) + (7 + 5 + 32) + (10 + 11 + 32) + (5 + 1 + 32) + entry_size;
    let mut response = Block::after_one_insert();
    response.indexed(25);
    response.dynamic();
    let response_size = (7 + 3 + 32) + entry_size;
    let mut trailers = Block::after_one_insert();
    trailers.dynamic();
    // On a fresh decoder, the section under a limit of one byte below its size, where the entry
    // crosses the limit before its checks run, then of its size: the error and the value checks
    // of each.
    let past_then_within = |size: u64, decode: &dyn Fn(&mut Decoder, u64) -> Option<FieldError>| {
        let mut decoder = one_entry_decoder(entry);
        [size - 1, size].map(|max_size| {
            VALUE_CHECKS.set(0);
            (decode(&mut decoder, max_size), VALUE_CHECKS.get())
        })
    };
    let expected = [
        (Some(FieldError::Malformed), 0),
        (Some(FieldError::Malformed), 1),
    ];
    assert_eq!(
        past_then_within(request_size, &|decoder, max_size| {
            decode_request(
                decoder,
                0,
                &request.0,
                max_size,
                Instant::now(),
                ConnectForms::default(),
            )
            .err()
        }),
        expected,
        "a request head"
    );
    assert_eq!(
        past_then_within(response_size, &|decoder, max_size| {
            decode_response(decoder, 0, &response.0, max_size, Instant::now(), false).err()
        }),
        expected,
        "a response head"
    );
    assert_eq!(
        past_then_within(entry_size, &|decoder, max_size| {
            decode_trailers(decoder, 0, &trailers.0, max_size).err()
        }),
        expected,
        "a trailer section"
    );
}

/// Checks an allocation count against its pinned value, where the count is observable.
#[cfg(target_os = "linux")]
fn assert_allocations(allocations: Option<usize>, expected: usize, what: &str) {
    match allocations {
        Some(allocations) => {
            eprintln!("{what}: {allocations} allocations");
            assert_eq!(allocations, expected, "{what}");
        }
        None => eprintln!("{what}: the allocation count needs a statically linked std"),
    }
}

/// A checked target is copied once into the message, which allocates nothing when the target fits
/// inline. Where debug assertions are on and the count is observable, this also pins that the
/// check of the precondition allocates nothing.
#[cfg(target_os = "linux")]
#[test]
fn a_checked_target_is_stored_with_one_allocation() {
    let mut long = vec![b'a'; 200];
    long[0] = b'/';
    long[120] = b'?';
    let targets: [(&[u8], usize); 3] = [
        (b"/a/b?c=d&e=f&g=h&i=jklm", 1),
        (&long, 1),
        (b"/a/b?c=d&e=f&g=h&i=jkl", 0),
    ];
    for (target, expected) in targets {
        let query = target.iter().position(|&byte| byte == b'?');
        // A message that does not have a kind yet, as when `:path` is the first field line, and a
        // request.
        let mut request = HttpMessage::with_start_time(Instant::now());
        request.set_method(HttpMethod::Get).unwrap();
        let messages = [
            (
                "a message without a kind",
                HttpMessage::with_start_time(Instant::now()),
            ),
            ("a request", request),
        ];
        for (kind, mut message) in messages {
            let allocations = crate::allocations::count_allocations(|| {
                message.set_origin_form_target(target, query).unwrap();
            });
            assert_eq!(message.request_url(), Some(target));
            assert_allocations(
                allocations,
                expected,
                &format!("a {}-byte target on {kind}", target.len()),
            );
        }
    }
}

/// `decode_request` of a request head copies its target once: the request message, its header
/// entries and the stored target allocate, and a target of 22 bytes or fewer, such as h2load's, is
/// stored inline.
#[cfg(target_os = "linux")]
#[test]
fn a_request_target_is_copied_once() {
    let head = |path: &[u8]| {
        let mut block = Block::new();
        block.name_ref(1, path);
        block.indexed(23);
        block.name_ref(0, H2LOAD_HEAD[2].1);
        block.indexed(17);
        block.name_ref(95, H2LOAD_HEAD[4].1);
        block.0
    };
    let mut decoder = Decoder::new();
    let h2load = head(H2LOAD_HEAD[0].1);
    // State built lazily on the thread, such as the shared header-name table, is built by a
    // first decode outside the count.
    assert!(
        decode_request(
            &mut decoder,
            0,
            &h2load,
            u64::MAX,
            Instant::now(),
            ConnectForms::default()
        )
        .is_ok()
    );
    let long_path: &[u8] = b"/baseline2?a=1&b=1&c=12";
    let long = head(long_path);
    let counts: Option<Vec<usize>> = [(H2LOAD_HEAD[0].1, &h2load), (long_path, &long)]
        .into_iter()
        .map(|(path, block)| {
            let start = Instant::now();
            let mut decoded = None;
            let allocations = crate::allocations::count_allocations(|| {
                decoded = Some(decode_request(
                    &mut decoder,
                    0,
                    block,
                    u64::MAX,
                    start,
                    ConnectForms::default(),
                ));
            });
            let Some(Ok(mut head)) = decoded else {
                panic!(
                    "h2load's head is accepted with a {}-byte target",
                    path.len()
                );
            };
            assert_eq!(head.message.url().unwrap(), path);
            allocations
        })
        .collect();
    match counts {
        Some(counts) => {
            eprintln!("allocations of the 18-byte and the 23-byte target's heads: {counts:?}");
            assert_eq!(counts, [2, 3]);
        }
        None => eprintln!("the allocation count needs a statically linked std"),
    }
}

/// `decode_request` keeps the value that combining cookie crumbs allocates as the `cookie` header,
/// without copying it again: the request message, its header entries and the combined cookie
/// allocate. The headers are those of the reference builder, which combines the crumbs and sets
/// the result.
#[cfg(target_os = "linux")]
#[test]
fn combined_cookie_crumbs_are_stored_without_a_copy() {
    // Each crumb fits inline and the combined cookie does not. Every other value fits inline too,
    // so the count follows only the combined cookie, however longer values are stored.
    let crumbs: [&[u8]; 2] = [b"session=0123456789abcdef", b"theme=dark"];
    let mut block = Block::new();
    block.name_ref(1, H2LOAD_HEAD[0].1);
    block.indexed(23);
    block.name_ref(0, H2LOAD_HEAD[2].1);
    block.indexed(17);
    block.name_ref(95, H2LOAD_HEAD[4].1);
    for crumb in crumbs {
        block.name_ref(5, crumb);
    }
    let block = block.0;
    let mut decoder = Decoder::new();
    // State built lazily on the thread, such as the shared header-name table, is built by a
    // first decode outside the count.
    assert!(
        decode_request(
            &mut decoder,
            0,
            &block,
            u64::MAX,
            Instant::now(),
            ConnectForms::default()
        )
        .is_ok()
    );
    let start = Instant::now();
    let mut decoded = None;
    let allocations = crate::allocations::count_allocations(|| {
        decoded = Some(decode_request(
            &mut decoder,
            0,
            &block,
            u64::MAX,
            start,
            ConnectForms::default(),
        ));
    });
    let Some(Ok(head)) = decoded else {
        panic!("a head with two cookie crumbs is accepted");
    };
    assert_eq!(
        head.message
            .headers()
            .get_single_or_empty(HttpHeaderCode::Cookie),
        b"session=0123456789abcdef; theme=dark"
    );
    assert_eq!(
        outcome(Ok(head)),
        outcome(reference::decode_request(
            &mut Decoder::new(),
            &block,
            u64::MAX,
            ConnectForms::default()
        ))
    );
    assert_allocations(allocations, 3, "a head with a combined cookie");
}

/// An empty last cookie crumb leaves the separator at the end of the combined cookie, and its
/// space is trimmed as from any other value, whether the cookie fits inline or not.
#[test]
fn a_combined_cookie_that_ends_with_an_empty_crumb_is_trimmed() {
    let cases: [(&[&[u8]], &[u8]); 2] = [
        (&[b"a=1", b""], b"a=1;"),
        (
            &[b"session=0123456789abcdef", b"theme=dark", b""],
            b"session=0123456789abcdef; theme=dark;",
        ),
    ];
    for (crumbs, cookie) in cases {
        let mut block = Block::new();
        block.name_ref(1, H2LOAD_HEAD[0].1);
        block.indexed(23);
        block.name_ref(0, H2LOAD_HEAD[2].1);
        block.indexed(17);
        for crumb in crumbs {
            block.name_ref(5, crumb);
        }
        let block = block.0;
        let decoded = decode_request(
            &mut Decoder::new(),
            0,
            &block,
            u64::MAX,
            Instant::now(),
            ConnectForms::default(),
        );
        let Ok(head) = decoded else {
            panic!("a head with an empty last cookie crumb is accepted");
        };
        assert_eq!(
            head.message
                .headers()
                .get_single_or_empty(HttpHeaderCode::Cookie),
            cookie
        );
        assert_eq!(
            outcome(Ok(head)),
            outcome(reference::decode_request(
                &mut Decoder::new(),
                &block,
                u64::MAX,
                ConnectForms::default()
            ))
        );
    }
}

/// The reference response and trailer encoding, which leaves every static table lookup to QPACK.
mod reference_encoding {
    use bytes::BytesMut;
    use roxygen_core::headers::HttpCommonHeaderTable;
    use roxygen_core::headers::HttpCommonHeaders;
    use roxygen_core::headers::HttpHeaderCode;
    use roxygen_core::headers::HttpHeaders;
    use roxygen_core::http::HttpHeaderSize;
    use roxygen_core::message::HttpMessage;
    use roxygen_qpack::Encoder;
    use roxygen_qpack::FieldLine;

    use super::super::carried;
    use super::super::has_uppercase;
    use super::super::line_size;

    /// Encodes the field section of a response head into `dst` and returns its size. `None` if the
    /// message is not a final or interim response whose status HTTP/3 can carry.
    pub(super) fn encode_response(
        encoder: &Encoder,
        message: &HttpMessage,
        names: &mut Vec<u8>,
        dst: &mut BytesMut,
    ) -> Option<HttpHeaderSize> {
        let status = message.response_status().filter(|status| {
            // HTTP/3 does not support 101 (Switching Protocols).
            (100..=999).contains(status) && *status != 101
        })?;
        let digits = [
            b'0' + (status / 100) as u8,
            b'0' + (status / 10 % 10) as u8,
            b'0' + (status % 10) as u8,
        ];
        Some(encode_fields(
            encoder,
            Some(&digits),
            message.headers(),
            names,
            dst,
        ))
    }

    /// Encodes a trailer section into `dst` and returns its size.
    pub(super) fn encode_trailers(
        encoder: &Encoder,
        trailers: &HttpHeaders,
        names: &mut Vec<u8>,
        dst: &mut BytesMut,
    ) -> HttpHeaderSize {
        encode_fields(encoder, None, trailers, names, dst)
    }

    /// Encodes `:status` when given, then each header that HTTP/3 carries, with lowercase names.
    /// Names outside the common table that hold uppercase letters are lowercased into `names`
    /// first, so the second pass can borrow them.
    fn encode_fields(
        encoder: &Encoder,
        status: Option<&[u8; 3]>,
        headers: &HttpHeaders,
        names: &mut Vec<u8>,
        dst: &mut BytesMut,
    ) -> HttpHeaderSize {
        names.clear();
        for (code, name, _) in headers.iter() {
            if carried(code, name) && code == HttpHeaderCode::Other && has_uppercase(name) {
                names.extend(name.iter().map(u8::to_ascii_lowercase));
            }
        }
        let names: &[u8] = names;
        let mut lowered = 0;
        let lines = headers.iter().filter_map(|(code, name, value)| {
            if !carried(code, name) {
                return None;
            }
            let name = if code != HttpHeaderCode::Other {
                HttpCommonHeaders::name(code, HttpCommonHeaderTable::Lowercase)
            } else if has_uppercase(name) {
                let start = lowered;
                lowered += name.len();
                &names[start..lowered]
            } else {
                name
            };
            Some(FieldLine::new(name, value))
        });
        let status = status.map(|digits| FieldLine::new(b":status", digits));
        let mut uncompressed = 0u64;
        let start = dst.len();
        encoder.encode_field_section(
            status.into_iter().chain(lines).inspect(|line| {
                uncompressed = uncompressed.saturating_add(line_size(line));
            }),
            dst,
        );
        let block = u32::try_from(dst.len() - start).unwrap_or(u32::MAX);
        HttpHeaderSize {
            compressed: block,
            uncompressed: u32::try_from(uncompressed).unwrap_or(u32::MAX),
            compressed_block: block,
        }
    }
}

/// Returns response header sets: every value of each static name with values, the other names a
/// response commonly carries, names that are not in either table, uppercase names, and fields
/// HTTP/3 does not carry.
fn response_header_sets() -> Vec<Vec<(String, Vec<u8>)>> {
    let field = |name: &str, value: &[u8]| (name.to_string(), value.to_vec());
    let mut sets = Vec::new();
    for &(name, value) in &roxygen_qpack::STATIC_TABLE {
        if !name.starts_with(b":") {
            let name = String::from_utf8(name.to_vec()).unwrap();
            sets.push(vec![field(&name, value), field(&name, b"other")]);
        }
    }
    sets.push(vec![
        field("content-type", b"text/plain"),
        field("content-length", b"13"),
    ]);
    sets.push(vec![
        field("Content-Type", b"application/javascript"),
        field("Content-Encoding", b"br"),
        field("Vary", b"Accept-Encoding"),
        field("Vary", b"accept-encoding"),
        field("Content-Length", b"7"),
    ]);
    sets.push(vec![
        field("server", b"roxygen"),
        field("date", b"Sat, 21 Nov 2026 10:00:00 GMT"),
        field("cache-control", b"max-age=604800"),
        field("etag", b"\"abc\""),
        field("last-modified", b"Fri, 20 Nov 2026 10:00:00 GMT"),
        field("set-cookie", b"id=42; Secure"),
        field("alt-svc", b"h3=\":443\""),
        field("strict-transport-security", b"max-age=31536000"),
    ]);
    sets.push(vec![
        field("x-trace", b""),
        field("X-Custom", b"Value"),
        field("expires", b"0"),
        field("content-language", b"en"),
        field("Link", b"</style.css>; rel=preload"),
        field("Early-Data", b"1"),
        field("x-forwarded-for", b"192.0.2.1"),
    ]);
    sets.push(vec![
        field("connection", b"close"),
        field("transfer-encoding", b"chunked"),
        field("host", b"example.com"),
        field("keep-alive", b"timeout=5"),
        field("te", b"trailers"),
        field("upgrade", b"h2c"),
        field("proxy-connection", b"close"),
        field("content-type", b"text/css"),
    ]);
    sets.push(Vec::new());
    sets
}

#[test]
fn response_and_trailer_sections_are_as_before() {
    let encoder = Encoder::new();
    let (mut names, mut expected_names) = (Vec::new(), Vec::new());
    let mut statuses: Vec<u16> = (0..=1000).collect();
    statuses.push(u16::MAX);
    for headers in response_header_sets() {
        let mut fields = HttpHeaders::new();
        for (name, value) in &headers {
            fields.add(name.as_str(), value);
        }
        for &status in &statuses {
            let mut message = HttpMessage::new();
            if message.set_status_code(status).is_err() {
                continue;
            }
            *message.headers_mut() = fields.clone();
            let mut expected = BytesMut::new();
            let expected_size = reference_encoding::encode_response(
                &encoder,
                &message,
                &mut expected_names,
                &mut expected,
            );
            let mut actual = BytesMut::new();
            let size = encode_response(&encoder, &message, &mut names, &mut actual);
            assert_eq!(size, expected_size, "{status} {headers:?}");
            assert_eq!(actual, expected, "{status} {headers:?}");
        }
        let mut expected = BytesMut::new();
        let expected_size = reference_encoding::encode_trailers(
            &encoder,
            &fields,
            &mut expected_names,
            &mut expected,
        );
        let mut actual = BytesMut::new();
        let size = encode_trailers(&encoder, &fields, &mut names, &mut actual);
        assert_eq!((size, actual), (expected_size, expected), "{headers:?}");
    }
}

/// Returns the static table reference that response encoding should pass to QPACK for a line: the
/// `:status` entry with its value, else the name of entry 24; the first entry with a common
/// header's name, else `Unlisted`; and `Unresolved` for other names.
fn expected_static_ref(name: &[u8], value: &[u8]) -> StaticRef {
    let table = &roxygen_qpack::STATIC_TABLE;
    if name == b":status" {
        return match table.iter().position(|&entry| entry == (name, value)) {
            Some(index) => StaticRef::Entry(index as u8),
            None => StaticRef::Name(24),
        };
    }
    if HttpCommonHeaders::hash(name) == HttpHeaderCode::Other {
        return StaticRef::Unresolved;
    }
    match table.iter().position(|&(entry_name, _)| entry_name == name) {
        Some(index) => StaticRef::Name(index as u8),
        None => StaticRef::Unlisted,
    }
}

#[test]
fn response_and_trailer_lines_reach_qpack_with_their_static_entries() {
    let encoder = Encoder::new();
    let mut names = Vec::new();
    let check = |section: &str| {
        let lines = ENCODED_LINES.take();
        assert!(!lines.is_empty() || section == "trailers", "{section}");
        for (name, value, static_ref) in lines {
            let line = (
                String::from_utf8_lossy(&name),
                String::from_utf8_lossy(&value),
            );
            assert_eq!(
                static_ref,
                expected_static_ref(&name, &value),
                "{section} {line:?}"
            );
        }
    };
    for headers in response_header_sets() {
        let mut fields = HttpHeaders::new();
        for (name, value) in &headers {
            fields.add(name.as_str(), value);
        }
        // HTTP/3 does not support 101.
        for status in (100..=999).filter(|&status| status != 101) {
            let mut message = HttpMessage::new();
            message.set_status_code(status).unwrap();
            *message.headers_mut() = fields.clone();
            ENCODED_LINES.take();
            let encoded = encode_response(&encoder, &message, &mut names, &mut BytesMut::new());
            assert!(encoded.is_some(), "{status}");
            check(&format!("{status}"));
        }
        ENCODED_LINES.take();
        encode_trailers(&encoder, &fields, &mut names, &mut BytesMut::new());
        check("trailers");
    }
}

#[test]
fn each_header_code_has_the_first_static_entry_with_its_name() {
    for &code in HttpHeaderCode::ALL {
        let name = HttpCommonHeaders::name(code, HttpCommonHeaderTable::Lowercase);
        let expected = match code {
            HttpHeaderCode::None | HttpHeaderCode::Other => StaticRef::Unresolved,
            _ => match roxygen_qpack::STATIC_TABLE.iter().position(|e| e.0 == name) {
                Some(index) => StaticRef::Name(index as u8),
                None => StaticRef::Unlisted,
            },
        };
        assert_eq!(QPACK_NAMES[usize::from(code.as_u8())], expected, "{code:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// Request heads that a client sends, and response heads that it receives.

/// Builds a request head with `method`, `target` and `headers`, in order.
fn request(method: &str, target: &str, headers: &[(&str, &str)]) -> HttpMessage {
    let mut message = HttpMessage::new();
    message
        .set_method(MethodToken::from(method.to_owned()))
        .unwrap();
    message.set_url(target, false).unwrap();
    for (name, value) in headers {
        message.headers_mut().add(*name, value);
    }
    message
}

/// Encodes a request head and returns its lines with the static table entry each came from.
fn encoded_request(message: &HttpMessage) -> Option<Vec<(String, String, StaticRef)>> {
    let mut block = BytesMut::new();
    encode_request(&Encoder::new(), message, &mut Vec::new(), &mut block)?;
    let mut lines = Vec::new();
    Decoder::new()
        .decode_resolved_section(&block, |line, static_ref| {
            lines.push((
                String::from_utf8(line.name.to_vec()).unwrap(),
                String::from_utf8(line.value.to_vec()).unwrap(),
                static_ref,
            ));
        })
        .unwrap();
    Some(lines)
}

fn line(name: &str, value: &str, static_ref: StaticRef) -> (String, String, StaticRef) {
    (name.to_owned(), value.to_owned(), static_ref)
}

#[test]
fn a_request_head_carries_method_scheme_authority_and_path_then_lowercase_fields() {
    let message = request(
        "GET",
        "/index.html?q=1",
        &[
            ("Host", "Example.com"),
            ("User-Agent", "probe"),
            ("X-Probe-Id", "Abc"),
            ("Connection", "keep-alive"),
            ("TE", "trailers"),
        ],
    );
    assert_eq!(
        encoded_request(&message),
        Some(vec![
            line(":method", "GET", StaticRef::Entry(17)),
            line(":scheme", "https", StaticRef::Entry(23)),
            line(":authority", "Example.com", StaticRef::Name(0)),
            line(":path", "/index.html?q=1", StaticRef::Name(1)),
            line("te", "trailers", StaticRef::Unresolved),
            line("user-agent", "probe", StaticRef::Name(95)),
            line("x-probe-id", "Abc", StaticRef::Unresolved),
        ])
    );
}

#[test]
fn a_request_head_carries_te_only_as_trailers() {
    let te = |values: &[&str]| {
        let mut headers = vec![("host", "example.com")];
        headers.extend(values.iter().map(|value| ("te", *value)));
        let lines = encoded_request(&request("GET", "/", &headers)).unwrap();
        lines
            .into_iter()
            .filter(|(name, _, _)| name == "te")
            .map(|(_, value, _)| value)
            .collect::<Vec<_>>()
    };
    assert_eq!(te(&["Trailers"]), vec!["trailers"]);
    assert_eq!(te(&["gzip", "trailers"]), vec!["trailers"]);
    assert_eq!(te(&["gzip"]), Vec::<String>::new());
    assert_eq!(te(&["trailers, gzip"]), Vec::<String>::new());
}

#[test]
fn an_ordinary_request_head_is_sent_with_https_whatever_the_message_scheme() {
    let mut message = request("GET", "/", &[("host", "example.com")]);
    message.set_secure(false);
    let lines = encoded_request(&message).unwrap();
    assert_eq!(lines[1], line(":scheme", "https", StaticRef::Entry(23)));
    assert_eq!(lines[3], line(":path", "/", StaticRef::Entry(1)));
}

#[test]
fn an_empty_request_target_is_sent_as_the_root_path() {
    let mut message = HttpMessage::new();
    message.set_method(HttpMethod::Get).unwrap();
    message
        .headers_mut()
        .add(HttpHeaderCode::Host, "example.com");
    let lines = encoded_request(&message).unwrap();
    assert_eq!(lines[3], line(":path", "/", StaticRef::Entry(1)));
}

#[test]
fn a_connect_head_carries_only_method_and_authority() {
    let message = request("CONNECT", "example.com:443", &[("host", "example.com:443")]);
    assert_eq!(
        encoded_request(&message),
        Some(vec![
            line(":method", "CONNECT", StaticRef::Entry(15)),
            line(":authority", "example.com:443", StaticRef::Name(0)),
        ])
    );
}

/// Builds an Extended CONNECT request head for `protocol` on `target`.
fn extended_request(target: &str, host: &str, protocol: &[u8]) -> HttpMessage {
    let mut message = request("CONNECT", target, &[("host", host)]);
    message.set_upgrade_protocol(protocol);
    message
}

#[test]
fn an_extended_connect_head_names_a_protocol_and_a_target_uri() {
    // The authority does not carry a port, and the regular fields follow the pseudo-header
    // fields as they do on any other request.
    let mut message = extended_request(
        "/.well-known/masque/udp/192.0.2.6/443/",
        "example.com",
        b"connect-udp",
    );
    message.headers_mut().add("capsule-protocol", "?1");
    message.set_secure(true);
    assert_eq!(
        encoded_request(&message),
        Some(vec![
            line(":method", "CONNECT", StaticRef::Entry(15)),
            line(":protocol", "connect-udp", StaticRef::Unresolved),
            line(":scheme", "https", StaticRef::Entry(23)),
            line(":authority", "example.com", StaticRef::Name(0)),
            line(
                ":path",
                "/.well-known/masque/udp/192.0.2.6/443/",
                StaticRef::Name(1)
            ),
            line("capsule-protocol", "?1", StaticRef::Unresolved),
        ])
    );

    // A port and a query stay, and an empty target is the root path, as on any other request
    // that names a target URI.
    let mut websocket = extended_request("/chat?room=1", "example.com:8443", b"websocket");
    websocket.set_secure(true);
    let lines = encoded_request(&websocket).unwrap();
    assert_eq!(
        lines[1],
        line(":protocol", "websocket", StaticRef::Unresolved)
    );
    assert_eq!(lines[2], line(":scheme", "https", StaticRef::Entry(23)));
    assert_eq!(
        lines[3],
        line(":authority", "example.com:8443", StaticRef::Name(0))
    );
    assert_eq!(lines[4], line(":path", "/chat?room=1", StaticRef::Name(1)));
    let mut empty = HttpMessage::new();
    empty.set_method(HttpMethod::Connect).unwrap();
    empty.set_upgrade_protocol(b"websocket");
    empty.set_secure(true);
    empty.headers_mut().add(HttpHeaderCode::Host, "example.com");
    assert_eq!(
        encoded_request(&empty).unwrap()[4],
        line(":path", "/", StaticRef::Entry(1))
    );

    // The scheme of Extended CONNECT follows the message. A fresh message is http, and a
    // masque message goes out as https.
    let http = extended_request("/chat", "example.com:8080", b"websocket");
    assert_eq!(
        encoded_request(&http).unwrap()[2],
        line(":scheme", "http", StaticRef::Entry(22))
    );
    let mut masque = extended_request(
        "/.well-known/masque/udp/192.0.2.6/443/",
        "example.com",
        b"connect-udp",
    );
    masque.set_masque();
    assert_eq!(
        encoded_request(&masque).unwrap()[2],
        line(":scheme", "https", StaticRef::Entry(23))
    );
}

#[test]
fn an_extended_connect_head_that_http3_cannot_carry_is_refused() {
    let mut get = request("GET", "/chat", &[("host", "example.com")]);
    get.set_upgrade_protocol(b"websocket");
    let refused = [
        ("a protocol on a GET", get),
        (
            "an empty protocol",
            extended_request("/chat", "example.com", b""),
        ),
        (
            "a protocol with a space",
            extended_request("/chat", "example.com", b"web socket"),
        ),
        (
            "a protocol with a colon",
            extended_request("/chat", "example.com", b"web:socket"),
        ),
        (
            "an authority-form target",
            extended_request("example.com:443", "example.com:443", b"websocket"),
        ),
        (
            "an absolute-form target",
            extended_request("https://example.com/chat", "example.com", b"websocket"),
        ),
        (
            "an asterisk target",
            extended_request("*", "example.com", b"websocket"),
        ),
        (
            "a target with a fragment",
            extended_request("/chat#top", "example.com", b"websocket"),
        ),
        (
            "an authority with userinfo",
            extended_request("/chat", "user@example.com", b"websocket"),
        ),
        (
            "an empty authority",
            extended_request("/chat", "", b"websocket"),
        ),
    ];
    for (what, message) in refused {
        assert_eq!(encoded_request(&message), None, "{what}");
    }
}

#[test]
fn an_options_request_may_target_the_asterisk() {
    let message = request("OPTIONS", "*", &[("host", "example.com")]);
    let lines = encoded_request(&message).unwrap();
    assert_eq!(lines[0], line(":method", "OPTIONS", StaticRef::Entry(19)));
    assert_eq!(lines[3], line(":path", "*", StaticRef::Name(1)));
}

#[test]
fn a_request_head_that_http3_cannot_carry_is_refused() {
    let host = [("host", "example.com")];
    let refused = [
        ("no authority", request("GET", "/", &[])),
        ("an empty authority", request("GET", "/", &[("host", "")])),
        (
            "two authorities",
            request("GET", "/", &[("host", "a.example"), ("host", "b.example")]),
        ),
        (
            "an authority with userinfo",
            request("GET", "/", &[("host", "user@example.com")]),
        ),
        (
            "an authority that does not parse",
            request("GET", "/", &[("host", "exa mple.com")]),
        ),
        (
            "an absolute-form target",
            request("GET", "https://example.com/", &host),
        ),
        ("an asterisk target on GET", request("GET", "*", &host)),
        (
            "a target with a fragment",
            request("GET", "/index.html#top", &host),
        ),
        (
            "a CONNECT without a port",
            request("CONNECT", "example.com", &host),
        ),
    ];
    for (what, message) in refused {
        assert_eq!(encoded_request(&message), None, "{what}");
    }
    let mut response = HttpMessage::new();
    response.set_status_code(200).unwrap();
    assert_eq!(encoded_request(&response), None, "a response");
}

#[test]
fn the_server_decodes_each_request_head_the_client_encodes() {
    let mut connect_udp = extended_request(
        "/.well-known/masque/udp/192.0.2.6/443/",
        "example.com",
        b"connect-udp",
    );
    connect_udp.headers_mut().add("capsule-protocol", "?1");
    connect_udp.set_secure(true);
    let mut websocket = extended_request("/chat?room=1", "example.com:8443", b"websocket");
    websocket.set_secure(true);
    let mut masque = extended_request(
        "/.well-known/masque/udp/198.51.100.7/53/",
        "example.com",
        b"connect-udp",
    );
    masque.set_masque();
    // The percent-encoded target and the bracketed authority without a port both carry
    // colons that a decoder could misread; the table checks each one verbatim below.
    let mut ipv6 = extended_request(
        "/.well-known/masque/udp/2001%3Adb8%3A%3A1/443/",
        "[2001:db8::1]",
        b"connect-udp",
    );
    ipv6.set_secure(true);
    // Each head carries the scheme that the server should decode, or `None` for a plain
    // CONNECT, which does not carry one. The WebSocket head on port 8080 is a fresh
    // message, so it goes out as http; the ordinary heads go out as https either way.
    let heads: [(HttpMessage, Option<&[u8]>); 11] = [
        (
            request(
                "GET",
                "/a/b?c=d&e",
                &[
                    ("Host", "example.com:8443"),
                    ("Accept", "*/*"),
                    ("X-Upper", "V"),
                ],
            ),
            Some(b"https"),
        ),
        (
            request("HEAD", "/", &[("host", "[2001:db8::1]:443")]),
            Some(b"https"),
        ),
        (
            request(
                "POST",
                "/upload",
                &[("host", "example.com"), ("content-length", "5")],
            ),
            Some(b"https"),
        ),
        (
            request("OPTIONS", "*", &[("host", "example.com")]),
            Some(b"https"),
        ),
        (
            request("CONNECT", "example.com:443", &[("host", "example.com:443")]),
            None,
        ),
        (connect_udp, Some(b"https")),
        (websocket, Some(b"https")),
        (
            extended_request("/chat?room=1", "example.com:8080", b"websocket"),
            Some(b"http"),
        ),
        (masque, Some(b"https")),
        (ipv6, Some(b"https")),
        (
            request("PURGE", "/cache", &[("host", "example.com")]),
            Some(b"https"),
        ),
    ];
    for (message, scheme) in heads {
        let mut block = BytesMut::new();
        let size = encode_request(&Encoder::new(), &message, &mut Vec::new(), &mut block)
            .unwrap_or_else(|| panic!("{message:?} encodes"));
        // Only a server that offered Extended CONNECT takes a head with `:protocol`.
        let forms = if message.upgrade_protocol().is_some() {
            EXTENDED
        } else {
            ConnectForms::default()
        };
        let mut head = decode_request(
            &mut Decoder::new(),
            0,
            &block,
            u64::MAX,
            Instant::now(),
            forms,
        )
        .unwrap_or_else(|error| panic!("{message:?} decodes: {error:?}"));
        let decoded = &mut head.message;
        assert_eq!(
            decoded.request_method(),
            message.request_method(),
            "{message:?}"
        );
        let host = HttpHeaderCode::Host;
        assert_eq!(
            decoded.headers().get_single_or_empty(host),
            message.headers().get_single_or_empty(host)
        );
        assert_eq!(head.connect, message.request_method() == Some("CONNECT"));
        assert_eq!(
            decoded.upgrade_protocol(),
            message.upgrade_protocol(),
            "{message:?}"
        );
        // A plain CONNECT names only its authority; every other head keeps its scheme and
        // its target.
        if let Some(scheme) = scheme {
            assert_eq!(decoded.scheme(), scheme, "{message:?}");
            assert_eq!(decoded.is_secure(), scheme == b"https", "{message:?}");
            assert_eq!(decoded.request_url(), message.request_url(), "{message:?}");
        }
        for (code, name, value) in message.headers().iter() {
            if code != host {
                let name = String::from_utf8(name.to_ascii_lowercase()).unwrap();
                assert_eq!(decoded.headers().get_single_or_empty(name.as_str()), value);
            }
        }
        assert_eq!(size.compressed, block.len() as u32);
        assert_eq!(
            size.uncompressed,
            decoded.ingress_header_size().uncompressed
        );
    }
}

/// Decodes a response head from `block` with a 16 KiB limit.
fn response(block: &Block) -> Result<Box<HttpMessage>, FieldError> {
    decode_response(
        &mut Decoder::new(),
        0,
        &block.0,
        16 << 10,
        Instant::now(),
        false,
    )
}

#[test]
fn a_response_head_takes_its_status_from_the_static_table_or_a_literal() {
    let mut block = Block::new();
    block.indexed(25);
    block.name_ref(44, b"text/plain");
    block.literal(b"x-trace", b"Abc");
    let mut head = response(&block).expect("a 200 with fields is valid");
    assert_eq!(head.response_status(), Some(200));
    assert_eq!(
        head.headers()
            .get_single_or_empty(HttpHeaderCode::ContentType),
        b"text/plain"
    );
    assert_eq!(head.headers().get_single_or_empty("x-trace"), b"Abc");
    assert_eq!(head.http_version(), (1, 1));
    assert!(head.is_final().unwrap());

    for (status, value) in [(201, &b"201"[..]), (599, b"599"), (999, b"999")] {
        let mut by_name = Block::new();
        by_name.name_ref(24, value);
        assert_eq!(response(&by_name).unwrap().response_status(), Some(status));
        let mut literal = Block::new();
        literal.literal(b":status", value);
        assert_eq!(response(&literal).unwrap().response_status(), Some(status));
    }
}

#[test]
fn an_interim_response_head_is_not_final() {
    let mut block = Block::new();
    block.indexed(24);
    block.literal(b"link", b"</style.css>; rel=preload");
    let mut head = response(&block).expect("a 103 is valid");
    assert_eq!(head.response_status(), Some(103));
    assert!(!head.is_final().unwrap());
}

#[test]
fn equal_content_lengths_are_kept_once() {
    let mut block = Block::new();
    block.indexed(25);
    block.name_ref(4, b"5");
    block.name_ref(4, b"5");
    let head = response(&block).expect("equal content-length values are valid");
    assert_eq!(
        head.headers()
            .number_of_values(HttpHeaderCode::ContentLength),
        1
    );
}

#[test]
fn a_response_head_that_breaks_the_message_rules_is_malformed() {
    type Build = fn(&mut Block);
    let cases: [(&str, Build); 18] = [
        ("no status", |b| b.literal(b"server", b"x")),
        ("an empty section", |_| {}),
        ("two statuses", |b| {
            b.indexed(25);
            b.indexed(27);
        }),
        ("101", |b| b.name_ref(24, b"101")),
        ("a status below 100", |b| b.name_ref(24, b"099")),
        ("a two-digit status", |b| b.name_ref(24, b"99")),
        ("a four-digit status", |b| b.name_ref(24, b"2000")),
        ("a status that is not digits", |b| b.name_ref(24, b"2x0")),
        ("a request pseudo-header", |b| {
            b.indexed(25);
            b.indexed(17);
        }),
        ("a :path", |b| {
            b.indexed(25);
            b.name_ref(1, b"/");
        }),
        ("an undefined pseudo-header", |b| {
            b.indexed(25);
            b.literal(b":other", b"x");
        }),
        ("a pseudo-header after a field", |b| {
            b.literal(b"server", b"x");
            b.indexed(25);
        }),
        ("connection", |b| {
            b.indexed(25);
            b.literal(b"connection", b"close");
        }),
        ("transfer-encoding", |b| {
            b.indexed(25);
            b.literal(b"transfer-encoding", b"chunked");
        }),
        ("te", |b| {
            b.indexed(25);
            b.literal(b"te", b"trailers");
        }),
        ("an uppercase name", |b| {
            b.indexed(25);
            b.literal(b"Server", b"x");
        }),
        ("a value with a control character", |b| {
            b.indexed(25);
            b.name_ref(92, b"a\x01b");
        }),
        ("content-lengths that differ", |b| {
            b.indexed(25);
            b.name_ref(4, b"5");
            b.name_ref(4, b"6");
        }),
    ];
    for (what, build) in cases {
        let mut block = Block::new();
        build(&mut block);
        assert_eq!(
            response(&block).err(),
            Some(FieldError::Malformed),
            "{what}"
        );
    }
}

#[test]
fn a_response_head_over_the_size_limit_is_malformed() {
    let mut block = Block::new();
    block.indexed(25);
    block.literal(b"x-pad", &[b'a'; 100]);
    // `:status 200` and `x-pad` count 32 bytes of overhead each.
    let size = (7 + 3 + 32) + (5 + 100 + 32);
    let decode =
        |max| decode_response(&mut Decoder::new(), 0, &block.0, max, Instant::now(), false);
    assert!(decode(size).is_ok());
    assert_eq!(decode(size - 1).err(), Some(FieldError::Malformed));
}

#[test]
fn a_response_section_that_qpack_cannot_decode_is_a_qpack_error() {
    let block = [0, 0, 0xff];
    assert!(matches!(
        decode_response(
            &mut Decoder::new(),
            0,
            &block,
            u64::MAX,
            Instant::now(),
            false
        ),
        Err(FieldError::Qpack(_))
    ));
}
