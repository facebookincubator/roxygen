/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! HTTP/3 message rules for field sections (RFC 9114) and the `priority` header (RFC 9218).
//!
//! A server decodes request heads and trailers through QPACK into Roxygen's message types, and
//! encodes the field lines of responses and trailers. A client encodes request heads and decodes
//! response heads.

use std::net::Ipv6Addr;
use std::time::Instant;

use bytes::BytesMut;
use mvfstr_proto::SendOrder;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::headers::HttpCommonHeaderTable;
use roxygen_core::headers::HttpCommonHeaders;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::headers::HttpHeaders;
use roxygen_core::http::HttpHeaderSize;
use roxygen_core::http::HttpMethod;
use roxygen_core::http::Method as MethodToken;
use roxygen_core::message::HttpMessage;
use roxygen_core::priority::DEFAULT_HTTP_PRIORITY_URGENCY;
use roxygen_qpack::DecodeError;
use roxygen_qpack::Decoder;
use roxygen_qpack::Encoder;
use roxygen_qpack::FieldLine;
use roxygen_qpack::StaticRef;

use crate::codec::H3ErrorCode;

/// The per-line overhead in the size of a field section, as RFC 9114 computes it.
const FIELD_LINE_OVERHEAD: u64 = 32;

/// The scheduling class of request streams; control and QPACK streams use class 0.
const REQUEST_CLASS: u8 = 1;

/// The methods of the QPACK static table's `:method` entries, at indices 15 to 21. Its `:scheme`
/// entries are `http` at 22 and `https` at 23.
const STATIC_METHODS: [HttpMethod; 7] = [
    HttpMethod::Connect,
    HttpMethod::Delete,
    HttpMethod::Get,
    HttpMethod::Head,
    HttpMethod::Options,
    HttpMethod::Post,
    HttpMethod::Put,
];

/// The QPACK static table entry for each header code's name: the first entry with that name, else
/// unlisted. A name without a common code is looked up by QPACK.
const QPACK_NAMES: [StaticRef; HttpCommonHeaders::NUM_CODES] = {
    let mut names = [StaticRef::Unlisted; HttpCommonHeaders::NUM_CODES];
    names[HttpHeaderCode::None as usize] = StaticRef::Unresolved;
    names[HttpHeaderCode::Other as usize] = StaticRef::Unresolved;
    // Downwards, so that the first entry with a name is the one kept.
    let mut index = STATIC_CODES.len();
    while index > 0 {
        index -= 1;
        let code = STATIC_CODES[index] as usize;
        if code != HttpHeaderCode::Other as usize {
            names[code] = StaticRef::Name(index as u8);
        }
    }
    names
};

/// The header code of the name of each entry of the QPACK static table.
const STATIC_CODES: [HttpHeaderCode; 99] = {
    use HttpHeaderCode as H;
    [
        H::ColonAuthority,
        H::ColonPath,
        H::Age,
        H::ContentDisposition,
        H::ContentLength,
        H::Cookie,
        H::Date,
        H::Etag,
        H::IfModifiedSince,
        H::IfNoneMatch,
        H::LastModified,
        H::Other,
        H::Location,
        H::Referer,
        H::SetCookie,
        H::ColonMethod,
        H::ColonMethod,
        H::ColonMethod,
        H::ColonMethod,
        H::ColonMethod,
        H::ColonMethod,
        H::ColonMethod,
        H::ColonScheme,
        H::ColonScheme,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::Accept,
        H::Accept,
        H::AcceptEncoding,
        H::AcceptRanges,
        H::Other,
        H::Other,
        H::AccessControlAllowOrigin,
        H::CacheControl,
        H::CacheControl,
        H::CacheControl,
        H::CacheControl,
        H::CacheControl,
        H::CacheControl,
        H::ContentEncoding,
        H::ContentEncoding,
        H::ContentType,
        H::ContentType,
        H::ContentType,
        H::ContentType,
        H::ContentType,
        H::ContentType,
        H::ContentType,
        H::ContentType,
        H::ContentType,
        H::ContentType,
        H::ContentType,
        H::Range,
        H::StrictTransportSecurity,
        H::StrictTransportSecurity,
        H::StrictTransportSecurity,
        H::Vary,
        H::Vary,
        H::XContentTypeOptions,
        H::XXssProtection,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::ColonStatus,
        H::AcceptLanguage,
        H::AccessControlAllowCredentials,
        H::AccessControlAllowCredentials,
        H::Other,
        H::AccessControlAllowMethods,
        H::AccessControlAllowMethods,
        H::AccessControlAllowMethods,
        H::AccessControlExposeHeaders,
        H::Other,
        H::Other,
        H::Other,
        H::AltSvc,
        H::Authorization,
        H::ContentSecurityPolicy,
        H::Other,
        H::Other,
        H::Other,
        H::Other,
        H::Other,
        H::Other,
        H::Server,
        H::TimingAllowOrigin,
        H::Other,
        H::UserAgent,
        H::XForwardedFor,
        H::XFrameOptions,
        H::XFrameOptions,
    ]
};

/// Why a field section was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FieldError {
    /// QPACK cannot decode it.
    Qpack(DecodeError),
    /// It decodes but breaks the HTTP/3 message rules, or exceeds the advertised size limit,
    /// which RFC 9114 lets the receiver treat as malformed: H3_MESSAGE_ERROR.
    Malformed,
}

/// The CONNECT forms that a server accepts besides the one of RFC 9114, which names only an
/// authority with a host and port.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ConnectForms {
    /// Extended CONNECT (RFC 9220), whose `:protocol` becomes the message's upgrade protocol.
    pub(crate) extended: bool,
    /// A CONNECT without `:protocol` that also carries an http or https `:scheme` and an
    /// origin-form `:path`. It still names the authority to connect to.
    pub(crate) scheme_and_path: bool,
}

/// A validated request head.
pub(crate) struct RequestHead {
    pub(crate) message: Box<HttpMessage>,
    pub(crate) content_length: Option<u64>,
    /// A CONNECT request, whose stream then carries only DATA (RFC 9114).
    pub(crate) connect: bool,
    /// A HEAD request, whose response does not carry content (RFC 9110).
    pub(crate) head_request: bool,
    /// Whether the request named its authority in `:authority`, not only in `host`.
    pub(crate) authority: bool,
}

/// Decodes and validates the request head in `block`, sent on the request stream with QUIC stream
/// ID `stream_id`, accepting the CONNECT forms in `connect`. The head starts at `start_time`.
pub(crate) fn decode_request(
    decoder: &mut Decoder,
    stream_id: u64,
    block: &[u8],
    max_size: u64,
    start_time: Instant,
    connect: ConnectForms,
) -> Result<RequestHead, FieldError> {
    let mut builder = RequestBuilder::new(max_size, start_time, connect);
    decoder
        .decode_checked_section(stream_id, block, |line, static_ref, checked| {
            builder.field(line, static_ref, checked)
        })
        .map_err(FieldError::Qpack)?;
    builder.finish(block.len())
}

/// Decodes and validates a trailer section, sent on the request stream with QUIC stream ID
/// `stream_id`, which must not hold pseudo-header fields.
pub(crate) fn decode_trailers(
    decoder: &mut Decoder,
    stream_id: u64,
    block: &[u8],
    max_size: u64,
) -> Result<HttpHeaders, FieldError> {
    let mut trailers = HttpHeaders::new();
    let mut size = 0u64;
    let mut malformed = false;
    decoder
        .decode_checked_section(stream_id, block, |line, _, checked| {
            size = size.saturating_add(line_size(&line));
            let passed = size <= max_size
                && (checked
                    || (!line.name.starts_with(b":")
                        && valid_name(line.name)
                        && valid_value(line.value)));
            malformed |= !passed || connection_specific(HttpCommonHeaders::hash(line.name));
            if !malformed {
                add_field(&mut trailers, line.name, line.value);
            }
            passed
        })
        .map_err(FieldError::Qpack)?;
    if malformed {
        return Err(FieldError::Malformed);
    }
    Ok(trailers)
}

/// Decodes and validates a response head, final or interim, in `block`, sent on the request
/// stream with QUIC stream ID `stream_id`. The head starts at `start_time`, and `connect` is
/// whether the request was a CONNECT. The decoder ignores and drops a `content-length` in a
/// 2xx head for a CONNECT, valid or not, because a client must ignore any length that a
/// successful CONNECT response carries.
pub(crate) fn decode_response(
    decoder: &mut Decoder,
    stream_id: u64,
    block: &[u8],
    max_size: u64,
    start_time: Instant,
    connect: bool,
) -> Result<Box<HttpMessage>, FieldError> {
    let mut builder = ResponseBuilder::new(max_size, start_time, connect);
    decoder
        .decode_checked_section(stream_id, block, |line, static_ref, checked| {
            builder.field(line, static_ref, checked)
        })
        .map_err(FieldError::Qpack)?;
    builder.finish(block.len())
}

/// Returns the wire order that a request's `priority` header sets, with the defaults of RFC 9218
/// (urgency 3, not incremental) for each parameter that is missing or invalid, and for all of them
/// when the header does not parse.
pub(crate) fn request_order(message: &HttpMessage) -> SendOrder {
    let mut members = PriorityMembers::default();
    let parsed = !message
        .headers()
        .for_each_value(HttpHeaderCode::Priority, |line| !members.parse(line));
    let priority = if parsed {
        members.priority()
    } else {
        Priority::default()
    };
    SendOrder {
        class: REQUEST_CLASS,
        urgency: priority.urgency,
        incremental: priority.incremental,
        order: u128::from(priority.order),
    }
}

/// Returns the protocols a WebTransport session request offers in its WT-Available-Protocols
/// field, most preferred first. The field is a Structured Field List of Strings (RFC 9651), whose
/// lines together make one list; parameters are ignored, and a member of another type, or a line
/// that does not parse, makes the whole field ignored (draft-ietf-webtrans-http3-17).
pub(crate) fn wt_available_protocols(message: &HttpMessage) -> Vec<String> {
    let mut protocols = Vec::new();
    let failed = message
        .headers()
        .for_each_value("wt-available-protocols", |line| {
            !string_list(line, &mut protocols)
        });
    if failed {
        protocols.clear();
    }
    protocols
}

/// Appends the members of one line of a Structured Field List of Strings to `out`. Returns false
/// if the line does not parse or holds a member of another type.
fn string_list(line: &[u8], out: &mut Vec<String>) -> bool {
    let mut input = Sf { input: line, at: 0 };
    input.skip(b" ");
    if input.done() {
        return true;
    }
    loop {
        let Some(member) = input.string() else {
            return false;
        };
        if input.parameters_with(Sf::rfc9651_bare_item).is_none() {
            return false;
        }
        out.push(member);
        input.skip(b" \t");
        if input.done() {
            return true;
        }
        if !input.eat(b',') {
            return false;
        }
        input.skip(b" \t");
        if input.done() {
            return false;
        }
    }
}

/// Returns `value`, which holds printable ASCII alone, as a Structured Field String.
pub(crate) fn sf_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        if matches!(c, '"' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('"');
    out
}

/// Returns whether `value` can be a Structured Field String: printable ASCII alone.
pub(crate) fn sf_string_value(value: &str) -> bool {
    value.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
}

/// The parameters of a `priority` field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Priority {
    urgency: u8,
    incremental: bool,
    /// Roxygen's `o` extension, as `roxygen_core::priority` reads it.
    order: u32,
}

impl Default for Priority {
    fn default() -> Self {
        Self {
            urgency: DEFAULT_HTTP_PRIORITY_URGENCY,
            incremental: false,
            order: 0,
        }
    }
}

/// The last value of each priority member a `priority` field's lines hold. The field is a
/// Structured Field Dictionary (RFC 8941), whose later members replace earlier ones with the same
/// key, also across field lines.
#[derive(Default)]
struct PriorityMembers {
    urgency: Option<Item>,
    incremental: Option<Item>,
    order: Option<Item>,
}

impl PriorityMembers {
    /// Adds the members of one field line. Returns false if it does not parse.
    fn parse(&mut self, line: &[u8]) -> bool {
        let mut input = Sf { input: line, at: 0 };
        input.skip(b" ");
        if input.done() {
            return true;
        }
        loop {
            let Some(key) = input.key() else {
                return false;
            };
            let item = if input.eat(b'=') {
                input.member_value()
            } else {
                input.parameters().map(|()| Item::Boolean(true))
            };
            let Some(item) = item else {
                return false;
            };
            match key {
                b"u" => self.urgency = Some(item),
                b"i" => self.incremental = Some(item),
                b"o" => self.order = Some(item),
                _ => {}
            }
            input.skip(b" \t");
            if input.done() {
                return true;
            }
            if !input.eat(b',') {
                return false;
            }
            input.skip(b" \t");
            if input.done() {
                return false;
            }
        }
    }

    /// Returns the members' priority, ignoring a member whose value is of another type or out of
    /// range, as RFC 9218 requires.
    fn priority(&self) -> Priority {
        let default = Priority::default();
        Priority {
            urgency: match self.urgency {
                Some(Item::Integer(urgency @ 0..=7)) => urgency as u8,
                _ => default.urgency,
            },
            incremental: match self.incremental {
                Some(Item::Boolean(incremental)) => incremental,
                _ => default.incremental,
            },
            order: match self.order {
                Some(Item::Integer(order)) => u32::try_from(order).unwrap_or(default.order),
                _ => default.order,
            },
        }
    }
}

/// A Structured Field item, as far as the priority members need it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Item {
    Integer(i64),
    Boolean(bool),
    /// A decimal, string, token, byte sequence or inner list.
    Other,
}

/// A Structured Field parser over one field line (RFC 8941).
struct Sf<'a> {
    input: &'a [u8],
    at: usize,
}

impl<'a> Sf<'a> {
    fn peek(&self) -> Option<u8> {
        self.input.get(self.at).copied()
    }

    fn done(&self) -> bool {
        self.at == self.input.len()
    }

    fn eat(&mut self, byte: u8) -> bool {
        let found = self.peek() == Some(byte);
        self.at += usize::from(found);
        found
    }

    fn skip(&mut self, bytes: &[u8]) {
        while self.peek().is_some_and(|byte| bytes.contains(&byte)) {
            self.at += 1;
        }
    }

    /// Consumes bytes while `accept` holds and returns how many.
    fn take_while(&mut self, accept: impl Fn(u8) -> bool) -> usize {
        let start = self.at;
        while self.peek().is_some_and(&accept) {
            self.at += 1;
        }
        self.at - start
    }

    fn key(&mut self) -> Option<&'a [u8]> {
        let start = self.at;
        if !self
            .peek()
            .is_some_and(|byte| byte.is_ascii_lowercase() || byte == b'*')
        {
            return None;
        }
        self.take_while(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_-.*".contains(&byte)
        });
        Some(&self.input[start..self.at])
    }

    /// Parses an item or an inner list, with its parameters.
    fn member_value(&mut self) -> Option<Item> {
        let item = if self.eat(b'(') {
            loop {
                self.skip(b" ");
                if self.eat(b')') {
                    break Item::Other;
                }
                self.bare_item()?;
                self.parameters()?;
                if !matches!(self.peek(), Some(b' ' | b')')) {
                    return None;
                }
            }
        } else {
            self.bare_item()?
        };
        self.parameters()?;
        Some(item)
    }

    /// Parses a String bare item and returns its value.
    fn string(&mut self) -> Option<String> {
        if !self.eat(b'"') {
            return None;
        }
        let mut value = String::new();
        loop {
            match self.peek()? {
                b'"' => {
                    self.at += 1;
                    return Some(value);
                }
                b'\\' => {
                    self.at += 1;
                    let escaped = self.peek()?;
                    if !matches!(escaped, b'"' | b'\\') {
                        return None;
                    }
                    value.push(char::from(escaped));
                }
                byte @ 0x20..=0x7e => value.push(char::from(byte)),
                _ => return None,
            }
            self.at += 1;
        }
    }

    fn parameters(&mut self) -> Option<()> {
        self.parameters_with(Self::bare_item)
    }

    /// Parses parameters whose values are bare items as `bare_item` parses them.
    fn parameters_with(&mut self, bare_item: fn(&mut Self) -> Option<Item>) -> Option<()> {
        while self.eat(b';') {
            self.skip(b" ");
            self.key()?;
            if self.eat(b'=') {
                bare_item(self)?;
            }
        }
        Some(())
    }

    /// Parses a bare item of RFC 9651, which adds Dates and Display Strings to RFC 8941's.
    fn rfc9651_bare_item(&mut self) -> Option<Item> {
        match self.peek()? {
            b'@' => {
                self.at += 1;
                matches!(self.number()?, Item::Integer(_)).then_some(Item::Other)
            }
            b'%' => self.display_string(),
            _ => self.bare_item(),
        }
    }

    /// Parses a Display String: printable ASCII between `%"` and `"`, where `%` and two
    /// lowercase hex digits stand for a byte, and the bytes are UTF-8 (RFC 9651).
    fn display_string(&mut self) -> Option<Item> {
        if !self.eat(b'%') || !self.eat(b'"') {
            return None;
        }
        let mut bytes = Vec::new();
        loop {
            match self.peek()? {
                b'"' => {
                    self.at += 1;
                    return str::from_utf8(&bytes).is_ok().then_some(Item::Other);
                }
                b'%' => {
                    let digits = self.input.get(self.at + 1..self.at + 3)?;
                    let hex = |digit: u8| match digit {
                        b'0'..=b'9' => Some(digit - b'0'),
                        b'a'..=b'f' => Some(digit - b'a' + 10),
                        _ => None,
                    };
                    bytes.push((hex(digits[0])? << 4) | hex(digits[1])?);
                    self.at += 3;
                    continue;
                }
                byte @ 0x20..=0x7e => bytes.push(byte),
                _ => return None,
            }
            self.at += 1;
        }
    }

    fn bare_item(&mut self) -> Option<Item> {
        match self.peek()? {
            b'-' | b'0'..=b'9' => self.number(),
            b'"' => {
                self.at += 1;
                loop {
                    match self.peek()? {
                        b'"' => break,
                        b'\\' => {
                            self.at += 1;
                            if !matches!(self.peek()?, b'"' | b'\\') {
                                return None;
                            }
                        }
                        0x20..=0x7e => {}
                        _ => return None,
                    }
                    self.at += 1;
                }
                self.at += 1;
                Some(Item::Other)
            }
            b':' => {
                self.at += 1;
                self.take_while(|byte| byte.is_ascii_alphanumeric() || b"+/=".contains(&byte));
                self.eat(b':').then_some(Item::Other)
            }
            b'?' => {
                self.at += 1;
                let value = match self.peek()? {
                    b'0' => false,
                    b'1' => true,
                    _ => return None,
                };
                self.at += 1;
                Some(Item::Boolean(value))
            }
            byte if byte.is_ascii_alphabetic() || byte == b'*' => {
                self.take_while(|byte| {
                    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~:/".contains(&byte)
                });
                Some(Item::Other)
            }
            _ => None,
        }
    }

    /// Parses an integer of at most 15 digits, or a decimal with at most 12 digits before the
    /// point and 3 after, as RFC 8941 limits them.
    fn number(&mut self) -> Option<Item> {
        let negative = self.eat(b'-');
        let start = self.at;
        let whole = self.take_while(|byte| byte.is_ascii_digit());
        if whole == 0 {
            return None;
        }
        if self.eat(b'.') {
            let fraction = self.take_while(|byte| byte.is_ascii_digit());
            return (whole <= 12 && (1..=3).contains(&fraction)).then_some(Item::Other);
        }
        if whole > 15 {
            return None;
        }
        let magnitude = self.input[start..self.at]
            .iter()
            .fold(0i64, |value, &digit| value * 10 + i64::from(digit - b'0'));
        Some(Item::Integer(if negative { -magnitude } else { magnitude }))
    }
}

/// Maps a peer's RESET_STREAM or STOP_SENDING code to a Roxygen error code. An unknown code is
/// read as H3_NO_ERROR, as RFC 9114 requires, and both mean that the peer cancelled the request.
pub(crate) fn peer_error_code(code: u64) -> HttpErrorCode {
    match H3ErrorCode::new(code) {
        Some(H3ErrorCode::REQUEST_REJECTED) => HttpErrorCode::REFUSED_STREAM,
        Some(H3ErrorCode::INTERNAL_ERROR) => HttpErrorCode::INTERNAL_ERROR,
        Some(H3ErrorCode::EXCESSIVE_LOAD) => HttpErrorCode::ENHANCE_YOUR_CALM,
        Some(H3ErrorCode::MESSAGE_ERROR) => HttpErrorCode::MESSAGE_ERROR,
        Some(H3ErrorCode::CONNECT_ERROR) => HttpErrorCode::CONNECT_ERROR,
        Some(H3ErrorCode::VERSION_FALLBACK) => HttpErrorCode::HTTP_1_1_REQUIRED,
        Some(
            H3ErrorCode::GENERAL_PROTOCOL_ERROR
            | H3ErrorCode::FRAME_UNEXPECTED
            | H3ErrorCode::FRAME_ERROR
            | H3ErrorCode::REQUEST_INCOMPLETE,
        ) => HttpErrorCode::PROTOCOL_ERROR,
        _ => HttpErrorCode::CANCEL,
    }
}

/// Encodes the field section of a response head into `dst` and returns its size. `None` if the
/// message is not a final or interim response whose status HTTP/3 can carry.
pub(crate) fn encode_response(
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
    let status = (
        FieldLine::new(b":status", &digits),
        StaticRef::status(status),
    );
    Some(encode_fields(
        encoder,
        Some(status),
        message.headers(),
        names,
        dst,
    ))
}

/// Encodes the field section of a request head into `dst` and returns its size, or `None` if
/// HTTP/3 cannot carry the request. The request needs a method and one `host` with a host and
/// without userinfo, which goes out as `:authority`. A plain CONNECT also needs a port in its
/// authority, and carries neither `:scheme` nor `:path`. A request with an upgrade protocol is
/// Extended CONNECT (RFC 9220): its method must be CONNECT, the protocol must be one token, and
/// it names a target URI, so its authority does not need a port. Every request that names a
/// target needs an origin-form target, or `*` for OPTIONS, where an empty target is `/`. An
/// ordinary request goes out with `:scheme` `https` whatever the message's scheme, because
/// HTTP/3 runs only over TLS. Extended CONNECT follows the message instead, with `https` when
/// `is_secure` holds and `http` otherwise, so a masque message goes out as `https`. A `te`
/// header goes out only as `te: trailers`, the one value a request may carry.
pub(crate) fn encode_request(
    encoder: &Encoder,
    message: &HttpMessage,
    names: &mut Vec<u8>,
    dst: &mut BytesMut,
) -> Option<HttpHeaderSize> {
    let method = message
        .request_method()
        .filter(|method| !method.is_empty())?;
    let headers = message.headers();
    if headers.number_of_values(HttpHeaderCode::Host) != 1 {
        return None;
    }
    let authority = headers.get_single_or_empty(HttpHeaderCode::Host);
    let parts = check_authority(authority).filter(|parts| parts.host && !parts.userinfo)?;
    let connect = method == HttpMethod::Connect.as_str();
    let protocol = message.upgrade_protocol();
    if protocol.is_some_and(|protocol| !connect || !valid_token(protocol)) {
        return None;
    }
    let plain_connect = connect && protocol.is_none();
    let path: &[u8] = match message.request_url()? {
        _ if plain_connect => b"",
        b"" => b"/",
        b"*" if method == HttpMethod::Options.as_str() => b"*",
        target @ [b'/', ..] if check_path(target).is_some() => target,
        _ => return None,
    };
    if plain_connect && !parts.port {
        return None;
    }
    let line = |name: &'static [u8], value, code: HttpHeaderCode| {
        (
            FieldLine::new(name, value),
            QPACK_NAMES[usize::from(code.as_u8())],
        )
    };
    let pseudo = [
        Some(line(
            b":method",
            method.as_bytes(),
            HttpHeaderCode::ColonMethod,
        )),
        protocol.map(|protocol| line(b":protocol", protocol, HttpHeaderCode::ColonProtocol)),
        (!plain_connect).then(|| {
            let scheme: &[u8] = if protocol.is_some() && !message.is_secure() {
                b"http"
            } else {
                b"https"
            };
            line(b":scheme", scheme, HttpHeaderCode::ColonScheme)
        }),
        Some(line(
            b":authority",
            authority,
            HttpHeaderCode::ColonAuthority,
        )),
        (!plain_connect).then(|| line(b":path", path, HttpHeaderCode::ColonPath)),
    ];
    let te = headers
        .iter()
        .any(|(code, _, value)| {
            code == HttpHeaderCode::Te && value.eq_ignore_ascii_case(b"trailers")
        })
        .then(|| line(b"te", b"trailers", HttpHeaderCode::Te));
    Some(encode_fields(
        encoder,
        pseudo.into_iter().flatten().chain(te),
        headers,
        names,
        dst,
    ))
}

/// Returns the content-length of a decoded response head, which the decoder has checked.
pub(crate) fn content_length(message: &HttpMessage) -> Option<u64> {
    parse_content_length(
        message
            .headers()
            .get_single_or_empty(HttpHeaderCode::ContentLength),
    )
}

/// Encodes a trailer section into `dst` and returns its size.
pub(crate) fn encode_trailers(
    encoder: &Encoder,
    trailers: &HttpHeaders,
    names: &mut Vec<u8>,
    dst: &mut BytesMut,
) -> HttpHeaderSize {
    encode_fields(encoder, None, trailers, names, dst)
}

/// Encodes the `leading` lines, which hold the pseudo-headers, then each header that HTTP/3
/// carries, with lowercase names. Names outside the common table that hold uppercase letters are
/// lowercased into `names` first, so the second pass can borrow them.
fn encode_fields<'a>(
    encoder: &Encoder,
    leading: impl IntoIterator<Item = (FieldLine<'a>, StaticRef)>,
    headers: &'a HttpHeaders,
    names: &'a mut Vec<u8>,
    dst: &mut BytesMut,
) -> HttpHeaderSize {
    names.clear();
    for (code, name, _) in headers.iter() {
        if carried(code, name) && code == HttpHeaderCode::Other && has_uppercase(name) {
            names.extend(name.iter().map(u8::to_ascii_lowercase));
        }
    }
    let names: &'a [u8] = names;
    let mut lowered = 0;
    let lines = headers.iter().filter_map(|(code, name, value)| {
        if !carried(code, name) {
            return None;
        }
        let (name, static_ref) = if code != HttpHeaderCode::Other {
            let name = HttpCommonHeaders::name(code, HttpCommonHeaderTable::Lowercase);
            (name, QPACK_NAMES[usize::from(code.as_u8())])
        } else if has_uppercase(name) {
            let start = lowered;
            lowered += name.len();
            (&names[start..lowered], StaticRef::Unresolved)
        } else {
            (name, StaticRef::Unresolved)
        };
        Some((FieldLine::new(name, value), static_ref))
    });
    let lines = leading.into_iter().chain(lines);
    #[cfg(test)]
    let lines = lines.inspect(|(line, static_ref)| tests::record_encoded_line(line, *static_ref));
    let mut uncompressed = 0u64;
    let start = dst.len();
    encoder.encode_resolved_section(
        lines.inspect(|(line, _)| {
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

/// Returns whether HTTP/3 carries a header. It does not carry a pseudo-header that the message
/// holds as a header, `host`, which a response does not have, or a connection-specific field.
fn carried(code: HttpHeaderCode, name: &[u8]) -> bool {
    !name.is_empty()
        && !name.starts_with(b":")
        && code != HttpHeaderCode::Host
        && !connection_specific(code)
}

/// Returns whether `code` is a connection-specific field, which HTTP/3 forbids, or `te`, which
/// only the header section of a request may carry, and only as "trailers".
fn connection_specific(code: HttpHeaderCode) -> bool {
    matches!(
        code,
        HttpHeaderCode::Connection
            | HttpHeaderCode::KeepAlive
            | HttpHeaderCode::ProxyConnection
            | HttpHeaderCode::TransferEncoding
            | HttpHeaderCode::Upgrade
            | HttpHeaderCode::Te
    )
}

fn has_uppercase(name: &[u8]) -> bool {
    name.iter().any(u8::is_ascii_uppercase)
}

fn line_size(line: &FieldLine<'_>) -> u64 {
    (line.name.len() + line.value.len()) as u64 + FIELD_LINE_OVERHEAD
}

/// Returns the header code of a literal field name in a request head, or `None` if a request may
/// not carry it: a pseudo-header field that requests do not define, or a name that is not a
/// lowercase token.
fn literal_code(name: &[u8]) -> Option<HttpHeaderCode> {
    #[cfg(test)]
    tests::count(&tests::NAME_CHECKS);
    Some(match name {
        b":method" => HttpHeaderCode::ColonMethod,
        b":scheme" => HttpHeaderCode::ColonScheme,
        b":authority" => HttpHeaderCode::ColonAuthority,
        b":path" => HttpHeaderCode::ColonPath,
        b":protocol" => HttpHeaderCode::ColonProtocol,
        [b':', ..] => return None,
        _ if valid_name(name) => HttpCommonHeaders::hash(name),
        _ => return None,
    })
}

/// Returns whether `code` is a pseudo-header field's.
fn is_pseudo(code: HttpHeaderCode) -> bool {
    matches!(
        code,
        HttpHeaderCode::ColonAuthority
            | HttpHeaderCode::ColonMethod
            | HttpHeaderCode::ColonPath
            | HttpHeaderCode::ColonScheme
            | HttpHeaderCode::ColonStatus
            | HttpHeaderCode::ColonProtocol
    )
}

/// Returns whether `name` is a lowercase token, as RFC 9114 requires of field names.
fn valid_name(name: &[u8]) -> bool {
    !name.is_empty()
        && name.iter().all(|&byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"!#$%&'*+-.^_`|~".contains(&byte)
        })
}

/// Returns whether a line passes the checks of a regular field once its name, if a literal, has
/// passed its own and has the header code `code`: the name is not a pseudo-header field's, and the
/// value is valid, or passed before when `checked`.
fn regular_value(code: HttpHeaderCode, value: &[u8], checked: bool) -> bool {
    !is_pseudo(code) && (checked || valid_value(value))
}

/// A byte that field content may hold (RFC 9110): HTAB, or 0x20 and above except 0x7f.
const FIELD_CONTENT: u8 = 1 << 0;
/// A byte that an origin-form `:path` may hold: above 0x20, not 0x7f and not `#`.
const PATH_BYTE: u8 = 1 << 1;
/// A byte of a registered name outside percent-encoding: unreserved or a sub-delim (RFC 3986).
const REG_NAME: u8 = 1 << 2;
const DIGIT: u8 = 1 << 3;

/// The classes of each byte.
const BYTE_CLASSES: [u8; 256] = {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let byte = index as u8;
        if byte == b'\t' || (byte >= 0x20 && byte != 0x7f) {
            table[index] |= FIELD_CONTENT;
        }
        if byte > 0x20 && byte != 0x7f && byte != b'#' {
            table[index] |= PATH_BYTE;
        }
        if byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'.'
                    | b'_'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
            )
        {
            table[index] |= REG_NAME;
        }
        if byte.is_ascii_digit() {
            table[index] |= DIGIT;
        }
        index += 1;
    }
    table
};

/// Returns whether `value` follows the field-content rule of RFC 9110: it does not contain a
/// control character other than HTAB, or start or end with SP or HTAB.
fn valid_value(value: &[u8]) -> bool {
    #[cfg(test)]
    tests::count(&tests::VALUE_CHECKS);
    // A fold without an early exit, so that the loop does not branch on each byte.
    let content = value.iter().fold(FIELD_CONTENT, |classes, &byte| {
        classes & BYTE_CLASSES[usize::from(byte)]
    });
    let inner = |byte: Option<&u8>| !matches!(byte, Some(b' ' | b'\t'));
    content != 0 && inner(value.first()) && inner(value.last())
}

fn add_field(headers: &mut HttpHeaders, name: &[u8], value: &[u8]) {
    match HttpCommonHeaders::hash(name) {
        HttpHeaderCode::Other => headers.add_uncommon(name, value),
        code => headers.add(code, value),
    }
}

/// The kind of scheme a request names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Scheme {
    /// `http` or `https`, whose URIs have a mandatory authority.
    Http,
    Other,
}

/// The methods with their own request-target rules.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Method {
    /// Names only an authority (RFC 9114).
    Connect,
    /// May use the asterisk form (RFC 9110).
    Options,
    Head,
    Other,
}

/// The form of a request's `:path`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Path {
    Empty,
    Asterisk,
    /// A path-absolute with an optional query.
    Origin,
}

/// The state of a request head while its field lines arrive.
struct RequestBuilder {
    message: Box<HttpMessage>,
    max_size: u64,
    size: u64,
    method: Option<Method>,
    scheme: Option<Scheme>,
    path: Option<Path>,
    /// The length of an origin-form `:path` up to its first `?`.
    path_len: usize,
    authority: Option<bool>,
    /// The parts of the authority in `:authority`, or else in `host`, checked when it arrived.
    /// Without either, those of an empty authority.
    authority_parts: Authority,
    /// Whether a `host` header arrived.
    host: bool,
    regular: bool,
    content_length: Option<u64>,
    malformed: bool,
    connect: ConnectForms,
    /// Whether a `:protocol` arrived.
    protocol: bool,
}

impl RequestBuilder {
    fn new(max_size: u64, start_time: Instant, connect: ConnectForms) -> Self {
        Self {
            message: Box::new(HttpMessage::with_start_time(start_time)),
            max_size,
            size: 0,
            method: None,
            scheme: None,
            path: None,
            path_len: 0,
            authority: None,
            authority_parts: Authority::default(),
            host: false,
            regular: false,
            content_length: None,
            malformed: false,
            connect,
            protocol: false,
        }
    }

    /// Applies one field line, given the static table entry of its name or of its name and value,
    /// and whether the line already passed the checks of a regular field. Returns whether it
    /// passed them. After the first error the rest are only decoded, so that QPACK errors still
    /// surface.
    fn field(&mut self, line: FieldLine<'_>, static_ref: StaticRef, checked: bool) -> bool {
        if self.malformed {
            return false;
        }
        self.size = self.size.saturating_add(line_size(&line));
        let (name, value) = (line.name, line.value);
        let mut passed = false;
        let ok = self.size <= self.max_size
            && match static_ref {
                // The static table's names are lowercase tokens and its values are valid.
                StaticRef::Entry(index) => self.entry(index, name, value),
                // A pseudo-header value is checked only by its own grammar, which accepts only
                // field values.
                StaticRef::Name(index) => {
                    let code = STATIC_CODES[usize::from(index)];
                    passed = regular_value(code, value, checked);
                    (is_pseudo(code) || passed) && self.coded(code, name, value)
                }
                StaticRef::Unresolved | StaticRef::Unlisted => {
                    let code = if checked {
                        Some(HttpCommonHeaders::hash(name))
                    } else {
                        literal_code(name)
                    };
                    code.is_some_and(|code| {
                        passed = regular_value(code, value, checked);
                        (is_pseudo(code) || passed) && self.coded(code, name, value)
                    })
                }
            };
        self.malformed = !ok;
        passed
    }

    /// Applies the static table entry at `index`. A `:method` or `:scheme` entry sets the method or
    /// scheme by its index, without parsing the value.
    fn entry(&mut self, index: u8, name: &[u8], value: &[u8]) -> bool {
        match index {
            15..=21 if !self.regular && self.method.is_none() => {
                self.set_method(MethodToken::from(STATIC_METHODS[usize::from(index - 15)]))
            }
            22 | 23 if !self.regular && self.scheme.is_none() => self.set_scheme(index == 23, true),
            _ => self.coded(STATIC_CODES[usize::from(index)], name, value),
        }
    }

    /// Applies a line whose name has the header code `code`.
    fn coded(&mut self, code: HttpHeaderCode, name: &[u8], value: &[u8]) -> bool {
        if is_pseudo(code) {
            self.pseudo(code, value)
        } else {
            self.regular(code, name, value)
        }
    }

    fn pseudo(&mut self, code: HttpHeaderCode, value: &[u8]) -> bool {
        if self.regular {
            return false;
        }
        match code {
            HttpHeaderCode::ColonMethod if self.method.is_none() => {
                // Methods are case-sensitive (RFC 9110): the token is kept as sent, and only the
                // exact spellings are CONNECT and OPTIONS.
                MethodToken::from_exact_token(value).is_some_and(|method| self.set_method(method))
            }
            HttpHeaderCode::ColonScheme if self.scheme.is_none() => {
                if !valid_scheme(value) {
                    return false;
                }
                // Schemes are case-insensitive (RFC 3986).
                let secure = value.eq_ignore_ascii_case(b"https");
                self.set_scheme(secure, secure || value.eq_ignore_ascii_case(b"http"))
            }
            HttpHeaderCode::ColonAuthority if self.authority.is_none() => {
                self.authority = Some(value.is_empty());
                if !value.is_empty() {
                    let Some(parts) = check_authority(value) else {
                        return false;
                    };
                    self.authority_parts = parts;
                    self.message
                        .headers_mut()
                        .add_verbatim(HttpHeaderCode::Host, value);
                }
                true
            }
            HttpHeaderCode::ColonPath if self.path.is_none() => {
                let path = match value {
                    b"" => Path::Empty,
                    b"*" => Path::Asterisk,
                    // RFC 9114 requires the path and query of the target URI, so another form,
                    // a fragment or whitespace is malformed.
                    [b'/', ..] => {
                        let Some(path_len) = check_path(value) else {
                            return false;
                        };
                        self.path_len = path_len;
                        Path::Origin
                    }
                    _ => return false,
                };
                self.path = Some(path);
                match path {
                    Path::Empty => true,
                    // Not origin-form: the URL parser reads `*` as an authority with an empty path.
                    Path::Asterisk => self.message.set_url(value, false).is_ok(),
                    Path::Origin => {
                        let query = (self.path_len < value.len()).then_some(self.path_len);
                        self.message.set_origin_form_target(value, query).is_ok()
                    }
                }
            }
            HttpHeaderCode::ColonProtocol if self.connect.extended && !self.protocol => {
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

    fn set_method(&mut self, method: MethodToken) -> bool {
        self.method = Some(match method.recognized() {
            Some(HttpMethod::Connect) => Method::Connect,
            Some(HttpMethod::Options) => Method::Options,
            Some(HttpMethod::Head) => Method::Head,
            _ => Method::Other,
        });
        self.message.set_method(method).is_ok()
    }

    /// Records the scheme: `https` when `secure`, and `http` or `https` when `http`.
    fn set_scheme(&mut self, secure: bool, http: bool) -> bool {
        if secure {
            self.message.set_secure(true);
        }
        self.scheme = Some(if http { Scheme::Http } else { Scheme::Other });
        true
    }

    fn regular(&mut self, code: HttpHeaderCode, name: &[u8], value: &[u8]) -> bool {
        self.regular = true;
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
                let Some(parts) = check_authority(value) else {
                    return false;
                };
                self.authority_parts = parts;
                self.host = true;
            }
            _ => {}
        }
        // A valid value does not start or end with whitespace, so trimming would not change it.
        if code == HttpHeaderCode::Other {
            self.message
                .headers_mut()
                .add_uncommon_verbatim(name, value);
        } else {
            self.message.headers_mut().add_verbatim(code, value);
        }
        true
    }

    fn finish(mut self, encoded_len: usize) -> Result<RequestHead, FieldError> {
        if self.malformed {
            return Err(FieldError::Malformed);
        }
        let authority = self.authority_parts;
        debug_assert_eq!(
            Some(authority),
            parse_authority(
                self.message
                    .headers()
                    .get_single_or_empty(HttpHeaderCode::Host)
            ),
            "a finished request head holds at most one Host value, and it is the authority that \
             was checked when it arrived"
        );
        // RFC 9110 and RFC 9114 require the authority of an http or https URI, or of CONNECT, to
        // have a host and to omit userinfo.
        let named = authority.host && !authority.userinfo;
        let complete = match (self.method, self.scheme, self.path) {
            // Extended CONNECT names a target URI, whose authority need not carry a port
            // (RFC 9220).
            (Some(Method::Connect), Some(Scheme::Http), Some(Path::Origin)) if self.protocol => {
                self.authority == Some(false) && named
            }
            // CONNECT names only an authority, with the host and port (RFC 9114). The lenient
            // form adds an http or https scheme and an origin-form path to that authority.
            (Some(Method::Connect), scheme, path) if !self.protocol => {
                let form = match (scheme, path) {
                    (None, None) => true,
                    (Some(Scheme::Http), Some(Path::Origin)) => self.connect.scheme_and_path,
                    _ => false,
                };
                form && self.authority == Some(false) && named && authority.port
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
            headers.set_boxed(HttpHeaderCode::Cookie, cookie);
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

/// The state of a response head while its field lines arrive.
struct ResponseBuilder {
    message: Box<HttpMessage>,
    max_size: u64,
    size: u64,
    status: Option<u16>,
    regular: bool,
    content_length: Option<u64>,
    malformed: bool,
    connect: bool,
}

impl ResponseBuilder {
    fn new(max_size: u64, start_time: Instant, connect: bool) -> Self {
        Self {
            message: Box::new(HttpMessage::with_start_time(start_time)),
            max_size,
            size: 0,
            status: None,
            regular: false,
            content_length: None,
            malformed: false,
            connect,
        }
    }

    /// Applies one field line, given the static table entry of its name or of its name and value,
    /// and whether the line already passed the checks of a regular field. Returns whether it
    /// passed them. After the first error the rest are only decoded, so that QPACK errors still
    /// surface.
    fn field(&mut self, line: FieldLine<'_>, static_ref: StaticRef, checked: bool) -> bool {
        if self.malformed {
            return false;
        }
        self.size = self.size.saturating_add(line_size(&line));
        let (name, value) = (line.name, line.value);
        let mut passed = false;
        let ok = self.size <= self.max_size
            && match static_ref {
                // The static table's names are lowercase tokens and its values are valid.
                StaticRef::Entry(index) => {
                    self.coded(STATIC_CODES[usize::from(index)], name, value)
                }
                StaticRef::Name(index) => {
                    let code = STATIC_CODES[usize::from(index)];
                    passed = regular_value(code, value, checked);
                    (is_pseudo(code) || passed) && self.coded(code, name, value)
                }
                StaticRef::Unresolved | StaticRef::Unlisted => {
                    let code = match name {
                        _ if checked => Some(HttpCommonHeaders::hash(name)),
                        b":status" => Some(HttpHeaderCode::ColonStatus),
                        [b':', ..] => None,
                        _ if valid_name(name) => Some(HttpCommonHeaders::hash(name)),
                        _ => None,
                    };
                    code.is_some_and(|code| {
                        passed = regular_value(code, value, checked);
                        (is_pseudo(code) || passed) && self.coded(code, name, value)
                    })
                }
            };
        self.malformed = !ok;
        passed
    }

    /// Applies a line whose name has the header code `code`.
    fn coded(&mut self, code: HttpHeaderCode, name: &[u8], value: &[u8]) -> bool {
        if is_pseudo(code) {
            // A response has one pseudo-header field, `:status`, before every other field.
            return code == HttpHeaderCode::ColonStatus
                && !self.regular
                && self.status.is_none()
                && self.set_status(value);
        }
        self.regular = true;
        if connection_specific(code) {
            return false;
        }
        if code == HttpHeaderCode::ContentLength {
            // A status that a valid head carries has already arrived, since pseudo-headers
            // come first. This line has counted toward the field-section size and has passed
            // the field-content checks, so only the length itself drops here.
            if self.connect
                && self
                    .status
                    .is_some_and(|status| (200..300).contains(&status))
            {
                return true;
            }
            let Some(length) = parse_content_length(value) else {
                return false;
            };
            match self.content_length.replace(length) {
                Some(previous) if previous != length => return false,
                Some(_) => return true,
                None => {}
            }
        }
        if code == HttpHeaderCode::Other {
            self.message
                .headers_mut()
                .add_uncommon_verbatim(name, value);
        } else {
            self.message.headers_mut().add_verbatim(code, value);
        }
        true
    }

    /// Sets a status of three digits, from 100 to 999 but not 101, which HTTP/3 does not support.
    fn set_status(&mut self, value: &[u8]) -> bool {
        let &[
            hundreds @ b'1'..=b'9',
            tens @ b'0'..=b'9',
            ones @ b'0'..=b'9',
        ] = value
        else {
            return false;
        };
        let status = [hundreds, tens, ones]
            .iter()
            .fold(0, |status, &digit| status * 10 + u16::from(digit - b'0'));
        if status == 101 || self.message.set_status_code(status).is_err() {
            return false;
        }
        self.status = Some(status);
        true
    }

    fn finish(mut self, encoded_len: usize) -> Result<Box<HttpMessage>, FieldError> {
        if self.malformed || self.status.is_none() {
            return Err(FieldError::Malformed);
        }
        self.message.set_http_version(1, 1);
        self.message.set_advanced_protocol_string(b"h3");
        let encoded = u32::try_from(encoded_len).unwrap_or(u32::MAX);
        self.message.set_ingress_header_size(HttpHeaderSize {
            compressed: encoded,
            uncompressed: u32::try_from(self.size).unwrap_or(u32::MAX),
            compressed_block: encoded,
        });
        Ok(self.message)
    }
}

/// The parts that a valid URI authority has. The default is an empty authority's.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Authority {
    userinfo: bool,
    /// Whether the host is not empty.
    host: bool,
    /// Whether a port that is not empty follows the host.
    port: bool,
}

/// Checks a request's raw authority, as [`parse_authority`] does, in one pass over a registered
/// name and an optional port, and through [`parse_authority`] for any other form.
fn check_authority(value: &[u8]) -> Option<Authority> {
    #[cfg(test)]
    tests::count(&tests::AUTHORITY_CHECKS);
    // Whether every byte is a registered-name byte or `:`, whether every byte after the first `:`
    // is a digit, and whether any byte follows it. The pass does not stop early, because only the
    // whole value tells a port from a userinfo: `u:pw@h` has an `@` after its `:`.
    let mut plain = true;
    let mut after_colon = false;
    let mut port_digits = true;
    let mut port = false;
    for &byte in value {
        let classes = BYTE_CLASSES[usize::from(byte)];
        plain &= (classes & REG_NAME != 0) | (byte == b':');
        port_digits &= !after_colon | (classes & DIGIT != 0);
        port |= after_colon;
        after_colon |= byte == b':';
    }
    // A userinfo, an IP literal, a percent-encoded octet or a byte that an authority may not hold.
    if !plain {
        return parse_authority(value);
    }
    port_digits.then_some(Authority {
        userinfo: false,
        host: value.first().is_some_and(|&byte| byte != b':'),
        port,
    })
}

/// Parses a URI authority (RFC 3986), which may be empty: an optional userinfo, a host that is an
/// IP literal in brackets or a registered name, and an optional port. `None` if `value` is not one.
fn parse_authority(value: &[u8]) -> Option<Authority> {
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

/// Returns whether `literal`, the text inside an IP literal's brackets, is an IPv6 address or an
/// IPvFuture.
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

/// Returns whether `value` holds only unreserved characters, sub-delims, percent-encoded octets
/// and the `extra` bytes (RFC 3986).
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

/// Returns whether `value` is a token (RFC 9110): one or more `tchar` bytes.
fn valid_token(value: &[u8]) -> bool {
    !value.is_empty()
        && value
            .iter()
            .all(|&byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
}

/// Returns whether `value` is a URI scheme (RFC 3986): a letter, then letters, digits, `+`, `-`
/// and `.`.
fn valid_scheme(value: &[u8]) -> bool {
    value.first().is_some_and(u8::is_ascii_alphabetic)
        && value
            .iter()
            .all(|&byte| byte.is_ascii_alphanumeric() || b"+-.".contains(&byte))
}

/// Returns the length of the path part of an origin-form `:path`: the index of its first `?`, or
/// its length without one. `None` if a byte may not appear in such a target.
fn check_path(value: &[u8]) -> Option<usize> {
    let mut classes = PATH_BYTE;
    let mut path_len = value.len();
    // Backwards, so that the last `?` seen is the first.
    for (index, &byte) in value.iter().enumerate().rev() {
        classes &= BYTE_CLASSES[usize::from(byte)];
        if byte == b'?' {
            path_len = index;
        }
    }
    (classes != 0).then_some(path_len)
}

/// Parses a `content-length` value: decimal digits that fit a `u64`.
fn parse_content_length(value: &[u8]) -> Option<u64> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    value.iter().try_fold(0u64, |length, &digit| {
        length.checked_mul(10)?.checked_add(u64::from(digit - b'0'))
    })
}

#[cfg(test)]
#[path = "../tests/fields.rs"]
mod tests;
