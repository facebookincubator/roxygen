# Changelog

Notable changes to Roxygen are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Roxygen is before
1.0, so a minor release may break its APIs, as 0.2.0 does.

## Unreleased

### Added

- `ferroxygen_h3_codec`: the HTTP/3 framing of `roxygen_h3::codec` as its own
  crate, which depends only on `bytes`. `roxygen_h3::codec` re-exports it, and
  its `varint` module is now public.
- `ferroxygen_core_types`: the message, header, method, URL, priority, error,
  stream ID and flow-control modules of `roxygen_core` as their own crate,
  which depends only on `thiserror`. `roxygen_core` re-exports each module
  under its old name.

### Changed

- `ferroxygen_codec` and `ferroxygen_http2` depend on `ferroxygen_core_types`
  and `ferroxygen_bufqueue` instead of `ferroxygen_core`, so they do not
  depend on tokio or the Roxygen runtime. Their APIs are unchanged.
- `ferroxygen_h3`, and the `http3` features of `ferroxygen_server` and
  `ferroxygen_client`, turn on the new `rustls` feature of the mvfstr crates
  they use, since their HTTP/3 runs its handshakes on rustls.

## 0.2.0

Every HTTP/1.1 and HTTP/2 surface runs the owned drivers. This release
removes the classic session driver and the client built on it, so it breaks
the API: session statistics, general session lifecycle observers, HTTP/2
server push, two-stream HTTP/1.1 pipelining, the handler response proposer,
byte-event-capable custom transports, egress read-ahead and buffer timeout,
custom session connectors, idle-session observers, session detach and
insert, and synchronous introspection are gone, and HTTP/1.1 byte events
stay cancelled. `ByteStreamTransport` no longer requires capability or
registration methods, since the drivers handle registrations themselves, and
`PoolError::OwnershipCapacity` is gone with the insert path that produced it.
`PoolError::NativeConfigurationOnly` is gone too, and the new
`PoolError::InvalidSessionParams` covers session parameters that no driver a
cache can dial would honor, which today means enabled PING probes with a zero
timeout.
A pool's maximum session age is set at construction through
`PoolParams::max_age`; the dynamic `set_max_age` setter doesn't carry over.
Five more dynamic controls don't carry over either: a session's
`set_max_concurrent_outgoing_streams`, and a pool's `set_reload_callback`,
`set_session_params`, `set_connection_params` and `set_pooling_enabled`. The
outgoing stream limit is set at construction through
`SessionParams::max_concurrent_outgoing_streams`, a pool takes its session
and connection parameters when it is created, and the connection cache still
sets both for the pools it creates from then on. `set_max_connections(0)`
still disables reuse, but it overwrites the pool's limit with one connection,
so it can't restore the earlier limit when pooling resumes; call
`set_max_connections` with the limit you want.
`HttpConnector::happy_eyeballs_connect` and
`ClientConnectionCache::with_default_limit` are gone too, as are the pool's
`describe`, `is_secure`, `has_available_sessions` and `has_idle_sessions`.
The CONNECT response head, the tunnel abort, the HTTP/2 PING
probes and the request-progress check move out of their `experimental`
modules into the modules that own them.

## 0.1.0

The first public version of Roxygen:

- HTTP/1.1 and HTTP/2 client and server, with worker-local connections.
- An HTTP/1 parser generated from llhttp 9.4.4, and native HTTP/2 framing,
  HPACK and flow control.
- TCP and rustls-based TLS transports, byte events, and `MSG_ZEROCOPY` sends on
  Linux.
- Adapters for the `http`, `http-body` and Tower crates.
- HTTP CONNECT tunnels, and a curl-like command-line client.

### Changed

- TLS uses the aws-lc-rs crypto provider by default instead of ring, and offers
  the post-quantum X25519MLKEM768 key exchange first. Every crate that reaches
  Roxygen's TLS has `aws-lc-rs` and `ring` features. With
  `default-features = false` and `ring`, Roxygen uses ring and does not build
  aws-lc-rs.
