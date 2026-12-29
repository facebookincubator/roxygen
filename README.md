# Roxygen

[![CI](https://github.com/facebookincubator/roxygen/actions/workflows/ci.yml/badge.svg)](https://github.com/facebookincubator/roxygen/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)][license]

Roxygen is an HTTP/1.1 and HTTP/2 client and server library for Rust. On Linux,
its server can also serve [HTTP/3](#http3), and its owned client can dial
it. It brings the design of
[Proxygen](https://github.com/facebook/proxygen), Meta's C++ HTTP library, to
Rust: every connection belongs to one worker thread, and a request or response
is a stream of header and body events that the connection pulls when it is
ready for more.

Roxygen is under active development, and its APIs will change before 1.0.

## Why Roxygen

- **Thread-per-core connections.** A worker is an OS thread that owns its
  connections, codecs, timers and handlers. That state does not move between
  threads, so handlers and body sources do not need to be `Send` or `Sync`.
  Other threads, including your own Tokio runtime, reach a worker through a
  cloneable `WorkerHandle`.
- **Its own protocol stack.** The HTTP/1 parser is Rust generated from
  [llhttp](https://github.com/nodejs/llhttp), the parser that Node.js uses.
  HTTP/2, HPACK, flow control and stream priorities are implemented here, and
  TLS uses [rustls](https://github.com/rustls/rustls).
- **Pull-based streaming.** A connection pulls more of a body only when it can
  send it, so a slow peer pauses the producer instead of growing a buffer.
- **One future per connection.** The client and the server run the same owned
  drivers, which poll a connection's codec, handlers and bodies from a single
  future, without a task per request. See [Session drivers](#session-drivers).
- **Few copies.** Bodies are queues of shared `bytes::Bytes` segments, so
  forwarding, splitting and trimming a body do not copy it. On Linux the TCP
  transport can send with `MSG_ZEROCOPY`.
- **Byte events on HTTP/2.** A sender can register a callback for when a
  given byte reaches the transport and when the kernel accepts the write that
  carries it.
- **Works with the ecosystem.** Optional adapters convert to and from the
  [`http`](https://docs.rs/http) and [`http-body`](https://docs.rs/http-body)
  types, serve a Tower service such as an Axum router, and provide a Tower
  client.

## Performance

Roxygen is in the top 3 on the HTTP/2 profiles of
[HttpArena](https://github.com/MDA2AV/HttpArena). An `HttpServer` on the owned
HTTP/2 driver serves:

| Profile | Requests per second |
| --- | --- |
| `baseline-h2`: query parsing over TLS | 16.4M |
| `baseline-h2c`: query parsing over cleartext HTTP/2 | 16.6M |
| `static-h2`: static files over TLS | 2.1M |

The server ran on 64 CPUs of an AMD EPYC 9004 machine, with h2load on 64
others. Each request costs the server about 2.3 µs of CPU.

## Example

A server that answers every request with a fixed body:

```toml
[dependencies]
ferroxygen_core = "0.2"
ferroxygen_server = "0.2"
tokio = { version = "1", features = ["rt", "signal"] }
```

```rust,no_run
use std::rc::Rc;
use std::sync::Arc;

use roxygen_core::buf_queue::BufQueue;
use roxygen_core::error::{HttpError, HttpErrorCode};
use roxygen_core::fixed_source::HttpFixedSource;
use roxygen_core::handler::{
    HandlerSessionContext, HttpHandler, HttpHandlerRef, LocalHandlerFuture,
};
use roxygen_core::source::HttpSource;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_server::server::{HandlerFactory, HttpServer, ServerConfig};

struct Hello;

impl HttpHandler for Hello {
    fn handle_request(
        &self,
        _context: HandlerSessionContext,
        mut request: HttpSourceHolder,
    ) -> LocalHandlerFuture {
        Box::pin(async move {
            request.read_header_event().await?;
            let body = b"Hello, world!\n".to_vec();
            let body = BufQueue::from_vec(body, usize::MAX).map_err(internal)?;
            let response =
                HttpFixedSource::make_fixed_response(200, Some(body)).map_err(internal)?;
            Ok(HttpSourceHolder::new(Box::new(response)))
        })
    }
}

fn internal(error: impl std::fmt::Display) -> HttpError {
    HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, error.to_string())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = ServerConfig {
        // Ctrl-C is handled below.
        shutdown_on_signals: Vec::new(),
        ..ServerConfig::default()
    };
    config.socket.bind_addresses = vec!["127.0.0.1:3000".parse()?];
    // Each worker thread builds its own handler, which stays on that thread.
    let handlers: HandlerFactory = Arc::new(|_worker| Rc::new(Hello) as HttpHandlerRef);
    let server = HttpServer::start(config, handlers, None)?;

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(tokio::signal::ctrl_c())?;
    server.drain();
    server.wait_for_stop()?;
    Ok(())
}
```

## Session drivers

`HttpServer` serves HTTP/1.1 and HTTP/2 on the owned drivers
(`roxygen_session::owned_h1` and `owned_h2`). Each connection runs as one
future, which polls the codec, the handlers and the body sources in place
and does not spawn a task for each request. The drivers apply the session
timeouts, and an `HttpHandler` runs on them unchanged.

The server adapts each `HttpHandler` to the drivers' `OwnedApplication` trait,
so each request still has a boxed handler future and boxed request and
response sources. A handler that implements `HttpHandler::respond_now` can
answer a request without a body synchronously with a whole `FixedResponse`,
which skips the request source, the handler future and the response source. An
application that implements `OwnedApplication` itself exchanges header and
body events with the driver directly, through `HttpServer::start_owned`.

The client's simple request API, `HttpClient`, runs on the owned drivers,
and `roxygen_client::owned` provides `OwnedClientSession`, a pool,
`OwnedHttpSessionPool`, and a connection cache, `OwnedClientConnectionCache`:
you reserve a slot, submit a request head and body or a whole request
source, and read the response from the `HttpResponseSource` that the
submission returns. See [`examples/owned_client.rs`][owned-client].
CONNECT tunnels, explicit sends, the curl client and the Tower client run on
the owned drivers.

Current limits of the drivers:

- The HTTP/1.1 drivers cancel byte events instead of firing them.
- The server does not record session statistics or support general session
  lifecycle observers; `ServerConfig::lifecycle_observer` observes each
  connection's acceptance, handshake and close.
- Owned client sessions do not support lifecycle observers or session
  statistics; an upstream observer carries the events a relay needs, and
  HTTP/2 sessions run PING probes and refuse server push. Dropping every
  handle does not close a session, so call `close_when_idle`.

## More examples

The [`examples`][examples-dir] directory has complete programs. Run one with
`cargo run --bin <name>`.

| Example | What it shows |
| --- | --- |
| [`hello_server`][hello-server] | The handler API, over HTTP/1.1 or HTTP/2 with prior knowledge |
| [`streaming_server`][streaming-server] | A streamed response, and echoing a request body as it arrives |
| [`tls_server`][tls-server] | HTTPS with ALPN choosing HTTP/2 or HTTP/1.1 |
| [`client_get`][client-get] | Fetching a URL with the client |
| [`owned_client`][owned-client] | Fetching a URL with the owned client session |
| [`axum_router`][axum-router] | An Axum router served by Roxygen through the Tower adapter |

The [`curl`][curl-dir] crate is a larger client: a command-line tool that accepts a
subset of curl's options.

```sh
cargo run --bin ferroxygen_curl -- -sS -L https://example.com/
```

`cargo install ferroxygen_curl` installs it from crates.io.

## Crates

Cargo packages are named `ferroxygen_*`, and the libraries they contain are
named `roxygen_*`. Your `Cargo.toml` names the package and your code names the
library: depend on `ferroxygen_server` and write `use roxygen_server::...`.

| Package | Contents |
| --- | --- |
| `ferroxygen_core` | The source, filter and handler traits, with re-exports of the `ferroxygen_core_types` modules and of `BufQueue` |
| `ferroxygen_core_types` | Messages, headers, methods, URLs, priorities and errors, with no runtime dependency, which `ferroxygen_core` re-exports |
| `ferroxygen_bufqueue` | `BufQueue`, the queue of shared byte segments that holds bodies, which `ferroxygen_core` re-exports |
| `ferroxygen_runtime` | Worker threads and their handles, timers, cancellation and task groups |
| `ferroxygen_codec`, `ferroxygen_http2` | The codec interface and the HTTP/2 codec, including HPACK, with no runtime dependency |
| `ferroxygen_http1` | The HTTP/1.x codec, which depends on `ferroxygen_core` and the runtime |
| `ferroxygen_huffman` | The Huffman code of HPACK and QPACK, shared by the HTTP/2 and HTTP/3 codecs |
| `ferroxygen_qpack` | QPACK field compression for HTTP/3, with the static table, Huffman coding and a decoder dynamic table |
| `ferroxygen_h3_codec` | HTTP/3 framing for any QUIC transport: frames, SETTINGS, unidirectional stream headers, error codes and variable-length integers, with no runtime dependency |
| `ferroxygen_transport` | TCP and TLS byte streams, byte events, and adoption of connections you established |
| `ferroxygen_session` | The owned HTTP/1.1 and HTTP/2 drivers, for servers and clients |
| `ferroxygen_h3` | HTTP/3 sessions and client: on Linux, an HTTP/3 server session over mvfstr that hosts Roxygen's owned applications, and an experimental owned HTTP/3 client. `roxygen_h3::codec` re-exports `ferroxygen_h3_codec` |
| `ferroxygen_client` | The owned client, its connection pool and a simple request API, which dials HTTP/3 on Linux with the `http3` feature |
| `ferroxygen_server` | A multi-worker server with TLS, graceful drain and `100-continue`, and HTTP/3 on Linux with the `http3` feature |
| `ferroxygen_connect` | HTTP CONNECT tunnels over a client session |
| `ferroxygen_http_adapter` | Conversions to and from the `http` crate's types |
| `ferroxygen_hyper_adapter` | `http_body::Body` implementations over Roxygen bodies, and the reverse |
| `ferroxygen_tower_adapter` | Serve a Tower service on Roxygen, or use Roxygen as a Tower client |
| `ferroxygen_explicit` | Experimental HTTP/1.1 client for applications that dial their own connections |
| `ferroxygen_connect_client` | Experimental pool of CONNECT tunnels over HTTP/2 |

## Building

Roxygen builds with stable Rust. CI builds and tests it with Rust 1.98.1 on
Linux and macOS; Linux is the primary platform.

```sh
cargo build --workspace --all-targets
cargo test --workspace
cargo doc --workspace --no-deps --open
```

The runtime's `observability` feature reports task spans to the `tracing` crate:

```sh
cargo test --workspace --features ferroxygen_runtime/observability
```

`Cargo.lock` tracks the versions used by Meta's internal build, so Cargo may
refresh registry checksums on the first build.

## HTTP/3

`HttpServer` can serve HTTP/3 on Linux, over [mvfstr][mvfstr], a QUIC
implementation in Rust that runs on Roxygen's runtime. Turn on the `http3`
feature of `ferroxygen_server`, which is off by default, and give the server a
QUIC listener:

```rust
use roxygen_server::{QuicListenerConfig, QuicTls};

// `chain` is a `Vec<CertificateDer<'static>>` and `key` a `PrivateKeyDer<'static>`.
config.quic = Some(QuicListenerConfig::new(QuicTls::Certificate { chain, key }));
```

Unless it is given addresses of its own, the listener binds UDP on the
addresses of the TCP listeners, so HTTP/3 answers on the same port numbers.
Each worker serves the QUIC connections of its own sockets with the
`HttpHandler` that serves its TCP connections, or with an owned application's
`attach_http3`. The server does not add an `Alt-Svc` header that advertises
HTTP/3, but a handler can add one to its responses.

`ferroxygen_client`'s owned client dials HTTP/3 on Linux with its
`http3` feature, which is off by default: `OwnedClientSession::connect_http3`
opens a session from a client endpoint of `ferroxygen_h3`.

Current limits of HTTP/3:

- The HTTP/3 client is experimental. The connection pool and the simple
  request API do not dial HTTP/3; only `OwnedClientSession::connect_http3`
  does.
- QPACK does not use a dynamic table in either direction.
- The server does not push, and it does not support WebTransport. Extended
  CONNECT (RFC 9220) and HTTP datagrams are off unless
  `H3ApplicationBuilder::enable_extended_connect`, `enable_datagrams` or
  `webtransport` turns them on.
- Some server features apply to TCP connections only, such as `AcceptStats`,
  TLS credential reloads and the session timeouts. The documentation of the
  server's `quic` module lists them.
- QUIC has the [limits of mvfstr][mvfstr-limits]. For example, 0-RTT is not
  supported.

On Linux, `ferroxygen_h3` and the `http3` features build mvfstr's crates, which
Cargo takes from mvfst's GitHub repository. The server's and the client's
HTTP/3 tests run only with their feature on:

```sh
cargo test --workspace --features ferroxygen_server/http3
cargo test -p ferroxygen_client --features http3
```

## TLS crypto provider

Roxygen's TLS runs on rustls with the
[aws-lc-rs](https://github.com/aws/aws-lc-rs) crypto provider by default. To
use [ring](https://github.com/briansmith/ring) instead, turn off the default
features of every Roxygen crate you depend on and turn on `ring`:

```toml
[dependencies]
ferroxygen_server = { version = "0.2", default-features = false, features = ["ring"] }
```

Roxygen uses aws-lc-rs whenever its feature is on, even if `ring` is on too,
and a build with only `ring` on does not compile aws-lc-rs. Post-quantum key
exchange, X25519MLKEM768, is offered first with aws-lc-rs and is not available
with ring. TLS options that are given a provider, or a process-default provider
installed with rustls, use that provider instead.

To build and test the workspace with ring, HTTP/3 included:

```sh
cargo test --workspace --no-default-features --features ring,ferroxygen_server/http3
```

## Contributing

See [CONTRIBUTING.md][contributing]. Roxygen is developed in Meta's internal
repository and exported here; pull requests are imported and land there first.
Report security issues as described in [SECURITY.md][security]. Everyone
taking part in the project is expected to follow the
[code of conduct][code-of-conduct].

## License

Roxygen is licensed under the [MIT license][license]. The HTTP/1 parser is
derived from llhttp, which is also MIT licensed.

[axum-router]: https://github.com/facebookincubator/roxygen/blob/main/examples/axum_router.rs
[client-get]: https://github.com/facebookincubator/roxygen/blob/main/examples/client_get.rs
[code-of-conduct]: https://github.com/facebookincubator/roxygen/blob/main/CODE_OF_CONDUCT.md
[contributing]: https://github.com/facebookincubator/roxygen/blob/main/CONTRIBUTING.md
[curl-dir]: https://github.com/facebookincubator/roxygen/tree/main/curl
[examples-dir]: https://github.com/facebookincubator/roxygen/tree/main/examples
[hello-server]: https://github.com/facebookincubator/roxygen/blob/main/examples/hello_server.rs
[license]: https://github.com/facebookincubator/roxygen/blob/main/LICENSE
[mvfstr]: https://github.com/meta/mvfst/tree/main/mvfstr
[mvfstr-limits]: https://github.com/meta/mvfst/tree/main/mvfstr#current-limits
[owned-client]: https://github.com/facebookincubator/roxygen/blob/main/examples/owned_client.rs
[security]: https://github.com/facebookincubator/roxygen/blob/main/SECURITY.md
[streaming-server]: https://github.com/facebookincubator/roxygen/blob/main/examples/streaming_server.rs
[tls-server]: https://github.com/facebookincubator/roxygen/blob/main/examples/tls_server.rs
