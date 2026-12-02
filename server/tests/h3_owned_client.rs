/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The owned HTTP/3 client of `roxygen_h3::client` against `HttpServer`'s QUIC listener, over
//! loopback.

use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::mpsc;

use mvfstr_proto::ClientConfig;
use mvfstr_tls::ServerVerification;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEventKind;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::headers::HttpHeaderCode;
use roxygen_core::message::HttpMessage;
use roxygen_core::stream_source::HttpIngressBody;
use roxygen_h3::client::H3ClientEndpoint;
use roxygen_h3::client::H3ClientSettings;
use roxygen_h3::client::OwnedH3UpstreamHandle;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::tokio_host::ManagedWorker;
use roxygen_session::experimental::OwnedRequestProgressExt;
use roxygen_transport::tls::builtin_crypto_provider;
use rustls::NamedGroup;
use rustls::pki_types::ServerName;
use rustls::time_provider::DefaultTimeProvider;

use crate::h3_client::WAIT;
use crate::http3_tests::quic_listener;
use crate::http3_tests::start;

/// A response as the client read it, with the request's sequence number on its connection.
#[derive(Debug, PartialEq)]
struct Fetched {
    status: u16,
    body: Vec<u8>,
    sequence: Option<u64>,
}

fn tls_config() -> rustls::ClientConfig {
    let mut provider = builtin_crypto_provider();
    provider
        .kx_groups
        .retain(|group| group.name() == NamedGroup::X25519);
    mvfstr_tls::client_config(
        provider,
        Arc::new(DefaultTimeProvider),
        ServerVerification::AcceptAnyCertificate,
        &[b"h3"],
    )
    .expect("a client TLS config")
}

fn client_config() -> Arc<ClientConfig> {
    ClientConfig::builder(Arc::new(tls_config()))
        .build()
        .expect("a client config")
}

fn internal(error: impl std::fmt::Debug) -> HttpError {
    HttpError::with_message(HttpErrorCode::INTERNAL_ERROR, format!("{error:?}"))
}

/// Sends a GET for `path` on the connection and reads its whole response.
async fn fetch(handle: &OwnedH3UpstreamHandle, path: &str) -> Result<Fetched, HttpError> {
    let mut message = HttpMessage::new();
    message.set_method("GET").map_err(internal)?;
    message.set_url(path, false).map_err(internal)?;
    message.headers_mut().add(HttpHeaderCode::Host, "localhost");
    let response = handle
        .reserve_request()?
        .submit_exclusive(
            HttpHeaderEvent::new(message, true).map_err(internal)?,
            HttpIngressBody::header_only(),
            CancellationToken::never(),
        )
        .await?;
    let sequence = response.control.sequence_number();
    let mut source = response.source.into_source_owner().into_source_holder();
    let mut head = source.read_header_event_unboxed().await?;
    let status = head.headers_mut().status_code().map_err(internal)?;
    let mut body = Vec::new();
    let mut eom = head.eom();
    while !eom {
        let event = source.read_body_event_unboxed(u32::MAX).await?;
        eom = event.eom();
        if let HttpBodyEventKind::Body(data) = event.into_kind() {
            body.extend(data.segments().flatten());
        }
    }
    Ok(Fetched {
        status,
        body,
        sequence,
    })
}

/// Opens one connection to `addr` from a client worker, fetches each of `paths` on it in turn,
/// closes it when idle, and returns the responses and how the connection ended.
fn fetch_all(addr: SocketAddr, paths: &[&str]) -> (Vec<Fetched>, Result<(), HttpError>) {
    let worker = ManagedWorker::new(64).expect("a client worker");
    let paths: Vec<String> = paths.iter().map(|path| path.to_string()).collect();
    let (tx, rx) = mpsc::channel();
    worker
        .handle()
        .spawn_local(move |context| async move {
            let result: Result<_, HttpError> = async {
                let config = client_config();
                let endpoint = H3ClientEndpoint::spawn(&context, config.tls().secure_random())?;
                let name = ServerName::try_from("localhost").map_err(internal)?;
                let handle = endpoint.connect(addr, name, config, &H3ClientSettings::default())?;
                handle.connected().await?;
                let mut fetched = Vec::new();
                for path in &paths {
                    fetched.push(fetch(&handle, path).await?);
                }
                handle.close_when_idle()?;
                Ok((fetched, handle.closed().await))
            }
            .await;
            let _ = tx.send(result);
        })
        .expect("the client worker takes commands");
    let result = rx
        .recv_timeout(WAIT)
        .expect("the client finishes")
        .expect("every request succeeds");
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
    result
}

fn ok(path: &str, sequence: u64) -> Fetched {
    Fetched {
        status: 200,
        body: format!("GET {path} ").into_bytes(),
        sequence: Some(sequence),
    }
}

#[test]
fn gets_over_ipv4_reach_the_handler_on_one_connection() {
    let server = start(
        quic_listener(vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 0))]),
        1,
    );
    let &[addr] = server.quic_addresses() else {
        panic!("one QUIC address: {:?}", server.quic_addresses());
    };
    let (fetched, closed) = fetch_all(addr, &["/first", "/second?q=1"]);
    // The handler echoes the path without its query.
    assert_eq!(fetched, vec![ok("/first", 0), ok("/second", 1)]);
    assert!(closed.is_ok(), "the connection closes cleanly: {closed:?}");
    server.force_stop().expect("the server stops");
}

#[test]
fn a_get_over_ipv6_loopback_reaches_the_handler() {
    let server = start(
        quic_listener(vec![SocketAddr::from((Ipv6Addr::LOCALHOST, 0))]),
        1,
    );
    let &[addr] = server.quic_addresses() else {
        panic!("one QUIC address: {:?}", server.quic_addresses());
    };
    let (fetched, closed) = fetch_all(addr, &["/over-ipv6"]);
    assert_eq!(fetched, vec![ok("/over-ipv6", 0)]);
    assert!(closed.is_ok(), "the connection closes cleanly: {closed:?}");
    server.force_stop().expect("the server stops");
}

#[test]
fn a_tls_config_that_enables_early_data_is_refused() {
    let worker = ManagedWorker::new(64).expect("a client worker");
    let (tx, rx) = mpsc::channel();
    worker
        .handle()
        .spawn_local(move |context| async move {
            let mut tls = tls_config();
            tls.enable_early_data = true;
            let config = ClientConfig::builder(Arc::new(tls))
                .build()
                .expect("a client config");
            let endpoint = H3ClientEndpoint::spawn(&context, config.tls().secure_random())
                .expect("the endpoint starts");
            let name = ServerName::try_from("localhost").expect("a DNS name");
            let remote = SocketAddr::from((Ipv4Addr::LOCALHOST, 443));
            let refused = endpoint
                .connect(remote, name, config, &H3ClientSettings::default())
                .err()
                .map(|error| error.code());
            let _ = tx.send(refused);
        })
        .expect("the client worker takes commands");
    assert_eq!(
        rx.recv_timeout(WAIT).expect("the client answers"),
        Some(HttpErrorCode::CONNECT_ERROR)
    );
    worker
        .shutdown()
        .expect("the client worker shuts down cleanly");
}
