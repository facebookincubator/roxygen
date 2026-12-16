/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The signals a caller needs to retry a request that its connection refused
//! before committing it, as hyper-util's `retry_canceled_requests` does. A
//! submission's `sequence_number`, from `OwnedRequestProgressExt`, counts the
//! requests the connection carried before, and its `request_unprocessed`
//! reports that the driver never serialized the request.

use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::mpsc;
use std::time::Duration;

use roxygen_core::fixed_source::HttpFixedSource;
use roxygen_core::message::SocketAddress;
use roxygen_core::source::HttpSource;
use roxygen_core::source_holder::HttpSourceHolder;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::tokio_host::ManagedWorker;
use roxygen_session::owned::OwnedRequestProgressExt;

use crate::connector::ConnectionParams;
use crate::connector::SessionParams;
use crate::owned::OwnedGetSessionResult;
use crate::owned::OwnedHttpSessionPool;
use crate::pool::PoolParams;

#[test]
fn a_pooled_connection_reports_its_earlier_requests_and_each_request_s_start() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("engine binds");
    let address = listener.local_addr().expect("engine address");
    // One keep-alive connection that replies to two GETs.
    let engine = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("engine accepts");
        let mut input = Vec::new();
        let mut buffer = [0; 1024];
        for _ in 0..2 {
            let end = loop {
                if let Some(end) = input.windows(4).position(|window| window == b"\r\n\r\n") {
                    break end;
                }
                let read = stream.read(&mut buffer).expect("engine reads");
                assert_ne!(read, 0, "the request arrives");
                input.extend_from_slice(&buffer[..read]);
            };
            input.drain(..end + 4);
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .expect("engine replies");
        }
        while stream.read(&mut buffer).is_ok_and(|read| read != 0) {}
    });
    let worker = ManagedWorker::new(64).expect("client worker starts");
    let call = worker
        .handle()
        .call_local(move |context| async move {
            let pool = OwnedHttpSessionPool::new(
                context,
                SocketAddress::new(address.ip().to_string(), address.port()),
                PoolParams {
                    connect_timeout: Duration::from_secs(1),
                    ..PoolParams::default()
                },
                ConnectionParams::default(),
                SessionParams {
                    stream_read_timeout: Some(Duration::ZERO),
                    connection_read_timeout: Some(Duration::ZERO),
                    write_timeout: Some(Duration::ZERO),
                    ..SessionParams::default()
                },
            )
            .expect("pool parameters are supported");
            let mut seen = Vec::new();
            for _ in 0..2 {
                let OwnedGetSessionResult {
                    reservation,
                    session,
                } = pool
                    .get_session_with_reservation(CancellationToken::never())
                    .await
                    .expect("acquisition succeeds");
                let request =
                    HttpFixedSource::make_get_request(b"/", None).expect("test request is valid");
                let response = session
                    .send_reserved_request(
                        HttpSourceHolder::new(Box::new(request)),
                        reservation,
                        CancellationToken::never(),
                    )
                    .await
                    .expect("request is sent");
                let mut response_source = response.source.into_source_owner().into_source_holder();
                let head = response_source
                    .read_header_event()
                    .await
                    .expect("response head");
                assert!(head.eom());
                seen.push((response.sequence, !response.request.request_unprocessed()));
                drop(response_source);
                while session.in_flight() != 0 {
                    tokio::task::yield_now().await;
                }
            }
            let _ = pool.drain_and_join().await;
            seen
        })
        .expect("client task is admitted");
    let seen = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime")
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .expect("bounded client task")
        })
        .expect("client task completes");
    worker.shutdown().expect("client worker shuts down");
    engine.join().expect("engine finishes");
    // The second request reused the connection that carried the first; both
    // were started.
    assert_eq!(seen, [(0, true), (1, true)]);
}

/// Reads one request head from `stream`, keeping any bytes after it in `input`.
fn read_request_head(stream: &mut TcpStream, input: &mut Vec<u8>) {
    let mut buffer = [0; 1024];
    let end = loop {
        if let Some(end) = input.windows(4).position(|window| window == b"\r\n\r\n") {
            break end;
        }
        let read = stream.read(&mut buffer).expect("engine reads");
        assert_ne!(read, 0, "the request arrives");
        input.extend_from_slice(&buffer[..read]);
    };
    input.drain(..end + 4);
}

/// What `stale_reused_connection` recorded about the second request.
#[derive(Debug, PartialEq)]
struct StaleReuse {
    sequence_number: Option<u64>,
    unprocessed: bool,
    /// The submission's error.
    error: Option<roxygen_core::error::HttpErrorCode>,
    /// What the engine received after its FIN.
    engine_received: Vec<u8>,
}

/// Reuses a pooled connection that carried one request for a second request,
/// with session timers off. The caller holds a reservation on the connection
/// while the engine closes its side (FIN) and the driver reads that FIN, then
/// submits, so the driver refuses the request before committing it. The
/// same-turn race, where the FIN and the commit fall in one worker turn, is
/// covered by the read-before-write tests; this is the retry signal itself,
/// the case that hyper-util's `retry_canceled_requests` handles.
fn stale_reused_connection() -> StaleReuse {
    let listener = TcpListener::bind("127.0.0.1:0").expect("engine binds");
    let address = listener.local_addr().expect("engine address");
    let (close, closed) = mpsc::channel::<()>();
    let engine = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("engine accepts");
        let mut input = Vec::new();
        read_request_head(&mut stream, &mut input);
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .expect("engine replies");
        closed.recv().expect("the client asks for the FIN");
        stream.shutdown(Shutdown::Write).expect("engine sends FIN");
        let mut buffer = [0; 1024];
        while let Ok(read) = stream.read(&mut buffer)
            && read != 0
        {
            input.extend_from_slice(&buffer[..read]);
        }
        input
    });
    let worker = ManagedWorker::new(64).expect("client worker starts");
    let call = worker
        .handle()
        .call_local(move |context| async move {
            let pool = OwnedHttpSessionPool::new(
                context,
                SocketAddress::new(address.ip().to_string(), address.port()),
                PoolParams {
                    connect_timeout: Duration::from_secs(1),
                    ..PoolParams::default()
                },
                ConnectionParams::default(),
                SessionParams {
                    stream_read_timeout: Some(Duration::ZERO),
                    connection_read_timeout: Some(Duration::ZERO),
                    write_timeout: Some(Duration::ZERO),
                    ..SessionParams::default()
                },
            )
            .expect("pool parameters are supported");
            let get = || {
                HttpSourceHolder::new(Box::new(
                    HttpFixedSource::make_get_request(b"/", None).expect("test request is valid"),
                ))
            };
            let OwnedGetSessionResult {
                reservation,
                session,
            } = pool
                .get_session_with_reservation(CancellationToken::never())
                .await
                .expect("first acquisition succeeds");
            let first = session
                .send_reserved_request(get(), reservation, CancellationToken::never())
                .await
                .expect("first request is sent");
            let mut first_source = first.source.into_source_owner().into_source_holder();
            assert!(
                first_source
                    .read_header_event()
                    .await
                    .expect("first response head")
                    .eom()
            );
            drop(first_source);
            drop(first.request);
            while session.in_flight() != 0 {
                tokio::task::yield_now().await;
            }
            let OwnedGetSessionResult {
                reservation,
                session: reused,
            } = pool
                .get_session_with_reservation(CancellationToken::never())
                .await
                .expect("second acquisition succeeds");
            close.send(()).expect("engine waits for the FIN request");
            // The driver reads the FIN and closes the idle connection while
            // the reservation is still held.
            let _ = tokio::time::timeout(Duration::from_secs(5), reused.wait_closed())
                .await
                .expect("the driver closes the connection on the FIN");
            let mut submission = reservation.submit_source(get(), CancellationToken::never());
            let error = tokio::time::timeout(Duration::from_secs(5), &mut submission)
                .await
                .expect("the submission resolves within the bound")
                .err()
                .map(|error| error.code());
            let outcome = (
                submission.sequence_number(),
                submission.request_unprocessed(),
                error,
            );
            let _ = pool.drain_and_join().await;
            outcome
        })
        .expect("client task is admitted");
    let (sequence_number, unprocessed, error) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime")
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .expect("bounded client task")
        })
        .expect("client task completes");
    worker.shutdown().expect("client worker shuts down");
    StaleReuse {
        sequence_number,
        unprocessed,
        error,
        engine_received: engine.join().expect("engine finishes"),
    }
}

/// The submission itself fails with `TRANSPORT_EOF` on the reused connection
/// and the request is never written, which meets hyper-util's retry condition:
/// a nonzero sequence number and a request that the driver left unprocessed.
#[test]
fn a_request_on_a_stale_reused_connection_fails_unprocessed() {
    assert_eq!(
        stale_reused_connection(),
        StaleReuse {
            sequence_number: Some(1),
            unprocessed: true,
            error: Some(roxygen_core::error::HttpErrorCode::TRANSPORT_EOF),
            engine_received: Vec::new(),
        }
    );
}
