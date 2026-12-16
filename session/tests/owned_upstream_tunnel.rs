/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

// Owned HTTP/1.1 upstream tunnel tests: CONNECT and upgrade exchanges on a
// wire the test pushes bytes into and reads every written byte from.

use roxygen_codec::CodecEvent;
use roxygen_codec::EgressFrame;
use roxygen_codec::HttpCodec;
use roxygen_codec::HttpCodecCallback;
use roxygen_http1::Http1xCodec;
use roxygen_transport::byte_stream::ByteEventRegistrationError;

enum TunnelRead {
    Data(Vec<u8>),
    Eof,
    Error(HttpErrorCode),
}

#[derive(Default)]
struct TunnelWireState {
    reads: VecDeque<TunnelRead>,
    read_waker: Option<Waker>,
    writes: Vec<Vec<u8>>,
    hold_writes: bool,
    write_wakers: Vec<Waker>,
    close: Option<CloseKind>,
}

/// A transport whose reads the test pushes, at most the requested maximum at a
/// time, and whose writes can be held pending together.
#[derive(Clone, Default)]
struct TunnelWire(Rc<RefCell<TunnelWireState>>);

impl TunnelWire {
    fn send(&self, bytes: &[u8]) {
        self.push(TunnelRead::Data(bytes.to_vec()));
    }

    fn end(&self) {
        self.push(TunnelRead::Eof);
    }

    fn fail(&self, code: HttpErrorCode) {
        self.push(TunnelRead::Error(code));
    }

    fn push(&self, read: TunnelRead) {
        let waker = {
            let mut state = self.0.borrow_mut();
            state.reads.push_back(read);
            state.read_waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn written(&self) -> Vec<u8> {
        self.0.borrow().writes.concat()
    }

    fn close(&self) -> CloseKind {
        self.0.borrow().close.unwrap_or(CloseKind::Open)
    }

    fn hold_writes(&self, hold: bool) {
        let wakers = {
            let mut state = self.0.borrow_mut();
            state.hold_writes = hold;
            std::mem::take(&mut state.write_wakers)
        };
        for waker in wakers {
            waker.wake();
        }
    }
}

impl SessionTransport for TunnelWire {
    fn read(
        &self,
        _context: &WorkerContext,
        maximum: usize,
        _allocation_size: usize,
        _timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<SessionRead, HttpError>> {
        let wire = self.clone();
        Box::pin(poll_fn(move |context| {
            let mut state = wire.0.borrow_mut();
            match state.reads.front_mut() {
                Some(TunnelRead::Data(bytes)) if !bytes.is_empty() => {
                    let take = maximum.min(bytes.len());
                    let data: Vec<u8> = bytes.drain(..take).collect();
                    if bytes.is_empty() {
                        state.reads.pop_front();
                    }
                    Poll::Ready(Ok(SessionRead::new(queue(&data), false)))
                }
                Some(_) => match state.reads.pop_front() {
                    Some(TunnelRead::Eof) => {
                        Poll::Ready(Ok(SessionRead::new(BufQueue::new(0), true)))
                    }
                    Some(TunnelRead::Error(code)) => Poll::Ready(Err(HttpError::with_message(
                        code,
                        b"tunnel wire read failure",
                    ))),
                    _ => Poll::Pending,
                },
                None if cancellation.is_cancellation_requested() => {
                    Poll::Ready(Err(HttpError::with_message(
                        HttpErrorCode::CORO_CANCELLED,
                        b"tunnel wire read cancelled",
                    )))
                }
                None => {
                    state.read_waker = Some(context.waker().clone());
                    Poll::Pending
                }
            }
        }))
    }

    fn write(
        &self,
        _context: &WorkerContext,
        data: BufQueue,
        _flags: ByteEventWriteFlags,
        _timeout: Duration,
        cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
        let length = data.chain_length();
        let bytes = data.coalesce(length).expect("a bounded write").to_vec();
        self.0.borrow_mut().writes.push(bytes);
        let wire = self.clone();
        Box::pin(poll_fn(move |context| {
            let mut state = wire.0.borrow_mut();
            if state.hold_writes && !cancellation.is_cancellation_requested() {
                state.write_wakers.push(context.waker().clone());
                return Poll::Pending;
            }
            Poll::Ready(if cancellation.is_cancellation_requested() {
                Err(TransportWriteError::new(
                    HttpError::with_message(
                        HttpErrorCode::CORO_CANCELLED,
                        b"tunnel wire write cancelled",
                    ),
                    0,
                ))
            } else {
                Ok(WriteInfo {
                    bytes_written: length,
                })
            })
        }))
    }

    fn shutdown_write(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.0
            .borrow_mut()
            .close
            .get_or_insert(CloseKind::ShutdownWrite);
        Ok(())
    }

    fn close(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.0.borrow_mut().close = Some(CloseKind::Closed);
        Ok(())
    }

    fn close_with_reset(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        let wakers = {
            let mut state = self.0.borrow_mut();
            state.close = Some(CloseKind::Reset);
            let mut wakers = std::mem::take(&mut state.write_wakers);
            wakers.extend(state.read_waker.take());
            wakers
        };
        for waker in wakers {
            waker.wake();
        }
        Ok(())
    }

    fn byte_event_capability(
        &self,
        _context: &WorkerContext,
    ) -> Result<ByteEventCapability, HttpError> {
        Ok(ByteEventCapability::Unsupported)
    }

    fn register_byte_event(
        &self,
        _context: &WorkerContext,
        _registration: HttpByteEventRegistration,
    ) -> Result<(), ByteEventRegistrationError> {
        Err(ByteEventRegistrationError::Unsupported)
    }
}

enum TunnelEvent {
    Body(Vec<u8>, bool),
    Error(HttpError),
}

#[derive(Default)]
struct TunnelUploadState {
    events: VecDeque<TunnelEvent>,
    waker: Option<Waker>,
    handed: usize,
    stopped: bool,
}

/// A tunnel upload the test feeds. It counts the bytes the driver took, so a
/// held write shows how far the upload was read ahead.
#[derive(Clone, Default)]
struct TunnelUpload(Rc<RefCell<TunnelUploadState>>);

impl TunnelUpload {
    fn push(&self, event: TunnelEvent) {
        let waker = {
            let mut state = self.0.borrow_mut();
            state.events.push_back(event);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn send(&self, bytes: &[u8]) {
        self.push(TunnelEvent::Body(bytes.to_vec(), false));
    }

    fn eom(&self) {
        self.push(TunnelEvent::Body(Vec::new(), true));
    }

    fn fail(&self, code: HttpErrorCode) {
        self.push(TunnelEvent::Error(HttpError::with_message(
            code,
            b"tunnel upload failure",
        )));
    }

    fn handed(&self) -> usize {
        self.0.borrow().handed
    }

    fn stopped(&self) -> bool {
        self.0.borrow().stopped
    }

    fn source(&self) -> HttpSourceHolder {
        HttpSourceHolder::new(Box::new(self.clone()))
    }
}

impl HttpSource for TunnelUpload {
    fn read_header_event(&mut self) -> LocalSourceFuture<Result<HttpHeaderEvent, HttpError>> {
        unreachable!("an owned submission takes the head separately")
    }

    fn read_body_event(
        &mut self,
        maximum: u32,
    ) -> LocalSourceFuture<Result<HttpBodyEvent, HttpError>> {
        let upload = self.clone();
        Box::pin(poll_fn(move |context| {
            let mut state = upload.0.borrow_mut();
            match state.events.front_mut() {
                Some(TunnelEvent::Body(bytes, eom)) if bytes.len() > maximum as usize => {
                    let part: Vec<u8> = bytes.drain(..maximum as usize).collect();
                    let _ = eom;
                    state.handed += part.len();
                    Poll::Ready(Ok(HttpBodyEvent::body(queue(&part), false)))
                }
                Some(_) => match state.events.pop_front() {
                    Some(TunnelEvent::Body(bytes, eom)) => {
                        state.handed += bytes.len();
                        Poll::Ready(Ok(HttpBodyEvent::body(queue(&bytes), eom)))
                    }
                    Some(TunnelEvent::Error(error)) => Poll::Ready(Err(error)),
                    None => unreachable!("a front event was present"),
                },
                None => {
                    state.waker = Some(context.waker().clone());
                    Poll::Pending
                }
            }
        }))
    }

    fn stop_reading(&mut self, _error: Option<HttpErrorCode>) {
        let waker = {
            let mut state = self.0.borrow_mut();
            state.stopped = true;
            state.events.clear();
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

fn tunnel_session(
    context: WorkerContext,
    wire: &TunnelWire,
    change: impl FnOnce(&mut SessionConfig),
) -> (
    OwnedH1UpstreamSession,
    crate::owned_h1::OwnedH1UpstreamHandle,
) {
    OwnedH1UpstreamSession::new(timed_upstream_options(
        context,
        Rc::new(wire.clone()),
        change,
    ))
    .unwrap()
}

fn connect_head() -> HttpHeaderEvent {
    let mut message = roxygen_core::message::HttpMessage::new();
    message.set_method(HttpMethod::Connect).unwrap();
    message.set_url(b"origin:443", false).unwrap();
    message.set_http_version(1, 1);
    message
        .headers_mut()
        .set(HttpHeaderCode::Host, b"origin:443");
    HttpHeaderEvent::new(message, false).unwrap()
}

/// The bytes after a head's empty line.
fn after_head(wire: &[u8]) -> &[u8] {
    let end = wire
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("a written head")
        + 4;
    &wire[end..]
}

/// Reads heads through the final one and returns their statuses.
async fn tunnel_heads(source: &mut HttpSourceHolder) -> Vec<u16> {
    let mut statuses = Vec::new();
    loop {
        let mut head = source.read_header_event().await.expect("a response head");
        statuses.push(head.headers_mut().status_code().unwrap());
        if head.is_final().unwrap() {
            assert!(!head.eom(), "a tunnel head does not end its message");
            return statuses;
        }
    }
}

/// Reads exactly `length` tunnel bytes, which must not end the tunnel first.
async fn tunnel_bytes(source: &mut HttpSourceHolder, length: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    while bytes.len() < length {
        let event = source
            .read_body_event(u32::MAX)
            .await
            .expect("tunnel bytes");
        if let Some(body) = event.as_body() {
            bytes.extend_from_slice(&body.coalesce(body.chain_length()).unwrap());
        }
        assert!(
            !event.eom() || bytes.len() >= length,
            "the tunnel ended after {} of {length} bytes",
            bytes.len()
        );
    }
    bytes
}

/// A CONNECT carries bytes in both directions at once: upload bytes sent
/// before the response, tunnel bytes buffered behind an interim and the final
/// head in one read, and later bytes each way, all unframed and in order.
#[test]
fn owned_h1_connect_carries_a_duplex_tunnel() {
    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                upload.send(b"early-");
                yield_until(|| wire.written().ends_with(b"early-")).await;
                wire.send(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\n\r\ndown-1");
                assert_eq!(tunnel_heads(&mut source).await, [100, 200]);
                assert_eq!(tunnel_bytes(&mut source, 6).await, b"down-1");
                upload.send(b"up-2-");
                wire.send(b"-down-2");
                assert_eq!(tunnel_bytes(&mut source, 7).await, b"-down-2");
                yield_until(|| wire.written().ends_with(b"early-up-2-")).await;
                upload.send(b"last");
                upload.eom();
                wire.send(b"tail");
                wire.end();
                let rest = read_response_body(&mut source).await;
                assert_eq!((rest.body.as_slice(), rest.eom), (b"tail".as_slice(), true));
            });
            run.expect("the tunnel closes cleanly");
            let written = wire.written();
            assert!(
                written.starts_with(b"CONNECT origin:443 HTTP/1.1\r\n"),
                "{:?}",
                String::from_utf8_lossy(&written)
            );
            assert!(!String::from_utf8_lossy(&written).contains("Content-Length"));
            assert!(!String::from_utf8_lossy(&written).contains("Transfer-Encoding"));
            assert_eq!(after_head(&written), b"early-up-2-last");
            assert_eq!(wire.close(), CloseKind::ShutdownWrite);
            assert!(
                handle.reserve_request().is_err(),
                "a tunnel consumes its connection"
            );
        })
    });
}

/// Backpressure holds both directions: parsing stops behind an unread tunnel
/// body at its limit while the upload is held by a pending write, the driver
/// reads only a bounded part of that upload ahead, and every byte still
/// arrives in order once the consumer and the write move.
#[test]
fn owned_h1_tunnel_backpressure_holds_both_directions() {
    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |io| {
                io.ingress_buffer_limit = 100;
                io.read_allocation_size = 16;
                io.maximum_write_size = 64;
            });
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                let mut response = b"HTTP/1.1 200 OK\r\n\r\n".to_vec();
                response.extend_from_slice(&[b'x'; 300]);
                wire.send(&response);
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                settle().await;
                let first = source.read_body_event(u32::MAX).await.unwrap();
                let first = first.as_body().map(BufQueue::chain_length).unwrap_or(0);
                assert!(
                    (100..=115).contains(&first),
                    "parsing paused at the unread body's limit, not {first}"
                );
                wire.hold_writes(true);
                upload.send(&[b'y'; 1000]);
                settle().await;
                assert!(
                    upload.handed() > 0 && upload.handed() <= 128,
                    "a held write bounds the upload read ahead to {} bytes",
                    upload.handed()
                );
                // The download still moves while the write is held.
                assert_eq!(
                    tunnel_bytes(&mut source, 300 - first).await.len(),
                    300 - first
                );
                upload.eom();
                settle().await;
                assert_eq!(
                    wire.close(),
                    CloseKind::Open,
                    "the FIN waits for the held tunnel bytes"
                );
                wire.hold_writes(false);
                wire.end();
                assert!(read_response_body(&mut source).await.eom);
            });
            run.expect("the tunnel closes cleanly");
            assert_eq!(after_head(&wire.written()), [b'y'; 1000].as_slice());
        })
    });
}

/// Ending the upload shuts the write side down once its bytes are written, and
/// the download keeps flowing through the peer's EOF after that half-close.
#[test]
fn owned_h1_tunnel_upload_end_half_closes_the_write_side() {
    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let completion = submission.completion();
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 200 OK\r\n\r\n");
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                upload.send(b"request");
                upload.eom();
                yield_until(|| wire.close() == CloseKind::ShutdownWrite).await;
                assert!(
                    wire.written().ends_with(b"request"),
                    "the FIN follows the bytes"
                );
                assert_eq!(
                    completion_now(&completion),
                    None,
                    "the tunnel is still live"
                );
                wire.send(b"answer");
                assert_eq!(tunnel_bytes(&mut source, 6).await, b"answer");
                wire.end();
                assert!(read_response_body(&mut source).await.eom);
            });
            run.expect("the half-closed tunnel closes cleanly");
            assert_eq!(completion_now(&completion), Some(Ok(())));
            assert!(handle.reserve_request().is_err());
        })
    });
}

/// The peer's EOF ends only the download: the upload still sends its last
/// bytes and ends the connection with a FIN, not a reset.
#[test]
fn owned_h1_tunnel_peer_eof_half_closes_the_read_side() {
    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 200 OK\r\n\r\ndown");
                wire.end();
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                let rest = read_response_body(&mut source).await;
                assert_eq!((rest.body.as_slice(), rest.eom), (b"down".as_slice(), true));
                assert_eq!(
                    wire.close(),
                    CloseKind::Open,
                    "the EOF did not close the upload"
                );
                upload.send(b"done");
                yield_until(|| wire.written().ends_with(b"done")).await;
                assert_eq!(wire.close(), CloseKind::Open);
                upload.eom();
            });
            run.expect("the tunnel closes cleanly after the peer's EOF");
            assert_eq!(wire.close(), CloseKind::ShutdownWrite);
            assert!(handle.reserve_request().is_err());
        })
    });
}

/// A request cancel resets a live tunnel's connection, before the upload ends
/// and after its EOM has half-closed the write side, and the submission's
/// cancellation token does the same.
#[test]
fn owned_h1_tunnel_cancel_resets_the_connection() {
    for case in ["control", "after-eom", "token"] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let token = CancellationSource::new();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let submission = handle.reserve_request().unwrap().submit(
                    connect_head(),
                    upload.source(),
                    token.token(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, control) =
                        submission.await.unwrap().into_source_parts();
                    wire.send(b"HTTP/1.1 200 OK\r\n\r\ndown");
                    assert_eq!(tunnel_heads(&mut source).await, [200]);
                    assert_eq!(tunnel_bytes(&mut source, 4).await, b"down");
                    upload.send(b"up");
                    yield_until(|| wire.written().ends_with(b"up")).await;
                    if case == "after-eom" {
                        upload.eom();
                        yield_until(|| wire.close() == CloseKind::ShutdownWrite).await;
                    }
                    if case == "token" {
                        token.request_cancellation();
                    } else {
                        control.cancel(HttpError::with_message(
                            HttpErrorCode::CANCEL,
                            b"stream aborted",
                        ));
                    }
                    drop(source);
                });
                let error = run.expect_err("the cancel fails the connection");
                assert_eq!(
                    error.code(),
                    if case == "token" {
                        HttpErrorCode::CORO_CANCELLED
                    } else {
                        HttpErrorCode::CANCEL
                    },
                    "{case}"
                );
                assert_eq!(wire.close(), CloseKind::Reset, "{case}");
            })
        });
    }
}

/// Dropping a tunnel's response discards what the peer still sends, including
/// bytes a flow pause kept unparsed, while the upload finishes and the
/// connection closes with a FIN without waiting for the peer's EOF. An
/// unmapped source error resets it instead.
#[test]
fn owned_h1_abandoned_tunnel_discards_ingress_and_finishes_egress() {
    for paused in [false, true] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |io| {
                    if paused {
                        io.ingress_buffer_limit = 100;
                        io.read_allocation_size = 16;
                    }
                });
                let submission = handle.reserve_request().unwrap().submit(
                    connect_head(),
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    let mut response = b"HTTP/1.1 200 OK\r\n\r\n".to_vec();
                    response.extend(std::iter::repeat_n(b'x', if paused { 300 } else { 4 }));
                    wire.send(&response);
                    assert_eq!(tunnel_heads(&mut source).await, [200]);
                    settle().await;
                    drop(source);
                    wire.send(b"late");
                    upload.send(b"after");
                    yield_until(|| wire.written().ends_with(b"after")).await;
                    settle().await;
                    assert_eq!(
                        wire.close(),
                        CloseKind::Open,
                        "abandoning the tunnel reset it: paused {paused}"
                    );
                    upload.eom();
                });
                run.expect("the abandoned tunnel closes without the peer's EOF");
                assert_eq!(wire.close(), CloseKind::ShutdownWrite, "paused {paused}");
                assert!(wire.written().ends_with(b"after"));
            })
        });
    }

    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 200 OK\r\n\r\n");
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                source.stop_reading(Some(HttpErrorCode::FLOW_CONTROL_ERROR));
                drop(source);
            });
            assert_eq!(
                run.expect_err("a flow-control stop fails the tunnel")
                    .code(),
                HttpErrorCode::FLOW_CONTROL_ERROR
            );
            assert_eq!(wire.close(), CloseKind::Reset);
        })
    });
}

/// A rejected CONNECT whose upload did not send a byte leaves the connection
/// reusable: the driver stops that upload at the final head, the framed
/// response is read whole, and the next request is served on the same wire.
/// Tunnel bytes already sent before the rejection consume the connection.
#[test]
fn owned_h1_rejected_connect_reuse_follows_the_wire() {
    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno");
                let read = read_response(&mut source).await;
                assert_eq!(
                    (read.statuses.as_slice(), read.body.as_slice()),
                    ([403].as_slice(), b"no".as_slice())
                );
                drop(source);
                assert!(
                    upload.stopped(),
                    "the rejected upload was stopped at its head"
                );
                upload.send(b"never");
                yield_until(|| handle.available_capacity() == 1).await;
                let (_stream, mut source, _control) = handle
                    .reserve_request()
                    .expect("the rejected CONNECT left the slot free")
                    .submit(
                        get_head(),
                        HttpSourceHolder::empty(),
                        CancellationToken::never(),
                    )
                    .await
                    .unwrap()
                    .into_source_parts();
                wire.send(OK_RESPONSE);
                assert_eq!(read_response(&mut source).await.body, b"ok");
                drop(source);
                close_once_idle(&handle).await;
            });
            run.expect("the reused connection closes cleanly");
            let written = String::from_utf8_lossy(&wire.written()).into_owned();
            assert!(
                written.starts_with("CONNECT origin:443 HTTP/1.1\r\n"),
                "{written:?}"
            );
            assert!(
                written.contains("\r\n\r\nGET / HTTP/1.1\r\n"),
                "{written:?}"
            );
            assert!(!written.contains("never"), "{written:?}");
        })
    });

    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                upload.send(b"early");
                yield_until(|| wire.written().ends_with(b"early")).await;
                wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno");
                assert_eq!(read_response(&mut source).await.body, b"no");
                drop(source);
                upload.eom();
            });
            run.expect("the dirty rejection closes cleanly");
            assert_eq!(wire.close(), CloseKind::ShutdownWrite);
            assert!(
                handle.reserve_request().is_err(),
                "early tunnel bytes consumed the wire"
            );
        })
    });
}

/// A rejected egress websocket flag reuses the wire the same way, and a
/// rejection that closes the connection does not.
#[test]
fn owned_h1_rejected_upgrade_forms() {
    for (websocket, response, reusable) in [
        (
            true,
            b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno".as_slice(),
            true,
        ),
        (
            false,
            b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\nConnection: close\r\n\r\nno"
                .as_slice(),
            false,
        ),
    ] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let head = if websocket {
                    let mut message = roxygen_core::message::HttpMessage::new();
                    message.set_method(HttpMethod::Get).unwrap();
                    message.set_url(b"/chat", false).unwrap();
                    message.set_http_version(1, 1);
                    message.headers_mut().set(HttpHeaderCode::Host, b"origin");
                    message.set_egress_websocket_upgrade();
                    HttpHeaderEvent::new(message, false).unwrap()
                } else {
                    connect_head()
                };
                let submission = handle.reserve_request().unwrap().submit(
                    head,
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    wire.send(response);
                    assert_eq!(read_response(&mut source).await.body, b"no");
                    drop(source);
                    if reusable {
                        yield_until(|| handle.available_capacity() == 1).await;
                        let (_stream, mut source, _control) = handle
                            .reserve_request()
                            .unwrap()
                            .submit(
                                get_head(),
                                HttpSourceHolder::empty(),
                                CancellationToken::never(),
                            )
                            .await
                            .unwrap()
                            .into_source_parts();
                        wire.send(OK_RESPONSE);
                        assert_eq!(read_response(&mut source).await.body, b"ok");
                        drop(source);
                        close_once_idle(&handle).await;
                    }
                });
                run.expect("the rejection closes cleanly");
                assert!(handle.reserve_request().is_err(), "the session ended");
                assert!(upload.stopped());
            })
        });
    }
}

/// Serves one ordinary request on a wire a rejection left reusable, then
/// closes the idle connection.
async fn reuse_with_get(
    handle: &crate::owned_h1::OwnedH1UpstreamHandle,
    wire: &TunnelWire,
    case: &str,
) {
    yield_until(|| handle.available_capacity() == 1).await;
    let (_stream, mut source, _control) = handle
        .reserve_request()
        .unwrap_or_else(|_| panic!("{case}: the rejection left the slot free"))
        .submit(
            get_head(),
            HttpSourceHolder::empty(),
            CancellationToken::never(),
        )
        .await
        .unwrap()
        .into_source_parts();
    wire.send(OK_RESPONSE);
    assert_eq!(read_response(&mut source).await.body, b"ok", "{case}");
    drop(source);
    close_once_idle(handle).await;
}

/// A reader that stops before a clean rejection's framed body ends does not
/// lose the connection: the driver discards the body through its end, whether
/// the bytes arrive late, run in chunks behind trailers, or sit unparsed
/// behind a flow pause, and only then returns the slot.
#[test]
fn owned_h1_abandoned_rejection_drains_to_reuse() {
    for case in ["split", "chunked", "flow-paused"] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |io| {
                    if case == "flow-paused" {
                        io.ingress_buffer_limit = 100;
                        io.read_allocation_size = 16;
                    }
                });
                let submission = handle.reserve_request().unwrap().submit(
                    connect_head(),
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    match case {
                        "split" => {
                            wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\n\r\n");
                            assert_eq!(tunnel_heads(&mut source).await, [403]);
                            drop(source);
                            settle().await;
                            assert_eq!(wire.close(), CloseKind::Open, "{case}");
                            assert_eq!(handle.available_capacity(), 0, "{case}");
                            wire.send(b"no");
                            settle().await;
                            assert_eq!(
                                handle.available_capacity(),
                                0,
                                "the slot waits for the framed end"
                            );
                            wire.send(b"pe");
                        }
                        "chunked" => {
                            wire.send(
                                b"HTTP/1.1 403 Forbidden\r\nTransfer-Encoding: chunked\r\n\r\n",
                            );
                            assert_eq!(tunnel_heads(&mut source).await, [403]);
                            source.stop_reading(Some(HttpErrorCode::CANCEL));
                            drop(source);
                            wire.send(b"2\r\nno\r\n");
                            settle().await;
                            assert_eq!(handle.available_capacity(), 0, "{case}");
                            wire.send(b"0\r\nX-Check: done\r\n\r\n");
                        }
                        _ => {
                            let mut response =
                                b"HTTP/1.1 403 Forbidden\r\nContent-Length: 300\r\n\r\n".to_vec();
                            response.extend_from_slice(&[b'x'; 200]);
                            wire.send(&response);
                            assert_eq!(tunnel_heads(&mut source).await, [403]);
                            settle().await;
                            drop(source);
                            settle().await;
                            assert_eq!(wire.close(), CloseKind::Open, "{case}");
                            assert_eq!(handle.available_capacity(), 0, "{case}");
                            wire.send(&[b'x'; 100]);
                        }
                    }
                    assert!(upload.stopped(), "{case}: the upload stopped at its head");
                    reuse_with_get(&handle, &wire, case).await;
                });
                run.expect("the drained rejection closes cleanly");
                assert_eq!(wire.close(), CloseKind::ShutdownWrite, "{case}");
            })
        });
    }

    // A stop that is an error rather than abandonment still resets the
    // connection, instead of waiting for a body the peer may never end.
    for code in [
        HttpErrorCode::FLOW_CONTROL_ERROR,
        HttpErrorCode::READ_TIMEOUT,
    ] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let submission = handle.reserve_request().unwrap().submit(
                    connect_head(),
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\n\r\n");
                    assert_eq!(tunnel_heads(&mut source).await, [403]);
                    source.stop_reading(Some(code));
                    drop(source);
                });
                assert_eq!(
                    run.expect_err("an error stop fails the rejection").code(),
                    code
                );
                assert_eq!(wire.close(), CloseKind::Reset);
            })
        });
    }
}

/// Draining a rejection doesn't swallow what ends a connection: an
/// abandoned headerless, close-delimited body resets at once, because its
/// end can't restore reuse, a body cut short by EOF fails, and a cancel
/// during the drain resets at once.
#[test]
fn owned_h1_draining_rejection_keeps_its_endings() {
    for case in ["close-delimited", "short-eof", "cancel"] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let submission = handle.reserve_request().unwrap().submit(
                    connect_head(),
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, control) =
                        submission.await.unwrap().into_source_parts();
                    if case == "close-delimited" {
                        wire.send(b"HTTP/1.1 403 Forbidden\r\n\r\n");
                    } else {
                        wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\n\r\n");
                    }
                    assert_eq!(tunnel_heads(&mut source).await, [403], "{case}");
                    drop(source);
                    settle().await;
                    match case {
                        "close-delimited" => assert_eq!(
                            wire.close(),
                            CloseKind::Reset,
                            "{case}: the driver does not wait for an EOF that can't restore reuse"
                        ),
                        "cancel" => {
                            assert_eq!(wire.close(), CloseKind::Open, "{case}: the drain waits");
                            control.cancel(HttpError::with_message(
                                HttpErrorCode::CANCEL,
                                b"stream aborted",
                            ));
                        }
                        _ => {
                            assert_eq!(wire.close(), CloseKind::Open, "{case}: the drain waits");
                            wire.send(b"no");
                            wire.end();
                        }
                    }
                });
                match case {
                    "close-delimited" => {
                        assert!(
                            run.is_err(),
                            "{case}: the abandoned body fails the connection"
                        );
                        assert_eq!(wire.close(), CloseKind::Reset, "{case}");
                    }
                    "short-eof" => {
                        assert!(run.is_err(), "{case}: a short body fails");
                        assert_eq!(wire.close(), CloseKind::Reset, "{case}");
                    }
                    _ => {
                        assert_eq!(
                            run.expect_err("the cancel fails the drain").code(),
                            HttpErrorCode::CANCEL,
                            "{case}"
                        );
                        assert_eq!(wire.close(), CloseKind::Reset, "{case}");
                    }
                }
                assert!(handle.reserve_request().is_err(), "{case}");
            })
        });
    }
}

/// An abandoned rejection is drained only while its end can still return
/// the slot: `Connection: close` resets at the abandonment, and closing
/// admission resets a live drain or one that hasn't started. A body that
/// completes in the turn admission closes still settles cleanly, because
/// the driver parses before it judges the drain, and a reader that is
/// still reading keeps its body through the closure.
#[test]
fn owned_h1_abandoned_rejection_ends_when_reuse_ends() {
    for case in [
        "connection-close",
        "close-when-idle",
        "closed-before-abandon",
        "body-completes-with-close",
        "live-reader",
    ] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let submission = handle.reserve_request().unwrap().submit(
                    connect_head(),
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    if case == "connection-close" {
                        wire.send(
                            b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\nConnection: close\r\n\r\n",
                        );
                    } else {
                        wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\n\r\n");
                    }
                    assert_eq!(tunnel_heads(&mut source).await, [403], "{case}");
                    match case {
                        "closed-before-abandon" => {
                            assert!(handle.close_when_idle().unwrap());
                            settle().await;
                            assert_eq!(wire.close(), CloseKind::Open, "{case}");
                            drop(source);
                            settle().await;
                            assert_eq!(wire.close(), CloseKind::Reset, "{case}");
                        }
                        "body-completes-with-close" => {
                            drop(source);
                            settle().await;
                            assert_eq!(wire.close(), CloseKind::Open, "{case}: the drain waits");
                            assert!(handle.close_when_idle().unwrap());
                            wire.send(b"nope");
                            settle().await;
                            assert_eq!(
                                wire.close(),
                                CloseKind::ShutdownWrite,
                                "{case}: the completed body settles"
                            );
                        }
                        "live-reader" => {
                            assert!(handle.close_when_idle().unwrap());
                            settle().await;
                            assert_eq!(wire.close(), CloseKind::Open, "{case}");
                            wire.send(b"nope");
                            let rest = read_response_body(&mut source).await;
                            assert_eq!(
                                (rest.body.as_slice(), rest.eom),
                                (b"nope".as_slice(), true),
                                "{case}"
                            );
                            drop(source);
                        }
                        _ => {
                            drop(source);
                            settle().await;
                            if case == "close-when-idle" {
                                assert_eq!(
                                    wire.close(),
                                    CloseKind::Open,
                                    "{case}: the drain waits"
                                );
                                assert!(handle.close_when_idle().unwrap());
                                settle().await;
                            }
                            assert_eq!(wire.close(), CloseKind::Reset, "{case}");
                        }
                    }
                });
                if matches!(case, "body-completes-with-close" | "live-reader") {
                    run.expect("the completed rejection closes cleanly");
                    assert_eq!(wire.close(), CloseKind::ShutdownWrite, "{case}");
                } else {
                    assert!(
                        run.is_err(),
                        "{case}: the stalled rejection fails the connection"
                    );
                    assert_eq!(wire.close(), CloseKind::Reset, "{case}");
                }
                assert!(handle.reserve_request().is_err(), "{case}");
            })
        });
    }
}

/// A proxy that stalls a reusable rejection's body doesn't hold the driver
/// past the read timeout: the expiry closes admission, and that closure
/// ends the abandoned drain with a reset.
#[test]
fn owned_h1_stalled_rejection_ends_at_the_read_timeout() {
    super::owned_h1::on_both_hosts(|host, context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |io| {
                io.read_timeout = UPSTREAM_TIMER;
            });
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\n\r\nno");
                assert_eq!(tunnel_heads(&mut source).await, [403]);
                drop(source);
                settle().await;
                assert_eq!(wire.close(), CloseKind::Open, "the drain waits");
                host.advance(UPSTREAM_TIMER - Duration::from_millis(1));
                settle().await;
                assert_eq!(wire.close(), CloseKind::Open, "the read timer fired early");
                host.advance(Duration::from_millis(1));
                settle().await;
                assert_eq!(
                    wire.close(),
                    CloseKind::Reset,
                    "the read expiry ends the stalled drain"
                );
            });
            assert!(run.is_err(), "the stalled rejection fails the connection");
            assert!(handle.reserve_request().is_err());
        })
    });
}

/// The driver ignores `Content-Length` on a head that accepts a tunnel,
/// whether the tunnel bytes sit behind that head, arrive later past the
/// declared length, or end short of it at EOF.
#[test]
fn owned_h1_tunnel_ignores_the_accepted_heads_content_length() {
    for case in ["buffered", "later", "short-eof"] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let submission = handle.reserve_request().unwrap().submit(
                    connect_head(),
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    match case {
                        "buffered" => {
                            wire.send(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\ndown");
                            assert_eq!(tunnel_heads(&mut source).await, [200], "{case}");
                            assert_eq!(tunnel_bytes(&mut source, 4).await, b"down", "{case}");
                        }
                        "later" => {
                            wire.send(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n");
                            assert_eq!(tunnel_heads(&mut source).await, [200], "{case}");
                            settle().await;
                            wire.send(b"later");
                            assert_eq!(tunnel_bytes(&mut source, 5).await, b"later", "{case}");
                        }
                        _ => {
                            wire.send(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nx");
                            wire.end();
                            assert_eq!(tunnel_heads(&mut source).await, [200], "{case}");
                            let rest = read_response_body(&mut source).await;
                            assert_eq!(
                                (rest.body.as_slice(), rest.eom, rest.error),
                                (b"x".as_slice(), true, None),
                                "{case}"
                            );
                        }
                    }
                    upload.eom();
                    if case != "short-eof" {
                        wire.end();
                        assert!(read_response_body(&mut source).await.eom, "{case}");
                    }
                });
                run.expect("the tunnel closes cleanly");
                assert_eq!(wire.close(), CloseKind::ShutdownWrite, "{case}");
                assert!(handle.reserve_request().is_err(), "{case}");
            })
        });
    }
}

/// A resetting stop on a tunnel whose upload is still open resets the
/// connection, whether the peer's EOF arrived in an earlier turn or its
/// final bytes landed in the turn that judges the stop. A completed clean
/// rejection keeps reusing the wire, and a tunnel that ended both ways
/// stays clean.
#[test]
fn owned_h1_resetting_tunnel_stop_wins_after_the_peer_ends() {
    for (case, code) in [
        ("earlier-eof", HttpErrorCode::FLOW_CONTROL_ERROR),
        ("final-bytes", HttpErrorCode::INTERNAL_ERROR),
    ] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let submission = handle.reserve_request().unwrap().submit(
                    connect_head(),
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    if case == "earlier-eof" {
                        wire.send(b"HTTP/1.1 200 OK\r\n\r\ndown");
                        wire.end();
                        assert_eq!(tunnel_heads(&mut source).await, [200], "{case}");
                        settle().await;
                        assert_eq!(wire.close(), CloseKind::Open, "{case}: the upload is open");
                        source.stop_reading(Some(code));
                        drop(source);
                    } else {
                        wire.send(b"HTTP/1.1 200 OK\r\n\r\n");
                        assert_eq!(tunnel_heads(&mut source).await, [200], "{case}");
                        settle().await;
                        source.stop_reading(Some(code));
                        drop(source);
                        wire.send(b"final");
                        wire.end();
                    }
                    settle().await;
                    assert_eq!(wire.close(), CloseKind::Reset, "{case}");
                    upload.send(b"late");
                    settle().await;
                    assert!(
                        !wire.written().ends_with(b"late"),
                        "{case}: the reset ends the upload"
                    );
                });
                assert_eq!(
                    run.expect_err("the resetting stop fails the tunnel").code(),
                    code,
                    "{case}"
                );
                assert!(handle.reserve_request().is_err(), "{case}");
            })
        });
    }

    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno");
                assert_eq!(tunnel_heads(&mut source).await, [403]);
                source.stop_reading(Some(HttpErrorCode::INTERNAL_ERROR));
                drop(source);
                reuse_with_get(&handle, &wire, "completed rejection").await;
            });
            run.expect("the completed rejection keeps the wire");
            assert_eq!(wire.close(), CloseKind::ShutdownWrite);
        })
    });

    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 200 OK\r\n\r\ndown");
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                upload.eom();
                yield_until(|| wire.close() == CloseKind::ShutdownWrite).await;
                wire.end();
                settle().await;
                source.stop_reading(Some(HttpErrorCode::INTERNAL_ERROR));
                drop(source);
            });
            run.expect("a tunnel that ended both ways stays clean");
            assert_eq!(wire.close(), CloseKind::ShutdownWrite);
        })
    });
}

/// One tunnel request form with `framing`, as its name in a case table.
fn rejection_head(form: &str, framing: &str) -> HttpHeaderEvent {
    let mut message = roxygen_core::message::HttpMessage::new();
    message.set_http_version(1, 1);
    match form {
        "connect" => {
            message.set_method(HttpMethod::Connect).unwrap();
            message.set_url(b"origin:443", false).unwrap();
            message
                .headers_mut()
                .set(HttpHeaderCode::Host, b"origin:443");
        }
        "websocket" => {
            message.set_method(HttpMethod::Get).unwrap();
            message.set_url(b"/chat", false).unwrap();
            message.headers_mut().set(HttpHeaderCode::Host, b"origin");
            message.set_egress_websocket_upgrade();
        }
        "upgrade" => {
            message.set_method(HttpMethod::Get).unwrap();
            message.set_url(b"/chat", false).unwrap();
            message.headers_mut().set(HttpHeaderCode::Host, b"origin");
            message.headers_mut().set(HttpHeaderCode::Upgrade, b"chat");
            message
                .headers_mut()
                .set(HttpHeaderCode::Connection, b"Upgrade");
        }
        _ => unreachable!("a tunnel request form"),
    }
    match framing {
        "post" => message.set_method(HttpMethod::Post).unwrap(),
        "chunked" => message.set_chunked(true),
        "length" => message
            .headers_mut()
            .set(HttpHeaderCode::ContentLength, b"0"),
        "transfer-encoding" => message
            .headers_mut()
            .set(HttpHeaderCode::TransferEncoding, b"gzip"),
        "close" => message
            .headers_mut()
            .set(HttpHeaderCode::Connection, b"close"),
        "clean" => {}
        _ => unreachable!("a rejection framing"),
    }
    HttpHeaderEvent::new(message, false).unwrap()
}

/// Every head that may frame a body consumes the wire when its upgrade is
/// rejected, even with the upload withheld: the driver does not stop that
/// upload, and the connection closes once it ends instead of taking another
/// request.
#[test]
fn owned_h1_framed_rejections_consume_the_wire() {
    let cases = [
        ("post-upgrade", "upgrade", "post"),
        ("post-websocket", "websocket", "post"),
        ("connect-chunked", "connect", "chunked"),
        ("websocket-chunked", "websocket", "chunked"),
        ("connect-length", "connect", "length"),
        ("websocket-length", "websocket", "length"),
        ("connect-transfer-encoding", "connect", "transfer-encoding"),
        (
            "websocket-transfer-encoding",
            "websocket",
            "transfer-encoding",
        ),
    ];
    for (case, form, framing) in cases {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let head = rejection_head(form, framing);
                let submission = handle.reserve_request().unwrap().submit(
                    head,
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno");
                    assert_eq!(read_response(&mut source).await.body, b"no", "{case}");
                    drop(source);
                    settle().await;
                    assert!(
                        !upload.stopped(),
                        "{case}: a framed upload is not stopped at its head"
                    );
                    assert_eq!(handle.available_capacity(), 0, "{case}");
                    upload.eom();
                });
                run.expect("the framed rejection closes cleanly");
                assert_eq!(wire.close(), CloseKind::ShutdownWrite, "{case}");
                assert!(
                    handle.reserve_request().is_err(),
                    "{case}: the framed head consumed the wire"
                );
            })
        });
    }
}

/// A plain `Upgrade` header reuses the wire as CONNECT does. Keep-alive that
/// the request ended stays ended through a clean rejection, and an interim
/// head that ends it closes the parser, so the final head behind it fails
/// the connection instead of reviving reuse.
#[test]
fn owned_h1_rejection_keepalive_follows_every_head() {
    for (case, (form, framing), response, outcome) in [
        (
            "upgrade",
            ("upgrade", "clean"),
            b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno".as_slice(),
            "reuse",
        ),
        (
            "request-close",
            ("connect", "close"),
            b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno".as_slice(),
            "close",
        ),
        (
            "interim-100-close",
            ("connect", "clean"),
            b"HTTP/1.1 100 Continue\r\nConnection: close\r\n\r\n\
              HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno"
                .as_slice(),
            "error",
        ),
        (
            "interim-103-close",
            ("connect", "clean"),
            b"HTTP/1.1 103 Early Hints\r\nConnection: close\r\n\r\n\
              HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno"
                .as_slice(),
            "error",
        ),
    ] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let head = rejection_head(form, framing);
                let submission = handle.reserve_request().unwrap().submit(
                    head,
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    wire.send(response);
                    let read = read_response(&mut source).await;
                    drop(source);
                    if outcome == "error" {
                        assert_eq!(
                            read.error,
                            Some(HttpErrorCode::HEADER_PARSE_ERROR),
                            "{case}: {read:?}"
                        );
                        return;
                    }
                    assert_eq!(read.body, b"no", "{case}: {read:?}");
                    assert_eq!(read.statuses.last(), Some(&403), "{case}");
                    assert!(upload.stopped(), "{case}: the upload stopped at its head");
                    if outcome == "reuse" {
                        reuse_with_get(&handle, &wire, case).await;
                    }
                });
                if outcome == "error" {
                    assert_eq!(
                        run.expect_err("data after an interim close fails").code(),
                        HttpErrorCode::HEADER_PARSE_ERROR,
                        "{case}"
                    );
                    assert_eq!(wire.close(), CloseKind::Reset, "{case}");
                } else {
                    run.expect("the rejection closes cleanly");
                    assert_eq!(wire.close(), CloseKind::ShutdownWrite, "{case}");
                }
                assert!(handle.reserve_request().is_err(), "{case}");
            })
        });
    }
}

struct TunnelSilent;

impl HttpCodecCallback for TunnelSilent {
    fn on_event(&mut self, _event: CodecEvent<'_>) {}
}

/// The 101 a downstream codec derives from the websocket request written.
fn websocket_101(request: &[u8]) -> Vec<u8> {
    let mut server = Http1xCodec::new(TransportDirection::Downstream);
    let mut output = BufQueue::new(1 << 20);
    let input = BufQueue::copy_from_slice(request, request.len()).unwrap();
    assert_eq!(
        server
            .on_ingress(&input, &mut TunnelSilent, &mut output)
            .consumed,
        request.len()
    );
    let mut response = roxygen_core::message::HttpMessage::new();
    response.set_status_code(200).unwrap();
    response.set_http_version(1, 1);
    response.set_egress_websocket_upgrade();
    server
        .generate(
            &mut output,
            EgressFrame::Headers {
                stream: StreamId::new(1),
                message: &response,
                end_stream: false,
                extra_headers: None,
            },
            &mut TunnelSilent,
        )
        .unwrap();
    output.coalesce(output.chain_length()).unwrap().to_vec()
}

/// An `Upgrade` header accepted with a 101 and the egress websocket flag
/// carry tunnels too, with the bytes behind the 101 as the response body. A
/// 101 naming another protocol fails the connection.
#[test]
fn owned_h1_upgrades_carry_tunnels() {
    for websocket in [false, true] {
        run_on_host(move |context| {
            Box::pin(async move {
                let wire = TunnelWire::default();
                let upload = TunnelUpload::default();
                let (session, handle) = tunnel_session(context, &wire, |_| {});
                let mut message = roxygen_core::message::HttpMessage::new();
                message.set_method(HttpMethod::Get).unwrap();
                message.set_url(b"/chat", false).unwrap();
                message.set_http_version(1, 1);
                message.headers_mut().set(HttpHeaderCode::Host, b"origin");
                if websocket {
                    message.set_egress_websocket_upgrade();
                } else {
                    message.headers_mut().set(HttpHeaderCode::Upgrade, b"chat");
                    message
                        .headers_mut()
                        .set(HttpHeaderCode::Connection, b"Upgrade");
                }
                let head = HttpHeaderEvent::new(message, false).unwrap();
                let submission = handle.reserve_request().unwrap().submit(
                    head,
                    upload.source(),
                    CancellationToken::never(),
                );
                let (run, ()) = futures::join!(session.run(), async {
                    let (_stream, mut source, _control) =
                        submission.await.unwrap().into_source_parts();
                    yield_until(|| wire.written().ends_with(b"\r\n\r\n")).await;
                    let mut response = if websocket {
                        websocket_101(&wire.written())
                    } else {
                        b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: chat\r\n\r\n".to_vec()
                    };
                    response.extend_from_slice(b"down");
                    wire.send(&response);
                    assert_eq!(
                        tunnel_heads(&mut source).await,
                        [101],
                        "websocket {websocket}"
                    );
                    assert_eq!(tunnel_bytes(&mut source, 4).await, b"down");
                    upload.send(b"up");
                    upload.eom();
                    yield_until(|| wire.close() == CloseKind::ShutdownWrite).await;
                    wire.end();
                    assert!(read_response_body(&mut source).await.eom);
                });
                run.expect("the upgrade tunnel closes cleanly");
                assert_eq!(after_head(&wire.written()), b"up", "websocket {websocket}");
                assert!(handle.reserve_request().is_err());
            })
        });
    }

    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let mut head = get_head();
            head.headers_mut()
                .headers_mut()
                .set(HttpHeaderCode::Upgrade, b"chat");
            let submission = handle.reserve_request().unwrap().submit(
                head,
                upload.source(),
                CancellationToken::never(),
            );
            let (run, read) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: other\r\n\r\n");
                read_response(&mut source).await
            });
            assert_eq!(read.error, Some(HttpErrorCode::HEADER_PARSE_ERROR));
            assert_eq!(
                run.expect_err("a mismatched 101 fails").code(),
                HttpErrorCode::HEADER_PARSE_ERROR
            );
            assert_eq!(wire.close(), CloseKind::Reset);
        })
    });
}

/// A failed read and a failed upload each reset a live tunnel, after the
/// bytes before them were delivered or written.
#[test]
fn owned_h1_tunnel_failures_reset_the_connection() {
    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 200 OK\r\n\r\ndown");
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                assert_eq!(tunnel_bytes(&mut source, 4).await, b"down");
                wire.fail(HttpErrorCode::TRANSPORT_READ_ERROR);
                drop(source);
            });
            assert_eq!(
                run.expect_err("the read failure fails the tunnel").code(),
                HttpErrorCode::TRANSPORT_READ_ERROR
            );
            assert_eq!(wire.close(), CloseKind::Reset);
        })
    });

    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 200 OK\r\n\r\n");
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                upload.send(b"up");
                yield_until(|| wire.written().ends_with(b"up")).await;
                upload.fail(HttpErrorCode::INTERNAL_ERROR);
                drop(source);
            });
            assert_eq!(
                run.expect_err("the upload failure fails the tunnel").code(),
                HttpErrorCode::INTERNAL_ERROR
            );
            assert_eq!(wire.close(), CloseKind::Reset);
        })
    });
}

/// A failed read behind a flow-control pause waits for every tunnel byte
/// read before it, even once the upload's end has half-closed the tunnel
/// and the codec holds no message open. The source delivers the parsed
/// bytes ahead of the error, so the reader gets all of them in order.
#[test]
fn owned_h1_half_closed_tunnel_gets_paused_bytes_before_a_read_error() {
    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |io| {
                io.ingress_buffer_limit = 100;
                io.read_allocation_size = 16;
                io.deliver_ingress_before_abort = true;
            });
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 200 OK\r\n\r\n");
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                upload.eom();
                yield_until(|| wire.close() == CloseKind::ShutdownWrite).await;
                wire.send(&patterned(300));
                wire.fail(HttpErrorCode::TRANSPORT_READ_ERROR);
                settle().await;
                let rest = read_response_body(&mut source).await;
                assert_eq!(
                    rest.body,
                    patterned(300),
                    "every byte read before the error reached the reader, not {}",
                    rest.body.len()
                );
                assert_eq!(rest.error, Some(HttpErrorCode::TRANSPORT_READ_ERROR));
                assert!(!rest.eom);
            });
            assert_eq!(
                run.expect_err("the read failure fails the tunnel").code(),
                HttpErrorCode::TRANSPORT_READ_ERROR
            );
            assert_eq!(wire.close(), CloseKind::Reset);
            assert!(handle.reserve_request().is_err());
        })
    });
}

/// A pull-through CONNECT whose upload ended reads its tunnel through the
/// body that holds the drive, buffered head bytes included. The EOF stays
/// back until the body has taken the drive, so the run cannot have driven
/// the tunnel itself.
#[test]
fn owned_h1_pull_through_connect_reads_its_tunnel() {
    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            upload.send(b"up");
            upload.eom();
            let submission = handle.reserve_request().unwrap().submit_pull_through(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run_pull_through(), async {
                let mut response = submission.await.unwrap();
                yield_until(|| wire.written().ends_with(b"up")).await;
                wire.send(b"HTTP/1.1 200 OK\r\n\r\ndown");
                let mut head = poll_fn(|context| response.body.poll_header(context))
                    .await
                    .unwrap();
                assert_eq!(head.headers_mut().status_code().unwrap(), 200);
                assert!(response.body.holds_the_drive(), "the body holds the drive");
                let event = poll_fn(|context| response.body.poll_body(context, u32::MAX))
                    .await
                    .unwrap();
                assert!(!event.eom(), "the tunnel is still open");
                let mut bytes = event
                    .as_body()
                    .map(|body| body.coalesce(body.chain_length()).unwrap().to_vec())
                    .unwrap_or_default();
                assert_eq!(bytes, b"down");
                assert!(
                    response.body.holds_the_drive(),
                    "the body still holds the drive"
                );
                wire.end();
                loop {
                    let event = poll_fn(|context| response.body.poll_body(context, u32::MAX))
                        .await
                        .unwrap();
                    if let Some(body) = event.as_body() {
                        bytes.extend_from_slice(&body.coalesce(body.chain_length()).unwrap());
                    }
                    if event.eom() {
                        break;
                    }
                }
                assert_eq!(bytes, b"down");
                drop(response);
            });
            run.expect("the pull-through tunnel closes cleanly");
            assert_eq!(after_head(&wire.written()), b"up");
            assert_eq!(wire.close(), CloseKind::ShutdownWrite);
        })
    });

    // A pull-through body that stops on a clean rejection hands the drive
    // back, and the run drains the framed body before it returns the slot.
    run_on_host(|context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |_| {});
            let submission = handle.reserve_request().unwrap().submit_pull_through(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run_pull_through(), async {
                let mut response = submission.await.unwrap();
                wire.send(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\n\r\n");
                let mut head = poll_fn(|context| response.body.poll_header(context))
                    .await
                    .unwrap();
                assert_eq!(head.headers_mut().status_code().unwrap(), 403);
                response.body.stop(None);
                drop(response);
                settle().await;
                assert_eq!(wire.close(), CloseKind::Open, "the drain waits");
                assert_eq!(handle.available_capacity(), 0);
                wire.send(b"nope");
                reuse_with_get(&handle, &wire, "pull-through rejection").await;
            });
            run.expect("the drained pull-through rejection closes cleanly");
            assert!(upload.stopped());
        })
    });
}

/// The session timers on a live tunnel: a silent read drains around it and
/// its bytes still flow, a pause behind an unread tunnel body fails the
/// connection, and the stream read timeout arms only at the upload's end,
/// after which its expiry ends the download without a reset.
#[test]
fn owned_h1_tunnel_timers() {
    super::owned_h1::on_both_hosts(|host, context| {
        Box::pin(async move {
            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context.clone(), &wire, |io| {
                io.read_timeout = UPSTREAM_TIMER;
            });
            let log = Rc::new(AdmissionLog::default());
            handle.set_observer(log.clone()).unwrap();
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 200 OK\r\n\r\n");
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                settle().await;
                host.advance(UPSTREAM_TIMER - Duration::from_millis(1));
                settle().await;
                assert!(
                    !log.0
                        .borrow()
                        .iter()
                        .any(|event| event == "admission_closed"),
                    "the read timer fired early: {:?}",
                    log.0.borrow()
                );
                host.advance(Duration::from_millis(1));
                settle().await;
                assert!(
                    log.0
                        .borrow()
                        .iter()
                        .any(|event| event == "admission_closed"),
                    "the silence drains around the tunnel: {:?}",
                    log.0.borrow()
                );
                assert_eq!(wire.close(), CloseKind::Open);
                wire.send(b"down");
                assert_eq!(tunnel_bytes(&mut source, 4).await, b"down");
                upload.send(b"up");
                upload.eom();
                wire.end();
                assert!(read_response_body(&mut source).await.eom);
            });
            run.expect("the drained tunnel closes cleanly");
            assert_eq!(wire.close(), CloseKind::ShutdownWrite);

            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context.clone(), &wire, |io| {
                io.read_timeout = UPSTREAM_TIMER;
                io.ingress_buffer_limit = 100;
                io.read_allocation_size = 16;
            });
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let (run, ()) = futures::join!(session.run(), async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                let mut response = b"HTTP/1.1 200 OK\r\n\r\n".to_vec();
                response.extend_from_slice(&[b'x'; 300]);
                wire.send(&response);
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                settle().await;
                host.advance(UPSTREAM_TIMER - Duration::from_millis(1));
                settle().await;
                assert_eq!(wire.close(), CloseKind::Open, "the pause timer fired early");
                host.advance(Duration::from_millis(1));
                settle().await;
                assert_eq!(wire.close(), CloseKind::Reset, "the pause expiry resets");
                drop(source);
            });
            assert_eq!(
                run.expect_err("the pause timeout fails the tunnel").code(),
                HttpErrorCode::READ_TIMEOUT
            );

            let wire = TunnelWire::default();
            let upload = TunnelUpload::default();
            let (session, handle) = tunnel_session(context, &wire, |io| {
                io.stream_read_timeout = UPSTREAM_TIMER;
            });
            let submission = handle.reserve_request().unwrap().submit(
                connect_head(),
                upload.source(),
                CancellationToken::never(),
            );
            let reader = async {
                let (_stream, mut source, _control) = submission.await.unwrap().into_source_parts();
                wire.send(b"HTTP/1.1 200 OK\r\n\r\n");
                assert_eq!(tunnel_heads(&mut source).await, [200]);
                read_response_body(&mut source).await
            };
            let clock = async {
                settle().await;
                host.advance(UPSTREAM_TIMER * 2);
                settle().await;
                assert_eq!(
                    wire.close(),
                    CloseKind::Open,
                    "the tunnel download is untimed while its upload is open"
                );
                upload.eom();
                settle().await;
                assert_eq!(
                    wire.close(),
                    CloseKind::ShutdownWrite,
                    "the upload half-closed"
                );
                host.advance(UPSTREAM_TIMER - Duration::from_millis(1));
                settle().await;
                host.advance(Duration::from_millis(1));
            };
            let (run, read, ()) = futures::join!(session.run(), reader, clock);
            assert_eq!(read.error, Some(HttpErrorCode::READ_TIMEOUT));
            run.expect("a timed-out tunnel download closes without a reset");
            assert_eq!(wire.close(), CloseKind::ShutdownWrite);
        })
    });
}
