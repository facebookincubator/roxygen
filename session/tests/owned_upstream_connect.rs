/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

// CONNECT tunnels on the owned HTTP/2 upstream driver, which carries them as
// ordinary streams. Included by `http2.rs` beside `owned_upstream_events.rs`,
// whose scripted wire these tests share.

use roxygen_core::stream_source::HttpStreamSource;

/// A plain CONNECT request for `example.com:443`, as the CONNECT stream
/// builds it: the authority is the URL and the `Host`, and the head does
/// not declare a body.
fn connect_message() -> HttpMessage {
    let mut message = HttpMessage::new();
    message.set_method(HttpMethod::Connect).unwrap();
    message.set_url(b"example.com:443", false).unwrap();
    message.set_http_version(1, 1);
    message
        .headers_mut()
        .set(HttpHeaderCode::Host, b"example.com:443");
    message
}

/// An extended CONNECT request for the `websocket` protocol on `/chat`.
fn websocket_message() -> HttpMessage {
    let mut message = HttpMessage::new();
    message.set_method(HttpMethod::Connect).unwrap();
    message.set_url(b"/chat", false).unwrap();
    message.set_http_version(1, 1);
    message.set_upgrade_protocol(b"websocket");
    message.set_egress_websocket_upgrade();
    message
        .headers_mut()
        .set(HttpHeaderCode::Host, b"example.com");
    message
}

/// One tunnel's egress: a stream source whose head the caller reads before
/// submitting its body, as a source submission does, and whose producer the
/// test keeps to send tunnel bytes and end or abort the upload.
struct TunnelEgress {
    producer: HttpStreamSourceProducer,
    body: HttpSourceHolder,
    head: HttpHeaderEvent,
}

async fn tunnel_egress(message: HttpMessage) -> TunnelEgress {
    let source = HttpStreamSource::new_async(None, None, 64 * 1024).unwrap();
    let producer = source.producer();
    assert!(producer.headers(message, false));
    let mut body = HttpSourceHolder::new(Box::new(source));
    let head = body.read_header_event().await.unwrap();
    TunnelEgress {
        producer,
        body,
        head,
    }
}

fn tunnel_data_frame(wire: &mut EventSession, stream: u64, bytes: &[u8], end: bool) -> Vec<u8> {
    peer_frame(
        wire,
        EgressFrame::Body {
            stream: StreamId::new(stream),
            body: queue(bytes),
            padding: None,
            end_stream: end,
        },
    )
}

/// Reads body events until `length` bytes have arrived or the body ends, and
/// returns the bytes and whether it ended.
async fn read_tunnel_bytes(source: &mut HttpSourceHolder, length: usize) -> (Vec<u8>, bool) {
    let mut bytes = Vec::new();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(5), source.read_body_event(u32::MAX))
            .await
            .expect("the tunnel body makes progress")
            .expect("the tunnel body reads");
        if let Some(data) = event.as_body() {
            let length = data.chain_length();
            bytes.extend_from_slice(data.coalesce(length).unwrap().as_ref());
        }
        if event.eom() {
            return (bytes, true);
        }
        if bytes.len() >= length {
            return (bytes, false);
        }
    }
}

/// Submits a CONNECT, answers it with a `status` that does not declare a
/// content length, and reads the response head.
async fn establish_tunnel(
    wire: &mut EventSession,
    message: HttpMessage,
    status: u16,
) -> (
    StreamId,
    HttpStreamSourceProducer,
    HttpSourceHolder,
    OwnedH2UpstreamRequest,
    HttpHeaderEvent,
) {
    let egress = tunnel_egress(message).await;
    let (stream, mut source, control) = submit(wire, egress.head, egress.body).await;
    let head = response_head(&mut wire.peer, stream, status, false, None);
    wire.data(head);
    let head = tokio::time::timeout(Duration::from_secs(5), source.read_header_event())
        .await
        .expect("the CONNECT head makes progress")
        .expect("the CONNECT head reads");
    assert_eq!(head.headers().response_status(), Some(status));
    assert!(!head.eom(), "the head does not end the stream");
    (stream, egress.producer, source, control, head)
}

/// Each direction of a tunnel ends with its own END_STREAM, in either order,
/// and the other direction keeps carrying bytes until it ends too. Capacity
/// is released only once both have ended, the exchange completion confirms
/// the removal, and neither order resets the stream.
#[test]
fn owned_h2_connect_half_close_each_direction() {
    for upload_first in [true, false] {
        run_on_worker(move |context| {
            Box::pin(async move {
                let (session, mut wire) = event_session(context, |_| {});
                let (run, ()) = futures::join!(session.run(), async {
                    wire.settings();
                    let (stream, upload, mut source, control, _head) =
                        establish_tunnel(&mut wire, connect_message(), 200).await;
                    assert_eq!(stream, StreamId::new(1));
                    let completion = control.completion();
                    upload.body(queue(b"up"), 0, false);
                    let down = tunnel_data_frame(&mut wire, 1, b"down", false);
                    wire.data(down);
                    assert_eq!(
                        read_tunnel_bytes(&mut source, 4).await,
                        (b"down".to_vec(), false)
                    );
                    if upload_first {
                        assert!(upload.eom());
                        until_event(&wire, "request_end(1)").await;
                        settle().await;
                        assert_eq!(
                            wire.log.count("capacity_released(1)"),
                            0,
                            "the download is still open: {:?}",
                            wire.events()
                        );
                        let more = tunnel_data_frame(&mut wire, 1, b"more", true);
                        wire.data(more);
                        assert_eq!(
                            read_tunnel_bytes(&mut source, 4).await,
                            (b"more".to_vec(), true)
                        );
                    } else {
                        let end = tunnel_data_frame(&mut wire, 1, b"more", true);
                        wire.data(end);
                        assert_eq!(
                            read_tunnel_bytes(&mut source, 4).await,
                            (b"more".to_vec(), true)
                        );
                        settle().await;
                        assert_eq!(
                            wire.log.count("capacity_released(1)"),
                            0,
                            "the upload is still open: {:?}",
                            wire.events()
                        );
                        upload.body(queue(b"late"), 0, false);
                        assert!(upload.eom());
                        until_event(&wire, "request_end(1)").await;
                    }
                    until_event(&wire, "capacity_released(1)").await;
                    completion
                        .wait()
                        .await
                        .expect("the driver removed the tunnel's stream");
                    let frames = wire.frames();
                    assert!(
                        frames.resets.is_empty(),
                        "the tunnel was not reset: {:?}",
                        frames.resets
                    );
                    assert_eq!(frames.header_streams, [StreamId::new(1)]);
                    let sent: &[u8] = if upload_first { b"up" } else { b"uplate" };
                    assert_eq!(frames.body_data, sent);
                    wire.handle.close_when_idle().unwrap();
                    settle().await;
                });
                run.expect("the finished session closes cleanly");
            })
        });
    }
}

/// Cancelling a tunnel after its upload EOM was serialized, while its
/// download is still streaming, resets the stream with one
/// RST_STREAM(CANCEL), fails the response source with `CANCEL`, and leaves a
/// sibling tunnel and the session usable. This is the abort a CONNECT
/// stream makes, so it must work after the half-close, not only while the
/// upload is open.
#[test]
fn owned_h2_connect_abort_after_upload_eom_resets_the_stream() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.settings();
                let (_stream, upload, mut source, control, _head) =
                    establish_tunnel(&mut wire, connect_message(), 200).await;
                let completion = control.completion();
                upload.body(queue(b"up"), 0, false);
                assert!(upload.eom());
                until_event(&wire, "request_end(1)").await;
                let down = tunnel_data_frame(&mut wire, 1, b"down", false);
                wire.data(down);
                assert_eq!(
                    read_tunnel_bytes(&mut source, 4).await,
                    (b"down".to_vec(), false)
                );
                control.cancel(HttpError::with_message(
                    HttpErrorCode::CANCEL,
                    b"stream aborted",
                ));
                let error = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        match source.read_body_event(u32::MAX).await {
                            Err(error) => break error,
                            Ok(event) => assert!(
                                !event.eom() && event.as_body().is_none(),
                                "only a non-body event may precede the abort's error"
                            ),
                        }
                    }
                })
                .await
                .expect("the aborted tunnel makes progress");
                assert_eq!(error.code(), HttpErrorCode::CANCEL);
                until_event(&wire, "capacity_released(1)").await;
                completion
                    .wait()
                    .await
                    .expect("the driver removed the tunnel's stream");
                // A second cancel of the removed stream does not send a frame, and a
                // sibling tunnel still opens on the same session.
                control.cancel(HttpError::new(HttpErrorCode::CANCEL));
                let (sibling, upload, mut source, _control, _head) =
                    establish_tunnel(&mut wire, connect_message(), 200).await;
                assert_eq!(sibling, StreamId::new(3));
                assert!(upload.eom());
                let end = tunnel_data_frame(&mut wire, 3, b"ok", true);
                wire.data(end);
                assert_eq!(
                    read_tunnel_bytes(&mut source, 2).await,
                    (b"ok".to_vec(), true)
                );
                settle().await;
                assert_eq!(
                    wire.frames().resets,
                    [(StreamId::new(1), H2ErrorCode::CANCEL)],
                    "one reset, for the aborted stream only"
                );
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the finished session closes cleanly");
        })
    });
}

/// A rejected CONNECT head reaches the caller unchanged, and the teardown a
/// CONNECT stream makes for it -- aborting the egress with `CONNECT_ERROR`
/// and stopping the response -- ends the stream without failing the
/// connection, whether the rejection carried a body that is still arriving
/// or ended the stream itself. A sibling tunnel opens either way.
#[test]
fn owned_h2_connect_rejected_head_ends_only_its_stream() {
    for ended in [false, true] {
        run_on_worker(move |context| {
            Box::pin(async move {
                let (session, mut wire) = event_session(context, |_| {});
                let (run, ()) = futures::join!(session.run(), async {
                    wire.settings();
                    let egress = tunnel_egress(connect_message()).await;
                    let (stream, mut source, control) =
                        submit(&wire, egress.head, egress.body).await;
                    assert_eq!(stream, StreamId::new(1));
                    let completion = control.completion();
                    let mut message = HttpMessage::new();
                    message.set_status_code(407).unwrap();
                    message.set_http_version(1, 1);
                    message
                        .headers_mut()
                        .set(b"Proxy-Authenticate", b"Basic realm=\"proxy\"");
                    let mut bytes = peer_frame(
                        &mut wire,
                        EgressFrame::Headers {
                            stream,
                            message: &message,
                            end_stream: false,
                            extra_headers: None,
                        },
                    );
                    bytes.extend(tunnel_data_frame(&mut wire, 1, b"denied", ended));
                    wire.data(bytes);
                    let head =
                        tokio::time::timeout(Duration::from_secs(5), source.read_header_event())
                            .await
                            .expect("the rejected head makes progress")
                            .expect("the rejected head reads");
                    assert_eq!(head.headers().response_status(), Some(407));
                    assert_eq!(
                        head.headers()
                            .headers()
                            .get_single_or_empty(b"Proxy-Authenticate"),
                        b"Basic realm=\"proxy\""
                    );
                    egress.producer.abort(HttpErrorCode::CONNECT_ERROR, b"");
                    source.clear(None);
                    until_event(&wire, "capacity_released(1)").await;
                    completion
                        .wait()
                        .await
                        .expect("the driver removed the rejected stream");
                    assert_eq!(
                        wire.log.count("connection_failed"),
                        0,
                        "{:?}",
                        wire.events()
                    );
                    assert_eq!(wire.log.count("ingress_error(connection)"), 0);
                    let (sibling, upload, mut source, _control, _head) =
                        establish_tunnel(&mut wire, connect_message(), 200).await;
                    assert_eq!(sibling, StreamId::new(3));
                    assert!(upload.eom());
                    let end = tunnel_data_frame(&mut wire, 3, b"ok", true);
                    wire.data(end);
                    assert_eq!(
                        read_tunnel_bytes(&mut source, 2).await,
                        (b"ok".to_vec(), true)
                    );
                    wire.handle.close_when_idle().unwrap();
                    settle().await;
                });
                run.expect("the finished session closes cleanly");
            })
        });
    }
}

/// An extended CONNECT whose peer advertised `ENABLE_CONNECT_PROTOCOL`
/// carries a tunnel like a plain one, and its 200 head is marked as an
/// ingress WebSocket upgrade.
#[test]
fn owned_h2_extended_connect_carries_a_tunnel() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.peer
                    .egress_settings_mut()
                    .set(SettingsId::EnableConnectProtocol, 1);
                wire.settings();
                let (stream, upload, mut source, _control, head) =
                    establish_tunnel(&mut wire, websocket_message(), 200).await;
                assert_eq!(stream, StreamId::new(1));
                assert!(
                    head.headers().is_ingress_websocket_upgrade(),
                    "the 200 answers the websocket upgrade"
                );
                upload.body(queue(b"ping"), 0, false);
                let down = tunnel_data_frame(&mut wire, 1, b"pong", false);
                wire.data(down);
                assert_eq!(
                    read_tunnel_bytes(&mut source, 4).await,
                    (b"pong".to_vec(), false)
                );
                assert!(upload.eom());
                until_event(&wire, "request_end(1)").await;
                let end = tunnel_data_frame(&mut wire, 1, b"", true);
                wire.data(end);
                assert_eq!(read_tunnel_bytes(&mut source, 1).await, (Vec::new(), true));
                until_event(&wire, "capacity_released(1)").await;
                let frames = wire.frames();
                assert!(
                    frames.resets.is_empty(),
                    "the tunnel was not reset: {:?}",
                    frames.resets
                );
                assert_eq!(frames.body_data, b"ping");
                wire.handle.close_when_idle().unwrap();
                settle().await;
            });
            run.expect("the finished session closes cleanly");
        })
    });
}

/// A transport EOF ends a tunnel whose download already ended while flow
/// control still holds its upload: a WINDOW_UPDATE cannot arrive, so the
/// stream closes, its capacity is released, and the session finishes
/// instead of waiting for a window that cannot open.
#[test]
fn owned_h2_connect_eof_ends_a_flow_blocked_upload() {
    for upload_first in [true, false] {
        run_on_worker(move |context| {
            Box::pin(async move {
                let (session, mut wire) = event_session(context, |_| {});
                let (run, ()) = futures::join!(session.run(), async {
                    wire.peer
                        .egress_settings_mut()
                        .set(SettingsId::InitialWindowSize, 0);
                    wire.settings();
                    let egress = tunnel_egress(connect_message()).await;
                    let (stream, mut source, control) =
                        submit(&wire, egress.head, egress.body).await;
                    let completion = control.completion();
                    let head = response_head(&mut wire.peer, stream, 200, true, None);
                    wire.data(head);
                    let head = source.read_header_event().await.expect("the 200 head");
                    assert!(head.eom(), "the download ended with its head");
                    if upload_first {
                        egress.producer.body(queue(b"blocked upload"), 0, false);
                        assert!(egress.producer.eom());
                    }
                    settle().await;
                    assert_eq!(
                        wire.log.count("request_end(1)"),
                        0,
                        "the window holds the upload: {:?}",
                        wire.events()
                    );
                    wire.deliver(WireRead::Eof(Vec::new()));
                    if !upload_first {
                        until_event(&wire, "transport_eof").await;
                        egress.producer.body(queue(b"blocked upload"), 0, false);
                        assert!(egress.producer.eom());
                    }
                    until_event(&wire, "capacity_released(1)").await;
                    completion
                        .wait()
                        .await
                        .expect("the driver removed the tunnel's stream");
                    drop(source);
                    settle().await;
                });
                run.expect("EOF with a flow-blocked upload closes cleanly");
            })
        });
    }
}

/// A transport EOF fails every flow-blocked tunnel in stream id order, as
/// every site whose order is observable visits the streams. The resets on
/// the wire carry that order.
#[test]
fn owned_h2_connect_eof_fails_blocked_uploads_in_stream_order() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.peer
                    .egress_settings_mut()
                    .set(SettingsId::InitialWindowSize, 0);
                wire.settings();
                let mut tunnels = Vec::new();
                for _ in 0..8 {
                    let egress = tunnel_egress(connect_message()).await;
                    let (stream, mut source, control) =
                        submit(&wire, egress.head, egress.body).await;
                    let head = response_head(&mut wire.peer, stream, 200, true, None);
                    wire.data(head);
                    let head = source.read_header_event().await.expect("the 200 head");
                    assert!(head.eom(), "the download ended with its head");
                    egress.producer.body(queue(b"blocked upload"), 0, false);
                    assert!(egress.producer.eom());
                    tunnels.push((stream, source, control));
                }
                settle().await;
                wire.deliver(WireRead::Eof(Vec::new()));
                for (stream, _source, control) in &tunnels {
                    until_event(&wire, &format!("capacity_released({})", stream.get())).await;
                    control
                        .completion()
                        .wait()
                        .await
                        .expect("the driver removed the tunnel's stream");
                }
                let resets: Vec<StreamId> = wire
                    .frames()
                    .resets
                    .iter()
                    .map(|(stream, _)| *stream)
                    .collect();
                let expected: Vec<StreamId> =
                    tunnels.iter().map(|(stream, _, _)| *stream).collect();
                assert_eq!(resets, expected, "the EOF resets run in stream id order");
                drop(tunnels);
                settle().await;
            });
            run.expect("EOF with flow-blocked uploads closes cleanly");
        })
    });
}

/// A transport EOF also ends a tunnel whose stream window still has credit
/// while the connection window is exhausted: the initial connection window
/// went out as upload, the next body needs connection credit a
/// WINDOW_UPDATE cannot bring, and the stream closes instead of holding
/// the session.
#[test]
fn owned_h2_connect_eof_ends_an_upload_blocked_by_connection_credit() {
    run_on_worker(|context| {
        Box::pin(async move {
            let (session, mut wire) = event_session(context, |_| {});
            let (run, ()) = futures::join!(session.run(), async {
                wire.peer
                    .egress_settings_mut()
                    .set(SettingsId::InitialWindowSize, 1 << 20);
                wire.settings();
                let egress = tunnel_egress(connect_message()).await;
                let (stream, mut source, control) = submit(&wire, egress.head, egress.body).await;
                let completion = control.completion();
                let head = response_head(&mut wire.peer, stream, 200, true, None);
                wire.data(head);
                let head = source.read_header_event().await.expect("the 200 head");
                assert!(head.eom(), "the download ended with its head");
                egress.producer.body(queue(&vec![b'x'; 65_535]), 0, false);
                settle().await;
                assert_eq!(
                    wire.frames().body_data.len(),
                    65_535,
                    "the initial connection window went out"
                );
                egress.producer.body(queue(b"blocked upload"), 0, false);
                assert!(egress.producer.eom());
                settle().await;
                assert_eq!(
                    wire.log.count("request_end(1)"),
                    0,
                    "connection credit holds the upload: {:?}",
                    wire.events()
                );
                assert_eq!(wire.frames().body_data.len(), 65_535);
                wire.deliver(WireRead::Eof(Vec::new()));
                until_event(&wire, "capacity_released(1)").await;
                completion
                    .wait()
                    .await
                    .expect("the driver removed the tunnel's stream");
                drop(source);
                settle().await;
            });
            run.expect("EOF with exhausted connection credit closes cleanly");
        })
    });
}
