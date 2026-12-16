/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A `ByteStreamTransport` implemented outside `roxygen_transport`.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use roxygen_core::buf_queue::BufQueue;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEventKind;
use roxygen_core::message::SocketAddress;
use roxygen_core::source::HttpSource;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::worker::WorkerContext;
use roxygen_transport::byte_stream::ByteStreamTransport;
use roxygen_transport::byte_stream::LocalTransportFuture;
use roxygen_transport::byte_stream::PeerIdentity;
use roxygen_transport::byte_stream::TransportRead;
use roxygen_transport::byte_stream::TransportWriteError;
use roxygen_transport::byte_stream::WriteInfo;

use crate::driver::SessionConfig;
use crate::driver::SessionTransport;

const REQUEST: &[u8] = b"POST / HTTP/1.1\r\nHost: example\r\nContent-Length: 3\r\n\r\nabc";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CloseKind {
    Open,
    ShutdownWrite,
    Closed,
    Reset,
}

/// Replays scripted reads; a read past the script fails the session.
struct ExternalTransport {
    reads: RefCell<VecDeque<TransportRead>>,
    reads_issued: Cell<usize>,
    written: RefCell<Vec<u8>>,
    close: Cell<CloseKind>,
}

impl ByteStreamTransport for ExternalTransport {
    fn read(
        &self,
        _context: &WorkerContext,
        _maximum: usize,
        _allocation_size: usize,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<TransportRead, HttpError>> {
        self.reads_issued.set(self.reads_issued.get() + 1);
        let result = self.reads.borrow_mut().pop_front().ok_or_else(|| {
            HttpError::with_message(
                HttpErrorCode::TRANSPORT_READ_ERROR,
                b"read after the scripted end of stream",
            )
        });
        Box::pin(std::future::ready(result))
    }

    fn write(
        &self,
        _context: &WorkerContext,
        data: BufQueue,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
        let bytes_written = data.chain_length();
        self.written.borrow_mut().extend(bytes_of(&data));
        Box::pin(std::future::ready(Ok(WriteInfo { bytes_written })))
    }

    fn shutdown_write(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.close.set(CloseKind::ShutdownWrite);
        Ok(())
    }

    fn close(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.close.set(CloseKind::Closed);
        Ok(())
    }

    fn close_with_reset(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        self.close.set(CloseKind::Reset);
        Ok(())
    }

    fn local_address(&self, _context: &WorkerContext) -> Result<SocketAddress, HttpError> {
        Ok(SocketAddress::new("127.0.0.1", 1))
    }

    fn peer_address(&self, _context: &WorkerContext) -> Result<SocketAddress, HttpError> {
        Ok(SocketAddress::new("127.0.0.1", 2))
    }

    fn peer_identity(&self, _context: &WorkerContext) -> Result<Option<PeerIdentity>, HttpError> {
        Ok(None)
    }
}

/// Reads each request body to its end, records it, and answers 200 "ok".
struct BodyApp(Rc<RefCell<Vec<u8>>>);

struct BodyExchange {
    body: Rc<RefCell<Vec<u8>>>,
    upload: Option<roxygen_core::source::LocalSourceFuture<Result<(), HttpError>>>,
    header: bool,
}

impl crate::owned::OwnedApplication for BodyApp {
    type Exchange = BodyExchange;
    fn new_exchange(
        &self,
        _stream: roxygen_core::ids::StreamId,
        _ingress: roxygen_core::ingress_completion::IngressCompletion,
    ) -> BodyExchange {
        BodyExchange {
            body: Rc::clone(&self.0),
            upload: None,
            header: false,
        }
    }
}

impl crate::owned::OwnedExchange for BodyExchange {
    fn request(
        &mut self,
        _head: Box<roxygen_core::message::HttpMessage>,
        body: roxygen_core::stream_source::HttpStreamSourceOwner,
        eom: bool,
    ) {
        if eom {
            return;
        }
        let recorded = Rc::clone(&self.body);
        let mut body = body.into_source_holder();
        self.upload = Some(Box::pin(async move {
            loop {
                let event = body.read_body_event(u32::MAX).await?;
                let done = event.eom();
                if let HttpBodyEventKind::Body(data) = event.into_kind() {
                    recorded.borrow_mut().extend(bytes_of(&data));
                }
                if done {
                    return Ok(());
                }
            }
        }));
    }

    fn poll_headers(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<roxygen_core::events::HttpHeaderEvent, HttpError>> {
        if let Some(upload) = &mut self.upload {
            match upload.as_mut().poll(context) {
                std::task::Poll::Pending => return std::task::Poll::Pending,
                std::task::Poll::Ready(result) => {
                    self.upload.take();
                    if let Err(error) = result {
                        return std::task::Poll::Ready(Err(error));
                    }
                }
            }
        }
        let mut message = roxygen_core::message::HttpMessage::new();
        message.set_status_code(200).unwrap();
        message.set_http_version(1, 1);
        message
            .headers_mut()
            .set(roxygen_core::headers::HttpHeaderCode::ContentLength, b"2");
        self.header = true;
        std::task::Poll::Ready(Ok(roxygen_core::events::HttpHeaderEvent::new(
            message, false,
        )
        .unwrap()))
    }

    fn poll_body(
        &mut self,
        _context: &mut std::task::Context<'_>,
        _maximum: u32,
    ) -> std::task::Poll<Result<roxygen_core::events::HttpBodyEvent, HttpError>> {
        std::task::Poll::Ready(Ok(roxygen_core::events::HttpBodyEvent::body(
            queue(b"ok"),
            true,
        )))
    }

    fn cancel(&mut self, _error: &HttpError, _peer_reset: bool) {}
    fn response_complete(&mut self) {}
    fn complete(self) {}
}

struct Outcome {
    result: Result<(), HttpErrorCode>,
    body: Vec<u8>,
    reads_issued: usize,
    written: Vec<u8>,
    close: CloseKind,
}

fn queue(bytes: &'static [u8]) -> BufQueue {
    BufQueue::from_bytes(Bytes::from_static(bytes), bytes.len()).unwrap()
}

fn bytes_of(data: &BufQueue) -> Vec<u8> {
    data.segments()
        .flat_map(|segment| segment.iter().copied())
        .collect()
}

/// Serves one H1 request read through `ExternalTransport` under the owned driver.
fn serve(script: Vec<(&'static [u8], bool)>) -> Outcome {
    crate::http1_tests::run_on_worker(move |context| {
        Box::pin(async move {
            let transport = Rc::new(ExternalTransport {
                reads: RefCell::new(
                    script
                        .into_iter()
                        .map(|(data, eof)| TransportRead::new(queue(data), eof))
                        .collect(),
                ),
                reads_issued: Cell::new(0),
                written: RefCell::new(Vec::new()),
                close: Cell::new(CloseKind::Open),
            });
            let body = Rc::new(RefCell::new(Vec::new()));
            let erased: Rc<dyn SessionTransport> = transport.clone();
            let (session, _handle) = crate::owned_h1::OwnedH1Session::new(
                BodyApp(Rc::clone(&body)),
                crate::owned_h1::OwnedH1Options {
                    context,
                    transport: erased,
                    io: SessionConfig {
                        drain_request_body_on_drop: true,
                        ..SessionConfig::default()
                    },
                    http1: crate::owned_h1::Http1DriverConfig::default(),
                },
            )
            .unwrap();
            let result = session.run().await;
            Outcome {
                result: result.map(drop).map_err(|error| error.code()),
                body: body.take(),
                reads_issued: transport.reads_issued.get(),
                written: transport.written.take(),
                close: transport.close.get(),
            }
        })
    })
}

fn assert_served_once(outcome: &Outcome, reads_issued: usize) {
    assert_eq!(outcome.result, Ok(()));
    assert_eq!(outcome.body, b"abc");
    assert_eq!(outcome.reads_issued, reads_issued);
    assert!(
        outcome.written.starts_with(b"HTTP/1.1 200 ") && outcome.written.ends_with(b"\r\n\r\nok"),
        "{:?}",
        String::from_utf8_lossy(&outcome.written)
    );
    assert_eq!(outcome.close, CloseKind::ShutdownWrite);
}

#[test]
fn transport_read_new_round_trips_data_and_eof() {
    let first = Bytes::from(b"tunnel ".to_vec());
    let second = Bytes::from(b"bytes".to_vec());
    let mut data = BufQueue::new(16);
    data.push_bytes(first.clone()).unwrap();
    data.push_bytes(second.clone()).unwrap();

    let read = TransportRead::new(data, true);
    assert_eq!(read.bytes_read(), 12);
    assert!(read.is_eof());
    assert_eq!(read.data().limit(), 16);
    let segments = read.into_data().into_bytes_segments();
    assert_eq!(segments.len(), 2);
    assert_eq!(segments[0].as_ptr(), first.as_ptr());
    assert_eq!(segments[0], b"tunnel ".as_slice());
    assert_eq!(segments[1].as_ptr(), second.as_ptr());
    assert_eq!(segments[1], b"bytes".as_slice());

    let read = TransportRead::new(queue(b"abc"), false);
    assert_eq!(read.bytes_read(), 3);
    assert!(!read.is_eof());

    let read = TransportRead::new(BufQueue::new(0), true);
    assert_eq!(read.bytes_read(), 0);
    assert!(read.is_eof());

    let read = TransportRead::new(BufQueue::new(0), false);
    assert_eq!(read.bytes_read(), 0);
    assert!(!read.is_eof());
}

#[test]
fn external_transport_delivers_data_and_eof_under_the_owned_driver() {
    assert_served_once(&serve(vec![(REQUEST, true)]), 1);
}

#[test]
fn external_transport_empty_read_is_not_eof_under_the_owned_driver() {
    assert_served_once(&serve(vec![(b"", false), (REQUEST, false), (b"", true)]), 3);
}

/// A native TCP byte stream offers its poll-based reader through `SessionTransport`, through
/// which the owned drivers read.
#[test]
fn tcp_byte_stream_offers_its_reader_through_session_transport() {
    use tokio::io::AsyncWriteExt;

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(tokio::task::LocalSet::new().run_until(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let (worker, driver) = roxygen_runtime::driver::WorkerDriver::new(8).unwrap();
            let call = worker
                .call_local(move |context| async move {
                    let accept = async { listener.accept().await.unwrap().0 };
                    let connect = roxygen_transport::tcp::TcpTransport::connect(
                        &context,
                        SocketAddress::new("127.0.0.1", port),
                        roxygen_transport::byte_stream::ByteStreamLimits::new(1024, 1024, 8)
                            .unwrap(),
                        Duration::from_secs(5),
                        CancellationToken::never(),
                    );
                    let (mut peer, transport) = tokio::join!(accept, connect);
                    let transport: Rc<dyn SessionTransport> = Rc::new(transport.unwrap());
                    assert!(
                        transport
                            .try_reader(
                                &context,
                                Duration::from_secs(5),
                                CancellationToken::never()
                            )
                            .unwrap()
                            .is_none(),
                        "a read timeout keeps the read API"
                    );
                    let mut reader = transport
                        .try_reader(&context, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TCP transport offers its reader");
                    peer.write_all(b"ok").await.unwrap();
                    reader.start_read(1024, 1024).unwrap();
                    let read = std::future::poll_fn(|context| reader.poll_read(context))
                        .await
                        .unwrap();
                    assert!(!read.is_eof());
                    assert_eq!(bytes_of(&read.into_data()), b"ok");
                    drop(peer);
                    reader.start_read(1024, 1024).unwrap();
                    let eof = std::future::poll_fn(|context| reader.poll_read(context))
                        .await
                        .unwrap();
                    assert!(eof.is_eof(), "the peer's close ends the next read");
                    transport.close(&context).unwrap();
                })
                .unwrap();
            let driver_task = tokio::task::spawn_local(driver);
            tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .expect("the reader test is bounded")
                .unwrap();
            worker.begin_shutdown();
            driver_task.await.unwrap();
        }));
}

/// A native TCP byte stream offers its write queue through `SessionTransport`, and the queue
/// reports `is_saturated`. On TCP, the owned drivers can therefore retire a downstream exchange
/// once its response's end is serialized, while the queue is not saturated. Under a write timeout
/// the queue answers saturated even while idle, so every exchange keeps its write fence.
#[test]
fn tcp_byte_stream_offers_its_write_queue_through_session_transport() {
    use tokio::io::AsyncReadExt;

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(tokio::task::LocalSet::new().run_until(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let (worker, driver) = roxygen_runtime::driver::WorkerDriver::new(8).unwrap();
            let call = worker
                .call_local(move |context| async move {
                    let accept = async { listener.accept().await.unwrap().0 };
                    let connect = roxygen_transport::tcp::TcpTransport::connect(
                        &context,
                        SocketAddress::new("127.0.0.1", port),
                        roxygen_transport::byte_stream::ByteStreamLimits::new(1024, 1024, 8)
                            .unwrap(),
                        Duration::from_secs(5),
                        CancellationToken::never(),
                    );
                    let (mut peer, transport) = tokio::join!(accept, connect);
                    let transport: Rc<dyn SessionTransport> = Rc::new(transport.unwrap());
                    let timed = transport
                        .try_write_queue(
                            &context,
                            1024,
                            Duration::from_secs(5),
                            CancellationToken::never(),
                        )
                        .unwrap()
                        .expect("a timed TCP transport offers its native write queue");
                    assert!(
                        timed.is_idle() && timed.is_saturated(),
                        "an idle timed queue answers saturated"
                    );
                    drop(timed);
                    let mut writer = transport
                        .try_write_queue(&context, 1024, Duration::ZERO, CancellationToken::never())
                        .unwrap()
                        .expect("an untimed TCP transport offers its native write queue");
                    assert!(
                        !writer.is_saturated(),
                        "an idle native queue answers unsaturated"
                    );
                    assert!(writer.can_write(2));
                    writer.start_write(queue(b"ok")).unwrap();
                    assert!(writer.is_saturated(), "its write is outstanding");
                    let completion =
                        std::future::poll_fn(|context| writer.poll_complete(context)).await;
                    assert_eq!(completion.requested_bytes, 2);
                    assert_eq!(completion.result.unwrap().bytes_written, 2);
                    assert!(writer.is_idle());
                    assert!(!writer.is_saturated());
                    let mut received = [0; 2];
                    peer.read_exact(&mut received).await.unwrap();
                    assert_eq!(&received, b"ok");
                    transport.close(&context).unwrap();
                })
                .unwrap();
            let driver_task = tokio::task::spawn_local(driver);
            tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .expect("the queue test is bounded")
                .unwrap();
            worker.begin_shutdown();
            driver_task.await.unwrap();
        }));
}
