/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

pub mod h2 {
    mod owned {
        include!("owned_h2.rs");
    }

    mod owned_upstream {
        include!("owned_upstream_h2.rs");
        include!("owned_upstream_events.rs");
        include!("owned_upstream_connect.rs");
    }

    use std::cell::Cell;
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::future::Future;
    use std::future::poll_fn;
    use std::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;
    use std::panic::panic_any;
    use std::panic::resume_unwind;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::Poll;
    use std::time::Duration;
    use std::time::Instant;

    use bytes::Bytes;
    use futures::FutureExt;
    use roxygen_codec::CodecEvent;
    use roxygen_codec::EgressFrame;
    use roxygen_codec::H2ErrorCode;
    use roxygen_codec::HttpCodec;
    use roxygen_codec::HttpCodecCallback;
    use roxygen_codec::HttpException;
    use roxygen_core::buf_queue::BufQueue;
    use roxygen_core::byte_event::ByteEventType;
    use roxygen_core::byte_event::HttpByteEvent;
    use roxygen_core::byte_event::HttpByteEventCallback;
    use roxygen_core::byte_event::HttpByteEventRegistration;
    use roxygen_core::error::HttpError;
    use roxygen_core::error::HttpErrorCode;
    use roxygen_core::events::HttpBodyEvent;
    use roxygen_core::events::HttpBodyEventKind;
    use roxygen_core::events::HttpHeaderEvent;
    use roxygen_core::events::ResumeStatus;
    use roxygen_core::fixed_source::HttpFixedSource;
    use roxygen_core::headers::HttpHeaderCode;
    use roxygen_core::headers::HttpHeaders;
    use roxygen_core::http::HttpMethod;
    use roxygen_core::http::TransportDirection;
    use roxygen_core::ids::StreamId;
    use roxygen_core::message::HttpMessage;
    use roxygen_core::priority::HttpPriority;
    use roxygen_core::source::HttpSource;
    use roxygen_core::source::LocalSourceFuture;
    use roxygen_core::source_holder::HttpSourceHolder;
    use roxygen_http2::Http2Codec;
    use roxygen_http2::constants::CONNECTION_PREFACE;
    use roxygen_http2::constants::FRAME_HEADER_SIZE;
    use roxygen_http2::frame::FrameType;
    use roxygen_http2::settings::SettingsId;
    use roxygen_runtime::cancellation::CancellationSource;
    use roxygen_runtime::cancellation::CancellationToken;
    use roxygen_runtime::driver::WorkerDriver;
    use roxygen_runtime::host::Host;
    use roxygen_runtime::wait::CancellableBaton;
    use roxygen_runtime::wait::WaitStatus;
    use roxygen_runtime::worker::WorkerContext;
    use roxygen_transport::byte_event::ByteEventWriteFlags;
    use roxygen_transport::byte_stream::LocalTransportFuture;
    use roxygen_transport::byte_stream::PeerIdentity;
    use roxygen_transport::byte_stream::TransportWriteError;
    use roxygen_transport::byte_stream::WriteInfo;
    use tokio::runtime::Builder;
    use tokio::task::LocalSet;

    use crate::driver::SessionConfig;
    use crate::driver::SessionRead;
    use crate::driver::SessionTransport;
    use crate::http2::Http2SessionConfig;
    use crate::http2::rate_limit::Http2RateLimitConfig;
    use crate::http2::rate_limit::RateLimitConfig;

    fn run_local<T: 'static>(test: impl Future<Output = T> + 'static) -> T {
        Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("current-thread runtime")
            .block_on(LocalSet::new().run_until(test))
    }

    fn run_on_worker<T: Send + 'static>(
        test: impl FnOnce(WorkerContext) -> Pin<Box<dyn Future<Output = T>>> + Send + 'static,
    ) -> T {
        if crate::http1_tests::on_hosted_worker() {
            return crate::http1_tests::run_on_hosted_worker(test);
        }
        run_local(async move {
            let (worker, driver) = WorkerDriver::new(16).expect("worker driver");
            let call = worker
                .call_local(move |context| {
                    let worker = context.handle().clone();
                    async move {
                        let result = test(context).await;
                        worker.begin_shutdown();
                        result
                    }
                })
                .expect("worker call");
            let (_, result) = tokio::join!(driver, call);
            result.expect("worker call completed")
        })
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum FixtureClose {
        Open,
        ShutdownWrite,
        Closed,
        Reset,
    }

    enum FixtureRead {
        Data(Vec<u8>),
        DataEof(Vec<u8>),
        SegmentedData(BufQueue),
        WaitData(Arc<tokio::sync::Notify>, Vec<u8>),
        WaitSegmentedData(Arc<tokio::sync::Notify>, BufQueue),
        WaitDataEof(Arc<tokio::sync::Notify>, Vec<u8>),
        Error(HttpErrorCode),
    }

    struct DropTrackedBytes {
        bytes: Vec<u8>,
        drops: Arc<AtomicUsize>,
    }

    impl AsRef<[u8]> for DropTrackedBytes {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    impl Drop for DropTrackedBytes {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct FixtureTransportState {
        reads: VecDeque<FixtureRead>,
        writes: Vec<Vec<u8>>,
        write_flags: Vec<ByteEventWriteFlags>,
        write_error: Option<HttpErrorCode>,
        short_write: bool,
        stall_writes: bool,
        stalled_writes_started: usize,
        write_gate: Option<Arc<tokio::sync::Notify>>,
        write_gate_pending: Option<usize>,
        registrations: Vec<HttpByteEventRegistration>,
        transport_dropped: bool,
        drop_receipt: Option<Arc<AtomicUsize>>,
        destroy_on_shutdown: bool,
        peer_identity: Option<PeerIdentity>,
        expected_drops_before_reset: Option<(Arc<AtomicUsize>, usize)>,
        close: FixtureClose,
    }

    struct FixtureTransport {
        state: Rc<RefCell<FixtureTransportState>>,
    }

    impl FixtureTransport {
        fn new(
            reads: impl IntoIterator<Item = FixtureRead>,
        ) -> (Rc<Self>, Rc<RefCell<FixtureTransportState>>) {
            let state = Rc::new(RefCell::new(FixtureTransportState {
                reads: reads.into_iter().collect(),
                writes: Vec::new(),
                write_flags: Vec::new(),
                write_error: None,
                short_write: false,
                stall_writes: false,
                stalled_writes_started: 0,
                write_gate: None,
                write_gate_pending: None,
                registrations: Vec::new(),
                transport_dropped: false,
                drop_receipt: None,
                destroy_on_shutdown: false,
                peer_identity: None,
                expected_drops_before_reset: None,
                close: FixtureClose::Open,
            }));
            (
                Rc::new(Self {
                    state: Rc::clone(&state),
                }),
                state,
            )
        }
    }

    impl Drop for FixtureTransport {
        fn drop(&mut self) {
            let mut state = self.state.borrow_mut();
            state.transport_dropped = true;
            if let Some(receipt) = &state.drop_receipt {
                receipt.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    impl SessionTransport for FixtureTransport {
        fn read(
            &self,
            _context: &WorkerContext,
            _maximum: usize,
            _allocation_size: usize,
            timeout: Duration,
            cancellation: CancellationToken,
        ) -> LocalTransportFuture<Result<SessionRead, HttpError>> {
            let action = self.state.borrow_mut().reads.pop_front();
            Box::pin(async move {
                match action {
                    Some(FixtureRead::Data(bytes)) => {
                        tokio::task::yield_now().await;
                        Ok(SessionRead::new(queue(&bytes), false))
                    }
                    Some(FixtureRead::DataEof(bytes)) => {
                        tokio::task::yield_now().await;
                        Ok(SessionRead::new(queue(&bytes), true))
                    }
                    Some(FixtureRead::SegmentedData(bytes)) => Ok(SessionRead::new(bytes, false)),
                    Some(FixtureRead::WaitData(ready, bytes)) => {
                        ready.notified().await;
                        Ok(SessionRead::new(queue(&bytes), false))
                    }
                    Some(FixtureRead::WaitSegmentedData(ready, bytes)) => {
                        ready.notified().await;
                        Ok(SessionRead::new(bytes, false))
                    }
                    Some(FixtureRead::WaitDataEof(ready, bytes)) => {
                        ready.notified().await;
                        Ok(SessionRead::new(queue(&bytes), true))
                    }
                    Some(FixtureRead::Error(code)) => {
                        Err(HttpError::with_message(code, b"scripted H2 read error"))
                    }
                    None => {
                        let baton = CancellableBaton::new();
                        tokio::select! {
                            _ = tokio::time::sleep(timeout), if !timeout.is_zero() => {
                                Err(HttpError::with_message(
                                    HttpErrorCode::READ_TIMEOUT,
                                    b"scripted H2 read timeout",
                                ))
                            }
                            _ = baton.wait(cancellation) => {
                                Err(HttpError::with_message(
                                    HttpErrorCode::CORO_CANCELLED,
                                    b"scripted H2 read cancelled",
                                ))
                            }
                        }
                    }
                }
            })
        }

        fn write(
            &self,
            _context: &WorkerContext,
            data: BufQueue,
            flags: ByteEventWriteFlags,
            timeout: Duration,
            _cancellation: CancellationToken,
        ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
            let length = data.chain_length();
            if let Some(gate) = self.state.borrow_mut().write_gate.take() {
                let state = Rc::clone(&self.state);
                return Box::pin(async move {
                    let mut notified = std::pin::pin!(gate.notified());
                    poll_fn(|context| {
                        let result = notified.as_mut().poll(context);
                        if result.is_pending() {
                            state.borrow_mut().write_gate_pending = Some(length);
                        }
                        result
                    })
                    .await;
                    if let Some(code) = state.borrow_mut().write_error.take() {
                        return Err(TransportWriteError::new(
                            HttpError::with_message(code, b"scripted H2 write error"),
                            length,
                        ));
                    }
                    let bytes = data
                        .coalesce(length)
                        .expect("bounded H2 fixture write")
                        .to_vec();
                    let mut state = state.borrow_mut();
                    state.writes.push(bytes);
                    state.write_flags.push(flags);
                    Ok(WriteInfo {
                        bytes_written: length,
                    })
                });
            }
            if self.state.borrow().stall_writes {
                let mut state = self.state.borrow_mut();
                state.stalled_writes_started = state.stalled_writes_started.saturating_add(1);
                return Box::pin(async move {
                    if timeout.is_zero() {
                        std::future::pending::<()>().await;
                    } else {
                        tokio::time::sleep(timeout).await;
                    }
                    Err(TransportWriteError::new(
                        HttpError::with_message(
                            HttpErrorCode::WRITE_TIMEOUT,
                            b"scripted H2 write timeout",
                        ),
                        0,
                    ))
                });
            }
            if let Some(code) = self.state.borrow_mut().write_error.take() {
                return Box::pin(std::future::ready(Err(TransportWriteError::new(
                    HttpError::with_message(code, b"scripted H2 write error"),
                    length,
                ))));
            }
            let written = if self.state.borrow().short_write {
                length.saturating_sub(1)
            } else {
                length
            };
            let mut data = data;
            let bytes = data
                .split_at_most(written)
                .coalesce(written)
                .expect("bounded H2 fixture write")
                .to_vec();
            let mut state = self.state.borrow_mut();
            state.writes.push(bytes);
            state.write_flags.push(flags);
            Box::pin(std::future::ready(Ok(WriteInfo {
                bytes_written: written,
            })))
        }

        fn shutdown_write(&self, _context: &WorkerContext) -> Result<(), HttpError> {
            let registrations = {
                let mut state = self.state.borrow_mut();
                state.close = FixtureClose::ShutdownWrite;
                if state.destroy_on_shutdown {
                    state.transport_dropped = true;
                    std::mem::take(&mut state.registrations)
                } else {
                    Vec::new()
                }
            };
            drop(registrations);
            Ok(())
        }

        fn close(&self, _context: &WorkerContext) -> Result<(), HttpError> {
            self.state.borrow_mut().close = FixtureClose::Closed;
            Ok(())
        }

        fn close_with_reset(&self, _context: &WorkerContext) -> Result<(), HttpError> {
            let mut state = self.state.borrow_mut();
            if let Some((drops, expected)) = &state.expected_drops_before_reset {
                assert_eq!(drops.load(Ordering::SeqCst), *expected);
            }
            state.close = FixtureClose::Reset;
            Ok(())
        }

        fn peer_identity(
            &self,
            _context: &WorkerContext,
        ) -> Result<Option<PeerIdentity>, HttpError> {
            Ok(self.state.borrow().peer_identity.clone())
        }
    }

    #[derive(Default)]
    struct ByteEventProbe {
        delivered: RefCell<Vec<HttpByteEvent>>,
        cancelled: RefCell<Vec<(HttpByteEvent, HttpErrorCode)>>,
    }

    impl HttpByteEventCallback for ByteEventProbe {
        fn on_byte_event(&self, event: HttpByteEvent) {
            self.delivered.borrow_mut().push(event);
        }

        fn on_byte_event_cancelled(&self, event: HttpByteEvent, error: HttpError) {
            self.cancelled.borrow_mut().push((event, error.code()));
        }
    }

    fn queue(bytes: &[u8]) -> BufQueue {
        BufQueue::from_bytes(Bytes::copy_from_slice(bytes), bytes.len())
            .expect("fixture queue capacity")
    }

    #[derive(Clone, Copy)]
    enum PeerControl {
        None,
        Reset(H2ErrorCode),
        Goaway(H2ErrorCode),
    }

    fn peer_request_bytes(
        method: HttpMethod,
        body: &[u8],
        padding: Option<u8>,
        control: PeerControl,
    ) -> Vec<u8> {
        peer_request_bytes_with_push(method, body, padding, control, true)
    }

    fn peer_request_bytes_with_push(
        method: HttpMethod,
        body: &[u8],
        padding: Option<u8>,
        control: PeerControl,
        enable_push: bool,
    ) -> Vec<u8> {
        peer_request_bytes_with_push_and_limit(method, body, padding, control, enable_push, None)
    }

    fn peer_request_bytes_with_push_and_limit(
        method: HttpMethod,
        body: &[u8],
        padding: Option<u8>,
        control: PeerControl,
        enable_push: bool,
        maximum_streams: Option<u64>,
    ) -> Vec<u8> {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        codec
            .egress_settings_mut()
            .set(SettingsId::EnablePush, u64::from(enable_push));
        if let Some(maximum_streams) = maximum_streams {
            codec
                .egress_settings_mut()
                .set(SettingsId::MaxConcurrentStreams, maximum_streams);
        }
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate(&mut output, EgressFrame::ConnectionPreface, &mut callback)
            .expect("client preface");
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("client settings");
        let stream = codec.create_stream();
        let mut request = roxygen_core::message::HttpMessage::new();
        request.set_method(method).expect("request method");
        request.set_url(b"/fixture", false).expect("request URL");
        request.set_http_version(1, 1);
        request
            .headers_mut()
            .set(HttpHeaderCode::Host, b"example.com");
        codec
            .generate(
                &mut output,
                EgressFrame::Headers {
                    stream,
                    message: &request,
                    end_stream: body.is_empty(),
                    extra_headers: None,
                },
                &mut callback,
            )
            .expect("request headers");
        if !body.is_empty() {
            codec
                .generate(
                    &mut output,
                    EgressFrame::Body {
                        stream,
                        body: queue(body),
                        padding,
                        end_stream: true,
                    },
                    &mut callback,
                )
                .expect("request body");
        }
        match control {
            PeerControl::None => {}
            PeerControl::Reset(code) => {
                codec
                    .generate(
                        &mut output,
                        EgressFrame::Reset { stream, code },
                        &mut callback,
                    )
                    .expect("peer reset");
            }
            PeerControl::Goaway(code) => {
                codec
                    .generate(
                        &mut output,
                        EgressFrame::Goaway {
                            last_stream: stream,
                            code,
                            debug_data: None,
                        },
                        &mut callback,
                    )
                    .expect("peer GOAWAY");
            }
        }
        output
            .coalesce(output.chain_length())
            .expect("fixture input")
            .to_vec()
    }

    fn peer_reset_rate_limit_bytes() -> (Vec<u8>, Vec<u8>) {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate(&mut output, EgressFrame::ConnectionPreface, &mut callback)
            .expect("client preface");
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("client settings");
        let mut post = roxygen_core::message::HttpMessage::new();
        post.set_method(HttpMethod::Post).expect("POST method");
        post.set_url(b"/held", false).expect("POST URL");
        post.set_http_version(1, 1);
        post.headers_mut().set(HttpHeaderCode::Host, b"example.com");
        post.headers_mut()
            .set(HttpHeaderCode::ContentLength, b"200");
        let held_stream = codec.create_stream();
        codec
            .generate(
                &mut output,
                EgressFrame::Headers {
                    stream: held_stream,
                    message: &post,
                    end_stream: false,
                    extra_headers: None,
                },
                &mut callback,
            )
            .expect("held request headers");
        let initial = output
            .coalesce(output.chain_length())
            .expect("held request bytes")
            .to_vec();
        let mut output = BufQueue::new(1 << 20);
        let mut get = roxygen_core::message::HttpMessage::new();
        get.set_method(HttpMethod::Get).expect("GET method");
        get.set_url(b"/reset", false).expect("GET URL");
        get.set_http_version(1, 1);
        get.headers_mut().set(HttpHeaderCode::Host, b"example.com");
        let reset_stream = codec.create_stream();
        codec
            .generate(
                &mut output,
                EgressFrame::Headers {
                    stream: reset_stream,
                    message: &get,
                    end_stream: true,
                    extra_headers: None,
                },
                &mut callback,
            )
            .expect("reset request headers");
        for _ in 0..=1_000 {
            codec
                .generate(
                    &mut output,
                    EgressFrame::Reset {
                        stream: reset_stream,
                        code: H2ErrorCode::STREAM_CLOSED,
                    },
                    &mut callback,
                )
                .expect("peer reset");
        }
        let resets = output
            .coalesce(output.chain_length())
            .expect("reset-rate bytes")
            .to_vec();
        (initial, resets)
    }

    fn peer_control_rate_limit_bytes() -> Vec<u8> {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate(&mut output, EgressFrame::ConnectionPreface, &mut callback)
            .expect("client preface");
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("client settings");
        let stream = codec.create_stream();
        let mut request = roxygen_core::message::HttpMessage::new();
        request.set_method(HttpMethod::Get).expect("GET method");
        request.set_url(b"/control", false).expect("GET URL");
        request.set_http_version(1, 1);
        request
            .headers_mut()
            .set(HttpHeaderCode::Host, b"example.com");
        codec
            .generate(
                &mut output,
                EgressFrame::Headers {
                    stream,
                    message: &request,
                    end_stream: true,
                    extra_headers: None,
                },
                &mut callback,
            )
            .expect("control request headers");
        codec
            .generate(&mut output, EgressFrame::SettingsAck, &mut callback)
            .expect("settings acknowledgement");
        codec
            .generate(
                &mut output,
                EgressFrame::PingReply { data: 9 },
                &mut callback,
            )
            .expect("ping reply");
        codec
            .generate(
                &mut output,
                EgressFrame::WindowUpdate {
                    stream: StreamId::UNSPECIFIED,
                    amount: 1,
                },
                &mut callback,
            )
            .expect("connection window update");
        codec
            .generate(
                &mut output,
                EgressFrame::Priority {
                    stream,
                    priority: HttpPriority::default(),
                },
                &mut callback,
            )
            .expect("priority update");
        for data in [11, 12] {
            codec
                .generate(
                    &mut output,
                    EgressFrame::PingRequest { data: Some(data) },
                    &mut callback,
                )
                .expect("ping request");
        }
        output
            .coalesce(output.chain_length())
            .expect("control-rate bytes")
            .to_vec()
    }

    fn peer_two_requests_bytes() -> Vec<u8> {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate(&mut output, EgressFrame::ConnectionPreface, &mut callback)
            .expect("client preface");
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("client settings");
        for path in [b"/one".as_slice(), b"/two".as_slice()] {
            let stream = codec.create_stream();
            let mut request = roxygen_core::message::HttpMessage::new();
            request.set_method(HttpMethod::Get).expect("request method");
            request.set_url(path, false).expect("request URL");
            request.set_http_version(1, 1);
            request
                .headers_mut()
                .set(HttpHeaderCode::Host, b"example.com");
            codec
                .generate(
                    &mut output,
                    EgressFrame::Headers {
                        stream,
                        message: &request,
                        end_stream: true,
                        extra_headers: None,
                    },
                    &mut callback,
                )
                .expect("request headers");
        }
        output
            .coalesce(output.chain_length())
            .expect("two request bytes")
            .to_vec()
    }

    fn peer_request_with_stream_window(
        window: u32,
        update_amount: u32,
        connection_update: bool,
    ) -> (Vec<u8>, Vec<u8>) {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        let mut callback = IgnoreCodecEvents;
        let mut initial = BufQueue::new(1 << 20);
        codec
            .generate(&mut initial, EgressFrame::ConnectionPreface, &mut callback)
            .expect("client preface");
        codec
            .generate_configured_settings(&mut initial, &mut callback)
            .expect("client settings");
        codec
            .generate(
                &mut initial,
                EgressFrame::Settings {
                    settings: &[roxygen_codec::CodecSetting {
                        identifier: SettingsId::InitialWindowSize.as_u16(),
                        value: u64::from(window),
                    }],
                },
                &mut callback,
            )
            .expect("peer stream window");
        let stream = codec.create_stream();
        let mut request = roxygen_core::message::HttpMessage::new();
        request.set_method(HttpMethod::Get).expect("GET method");
        request.set_url(b"/pending", false).expect("request URL");
        request.set_http_version(1, 1);
        request
            .headers_mut()
            .set(HttpHeaderCode::Host, b"example.com");
        codec
            .generate(
                &mut initial,
                EgressFrame::Headers {
                    stream,
                    message: &request,
                    end_stream: true,
                    extra_headers: None,
                },
                &mut callback,
            )
            .expect("request headers");
        let mut update = BufQueue::new(64);
        codec
            .generate(
                &mut update,
                EgressFrame::WindowUpdate {
                    stream: if connection_update {
                        StreamId::UNSPECIFIED
                    } else {
                        stream
                    },
                    amount: update_amount,
                },
                &mut callback,
            )
            .expect("stream window update");
        (
            initial
                .coalesce(initial.chain_length())
                .expect("initial request bytes")
                .to_vec(),
            update
                .coalesce(update.chain_length())
                .expect("window update bytes")
                .to_vec(),
        )
    }

    fn peer_connection_window_update(amount: u32) -> Vec<u8> {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(64);
        codec
            .generate(
                &mut output,
                EgressFrame::WindowUpdate {
                    stream: StreamId::UNSPECIFIED,
                    amount,
                },
                &mut callback,
            )
            .expect("connection window update");
        output
            .coalesce(output.chain_length())
            .expect("connection window-update bytes")
            .to_vec()
    }

    fn server_settings_bytes(maximum: u32) -> Vec<u8> {
        let mut codec = Http2Codec::new(TransportDirection::Downstream);
        codec
            .egress_settings_mut()
            .set(SettingsId::MaxConcurrentStreams, u64::from(maximum));
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("server settings");
        output
            .coalesce(output.chain_length())
            .expect("server settings bytes")
            .to_vec()
    }

    fn server_empty_responses_bytes(streams: impl IntoIterator<Item = StreamId>) -> Vec<u8> {
        let mut codec = Http2Codec::new(TransportDirection::Downstream);
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("server settings");
        let mut response = roxygen_core::message::HttpMessage::new();
        response.set_status_code(200).expect("response status");
        response.set_http_version(1, 1);
        for stream in streams {
            codec
                .generate(
                    &mut output,
                    EgressFrame::Headers {
                        stream,
                        message: &response,
                        end_stream: true,
                        extra_headers: None,
                    },
                    &mut callback,
                )
                .expect("response headers");
        }
        output
            .coalesce(output.chain_length())
            .expect("response bytes")
            .to_vec()
    }

    fn server_duplicate_content_length_response() -> Vec<u8> {
        let mut codec = Http2Codec::new(TransportDirection::Downstream);
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("server settings");
        let mut response = roxygen_core::message::HttpMessage::new();
        response.set_status_code(200).expect("response status");
        response
            .headers_mut()
            .add(HttpHeaderCode::ContentLength, b"100");
        response
            .headers_mut()
            .add(HttpHeaderCode::ContentLength, b"200");
        codec
            .generate(
                &mut output,
                EgressFrame::Headers {
                    stream: StreamId::new(1),
                    message: &response,
                    end_stream: true,
                    extra_headers: None,
                },
                &mut callback,
            )
            .expect("invalid response headers are serializable");
        output
            .coalesce(output.chain_length())
            .expect("invalid response wire")
            .to_vec()
    }

    fn peer_request_message_bytes(
        request: roxygen_core::message::HttpMessage,
        body: Option<BufQueue>,
        end_stream: bool,
    ) -> Vec<u8> {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate(&mut output, EgressFrame::ConnectionPreface, &mut callback)
            .expect("client preface");
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("client settings");
        let stream = codec.create_stream();
        codec
            .generate(
                &mut output,
                EgressFrame::Headers {
                    stream,
                    message: &request,
                    end_stream: end_stream && body.is_none(),
                    extra_headers: None,
                },
                &mut callback,
            )
            .expect("request headers");
        if let Some(body) = body {
            codec
                .generate(
                    &mut output,
                    EgressFrame::Body {
                        stream,
                        body,
                        padding: None,
                        end_stream,
                    },
                    &mut callback,
                )
                .expect("request body");
        }
        output
            .coalesce(output.chain_length())
            .expect("request wire")
            .to_vec()
    }

    fn peer_duplicate_content_length_request() -> Vec<u8> {
        let mut request = roxygen_core::message::HttpMessage::new();
        request.set_method(HttpMethod::Get).expect("request method");
        request.set_url(b"/", false).expect("request URL");
        request.set_http_version(1, 1);
        request
            .headers_mut()
            .set(HttpHeaderCode::Host, b"example.com");
        request
            .headers_mut()
            .add(HttpHeaderCode::ContentLength, b"100");
        request
            .headers_mut()
            .add(HttpHeaderCode::ContentLength, b"200");
        peer_request_message_bytes(request, None, true)
    }

    fn peer_duplicate_content_length_requests(count: usize) -> Vec<FixtureRead> {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate(&mut output, EgressFrame::ConnectionPreface, &mut callback)
            .expect("client preface");
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("client settings");
        let mut chunks = Vec::with_capacity(count);
        for index in 0..count {
            let mut request = roxygen_core::message::HttpMessage::new();
            request.set_method(HttpMethod::Get).expect("GET method");
            request
                .set_url(format!("/{index}").as_bytes(), false)
                .expect("request URL");
            request.set_http_version(1, 1);
            request
                .headers_mut()
                .set(HttpHeaderCode::Host, b"example.com");
            request
                .headers_mut()
                .add(HttpHeaderCode::ContentLength, b"100");
            request
                .headers_mut()
                .add(HttpHeaderCode::ContentLength, b"200");
            let stream = codec.create_stream();
            codec
                .generate(
                    &mut output,
                    EgressFrame::Headers {
                        stream,
                        message: &request,
                        end_stream: true,
                        extra_headers: None,
                    },
                    &mut callback,
                )
                .expect("duplicate content-length request");
            let bytes = output
                .coalesce(output.chain_length())
                .expect("duplicate content-length wire")
                .to_vec();
            chunks.push(FixtureRead::Data(bytes));
            output = BufQueue::new(1 << 20);
        }
        chunks
    }

    fn peer_content_length_mismatch_request() -> Vec<u8> {
        let mut request = roxygen_core::message::HttpMessage::new();
        request
            .set_method(HttpMethod::Post)
            .expect("request method");
        request.set_url(b"/", false).expect("request URL");
        request.set_http_version(1, 1);
        request
            .headers_mut()
            .set(HttpHeaderCode::Host, b"example.com");
        request
            .headers_mut()
            .set(HttpHeaderCode::ContentLength, b"200");
        peer_request_message_bytes(request, Some(queue(&[b'x'; 100])), true)
    }

    fn peer_incomplete_post_bytes(body_size: usize) -> Vec<u8> {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        let mut callback = IgnoreCodecEvents;
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate(&mut output, EgressFrame::ConnectionPreface, &mut callback)
            .expect("client preface");
        codec
            .generate_configured_settings(&mut output, &mut callback)
            .expect("client settings");
        let stream = codec.create_stream();
        let mut request = roxygen_core::message::HttpMessage::new();
        request
            .set_method(HttpMethod::Post)
            .expect("request method");
        request.set_url(b"/", false).expect("request URL");
        request.set_http_version(1, 1);
        request
            .headers_mut()
            .set(HttpHeaderCode::Host, b"example.com");
        request.headers_mut().set(
            HttpHeaderCode::ContentLength,
            body_size.to_string().as_bytes(),
        );
        codec
            .generate(
                &mut output,
                EgressFrame::Headers {
                    stream,
                    message: &request,
                    end_stream: false,
                    extra_headers: None,
                },
                &mut callback,
            )
            .expect("request headers");
        codec
            .generate(
                &mut output,
                EgressFrame::Body {
                    stream,
                    body: queue(&vec![b'x'; body_size]),
                    padding: None,
                    end_stream: false,
                },
                &mut callback,
            )
            .expect("incomplete request body");
        output
            .coalesce(output.chain_length())
            .expect("incomplete request bytes")
            .to_vec()
    }

    fn committed_test_headers(path: &[u8], eom: bool) -> HttpHeaderEvent {
        let mut message = HttpMessage::new();
        message.set_method(HttpMethod::Post).expect("POST request");
        message.set_url(path, false).expect("request URL");
        message.set_http_version(1, 1);
        message
            .headers_mut()
            .set(HttpHeaderCode::Host, b"example.com");
        HttpHeaderEvent::new(message, eom).expect("prepared request headers")
    }

    struct IgnoreCodecEvents;

    impl HttpCodecCallback for IgnoreCodecEvents {
        fn on_event(&mut self, _event: CodecEvent<'_>) {}
    }

    #[derive(Default)]
    struct EligibilityWire {
        body: std::collections::BTreeMap<StreamId, Vec<u8>>,
        statuses: Vec<(StreamId, u16)>,
        resets: Vec<(StreamId, H2ErrorCode)>,
        completed: Vec<StreamId>,
        trailers: Vec<(StreamId, Vec<u8>)>,
        pings: Vec<u64>,
    }

    impl HttpCodecCallback for EligibilityWire {
        fn on_event(&mut self, event: CodecEvent<'_>) {
            match event {
                CodecEvent::HeadersComplete {
                    stream,
                    mut message,
                } => {
                    self.statuses
                        .push((stream, message.status_code().expect("real response status")));
                }
                CodecEvent::Abort { stream, code } => self.resets.push((stream, code)),
                CodecEvent::Body { stream, body, .. } => {
                    for segment in body.segments() {
                        self.body
                            .entry(stream)
                            .or_default()
                            .extend_from_slice(segment);
                    }
                }
                CodecEvent::MessageComplete { stream, .. } => self.completed.push(stream),
                CodecEvent::TrailersComplete { stream, trailers } => {
                    self.trailers.push((
                        stream,
                        trailers.get_single_or_empty("x-source-finish").to_vec(),
                    ));
                }
                CodecEvent::PingReply { data } => self.pings.push(data),
                CodecEvent::Error { .. } => {
                    panic!("native source eligibility produced invalid H2 wire")
                }
                _ => {}
            }
        }
    }

    fn eligibility_wire(state: &RefCell<FixtureTransportState>) -> EligibilityWire {
        let wire = state.borrow().writes.concat();
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        for _ in 0..3 {
            codec.create_stream();
        }
        let mut decoded = EligibilityWire::default();
        let mut output = BufQueue::new(1 << 20);
        let result = codec.on_ingress(&queue(&wire), &mut decoded, &mut output);
        assert_eq!(result.consumed, wire.len());
        assert!(result.egress_results.iter().all(Result::is_ok));
        decoded
    }

    async fn eligibility_catch_unwind<Operation: Future>(
        operation: Operation,
    ) -> std::thread::Result<Operation::Output> {
        let mut operation = std::pin::pin!(operation);
        std::future::poll_fn(|context| {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                operation.as_mut().poll(context)
            })) {
                Ok(result) => result.map(Ok),
                Err(payload) => std::task::Poll::Ready(Err(payload)),
            }
        })
        .await
    }

    fn eligibility_frame(codec: &mut Http2Codec, frame: EgressFrame<'_>) -> Vec<u8> {
        let mut output = BufQueue::new(1 << 20);
        codec
            .generate(&mut output, frame, &mut IgnoreCodecEvents)
            .unwrap();
        output.coalesce(output.chain_length()).unwrap().to_vec()
    }

    fn eligibility_request(codec: &mut Http2Codec, urgency: u8) -> Vec<u8> {
        let stream = codec.create_stream();
        let mut message = roxygen_core::message::HttpMessage::new();
        message.set_method(HttpMethod::Get).unwrap();
        message.set_url(b"/eligibility", false).unwrap();
        message.set_http_version(1, 1);
        message
            .headers_mut()
            .set(HttpHeaderCode::Host, b"example.com");
        message.set_http_priority(HttpPriority::from_urgency_and_incremental(urgency, false));
        eligibility_frame(
            codec,
            EgressFrame::Headers {
                stream,
                message: &message,
                end_stream: true,
                extra_headers: None,
            },
        )
    }

    #[derive(Default)]
    struct CompleteCreditWire {
        frames: DecodedServerFrames,
        completed: Vec<StreamId>,
        trailers: Vec<(StreamId, Vec<u8>)>,
    }

    impl HttpCodecCallback for CompleteCreditWire {
        fn on_event(&mut self, event: CodecEvent<'_>) {
            if let CodecEvent::MessageComplete { stream, .. } = &event {
                self.completed.push(*stream);
            }
            if let CodecEvent::TrailersComplete { stream, trailers } = &event {
                self.trailers.push((
                    *stream,
                    trailers.get_single_or_empty("x-source-finish").to_vec(),
                ));
            }
            self.frames.on_event(event);
        }
    }

    fn complete_credit_wire(
        upstream: bool,
        state: &RefCell<FixtureTransportState>,
    ) -> CompleteCreditWire {
        let wire = state.borrow().writes.concat();
        let mut codec = Http2Codec::new(if upstream {
            TransportDirection::Downstream
        } else {
            TransportDirection::Upstream
        });
        if !upstream {
            assert_eq!(codec.create_stream(), StreamId::new(1));
        }
        let mut decoded = CompleteCreditWire::default();
        let mut output = BufQueue::new(1 << 20);
        let result = codec.on_ingress(&queue(&wire), &mut decoded, &mut output);
        assert_eq!(result.consumed, wire.len());
        assert!(result.egress_results.iter().all(Result::is_ok));
        decoded
    }

    async fn complete_credit_wait(condition: impl Fn() -> bool) {
        while !condition() {
            tokio::task::yield_now().await;
        }
    }

    #[derive(Default)]
    struct DecodedServerFrames {
        resets: Vec<(StreamId, H2ErrorCode)>,
        goaways: Vec<(StreamId, H2ErrorCode)>,
        control_frame_order: Vec<(u64, u8)>,
        header_goaway_order: Vec<(StreamId, u64)>,
        wire_offset: u64,
        header_end_offsets: Vec<(StreamId, u64)>,
        header_frame_lengths: Vec<(StreamId, u64)>,
        errors: Vec<(StreamId, HttpException)>,
        ping_requests: Vec<u64>,
        ping_replies: Vec<u64>,
        settings_acks: usize,
        settings: Vec<roxygen_codec::CodecSetting>,
        window_updates: Vec<(StreamId, u32)>,
        header_streams: Vec<StreamId>,
        header_statuses: Vec<(StreamId, u16)>,
        body_streams: Vec<StreamId>,
        body_bytes: usize,
        body_data: Vec<u8>,
        padding: u64,
        pushes: Vec<(StreamId, StreamId)>,
    }

    impl HttpCodecCallback for DecodedServerFrames {
        fn on_event(&mut self, event: CodecEvent<'_>) {
            if let CodecEvent::FrameHeader {
                stream,
                frame_type,
                length,
                ..
            } = &event
            {
                self.wire_offset += FRAME_HEADER_SIZE as u64 + *length;
                if *frame_type == u64::from(FrameType::HEADERS.as_u8()) {
                    self.header_end_offsets.push((*stream, self.wire_offset));
                    self.header_frame_lengths
                        .push((*stream, FRAME_HEADER_SIZE as u64 + *length));
                }
            }
            if let CodecEvent::FrameHeader {
                stream, frame_type, ..
            } = &event
                && (*frame_type == u64::from(FrameType::HEADERS.as_u8())
                    || *frame_type == u64::from(FrameType::GOAWAY.as_u8()))
            {
                self.header_goaway_order.push((*stream, *frame_type));
            }
            match event {
                CodecEvent::Error { stream, error, .. } => {
                    self.errors.push((stream, error.clone()));
                }
                CodecEvent::Abort { stream, code } => self.resets.push((stream, code)),
                CodecEvent::Goaway {
                    last_good_stream,
                    code,
                    ..
                } => self.goaways.push((last_good_stream, code)),
                CodecEvent::PingRequest { data } => self.ping_requests.push(data),
                CodecEvent::PingReply { data } => self.ping_replies.push(data),
                CodecEvent::SettingsAck => {
                    self.settings_acks = self.settings_acks.saturating_add(1)
                }
                CodecEvent::Settings { settings } => {
                    self.settings.extend_from_slice(&settings);
                }
                CodecEvent::WindowUpdate { stream, amount } => {
                    self.window_updates.push((stream, amount));
                }
                CodecEvent::HeadersComplete {
                    stream,
                    mut message,
                } => {
                    self.header_streams.push(stream);
                    if let Ok(status) = message.status_code() {
                        self.header_statuses.push((stream, status));
                    }
                }
                CodecEvent::Body {
                    stream,
                    body,
                    padding,
                } => {
                    self.body_streams.push(stream);
                    self.body_bytes = self.body_bytes.saturating_add(body.chain_length());
                    let length = body.chain_length();
                    self.body_data.extend_from_slice(
                        body.coalesce(length)
                            .expect("decoded body coalesces")
                            .as_ref(),
                    );
                    self.padding = self.padding.saturating_add(u64::from(padding));
                }
                CodecEvent::FrameHeader {
                    frame_type, flags, ..
                } if frame_type == u64::from(FrameType::GOAWAY.as_u8())
                    || frame_type == u64::from(FrameType::PING.as_u8()) =>
                {
                    self.control_frame_order.push((frame_type, flags));
                }
                CodecEvent::FrameHeader {
                    frame_type, length, ..
                } if frame_type == u64::from(FrameType::PADDING.as_u8()) => {
                    self.padding = self
                        .padding
                        .saturating_add(length.saturating_add(FRAME_HEADER_SIZE as u64));
                }
                CodecEvent::PushMessageBegin {
                    stream,
                    associated_stream,
                    ..
                } => self.pushes.push((stream, associated_stream)),
                _ => {}
            }
        }
    }

    fn decode_server_frames(wire: &[u8]) -> DecodedServerFrames {
        decode_server_frames_with_requests(wire, 1)
    }

    fn decode_server_frames_with_requests(
        wire: &[u8],
        local_requests: usize,
    ) -> DecodedServerFrames {
        let mut codec = Http2Codec::new(TransportDirection::Upstream);
        codec.egress_settings_mut().set(SettingsId::EnablePush, 1);
        for ordinal in 0..local_requests {
            assert_eq!(
                codec.create_stream(),
                StreamId::new((ordinal as u64).saturating_mul(2).saturating_add(1))
            );
        }
        let mut decoded = DecodedServerFrames::default();
        let mut output = BufQueue::new(1 << 20);
        let input = BufQueue::copy_from_slice(wire, wire.len()).expect("frame input fits");
        let result = codec.on_ingress(&input, &mut decoded, &mut output);
        assert_eq!(result.consumed, wire.len());
        assert!(result.egress_results.iter().all(Result::is_ok));
        decoded
    }

    fn decode_client_frames(wire: &[u8]) -> DecodedServerFrames {
        let mut codec = Http2Codec::new(TransportDirection::Downstream);
        let mut decoded = DecodedServerFrames {
            wire_offset: CONNECTION_PREFACE.len() as u64,
            ..DecodedServerFrames::default()
        };
        let mut output = BufQueue::new(1 << 20);
        let input = BufQueue::copy_from_slice(wire, wire.len()).expect("frame input fits");
        let result = codec.on_ingress(&input, &mut decoded, &mut output);
        assert_eq!(result.consumed, wire.len());
        assert!(result.egress_results.iter().all(Result::is_ok));
        decoded
    }

    fn security_frame(peer: &mut Http2Codec, frame: EgressFrame<'_>) -> Vec<u8> {
        let mut output = BufQueue::new(1 << 20);
        peer.generate(&mut output, frame, &mut IgnoreCodecEvents)
            .unwrap();
        output.coalesce(output.chain_length()).unwrap().to_vec()
    }

    async fn security_wait(mut ready: impl FnMut() -> bool) {
        while !ready() {
            tokio::task::yield_now().await;
        }
    }

    struct SecurityAdmissionWire {
        initial: Vec<u8>,
        refusal: Vec<u8>,
        trailers: Vec<u8>,
        later: Vec<u8>,
    }

    fn security_admission_wire(fragmented: bool) -> SecurityAdmissionWire {
        use roxygen_http2::frame;
        use roxygen_http2::hpack::HpackCodec;
        use roxygen_http2::hpack::HpackHeader;

        let mut peer = Http2Codec::new(TransportDirection::Upstream);
        let mut initial = security_frame(&mut peer, EgressFrame::ConnectionPreface);
        initial.extend(security_frame(
            &mut peer,
            EgressFrame::Settings { settings: &[] },
        ));
        let fields = [
            HpackHeader::new(b":method", b"POST"),
            HpackHeader::new(b":scheme", b"https"),
            HpackHeader::new(b":authority", b"example.com"),
            HpackHeader::new(b":path", b"/"),
        ];
        let mut encoder = HpackCodec::new();
        let mut wire = BufQueue::new(4096);
        frame::write_headers(
            &mut wire,
            queue(&encoder.encode(&fields)),
            1,
            None,
            false,
            true,
        )
        .unwrap();
        initial.extend(wire.coalesce(wire.chain_length()).unwrap().as_ref());

        let inserted = HpackHeader::new(b"x-refused", b"preserved");
        let mut refused_fields = fields.to_vec();
        refused_fields.push(inserted.clone());
        let encoded = encoder.encode(&refused_fields);
        let first = if fragmented { 1 } else { encoded.len() };
        let mut wire = BufQueue::new(4096);
        frame::write_headers(
            &mut wire,
            queue(&encoded[..first]),
            3,
            None,
            false,
            !fragmented,
        )
        .unwrap();
        if fragmented {
            frame::write_continuation(&mut wire, 3, true, queue(&encoded[first..])).unwrap();
        }
        let refusal = wire.coalesce(wire.chain_length()).unwrap().to_vec();

        // A literal without indexing leaves the refused block's newest entry at index 62.
        let mut wire = BufQueue::new(4096);
        frame::write_headers(
            &mut wire,
            queue(b"\x00\x06x-tail\x04done"),
            1,
            None,
            true,
            true,
        )
        .unwrap();
        let trailers = wire.coalesce(wire.chain_length()).unwrap().to_vec();
        let mut encoded = encoder.encode(&fields);
        let indexed = encoder.encode(&[inserted]);
        assert_eq!(indexed, [0xbe]);
        encoded.extend(indexed);
        let mut wire = BufQueue::new(4096);
        frame::write_headers(&mut wire, queue(&encoded), 5, None, true, true).unwrap();
        SecurityAdmissionWire {
            initial,
            refusal,
            trailers,
            later: wire.coalesce(wire.chain_length()).unwrap().to_vec(),
        }
    }

    async fn security_consume_trailers(mut source: HttpSourceHolder) {
        let mut trailer_seen = false;
        loop {
            let event = source.read_body_event(u32::MAX).await.unwrap();
            let eom = event.eom();
            match event.into_kind() {
                HttpBodyEventKind::Trailers(trailers) => {
                    assert_eq!(trailers.get_single_or_empty("x-tail"), b"done");
                    trailer_seen = true;
                }
                HttpBodyEventKind::Suspend(resume) => {
                    let _ = resume.await;
                }
                _ => {}
            }
            if eom {
                break;
            }
        }
        assert!(trailer_seen);
    }
}
