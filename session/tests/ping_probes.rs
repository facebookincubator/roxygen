/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! PING probe configuration: the defaults, and which drivers take a nonzero interval. Probe
//! scheduling itself runs in the owned upstream event tests.
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::panic::resume_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use futures::FutureExt;
use roxygen_core::buf_queue::BufQueue;
use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;
use roxygen_core::events::HttpBodyEvent;
use roxygen_core::events::HttpHeaderEvent;
use roxygen_core::ids::StreamId;
use roxygen_core::ingress_completion::IngressCompletion;
use roxygen_core::message::HttpMessage;
use roxygen_core::stream_source::HttpIngressBody;
use roxygen_core::stream_source::HttpStreamSourceOwner;
use roxygen_http2::settings::SettingsId;
use roxygen_runtime::cancellation::CancellationToken;
use roxygen_runtime::driver::WorkerDriver;
use roxygen_runtime::worker::WorkerContext;
use roxygen_transport::byte_event::ByteEventWriteFlags;
use roxygen_transport::byte_stream::LocalTransportFuture;
use roxygen_transport::byte_stream::TransportWriteError;
use roxygen_transport::byte_stream::WriteInfo;
use tokio::runtime::Builder;
use tokio::task::LocalSet;

use crate::driver::SessionConfig;
use crate::driver::SessionRead;
use crate::driver::SessionTransport;
use crate::http2::Http2SessionConfig;
use crate::http2::PingProbeConfig;
use crate::http2::rate_limit::Http2RateLimitConfig;
use crate::http2::rate_limit::RateLimitConfig;
use crate::owned_h2::OwnedH2Application;
use crate::owned_h2::OwnedH2Exchange;
use crate::owned_h2::OwnedH2Options;
use crate::owned_h2::OwnedH2Session;
use crate::owned_h2::OwnedH2UpstreamSession;

/// Virtual time: every test runs on a paused clock.
const TEST_DEADLINE: Duration = Duration::from_secs(120);
const INTERVAL: Duration = Duration::from_secs(1);
const TIMEOUT: Duration = Duration::from_secs(1);

fn run_paused(
    test: impl FnOnce(WorkerContext) -> Pin<Box<dyn Future<Output = ()>>> + Send + 'static,
) {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("current-thread runtime");
    let result = runtime.block_on(LocalSet::new().run_until(async move {
        let (worker, driver) = WorkerDriver::new(16).expect("worker driver");
        let call = worker
            .call_local(move |context| {
                let worker = context.handle().clone();
                async move {
                    let result =
                        AssertUnwindSafe(tokio::time::timeout(TEST_DEADLINE, test(context)))
                            .catch_unwind()
                            .await;
                    worker.begin_shutdown();
                    result
                }
            })
            .expect("worker call");
        let (_, result) = tokio::join!(driver, call);
        result.expect("worker call completed")
    }));
    match result {
        Ok(Ok(())) => {}
        Ok(Err(_)) => panic!("the test exceeded its deadline"),
        Err(payload) => resume_unwind(payload),
    }
}

fn probes(immediate: bool) -> PingProbeConfig {
    PingProbeConfig {
        interval: INTERVAL,
        timeout: TIMEOUT,
        extend_interval_on_ingress: true,
        immediate,
    }
}

/// A config with the connection read, stream read, and write timeouts disabled.
fn untimed() -> SessionConfig {
    SessionConfig {
        read_timeout: Duration::ZERO,
        stream_read_timeout: Duration::ZERO,
        write_timeout: Duration::ZERO,
        ..SessionConfig::default()
    }
}

/// A transport whose reads stay pending; configuration tests never run a driver on it.
struct Wire;
struct WireTransport;

impl Wire {
    fn new() -> Self {
        Self
    }
    fn transport(&self) -> Rc<dyn SessionTransport> {
        Rc::new(WireTransport)
    }
}

impl SessionTransport for WireTransport {
    fn read(
        &self,
        _context: &WorkerContext,
        _maximum: usize,
        _allocation_size: usize,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<SessionRead, HttpError>> {
        Box::pin(std::future::pending())
    }
    fn write(
        &self,
        _context: &WorkerContext,
        data: BufQueue,
        _flags: ByteEventWriteFlags,
        _timeout: Duration,
        _cancellation: CancellationToken,
    ) -> LocalTransportFuture<Result<WriteInfo, TransportWriteError>> {
        let bytes_written = data.chain_length();
        Box::pin(std::future::ready(Ok(WriteInfo { bytes_written })))
    }
    fn shutdown_write(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        Ok(())
    }
    fn close(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        Ok(())
    }
    fn close_with_reset(&self, _context: &WorkerContext) -> Result<(), HttpError> {
        Ok(())
    }
}

/// An owned HTTP/2 application whose exchanges never respond.
struct NoExchanges;

struct NoExchange;

impl OwnedH2Exchange for NoExchange {
    fn request(&mut self, _head: Box<HttpMessage>, _body: HttpStreamSourceOwner, _eom: bool) {}

    fn request_body(&mut self, _head: Box<HttpMessage>, _body: HttpIngressBody, _eom: bool) {}

    fn poll_headers(
        &mut self,
        _context: &mut Context<'_>,
    ) -> Poll<Result<HttpHeaderEvent, HttpError>> {
        Poll::Pending
    }

    fn poll_body(
        &mut self,
        _context: &mut Context<'_>,
        _maximum: u32,
    ) -> Poll<Result<HttpBodyEvent, HttpError>> {
        Poll::Pending
    }

    fn cancel(&mut self, _error: &HttpError, _peer_reset: bool) {}

    fn response_complete(&mut self) {}

    fn complete(self) {}
}

impl OwnedH2Application for NoExchanges {
    type Exchange = NoExchange;

    fn new_exchange(&self, _stream: StreamId, _ingress: IngressCompletion) -> NoExchange {
        NoExchange
    }
}

/// The owned driver's supported configuration, as its own tests build it.
fn owned_options(
    context: WorkerContext,
    upstream: bool,
    ping_probes: Option<PingProbeConfig>,
) -> OwnedH2Options {
    let unlimited = RateLimitConfig::new(u64::MAX, Duration::from_millis(100), 0);
    OwnedH2Options {
        context,
        transport: Wire::new().transport(),
        io: SessionConfig {
            drain_request_body_on_drop: !upstream,
            ingress_buffer_limit: 1 << 20,
            ..untimed()
        },
        http2: Http2SessionConfig {
            settings: if upstream {
                vec![roxygen_codec::CodecSetting {
                    identifier: SettingsId::EnablePush.as_u16(),
                    value: 0,
                }]
            } else {
                Vec::new()
            },
            double_goaway_drain: !upstream,
            goaway_timeout: Duration::ZERO,
            rate_limits: Http2RateLimitConfig {
                control_frames: unlimited,
                header_frames: unlimited,
                resets: unlimited,
                direct_errors: unlimited,
            },
            ping_probes,
            ..Http2SessionConfig::default()
        },
    }
}

#[test]
fn owned_h2_downstream_rejects_a_nonzero_probe_interval() {
    run_paused(|context| {
        Box::pin(async move {
            let cases = [
                (None, true),
                (Some(PingProbeConfig::default()), true),
                (
                    Some(PingProbeConfig {
                        timeout: TIMEOUT,
                        immediate: true,
                        ..PingProbeConfig::default()
                    }),
                    true,
                ),
                (Some(probes(false)), false),
            ];
            for (ping_probes, builds) in cases {
                let downstream = OwnedH2Session::new(
                    NoExchanges,
                    owned_options(context.clone(), false, ping_probes),
                );
                match downstream {
                    Ok(_) => assert!(builds, "{ping_probes:?} built a downstream driver"),
                    Err(error) => {
                        assert!(!builds, "{ping_probes:?} was rejected: {error:?}");
                        assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
                    }
                }
                // The upstream driver runs the probes, so every case builds there.
                OwnedH2UpstreamSession::new(owned_options(context.clone(), true, ping_probes))
                    .expect("the upstream driver takes the probes");
            }
        })
    });
}
#[test]
fn default_probes_are_disabled() {
    let default = PingProbeConfig::default();
    assert_eq!(default.interval, Duration::ZERO);
    assert_eq!(default.timeout, Duration::ZERO);
    assert!(default.extend_interval_on_ingress);
    assert!(!default.immediate);
    assert!(Http2SessionConfig::default().ping_probes.is_none());
}

#[test]
fn nonzero_interval_with_zero_timeout_is_rejected() {
    run_paused(|context| {
        Box::pin(async move {
            let ping_probes = Some(PingProbeConfig {
                interval: INTERVAL,
                ..PingProbeConfig::default()
            });
            let Err(error) = OwnedH2UpstreamSession::new(owned_options(context, true, ping_probes))
            else {
                panic!("a nonzero interval with a zero timeout builds a driver");
            };
            assert_eq!(error.code(), HttpErrorCode::INVALID_STATE_TRANSITION);
        })
    });
}
