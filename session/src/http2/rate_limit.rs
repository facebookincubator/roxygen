/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::time::Duration;
use std::time::Instant;

use roxygen_core::error::HttpError;
use roxygen_core::error::HttpErrorCode;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RateLimitConfig {
    pub maximum: u64,
    pub interval: Duration,
    pub minimum: u64,
}

impl RateLimitConfig {
    pub const fn new(maximum: u64, interval: Duration, minimum: u64) -> Self {
        Self {
            maximum,
            interval,
            minimum,
        }
    }

    /// Whether the effective limit, the larger of `maximum` and `minimum`, never trips.
    pub const fn is_unbounded(&self) -> bool {
        let limit = if self.maximum > self.minimum {
            self.maximum
        } else {
            self.minimum
        };
        limit == u64::MAX
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Http2RateLimitConfig {
    pub control_frames: RateLimitConfig,
    pub header_frames: RateLimitConfig,
    pub resets: RateLimitConfig,
    pub direct_errors: RateLimitConfig,
}

impl Http2RateLimitConfig {
    /// Whether every category is unbounded.
    pub const fn is_unbounded(&self) -> bool {
        self.control_frames.is_unbounded()
            && self.header_frames.is_unbounded()
            && self.resets.is_unbounded()
            && self.direct_errors.is_unbounded()
    }
}

impl Default for Http2RateLimitConfig {
    fn default() -> Self {
        Self {
            control_frames: RateLimitConfig::new(50_000, Duration::from_millis(100), 100),
            header_frames: RateLimitConfig::new(50_000, Duration::from_millis(100), 100),
            resets: RateLimitConfig::new(1_000, Duration::from_millis(100), 100),
            direct_errors: RateLimitConfig::new(100, Duration::from_millis(100), 50),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RateLimitKind {
    ControlFrames,
    HeaderFrames,
    Resets,
    DirectErrors,
}

#[derive(Clone, Copy, Debug)]
struct Counter {
    config: RateLimitConfig,
    started: Option<Instant>,
    count: u64,
    breached: bool,
}

impl Counter {
    fn new(config: RateLimitConfig) -> Self {
        Self {
            config,
            started: None,
            count: 0,
            breached: false,
        }
    }

    fn record(&mut self, now: Instant) {
        if self
            .started
            .is_some_and(|started| now.duration_since(started) >= self.config.interval)
        {
            self.roll();
        }
        self.started.get_or_insert(now);
        self.count = self.count.saturating_add(1);
        if self.count > self.config.maximum.max(self.config.minimum) {
            self.breached = true;
        }
    }

    fn roll(&mut self) {
        self.started = None;
        self.count = 0;
        self.breached = false;
    }
}

pub(crate) struct Http2RateLimiter {
    counters: [Counter; 4],
}

impl Http2RateLimiter {
    pub fn new(config: Http2RateLimitConfig) -> Self {
        Self {
            counters: [
                Counter::new(config.control_frames),
                Counter::new(config.header_frames),
                Counter::new(config.resets),
                Counter::new(config.direct_errors),
            ],
        }
    }

    pub(crate) fn is_unbounded(&self, kind: RateLimitKind) -> bool {
        self.counters[kind as usize].config.is_unbounded()
    }

    pub fn record(&mut self, kind: RateLimitKind, now: Instant) -> bool {
        let counter = &mut self.counters[kind as usize];
        counter.record(now);
        counter.breached
    }
}

/// The connection error a breach of `kind` raises.
#[cold]
#[inline(never)]
pub(crate) fn rate_limit_exceeded(kind: RateLimitKind) -> HttpError {
    HttpError::with_message(
        HttpErrorCode::CANCEL,
        match kind {
            RateLimitKind::ControlFrames => b"HTTP/2 control-frame rate limit exceeded".as_slice(),
            RateLimitKind::HeaderFrames => b"HTTP/2 header rate limit exceeded",
            RateLimitKind::Resets => b"HTTP/2 reset rate limit exceeded",
            RateLimitKind::DirectErrors => b"HTTP/2 direct-error rate limit exceeded",
        },
    )
}
