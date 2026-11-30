/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A bounded record of streams that closed other than after the peer ended them.

use std::collections::VecDeque;

/// The most streams the record keeps. It needs a stream only while the peer's frames on it can
/// still be in flight, and a peer that keeps to a concurrency limit of 100 streams has at most
/// that many streams with frames in flight.
const MAX_CLOSED_STREAMS: usize = 128;

/// How a stream closed, when not after the peer ended it. A later variant overrides an earlier
/// one for the same stream.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum ClosedBy {
    /// The session dropped the stream before the peer ended it, and neither side reset it.
    Abandoned,
    /// The peer reset the stream.
    PeerReset,
    /// This endpoint reset the stream, or raised a stream error that the session answers with a
    /// reset. The peer may have sent frames before the reset reached it.
    LocalReset,
}

/// What the record knows about a stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Recorded {
    Closed(ClosedBy),
    /// The stream is at or below one that the record evicted, so how it closed is unknown.
    Forgotten,
    /// The stream closed after the peer ended it, or never opened.
    Unrecorded,
}

#[derive(Debug, Default)]
pub(crate) struct ClosedStreams {
    /// Sorted by stream. The first record allocates room for all `MAX_CLOSED_STREAMS` entries,
    /// so it never reallocates.
    streams: VecDeque<(u32, ClosedBy)>,
    /// The highest stream evicted from `streams`. How a stream at or below it closed is unknown.
    forgotten_through: u32,
}

impl ClosedStreams {
    #[cold]
    #[inline(never)]
    pub(crate) fn record(&mut self, stream: u32, by: ClosedBy) {
        let mut index = match self.position(stream) {
            Ok(index) => {
                let recorded = &mut self.streams[index].1;
                *recorded = (*recorded).max(by);
                return;
            }
            Err(index) => index,
        };
        if self.streams.len() == MAX_CLOSED_STREAMS {
            // A full record evicts the lowest stream, even `stream` itself.
            if index == 0 {
                self.forgotten_through = self.forgotten_through.max(stream);
                return;
            }
            if let Some((lowest, _)) = self.streams.pop_front() {
                self.forgotten_through = self.forgotten_through.max(lowest);
            }
            index -= 1;
        } else if self.streams.capacity() == 0 {
            self.streams.reserve_exact(MAX_CLOSED_STREAMS);
        }
        self.streams.insert(index, (stream, by));
    }

    pub(crate) fn lookup(&self, stream: u32) -> Recorded {
        match self.position(stream) {
            Ok(index) => Recorded::Closed(self.streams[index].1),
            Err(_) if stream <= self.forgotten_through => Recorded::Forgotten,
            Err(_) => Recorded::Unrecorded,
        }
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.streams.capacity()
    }

    fn position(&self, stream: u32) -> Result<usize, usize> {
        self.streams
            .binary_search_by_key(&stream, |&(recorded, _)| recorded)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// A map capped at `MAX_CLOSED_STREAMS` by evicting its lowest stream after each insert,
    /// which `ClosedStreams` must match.
    #[derive(Default)]
    struct Model {
        streams: BTreeMap<u32, ClosedBy>,
        forgotten_through: u32,
    }

    impl Model {
        fn record(&mut self, stream: u32, by: ClosedBy) {
            let recorded = self.streams.entry(stream).or_insert(by);
            *recorded = (*recorded).max(by);
            if self.streams.len() > MAX_CLOSED_STREAMS
                && let Some((lowest, _)) = self.streams.pop_first()
            {
                self.forgotten_through = self.forgotten_through.max(lowest);
            }
        }

        fn lookup(&self, stream: u32) -> Recorded {
            match self.streams.get(&stream) {
                Some(by) => Recorded::Closed(*by),
                None if stream <= self.forgotten_through => Recorded::Forgotten,
                None => Recorded::Unrecorded,
            }
        }
    }

    /// SplitMix64, for deterministic pseudo-random streams.
    fn mix(seed: u64) -> u64 {
        let mut value = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^ (value >> 31)
    }

    /// Each run records streams scattered around a rising base, so streams arrive out of order,
    /// repeat, and land below the evicted ones. A small spread mostly repeats streams and a wide
    /// one mostly records streams that are evicted at once.
    #[test]
    fn matches_a_capped_map_over_random_streams() {
        const BY: [ClosedBy; 3] = [
            ClosedBy::Abandoned,
            ClosedBy::PeerReset,
            ClosedBy::LocalReset,
        ];
        for (run, spread) in [4_u32, 64, 256, 1024].into_iter().enumerate() {
            let mut closed = ClosedStreams::default();
            let mut model = Model::default();
            assert_eq!(closed.capacity(), 0);
            let mut base = spread;
            for step in 0..20_000 {
                let [a, b, c, d, e, f, ..] = mix(((run as u64) << 32) | step).to_le_bytes();
                base += u32::from(a % 3);
                let stream = base + u32::from(u16::from_le_bytes([b, c])) % spread - spread / 2;
                let by = BY[usize::from(d) % BY.len()];
                closed.record(stream, by);
                model.record(stream, by);
                let below = u32::from(u16::from_le_bytes([e, f])) % (4 * spread);
                let probe = (base + spread).saturating_sub(below);
                for stream in [stream, probe] {
                    assert_eq!(
                        closed.lookup(stream),
                        model.lookup(stream),
                        "run {run} step {step} stream {stream}"
                    );
                }
                assert!(
                    closed
                        .streams
                        .iter()
                        .copied()
                        .eq(model.streams.iter().map(|(&stream, &by)| (stream, by))),
                    "run {run} step {step}"
                );
                assert_eq!(closed.forgotten_through, model.forgotten_through);
                assert_eq!(closed.capacity(), MAX_CLOSED_STREAMS);
            }
        }
    }

    #[test]
    fn a_reset_overrides_an_abandoned_stream_and_a_local_reset_wins() {
        let mut closed = ClosedStreams::default();
        closed.record(1, ClosedBy::Abandoned);
        closed.record(1, ClosedBy::PeerReset);
        assert_eq!(closed.lookup(1), Recorded::Closed(ClosedBy::PeerReset));
        closed.record(1, ClosedBy::LocalReset);
        closed.record(1, ClosedBy::PeerReset);
        assert_eq!(closed.lookup(1), Recorded::Closed(ClosedBy::LocalReset));
        assert_eq!(closed.lookup(3), Recorded::Unrecorded);
    }

    #[test]
    fn eviction_forgets_the_lowest_streams() {
        let mut closed = ClosedStreams::default();
        for index in 0..=MAX_CLOSED_STREAMS as u32 {
            closed.record(2 * index + 3, ClosedBy::LocalReset);
        }
        // Stream 3 was evicted, so stream 1, which was never recorded, is unknown too.
        assert_eq!(closed.lookup(1), Recorded::Forgotten);
        assert_eq!(closed.lookup(3), Recorded::Forgotten);
        assert_eq!(closed.lookup(5), Recorded::Closed(ClosedBy::LocalReset));
        let highest = 2 * MAX_CLOSED_STREAMS as u32 + 3;
        assert_eq!(
            closed.lookup(highest),
            Recorded::Closed(ClosedBy::LocalReset)
        );
        assert_eq!(closed.lookup(highest + 2), Recorded::Unrecorded);
        // A full record evicts the lowest stream, even the one just recorded.
        closed.record(1, ClosedBy::PeerReset);
        assert_eq!(closed.lookup(1), Recorded::Forgotten);
        assert_eq!(closed.lookup(5), Recorded::Closed(ClosedBy::LocalReset));
        closed.record(highest + 2, ClosedBy::Abandoned);
        assert_eq!(closed.lookup(5), Recorded::Forgotten);
        assert_eq!(
            closed.lookup(highest + 2),
            Recorded::Closed(ClosedBy::Abandoned)
        );
    }
}
