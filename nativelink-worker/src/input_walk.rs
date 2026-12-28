// Copyright 2026 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Counters of one input-directory walk (`collect_download_links`), read
//! into the action's "Action finished" record and its "Slow input walk"
//! line. Measurement only: nothing in the walk reads them back.

use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::sync::Arc;

use nativelink_util::common::DigestInfo;
use parking_lot::Mutex;

use crate::action_usage::{InputDirectoryPath, InputWalkUsage, SlowDirectoryFetch};
use crate::constants::SLOW_INPUT_WALK_TRACE_DIRECTORIES;

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn millis(nanos: u64) -> u64 {
    Duration::from_nanos(nanos).as_millis() as u64
}

/// Summed wall time and number of calls of one phase.
#[derive(Debug, Default)]
struct Phase {
    nanos: AtomicU64,
    count: AtomicU64,
}

impl Phase {
    fn add(&self, duration: Duration) {
        self.nanos.fetch_add(nanos(duration), Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    fn millis(&self) -> u64 {
        millis(self.nanos.load(Ordering::Relaxed))
    }

    fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
}

/// The counters of the walk running on this task. Every directory of one
/// walk is fetched on the walk's own task (its levels are polled by
/// `buffer_unordered`, not spawned), so the counters are atomics touched by
/// one task at a time and the slowest list's lock is uncontended; it is
/// taken only by a call slower than every call it already holds.
#[derive(Debug)]
pub struct InputWalkStats {
    root: String,
    dir_permit_wait: Phase,
    dir_fetch: Phase,
    dir_fetch_max_nanos: AtomicU64,
    cache_hit: Phase,
    decode_fast: Phase,
    fill_slow: Phase,
    joined: Phase,
    mounts_prepare: Phase,
    max_depth: AtomicU64,
    /// The fastest call in a full `slowest`, so faster calls skip the lock.
    slowest_floor_nanos: AtomicU64,
    slowest: Mutex<Vec<SlowDirectoryFetch>>,
}

tokio::task_local! {
    /// The counters of the walk in scope, if any; a no-op outside one.
    pub static INPUT_WALK_STATS: Arc<InputWalkStats>;
}

impl InputWalkStats {
    /// Counters for a walk whose input root is materialized at `root`.
    pub fn new(root: &str) -> Self {
        Self {
            root: root.to_owned(),
            dir_permit_wait: Phase::default(),
            dir_fetch: Phase::default(),
            dir_fetch_max_nanos: AtomicU64::new(0),
            cache_hit: Phase::default(),
            decode_fast: Phase::default(),
            fill_slow: Phase::default(),
            joined: Phase::default(),
            mounts_prepare: Phase::default(),
            max_depth: AtomicU64::new(0),
            slowest_floor_nanos: AtomicU64::new(0),
            slowest: Mutex::new(Vec::with_capacity(SLOW_INPUT_WALK_TRACE_DIRECTORIES + 1)),
        }
    }

    pub fn record_permit_wait(&self, waited: Duration) {
        self.dir_permit_wait.add(waited);
    }

    pub fn record_mounts_prepare(&self, took: Duration) {
        self.mounts_prepare.add(took);
    }

    pub fn record_depth(&self, depth: u64) {
        self.max_depth.fetch_max(depth, Ordering::Relaxed);
    }

    /// One `input_directory` call for the directory materialized at `path`:
    /// the way it took, or `None` when it failed.
    pub fn record_fetch(
        &self,
        path: &str,
        digest: DigestInfo,
        path_taken: Option<InputDirectoryPath>,
        took: Duration,
    ) {
        self.dir_fetch.add(took);
        let took_nanos = nanos(took);
        self.dir_fetch_max_nanos
            .fetch_max(took_nanos, Ordering::Relaxed);
        let Some(path_taken) = path_taken else {
            return;
        };
        match path_taken {
            InputDirectoryPath::CacheHit => &self.cache_hit,
            InputDirectoryPath::DecodeFast => &self.decode_fast,
            InputDirectoryPath::FillSlow => &self.fill_slow,
            InputDirectoryPath::Joined => &self.joined,
        }
        .add(took);
        if took_nanos <= self.slowest_floor_nanos.load(Ordering::Relaxed) {
            return;
        }
        let mut slowest = self.slowest.lock();
        let relative = path
            .strip_prefix(self.root.as_str())
            .map(|rest| rest.trim_start_matches('/'))
            .unwrap_or(path);
        slowest.push(SlowDirectoryFetch {
            path: if relative.is_empty() { ".".to_owned() } else { relative.to_owned() },
            digest,
            path_taken,
            elapsed: took,
        });
        slowest.sort_by(|a, b| b.elapsed.cmp(&a.elapsed));
        slowest.truncate(SLOW_INPUT_WALK_TRACE_DIRECTORIES);
        if slowest.len() == SLOW_INPUT_WALK_TRACE_DIRECTORIES
            && let Some(fastest) = slowest.last()
        {
            self.slowest_floor_nanos
                .store(nanos(fastest.elapsed), Ordering::Relaxed);
        }
    }

    pub fn usage(&self) -> InputWalkUsage {
        InputWalkUsage {
            dir_permit_wait_ms: self.dir_permit_wait.millis(),
            dir_fetch_ms: self.dir_fetch.millis(),
            dir_fetch_count: self.dir_fetch.count(),
            dir_fetch_max_ms: millis(self.dir_fetch_max_nanos.load(Ordering::Relaxed)),
            dir_cache_hit_ms: self.cache_hit.millis(),
            dir_cache_hit_count: self.cache_hit.count(),
            dir_decode_fast_ms: self.decode_fast.millis(),
            dir_decode_fast_count: self.decode_fast.count(),
            dir_fill_slow_ms: self.fill_slow.millis(),
            dir_fill_slow_count: self.fill_slow.count(),
            dir_joined_ms: self.joined.millis(),
            dir_joined_count: self.joined.count(),
            mounts_prepare_ms: self.mounts_prepare.millis(),
            mounts_prepare_count: self.mounts_prepare.count(),
            walk_max_depth: self.max_depth.load(Ordering::Relaxed),
        }
    }

    /// The slowest calls, slowest first.
    pub fn slowest(&self) -> Vec<SlowDirectoryFetch> {
        self.slowest.lock().clone()
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use nativelink_util::common::DigestInfo;

    use super::InputWalkStats;
    use crate::action_usage::InputDirectoryPath;
    use crate::constants::SLOW_INPUT_WALK_TRACE_DIRECTORIES;

    #[test]
    fn keeps_the_slowest_calls_and_sums_each_way() {
        let stats = InputWalkStats::new("/work/op");
        let ways = [
            InputDirectoryPath::CacheHit,
            InputDirectoryPath::DecodeFast,
            InputDirectoryPath::FillSlow,
            InputDirectoryPath::Joined,
        ];
        for ms in 1..=20_u64 {
            let way = ways[(ms % 4) as usize];
            let path = if ms == 20 { "/work/op".to_owned() } else { format!("/work/op/d{ms}") };
            stats.record_fetch(&path, DigestInfo::new([0; 32], ms), Some(way), Duration::from_millis(ms));
        }
        stats.record_fetch("/work/op/failed", DigestInfo::new([0; 32], 0), None, Duration::from_millis(100));
        stats.record_depth(3);
        stats.record_depth(1);
        stats.record_permit_wait(Duration::from_micros(600));
        stats.record_permit_wait(Duration::from_micros(600));
        stats.record_mounts_prepare(Duration::from_millis(4));

        let usage = stats.usage();
        assert_eq!(usage.dir_fetch_count, 21);
        assert_eq!(usage.dir_fetch_ms, 310);
        assert_eq!(usage.dir_fetch_max_ms, 100);
        // ms % 4 == 0: 4, 8, 12, 16, 20.
        assert_eq!((usage.dir_cache_hit_ms, usage.dir_cache_hit_count), (60, 5));
        assert_eq!((usage.dir_decode_fast_ms, usage.dir_decode_fast_count), (45, 5));
        assert_eq!((usage.dir_fill_slow_ms, usage.dir_fill_slow_count), (50, 5));
        assert_eq!((usage.dir_joined_ms, usage.dir_joined_count), (55, 5));
        assert_eq!(usage.dir_permit_wait_ms, 1);
        assert_eq!((usage.mounts_prepare_ms, usage.mounts_prepare_count), (4, 1));
        assert_eq!(usage.walk_max_depth, 3);

        let slowest = stats.slowest();
        assert_eq!(slowest.len(), SLOW_INPUT_WALK_TRACE_DIRECTORIES);
        let paths: Vec<&str> = slowest.iter().map(|fetch| fetch.path.as_str()).collect();
        assert_eq!(paths, [".", "d19", "d18", "d17", "d16"]);
        assert_eq!(slowest[0].path_taken, InputDirectoryPath::CacheHit);
        assert_eq!(slowest[0].elapsed, Duration::from_millis(20));
    }
}
