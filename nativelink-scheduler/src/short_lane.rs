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

//! Stable partition of the young suffix of each execution priority.
//!
//! Fairness theorem: in every pass begun at least `SHORT_LANE_MAX_AGE` after
//! insertion, no later short action moves ahead of this action. The aged
//! prefix streams unchanged, and only younger longs enter the deferred FIFO.
//! Thus even an endless supply of shorts loses its advantage after that age.
//! This bounds extra precedence, not elapsed time to a free, eligible worker.
//! Existing capacity backfill and concurrent dispatch completion still apply.

use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::VecDeque;
use std::time::UNIX_EPOCH;

use lru::LruCache;
use nativelink_util::action_kind::{ActionKind, ProgramName, TargetKey};
use nativelink_util::action_messages::{ActionInfo, ActionResult};
use parking_lot::Mutex;

use crate::constants::{
    SHORT_LANE_HISTORY_KEYS, SHORT_LANE_KEY_BYTES, SHORT_LANE_MAX_AGE, SHORT_LANE_SAMPLES,
    SHORT_LANE_THRESHOLD,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Key(ActionKind, TargetKey, Option<ProgramName>);

impl Key {
    fn from_action(info: &ActionInfo) -> Option<Self> {
        let target = info.target.as_ref()?;
        let bytes = target.0.len() + info.program.as_ref().map_or(0, |p| p.0.len());
        (bytes <= SHORT_LANE_KEY_BYTES)
            .then(|| Self(info.action_kind, target.clone(), info.program.clone()))
    }
}

#[derive(Default)]
struct Recent {
    samples: [Duration; SHORT_LANE_SAMPLES],
    next: usize,
}

impl Recent {
    const fn record(&mut self, duration: Duration) {
        self.samples[self.next] = duration;
        self.next = (self.next + 1) % SHORT_LANE_SAMPLES;
    }

    fn short_prediction(&self) -> Option<Duration> {
        self.samples
            .iter()
            .copied()
            .max()
            .filter(|d| *d < SHORT_LANE_THRESHOLD)
    }
}

/// Per scheduler, evicted by last completion. Queue scans do not refresh keys.
#[derive(Debug)]
pub(crate) struct History(Mutex<LruCache<Key, Recent>>);

impl Default for History {
    fn default() -> Self {
        Self(Mutex::new(LruCache::new(
            NonZeroUsize::new(SHORT_LANE_HISTORY_KEYS).expect("nonzero history capacity"),
        )))
    }
}

impl History {
    pub(crate) fn record(&self, info: &ActionInfo, result: &ActionResult) {
        let metadata = &result.execution_metadata;
        let start = metadata.execution_start_timestamp;
        if result.error.is_none()
            && start > UNIX_EPOCH
            && let Ok(duration) = metadata.execution_completed_timestamp.duration_since(start)
            && !duration.is_zero()
            && let Some(key) = Key::from_action(info)
        {
            self.0
                .lock()
                .get_or_insert_mut(key, Recent::default)
                .record(duration);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.lock().is_empty()
    }

    pub(crate) fn predict(&self, info: &ActionInfo) -> Option<Duration> {
        let key = Key::from_action(info)?;
        self.0.lock().peek(&key)?.short_prediction()
    }
}

pub(crate) struct Promotion {
    pub(crate) prediction: Duration,
    pub(crate) passed: usize,
}

/// Input is already sorted by descending priority, then FIFO including ties.
/// Drain ready rows before listing more, so a short can dispatch immediately.
pub(crate) struct Lane<T> {
    priority: Option<i32>,
    deferred: VecDeque<(T, Option<Promotion>)>,
    ready: VecDeque<(T, Option<Promotion>)>,
}

impl<T> Lane<T> {
    pub(crate) const fn new() -> Self {
        Self {
            priority: None,
            deferred: VecDeque::new(),
            ready: VecDeque::new(),
        }
    }

    pub(crate) fn push(
        &mut self,
        item: T,
        priority: i32,
        age: Duration,
        memory_bound: Option<Duration>,
        prediction: Option<Duration>,
    ) {
        if self.priority.replace(priority) != Some(priority) {
            self.flush();
        }
        if age >= SHORT_LANE_MAX_AGE.min(memory_bound.unwrap_or(Duration::MAX)) {
            self.ready.push_back((item, None));
        } else if let Some(prediction) = prediction {
            self.ready.push_back((
                item,
                Some(Promotion {
                    prediction,
                    passed: self.deferred.len(),
                }),
            ));
        } else {
            self.deferred.push_back((item, None));
        }
    }

    pub(crate) fn flush(&mut self) {
        if self.ready.is_empty() {
            core::mem::swap(&mut self.ready, &mut self.deferred);
        } else {
            self.ready.append(&mut self.deferred);
        }
    }

    pub(crate) fn pop(&mut self) -> Option<(T, Option<Promotion>)> {
        self.ready.pop_front()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slowest_recent_sample_must_be_strictly_under_a_second() {
        let mut recent = Recent::default();
        let fast = Duration::from_millis(300);
        recent.record(fast);
        assert_eq!(recent.short_prediction(), Some(fast));
        recent.record(Duration::from_secs(1));
        for _ in 1..SHORT_LANE_SAMPLES {
            recent.record(fast);
            assert_eq!(recent.short_prediction(), None);
        }
        recent.record(fast);
        assert_eq!(recent.short_prediction(), Some(fast));
    }

    #[test]
    fn an_endless_short_stream_cannot_keep_the_slot_after_the_age_bound() {
        // One free slot per second. A fresh short competes on every pass.
        for age in 0_u64.. {
            let mut lane = Lane::new();
            lane.push("long", 50, Duration::from_secs(age), None, None);
            lane.push(
                "short",
                50,
                Duration::ZERO,
                None,
                Some(Duration::from_millis(300)),
            );
            lane.flush();
            let (first, promotion) = lane.pop().unwrap();
            if first == "long" {
                assert_eq!(Duration::from_secs(age), SHORT_LANE_MAX_AGE);
                return;
            }
            assert!(Duration::from_secs(age) < SHORT_LANE_MAX_AGE);
            assert_eq!(promotion.unwrap().passed, 1);
        }
    }

    #[test]
    fn stable_inside_each_priority_and_never_pass_a_memory_deadline() {
        let mut lane = Lane::new();
        let bound = Duration::from_secs(3);
        for priority in [100, 50, 0] {
            for id in 0..5 {
                let age = if id == 0 { bound } else { Duration::ZERO };
                let prediction = (id == 2 || id == 4).then_some(Duration::from_millis(300));
                lane.push((priority, id), priority, age, Some(bound), prediction);
            }
        }
        lane.flush();
        for priority in [100, 50, 0] {
            for id in [0, 2, 4, 1, 3] {
                let (row, promotion) = lane.pop().unwrap();
                assert_eq!(row, (priority, id));
                assert_eq!(
                    promotion.map(|p| p.passed),
                    match id {
                        2 => Some(1),
                        4 => Some(2),
                        _ => None,
                    }
                );
            }
        }
    }
}
