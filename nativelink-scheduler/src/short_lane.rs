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

//! Fairness theorem for a continuous wait on this scheduler: with identical
//! eligibility and slot opportunities a long starts no later than FIFO plus
//! `SHORT_LANE_PASS_BUDGET` later same-priority short starts. Each predicts
//! under one second, hence <802 predicted worker-seconds in total.
//! Every crossing reserves one credit before another short can cross.
//! A successful send spends it permanently, including on parked replay.
//! At zero credits the long stays ahead of all later shorts. Memory deadlines
//! can protect it sooner. Backfill, concurrent sends and prediction errors
//! preclude a wall-clock guarantee.

use core::num::NonZeroUsize;
use core::ops::Range;
use core::time::Duration;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use lru::LruCache;
use nativelink_util::action_kind::{ActionKind, ProgramName, TargetKey};
use nativelink_util::action_messages::{ActionInfo, ActionResult, OperationId};
use parking_lot::Mutex;

use crate::constants::{
    SHORT_LANE_HISTORY_KEYS, SHORT_LANE_KEY_BYTES, SHORT_LANE_PASS_BUDGET, SHORT_LANE_SAMPLES,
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
    passed: Range<usize>,
    starts: Arc<Mutex<Vec<Range<usize>>>>,
}

impl Promotion {
    /// Commit a pass only once the worker was actually notified, including
    /// on parked replay. A fruitless scan spends nothing.
    pub(crate) fn started(self) -> usize {
        let count = self.passed.len();
        if count != 0 {
            self.starts.lock().push(self.passed);
        }
        count
    }
}

/// One entry per passed operation still waiting, across matching passes.
#[derive(Default)]
pub(crate) struct Budgets(Mutex<HashMap<OperationId, usize>>);

/// Input is already sorted by descending priority, then FIFO including ties.
/// Drain ready rows before listing more, so a short can dispatch immediately.
pub(crate) struct Lane<T> {
    priority: Option<i32>,
    deferred: VecDeque<T>,
    ready: VecDeque<(T, Option<Promotion>)>,
    seen: HashSet<OperationId>,
    longs: Vec<OperationId>,
    shorts: usize,
    // Short ordinal -> end of the FIFO prefix due before the next short.
    deadlines: BTreeMap<usize, usize>,
    starts: Arc<Mutex<Vec<Range<usize>>>>,
}

impl<T> Lane<T> {
    pub(crate) fn new() -> Self {
        Self {
            priority: None,
            deferred: VecDeque::new(),
            ready: VecDeque::new(),
            seen: HashSet::new(),
            longs: Vec::new(),
            shorts: 0,
            deadlines: BTreeMap::new(),
            starts: Arc::default(),
        }
    }

    pub(crate) fn push(
        &mut self,
        item: T,
        id: OperationId,
        priority: i32,
        memory_due: bool,
        prediction: Option<Duration>,
        budgets: &Budgets,
    ) {
        if self.priority.replace(priority) != Some(priority) {
            self.flush();
        }
        let spent = budgets.0.lock().get(&id).copied().unwrap_or_default();
        if spent != 0 {
            self.seen.insert(id.clone());
        }
        if memory_due || spent >= SHORT_LANE_PASS_BUDGET {
            self.flush();
            self.ready.push_back((item, None));
        } else if let Some(prediction) = prediction {
            let end = self.longs.len();
            let passed = end - self.deferred.len()..end;
            self.ready.push_back((
                item,
                Some(Promotion {
                    prediction,
                    passed,
                    starts: Arc::clone(&self.starts),
                }),
            ));
            // Reserve one pass even for pending dispatches. Once a long
            // runs out, release it and any earlier longs to preserve FIFO.
            self.shorts += 1;
            if let Some(until) = self.deadlines.remove(&self.shorts) {
                let first = end - self.deferred.len();
                self.ready.extend(
                    self.deferred
                        .drain(..until.saturating_sub(first))
                        .map(|row| (row, None)),
                );
            }
        } else {
            self.longs.push(id);
            self.deferred.push_back(item);
            self.deadlines.insert(
                self.shorts + SHORT_LANE_PASS_BUDGET - spent,
                self.longs.len(),
            );
        }
    }

    pub(crate) fn flush(&mut self) {
        self.ready
            .extend(self.deferred.drain(..).map(|row| (row, None)));
        self.deadlines.clear();
    }

    pub(crate) fn pop(&mut self) -> Option<(T, Option<Promotion>)> {
        self.ready.pop_front()
    }

    pub(crate) fn finish(self, budgets: &Budgets, complete: bool) {
        let mut spent = budgets.0.lock();
        if complete {
            spent.retain(|id, _| self.seen.contains(id));
        }
        for passed in self.starts.lock().drain(..) {
            for id in &self.longs[passed] {
                *spent.entry(id.clone()).or_default() += 1;
            }
        }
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
    fn endless_shorts_spend_only_successful_starts_then_longs_start_in_order() {
        let budgets = Budgets::default();
        let mut waiting = VecDeque::from(["first", "second"]);
        // One slot per pass, with another short always ready. Even repeated
        // failed dispatches on the first pass must leave all credits intact.
        for slot in 0.. {
            let mut lane = Lane::new();
            for &long in &waiting {
                lane.push(long, OperationId::from(long), 50, false, None, &budgets);
            }
            lane.push(
                "short",
                OperationId::default(),
                50,
                false,
                Some(Duration::from_millis(300)),
                &budgets,
            );
            lane.flush();
            let (row, promotion) = lane.pop().unwrap();
            if slot <= SHORT_LANE_PASS_BUDGET {
                assert_eq!(row, "short");
                if slot > 0 {
                    assert_eq!(promotion.unwrap().started(), 2);
                }
            } else {
                assert_eq!(Some(row), waiting.pop_front());
            }
            lane.finish(&budgets, true);
            if waiting.is_empty() {
                break;
            }
        }
    }

    #[test]
    fn one_scan_reserves_the_last_pass_and_replay_charges_only_crossed_longs() {
        let budgets = Budgets::default();
        budgets
            .0
            .lock()
            .insert(OperationId::from("a"), SHORT_LANE_PASS_BUDGET - 1);
        let mut lane = Lane::new();
        for id in ["a", "x", "b", "y"] {
            let short = matches!(id, "x" | "y").then_some(Duration::from_millis(300));
            lane.push(id, OperationId::from(id), 50, false, short, &budgets);
        }
        lane.flush();
        let (x, pending) = lane.pop().unwrap();
        assert_eq!(x, "x");
        assert_eq!(lane.pop().unwrap().0, "a");
        let (y, sent) = lane.pop().unwrap();
        assert_eq!(y, "y");
        assert_eq!(sent.unwrap().started(), 1);
        assert_eq!(pending.unwrap().started(), 1);
        assert_eq!(lane.pop().unwrap().0, "b");
        lane.finish(&budgets, true);
        Lane::<()>::new().finish(&budgets, false);
        assert_eq!(
            budgets.0.lock()[&OperationId::from("a")],
            SHORT_LANE_PASS_BUDGET
        );
        assert_eq!(budgets.0.lock()[&OperationId::from("b")], 1);
        Lane::<()>::new().finish(&budgets, true);
        assert!(budgets.0.lock().is_empty());
    }

    #[test]
    fn stable_inside_each_priority_and_never_pass_a_memory_deadline() {
        let budgets = Budgets::default();
        let mut lane = Lane::new();
        for priority in [100, 50, 0] {
            for id in 0..5 {
                let prediction = (id == 2 || id == 4).then_some(Duration::from_millis(300));
                lane.push(
                    (priority, id),
                    OperationId::default(),
                    priority,
                    id == 0,
                    prediction,
                    &budgets,
                );
            }
        }
        lane.flush();
        for priority in [100, 50, 0] {
            for id in [0, 2, 4, 1, 3] {
                let (row, promotion) = lane.pop().unwrap();
                assert_eq!(row, (priority, id));
                assert_eq!(
                    promotion.map(Promotion::started),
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
