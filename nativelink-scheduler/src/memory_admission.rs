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

//! The Memory-Admission (gate-363): a NativeLink action starts only when its
//! Memory-Reservation fits in the room, where the room is the worker's
//! reported memory capacity (`MemAvailable` less the Memory-Floor plus what
//! its running actions hold of their reservations) less the running
//! actions' reservations. That subtraction is the scheduler's existing
//! `minimum` ledger; this module holds what is new: the configuration as the
//! scheduler uses it, and the release of the head of the waiting queue once
//! it has waited the bound, one at a time.
//!
//! The rules, from Blackboard's `docs/design/memory-admission.md`:
//! an action that does not fit waits in the queue, in the queue's order;
//! the head of the waiting queue starts once it has waited the bound, and
//! the next such start waits until that action's reported memory has reached
//! its reservation or it has ended; a started action is never touched.

use core::time::Duration;
use std::sync::Arc;
use std::time::SystemTime;

use nativelink_config::constants::MIN_MEMORY_ADMISSION_MAX_WAIT_S;
use nativelink_config::schedulers::MemoryAdmissionSpec;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::MemoryAdmission as MemoryAdmissionProto;
use nativelink_util::action_kind::ActionKind;
use nativelink_util::action_messages::{ActionUniqueQualifier, WorkerId};
use nativelink_util::platform_properties::{PlatformProperties, PlatformPropertyValue};
use nativelink_util::task::JoinHandleDropGuard;
use nativelink_util::{spawn, spawn_blocking};
use tokio::sync::{Notify, watch};
use tracing::{info, warn};

pub use crate::constants::MEMORY_ADMISSION_WAKE_RISE_KB;
use crate::constants::{
    LINK_RESERVATION_KB, MEMORY_ADMISSION_SWITCH_REREAD_INTERVAL, OTHER_RESERVATION_KB,
    RUST_COMPILE_RESERVATION_KB, TEST_RESERVATION_KB,
};
use crate::worker::Worker;

/// Dropping the scheduler stops the reader, even if no switch change ever arrives.
pub(crate) struct AdmissionSwitch {
    state: watch::Receiver<Option<bool>>,
    _reader: JoinHandleDropGuard<()>,
}

impl AdmissionSwitch {
    pub(crate) fn new(path: String, matcher: Arc<Notify>) -> Self {
        let (sender, state) = watch::channel(None);
        let reader = spawn!("memory_admission_switch", async move {
            let mut ticks = tokio::time::interval(MEMORY_ADMISSION_SWITCH_REREAD_INTERVAL);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticks.tick().await;
                let file = path.clone();
                let enabled = match spawn_blocking!("read_memory_admission_switch", move || {
                    std::fs::read(file)
                })
                .await
                {
                    Ok(Ok(bytes)) => match bytes.trim_ascii() {
                        b"on" => true,
                        b"off" => false,
                        _ => {
                            warn!(%path, "Unrecognized switch content, memory admission is off");
                            false
                        }
                    },
                    Ok(Err(error)) if error.kind() == std::io::ErrorKind::NotFound => false,
                    Ok(Err(error)) => {
                        warn!(%path, %error, "Cannot read switch, memory admission is off");
                        false
                    }
                    Err(error) => {
                        warn!(%path, %error, "Switch reader failed, memory admission is off");
                        false
                    }
                };
                if sender.send_if_modified(|state| state.replace(enabled) != Some(enabled)) {
                    info!(%path, enabled, "Memory admission switch state");
                    matcher.notify_one();
                }
            }
        });
        Self {
            state,
            _reader: reader,
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        *self.state.borrow() == Some(true)
    }

    /// Wait for the first read before dispatching any work.
    pub(crate) async fn for_pass(&self) -> bool {
        let mut state = self.state.clone();
        state
            .wait_for(Option::is_some)
            .await
            .is_ok_and(|value| *value == Some(true))
    }
}

/// The Memory-Admission as the scheduler runs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryAdmission {
    /// The `minimum` property carrying reservations and capacities.
    pub property: String,
    /// The Memory-Floor in KiB, sent to each worker.
    pub floor_kb: u64,
    /// How long the head of the waiting queue waits before it starts
    /// regardless; never under `MIN_MEMORY_ADMISSION_MAX_WAIT_S`.
    pub max_wait: Duration,
}

impl MemoryAdmission {
    /// The admission a configuration asks for. A wait bound under the least
    /// allowed is raised to it, and the raise is logged.
    #[must_use]
    pub fn from_spec(spec: &MemoryAdmissionSpec) -> Self {
        let max_wait_s = if spec.max_wait_s < MIN_MEMORY_ADMISSION_MAX_WAIT_S {
            warn!(
                configured_max_wait_s = spec.max_wait_s,
                used_max_wait_s = MIN_MEMORY_ADMISSION_MAX_WAIT_S,
                "memory_admission.max_wait_s is under the least allowed; using the least allowed"
            );
            MIN_MEMORY_ADMISSION_MAX_WAIT_S
        } else {
            spec.max_wait_s
        };
        Self {
            property: spec.property.clone(),
            floor_kb: spec.floor_kb,
            max_wait: Duration::from_secs(max_wait_s),
        }
    }

    /// What the worker is told on connecting, so it reports its capacity.
    #[must_use]
    pub fn for_worker(&self) -> MemoryAdmissionProto {
        MemoryAdmissionProto {
            property: self.property.clone(),
            floor_kb: self.floor_kb,
        }
    }

    /// The action's Memory-Reservation in KiB, if it carries one.
    #[must_use]
    pub fn reservation_kb(&self, platform_properties: &PlatformProperties) -> Option<u64> {
        match platform_properties.properties.get(&self.property) {
            Some(PlatformPropertyValue::Minimum(kb)) => Some(*kb),
            _ => None,
        }
    }

    /// Supply the kind’s reservation only in the typed copy sent to the worker.
    /// The client’s digest and cache key stay unchanged.
    #[must_use]
    pub fn with_default_reservation(
        &self,
        kind: ActionKind,
        mut platform_properties: PlatformProperties,
    ) -> PlatformProperties {
        platform_properties
            .properties
            .entry(self.property.clone())
            .or_insert(PlatformPropertyValue::Minimum(match kind {
                ActionKind::RustCompile | ActionKind::Unclassified => RUST_COMPILE_RESERVATION_KB,
                ActionKind::Link => LINK_RESERVATION_KB,
                ActionKind::Test => TEST_RESERVATION_KB,
                ActionKind::Other => OTHER_RESERVATION_KB,
            }));
        platform_properties
    }

    /// The action's properties without its Memory-Reservation: what a start
    /// at the bound must still fit, since only memory is waived.
    #[must_use]
    pub fn without_reservation(
        &self,
        platform_properties: &PlatformProperties,
    ) -> PlatformProperties {
        let mut properties = platform_properties.clone();
        properties.properties.remove(&self.property);
        properties
    }
}

/// What a worker reported of its memory for the Memory-Admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportedMemory {
    /// `MemAvailable` less the Memory-Floor plus what its running actions
    /// hold now of their reservations, in KiB.
    CapacityKb(u64),
    /// The worker could not read its memory; admission falls back to the
    /// capacity it registered with.
    Unreadable,
}

/// Where the action started at the bound stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ForcedStage {
    /// Placed by this pass; its dispatch may still be in flight.
    Dispatching,
    /// Seen running on its worker at the start of a later pass.
    Running,
}

/// The one action started at the bound that the next such start waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ForcedStart {
    action: ActionUniqueQualifier,
    worker_id: WorkerId,
    reservation_kb: u64,
    stage: ForcedStage,
}

/// The release of the head of the waiting queue at the bound.
#[derive(Debug, Default)]
pub struct MemoryRelease {
    /// The first action this pass found waiting for room: the head of the
    /// waiting queue, the only one that may start at the bound.
    pass_head: Option<ActionUniqueQualifier>,
    /// The Memory-Reservation of the head the last pass found, kept past
    /// the pass: a capacity report that brings a worker's room up to it
    /// wakes the matcher however small the rise (`wakes_matcher`).
    head_reservation_kb: Option<u64>,
    /// The last action started at the bound, until it holds its whole
    /// reservation or has ended.
    forced: Option<ForcedStart>,
}

/// Where `action` is on `worker`, if it is running there.
fn running_on<'a>(
    worker: &'a Worker,
    action: &ActionUniqueQualifier,
) -> Option<&'a crate::worker::PendingActionInfoData> {
    worker
        .running_action_infos
        .values()
        .find(|pending| &pending.action_info.inner.unique_qualifier == action)
}

impl MemoryRelease {
    /// A matching pass begins. The pass before it has finished its
    /// dispatches, so an action it started at the bound is either running
    /// on its worker or its dispatch failed and nothing waits for it.
    pub fn begin_pass<'a>(&mut self, find_worker: impl Fn(&WorkerId) -> Option<&'a Worker>) {
        self.pass_head = None;
        if let Some(forced) = &mut self.forced
            && forced.stage == ForcedStage::Dispatching
        {
            if find_worker(&forced.worker_id)
                .and_then(|worker| running_on(worker, &forced.action))
                .is_some()
            {
                forced.stage = ForcedStage::Running;
            } else {
                self.forced = None;
            }
        }
    }

    /// Whether `action` is the head of the waiting queue in this pass: the
    /// first action found waiting is.
    pub fn is_pass_head(&mut self, action: &ActionUniqueQualifier, reservation_kb: u64) -> bool {
        if self.pass_head.is_none() {
            self.pass_head = Some(action.clone());
            self.head_reservation_kb = Some(reservation_kb);
        }
        self.pass_head.as_ref() == Some(action)
    }

    /// Whether a worker's room moving from `before_kb` to `after_kb` on a
    /// capacity report should wake the matcher (`wakes_matcher`).
    #[must_use]
    pub fn report_wakes_matcher(&self, before_kb: u64, after_kb: u64) -> bool {
        wakes_matcher(before_kb, after_kb, self.head_reservation_kb)
    }

    /// Whether the last action started at the bound still holds back the
    /// next: it is running and its reported memory is under its reservation,
    /// or its dispatch is still in flight. Forgets it once it does not.
    pub fn outstanding<'a>(
        &mut self,
        find_worker: impl Fn(&WorkerId) -> Option<&'a Worker>,
    ) -> bool {
        let Some(forced) = &self.forced else {
            return false;
        };
        let held_back = match find_worker(&forced.worker_id)
            .and_then(|worker| running_on(worker, &forced.action))
        {
            Some(pending) => pending.reported_peak_memory_kb < forced.reservation_kb,
            None => forced.stage == ForcedStage::Dispatching,
        };
        if !held_back {
            self.forced = None;
        }
        held_back
    }

    /// Whether `worker`'s report may have freed the next start at the
    /// bound: the action it waits for runs there and has reached its
    /// reservation.
    #[must_use]
    pub fn reached_by(&self, worker: &Worker) -> bool {
        self.forced.as_ref().is_some_and(|forced| {
            forced.worker_id == worker.id
                && running_on(worker, &forced.action)
                    .is_some_and(|pending| pending.reported_peak_memory_kb >= forced.reservation_kb)
        })
    }

    /// Records the action just started at the bound.
    pub fn started(
        &mut self,
        action: ActionUniqueQualifier,
        worker_id: WorkerId,
        reservation_kb: u64,
    ) {
        self.forced = Some(ForcedStart {
            action,
            worker_id,
            reservation_kb,
            stage: ForcedStage::Dispatching,
        });
    }
}

/// Whether an action queued since `queued_since` has waited the bound.
#[must_use]
pub fn waited_the_bound(
    admission: &MemoryAdmission,
    queued_since: SystemTime,
    now: SystemTime,
) -> bool {
    now.duration_since(queued_since)
        .is_ok_and(|waited| waited >= admission.max_wait)
}

/// A capacity rise of at least 256 MiB wakes the matcher independently of action reservations.
/// A smaller rise also wakes it if the oldest waiting action now fits and did not fit before.
/// Other reports leave the matcher asleep to avoid a pass every second.
#[must_use]
pub fn wakes_matcher(before_kb: u64, after_kb: u64, head_reservation_kb: Option<u64>) -> bool {
    if after_kb <= before_kb {
        return false;
    }
    after_kb - before_kb >= MEMORY_ADMISSION_WAKE_RISE_KB
        || head_reservation_kb.is_some_and(|head_kb| before_kb < head_kb && head_kb <= after_kb)
}
