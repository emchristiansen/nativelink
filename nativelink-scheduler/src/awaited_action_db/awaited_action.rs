// Copyright 2024 Trace Machina, Inc. All rights reserved.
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

use nativelink_util::operation_state_manager::Invocation;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nativelink_error::{Error, ResultExt, make_input_err};
use nativelink_metric::{
    MetricFieldData, MetricKind, MetricPublishKnownKindData, MetricsComponent,
};
use nativelink_util::action_messages::{
    ActionInfo, ActionStage, ActionState, OperationId, WorkerId,
};
use nativelink_util::origin_event::{
    BAZEL_METADATA_KEY, OriginMetadata, request_metadata_from_baggage,
};
use opentelemetry::baggage::BaggageExt;
use opentelemetry::context::Context;
use opentelemetry_semantic_conventions::attribute::ENDUSER_ID;
use serde::{Deserialize, Serialize};
use static_assertions::{assert_eq_size, const_assert};

/// The version of the awaited action.
/// This number will always increment by one each time
/// the action is updated.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
struct AwaitedActionVersion(i64);

impl MetricsComponent for AwaitedActionVersion {
    fn publish(
        &self,
        _kind: MetricKind,
        _field_metadata: MetricFieldData,
    ) -> Result<MetricPublishKnownKindData, nativelink_metric::Error> {
        Ok(MetricPublishKnownKindData::Counter(u64::from_ne_bytes(
            self.0.to_ne_bytes(),
        )))
    }
}

/// An action that is being awaited on and last known state.
#[derive(Debug, Clone, MetricsComponent, Serialize, Deserialize)]
pub struct AwaitedAction {
    /// The current version of the action.
    #[metric(help = "The version of the AwaitedAction")]
    version: AwaitedActionVersion,

    /// The action that is being awaited on.
    #[metric(help = "The action info of the AwaitedAction")]
    action_info: Arc<ActionInfo>,

    /// The operation id of the action.
    // If you need the client operation id, it may be set in
    // ActionState::operation_id.
    #[metric(help = "The operation id of the AwaitedAction")]
    operation_id: OperationId,

    /// Current priority and original enqueue time.
    #[metric(help = "The sort key of the AwaitedAction")]
    sort_key: AwaitedActionSortKey,

    /// The time the action was last updated.
    #[metric(help = "The last time the worker updated the AwaitedAction")]
    last_worker_updated_timestamp: SystemTime,

    /// The last time the client sent a keepalive message.
    #[metric(help = "The last time the client sent a keepalive message")]
    last_client_keepalive_timestamp: SystemTime,

    /// Worker that is currently running this action, None if unassigned.
    #[metric(help = "The worker id of the AwaitedAction")]
    worker_id: Option<WorkerId>,

    /// The current state of the action.
    #[metric(help = "The state of the AwaitedAction")]
    state: Arc<ActionState>,

    /// The origin metadata of the action.
    maybe_origin_metadata: Option<OriginMetadata>,
    /// Live Execute invocations in the in-memory matcher snapshot.
    #[serde(skip)]
    pub(crate) invocations: Arc<[Invocation]>,

    /// Number of attempts the job has been tried.
    #[metric(help = "The number of attempts the AwaitedAction has been tried")]
    pub attempts: usize,

    /// Requeues after the worker running the action was lost. Not an
    /// attempt: the action did nothing wrong. Absent in records written
    /// before the field existed.
    #[serde(default)]
    #[metric(help = "How many times the AwaitedAction lost its worker")]
    pub worker_losses: usize,

    /// Requeues with a larger memory reservation after a memory kill. Not
    /// an attempt either. Absent in older records.
    #[serde(default)]
    #[metric(help = "How many times the AwaitedAction was escalated")]
    pub escalations: usize,

    /// Requeues after the worker reported it could not reach its store
    /// (`Unavailable`): a CAS pod being replaced, not the action's doing,
    /// so not an attempt. Bounded like a lost worker. Absent in older
    /// records.
    #[serde(default)]
    #[metric(help = "How many times the AwaitedAction's worker could not reach its store")]
    pub store_losses: usize,

    /// Requeues after the command ran past its timeout on a worker. Not an
    /// attempt: a worker gone slow times out everything it is given, and
    /// the retry is the second opinion from another worker. Absent in
    /// older records, and left out while zero so a record without one
    /// reads as before.
    #[serde(default, skip_serializing_if = "is_zero")]
    #[metric(help = "How many times the AwaitedAction timed out on a worker and was queued again")]
    pub timeouts: usize,

    /// Workers this action failed or timed out on, most recent last; a
    /// retry prefers any other worker while one can take it. Absent in
    /// older records, and left out while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    avoid_worker_ids: Vec<WorkerId>,

    /// The nodes of those workers, as they advertised them, so every
    /// scheduler replica can keep a retry off the node and not only the
    /// replica that knows the worker. Absent in older records, and left out
    /// while empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    avoid_node_names: Vec<String>,
}

/// Most workers an action remembers failing on.
const MAX_AVOIDED_WORKERS: usize = 8;

// serde's `skip_serializing_if` takes the field by reference.
#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl AwaitedAction {
    pub fn new(operation_id: OperationId, action_info: Arc<ActionInfo>, now: SystemTime) -> Self {
        let sort_key = AwaitedActionSortKey::from_action_info(&action_info);
        let action_state = Arc::new(ActionState {
            stage: ActionStage::Queued,
            // Note: We don't use the real client_operation_id here because
            // the only place AwaitedAction::new should ever be called is
            // when the action is first created and this struct will be stored
            // in the database, so we don't want to accidentally leak the
            // client_operation_id to all clients.
            client_operation_id: operation_id.clone(),
            action_digest: action_info.unique_qualifier.digest(),
            last_transition_timestamp: now,
        });

        let ctx = Context::current();
        let baggage = ctx.baggage();

        let maybe_origin_metadata = if baggage.is_empty() {
            None
        } else {
            let bazel_metadata = baggage
                .get(BAZEL_METADATA_KEY)
                .and_then(|value| request_metadata_from_baggage(value.as_str()).ok());
            Some(OriginMetadata {
                identity: baggage
                    .get(ENDUSER_ID)
                    .map(|v| v.as_str().to_string())
                    .unwrap_or_default(),
                bazel_metadata,
            })
        };

        Self {
            version: AwaitedActionVersion(0),
            action_info,
            operation_id,
            sort_key,
            attempts: 0,
            worker_losses: 0,
            escalations: 0,
            store_losses: 0,
            timeouts: 0,
            avoid_worker_ids: Vec::new(),
            avoid_node_names: Vec::new(),
            last_worker_updated_timestamp: now,
            last_client_keepalive_timestamp: now,
            maybe_origin_metadata,
            invocations: Arc::default(),
            worker_id: None,
            state: action_state,
        }
    }

    pub(crate) const fn version(&self) -> i64 {
        self.version.0
    }

    pub(crate) const fn set_version(&mut self, version: i64) {
        self.version = AwaitedActionVersion(version);
    }

    pub(crate) const fn increment_version(&mut self) {
        self.version = AwaitedActionVersion(self.version.0 + 1);
    }

    pub const fn action_info(&self) -> &Arc<ActionInfo> {
        &self.action_info
    }

    pub const fn operation_id(&self) -> &OperationId {
        &self.operation_id
    }

    pub(crate) const fn sort_key(&self) -> AwaitedActionSortKey {
        self.sort_key
    }

    /// Return the previous priority only if this subscriber promotes queued work.
    pub(crate) fn raise_queued_priority(&mut self, priority: i32) -> Option<i32> {
        let old_priority = self.action_info.priority;
        if priority <= old_priority {
            return None;
        }
        self.set_queued_priority(priority)
    }

    pub(crate) fn set_queued_priority(&mut self, priority: i32) -> Option<i32> {
        let old_priority = self.action_info.priority;
        if priority == old_priority
            || self.state.stage != ActionStage::Queued
            || self.worker_id.is_some()
        {
            return None;
        }

        // Keep the first enqueue time for both queue order and memory admission.
        Arc::make_mut(&mut self.action_info).priority = priority;
        self.sort_key = AwaitedActionSortKey::from_action_info(&self.action_info);
        Some(old_priority)
    }

    pub(crate) fn queue_order(&self) -> (AwaitedActionSortKey, &OperationId) {
        (self.sort_key(), self.operation_id())
    }

    pub const fn state(&self) -> &Arc<ActionState> {
        &self.state
    }

    pub fn is_complete(&self) -> bool {
        match &self.state.stage {
            ActionStage::Unknown
            | ActionStage::CacheCheck
            | ActionStage::Queued
            | ActionStage::Executing => false,
            ActionStage::Completed(_) | ActionStage::CompletedFromCache(_) => true,
        }
    }

    pub(crate) const fn maybe_origin_metadata(&self) -> Option<&OriginMetadata> {
        self.maybe_origin_metadata.as_ref()
    }

    pub(crate) const fn worker_id(&self) -> Option<&WorkerId> {
        self.worker_id.as_ref()
    }

    pub(crate) const fn last_worker_updated_timestamp(&self) -> SystemTime {
        self.last_worker_updated_timestamp
    }

    /// Workers this action failed or timed out on, most recent last.
    pub fn avoid_worker_ids(&self) -> &[WorkerId] {
        &self.avoid_worker_ids
    }

    /// Remembers that this action failed or timed out on `worker_id`, so a
    /// retry prefers another worker. Bounded; the oldest is forgotten.
    pub(crate) fn avoid_worker(&mut self, worker_id: WorkerId) {
        self.avoid_worker_ids.retain(|id| id != &worker_id);
        self.avoid_worker_ids.push(worker_id);
        if self.avoid_worker_ids.len() > MAX_AVOIDED_WORKERS {
            self.avoid_worker_ids.remove(0);
        }
    }

    /// The nodes this action failed or timed out on, most recent last.
    pub fn avoid_node_names(&self) -> &[String] {
        &self.avoid_node_names
    }

    /// Remembers the node of a worker this action failed on. Bounded like
    /// the workers.
    pub(crate) fn avoid_node(&mut self, node: &str) {
        self.avoid_node_names.retain(|n| n != node);
        self.avoid_node_names.push(node.to_owned());
        if self.avoid_node_names.len() > MAX_AVOIDED_WORKERS {
            self.avoid_node_names.remove(0);
        }
    }

    pub(crate) const fn worker_keep_alive(&mut self, now: SystemTime) {
        self.last_worker_updated_timestamp = now;
    }

    pub(crate) const fn last_client_keepalive_timestamp(&self) -> SystemTime {
        self.last_client_keepalive_timestamp
    }

    pub(crate) const fn update_client_keep_alive(&mut self, now: SystemTime) {
        self.last_client_keepalive_timestamp = now;
    }

    /// Replaces the action's info, for an escalated reservation. The sort
    /// key and identity stay: the action is the same one, asking for more.
    pub(crate) fn set_action_info(&mut self, action_info: Arc<ActionInfo>) {
        self.action_info = action_info;
    }

    pub(crate) fn set_client_operation_id(&mut self, client_operation_id: OperationId) {
        Arc::make_mut(&mut self.state).client_operation_id = client_operation_id;
    }

    /// Sets the worker id that is currently processing this action.
    pub fn set_worker_id(&mut self, new_maybe_worker_id: Option<WorkerId>, now: SystemTime) {
        if self.worker_id != new_maybe_worker_id {
            self.worker_id = new_maybe_worker_id;
            self.worker_keep_alive(now);
        }
    }

    /// Sets the current state of the action and updates the last worker updated timestamp.
    pub fn worker_set_state(&mut self, mut state: Arc<ActionState>, now: SystemTime) {
        core::mem::swap(&mut self.state, &mut state);
        self.worker_keep_alive(now);
    }
}

impl TryFrom<&[u8]> for AwaitedAction {
    type Error = Error;
    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        serde_json::from_slice(value)
            .map_err(|e| make_input_err!("{}", e.to_string()))
            .err_tip(|| "In AwaitedAction::TryFrom::&[u8]")
    }
}

/// Descending order gives higher priorities first, then earlier insertions.
/// SortedAwaitedAction breaks exact ties by descending operation ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
#[repr(transparent)]
pub struct AwaitedActionSortKey(pub(crate) u128);

// The record stores the same fixed-width hex as the index prefix.
impl From<AwaitedActionSortKey> for String {
    fn from(key: AwaitedActionSortKey) -> Self {
        format!("{:032x}", key.0)
    }
}

impl TryFrom<String> for AwaitedActionSortKey {
    type Error = &'static str;

    fn try_from(field: String) -> Result<Self, Self::Error> {
        if field.len() != 32 || !field.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err("invalid queue key");
        }
        u128::from_str_radix(&field, 16)
            .map(Self)
            .map_err(|_| "invalid queue key")
    }
}

impl MetricsComponent for AwaitedActionSortKey {
    fn publish(
        &self,
        _kind: MetricKind,
        _field_metadata: MetricFieldData,
    ) -> Result<MetricPublishKnownKindData, nativelink_metric::Error> {
        Ok(MetricPublishKnownKindData::Counter(
            // Report the most significant half, including every priority bit.
            u64::try_from(self.0 >> u64::BITS).expect("the high half fits in u64"),
        ))
    }
}

impl AwaitedActionSortKey {
    const fn new(priority: i32, inserted: Duration) -> Self {
        // The high 32 bits preserve signed priority order by flipping the sign bit.
        let rank = priority.cast_unsigned() ^ i32::MIN.cast_unsigned();
        // Even Duration::MAX in nanoseconds fits in the remaining 96 bits.
        // Inverting just those bits makes earlier arrivals sort higher.
        let reverse_time = (u128::MAX >> i32::BITS) - inserted.as_nanos();
        Self(((rank as u128) << (u128::BITS - i32::BITS)) | reverse_time)
    }

    pub(crate) fn from_action_info(info: &ActionInfo) -> Self {
        let inserted = info.insert_timestamp.duration_since(UNIX_EPOCH).unwrap();
        Self::new(info.priority, inserted)
    }

    pub const fn as_u128(self) -> u128 {
        self.0
    }
}

// Ensure the size of the sort key is the same as a `u128`.
assert_eq_size!(AwaitedActionSortKey, u128);

// Even the largest age gap cannot overcome a single priority step.
const_assert!(
    AwaitedActionSortKey::new(0, Duration::ZERO).0
        < AwaitedActionSortKey::new(100, Duration::MAX).0
);
const_assert!(
    AwaitedActionSortKey::new(-1, Duration::ZERO).0 < AwaitedActionSortKey::new(0, Duration::MAX).0
);
const_assert!(
    AwaitedActionSortKey::new(i32::MIN, Duration::ZERO).0
        < AwaitedActionSortKey::new(i32::MIN + 1, Duration::MAX).0
);
const_assert!(
    AwaitedActionSortKey::new(i32::MAX - 1, Duration::ZERO).0
        < AwaitedActionSortKey::new(i32::MAX, Duration::MAX).0
);
const_assert!(
    AwaitedActionSortKey::new(0, Duration::ZERO).0
        > AwaitedActionSortKey::new(0, Duration::from_nanos(1)).0
);
