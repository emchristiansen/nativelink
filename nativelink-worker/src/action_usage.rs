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

//! One record per finished action: what kind of action it was and what it
//! used. Measurement only: nothing reads the record back, nothing waits on
//! it, and it changes neither scheduling, enforcement nor caching.

use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    ActionResourceUsage, ResourceOutcome,
};
use nativelink_util::action_messages::OperationId;
use tracing::info;

pub use nativelink_util::action_kind::{ActionIdentity, ActionKind, RustcArgumentFile, classify};

use crate::constants::ACTION_USAGE_LOG_TARGET;

/// Logs the one record of a finished action. Usage fields are left out when
/// the action carried no usage, and `args_suffix` when no rustc argument
/// file matched.
pub fn record_finished_action(
    operation_id: &OperationId,
    arguments: &[String],
    exit_code: i32,
    resource_usage: Option<&ActionResourceUsage>,
) {
    let identity = classify(arguments);
    let identity = identity.as_ref();
    let kind = identity.map_or(ActionKind::Other, |identity| identity.kind);
    let outcome = resource_usage.map(|usage| {
        ResourceOutcome::try_from(usage.outcome)
            .unwrap_or(ResourceOutcome::Unknown)
            .as_str_name()
    });
    info!(
        target: ACTION_USAGE_LOG_TARGET,
        ?kind,
        peak_memory_kb = resource_usage.map(|usage| usage.peak_memory_kb),
        cpu_time_ms = resource_usage.map(|usage| usage.cpu_time_ms),
        wall_time_ms = resource_usage.map(|usage| usage.wall_time_ms),
        sampled = resource_usage.map(|usage| usage.sampled),
        exit_code,
        outcome,
        %operation_id,
        argv0 = identity.map(|identity| identity.argv0),
        program = identity.map(|identity| identity.program),
        args_suffix = identity
            .and_then(|identity| identity.argument_file)
            .map(RustcArgumentFile::as_str),
        target = identity.and_then(|id| id.target.as_ref()).map(|key| key.0.as_ref()),
        "Action finished",
    );
}
