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

use jiff::Timestamp;
use nativelink_proto::build::bazel::remote::execution::v2::RequestMetadata;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    ActionResourceUsage, ResourceOutcome,
};
use nativelink_util::action_messages::OperationId;
use nativelink_util::common::DigestInfo;
use tracing::info;

pub use nativelink_util::action_kind::{ActionIdentity, ActionKind, RustcArgumentFile, classify};

use crate::constants::ACTION_USAGE_LOG_TARGET;

/// Work in the successful input-tree walk, excluding the work root.
#[derive(Debug, Default, Clone, Copy)]
pub struct InputTreeUsage {
    pub input_files: usize,
    pub input_directories: usize,
    pub collect_download_links_ms: u64,
    pub resolve_files_ms: u64,
    pub create_dir_many_ms: u64,
    pub materialize_inline_nodes_ms: u64,
    pub materialize_links_ms: u64,
}

/// Preparation is measured even when command resource sampling is off.
#[derive(Debug, Default, Clone, Copy)]
pub struct PrepareUsage {
    pub tree: InputTreeUsage,
    pub input_bytes: u64,
    pub input_cached_bytes: u64,
    pub input_fetch_ms: u64,
    pub select_input_mounts_ms: u64,
    pub create_work_directory_ms: u64,
    pub fetch_with_retry_ms: u64,
    pub prepare_output_directories_ms: u64,
    pub file_permit_wait_ms: u64,
    pub blocking_queue_wait_ms: u64,
    pub blocking_run_ms: u64,
}

#[derive(Debug)]
pub struct ActionRequest<'a> {
    pub operation_id: &'a OperationId,
    pub digest: DigestInfo,
    pub metadata: Option<&'a RequestMetadata>,
}

/// The child lifetime, or the request interval on a shared persistent worker.
#[derive(Debug, Clone, Copy)]
pub struct ActionExecution {
    pub pid: Option<u32>,
    pub start: Timestamp,
    pub end: Timestamp,
}

/// Logs the one record of a finished action.
pub fn record_finished_action(
    request: ActionRequest<'_>,
    execution: Option<ActionExecution>,
    arguments: &[String],
    exit_code: i32,
    resource_usage: Option<&ActionResourceUsage>,
    prepare: &PrepareUsage,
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
        operation_id = %request.operation_id,
        argv0 = identity.map(|identity| identity.argv0),
        program = identity.map(|identity| identity.program),
        args_suffix = identity
            .and_then(|identity| identity.argument_file)
            .map(RustcArgumentFile::as_str),
        target = identity.and_then(|id| id.target.as_ref()).map(|key| key.0.as_ref()),
        input_files = prepare.tree.input_files,
        input_directories = prepare.tree.input_directories,
        input_bytes = prepare.input_bytes,
        input_cached_bytes = prepare.input_cached_bytes,
        input_fetch_ms = prepare.input_fetch_ms,
        select_input_mounts_ms = prepare.select_input_mounts_ms,
        create_work_directory_ms = prepare.create_work_directory_ms,
        fetch_with_retry_ms = prepare.fetch_with_retry_ms,
        collect_download_links_ms = prepare.tree.collect_download_links_ms,
        resolve_files_ms = prepare.tree.resolve_files_ms,
        create_dir_many_ms = prepare.tree.create_dir_many_ms,
        materialize_inline_nodes_ms = prepare.tree.materialize_inline_nodes_ms,
        materialize_links_ms = prepare.tree.materialize_links_ms,
        prepare_output_directories_ms = prepare.prepare_output_directories_ms,
        file_permit_wait_ms = prepare.file_permit_wait_ms,
        blocking_queue_wait_ms = prepare.blocking_queue_wait_ms,
        blocking_run_ms = prepare.blocking_run_ms,
        tool_invocation_id = request.metadata
            .map(|m| m.tool_invocation_id.as_str())
            .filter(|id| !id.is_empty()),
        action_id = request.metadata
            .map(|m| m.action_id.as_str())
            .filter(|id| !id.is_empty()),
        execution_start = execution.map(|run| format!("{:.6}", run.start)),
        execution_end = execution.map(|run| format!("{:.6}", run.end)),
        digest = request.digest.to_string(),
        pid = execution.and_then(|run| run.pid),
        "Action finished",
    );
}
