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

use core::time::Duration;

use jiff::Timestamp;
use nativelink_proto::build::bazel::remote::execution::v2::RequestMetadata;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    ActionResourceUsage, ResourceOutcome,
};
pub use nativelink_store::fast_slow_store::InputDirectoryPath;
use nativelink_util::action_messages::OperationId;
use nativelink_util::common::DigestInfo;
use tracing::info;

pub use nativelink_util::action_kind::{ActionIdentity, ActionKind, RustcArgumentFile, classify};

use crate::constants::{ACTION_USAGE_LOG_TARGET, SLOW_INPUT_WALK_TRACE_THRESHOLD};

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
    pub walk: InputWalkUsage,
}

/// What the directory walk inside `collect_download_links_ms` spent its time
/// on, summed over every directory it fetched. The walk fetches many
/// directories at once, so the sums can exceed `collect_download_links_ms`.
/// Each `_ms` is summed in nanoseconds and rounded once, so many short waits
/// stay visible.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct InputWalkUsage {
    /// Waiting for a permit of the shared input download pool, per directory.
    pub dir_permit_wait_ms: u64,
    /// Inside `FastSlowStore::input_directory`, failed calls included.
    pub dir_fetch_ms: u64,
    pub dir_fetch_count: u64,
    /// The longest single `input_directory` call.
    pub dir_fetch_max_ms: u64,
    /// The successful `input_directory` calls, by the way each produced its
    /// Directory (`InputDirectoryPath`).
    pub dir_cache_hit_ms: u64,
    pub dir_cache_hit_count: u64,
    pub dir_decode_fast_ms: u64,
    pub dir_decode_fast_count: u64,
    pub dir_fill_slow_ms: u64,
    pub dir_fill_slow_count: u64,
    pub dir_joined_ms: u64,
    pub dir_joined_count: u64,
    /// `InputMounts::prepare`, once per subdirectory when mounts are selected.
    pub mounts_prepare_ms: u64,
    pub mounts_prepare_count: u64,
    /// The deepest directory fetched; the input root is depth 0.
    pub walk_max_depth: u64,
}

/// One `input_directory` call of a walk, kept when it is among the slowest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlowDirectoryFetch {
    /// Relative to the input root; the root itself is `.`.
    pub path: String,
    pub digest: DigestInfo,
    pub path_taken: InputDirectoryPath,
    pub elapsed: Duration,
}

/// Renders `[path:digest:way:Nms, ...]`, the path quoted so any character
/// in a name stays unambiguous.
struct SlowDirectoryFetches<'a>(&'a [SlowDirectoryFetch]);

impl core::fmt::Display for SlowDirectoryFetches<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("[")?;
        for (index, fetch) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            write!(
                f,
                "{:?}:{}:{}:{}ms",
                fetch.path,
                fetch.digest,
                fetch.path_taken.as_str(),
                fetch.elapsed.as_millis()
            )?;
        }
        f.write_str("]")
    }
}

/// Logs the trace of a slow input walk: at most once per action (the caller
/// calls it once, for the attempt that fetched the inputs), and only when
/// `collect_download_links_ms` exceeds [`SLOW_INPUT_WALK_TRACE_THRESHOLD`].
/// `slowest` is the walk's slowest `input_directory` calls, slowest first.
pub fn record_slow_input_walk(
    request: ActionRequest<'_>,
    tree: &InputTreeUsage,
    slowest: &[SlowDirectoryFetch],
) {
    if u128::from(tree.collect_download_links_ms) <= SLOW_INPUT_WALK_TRACE_THRESHOLD.as_millis() {
        return;
    }
    let walk = &tree.walk;
    info!(
        target: ACTION_USAGE_LOG_TARGET,
        operation_id = %request.operation_id,
        digest = request.digest.to_string(),
        collect_download_links_ms = tree.collect_download_links_ms,
        input_directories = tree.input_directories,
        dir_permit_wait_ms = walk.dir_permit_wait_ms,
        dir_fetch_ms = walk.dir_fetch_ms,
        dir_fetch_count = walk.dir_fetch_count,
        dir_fetch_max_ms = walk.dir_fetch_max_ms,
        walk_max_depth = walk.walk_max_depth,
        slowest_dir_fetches = %SlowDirectoryFetches(slowest),
        "Slow input walk",
    );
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
        dir_permit_wait_ms = prepare.tree.walk.dir_permit_wait_ms,
        dir_fetch_ms = prepare.tree.walk.dir_fetch_ms,
        dir_fetch_count = prepare.tree.walk.dir_fetch_count,
        dir_fetch_max_ms = prepare.tree.walk.dir_fetch_max_ms,
        dir_cache_hit_ms = prepare.tree.walk.dir_cache_hit_ms,
        dir_cache_hit_count = prepare.tree.walk.dir_cache_hit_count,
        dir_decode_fast_ms = prepare.tree.walk.dir_decode_fast_ms,
        dir_decode_fast_count = prepare.tree.walk.dir_decode_fast_count,
        dir_fill_slow_ms = prepare.tree.walk.dir_fill_slow_ms,
        dir_fill_slow_count = prepare.tree.walk.dir_fill_slow_count,
        dir_joined_ms = prepare.tree.walk.dir_joined_ms,
        dir_joined_count = prepare.tree.walk.dir_joined_count,
        mounts_prepare_ms = prepare.tree.walk.mounts_prepare_ms,
        mounts_prepare_count = prepare.tree.walk.mounts_prepare_count,
        walk_max_depth = prepare.tree.walk.walk_max_depth,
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
