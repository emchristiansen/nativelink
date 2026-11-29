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

//! The two stages an admitted action passes through before its result is
//! uploaded: fetching its inputs (preconditions and `prepare_action`), then
//! executing. Each stage has its own bound. `max_inflight_tasks` bounds
//! only the execution stage, so an action still materializing its inputs
//! never holds an execution slot; `max_fetching_tasks` bounds the fetch
//! stage. The scheduler is told the sum, and counts every action from its
//! dispatch until `ExecuteComplete`, which is the span an action holds one
//! of the two kinds of slot here (or waits for a fetch slot, which happens
//! only while an execution slot is free).

use std::sync::Arc;

use nativelink_config::cas_server::LocalWorkerConfig;
use nativelink_error::{Code, Error, make_err};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::constants::DEFAULT_FETCHING_TASKS_PER_INFLIGHT_TASK;

/// The worker's fetch and execution slots.
#[derive(Clone, Debug)]
pub struct ActionSlots {
    /// `None` when the worker bounds neither stage: nothing waits.
    stages: Option<Stages>,
}

#[derive(Clone, Debug)]
struct Stages {
    fetch: Arc<Semaphore>,
    execution: Arc<Semaphore>,
}

/// A slot in the fetch stage, held from before the preconditions until the
/// action takes an execution slot or fails.
#[derive(Debug)]
pub struct FetchSlot {
    _permit: Option<OwnedSemaphorePermit>,
}

/// A slot in the execution stage, held while the action executes.
#[derive(Debug)]
pub struct ExecutionSlot {
    _permit: Option<OwnedSemaphorePermit>,
}

impl ActionSlots {
    /// The slots `config` describes.
    #[must_use]
    pub fn new(config: &LocalWorkerConfig) -> Self {
        Self {
            stages: stage_bounds(config).map(|bounds| Stages {
                fetch: Arc::new(Semaphore::new(permits(bounds.fetch))),
                execution: Arc::new(Semaphore::new(permits(bounds.execution))),
            }),
        }
    }

    /// Waits for a fetch slot. An admitted action waits here only while
    /// every fetch slot is taken and some execution slot is free, since the
    /// worker admits no more than both stages hold.
    pub async fn fetch(&self) -> Result<FetchSlot, Error> {
        let Some(stages) = &self.stages else {
            return Ok(FetchSlot { _permit: None });
        };
        let permit = stages
            .fetch
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| make_err!(Code::Internal, "Fetch slots closed"))?;
        Ok(FetchSlot {
            _permit: Some(permit),
        })
    }

    /// Waits for an execution slot, then gives up `fetch`: the action
    /// counts against one stage or the other, never neither.
    pub async fn execute(&self, fetch: FetchSlot) -> Result<ExecutionSlot, Error> {
        let Some(stages) = &self.stages else {
            return Ok(ExecutionSlot { _permit: None });
        };
        let permit = stages
            .execution
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| make_err!(Code::Internal, "Execution slots closed"))?;
        drop(fetch);
        Ok(ExecutionSlot {
            _permit: Some(permit),
        })
    }
}

/// How many actions each stage holds at once.
#[derive(Clone, Copy, Debug)]
struct StageBounds {
    fetch: u64,
    execution: u64,
}

/// The stage bounds `config` sets; `None` for a single-use worker, which
/// runs one action, and for a worker with no `max_inflight_tasks`, which
/// bounds neither stage.
const fn stage_bounds(config: &LocalWorkerConfig) -> Option<StageBounds> {
    if config.single_use || config.max_inflight_tasks == 0 {
        return None;
    }
    let execution = config.max_inflight_tasks;
    let fetch = if config.max_fetching_tasks == 0 {
        execution.saturating_mul(DEFAULT_FETCHING_TASKS_PER_INFLIGHT_TASK)
    } else {
        config.max_fetching_tasks
    };
    Some(StageBounds { fetch, execution })
}

/// What a worker with `config` tells the scheduler it can hold, counted
/// from dispatch to `ExecuteComplete`, and what its own admission checks
/// against: one action if single-use, both stages' slots if bounded, and
/// 0 (unbounded) otherwise.
#[must_use]
pub fn capacity(config: &LocalWorkerConfig) -> u64 {
    if config.single_use {
        return 1;
    }
    stage_bounds(config).map_or(0, |bounds| bounds.execution.saturating_add(bounds.fetch))
}

/// A semaphore holds at most `Semaphore::MAX_PERMITS`.
fn permits(slots: u64) -> usize {
    usize::try_from(slots)
        .unwrap_or(usize::MAX)
        .min(Semaphore::MAX_PERMITS)
}
