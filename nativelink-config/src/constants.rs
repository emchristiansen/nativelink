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

//! The arbitrary values behind configuration defaults, each with where it
//! came from and what to measure again before changing it.

/// The default bound on how long the action at the head of the waiting
/// queue waits for memory before it starts regardless, in seconds.
///
/// Provenance: Blackboard docs/design/memory-admission.md, section 3: with no gate, the longest spell
/// of available memory under 40 GiB on 2026-12-12 was 270 s (201 spells;
/// median 30 s, 90th percentile 90 s), so a wait past 300 s means the gate's
/// picture is wrong rather than that memory is short. Approved by Eric with
/// gate-363. Before changing it, re-measure the spells under the floor.
pub const DEFAULT_MEMORY_ADMISSION_MAX_WAIT_S: u64 = 300;

/// A priority-100 landing gets the default 300-second memory wait bound
/// as a head start over priority-zero author work.
/// Before changing the slope, remeasure low-memory spells, queue waits
/// under sustained landing traffic, and the highest priority clients send.
pub const QUEUE_BOOST_NANOS_PER_PRIORITY: u64 =
    DEFAULT_MEMORY_ADMISSION_MAX_WAIT_S * 1_000_000_000 / 100;

/// The least the Memory-Admission's wait bound may be, in seconds. A
/// configured value under it is raised to it.
///
/// Provenance: Eric's rule of 2026-12-09 that any timeout we set is at least
/// 60 seconds, repeated in the proposal (section 4, question 1: the bound is
/// "never under 60 s"). It is not a measurement; it changes only with that
/// rule.
pub const MIN_MEMORY_ADMISSION_MAX_WAIT_S: u64 = 60;
