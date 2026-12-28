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

/// Opt-in wait in seconds for a landing head (execution priority 100 or higher).
/// Only the head of the waiting queue may start at its bound, one forced start at a time (gate-363).
/// Eric, 2026-12-22: "M2 - waiting 300s is implausibly long - 60s is better".
pub const LANDING_HEAD_MAX_WAIT_S: u64 = 60;

/// The landing service sends this REAPI priority through `slot_re_priority`.
/// At or above it, a queue head uses `landing_head_max_wait_s` as its wait bound.
/// The I/O investigator chose the boundary on 2026-12-13 to preserve landing CPU share after dispatch.
/// Revisit it if the service changes the priority it sends.
pub const LANDING_PRIORITY_THRESHOLD: i32 = 100;

// Retired QUEUE_BOOST_NANOS_PER_PRIORITY to give landing strict priority.
// Eric, 2026-12-07: "We really should prioritize landing PRs over anything else that's a part of the build system."
// From 19:23 to 19:25 PST on 2026-12-21, NativeLink recorded mean waits of 631 s for 534 priority-0 starts and 355 s for 26 priority-100 starts.
// The old three seconds per point let ordinary work erase a 300 s lead.
// The memory admission bound above still applies to the current waiting head.

/// The least the Memory-Admission's wait bound may be, in seconds. A
/// configured value under it is raised to it.
///
/// Provenance: Eric's rule of 2026-12-09 that any timeout we set is at least
/// 60 seconds, repeated in the proposal (section 4, question 1: the bound is
/// "never under 60 s"). It is not a measurement; it changes only with that
/// rule.
pub const MIN_MEMORY_ADMISSION_MAX_WAIT_S: u64 = 60;
