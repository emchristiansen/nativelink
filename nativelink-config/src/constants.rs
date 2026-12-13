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

/// The Memory-Floor's default, in KiB: 40 GiB that the Memory-Admission
/// leaves to the rest of the machine, taken off `MemAvailable` before any
/// action is admitted.
///
/// Provenance: the io-investigator's proposal, Blackboard
/// `docs/proposals/memory-admission.md` section 3, read on the workstation on
/// 2026-12-12 and approved by Eric as gate-362 (MG 0, 16:02 PST 2026-12-12).
/// 30.4 GiB of it is the kernel's high watermark for the main zone
/// (`/proc/zoneinfo`; under it the kernel is already reclaiming in the
/// background); the other 10 GiB is a placeholder for actions that outgrow
/// their reservations, to be replaced by the 99th percentile of how far the
/// running actions together run over their reservations. Of that day's 1,859
/// samples of available memory, 19.6% were under 40 GiB. Before changing it,
/// re-read the zone watermarks and the recorded overrun sum.
pub const DEFAULT_MEMORY_ADMISSION_FLOOR_KB: u64 = 40 * 1024 * 1024;

/// The default bound on how long the action at the head of the waiting
/// queue waits for memory before it starts regardless, in seconds.
///
/// Provenance: the same proposal, section 3: with no gate, the longest spell
/// of available memory under 40 GiB on 2026-12-12 was 270 s (201 spells;
/// median 30 s, 90th percentile 90 s), so a wait past 300 s means the gate's
/// picture is wrong rather than that memory is short. Approved by Eric with
/// gate-362. Before changing it, re-measure the spells under the floor.
pub const DEFAULT_MEMORY_ADMISSION_MAX_WAIT_S: u64 = 300;

/// The least the Memory-Admission's wait bound may be, in seconds. A
/// configured value under it is raised to it.
///
/// Provenance: Eric's rule of 2026-12-09 that any timeout we set is at least
/// 60 seconds, repeated in the proposal (section 4, question 1: the bound is
/// "never under 60 s"). It is not a measurement; it changes only with that
/// rule.
pub const MIN_MEMORY_ADMISSION_MAX_WAIT_S: u64 = 60;
