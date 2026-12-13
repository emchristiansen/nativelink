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

/// Existing SimpleSpec kill grace period, in seconds, from the scheduler configuration.
pub(crate) const DEFAULT_UNACKNOWLEDGED_KILL_TIMEOUT_S: u64 = 60;

/// The Memory-Reservation, in KiB, given to an action that carries none
/// while the Memory-Admission (gate-362) is on: 0.25 GiB.
///
/// Provenance: rule 0 of the design, Blackboard's
/// `docs/design/memory-admission.md` (PR #8921, section 3, "Any other
/// action, and one that carries none"), approved by Eric with gate-362 on
/// 2026-12-12. The actions seen without a kind of their own on the
/// workstation that day, `python3` and `clang`, held 0.02 to 0.03 GiB each;
/// 0.25 GiB covers them with room and is still small beside a Rust compile
/// (4 GiB). It is a placeholder like the other reservations: before
/// changing it, read the recorded `peak_memory_kb` of actions that carry no
/// `memory_kb` over at least a working day and take their 95th percentile.
pub const MEMORY_ADMISSION_DEFAULT_RESERVATION_KB: u64 = 256 * 1024;

/// The least rise in a worker's room, in KiB, that wakes the matcher on a
/// Memory-Admission capacity report; a smaller rise wakes it only when it
/// brings the room up to the reservation of the oldest waiting action.
///
/// Provenance: the io-investigator's read of nativelink PR #51 on
/// 2026-12-12 (item 4): a report arrives every second, and waking a full
/// pass for any rise, even 1 KiB, runs the matcher about once a second when
/// nothing can start. The smallest reservation any action carries is the
/// default above, so a rise smaller than it cannot by itself make room for
/// an action that had none, except one already that close, which the
/// oldest-waiter rule covers for the head. Before changing it, measure the
/// matcher's pass cost and how often reports rise by less than this.
pub const MEMORY_ADMISSION_WAKE_RISE_KB: u64 = MEMORY_ADMISSION_DEFAULT_RESERVATION_KB;
