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

/// Bucket boundaries, in seconds, of `cache.evict.age`: how long an entry had
/// gone unaccessed when an evicting map removed it. They run from a minute,
/// for a store churning faster than its working set, to ninety days, for a
/// large store whose oldest entries are long idle.
pub const CACHE_EVICTED_AGE_BOUNDARIES_SECONDS: [f64; 14] = [
    60.0,        // 1 minute
    300.0,       // 5 minutes
    900.0,       // 15 minutes
    3_600.0,     // 1 hour
    10_800.0,    // 3 hours
    21_600.0,    // 6 hours
    43_200.0,    // 12 hours
    86_400.0,    // 1 day
    172_800.0,   // 2 days
    259_200.0,   // 3 days
    604_800.0,   // 7 days
    1_209_600.0, // 14 days
    2_592_000.0, // 30 days
    7_776_000.0, // 90 days
];

/// Buck2 writes a configuration ID as sixteen hexadecimal digits before the package.
/// Only strip components of this width so ordinary package names survive.
pub const BUCK2_CONFIG_HASH_LEN: usize = 16;

/// Most bytes one blocking task reads from a file before it returns the piece
/// to its async caller, which sends it on and only then asks for the next
/// piece, so a reader holds at most one piece at a time.
///
/// Every `tokio::fs::File` read is its own blocking-pool task, and the pool
/// serializes every spawn behind one mutex. On 2026-12-27 the io-investigator
/// measured, on the live workstation `NativeLink` (build c5667da2, tokio 1.53.3,
/// a uprobe on `Spawner::spawn_task` over 10 s), 72,221 such per-chunk reads
/// plus 35,554 opens and 34,378 `fstat`s from store reads, and 1.15 million
/// contended acquisitions of the pool's mutex in 15 s. Reading a part in one
/// task per piece removes nearly all of them, since almost every blob is far
/// below this size.
///
/// 1 MiB, not more, because it is what each concurrent reader holds:
/// concurrent reads are bounded only by the open-file budget (about 24,576),
/// and 1,000 reads at once hold 1 GiB at 1 MiB against 16 GiB at the 16 MiB
/// first chosen (lowered on a non-author read of the change, 2026-12-28). A
/// piece is rounded down to a whole number of send chunks (see
/// [`crate::fs::piece_bytes`]). Reconsider it against the memory of concurrent
/// reads and the share of blobs larger than one piece.
pub const FILE_READ_PIECE_BYTES: usize = 1024 * 1024;

/// Largest chunk a `tokio::fs::File` read returned, whatever buffer it was
/// given: tokio's `io::blocking::DEFAULT_MAX_BUF_SIZE`, 2 MiB in tokio 1.53.3
/// (`src/io/blocking.rs` line 27). A piece read in one blocking task is sent
/// on in chunks no larger than this, so readers see the chunk sizes they saw
/// when each chunk was its own `tokio::fs` read. Check it against tokio's
/// value when tokio is upgraded.
pub const TOKIO_FS_MAX_READ_BYTES: usize = 2 * 1024 * 1024;

/// The main runtime grows its blocking pool on demand up to this ceiling.
/// At 16:04:11 PST on 2026-12-31 a 4,096-thread pool plus workers overflowed the tracing registry's 4,096 sharded-slab slots.
/// Leave 256 slots for async workers and 256 for other threads and headroom.
/// Startup lowers the ceiling further on larger hosts.
/// Recheck peak thread counts, blocking queue wait and memory during input fetch bursts before changing it.
pub const MAX_BLOCKING_THREADS: usize = 3_584;

/// The blocking pool deliberately never times out an idle thread.
/// Tokio stops counting a timed-out thread before its thread-local tracing registration is dropped.
/// Replacements can then exceed the startup thread budget while the old threads are still exiting.
/// On 2027-01-02 at 02:23:19 PST, sharded-slab aborted at thread index 4,103 with 4,096 slots.
/// Keeping the pool at its peak until shutdown preserves the startup bound.
/// Tokio 1.53.3 passes this duration to `parking_lot`, whose checked addition gives no deadline.
pub const BLOCKING_THREAD_KEEP_ALIVE: std::time::Duration = std::time::Duration::MAX;

/// Sample once per second to resolve stalls within the 30 s waits seen on 2026-12-30.
/// Revisit the cadence if shorter stalls matter or reading worker counters becomes costly.
pub const RUNTIME_SAMPLE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
