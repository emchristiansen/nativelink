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

use core::time::Duration;

/// The shortest interval between two slow-tier touches of one key. See
/// [`crate::fast_slow_store::FastSlowStore::touch_slow_store`].
pub const SLOW_TOUCH_INTERVAL: Duration = Duration::from_mins(1);

/// The largest message a tonic gRPC endpoint decodes unless configured
/// otherwise. A slow-tier touch sent to a `GrpcStore` is a `REv2`
/// `FindMissingBlobsRequest`, which the remote CAS rejects past this size.
pub const GRPC_DEFAULT_MAX_DECODING_MESSAGE_SIZE: usize = 4 * 1024 * 1024;

/// The most keys one slow-tier touch request carries; a touch of more keys
/// (a big input tree) is split into batches of at most this many.
///
/// An encoded digest in a `FindMissingBlobsRequest` takes at most 79 bytes:
/// a 64-character hex hash (66 with its tag and length), a size of up to 10
/// varint bytes (11 with its tag), and 2 bytes for the repeated field's tag
/// and length. 16384 digests are then at most about 1.3 MB, under a third of
/// [`GRPC_DEFAULT_MAX_DECODING_MESSAGE_SIZE`], which leaves room for a long
/// instance name and a server configured below the default.
pub const SLOW_TOUCH_MAX_KEYS_PER_BATCH: usize = 16 * 1024;

/// The shortest interval between two writes of one file's disk access time by
/// a `FilesystemStore` `has` that found it. See
/// [`crate::filesystem_store::AtimeTouchRecord`].
///
/// The startup scan orders the files by access time, so the order only needs
/// this granularity, which is finer than the kernel's own `relatime` (a read
/// updates the access time at most once a day). It keeps a busy key to one
/// access-time write an hour instead of one per `has`.
pub const FILESYSTEM_ATIME_TOUCH_INTERVAL: Duration = Duration::from_hours(1);

/// The most `has` batches of access-time writes a `FilesystemStore` queues for
/// its one access-time writer; a batch that finds the queue full is dropped
/// and counted. See [`crate::filesystem_store::AtimeTouchStats`].
///
/// Right after a restart every loaded entry is due a write, so each
/// `FindMissingBlobs` batch (up to `SLOW_TOUCH_MAX_KEYS_PER_BATCH` keys from a
/// worker's touch) offers one. The queue holds weak references, 8 bytes each,
/// so a full queue of the largest batches is about 8 MiB.
pub const ATIME_TOUCH_QUEUE_CAPACITY: usize = 64;

/// The maximum combined number of retirement renames, variant unlinks and retired-file deletions running in one store.
///
/// Provenance: chosen by the build master on 2026-12-05 from a measurement of
/// the workstation's `NativeLink` server that day (10:46 to 10:58 PST, CAS on a
/// ZFS dataset, 256 content shards). The store made about 715 CAS writes and
/// 475 evictions a second, so about 700 files a second had to be retired,
/// while its one retirement admission and one deletion drain let ZFS record
/// only 96 to 293 unlinks a second, that is 3.4 to 10 ms an operation, one at
/// a time. Evicted files piled up: 4,135,095 files (1,623 GiB) on disk against
/// 1.12 million indexed entries (1,135 GiB).
/// Each shard queues separately so waiting for a directory does not consume another shard's capacity.
/// Aggregate throughput on ZFS still needs measurement.
pub const FILESYSTEM_RETIREMENT_PARALLELISM: usize = 32;

/// Maximum jobs sharing one store's immediately available directories in an eviction batch.
/// At 10 ms per unlink, sixteen jobs can cover the observed peak of 842 evictions per second while leaving half the store's admissions available.
/// Recheck backlog growth, unlink throughput and write latency under peak load before tuning.
pub const READY_RETIREMENT_JOBS: usize = 16;

/// How often a filesystem store that reports cache metrics counts the files in
/// its content directories against the entries of its map (see
/// [`crate::filesystem_store::ContentCensus`]).
///
/// Provenance: chosen by the build master on 2026-12-10, for the CAS disk-bound
/// investigation (`cas-disk-bound/design.md`, "The fork reading"). Listing the
/// 256 shards of the workstation's CAS (2,574,188 names) with `ls -f` took
/// about 4 s that evening, so a census every five minutes costs about 1% of one
/// blocking thread. The store held 390 GiB apparent of files it did not track
/// after about eight hours, growing about 100 GiB an hour, so a gap shows
/// within one or two censuses of its start. Reconsider if a census takes much
/// longer than that measurement, or if a gap needs finer timing.
pub const FILESYSTEM_CONTENT_CENSUS_EVERY: Duration = Duration::from_mins(5);

/// The most files a content census names in its log line when the store holds
/// files its map does not (see [`crate::filesystem_store::ContentCensus`]).
///
/// Provenance: chosen by the build master on 2026-12-10. The names are for a
/// person telling the classes of extra file apart (no entry for the key, or
/// another generation of it), not for a full list; 32 names keep one log line
/// readable and bound it at a few kilobytes however large the gap is.
pub const FILESYSTEM_CONTENT_CENSUS_SAMPLE: usize = 32;

/// The most file names a content census looks up in the store's map under one
/// hold of the map's lock.
///
/// Provenance: chosen by the build master on 2026-12-10. A lookup that does
/// not promote is a hash probe of well under a microsecond, so 1,024 of them
/// hold the lock for well under a millisecond, while a census of the
/// workstation's 2.6 million files takes about 2,500 holds. Reconsider if the
/// map's lock shows contention during a census.
pub const FILESYSTEM_CONTENT_CENSUS_LOOKUP_BATCH: usize = 1024;

/// How often a filesystem store that reports cache metrics records its
/// retirement and deletion backlogs (see
/// [`crate::filesystem_store::RetirementBacklog`]).
///
/// Provenance: chosen by the build master on 2026-12-10, equal to the
/// retirement drain's own backlog report interval (10 s). Each sample reads
/// one counter set under the retirement queue's lock and one under each
/// lane's lock (258 lanes on a sharded store), so it costs microseconds. The
/// retirement admission holds measured that day lasted 6.6 to 119 s, so a
/// backlog of that kind spans several samples.
pub const FILESYSTEM_RETIREMENT_BACKLOG_SAMPLE_EVERY: Duration = Duration::from_secs(10);
