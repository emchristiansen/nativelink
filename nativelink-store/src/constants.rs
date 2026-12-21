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
///
/// The build master chose 16 on 2026-12-09, half the store's 32-job retirement capacity.
/// Serial batches were estimated to delete 100 to 294 files per second, against about 842 deletions per second needed at the observed peak.
/// A scratch ZFS probe measured 1,450, 14,703, and 40,426 file deletions per second with 1, 8, and 32 workers, respectively.
/// Before changing this limit, remeasure the backlog peak, deletion rate, and write latency during a burst.
pub const READY_RETIREMENT_JOBS: usize = 16;

/// The most consecutive `Unref` units a filesystem store's retirement drain
/// takes off its queue as one batch (see
/// [`crate::filesystem_store::FileEntry::try_unref_batch`]).
///
/// Provenance: chosen by the build master on 2026-12-11 (23:5x PST) from the
/// drain's journal reports on the workstation's `NativeLink` server that night
/// (`nl-stall-2346`, 07:22 to 07:50 UTC). With 256-unit batches the drain ran
/// about 19,600 units a second when its admissions were quick (07:48:51 to
/// 07:49:11) and 50 to 400 a second for minutes at a time otherwise
/// (07:36:00 to 07:38:20, 336 a second; 07:49:21 to 07:49:51, about 160),
/// with each batch pending 0.3 to 9.3 s, while about 3,800 units a second
/// arrived on average and up to about 24,000 in bursts (07:33:00 to
/// 07:35:30). The process was at its blocking-pool ceiling (772 threads: 256
/// workers, 512 blocking, 4 others), so each of a batch's parallel jobs paid
/// one queue wait for a blocking thread, and a batch retired at most 256 files
/// per wait. A batch of this size spreads over about
/// [`READY_RETIREMENT_JOBS`] jobs of about 256 files each, so one such wait
/// retires 16 times as many files, enough for the average arrival rate at a
/// one-second wait. Each job then runs about 256 renames or unlinks in a row
/// under its lanes' admissions: about 0.4 s at the quick rate above (about
/// half the units are remove callbacks, so about 10,000 files a second over
/// 16 jobs, 1.6 ms each), and up to 2.6 s at the 3.4 to 10 ms per operation
/// measured on 2026-12-05. A deletion or another retirement of one of those
/// lanes waits that long at most, behind no other batch. Recheck the drain's
/// `units_run` rate and the longest admission hold in its backlog reports
/// before changing it.
pub const RETIREMENT_DRAIN_BATCH: usize = 4096;

/// The most units a filesystem store's retirement drain keeps in flight
/// behind the unit it is running: the jobs of earlier batches whose
/// retirement lanes were busy when their batch was formed. While
/// fewer are in flight, the drain starts its next unit as soon as the jobs
/// of its current batch that hold their lanes and a capacity permit have
/// finished, without waiting for a busy lane or for capacity; at this many it waits for one of them to finish.
///
/// Provenance: chosen by the build master on 2026-12-11 from the same journal
/// as [`RETIREMENT_DRAIN_BATCH`]. One lane's admission was held for up to
/// 9.7 s (07:25:50 UTC, `held_ms: 9697`) and others for 3 to 7 s, and the
/// whole drain waited for it. A batch of [`RETIREMENT_DRAIN_BATCH`] units puts
/// about 16 in each of the 257 lanes, so a lane held for 10 s while the drain
/// runs at its quick rate of about 20,000 units a second gathers about 800
/// units; this bound lets about 80 lane-stalls of that size overlap before
/// the drain waits. Each unit in flight holds one entry and a small future, a few
/// hundred bytes. Recheck against the backlog reports' `background_units` if
/// the drain is often at this bound.
pub const RETIREMENT_BACKGROUND_UNITS: usize = 65_536;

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

/// The least a filesystem store counts any file at, in bytes on disk: each
/// file counts its allocated blocks (`st_blocks` × 512) or this, whichever is
/// more (`cas-disk-bound/design.md`, R4).
///
/// Provenance: chosen by the build master and the io-investigator on
/// 2026-12-10. `rpool` has ashift 12, so 4 KiB is the smallest allocation of
/// a block that is not embedded in its block pointer. A blob small enough to
/// be embedded reports one or two 512-byte blocks for ever while it costs a
/// dnode (512 bytes) and a directory entry, so the floor errs toward
/// over-counting. One CAS shard sampled that evening (`cas/content/d2/7f`,
/// 4,000 files) had 31.6% of files at 2 blocks, mean length 83 bytes; the
/// floor adds about 2.6 GiB to the whole CAS. One Action-Cache shard (3,000
/// files) had none under it. Reconsider if the pool's ashift changes or the
/// share of tiny files grows enough to matter against the bound.
pub const MIN_FILE_DISK_BYTES: u64 = 4 * 1024;

/// How often a filesystem store on ZFS runs its settle pass, which re-reads
/// the files whose disk reading may not yet be final
/// (`cas-disk-bound/design.md`, R1).
///
/// Provenance: chosen by the build master on 2026-12-10. It is about a fifth
/// of a median transaction-group sync on the workstation (p50 5.5 s over
/// 17,000 groups, see [`SETTLE_TIME`]), so a file is re-read at most a second
/// after its signal. Each pass reads the pool's `txgs` kstat once and stats
/// only the files that are due. Reconsider if a pass's cost shows against
/// serving.
pub const SETTLE_PASS_PERIOD: Duration = Duration::from_secs(1);

/// On the time signal, how long after a file's first reading the settle pass
/// re-reads it: the time within which the transaction group holding its
/// writes has synced (`cas-disk-bound/design.md`, R1). Used when the pool's
/// `txgs` kstat has no rows (`zfs_txg_history` 0) at that pass.
///
/// Provenance: from the io-investigator's transaction-group logger
/// (`/home/eric/.local/state/io-owner/reports/n1127/txg-all.tsv`, read from
/// `/proc/spl/kstat/zfs/rpool/txgs`): the last 17,000 synced groups, from
/// 15:43 on 2026-12-09 to 19:11 on 2026-12-10 (about 27.5 h), had a sync time
/// per group of p50 5.5 s, p90 8.1 s, p99 15.8 s, p99.9 32.9 s and max
/// 87.7 s. A write waits up to one sync in the open group and then its own,
/// so the rule is twice the longest sync seen plus `zfs_txg_timeout` (5 s
/// here): 2 × 87.7 + 5, about 180 s. `zfs_txg_timeout` alone bounds only how
/// long a group stays open on an idle pool. Re-measure from the same logger
/// before changing it.
pub const SETTLE_TIME: Duration = Duration::from_secs(180);

/// How long after a re-reading the settle pass re-reads a file again, until
/// two consecutive re-readings agree (`cas-disk-bound/design.md`, R1).
///
/// Provenance: chosen by the build master on 2026-12-10. It is the 60 s floor
/// of Eric's 2026-12-09 rule for waits we set, and about a third of
/// [`SETTLE_TIME`], so a second re-reading that agrees with the first was
/// taken long enough after it that a group still syncing would have moved
/// it. Reconsider with [`SETTLE_TIME`].
pub const SETTLE_REREAD_INTERVAL: Duration = Duration::from_secs(60);

/// The most times the settle pass re-reads one file; its last re-reading
/// then stands (`cas-disk-bound/design.md`, R1).
///
/// Provenance: chosen by the build master on 2026-12-10. [`SETTLE_TIME`]
/// plus three [`SETTLE_REREAD_INTERVAL`]s is 360 s, twice the 180 s derived
/// from the longest sync seen, so a file is followed well past any sync
/// measured. On the group signal the first two re-readings agree, since a
/// synced group's block count is final. If the files whose settling ends
/// here without two agreeing re-readings are not zero after the switch, the
/// settle constants are re-measured.
pub const SETTLE_MAX_READS: u32 = 4;

/// The `statfs` filesystem type of ZFS on Linux. A filesystem store whose
/// content directory reports it settles its files' readings with the pool's
/// transaction groups; any other filesystem allocates at write, so its first
/// reading is final.
///
/// Provenance: not a choice but a fact of the kernel module, measured by the
/// build master on 2026-12-10 with `stat -f -c %t` on the workstation's CAS
/// content directory (`rpool/cache`): `2fc12fc1`. The design names
/// 0x2fc12fc2; the measured value is used. Re-check it against `stat -f` if
/// ZFS stores stop being detected.
pub const ZFS_SUPER_MAGIC: i64 = 0x2fc1_2fc1;

/// Prepare a new generation in the background, outside the signal handler.
/// Five minutes matches the existing optional content census interval.
pub const SNAPSHOT_PERIOD: Duration = Duration::from_mins(5);

/// Per store, share at most 512 background metadata reads every 8 ms
/// between discovery and allocation settlement. Zero interval disables pacing.
/// The workstation's 2026-12-20 cold scan issued about 96,000 discovery
/// reads/s (25,537,412 CAS entries in 267 s), before settlement.
/// Start at two thirds of that combined, in sub-1% bursts, and remeasure
/// on storage with different metadata costs. Foreground reads never wait here.
pub const METADATA_BURST: usize = 512;
/// The optional interval is 8 ms (512 reads per burst).
/// Leave pacing off unless Eric approves delaying fallback startup.
pub const PACE_METADATA: bool = false;
pub const METADATA_INTERVAL: Duration = Duration::from_millis(8);

/// Preserve the existing concurrency ceilings independently of the rate.
/// Eight blocking tasks cover sixteen 16-shard batches; the flat loader
/// historically allows up to 200 metadata futures.
pub const SHARD_SCAN_PARALLELISM: usize = 8;
pub const SIMULTANEOUS_METADATA_READS: usize = 200;
