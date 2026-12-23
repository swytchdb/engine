# Retained DAG storage implementation and review

This implementation replaces the resident-effect mirror in the serving engine with retained DAG packages. Changes are
uncommitted. Existing unrelated documentation and scripts were preserved.

## Physical representation

Fresh stores use four pairs named `DataDir/graphs/lane-00.sqlite` and `lane-00.data` through `lane-03.*`. FNV selects one of 256 admission lanes. Each lane maps to one of four independent physical commit containers. Each SQLite database can have WAL and SHM companions. Including the two active directory locks, a fresh engine uses up to **18 active files**, plus the inactive legacy migration lock.

The on-disk `graphs` table maps a canonical key to its published generation, block count and frontier. Two indexed ranges supply blocks in sequence. Small append batches store up to eight delta blocks directly in `deltas`, together with the updated manifest in one FULL WAL transaction. Large appends and physical compaction store payloads in the arena. The `blocks` table maps their sequence numbers to extents. The allocator rounds arena blocks to 64 bytes and coalesces adjacent free ranges. SQLite pages and arena space are reusable without hole punching or vacuum.

A per-key pending allocation/reclamation intent protects replacement. An arena append reserves fresh extents; compaction
reserves a new generation. The worker writes and synchronizes fresh payload extents before the atomic directory
publication. Only then can superseded extents enter the reusable free ranges. An interrupted intent can be reclaimed by
looking up that key's range; it never changes the graph's logical retention boundary. Generations and intents are
storage transaction metadata, not runtime roots or semantic compaction flags.

Active key workers serialize only their own operations. Compression, graph decoding, payload I/O and compaction run
outside shared metadata locks. Group commit combines up to 32 waiting operations. Each allocator step reserves or releases at most 32 arena extents for its key;
publication changes a single manifest and intent. Unrelated keys in the same container can progress while a graph
replacement is paused. There is still brief necessary synchronization on the shared allocator and SQLite's metadata
writer; this is not a claim of zero contention or latency isolation. There is no lock held across an entire graph
operation that serializes independent keys.

SQLite mmap is disabled; each connection has a 128 KiB page-cache setting, at most two connections per container. SQL
readers close before arena reads and delta decoding, preventing payload work from pinning a metadata WAL checkpoint. The 1
MiB journal size setting is a reuse/truncation target, not a hard active-WAL quota: concurrent metadata readers can
delay checkpointing. The transient worker/lock registry contains only active requests/readers and is emptied when they
finish. It is not a resident key or effect index.

Code: [directory and scheduling](../graphstore/store.go), [extent allocation and publication](../graphstore/extents.go), [delta codec](../graphstore/codec.go),
and [engine lifecycle](../effects/graph_durability.go).

### Encoding and previous research

The November 11–13 conversation was retrieved using the task-history service (thread
`01a1cc11-6aa1-78d2-89a8-d01e4c25ac4e`). Its conclusions were key-scoped graph reads, append deltas, immutable effect
references, and duplication of shared effects without durable ownership bookkeeping. The referenced experimental folders
and original codec source were unavailable at their recorded paths. The surviving segment-writer report was also
inspected; its measurements are not evidence for this implementation.

The fallback retains the existing protobuf effect envelope and evidence package. Blocks encode original effect
identities with XOR/unsigned-varint deltas, use prefix lengths against the preceding protobuf envelope, and then apply
checksummed zstd. Blocks are independently decodable. Ordinary publication appends blocks; physical compaction encodes
the remaining package anew. There is no persisted root or compaction flag. A synthetic 1,000-small-envelope round trip
occupied 536 bytes; this is a codec test, not an application compression ratio claim.

## Lifecycle

* Pool insertion queues immutable serialized envelopes before making the vertex visible. Only newly acquired creation
  ownership appends; hydration does not. Binds are copied with their original identity and complete contents into each
  participating package.
* Frontier publication is separately recorded. A pending or aborted effect is not promoted into the published frontier
  on recovery. Releasing the last unpublished context/savepoint reference queues its removal. First hydration after
  recovery also reclaims unpublished crash leftovers; in-process reload preserves effects still owned by a live context.
* Governor eviction uses bounded CLOCK sampling,
  checks completion of pending storage work, and releases cached-DAG and creation references. The trie leaf, frontier
  and subscriptions remain. It does not unsubscribe or delete storage.
* Reads, local emissions, notifications, closure ingestion and key-scoped peer ancestry serving load cold packages
  before using ordinary engine machinery. Reloaded DAGs wake the governor and are eligible again.
* The existing retained-history walk chooses exactly which ancestors to release. Its removal delta is queued after the
  existing history mutex is released. The key worker reads only that key's blocks, removes those identities, and
  publishes a new retained package before reclaiming its previous extents. Both arena ranges and SQLite metadata pages
  are reused.
* Startup visits only the key inventory, creating cold engine leaves. No effect blocks or protobuf histories are
  decoded. A requested graph is loaded through the existing pool/evidence installation machinery. Runtime root flags are
  inferred at retained state snapshots with dependencies below the stored boundary.
* Logical data deletion keeps normal DAG tombstones. Explicit unsubscription and whole-index flush retain their existing
  meanings; neither is used for durable memory eviction. The legacy implementation remains only as the one-time
  migration reader and its existing standalone package API.

## Durability and failures

Each of 256 lanes admits up to 4,096 requests and 512 KiB of charged data, including in-flight work. An idle lane can admit one oversized request. A timer starts work after 2 ms for an idle cohort. Active workers drain subsequent batches immediately. Per-key appends and frontiers coalesce in admission order. Multiple keys can share one FULL WAL commit, and arena writers share payload syncs. A saturated lane backpressures callers. Eviction requires successful storage completion.

Engine-visible data may still be queued. Small deltas and manifest become durable together at WAL commit. Arena payloads first reach the OS, then an arena sync precedes the durable manifest commit. Completion/`SyncStorage` follows both publication and reclamation. The timer is not a 20 ms power-loss
guarantee: queueing, scheduling and filesystem/hardware latency can extend it. Close drains admitted work. Writer errors
stop further admission; durable eviction also vetoes when the store has failed.

An append becomes visible through the new published block count/frontier. A replacement becomes visible through the new
generation. Before publication, recovery discards staged extents; afterward, it reclaims only the old generation.
Pending-intent recovery inspects only interrupted storage transactions, not all retained DAGs. Decoder/checksum errors
fail closed. Process-exit tests cover the intent, reservation, payload-write, payload-sync and publication stages of
both append and compaction. These are not physical power-cut tests. Async commits for separate keys do not provide a
global cross-key power-loss transaction fence.

Migration restores the old mirror, writes and closes a temporary new store, atomically renames it, and syncs the parent
directory on Unix. A failed migration preserves the source; an authoritative new directory never falls back to stale
legacy data. Migration alone may need enough memory for the old reader's eager recovery. Windows directory syncing
remains the existing platform limitation.

## Complexity and architectural self-review

Let K be key count, H be one key's retained records, B its compressed bytes, D its block count, and W the width of a
bind.

1. **Disk contents:** canonical keys, published frontiers, block descriptors and delta-encoded immutable effect/evidence
   envelopes; reusable free extents and crash-recovery intents. No durable effect ownership/refcount index.
2. **Cold lookup:** hash selects a container; a disk B-tree key range supplies extent descriptors. No resident effect
   locator.
3. **100 million keys:** Four arena files, four SQLite databases, up to eight WAL/SHM files and two active locks. The 18-file count is independent of key count. Storage capacity and filesystem/database size limits apply.

4. **Cold resident metadata:** existing engine leaves, subscriptions, filters and frontiers, O(K + frontier widths),
   including the residency state in the original 64-byte leaf payload on linux/amd64. The store tracks latest completions only for active writes. Storage queues are bounded and caches have fixed configuration. Worker locks exist
   only for active work. No O(total retained effects) cold index. One hundred million subscriptions still require
   considerable RAM.
5. **Small effects:** packed compressed blocks sharing SQLite pages for small appends, or 64-byte rounding and a descriptor per arena block. No per-effect
   filesystem allocation. Sparse traffic can produce small blocks and greater descriptor overhead; compaction
   consolidates them.
6. **Wide binds:** a complete O(W)-sized bind copied into W packages can consume O(W²) envelope bytes before
   compression. Logical identity remains one Tip; this avoids durable ownership accounting.
7. **A million bounded-history updates:** old extents are reusable after publication, and free neighbors coalesce.
   Capacity reflects live/temporarily staged packages, allocator fragmentation and historical high water, not cumulative
   writes. Files need not shrink. Metadata pages and WAL files also recycle. Focused tests use 300 cycles and include
   allocated filesystem blocks; no million-update benchmark was run.
8. **Maintenance enumeration:** compaction/reclamation visits only the relevant key's block range. Allocator queries
   examine indexed free ranges, never other DAGs. SQLite checkpoints dirty WAL pages in the affected container. Startup lists engine
   keys and recovers pending storage intents. Explicit reset intentionally lists all keys.
9. **Synchronization:** per-key lifetime locks span operations. Admission uses lane-local locks. Ordinary operations share a read gate with one another. Explicit reset, shutdown and durability fences take its write side. Per-key allocator steps are bounded to 32 extents and necessarily synchronize shared free-space metadata. No full DAG read, encode, write or compaction runs
   inside that lock. Same-container progress is tested by pausing one key's replacement. Queue capacity and storage
   bandwidth remain shared resources.
10. **Recovery work:** O(K) engine key inventory, SQLite metadata WAL recovery and interrupted-intent cleanup; no normal
    retained-effect decoding. A crash during a large replacement can require reclaiming that interrupted key's
    descriptors before Open returns. Legacy migration alone eagerly restores the old format.
11. **Interrupted operations:** reservation intents protect allocated ranges; payload sync precedes atomic publication;
    durable publication precedes old-range reuse. Each cleanup chunk commits both descriptor removal and free-range
    insertion. Recovery chooses the published manifest and cannot resurrect its reclaimed predecessor.
12. **Capabilities:** memory-only eviction/unsubscription, logical deletion, explicit unsubscribe/flush, existing
    retention and migration remain. Durable governor eviction changes residency. Key-scoped ancestry serving hydrates;
    legacy unkeyed effect fetch still uses the resident pool because its request has no key.
13. **Duplication bookkeeping:** none; existing resident creation references remain runtime ownership only.
14. **Simpler representation:** Small appends now use SQLite directly. A whole-package replacement in one SQLite write transaction can monopolize a shared writer. The arena handles these larger operations outside that transaction, using bounded allocator steps.

15. **Second-order corrections:** bounded the amount of encoded payload entering a shared transaction; bounded metadata batches; closed
    SQL reads before decoding; added recoverable extent reuse; preserved frontier ordering; restored only published
    reachable records; discarded final-owner unpublished deltas and unpublished crash leftovers; tied eviction
    reservations to payload identity across leaf deletion/re-insertion; excluded proof-only vertices from independent
    migration packages; vetoed eviction on storage failure; kept history
    release outside trie/storage locks. Active DAGs and their temporary decode/compaction state still must fit memory.
    The governor target is not a hard RSS bound.

Let N be the store's total block-descriptor count, U the requested DAG's decoded bytes, and F its container's free-range
count. Read costs O(log K + log N + D + H + U). Appending D new blocks performs O(D log N + D log F) directory/allocator
work plus encoding the new envelopes. Compaction decodes only that key, with O(H + U) temporary graph memory; block
allocation/reclamation adds O(D log N + D log F) disk-index work. Group commits combine up to 32 bounded per-key steps. Persistent metadata grows with keys, blocks and free ranges on disk. Existing engine
key/subscription state remains O(K); active DAG sizes, configured caches and queued payloads determine transient RAM
use.

## Validation

The current four-container build used **17 physical files for 2,049 keys** in the standalone store. At compaction cycles 100 and 300 the affected database used 20 pages at both checkpoints. The allocated-space test measured **1,343,488 allocated bytes at both checkpoints** and a 96-byte arena. Reloading and evicting the bounded key preserved its one-effect retained package.

With the 2 MiB governor target, 4,096 small effects across 32 keys settled at 2,063,992 engine-accounted bytes, 6,904,864 Go heap bytes and 40.17 MiB process RSS. Sixteen 1 MiB values across 16 keys settled at 1,578,120 engine bytes, 27,478,264 Go heap bytes and 64.91 MiB RSS. The two workloads recorded 64 and 32 package reads, respectively. A separate explicit-eviction test reduced both workloads to 277,640 engine-accounted bytes and zero resident vertices. The corresponding Go heaps were 5,036,200 and 39,648,880 bytes, and process RSS was 36.77 and 91.41 MiB. RSS is the resident-page field from Linux statm multiplied by the 4 KiB page size. The governor target applies to engine accounting.

The current build passed `go test ./... -count=1 -timeout=420s`, including effects (19.395 s), graphstore (32.541 s) and cluster (26.944 s). Focused engine/store race tests passed (15.959 s and 57.680 s), and the connected cold-subscriber/B+ tree race tests passed (2.487 s). The grouped-WAL and in-flight admission tests passed three consecutive race runs. The full vet and whitespace checks passed. The four reported lint findings in untouched files are listed below; graphstore passed lint.

Lifecycle and recovery evidence from the original extent implementation is recorded below. Numeric footprint samples and timings in this section are historical. The performance report covers the current implementation and validation. [Current measurements](storage-performance.md)

* `TestGraphDurabilityResidency`: actual zero resident vertices after eviction, retained subscription, observed disk
  reads, mutation, repeated eviction/reload and lazy recovery.
* `TestGraphDurabilityTransactions`: committed and explicitly aborted transactions with cold participating keys.
  `TestGraphDurabilityConflictAbort` additionally verifies a real `ErrTxnAborted` conflict across cold participating
  keys and checks both keys after disk reload (race detector passed, 6.609 s).
* `TestGraphDurabilityIndependentCompaction`: one key removes a shared bind from its package while another retains it;
  both values survive eviction and restart.
* `TestGraphDurabilityHistoryMemory`: 4,096 small effects and sixteen 1 MiB values. Both cold graphs retained **zero
  pool entries** and **277,640 engine-accounted bytes**. Small-effect engine bytes fell from 7,327,687; Go heap fell
  from 9,037,600 to 2,777,344 after GC. Large-value engine bytes fell from 33,997,951; Go heap fell from 43,771,080 to
  3,692,416. Linux RSS samples were 13,762 pages (53.76 MiB) and 31,532 pages (123.17 MiB), using 4 KiB pages. These are
  process samples, not limits or isolated per-engine allocations.
* `TestGraphDurabilityGovernorPressure`: 2 MiB target, 4,096 small effects across 32 keys and sixteen 1 MiB values
  across sixteen keys. Both read passes caused disk retrieval and subsequent automatic eviction. At settlement the
  samples were 2,063,992 / 1,577,848 engine bytes, 7,130,528 / 11,477,544 Go heap bytes, and 44.90 / 54.58 MiB process
  RSS. Disk reads were 64 / 32; evictions 90 / 47. Heap and RSS are deliberately reported separately from engine
  accounting.
* `TestDurableColdSubscriber`: actual connected loopback QUIC peers; notification causes hydration before any
  application read, subscription persists, and another eviction/reload returns the remote update.
* `TestBPlusDurableResidency`: existing B+ tree API and cluster integration package; point lookup, bounded scan,
  insertion, replacement and deletion after eviction, without index changes.
* `TestGraphStoreScalingAndReuse`: 2,049 keys in 257 standalone-store files; the bounded key's metadata database
  remained at seven pages at updates 100 and 300. Reads did not grow it. `TestGraphStoreAllocatedReuse` includes every
  file's actual allocated filesystem blocks: 5,505,024 bytes at both cycles 100 and 300; bounded-key payload arena
  length was 96 bytes.
* `TestGraphStoreInterruptedUpdates`: child-process exit at five actual append/replacement stages; recovery returns
  exactly the old or new package, reclaims abandoned allocation intents, then accepts further writes.
* `TestGraphStoreIndependentKeys`: a paused compaction and successful persistence/read of another key in the **same**
  container.
* `TestGraphDurabilityConcurrentResidency`: concurrent writers, reads, snapshots/physical compaction and eviction,
  followed by disk readback.
* `TestResidencyReservationSurvivesReplacement`: an old eviction cannot release the reservation of a replacement leaf.
* `TestGraphDurabilityReclaimsUnpublishedRecovery`: an appended but unflushed effect remains invisible after restart and
  is removed from the package.
* `TestGraphDurabilityMigrationProofOwnership`: migration retains proof inside its snapshot without creating a foreign
  subscribed graph. Embedded-proof and migration/recovery race regressions passed, 28.607 s.
* Delta round trip/corruption, double-open rejection, old-format migration, low-budget recovery without destructive
  fallback, explicit flush, failed-write/savepoint behavior and re-ingestion/reclaim checks.

Executed verification:

* `go test ./... -count=1 -timeout=420s`: **passed across all packages after the final recovery and reservation fixes**.
  Engine/effects: 168.089 s; graphstore: 145.661 s; cluster: 44.985 s; beacon: 33.770 s. The run includes memory-only
  behavior, legacy recovery/migration, unsubscription/deletion, transactions and distributed indexes.
*
`go test -race ./graphstore ./keytrie ./cluster -run 'TestGraphStore|TestDurableColdSubscriber|TestBPlusDurableResidency|Test.*Evict|Test.*Pin' -count=1 -timeout=420s`:
passed (251.252 s, 6.391 s, 52.135 s respectively).
* Focused engine race tests covering recovery cleanup, repeated residency, concurrent residency, shared-bind compaction
  and embedded proof recovery: passed, 31.827 s. Trie reservation/pin/eviction race tests passed, 10.169 s.
* After that full run, the migration proof-ownership correction passed the focused migration/recovery race tests; the
  encoder now rejects blocks beyond its decoder/extent budget, with its round-trip/corruption test passing.
* `go vet ./...` passed. `git diff --check` passed.
* Full lint run reports four existing findings in untouched files: two in `graph/bwtree/tree.go`, one in
  `graph/critbit/tree_test.go`, and one in `effects/bootstrap_bind_test.go`. No suppressions were added. Changed files
  have no reported lint findings.
* Initial runs exposed obsolete mirror-error/eager-publication test assumptions, excessive per-table startup commits,
  and the new trie reservation replacement bug. The assumptions were adapted without dropping correctness assertions;
  schema creation now commits once per container, and replacement reservations are independent. Earlier 180/240-second
  aggregate storage runs timed out during fresh-store creation; subsequent complete storage and race runs passed.

The performance follow-up added standard Go benchmarks in `effects/storage_bench_test.go` and `graphstore/sqlite_bench_test.go`. The commit groups and same-transaction and admission tests are in `graphstore/group.go` and `graphstore/group_test.go`.

## File changes

* `graphstore/codec.go`, `store.go`, `extents.go`, `lock_unix.go`, `lock_windows.go`: graph format, physical containers,
  queues, publication, compaction, recovery and directory exclusion.
* `graphstore/store_test.go`, `allocated_linux_test.go`: encoding, page reuse/file scaling, interruption, corruption and
  locking tests.
* `effects/graph_durability.go`: migration, lazy graph loading, persistence hooks, durable eviction and explicit
  synchronization/diagnostic APIs.
* `effects/graph_durability_test.go`: storage lifecycle, memory pressure, shared binds and transaction acceptance tests.
* `effects/durability.go`: retains constructors and migration reader; removes eager serving recovery and destructive
  low-memory fallback.
* `effects/vertexpool.go`: graph persistence hooks; resident reclamation no longer deletes durable effect records;
  hydration bypasses append.
* `effects/context.go`, `context_history.go`: cold-load checks and final unpublished-history release.
* `effects/dag.go`: forwards existing retention releases to package compaction outside the history lock; loads cold history for graph preparation.
* `effects/effect.go`: durable engine state, notification/local-mint hydration, flush/close and explicit unsubscribe
  lifecycle.
* `effects/frontier.go`, `snapshot.go`, `safety_config.go`: hydration at existing read/closure boundaries and durable
  frontier publication.
* `effects/memory.go`, `memory_governor.go`: queued payload accounting and residency-only eviction through the existing
  governor.
* `keytrie/residency.go`, `access.go`, `memory.go`, `residency_test.go`: bounded data-eviction sampling and
  payload-specific reservations, including deletion/re-insertion coverage.
* `cluster/ancestry.go`: hydrates the requested graph while serving key-scoped ancestry.
* `cluster/graph_durability_test.go`: connected-peer and existing B+ tree acceptance tests.
* `effects/durability_test.go`, `context_savepoint_test.go`, `evidence_test.go`, `beacon/topology_recovery_test.go`:
  preserve migration/error/savepoint assertions while replacing mirror-specific plumbing and the intentionally obsolete
  delete-on-eviction/delete-on-low-memory expectations. The embedded-proof test explicitly publishes its owner and
  hydrates the recovered graph; all proof/frontier assertions remain. The topology test expects the new store's closed
  sentinel.
* `effects/config.go`, `beacon/runtime.go`: describe retained-DAG durability instead of a resident mirror.
* `go.mod`, `go.sum`: embedded SQLite and its dependencies.

## Decisions and limits

Four commit containers and the separation of 256 admission lanes from physical files were selected after comparing actual FULL SQLite commits across layouts. Queue limits, the 2 ms collection interval, the 128 KiB connection cache and the 64 KiB block target remain tuning choices.

The largest active graph and its temporary decoding/compaction
state must fit available memory. Blocks have a 1 GiB decode/extent budget; the encoder rejects envelopes/blocks that
exceed it. This does not cap the total stored DAG size, which can span many blocks. The old migration source is
preserved and consumes disk space until deliberately retired. Shared allocator/directory contention, full key-inventory
startup, SQLite's additional dependency footprint, and asynchronous cross-key crash windows are explicit tradeoffs. A
hard RSS bound, global cross-key power-loss atomicity and physical power-failure testing are not claimed.
