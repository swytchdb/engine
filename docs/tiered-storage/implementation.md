# Engine disk tier

## What changed

Setting `EngineConfig.DataDir` opens a per-key graph store. The trie still publishes the live frontier, the vertex pool
still owns resident effects, and the engine still chooses snapshot boundaries and transaction verdicts. A healthy
resident writer publishes to the usual trie and replication paths. Selection by the memory governor, loss of a
subscribed replica, an explicit checkpoint, and clean shutdown can each request a package on disk. A worker saves the
retained projection of the selected frontier. Several requests for the same key can share one worker batch.

The starting revision was `c8b1789ff149a68a11c1b575689343577c642908` on `main`. The implementation is uncommitted.
The [epsilon measurements](performance.md) and [individual benchmark runs](epsilon.csv) accompany this report.

## When a key moves to disk

The CLOCK governor offers sampled resident keys for storage under pressure. Once the store covers a sampled frontier,
the governor can release its resident references and keep the subscription. A standalone engine with plenty of RAM can
also run until shutdown without persisting its ordinary mutations.

A separate monitor samples membership, bidirectional reachability and history witnesses once per second. When the
unreachable set changes during an outage, it scans local subscriptions in bounded trie batches. Adding or removing
a subscriber reevaluates that key immediately using the same policy and the latest sample. Losing the last covering
subscriber while another subscriber is down starts protection. A joining subscriber lifts protection when it supplies
evidence for the current frontier.

One worker visits the existing protected set and admits at most one proactive checkpoint at a time. Covered keys and
keys with outstanding persistence are skipped. A busy lane leaves the key eligible at the next sample. Before building,
the physical writer rechecks current subscriptions and peer progress so another peer can take over during a stall.
Explicit writes, pressure eviction and shutdown keep their own persistence requirements. Healthy keys need no policy entry.

The existing history contract treats the processed counter as one exact local effect. A peer's minted progress can
witness its own tips. A greater processed counter on a different key supplies no evidence about the missing branch.
Recovery requires frontier coverage by the same reachable subscriber. A solicited discovery response from that
subscriber can also name the frontier directly. A live peer with inconclusive evidence leaves stronger local durability
in force. These checks are conservative for busy keys whose heartbeat witnesses move past their frontier between
samples.

Protected incoming publications can offer asynchronous physical work. Protocol handlers finish their ordinary
arbitration and replies without waiting for it. A successful application flush waits for the affected key's ordered
physical batch after publication and outside the arbitration locks. An ordinary multi-key transaction reaches its usual
verdict first. Only protected participant keys require physical completion. There is no additional atomic disk commit
across keys. A context cancellation, failed admission, missing required history, five-second shared deadline, or device
error after commit returns an error matching `effects.ErrLocalDurability`. The write is already visible. Repeating a
non-idempotent command can apply it twice. Transaction aborts and ambiguous outcomes retain their existing errors. A
failed disk leaves an unprotected write available. Losing the disk therefore costs local capacity and can cost the
ability to confirm durability for affected writers.

## Representation and publication

Each of four physical containers has a SQLite database and an extent file. SQLite uses WAL, a 128 KiB configured page cache per connection and disabled mmap.
Publication uses synchronous FULL with automatic checkpoints at 256 pages. The database contains key
manifests, inline deltas, extent descriptors, indexed free space, and interrupted allocation or reclamation intents.
Each manifest identifies a generation, its published block count, and its engine-selected tips. A key with many effects
occupies additional records and blocks in these containers. It consumes no additional filesystem inode.

Small effects share blocks. Each compressed block contains delta-coded original effect identities and prefix-coded
envelopes in a checksummed zstd frame. The envelopes use the engine wire codec, including snapshot evidence packages and
canonical key handling. Large single records can use a raw frame containing both identity words, the envelope and a
CRC32C. For records at least 64 KiB the writer estimates compressibility from a 4 KiB sample. The sample changes only
encoding selection. Shared transaction binds can occur in each participating key's projection.

A worker reads the previous durable frontier from the key manifest. Starting at the current trie tips, it walks
key-specific dependencies with one visited set and stops at members of that durable frontier. If an old frontier branch
is outside the newly reached region, the worker reclaims its unpublished tail and streams a replacement generation. The engine's compaction cut permits a
missing predecessor. Other branches still owned for this key can remain in the projection. A missing required vertex
abandons the candidate before physical publication. This check protects the interpretation of a stored package and never
participates in transaction admission.

Inline deltas and their frontier commit together in SQLite. The extent path first commits a key-scoped allocation
intent. During the walk, the worker marshals each effect into the current block. It writes buffered blocks when their
encoded sizes reach 4 MiB or their count reaches 32. A single effect can exceed the byte target. The visited identities
and traversal stack scale with graph shape. Live envelope and frame buffers scale with the batch and largest effect.

Each shard has one additional SQLite connection for unpublished reservations. Reservation-only groups use synchronous
NORMAL and disable automatic checkpoints on that connection. A group containing a publication uses FULL. After the
last arena write the worker requests one payload sync, then publishes the frontier and block range in a FULL WAL
transaction. That commit also fences preceding reservation frames. Reclamation of the old ranges follows publication. Restart resumes only outstanding intents. Grouped
SQLite transactions and grouped payload synchronization amortize device barriers across active keys.

Allocation uses an indexed best-fit search with splitting and coalescing of adjacent free ranges. SQLite can reuse
deleted inline pages. A file can retain its high-water size after compaction and service subsequent allocations out of
those ranges. A full index reset explicitly deletes all key packages. Ordinary append and reclamation operate on one key
and the allocator indexes.

## Execution, ownership and synchronization

| Path                      | Material change                                                                                                                                                                                                                                                                                                                                                                                                   |
|---------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Trie publication          | A frontier change invalidates the leaf’s eviction hint after dropping trie locks. Protected keys can request a checkpoint. Only explicit key deletion requests durable removal, and the writer checks that the key is still absent when it processes the request.                                                                                                                                                 |
| Vertex insertion          | Context effects, cache-only peer fetches, pending transactions, and savepoint effects continue through ordinary pool ownership. A bare pool insertion creates no durable key. Published snapshots carry their embedded proof through the existing evidence serializer.                                                                                                                                            |
| Deferred reclaim          | The existing re-ingestion regression reproduced a successful owned Put against an entry that reclaim had already removed. Reclaim holds the vertex creation mutex while claiming and deleting it. An owned Put finding the tombstone under this mutex now retries the pool lookup and installs into the current entry. This reuses the existing lock.                                                             |
| Compaction                | The existing engine marks a retained root and releases the creation references below its cut. The first root transition invalidates coverage. A protected key offers a replacement immediately. Capacity eviction and explicit checkpoints can subsequently publish a full replacement for resident history. The disk worker does its encoding and physical reclamation asynchronously.                           |
| Resident eviction         | The governor samples the existing CLOCK cursor, checks pin eligibility and requires a completed package matching the current immutable tip set. It drops cached-subdag adoption references and runs the existing key-specific creation-reference release walk. The leaf, frontier and subscribers survive. Deferred pool reclamation and Go reachability govern subsequent object lifetime.                       |
| Memory pressure           | A durable engine retains the key and its frontier. The governor can release resident history once a spill covers that frontier. While spills stall or fail, producer pacing continues and resident memory can exceed the target.                                                                                                                                                                                  |
| Cold transitions          | Only a key currently loading or releasing resident references has a transition entry. Resident accesses check the leaf flag and bypass the transition map. Eviction declines an active transition. Concurrent cold readers share one completion.                                                                                                                                                                  |
| Replication and discovery | The receiver processes ephemeral messages before considering disk. For a cold projection, it checks available frontier and dependency vertices before optional hydration, ahead of the existing node-lock boundary. Discovery can advertise a locally covered frontier without reading payloads. Key-aware ancestry serving starts with resident vertices and consults the package on its first missing boundary. |
| Application reads         | Subscription bootstrap and historical read preparation can hydrate cold keys before reconstruction. Connected lookups allow local I/O a 20 ms head start and can then use the existing peer recovery path. At most 16 outstanding transitions can admit background peer-assisted reads. Standalone reads can wait for the local package.                                                                          |
| Flush and close           | An explicit local flush reports physical reset failures. A received distributed flush applies the engine-side removal and offers the deleted keys for storage. Close stops the engine workers, checkpoints resident frontiers, drains admitted storage work, closes the physical containers and releases the directory lock. Writes after engine shutdown report closure.                                         |

There are 256 short-lived-work admission lanes. Each admits up to 64 engine requests with at most 512 KiB of request
charges. The queue holds a key and a builder reference. The lane coalesces a queued key with later offers and preserves
a full-replacement request. Up to 16 workers execute physical mutations concurrently. Serialization buffers and the
effects traversed by an active builder are additional transient memory. A lane mutex protects bookkeeping only. Engine
admission can decline a lifecycle fence or a full lane immediately. It never waits for the worker semaphore, commit
group, file synchronization or storage capacity.

The default build dispatches immediately. Set `BoundedBatchingEnabled = true` in `internal/graphstore/dispatch.go` and rebuild to enable bounded gathering. In that mode, an idle physical container dispatches its first batch immediately. Overlapping work can gather across keys mapped to
that container. The first waiting offer sets a 2 ms deadline. Either 32 offers (including coalesced updates) or 64 KiB
of offered request charges releases the group early. A single request already meeting the byte target can proceed
immediately. Engine projection offers charge the key and builder metadata, so their byte charge excludes the eventual
encoded value. Waiting workers hold neither a lane lock nor a physical execution slot. Per-key ordering and SQLite
commit grouping still apply. Scheduling, earlier work on the same key, and device I/O can extend completion beyond the
gathering deadline.

## Hydration and memory

Startup reads key names and frontier identities. It creates the existing trie/filter inventory and a cold leaf for each
durable key. It reads no historical envelopes during ordinary startup.

A cold load reads one manifest, obtains that key's ordered extent descriptors and inline data, releases the SQLite row
iterator, then reads and verifies its blocks. The store returns decoded records. The engine makes one temporary set of
package identities, unmarshals each envelope once, and installs it with creation ownership scoped to the requested key.
During installation it checks key-specific dependencies against the identity set to infer the retained bottom, including
shared dependencies still resident elsewhere. There is no reachability search from the tips, temporary second effect
map, history cleanup, command replay or new identity generation during hydration. Subsequent snapshot reads use the
existing reconstruction machinery.

Linux/amd64 with Go 1.27.2 produced these layouts. Raw sizes come from compiled types. Classes use the engine's
allocation-class table. The leaf class was also measured directly through Go runtime allocation counters.

| Object                       | Baseline bytes | Implementation bytes | Allocation detail                                                                   |
|------------------------------|---------------:|---------------------:|-------------------------------------------------------------------------------------|
| Trie leaf payload            |             64 |                   64 | 8,192 live leaf allocations produced 8,192 allocations in the 64-byte runtime class |
| Vertex                       |            104 |                  104 | 112-byte class                                                                      |
| Engine                       |         33,976 |               33,984 | Both round to five 8 KiB Go heap pages                                              |
| Vertex pool                  |          4,680 |                4,688 | Both fit the 4,864-byte class                                                       |
| Disk-tier engine state       |                |                  152 | 160-byte class. Includes adaptive policy state, allocated only with a disk tier     |
| Physical store               |                |               10,368 | 10,880-byte class, including its 256 inline 40-byte lanes                           |
| Physical shard               |                |                  128 | Four elements in one backing array                                                  |
| Active key work / completion |                |              96 / 24 | 96-byte and 24-byte classes, plus an active completion channel                      |
| Active transition            |                |                   32 | Plus its completion channel, removed on completion                                  |
| Record / physical request    |                |             40 / 112 | Slice elements use their raw stride                                                 |

The leaf derives subscriber charges from slice capacity. A cold flag fits existing alignment space. A pointer to an
already-owned immutable frontier identifies completed coverage for eviction. The leaf holds no completion channel or
effect list. Idle lanes retain bounded map capacity. The engine maintains no resident directory of disk effect
locations. The memory governor measures engine-owned capacity, which excludes some process heap, SQLite caches, codecs,
and in-flight storage work.

With a 2 MiB target, the small-history test settled at 2,062,960 engine-owned bytes and 11,191,848 Go heap bytes in one
run. The 1 MiB value case settled at 1,577,600 engine-owned bytes and 63,476,096 Go heap bytes. A separate test reopened
15,164,584 bytes of extent files under a 3 MiB target, started with zero resident effects and zero package reads, then
verified all 32 incompressible 400 KiB values. The tested unit of cold reconstruction is one key package. Its decoded
records, identity set and resident effects must fit the operation's working memory. These results establish aggregate
capacity beyond the resident budget.

## Failure and recovery contract

`SyncStorage` fences previous admissions and then visits the trie inventory, checkpointing each frontier that has no
matching completed package. Unchanged covered cold keys require no package read. An explicit checkpoint can take time
proportional to the resident working set. Concurrent publication can advance a key after its individual checkpoint.
`StorageStats` reports the protected-key count, outstanding request count and admission bytes, skipped opportunities,
failed worker batches, failed local reads and the sticky writer error. The application error separately reports failure
to confirm an already published write. A physical worker error disables further writes to this store instance. The first
publication failure is logged from the worker. Explicit fences and close report the error. Existing readable packages
and resident execution remain available, and a process reopening the configured directory runs physical recovery. Live
device reattachment was outside the tested implementation.

A clean drain establishes completion of admitted work. An opportunity that was rejected, became incomplete, or was
superseded need not be retried. Surviving packages preserve original identities, causal dependencies and embedded
evidence. Different keys can retain different generations across restart. A single atomic restart image of all keys in a
distributed transaction is outside this durability contract. A failed local read can still be satisfied by a peer. A
snapshot read that spans a capacity eviction retries reconstruction once when the leaf has become cold, after releasing
reconstruction locks. An offset-only lookup has no global disk index and relies on resident or remote evidence. The
key-aware ancestry path can serve a cold history directly.

First open of a released data directory uses the original recovery reader, including its per-key construction of
frontier candidates. Migration retains the released snapshot boundary when its predecessor was already physically
removed. It writes the recovered projections into a staging directory, closes the new store, renames it into place and
synchronizes the parent on Unix. The exclusive directory lock is shared with the released writer. An interrupted staging
directory is discarded on retry. Old files are retained. Migration can require memory for the released materialization
and can report insufficient memory. Subsequent opens use the lazy inventory. The two historical experimental layouts
have no migration adapter.


### Durable membership

A data directory represents a single participant. A successful `Runtime.Stop` leaves that member offline.
The membership entry, local subscriptions and peer obligations survive shutdown. An ephemeral runtime leaves
on stop. Use `Runtime.Leave` before shutting down to relinquish membership permanently. This retires the
local directory. An incoming membership removal drops that peer's subscriptions through the ordinary topology
update. A returning member checks the exchanged roster before updating its address.

At shutdown, quiesce application traffic and check the returned error. After graph synchronization succeeds,
the engine atomically replaces `graphs/participant` with the subscription inventory. On open it restores that
inventory before starting peer traffic. Graphs remain cold. The directory lock protects allocation of a
fresh range of 2^46 offsets per open, giving each elapsed clock a distinct epoch under the same node ID.
Treat the directory as one unit. Never start multiple copies or roll back its identity and offset reservation
while the cluster still knows that identity.

A legacy directory without a participant record starts with a new identity. Its graph inventory alone cannot
identify the old process's active subscriptions. A failed shutdown or crash can leave subscription changes
since the last successful shutdown uncheckpointed. Offset reservation survives such interruptions but
does not make the graph checkpoint transactional across keys.

## Origin and validation

The implementation reuses the experimental block codec, inline SQLite records, extent allocator, grouped commits, crash
intents, and parts of its CLOCK sampling and tests. Large incompressible records gained a raw encoding. Physical work
follows capacity and replication policy. Trie publication itself offers work for protected keys and deletions.
Experimental synchronous pool persistence, separate frontier submission, pool-deletion disk cleanup, per-leaf disk
mutex, and restart-style hydration were discarded. Trie pin acquisition, transaction arbitration, savepoint semantics,
and causal ordering retain their baseline roles.

The local suite exercises memory-only and disk execution, historical snapshots, aborts, savepoints, shared binds,
independent per-key compaction, concurrent eviction, peer ingestion, B+ tree transactions, clean restart, and
interrupted physical publication. Crash tests stop a subprocess at allocation, payload, publication, and reclamation
boundaries. Hardware power-loss behavior is inferred from ordered synchronization and SQLite's guarantees. The tests did
not cut power to a device.

The receiver isolation tests compare ACKs and complete divergent NACK messages against the memory-only engine using
identical causal inputs. The saturated-lane test leaves the writer stopped until the bind returns. The two-node QUIC
test holds actual SQLite write transactions on all four receiver containers, commits a distributed transaction, and
reads its value while writes are still stalled. It then makes the local package unreadable and exercises peer recovery.
A later SQLite trigger fails manifest publication. The receiver processes another distributed transaction after its
explicit fence reports the failure.

Three released-format test fixtures still exercise the released writer or reader directly. Their behavioral assertions
remain in place. New tests separately check that an unpublished context stays out of the new store and that an
incomplete candidate leaves the old package intact. The migration regression uses actual released writes, state
snapshots, compaction, clean close and successful released replay before checking migration.

The adaptive tests inject membership-scoped progress samples to isolate loss, exact-witness recovery, and an unrelated
higher counter. They verify the durable contents of a mixed-policy transaction, a proactive write for an idle key,
successful unrelated writes during a physical stall, bounded application cancellation, and committed state after a
durability error. The two-node QUIC benchmark independently verifies that the receiving engine observes the final write.
A separate two-peer QUIC test suppresses one node’s outgoing heartbeat packets, preserves both memberships and the data
transport, waits for the survivor to enter protection, and writes a new value. After heartbeat traffic and normal
reconvergence resume, it verifies the peer’s value and the end of protection. Three consecutive race-detector runs
passed. The latency measurements for loss and restoration use controlled policy samples and exclude heartbeat detection
time.

During implementation an ingestion test reproduced the vertex tombstone race, released replay exposed a
missing-predecessor migration boundary, and repeated capacity pressure exposed a read spanning eviction. The pressure
test passed fifteen consecutive times after the read retry. A failed-disk test caught a nontransactional flush examining
its key set after publication had cleared the set. The writer now records affected keys as it finishes each publication.
The heartbeat test also reproduced the difference between restoring connectivity and recovering a write missed during a
partition. Re-enabling the existing reconvergence path allowed the replica to regain the value and provide evidence.
Solicited asynchronous NACKs carry the transport sender through the optional engine handler so their key-specific
frontier can be used alongside heartbeat evidence.

A failed-writer regression also reproduced a discovery reply omitting its known cold frontier. The fix allows the
existing covered frontier to remain discoverable after a writer error. Direct tests verify that previously readable
packages and ordinary healthy-key writes remain available. A cold disk read can still fail independently.

The final full normal suite, full race suite, and `go vet ./...` passed. Repository-wide lint reports four findings in
unchanged files, covering embedded-field spacing and an unused field in `graph/bwtree/tree.go`, a preallocation
suggestion in `graph/critbit/tree_test.go`, and formatting in `effects/bootstrap_bind_test.go`. No suppressions were
added.
