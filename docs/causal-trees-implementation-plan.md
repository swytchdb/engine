# Causal trees: implementation plan

Status: proposed. This document records the design and the work needed to prove
it. It does not authorize or describe a completed implementation.

## What we are adding

Add a causal datatype for nodes with values and ordered connections. The name is
"trees", but the engine does not enforce a tree topology. Cycles, multiple
parents, disconnected nodes, and one-sided connections are valid. An algorithm
can use just one connection collection, including for a graph such as HNSW.

There is no separately assembled, in-memory tree projection. Algorithms read
node partitions and follow references directly. Temporary node views, traversal
stacks, and algorithm working state are expected; reconstructing the entire
structure before a lookup is not the intended access model.

Extend the existing mixed-effect reduction pipeline. This is a modification to
the current reducer and reduced state, not a rewrite, a separate tree reducer,
or a parallel reduction path. Node-local reads and sparse fetching must reuse
that same reduction logic.

Subscription density is a primary feasibility constraint. Every server may
access the index root without being interested in every leaf. A leaf mutation
must not acquire cluster-wide recipients merely because those servers subscribe
to the same logical index. Sparse local state is insufficient if every write
still creates cluster-wide notification or transaction traffic.

The algorithm owns atomicity. It decides which inserts, updates, splits, or
other operations belong in a transaction and uses the engine's existing
transaction facility. The engine does not recognize a B-tree split, enforce
balance, repair graph connectivity, or introduce an algorithm-specific commit
protocol.

## Agreed semantics

A node has stable identity and contains independently reducible components:

```text
node partition
  value: an ordinary supported value, such as a scalar or list
  TREE_PARENT: ordered references to node partitions
  TREE_CHILD: ordered references to node partitions
  TREE_SIBLING: ordered references to node partitions, if included
```

`TREE_PARENT` and `TREE_CHILD` are separate collections. `TREE_SIBLING` is an
optional third collection with the same list-like semantics. It makes lateral
connections explicit but is not necessary to represent them.

An effect selects the component it changes. A `TREE_PARENT` effect and a
`SCALAR` effect on the same node reduce into both parent connections and a value.
A list value is also independent of the adjacency lists. Here, an ordinary list
uses the existing `ORDERED` collection kind.

The initially requested operations are:

| Collection | Placement | Operation |
| --- | --- | --- |
| `TREE_CHILD` | `PLACE_HEAD` | Prepend an entry to the node's child list |
| `TREE_PARENT` | `PLACE_TAIL` | Append an entry to the node's parent list |
| `TREE_PARENT` | `PLACE_SELF` | Replace/update the addressed parent-list entry in place |

The collection selects the list; placement selects the operation within it.
These combinations do not imply relationships between the lists.

The entry's child value references a partition, as it does for JSON. Entry
identity follows list-like semantics. Updating the value preserves connections;
updating a connection preserves the value and other connection collections.
Writing a parent connection does not automatically write a reciprocal child
connection.

Graph topology does not define node lifetime. Removing a relationship never
deletes its target, including when it removes the last incoming reference.
Algorithms **MUST explicitly delete a node** to authorize its reclamation.
Unreachability, absence of incoming connections, and time spent disconnected
are not deletion authorization. A disconnected node may be an intermediate
state during a non-atomic move or intentionally disconnected indefinitely.

An algorithm may use reachability as input to its own lifecycle decisions, but
reachability alone is insufficient: the algorithm must establish that the node
is no longer needed and issue an explicit deletion. The engine then applies its
existing causal-history retention machinery; deletion does not bypass retention
needed by historical readers. Local cache eviction and compaction of superseded
history remain distinct from deleting a live node.

Replicas with the same visible causal state must expose the same order for each
list. Algorithms can rely on that order when walking the structure. The data
graph may be cyclic; the causal dependency graph remains a DAG.

## Decisions to settle before implementation

1. **Identity and addressing.** Distinguish node identity from an entry's identity
   in a particular list. Recommended: scope entry IDs and placement references
   to `(node partition, collection kind)`. This allows independent references to
   the same target. Define the tree namespace and the root or entry-point handle;
   a logical tree need not have exactly one root.
2. **Complete operation matrix.** Recommended: support `HEAD`, `TAIL`, `BEFORE`,
   `AFTER`, `SELF`, and removal consistently across the connection collections.
   B-tree child insertion needs positions between existing entries. Define
   duplicate-ID behavior, concurrent placements, update-versus-remove behavior,
   and genuinely missing placement references. An unfetched reference is not a
   missing reference.
3. **Value updates versus connection updates.** `PLACE_SELF` addresses the entry
   in the selected connection collection. Mutating the referenced node requires
   an effect addressed to that node. Decide whether multiple ordinary value
   types can coexist too; the initial requirement only needs one ordinary value
   component alongside the connection collections.
4. **Deletion operations.** Distinguish clearing a value, removing an entry,
   explicitly deleting a node, and deleting the logical tree. Define references
   to explicitly deleted nodes and identity reuse consistently with existing
   lifecycle semantics. Reuse existing causal-history retention for historical
   readers. Empty nodes and empty lists are valid state. Do not inherit Redis
   empty-list auto-deletion accidentally.
5. **Sibling collection.** Decide whether to include it in the first wire format.
   Recommendation: include it if it is only another independently reduced
   ordered collection; do not attach extra topology semantics.
6. **Replication granularity.** Decide whether the first independently fetched
   unit is an entire node partition or an individual component. Recommendation:
   start with node partitions and measure before splitting values from lists.

## Current engine constraints

These are implementation touchpoints, not guarantees that the new behavior
already exists:

| Area | Current behavior | Required work |
| --- | --- | --- |
| [Wire format](../cluster/proto/replication.proto) | `ReducedEffect` already has separate scalar, keyed, and ordered fields; element IDs, placement references, child references, and virtual partitions already exist | Extend the existing message with independent adjacency fields and add collection kinds |
| [Reduction](../effects/reduce.go) | One loop processes mixed effects; `reduceFirst` and `reduceAccumulate` dispatch by collection kind; partitioned reduction reuses flat reduction | Extend those dispatches and ordered-list helpers; preserve independent adjacency state in the same accumulator |
| [Snapshot reads](../effects/snapshot.go) | Reconstruction and subscription are addressed by key; empty ordinary collections can disappear | Add node-aware access and explicit empty/deleted/unavailable states |
| [Transaction reads](../effects/transaction_snapshot.go) | A lazy causal read view captures accessed key closures | Preserve the same read view as traversal discovers more nodes |
| [Conflict handling](../effects/txn.go) | Collection kinds participate in conflict detection; ordinary ordered writes are treated conservatively | Account for new kinds and composite transactions without dropping read or write conflicts |
| [Replication routing](../cluster/replication.go) | Ordinary replication selects peers by membership/region/health rather than per-node interest; uninterested receivers reject after delivery | Select interested recipients before sending; measure notifications, responses, and retries as well as payloads |
| [Transaction recipients](../effects/subscribers.go) | `collectSubscribers` unions subscribers of every context key, including read-only keys | Establish how transactions can validate shared ancestors without automatically involving every ancestor subscriber |
| [Serialization and memory](../effects/proto_memory.go) | Existing reduced fields are encoded, cloned, retained, and accounted for | Cover all new components in persistence, snapshots, cloning, and owned-memory accounting |

The existing reducer already handles mixed effects; the new collections extend
that support. Its `Collection` field currently follows the latest data effect,
and switching to `SCALAR` clears ordinary keyed/ordered overlay state. Adjust
those metadata and reset rules where necessary for coexisting value and
adjacency state. A value update must preserve connections, and one adjacency
update must preserve the others. Keep ordinary value-replacement semantics and
existing non-tree behavior intact.

## Implementation sequence

### 1. Specify the composite node contract

- Resolve the decisions above and record examples of each operation.
- Specify how the existing collection metadata describes coexisting value and
  adjacency components. Extend effect dispatch without introducing a separate
  tree-reduction mode or depending on incidental effect arrival order.
- Extend `ReducedEffect` with parent, child, and sibling state, including their
  own removal/order metadata, alongside its existing value fields.
- Define stable ordering under concurrent effects using the engine's causal
  ordering and fork-choice rules. Include a complete tie-break where needed;
  do not use map iteration or arrival order.
- Specify compatibility for ordinary keys and mixed-version peers. Unsupported
  readers must not silently ignore connections and serve an incomplete node.

Exit condition: the operation table and wire examples cover mixed components,
identity, deletion, conflicts, and empty nodes without relying on algorithm
topology.

### 2. Extend existing reduction and persistence

- Add protobuf definitions and regenerate bindings using the repository's
  existing workflow.
- Add the new collection cases to `reduceFirst` and `reduceAccumulate` within
  the existing `reduceFlatOwned` loop. Reuse or parameterize `reduceOrdered` for
  the selected adjacency list where its semantics match the node contract.
- Adjust collection metadata and reset behavior so ordinary value updates and
  adjacency updates coexist. Preserve the current `ReduceChain`, partition
  routing, and owned-state accumulation paths; do not build a second reducer.
- Update clone/ownership paths, snapshot encoding, compaction, durability,
  recovery, and memory accounting for the composite state.
- Preserve node values and every independent collection through reduction from
  history and reduction from a compacted seed.
- Audit collection switches in emit, notification, transaction metadata, and
  conflict handling. A transaction touching several components must not be
  represented only by the last collection kind it happened to write.

Tests: mixed scalar/list and adjacency effects; independent entry-ID scopes;
all supported placements; empty nodes; explicit deletion; survival after removal
of the last incoming relationship; duplicate delivery; concurrent update/remove;
reordered delivery respecting causality; snapshot round trips; restart and
compaction equivalence. Include existing datatype regressions.

Required lifecycle regression: create `A -> B`, remove that connection, run
normal maintenance while B is disconnected, and then attach the same B beneath
C in a separate operation. B must retain its identity, value, and connections
throughout; the move must not require a transaction to protect B's lifetime.
Also cover an intentionally disconnected node with no planned reattachment.
Only an explicit node deletion authorizes reclamation, subject to the existing
causal-history retention rules.

Exit condition: composite state converges and survives persistence without
changing ordinary key semantics. This milestone alone does not prove sparse
access or algorithm feasibility.

### 3. Expose node-local traversal

- Provide a read handle bound to a consistent causal view, with operations to
  read a node's value and enumerate a selected adjacency list in order.
- Follow references through that same view. Distinguish an existing empty node,
  a deleted/absent node, and state that is unavailable or not yet fetched.
- Expose ordinary effect emission and transaction composition to algorithms;
  do not add engine operations named after splits, rotations, or rebalancing.
- Keep reduction and caching bounded to requested nodes where possible. If a
  temporary implementation reconstructs a whole key, label that limitation and
  instrument it rather than treating it as node-local access. Change the scope
  of state/history fetched and supplied to the existing reducer, not its
  semantics or the number of reduction implementations.
- Let algorithms own cycle detection and their working sets. HNSW requires a
  visited set and candidate queues even without a resident graph projection.

Exit condition: reads operate through node identities without assembling a
whole algorithm object, and their reconstruction scope is measurable.

### 4. Prove real algorithms

Use existing open-source implementations where practical. Adapt their node
access while retaining the algorithm. Do not write substitute algorithms just
to obtain a benchmark or a passing representation test.

| Algorithm | Representation | Required work and checks |
| --- | --- | --- |
| Crit-bit trie | Internal node value contains critical-bit metadata; two ordered child references; leaves contain keys and values | Insert, replace, delete, exact lookup, prefix enumeration; verify branching and critical-bit order |
| B-tree | Node value contains sorted separators/items; child list contains corresponding references | Insert, split, borrow, merge, replace root, delete, lookup, range scan; verify occupancy, key bounds, child counts, and equal leaf depth |
| HNSW ANN | Vector node with entry-point/level metadata and independently addressed per-level neighbor lists | Build and query, supported updates/deletes, degree limits, recall against exact neighbors, and reproducible traversal |

For example, an HNSW vector node can reference layer partitions. Each layer
partition can combine a scalar level number with a `TREE_SIBLING` neighbor list.
This is an algorithm representation choice, not an engine-defined HNSW schema.

The algorithms wrap structural changes in transactions. Test concurrent
operations such as two splits against the same B-tree page, and verify the
algorithm handles commit failure and retries. Successful reduction alone is not
proof that both operations can validly commit.

Use native implementations as correctness references. For ANN, also use exact
nearest-neighbor results as the recall reference. Fix insertion order, random
choices, and tie-breaking for reproducibility. Record chosen levels/connections
as data; replicas need not independently repeat randomized construction. Specify
distance arithmetic and tie rules before promising identical ANN walks across
platforms. Audit upstream map iteration and equal-distance decisions as well.

Run the adapted algorithms through causal node reads and writes, including
after eviction, restart, compaction, and replication. Loading the entire
structure into an upstream in-memory graph and querying that graph proves
serialization, not this access model.

Exit condition: each algorithm performs real operations through the new
representation, with invariants and query results checked. If a suitable
implementation cannot be adapted reasonably, record the gap; do not mark the
algorithm proven on the basis of hand-built example nodes.

### 5. Prove sparse replication

Resolve subscription fanout and transaction participation early, before
investing in full algorithm adapters. They are feasibility gates even though
the complete replication validation depends on the preceding milestones.

Whole-tree replication is not inherently required. The minimum useful unit is
the nodes visited by a walk plus the causal information needed to establish
their visible state. That can exceed the returned path: B-tree deletion reads
siblings, and HNSW evaluates neighbors it does not return.

Choose and document a physical addressing strategy:

| Strategy | Benefit | Cost or limitation |
| --- | --- | --- |
| One existing key with virtual partitions | Reuses current nested-value representation | Current reads and subscriptions still operate on the whole key |
| Internal key per node | Reuses key-level fetch and subscription machinery | Per-node overhead; transaction dependency closure can expand reads |
| Independently addressable virtual partitions | Keeps one logical tree key with partition-level access | Requires changes to frontier indexing, subscriptions, fetch, snapshots, and recovery |

#### Subscription scope and write fanout

Subscribing to a root or entry-point partition subscribes to that partition's
state, not recursively to its descendants. Holding an ID or connection to a node
does not itself subscribe the holder to the target. Following the reference can
establish interest in the target under the normal read/subscription protocol.

For a mutation confined to leaf L, steady-state data delivery should scale with
the subscribers of L, rather than the subscribers of its root or logical index.
If only the writer is interested, there are no other subscriber destinations
for that leaf update. Existing durability obligations still apply and must be
reported separately; broad index readership is not a durability requirement.

This requires sender-side selection, not broadcasting to everyone and dropping
the notification at uninterested receivers. Avoid substituting cluster-wide
invalidation or tip notifications for cluster-wide payload delivery: those still
charge every server for every leaf write. A recipient must not start another
cluster-wide broadcast of the same update. Count total transmissions end to end,
including acknowledgements, NACKs, retransmits, and repair.

The current `PeerManager.BroadcastWithData` calls `Replicator.Replicate`, which
selects same-region recipients by peer health and also sends across regions.
The receiver's authority gate can return `NotSubscribed`, but the delivery cost
has already occurred. This establishes broad origin fanout; it is not evidence
that every receiver currently rebroadcasts each update to every other peer.
Internal keys per node alone do not fix this routing behavior.

Partition identity must therefore participate in recipient selection and
subscription tracking, whether represented by internal keys or independently
addressable virtual partitions. A leaf update must not rewrite a shared root
version, counter, or ancestor frontier solely to announce that the leaf changed.
Actual changes to a parent, such as a split publishing new child references,
legitimately notify that parent's subscribers. Algorithm-maintained global
metadata can also create real shared writes; report that cost explicitly.

#### Transaction participation and read dependencies

The current `collectSubscribers` walks all keys in the transaction context, not
only written keys. Transactional snapshot reads emit NOOP effects, so reading a
widely subscribed root before writing a leaf can bring the root's subscribers
into bind replication even when the root's value does not change. Targeting the
leaf's data effects alone would leave this amplification in place.

Prove the common case of reading shared ancestors and writing one leaf. Identify
which participants and evidence are required to validate those reads under the
existing transaction guarantees, and whether that validation can avoid contacting
every ancestor subscriber. Do not simply remove read-only keys from the
recipient set: that could lose conflict detection and permit an invalid split
or update. If the existing protocol requires those subscribers, record it as an
unresolved feasibility limitation and scope any proposed protocol change
separately from the reducer extension. Algorithms still choose their transaction
boundaries; the datatype does not take ownership of algorithm atomicity.

#### Subscription discovery and turnover

First access currently discovers state through a cluster-wide subscription
exchange. Even with targeted steady-state writes, doing that on every newly
visited leaf could dominate a sparse walk. Measure discovery separately and
evaluate reuse of existing routing information before adding a new directory
or ownership scheme. Stale routing must trigger recovery, not a false absence.

Define when node interest ends and how a later read catches up. Repeated scans
must not silently make every server a permanent subscriber to every leaf.
Unsubscription must respect in-flight transactions and existing safety rules;
receiving causal evidence must not accidentally create recursive subscriptions.

Subscription installation must close the race between fetching current state
and receiving subsequent updates. Test writes during bootstrap, unsubscribe,
and reconnect so reduced fanout cannot omit a required recipient. Preserve
existing safety and durability guarantees rather than treating a stale empty
subscriber set as proof that no peer needs an update.

Separate payload sparsity from history sparsity. The current
`bindKeyClosureFrom` traversal can expand transitively across keys to resolve
transaction outcomes. Putting each node under a different key does not by
itself bound that traversal. Determine whether retained verdicts/checkpoints
can answer the required visibility questions without fetching unrelated node
payloads or traversing unbounded history. Do not assume this is already solved.

Define bootstrap, ongoing subscriptions, invalidation, eviction, and recovery
at the chosen granularity using the existing durability and causal-history
retention machinery. Local eviction must preserve the ability to fetch node
state that remains available under those semantics. Sparse replication does
not introduce topology-aware reclamation or change when nodes are deleted.

Tests must compare a sparse reader with a full reader at the same visible state:

- Start with only the root or entry-point handle and fetch on demand.
- Keep an unrelated subtree unavailable; a walk that needs no data or causal
  evidence from it should still complete.
- Make required state unavailable; surface that condition rather than fabricate
  absence, skip a neighbor, or change placement behavior.
- Discover nodes while concurrent splits/updates occur; preserve a consistent
  view and never mix incompatible versions.
- Repeat after compaction, deletion, eviction, restart, and peer reconnection.
- Measure both payload fetches and causal metadata/history expansion as the
  overall structure and write history grow.

Required density experiments:

- Let N servers subscribe to the root, with only a fixed small set subscribed
  to leaf L. Grow N while updating L and count every message and byte attributable
  to the operation. Unrelated root subscribers must not become data recipients.
- Repeat with no remote leaf subscribers and with multiple disjoint leaf writers;
  distinguish broad origin fanout from any rebroadcast amplification.
- Repeat using a transaction that reads the shared root/path and updates L.
  Report validation/bind recipients separately. Cluster-wide participation in
  this case remains a feasibility gap even if leaf payload delivery is sparse.
- Split a leaf and change its parent; verify the actual parent's subscribers
  receive the structural update without recursively subscribing to descendants.
- Repeatedly scan disjoint regions, release interest, and revisit them. Measure
  subscriber counts, metadata memory, discovery traffic, and catch-up correctness.
- Exercise subscription changes concurrently with writes, including reconnects
  and unavailable required participants.

Exit condition: demonstrate bounded fetching on workloads with a small accessed
region and targeted delivery for leaf-local changes. State where causal closure
or transaction participation expands the work. Do not claim subscription density
is solved while shared-root reads still require cluster-wide bind traffic, or
claim that every possible tree or graph operation has a small working set.

### 6. Run an isolated benchmark study

Proposed location: `/home/withinboredom/code/tree-feasibility`, a sibling of this
repository under the requested `../../code` directory. Creating that study and
running benchmarks is future work, separate from this documentation change.

Existing candidates inspected during exploration:

| Candidate | Use | Integration limitation |
| --- | --- | --- |
| [k-sone/critbitgo](https://github.com/k-sone/critbitgo) | Trie reference and existing build/get/delete benchmarks | Internal pointer-based nodes need storage-access adaptation |
| [google/btree](https://github.com/google/btree) | B-tree reference and native baseline | Internal nodes and child slices do not expose a causal-storage backend |
| [coder/hnsw](https://github.com/coder/hnsw) | ANN reference, persistence, and existing benchmarks | Maps/pointers own graph state; whole-graph import/export is not a lazy backend |

Pin upstream revisions, inspect licenses and adapter feasibility, and retain
upstream tests. If integration requires a substantial algorithm rewrite,
evaluate another existing package or report the benchmark as unavailable.

Compare the same algorithm and workload in three configurations:

1. Native upstream storage.
2. Causal node storage with the working set locally available.
3. Causal node storage with cold or partially replicated state.

Keep datasets, insertion order, parameters, seeds, and query sets identical.
Keep local bookkeeping cost separate from replication latency. Compare ANN at
matched recall and report construction/search settings. Capture:

- Operation throughput and latency distributions.
- Allocations, resident memory, and retained history/checkpoint bytes.
- Effects and encoded bytes per logical mutation, including transaction cost.
- Visited nodes, fetched nodes, bytes transferred, and network round trips.
- Root versus leaf subscriber counts, recipient sets, total notification/ACK/NACK
  traffic, discovery traffic, and subscription turnover as cluster size grows.
- Causal metadata traversed versus node payloads actually needed.
- Commit conflicts, retries, compaction cost, and recovery cost.

Include increasing structure size, growing history, locality, and concurrent
writers. A warm lookup must not quietly perform work proportional to the whole
structure. Record unavoidable page/list scans separately from whole-tree work.

Exit condition: publish reproducible commands and results that distinguish
representation overhead, history overhead, and network cost. There is no
performance claim until this study has run.

## Completion criteria

- [ ] Composite reductions preserve the value and each independent connection list.
- [ ] New collection kinds use the existing reduction pipeline and ordered-list logic.
- [ ] Placement, identity, deletion, and ordering contracts are explicit and tested.
- [ ] Disconnected nodes survive maintenance and non-atomic moves; reclamation requires explicit deletion.
- [ ] Existing datatype behavior and supported peer compatibility are preserved.
- [ ] Algorithms use ordinary transactions for their own atomic operations.
- [ ] Real trie, B-tree, and ANN operations run through causal node access.
- [ ] Convergence and algorithm invariants hold across replication and recovery.
- [ ] Sparse reads distinguish missing data from unavailable data and use a consistent view.
- [ ] Payload and causal-history fetch scope are measured independently.
- [ ] Root subscriptions do not imply descendant subscriptions or broad leaf-update delivery.
- [ ] Shared-ancestor read transactions have measured and justified participation scope.
- [ ] Subscription turnover and bootstrap races preserve correctness without accumulating permanent interest.
- [ ] Benchmarks reuse existing algorithms and report their integration limits.

Implementation should proceed through these milestones without treating a
successful composite reducer, an upstream native benchmark, or a serialized
graph round trip as proof of the later requirements.
