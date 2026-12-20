# SwytchDB transaction mathematics

Research against the Engine working tree, 23 November 2026. No production code or B+ tree code was changed for this investigation.

## Scope, provenance, and reading conventions

Base revision: `449fa9ba639c1dd21d8e79b7ed0139cd5951e17d`. **The subject is the working tree, not that commit alone.** It already contained edits to transaction, graph, ancestry, wire, memory, and cluster code, plus untracked graph code and benchmark artifacts. [source-state.json](source-state.json) records the initial full porcelain status and SHA-256 hashes of 728 files; [working-tree.patch](working-tree.patch) records the tracked difference from HEAD. Untracked source is identified by hash, not contained in that patch. Preserve those files with this report to reproduce the tree. All `path:Lx-Ly` references below are repository-relative, inclusive, and refer to those current files. The report's accompanying verification record checks that pre-existing files remained unchanged.

This is an executable-source-derived specification, not an assertion that every intended guarantee has been proved. Terms are marked as follows:

- **Fact:** a branch, data structure, or operation in the cited implementation.
- **Definition:** notation introduced here to describe that implementation or a property being evaluated.
- **Lemma:** a mathematical result proved under stated hypotheses.
- **Obligation:** a condition needed to lift a local result to a database guarantee, not established by the local result.
- **Experiment:** observed execution of tests or existing measurements, with its scope stated.

The central result is conditional but useful: for a fixed, complete, consistently interpreted set of candidate binds, the engine's cross-key arbitration is a priority-directed recurrence. Its decision computation can be separated mathematically from discovering candidates, establishing causal ordering, reconstructing values, and certifying that the evidence is sufficient. The implementation often recomputes several of those inputs. A constant-size outcome label is sufficient to remember an answer to an immutable question; it is insufficient to answer every future question involving that transaction.

There is no unconditional proof here of global serializability or strict serializability for every configuration and membership schedule. The report identifies the mechanisms and the exact missing steps. The existing TLA+ modules do not close that gap: `ExactlyOnce` models a single destructive read with HLC priority and all nodes initially subscribed; the current code uses hash priority, multi-key binds, temporal views, and certificates (`effects/ExactlyOnce.tla:L3-L19`, `effects/ExactlyOnce.tla:L32-L35`, `effects/ExactlyOnce.tla:L60-L72`, `effects/ExactlyOnce.tla:L202-L207`; `effects/fork_choice.go:L35-L50`). `CausalEffectLog` explicitly excludes multi-key transactions (`effects/CausalEffectLog.tla:L9-L19`). No model checker was run in this investigation.

## A. Implementation map

### A1. Objects and entry points

| Concern | Current representation and entry point | Source |
|---|---|---|
| Effect identity and dependencies | `Tip = EffectRef`; effect carries address, node, timestamp, dependency refs, transaction ID, hash, and one payload | `effects/effect.go:L788-L820`; `cluster/proto/replication.proto:L345-L375` |
| Command-local transaction | `Context` holds pending keys, snapshot, history pin, watches, and sticky read error; `BeginTx` starts the transaction | `effects/context.go:L60-L101`, `effects/context.go:L641-L659` |
| Read observation | Successful first transactional read emits a NOOP, including an absent-key read | `effects/context.go:L506-L544` |
| Write set / participation | Per-key pending chain and flags; bind lists **all context keys**, including read-only keys | `effects/context.go:L78-L101`, `effects/context.go:L884-L903`, `effects/context.go:L1383-L1413` |
| Bind | Per-key consumed frontier and new tip, transaction clock and origin; own dependencies contain all new tips | `cluster/proto/replication.proto:L116-L128`; `effects/context.go:L1376-L1473` |
| Predicate evidence | `ObservationEffect` and `RowWriteEffect`, distinct from value-changing `DataEffect` | `cluster/proto/replication.proto:L276-L309`; `effects/predicate.go:L57-L110` |
| Snapshot | Optional materialized state, verdict labels, previous-snapshot shortcut, and owned `BindEvidence` | `cluster/proto/replication.proto:L188-L216` |
| Local outcome | `pendingTxn`: pending/committed/aborted/ambiguous, response evidence, completion channels | `effects/txn.go:L67-L96`, `effects/txn.go:L695-L705` |
| Read-time outcome | `verdictMap`, candidate competition, cross-key loser set, reconstruction filtering | `effects/snapshot.go:L425-L482`, `effects/snapshot.go:L1826-L1886`, `effects/snapshot.go:L1435-L1464` |
| Replication participants | Union of subscribers for participating keys, filtered by configured membership; graph routes add filtered descriptor subscribers | `effects/subscribers.go:L189-L229`; `effects/graph.go:L374-L403` |
| Retention | Active-history overlays, peer progress, snapshot cut, explicit proof ownership | `effects/history_watermark.go:L26-L101`, `effects/history_watermark.go:L152-L213`; `effects/dag.go:L435-L504`; `effects/evidence.go:L332-L342` |

There is no single stored mathematical read set `R(T)` or write set `W(T)`. They must be derived from pending keys and effects. `readOnly` becomes false for data or row-write evidence; it is not itself a complete semantic dependency analysis. Metadata writes are also recognized by `hasWritesSince` (`effects/context.go:L884-L903`; `effects/txn.go:L140-L155`). `GetSnapshot` with no `BeginTx` does not automatically turn the operation into a certified transaction (`effects/context.go:L291-L302`, `effects/context.go:L1096-L1101`).

Transaction IDs include node ID, timestamp, and a monotonically incremented transaction counter. Arbitration hashes contain **only** node ID and timestamp, not that counter (`effects/effect.go:L486-L489`; `effects/fork_choice.go:L38-L44`). Treat unique transaction identity and distinct arbitration priority as separate assumptions.

### A2. Observation and effect construction

`BeginTx` pins history, sets `inTx`, allocates/reuses an ID, and captures a temporal boundary and clock-evidence pointer. It does not copy the whole key index (`effects/context.go:L641-L659`; `effects/transaction_snapshot.go:L42-L58`). The history pin does sample peer progress, so “O(1) transaction start” is true with respect to indexed keys, not necessarily peer count (`effects/history_watermark.go:L31-L55`; `cluster/peer_manager.go:L532-L546`).

On first access, `transactionSnapshot.prepare` bootstraps/discovers the live closure, checks pending binds, observes temporal evidence, constructs a historical view, and remembers it for the closure keys (`effects/transaction_snapshot.go:L228-L285`, `effects/transaction_snapshot.go:L291-L330`). `getSnapshotFromTx` reconstructs that view, filters expiry at the frozen wall-clock date, then emits the NOOP. Read errors become sticky and prevent `Flush` from publishing queued writes (`effects/context.go:L254-L273`, `effects/context.go:L506-L544`, `effects/context.go:L1076-L1084`).

`Emit` establishes subscription readiness, stamps identity/priority, and chooses the first key dependency frontier from explicit observation tips, the transaction snapshot, or the live index. It adds only current subscription metadata to an observed transactional frontier; subsequent effects on the key depend on the prior local effect. Graph effects may add descriptor dependencies (`effects/context.go:L761-L859`, `effects/context.go:L861-L861`; `effects/graph.go:L167-L170`). Effects are written/cached before index publication; `Abort` drops context state, leaving unindexed records (`effects/context.go:L736-L745`, `effects/context.go:L923-L944`). This is deferred visibility, not rollback of an already published bind.

`resolveTipDeps` replaces tentative value tips with their pre-transaction dependencies. When a tentative first write has no predecessor it retains the tip and relies on reconstruction filtering. NOOP observations are deliberately consumable before their transaction binds (`effects/effect.go:L823-L886`, `effects/effect.go:L1195-L1199`). Observing a transaction's NOOP or new data tip is not equivalent to observing its completed bind.

WATCH is an additional API: it emits a durable observation before the transaction; validation compares frontiers and then actual writes, and emits transactional NOOPs based on the WATCH-time observation. It is not simply an alias for snapshot reads (`effects/context.go:L547-L559`, `effects/context.go:L667-L733`). Savepoints restore pending context state and `readErr`, not committed Engine state (`effects/context.go:L118-L173`).

### A3. Local admission and publication

The following pseudocode follows `flushTx`, omitting logging and callback bookkeeping:

```text
flushTx(ctx):
    leave inTx mode; discard snapshot object
    if no pending keys: return success
    if any SafeMode key and not same-region majority: reset; reject
    ensure blocking subscription for every participating key
    for each key:
        if hasWritesSince(observed frontier, this ID): reset; abort
        collect cached promises for consumed tips
    if not every promised bind is in emitted ancestry: reset; abort
    publish tentative per-key effects and broadcast them
    build sorted bind Keys and its dependency list
    acquire Engine node lock
    recheck hasWritesSince on every key
    if checkCompetingBinds finds a non-exempt prior bind: reset; abort
    emit bind, index it under every key, register pendingTxn
    release node lock
    if standalone or subscriber union empty: mark local committed
    else: execute A4
    remove pending record; clean up; return outcome
```

Sources, in that order: `effects/context.go:L1257-L1344`, `effects/context.go:L1346-L1413`, `effects/context.go:L1415-L1525`, `effects/context.go:L1527-L1557`, `effects/context.go:L1711-L1782`.

`hasWritesSince` walks current history until observed ancestry. It follows observations and snapshots, ignores unbound tentative effects as value writes, recognizes bound Data/Meta/RowWrite effects, and conservatively returns true for a required unreadable branch it cannot place in the observed past (`effects/txn.go:L102-L172`). It applies to every participating key, including write-only keys. Thus application-level blindness does not make preflight oblivious to frontier changes.

`checkCompetingBinds` separately builds the key-projected ancestry of consumed tips and scans current history. An already ingested bind whose envelope is outside that ancestry blocks publication unless predicate evidence exempts it. This includes invisible and previously losing binds; it is a prior-response promise rule, not the later priority election. Missing loads are skipped in this function, which creates a completeness obligation for its caller (`effects/effect.go:L1619-L1736`). `spokenBinds` caches consuming envelopes, but is capacity-bounded at 8192; it cannot alone prove a permanent global invariant (`effects/effect.go:L1573-L1591`, `effects/effect.go:L426-L426`; `effects/context.go:L1314-L1343`).

The Engine-wide `nodeMu` orders this final check/publication against incoming bind handling. It does not enclose the whole interactive transaction or ordinary writes (`effects/node_lock.go:L5-L28`; `effects/context.go:L1415-L1525`; `effects/effect.go:L1161-L1167`). Indexing individual keys is sequential. Atomic database visibility therefore depends on bind reconstruction and evidence closure, not an atomic multi-key trie update.

### A4. Subscriber responses and outcome certification

With subscribers, the origin makes the bind locally invisible, sends the bind concurrently to the captured union, and waits for each request to finish. It ingests all successful responses before evaluating any of them. Every required subscriber must return successfully; a majority alone is insufficient (`effects/context.go:L1549-L1644`).

```text
evaluateNacks(T, replies):
    expand wrapper tips; collect candidate data/binds and snapshot verdicts
    contradictory verdicts across replies -> ambiguous
    ignore candidate effects on keys not participating in T,
      but retain their verdict evidence
    for each higher-priority unordered bind B:
        if predicates overlap/unknown and B has no verdict -> ambiguous
    for each candidate B:
        if B has LOST verdict: retain proof source; skip
        if ordered or predicate-disjoint: skip
        if competing B has smaller hash: abort
        if T has smaller hash: record B as defeated
    return defeated binds
```

Exact conditions: `effects/txn.go:L224-L322`, `effects/txn.go:L329-L409`, `effects/txn.go:L478-L577`. A NACK is a frontier-divergence/evidence response, not automatically an abort. Ordinary unordered writes and unbound transactional data do not defeat a published bind in `classifyNackTip`; the function explicitly excludes mixed transactional/nontransactional isolation (`effects/txn.go:L554-L563`).

Origins of better-priority pending transactions can delay responses until their evidence publication completes, then forward responses and current per-key histories. Waiting follows strictly smaller hashes and has a five-second fallback; an unresolved better-priority competitor yields ambiguity, not a fabricated abort (`effects/txn.go:L416-L471`, `effects/txn.go:L376-L386`; `effects/horizon.go:L85-L91`).

On an otherwise successful evaluation, `bindProof` constructs retained evidence, and verdict-only snapshots are emitted on winner keys and discoverable defeated-bind keys. They record this transaction WON and defeated transactions LOST. A snapshot-emission failure changes the local outcome to ambiguous. Completion follows evidence publication (`effects/context.go:L1623-L1708`). The terminal state is a single CAS from pending; `done` closes once (`effects/txn.go:L695-L705`).

| Path | Local return / transition | Meaning and limits |
|---|---|---|
| Read error, subscription failure, preflight failure | Error / abort before bind publication | No committed bind for queued work through that path; earlier tentative records may already exist (`effects/context.go:L1076-L1084`, `effects/context.go:L1289-L1294`, `effects/context.go:L1421-L1456`) |
| Bind raw-write failure | Raw error | Per-key tentative effects already published; bind was not successfully emitted (`effects/context.go:L1346-L1372`, `effects/context.go:L1479-L1482`) |
| Missing subscriber response | `ErrTxnAmbiguous` | Bind may already exist at peers; cannot assert rollback (`effects/context.go:L1599-L1644`, `effects/context.go:L1721-L1734`) |
| Unresolved better-priority bind, missing required candidate history, conflicting response verdicts | Ambiguous | Evidence does not decide a definite outcome (`effects/txn.go:L279-L285`, `effects/txn.go:L350-L367`, `effects/txn.go:L378-L386`) |
| Established defeating competitor | `ErrTxnAborted` | Read-time filtering must agree with the decision; local cleanup does not retract the bind (`effects/txn.go:L392-L405`; `effects/context.go:L1721-L1750`) |
| Proof/snapshot publication error | Ambiguous | Some evidence may already have escaped (`effects/context.go:L1628-L1640`, `effects/context.go:L1688-L1697`) |
| All replies, admissible evidence, snapshots emitted | Success | Certified local outcome under evidence-completeness assumptions; snapshot broadcast itself is not an all-subscriber acknowledgment barrier (`effects/context.go:L1646-L1708`; `effects/effect.go:L893-L939`, `effects/effect.go:L712-L735`) |
| No broadcaster / empty subscriber union | Success | No `bindProof` or verdict-snapshot phase (`effects/context.go:L1537-L1547`, `effects/context.go:L1711-L1714`) |

### A5. Read-time arbitration and values

`bindKeyClosureFrom` repeatedly walks a key frontier plus bind anchors. Every discovered unproven bind adds its envelope as an anchor on its other keys. Keys may be revisited when anchors change the common-snapshot boundary. An owned-proof-derived verdict suppresses that bind's cross-key expansion; a label alone does not (`effects/snapshot.go:L1715-L1797`).

`walkBindEvidence` establishes a common materialized-snapshot boundary using resident topology, can fetch needed vertices and repeat boundary construction, then walks projected dependencies and optional `PrevSnapshot` links. Missing required visited evidence is an error; a missing optional predecessor is tolerated. The single-key closure uses `strict=false`; batch and historical discovery use `strict=true`. Inner arbitration also contains tolerant walks and ignored proof errors (`effects/snapshot.go:L1562-L1681`, `effects/snapshot.go:L1702-L1709`, `effects/snapshot.go:L1792-L1794`, `effects/snapshot.go:L1930-L1969`; `effects/snapshot_batch.go:L133-L139`). These are different error contracts, not a universal “missing history always fails closed” rule.

For each closure key, `forkChoicesOnKeyAt` collects visible binds, filters known LOST candidates, retains WON candidates, sorts by hash, builds a local causal reachability index, and checks only concurrent candidate intervals. Predicate evidence can remove a competition edge. `losersOnKeysAt` combines edges across keys before resolving them, so a bind that loses elsewhere need not defeat a third bind (`effects/snapshot.go:L1938-L2005`, `effects/snapshot.go:L2012-L2097`, `effects/snapshot.go:L1826-L1886`).

Reconstruction uses a fork-choice-sorted DFS postorder and a common state snapshot. Ordinary transactional payloads are filtered from the stream unless they belong to the active transaction. A surviving bind reintroduces its own effects for the requested key, stopping at consumed tips. One cross-key loser set controls all bound keys in that view (`effects/dag.go:L239-L264`, `effects/dag.go:L564-L694`; `effects/snapshot.go:L1278-L1302`, `effects/snapshot.go:L1392-L1469`, `effects/snapshot.go:L2173-L2233`). The reducer's operation algebra still matters: scalar replacement, addition, metadata, keyed elements, and ordered collections are not interchangeable (`effects/reduce.go:L188-L242`, `effects/reduce.go:L370-L439`, `effects/reduce.go:L442-L570`).

Live batches freeze index identities, resolved frontiers, and invisibility decisions; they retry if those inputs change. Historical views deliberately bypass that validation (`effects/snapshot_batch.go:L65-L124`, `effects/snapshot_batch.go:L203-L257`). Single-key reconstruction recomputes cross-key arbitration even when local tips are unchanged (`effects/snapshot.go:L783-L789`). A cached local value alone cannot capture newly discovered remote-key competition.

### A6. Certificates, compaction, and ownership

`BindEvidence.Binds` names evaluated subjects; `Deps` names supporting records. These are ownership edges, **not value dependencies**. A supporting bind is not automatically another candidate (`cluster/proto/replication.proto:L206-L215`; `effects/evidence.go:L73-L95`).

`bindProof` includes the winner, defeated binds, subjects from predecessor proofs actually used to ignore losers, same-transaction effects bounded by consumed frontiers, and resident connecting paths between every ordered pair of proof subjects sharing a key. Legacy label-only predecessor evidence returns a nil new proof, preserving the legacy path without asserting a recomputable certificate (`effects/evidence.go:L133-L270`). Path search reads resident records, not a guaranteed-complete global history (`effects/evidence.go:L273-L299`).

`proofVerdicts` pins the owner, recursively collects explicit owned records, and reruns `losersOnKeysAt` over the explicit subject set using those records only. It ignores cached labels for this computation and marks derived results `proven=true` (`effects/evidence.go:L36-L107`). Here **proven means evaluated against a retained package**, not authenticated quorum consensus, global maximality, or a machine-checked serializability proof. `verdictMap.retain` prefers proven evidence over labels; disagreement at equal proof status logs and keeps the first result (`effects/snapshot.go:L450-L481`).

Wire serialization deduplicates nested proof records and emits children before owners; receipt installs records, strips the transport package, and pins evidence. Releasing the last owner releases its evidence references. Proof-only package records are not mirrored as independent value-frontier records (`effects/evidence.go:L332-L450`; `effects/vertexpool.go:L312-L368`, `effects/vertexpool.go:L436-L464`). Ownership proves availability while held; it does not by itself prove semantic sufficiency.

Materialized-state compaction is a different operation. Ordinary writable-context reads may emit state snapshots after chain thresholds (standalone 5; replicated randomized 5–14, with pacing). These snapshots copy subscriber state and may link a previous snapshot; the construction does not add verdict labels or evidence (`effects/context.go:L306-L369`). Verdict snapshots emitted by commit normally have **no state** (`effects/effect.go:L893-L926`). Conflating these two snapshot kinds produces incorrect stopping rules and cost estimates.

Reconstruction trims only below a common state snapshot, not any snapshot on one branch. Reclamation additionally considers the previous common snapshot, peer-history witnesses, active transaction overlays, and whether tips are still current (`effects/dag.go:L431-L504`). Peer progress is intersected with actual snapshot ancestry; numeric offsets alone do not establish cross-node ancestry (`effects/dag.go:L467-L488`). The retained cut is marked as a root and ancestor creation references released; explicitly owned proof records remain independently held (`effects/dag.go:L491-L495`, `effects/dag.go:L512-L532`; `effects/vertexpool.go:L462-L464`).

### A7. Replication, membership, and ordinary causal writes

Incoming binds are accepted when the receiver has authority on any participating key, not just the canonical key. The handler validates the outer fork-choice hash, holds the node lock for bind ingestion, installs the bind on subscribed keys, and returns enriched NACKs where frontiers diverge (`effects/effect.go:L1101-L1173`, `effects/effect.go:L1202-L1257`, `effects/effect.go:L1266-L1300`). Normal arrival enters the horizon; backfill uses a different path that clears pending tips without calling `handleRemoteBind` (`effects/effect.go:L1551-L1565`, `effects/effect.go:L1512-L1544`). Agreement across those ingestion paths is an explicit proof obligation.

Remote binds wait for verdict snapshots or a five-second fallback. Horizon groups are formed by overlapping consumed tips; promotion clears a whole group. `Abort` removes a single horizon entry but leaves the bind for reconstruction to adjudicate. `WaitForClear` waits on a channel without context cancellation (`effects/horizon.go:L97-L161`, `effects/horizon.go:L171-L178`, `effects/horizon.go:L193-L277`, `effects/horizon.go:L279-L328`). `bindsShareBase` is used for grouping; it is **not** the complete current read-time conflict definition (`effects/fork_choice.go:L53-L70`; `effects/snapshot.go:L2055-L2097`).

An arriving verdict label triggers visibility even before semantic proof evaluation: `applySnapshotVerdicts` iterates all named IDs regardless of WON/LOST, and `HandleRemote` invokes it before frontier installation (`effects/effect.go:L949-L961`, `effects/effect.go:L1175-L1176`). Visibility means “eligible for adjudication,” not “winner.” Safety still relies on reconstruction filtering and complete evidence.

Configured peers and reachable peers are distinct. `PeerIDs()` returns configured membership; unreachable subscribers remain required. Same-region majority is a health/admission predicate. Neither fact establishes that the discovered subscriber set is complete under every membership race (`cluster/peer_manager.go:L519-L529`; `effects/subscribers.go:L189-L229`; `cluster/peer_health.go:L169-L187`).

Bootstrap sends two rounds to the sampled peer roster, learns subscribers from NACKs, and installs advertised history. It can succeed with partial reachability; UnsafeMode can succeed when no peer replies. SafeMode checks majority reachability, not that every potential holder answered the bootstrap (`effects/subscribers.go:L39-L74`; `effects/snapshot.go:L950-L1078`). Later bind certification waits for the **known** subscriber union. Membership is itself read from causal state and projected into topology; departure prunes obligations (`beacon/topology.go:L111-L187`; `cluster/peer_manager.go:L349-L365`; `effects/effect.go:L543-L550`). No transaction membership epoch or joint-roster certificate appears in the bind/certificate schemas (`cluster/proto/replication.proto:L117-L128`, `cluster/proto/replication.proto:L213-L216`). This is a source fact, not a recommendation to introduce one.

Ordinary `Flush` publishes per-key tips without a transaction envelope. Unsafe mode broadcasts asynchronously; SafeMode attempts replication after local publication and logs failures rather than retracting the write. Graph ordinary publication has its own selected-peer path (`effects/context.go:L1115-L1253`; `effects/graph.go:L405-L473`). Do not extend transactional atomicity or serializability claims to these operations, or to arbitrary mixtures with them (`effects/txn.go:L559-L563`). Adaptive leader forwarding is currently compiled off and provides no current serialization mechanism (`effects/serialization.go:L35-L51`).

## B. Formal mathematical specification

### B1. Histories, projections, and observation boundaries

**Definition.** A complete effect history is a finite labelled graph

\[
H=(V,E,\lambda),\qquad v=(\operatorname{node}(v),\operatorname{offset}(v)).
\]

Orient edges from an effect toward its dependencies: \(v\to u\) means that `v` references prior effect `u`. For ordinary effects, \(D(v)=\texttt{Deps}(v)\). For binds, the global walk uses \(D(v)=\texttt{Deps}(v)\cup\{n_{v,k}\}\), where \(n_{v,k}\) is each `NewTip`. The union is a mathematical set; the source iterator can visit duplicate references. Define \(u\preceq v\) when \(u=v\) or a dependency path leads from \(v\) to \(u\) (`effects/dag.go:L42-L55`).

Define the **key projection** \(D_k(v)\): for a bind participating in \(k\), it is the singleton \(\{n_{v,k}\}\); for a bind not participating in \(k\), it is empty; for an ordinary effect, it is `Deps`. Write \(\preceq_k\) for projected reachability (`effects/dag.go:L58-L79`). Some algorithms add further address filtering; in particular value traversal excludes another key's ordinary value, while causal observations can carry cross-key dependencies (`effects/dag.go:L609-L621`; `effects/txn.go:L652-L659`). The causal-index helper falls back to ordinary `Deps` for a bind with no matching key, so its exact traversal is defined by that helper, not by silently substituting global reachability (`effects/causal_index.go:L61-L69`). Relevant candidate binds do participate in the queried key.

**Definition.** A replica state is

\[
\Sigma=(V_{res},V_{fetch},I,Pend,Horizon,Subs,Members,Proof,Clock,Overlays,\mathcal N).
\]

Here \(V_{res}\) is resident evidence, \(V_{fetch}\) denotes retrievable evidence with possibly failing loads, \(I(k)\) is the indexed frontier, and \(\mathcal N\) is in-flight network state. The distinction from complete \(H\) is essential: absence from a local walk is not proof of absence from \(H\). The source explicitly makes failed reachability return “not proved,” not “definitely concurrent” (`effects/txn.go:L580-L585`); other call sites nevertheless use the resulting relation in conservative competition. A specification of the running implementation therefore needs \(\Sigma\), not just final application values.

**Definition.** A transaction is

\[
T=(id_T,b_T,K_T,\{F_{T,k},n_{T,k},A_{T,k}\}_{k\in K_T},h_T).
\]

\(F_{T,k}\) is its consumed frontier, \(n_{T,k}\) its last per-key effect, and \(A_{T,k}\) the own-ID effects reachable back to that boundary. \(b_T\) is the bind envelope and \(h_T=SHA256(node_T\Vert timestamp_T)\). \(K_T\) includes observed-but-unwritten keys. The physical definitions correspond to `KeyBind`, the construction loop, and `collectBindEffects` (`cluster/proto/replication.proto:L117-L128`; `effects/context.go:L1383-L1413`; `effects/snapshot.go:L2173-L2233`). Semantic reads \(R_T\) and writes \(W_T\) are derived from actual application operations, not equated with \(K_T\).

Two binds can be globally related through one key yet unordered in another projection. The implementation deliberately uses key-scoped reachability in competition (`effects/txn.go:L590-L594`). Likewise, observing \(n_{T,k}\) before \(b_T\) exists is not observing \(T\)'s outcome. These distinctions prevent contracting arbitrary effect DAG vertices into transactions without a proof.

### B2. Historical membership is a policy over a causal cut

The clock subsystem represents one anchor variable per observed node incarnation, with difference constraints. If \(a_d\) is the anchor for domain \(d\), and \(L_d(\Delta),U_d(\Delta)\) bound elapsed time at the assumed rate error, a causal observation \(p\prec e\) gives

\[
time(a_{d_p})-time(a_{d_e})\le U_{d_e}(e-a_{d_e})-L_{d_p}(p-a_{d_p}).
\]

This is the actual `Clocks.Before` construction; `Difference(a,b)` bounds \(time(b)-time(a)\) (`stn/clocks.go:L44-L56`, `stn/clocks.go:L98-L168`, `stn/clocks.go:L171-L207`). The engine assumes 1000 ppm rate error. Its “HLC” implementation projects monotonic elapsed time onto a fixed origin, rather than receiving remote timestamps into a Lamport counter (`effects/temporal.go:L37-L38`; `crdt/hlc.go:L30-L52`). DAG edges and receipt observations strengthen immutable clock evidence; inconsistent numerical observations are rejected, not used to decide fork winners (`effects/temporal.go:L57-L78`, `effects/temporal.go:L107-L168`).

Let \(a_T\) be the start sample and \([\ell_v,u_v]\) the interval for \(time(v)-time(a_T)\). The exact membership policy is:

```text
member(v):
    if decided[v] exists: return it
    if cyclic recursion or context error: fail
    for each already-frozen key relevant to v:
        if frozen history does not account for v: decide false
    if any frozen key accounts for v and none rejects: decide true
    obtain [lower, upper] relative to start sample
    if lower > 0: decide false
    if v is a state snapshot, upper <= 0, and no views frozen: decide true
    recursively require every allDeps parent to be included
    if any parent excluded: decide false
    decide true; mark numerical ambiguity when upper > 0
```

Source: `effects/transaction_snapshot.go:L130-L225`. Frozen-history accounting searches prepared DAGs, follows older snapshot dependencies if needed, and can accept an owned proof only when its source snapshot is in the selected history (`effects/transaction_snapshot.go:L79-L127`).

**Fact.** Unknown timing is resolved by fixed inclusion after dependency checks; it is not a proven before-start inequality. A later tightening does not reverse a cached membership decision. Membership is shared for an entire bind across its keys (`effects/transaction_snapshot.go:L153-L225`).

`historicalFrontier` descends past excluded effects. Excluding a bind restores \(F_{T,k}\), not \(n_{T,k}\); excluding a snapshot follows its ordinary dependencies, not merely `PrevSnapshot` (`effects/historical.go:L41-L92`). The historical view uses selected frontiers for values but unions live evidence for arbitration, including competitors of competitors (`effects/snapshot_batch.go:L146-L181`). Therefore

\[
\text{value history}\ne\text{arbitration evidence}\ne\text{complete causal history}.
\]

It is incorrect to specify this as simply “read all timestamps \(\le\) transaction start.” The implemented view is an incrementally frozen, causally constrained selection with a numerical inclusion policy and separate live competition.

### B3. Candidate competition and priority recurrence

For a fixed, successfully loaded evidence view \(X\), define \(B_k(X)\) as the binds discovered for key \(k\), excluding invisible binds and cached LOST candidates. Define \(O_{T,k}\) and \(Q_{T,k}\) as collected observation and row-write effects. Write

\[
ev(T,k)\equiv |O_{T,k}|+|Q_{T,k}|>0.
\]

The predicate conflict relation is

\[
P_k(T,U)\equiv
\exists o\in O_{T,k},w\in Q_{U,k}:match(o,w)
\;\lor\;
\exists o\in O_{U,k},w\in Q_{T,k}:match(o,w).
\]

Nil predicates are skipped. Matching uses the evaluator's actual three-valued semantics; this is not a generic set-intersection oracle (`effects/predicate.go:L145-L176`, `effects/predicate.go:L196-L278`). The conflict gate is

\[
gate_k(T,U)=
\begin{cases}
P_k(T,U),&ev(T,k)\land ev(U,k),\\
true,&\text{otherwise}.
\end{cases}
\]

In a complete acyclic projection, the implemented symmetric competition relation is

\[
T\mathrel{C_k}U\iff T\ne U\land T,U\in B_k(X)
\land b_T\not\preceq_k b_U\land b_U\not\preceq_k b_T
\land gate_k(T,U),\qquad C=\bigcup_k C_k.
\]

This describes the candidate path at `effects/snapshot.go:L1998-L2097`. With missing evidence, substitute the helper's **computed** reachability relation for true \(\preceq_k\); do not assert they coincide.

Define a directed priority edge \(T\rightsquigarrow U\) when \(T C U\) and \(h_U<h_T\): the edge points from a lower-priority transaction toward a better-priority competitor. Let \(L_0\) be the retained LOST seeds. The cross-key evaluator is precisely

\[
lose_X(T)=
\begin{cases}
true,&T\in L_0,\\
\bigvee_{T\rightsquigarrow U}\neg lose_X(U),&\text{otherwise}.
\end{cases}
\]

Empty disjunction is false. The source memoizes this recurrence after all keys are scanned (`effects/snapshot.go:L1826-L1886`). WON is not a hard survivor seed: it does not exclude later competition (`effects/snapshot.go:L1981-L1995`).

**Lemma B3.1 — termination and unique evaluation.** For a finite graph, edges strictly reduce the hash, so no directed cycle exists even if some distinct candidates have equal hashes. Induction in increasing hash order uniquely determines the recurrence, given a fixed edge set and LOST seeds. Memoized evaluation takes \(O(|B|+|C|)\) time and \(O(|B|+|C|)\) stored graph space. Equal hashes produce no strict edge between that pair; distinct priorities are needed for the stronger independence claim below.

**Lemma B3.2 — greedy independent survivors.** If every competing pair has distinct hashes, the non-LOST survivors form the priority-greedy maximal independent set of the competition graph induced after removing \(L_0\). Proof: process in increasing priority; include a vertex iff no previously included neighbor exists. This is exactly the recurrence. No adjacent vertices survive; every excluded non-seeded vertex has an included earlier neighbor. This is a property of **implemented competition**, not yet serializability.

Example: \(h_C<h_B<h_A\), edges \(A-C\) absent, \(A-B\) and \(B-C\) present. Outcomes are \(C=WON,B=LOST,A=WON\). “Lose to any smaller hash” would incorrectly lose A. An existing execution test exercises this chain through concurrent `Flush` calls (`effects/txn_priority_test.go:L273-L363`).

### B4. What serialization constraints actually mean

Define a client history \(\mathcal H\) with transaction invocations, reads and returned values, writes, and terminal responses. **Serializability** means a sequential ordering of committed transactions exists that preserves their internal operations and reproduces their reads and final effects, allowing a consistent completion choice for ambiguous operations. **Strict serializability** additionally respects \(T<_{rt}U\) whenever T's successful response precedes U's invocation.

For diagnostic purposes one can construct read-from constraints \(T\to_{wr}U\), anti-dependencies \(T\to_{rw}U\) from reading a version overwritten by U, and write-version constraints \(T\to_{ww}U\) after choosing a consistent version order. These relations are **analysis objects**, not an explicit serialization graph stored by the code. The code constructs observation frontiers, structural ancestry tests, and priority competition instead (`effects/txn.go:L102-L172`, `effects/txn.go:L478-L563`; `effects/snapshot.go:L1826-L1886`).

Two blind assignments to one scalar do not inherently require an abort. With no observations, either order is a legal serial history, with the corresponding last assignment as the final value. The implementation may nevertheless reject an unordered pair lacking predicate evidence, because its fallback gate is conservative. Conversely, if both sides supply only row-write evidence and no observations, \(P_k(T,U)=false\), including when both row writes have the same primary-key bytes: the function contains no write/write primary-key test (`effects/predicate.go:L145-L176`). Other keys and preflight can still reject those transactions. Neither “blind writes always abort” nor “blind writes always coexist” describes the engine.

For blind multi-key writes, coexistence additionally requires the per-key value orders to be compatible with **one** transaction order. Acyclic effect ancestry alone is not a proof after contracting pre-bind effects into transaction vertices. The exact API discipline, evidence completeness, and reducer ordering must bridge that gap; see C3.

### B5. Certificates and compaction transformations

Represent a certificate as \(\Pi=(S,A,owner)\), where \(S\) is the explicit subject-bind set and \(A\) the transitive ownership closure of supporting records. Its interpretation is

\[
CertEval(\Pi)=Arbitrate(S,A,\varnothing),
\]

with no cached labels, no live frontier expansion, and only subject binds participating in competition. This follows `proofRecords`, `proofVerdicts`, and the packaged branch of `forkChoicesOnKeyAt` (`effects/evidence.go:L36-L107`; `effects/snapshot.go:L1954-L1969`). An envelope in \(A\setminus S\) can prove ancestry without acquiring an outcome.

The actual construction is not “retain all causal ancestors”:

```text
S := {winner} union defeated bind refs
for each used predecessor snapshot:
    require retained proof, else return legacy nil-proof
    retain snapshot; union its explicit subjects into S
for each subject/key:
    retain own transaction effects back to consumed frontier
for every ordered subject pair and shared key:
    find one resident projected path; retain its connectors
sort and separate retained refs into subject Binds and supporting Deps
```

Sources: `effects/evidence.go:L162-L270`, `effects/evidence.go:L273-L299`. One path suffices to witness positive reachability for a pair. Finding no resident path does not certify global non-reachability. Nor does this subject-selection loop alone prove that every better-priority competitor relevant to future reads is represented.

For materialized compaction, write \(\kappa(H,k,s)\) for replacing a covered value prefix by the reducer state at a common snapshot s, while retaining required verdict, ownership, subscription, and active-reader evidence. The intended preservation equation is

\[
Read(H,k,X)=Read(\kappa(H,k,s),k,X)
\]

for every still-supported view X, **and** preservation of future admissibility and outcome decisions. Equality of current reduced values alone is weaker. The source uses common-snapshot ancestry, overlay bounds, and subscriber witnesses toward that stronger obligation (`effects/dag.go:L435-L504`; `effects/history_watermark.go:L152-L213`). It is not legitimate to replace \(\kappa\) with “drop everything older than the largest offset.”

## C. Correctness analysis

### C1. Assumptions ledger

These assumptions are not hidden additions to the product's requirements; they delimit what the proofs below establish.

| ID | Required condition | Why it is needed / source boundary |
|---|---|---|
| A-ID | Effect identities are immutable and unique; transaction identities are not reused | Pointer equality and caches identify records by `Tip`; transaction payload selection uses ID (`effects/effect.go:L345-L352`, `effects/effect.go:L486-L489`; `effects/snapshot.go:L2218-L2225`) |
| A-DAG | Required causal and evidence ownership graphs are finite and acyclic | DAG preparation and evidence serialization detect cycles; tolerant conflict paths also exist (`effects/dag.go:L583-L589`; `effects/evidence.go:L367-L374`; `effects/causal_index.go:L47-L48`) |
| A-PRI | Conflicting binds have distinct, consistently computed priority values | Comparator has no secondary tie-break; NACK and reconstructed hashes must agree (`effects/fork_choice.go:L38-L50`; `effects/effect.go:L1818-L1828`) |
| A-EVID | Candidate discovery, ancestry, predicate records, and retained verdicts are complete and consistent for the decision being exposed | Strict and tolerant callers differ; a failed path is not absence (`effects/snapshot.go:L1792-L1794`, `effects/snapshot.go:L1930-L1969`; `effects/txn.go:L580-L585`) |
| A-OBS | Callers record every read/predicate and every relevant write using compatible address and predicate semantics | Point reads emit NOOPs, but general predicate evidence is supplied by callers (`effects/context.go:L531-L541`; `cluster/proto/replication.proto:L276-L309`) |
| A-SUB | Every origin whose conflicting work can matter is covered by discovery/participant promises, including join/departure races | Bootstrap and per-commit union are different samples (`effects/snapshot.go:L969-L1034`; `effects/subscribers.go:L192-L229`) |
| A-PUB | Published outcomes and future reconstructions agree; no later admissible evidence reverses an exposed outcome | Certificates, horizon, and “spoken” checks are intended mechanisms, not a proof of this condition (`effects/context.go:L1323-L1343`, `effects/context.go:L1646-L1708`; `effects/horizon.go:L193-L277`) |
| A-CUT | Lazy membership plus snapshot summaries represents one downward-closed supported cut, with all required history available | `historicalReadView` explicitly delegates completeness to its caller (`effects/historical.go:L95-L99`; `effects/transaction_snapshot.go:L130-L225`) |
| A-CLOCK | Elapsed-rate bound, incarnation domains, and numerical arithmetic assumptions hold | Engine constant and immutable STN construction (`effects/temporal.go:L37-L38`; `stn/clocks.go:L63-L77`; `stn/stn.go:L171-L195`) |
| A-RED | Effect reduction corresponds to application operations, and compatible transactions admit a common order | Different effect algebras and per-key traversal order (`effects/reduce.go:L370-L439`; `effects/dag.go:L624-L655`) |
| A-TRUST | Peers provide honest, well-formed origin/bind/evidence records | Outer hashes are checked, but origin is trusted at this boundary; proof is a recomputation package, not a Byzantine certificate (`effects/effect.go:L1054-L1058`, `effects/effect.go:L1152-L1159`; `effects/evidence.go:L412-L450`) |

### C2. Atomicity

**Property.** In a coherent read view, every transaction's bound effects are admitted or suppressed with one outcome across all its keys; unbound foreign transaction effects do not appear as committed values. This is visibility atomicity. It is distinct from durable recovery of acknowledged transactions, and from the instantaneous physical update of all index entries.

**Local proof.** Fix a complete view and its loser map. `dag.shouldEmit` suppresses foreign unbound payloads. Every encountered bind consults the same transaction-ID loser map, and only survivors call `collectBindEffects`. Therefore no key in that view includes a losing bind through its normal envelope path (`effects/dag.go:L255-L264`; `effects/snapshot.go:L1278-L1302`, `effects/snapshot.go:L1435-L1464`). The shared batch also retries on changed captured inputs (`effects/snapshot_batch.go:L106-L124`, `effects/snapshot_batch.go:L245-L257`).

**Unproven extension.** Materialized state can already contain prior transactions; the proof above does not remove a subsequently discovered loser from opaque snapshot state. It needs correct common-snapshot coverage and preserved outcome evidence. Separate reads must discover compatible cross-key closures, and historical reads must not freeze inconsistent losses. These are A-EVID, A-PUB, and A-CUT, not consequences of filtering alone. A sequence of independent live single-key reads is not itself an atomic read transaction.

**Attempted counterexamples.** Existing regressions cover cross-key bind discovery, a competitor below a snapshot, asymmetric index installation, and cached values with newly discovered competitors (`effects/snapshot_closure_test.go:L69-L123`; `effects/snapshot_evidence_boundary_test.go:L17-L103`; `effects/snapshot_verdict_test.go:L152-L298`). They passed in this run. Passing does not cover arbitrary certificate/membership combinations.

### C3. Serializability and strict serializability

**Conditional serialization theorem.** Suppose, for a completed transactional history, that:

1. admitted observations belong to one causally closed, correctly reconstructed view per transaction;
2. the surviving transactions' semantic dependency constraints, including chosen write-version order, have a common acyclic extension;
3. every pair whose coexistence would invalidate that extension is either ordered by valid observed bind ancestry or excluded by the implemented competition/admission rules;
4. local commit responses and read-time survivor choices agree permanently.

Then a topological ordering of those constraints gives a serial explanation, provided the reducer implements the application's sequential operations. Proof: induct along the topological order; predecessors supply each observed version, anti-dependencies place overwriters later, and the common write order reproduces final effects. Atomic admission prevents splitting one transaction across positions.

This theorem states the **bridge to be proved**, not a proof that conditions 1–4 always hold. B3 proves independence in the implemented conflict graph, not condition 2 or semantic completeness of condition 3. Key-specific ancestry can disagree across keys; NOOP observation does not prove the observed transaction bound; predicate evidence must cover old and new membership when appropriate. The schema describes UPDATE row evidence as a post-commit tuple, so predicates that match a pre-update row but not its replacement require a caller-level account; it is unresolved here whether every caller supplies it (`cluster/proto/replication.proto:L290-L308`; `effects/predicate.go:L145-L176`). An engine-only investigation cannot prove all Redis/SQL adapter semantics.

**Write-skew example and attempted execution.** Initial state \(x=0,y=0\). T reads x=0 and writes y=1; U reads y=0 and writes x=1, both from the same initial cut. If both commit, the observations require \(T< U\) and \(U<T\), impossible. Their bound key sets include both read and write keys even for absent values; preflight or concurrent-bind competition can reject one. The existing absent-key test exercises that shape and passed (`effects/ssi_absence_test.go:L145-L207`; `effects/context.go:L531-L541`). This is evidence for that execution, not the universal theorem.

**Blind-write countermodel to an unnecessary abort requirement.** Initial x=0; T does only x:=1, U does only x:=2, with overlapping invocations and no reads; both report commit; final x=2. Order T,U is a complete serial explanation. There is no dependency cycle and no serializability reason to require an abort. If source fallback rejects one, that is conservatism, not a necessary serialization edge. This countermodel refutes the proposed requirement, not the implementation.

**Strict extension.** Add all real-time edges \(<_{rt}\) to the constraints. The same theorem proves strict serializability only if those edges remain acyclic and observations honor completed-before-invocation work. Relevant mechanisms are subscription bootstrap, all-known-subscriber response completion, final node-lock admission, preflight revalidation, and frozen historical membership (`effects/snapshot.go:L950-L1059`; `effects/context.go:L1415-L1525`, `effects/context.go:L1599-L1708`; `effects/transaction_snapshot.go:L130-L225`). Hash order itself is not real-time order; a numerical Unknown included in a cut is not proof of a time inequality. Fresh readers, changing memberships, and horizon fallback need a completion-visibility argument. No source-level theorem found establishes it for all such schedules.

**Scope of a result returned before Flush.** An interactive read can be provisional until its transaction successfully flushes. An aborted read-only context cannot be counted as a successfully certified transaction. This matters to both strict-history analysis and the B+ lookup benchmark (`effects/context.go:L506-L544`, `effects/context.go:L738-L741`; `graph/bplus/bench_test.go:L68-L81`).

### C4. Deterministic arbitration

**Proved for fixed inputs:** B3.1 gives a unique cross-key result when candidates, ancestry, predicate truth values, and LOST seeds are fixed. B3.2 adds pairwise exclusion when priorities differ. Read-local causal indexing is exact on a complete acyclic projection: each assigned chain is a true ancestry chain, and a node's vector is the componentwise maximum of parent vectors plus its own position. Induction over dependency postorder gives `reaches(from,target)` iff the target's chain position is covered (`effects/causal_index.go:L120-L168`). Candidate ancestors occupy a prefix and descendants a suffix of each such chain, justifying binary searches for concurrent intervals (`effects/causal_index.go:L171-L207`).

**Not established globally:** discovery can supply different candidate sets; label disagreement is first-seen; missing records truncate ancestry; hashes can tie. Equal hashes cannot form a priority cycle, but neither candidate defeats the other via strict comparison. The hash omits the transaction counter, and the clock has no uniqueness increment. A requirement that distinct competing binds cannot receive the same hash is not established by these functions (`effects/effect.go:L486-L489`; `crdt/hlc.go:L48-L52`; `effects/fork_choice.go:L38-L50`). No production collision execution was reproduced; this remains an obligation, not a reported violation.

### C5. Historical visibility and retained verdict evidence

**Conditional cut proof.** For newly decided vertices without frozen-key shortcuts, recursion includes a vertex only after all parents are included. Induction proves downward closure. Cached decisions preserve that result for repeated accesses. For the before-boundary state-snapshot shortcut, induction is replaced by a trusted-summary obligation: the snapshot must summarize a valid complete prefix. For frozen-key accounting, existing view containment must imply consistent membership for all referenced keys (`effects/transaction_snapshot.go:L130-L225`). The implementation checks these cases, but the correctness of containment and summaries must be proved together with compaction and proof discovery, not assumed from the induction.

**Certificate replay lemma.** If a package preserves (i) the relevant subject set, (ii) projected reachability between every competing subject pair, (iii) every predicate match result, and (iv) the needed seed outcomes, then rerunning the priority recurrence gives identical outcomes by B3.1. The package evaluator omits seeds, so certificates depending on earlier losses must encode sufficient predecessor subjects/evidence to rederive them. `bindProof` attempts this by retaining predecessor proofs (`effects/evidence.go:L164-L179`).

**Unresolved sufficiency points:** finding a resident connector is not a proof that every relevant positive path was retained; limiting subjects to the winner, defeated binds, and used predecessor subjects needs a closure theorem; `proven` suppresses cross-key expansion even though WON is elsewhere treated as relative to known competitors. These source branches have to satisfy one invariant jointly (`effects/evidence.go:L229-L255`; `effects/snapshot.go:L1770-L1788`, `effects/snapshot.go:L1800-L1805`). The present report does not infer that a disagreement is reachable through well-formed successful commits merely from these branches.

**Ownership lemma.** Assuming correct refcount synchronization, a successfully installed snapshot pins each direct evidence identity once, and recursive ownership keeps nested evidence alive until all owners release it. Install rollback releases acquired pins; final deletion releases evidence (`effects/evidence.go:L332-L342`, `effects/evidence.go:L412-L450`; `effects/vertexpool.go:L339-L368`, `effects/vertexpool.go:L462-L464`). This establishes a retention mechanism. Semantic validity, authenticity, and compactness are separate properties.

### C6. Replication safety versus progress

**Conditional response safety argument.** Assume all potentially conflicting origins are included in the required participant coverage, all incoming responses preserve their recorded histories, and priority/evidence is consistent. At any origin, the node lock places a remote bind either before the local final check or after local publication. In the first case admission sees the structural competitor; in the second the response can report it. Thus a later-originating competitor cannot ignore a promise simply because its hash is better. Concurrent publications are then ordered by the priority recurrence, with better-priority outcomes forwarded as evidence (`effects/node_lock.go:L5-L19`; `effects/context.go:L1436-L1456`; `effects/txn.go:L412-L471`). The proof is conditional on coverage and evidence, not on a majority count alone.

**Membership obligation.** Show that concurrent subscription rounds and changes to configured membership cannot let two relevant origins each complete without hearing the other or a sufficient witness. Two successful rounds against a sampled roster are not, by themselves, a mathematical proof of that statement. UnsafeMode and temporarily incomplete rosters need their own declared scope (`effects/snapshot.go:L969-L1039`; `effects/subscribers.go:L192-L229`). The finite model assumes initial subscription and static Nodes; it is not a refinement proof for this code (`effects/ExactlyOnce.tla:L60-L72`).

**Liveness statement supported by source.** A particular call can finish if its required fetches/requests terminate, its history becomes sufficient, and concurrent changes stop invalidating its inputs. Request tracking has deadlines; priority waits have a timeout. Missing replies result in ambiguity. These are bounded waiting mechanisms on specific paths, not wait-freedom or eventual successful commit (`cluster/replication.go:L507-L540`; `effects/txn.go:L445-L457`; `effects/context.go:L1599-L1644`).

`WaitForClear` has no own timeout; local horizon entries rely on their origin's completion, and remote group timers can be reset by later arrivals. Batch retries and frontier CAS retries can continue under sustained interference (`effects/horizon.go:L171-L178`, `effects/horizon.go:L193-L225`; `effects/snapshot_batch.go:L208-L246`; `effects/frontier.go:L195-L209`). Therefore no fixed five-second bound for every read follows from `horizonFallbackWait`, despite a reconstruction comment suggesting such a bound (`effects/snapshot.go:L1267-L1270`). A timer also does not prove all competing messages have arrived in an asynchronous network. Whether fallback can expose a result later invalidated by delayed evidence remains a safety obligation requiring a complete schedule to resolve.

### C7. Evidence from this investigation and limits

Executed on the unchanged source:

```text
GOCACHE=/tmp/engine-research-go-cache go test ./effects ./stn -count=1
ok github.com/swytchdb/engine/effects  7.106s
ok github.com/swytchdb/engine/stn      1.075s
```

A preceding selected regression run also passed. See [verification.txt](verification.txt) for commands and recorded results. These are unit/regression executions, not a new Jepsen run, a proof of strict serializability, or a new distributed membership stress test. Existing test histories include the three-transaction priority chain, absent-key read dependencies, historical competition, and snapshot proof package replay (`effects/txn_priority_test.go:L273-L363`; `effects/ssi_absence_test.go:L34-L143`; `effects/historical_evidence_test.go:L101-L187`; `effects/evidence_test.go:L19-L90`).

[check_model.py](check_model.py) independently enumerates Boolean solutions of B3's equations for all simple graphs on up to five priority-ranked vertices and all LOST-seed sets. It checks uniqueness, the greedy characterization, and the query-cone reduction: 1,100 graphs, 33,867 graph/seed cases, and 168,146 query cones passed. It also checks the direct-neighbor truncation counterexample and the distinction between seeded and unseeded losses. This finite check supplements the induction arguments; it does not test network schedules or certify the Engine implementation.

**No new end-to-end correctness defect is claimed.** The unresolved branches above are proof obligations and targets for complete-history experiments. The complete mathematical counterhistories in E refute particular simplifications; they are not presented as production failures. Earlier investigation notes were used only to locate relevant source/tests; current behavior was re-read and tests re-executed.

## D. Complexity of the existing algorithms

### D1. Variables and accounting model

Bounds below are CPU/allocated-structure bounds for a finite stable input, with expected constant-time hash-table access. Add serialized byte costs, decompression, reducer costs, and actual I/O separately. Arbitrary concurrent mutation, repeated eviction, or unavailable peers can make retries or wall-clock progress unbounded; there is no finite bound solely in terms of key count.

| Symbol | Meaning |
|---|---|
| \(N,E_N\) | All historical vertices and dependency references in the complete history |
| \(H,E_H\) | Distinct vertices and references in the union of causal/evidence closures required by an operation; \(H\le N\) |
| \(K_0,K\) | Directly accessed addresses, and addresses reached by cross-key closure |
| \(r,w,m\) | Semantic read/write-set sizes, and own emitted transaction-effect count |
| \(F\) | Total supplied/captured frontier references; distinguish from current application key count |
| \(B_k,B\) | Candidate binds on one key, and unique candidates across the closure |
| \(Q_k\) | Concurrent candidate pairs enumerated before predicate refinement |
| \(D\) | Actual retained priority competition edges, including duplicates when source lists contain them |
| \(\chi_k\) | Number of chains allocated by `causalIndex`, not automatically the minimum poset width |
| \(S,d_s\) | Encountered snapshots and maximum snapshot-chain depth used by intersection |
| \(Q_{cert},X_i,Y_i\) | Retained certificate owners; subject count and record/reference closure size for certificate i |
| \(P,U\) | Configured peers and distinct required subscribers for the transaction |
| \(J\) | Active history overlays |
| \(M,E_M\) | Clock domains and chordal clock-constraint edges, including fill |
| \(R,W_g\) | Retry/pass count and total graph work **with repeated visits counted** |
| \(Z\) | Serialized/decoded bytes touched; includes payload sizes, keys, predicates, and proof packages |
| \(\mathcal R\) | Value reduction cost, including collection scans and state cloning |

Different stages use different closures: value traversal may stop at a state snapshot; a verdict walk may follow older snapshot shortcuts; ancestry for competition may extend beyond the value cut; certificate ownership follows its own edges. Use stage-specific \(H_a,E_a\) when precision matters. Summing work across keys may count one shared bind many times. A claim of \(O(H)\) requires showing how those repeated visits are shared.

### D2. Resident DAG preparation and evidence discovery

Let

\[
T_{DAG}(H_a,E_a,F_a)=O\left(H_a+E_a+F_a\log(F_a+1)
+\sum_{v\in V_a}deg(v)\log(deg(v)+1)+I_s\right),
\]

where \(I_s\) counts actual steps in snapshot-chain intersections. Since each intersection can climb \(d_s\) snapshot parents, a safe bound is \(I_s=O((E_a+F_a)d_s)\), with \(d_s\le S\le H_a\). Memory is \(O(H_a+E_a+F_a)\) including traversal frames and sorted dependency slices; recursive stack depth can be \(O(H_a)\). This follows the visited `paths` map, per-node dependency sort, and `paths.intersect` loop (`effects/dag.go:L543-L557`, `effects/dag.go:L564-L694`). “Visits each vertex once” does **not** remove sorting and repeated chain-intersection cost.

`dag.prepare` adds another snapshot-history trim traversal; compaction may explore older retained history than the final value window (`effects/dag.go:L159-L192`, `effects/dag.go:L435-L504`). A sub-DAG cache hit still builds a fresh node map and looks up every cached vertex: \(O(H_a)\), not O(1). A new cache publication increments every retained vertex and releases every displaced vertex (`effects/snapshot.go:L339-L354`, `effects/snapshot.go:L375-L418`). Historical reconstruction calls `d.prepare` directly, bypassing that cached-structure path (`effects/snapshot.go:L1329-L1334`).

For one `walkBindEvidence`, let \(p\) be the number of fetch/boundary-rebuild passes. Its bound is

\[
O\left(\sum_{i=1}^{p}T_{DAG}(H_i,E_i,F)+H_a+E_a+S\right)
\]

plus certificate evaluations invoked by the visitor and fetched bytes. The function clears its topology maps on each pass (`effects/snapshot.go:L1582-L1614`). In a cold history fetched one missing layer at a time, \(p\) can grow with \(H_a\); even a chain can incur repeated-prefix work. Under stable successful fetching, each productive pass loads at least one new needed record, giving \(p=O(H_a+1)\). That bound does not survive adversarial reclamation. The following evidence walk and optional predecessor walk have their own visited set (`effects/snapshot.go:L1616-L1681`).

Let \(A\) count distinct `(key, bind-anchor)` discoveries. `bindKeyClosureFrom` processes at most \(K_0+A\) queue insertions for a fixed finite discovered history, but a key revisit rewalks its expanded frontier. Thus its compositional bound is

\[
T_{closure}=O\left(A+\sum_{j=1}^{L} T_{evidencewalk,j}
+\sum_{\text{encountered proof owners, with repetitions}}T_{cert}\right),
\quad L\le K_0+A.
\]

Space includes all anchors, queued keys, verdicts, and the largest active walk. \(A\) can be as large as the sum of participating-key counts over discovered binds. A blanket \(O(K+H)\) bound is unsupported because only anchor deduplication survives revisits (`effects/snapshot.go:L1729-L1787`).

### D3. Causal indexing, competition, and predicates

On a complete acyclic key projection, causal index construction merges parent clocks and scans current chain heads:

\[
T_{index}=O((H_a+E_a)\chi_k),\qquad
S_{index}=O(H_a\chi_k+E_a).
\]

Reachability is O(1) after construction. \(\chi_k\le H_a\), giving worst-case \(O(H_a(H_a+E_a))\) time and quadratic vector storage. A long chain often has \(\chi_k=1\); many independent branches may not. The current allocation chooses a reusable chain based on available heads; no minimum-width theorem is assumed (`effects/causal_index.go:L120-L148`). Missing vertices terminate a path, and cycles invoke cached per-source DFS fallback, potentially \(O(B_k(H_a+E_a))\) work and \(O(B_kH_a)\) cached ancestry (`effects/causal_index.go:L85-L93`, `effects/causal_index.go:L210-L243`).

After sorting candidates and grouping them into chains, concurrency enumeration costs

\[
O\big(B_k\log(B_k+1)+B_k\chi_k\log(B_k+1)+Q_k\big),
\]

in addition to index construction and predicate work. The middle term includes even empty candidate chains; `candidateChains` allocates one slice per causal chain and `forkChoicesOnKeyAt` iterates them (`effects/causal_index.go:L174-L207`; `effects/snapshot.go:L2055-L2064`). This is already sensitive to concurrency rather than all candidate pairs, but it is not O(D): concurrent predicate-disjoint candidates can yield \(Q_k=\Theta(B_k^2)\) and \(D=0\).

Predicate records are collected once per candidate **per key scan**, lazily, by traversing same-transaction evidence. For a pair, cost is bounded by

\[
O\big(|O_{T,k}|\,|Q_{U,k}|\,p_T
+|O_{U,k}|\,|Q_{T,k}|\,p_U\big),
\]

where p includes predicate-tree evaluation and comparison byte cost. The source uses nested loops, not an indexed predicate join (`effects/snapshot.go:L2037-L2053`; `effects/predicate.go:L57-L110`, `effects/predicate.go:L145-L176`, `effects/predicate.go:L204-L278`). Evidence collection can traverse other keys of the same transaction via `allDeps`, so its cost is not necessarily the count of predicate records on this key.

Cross-key resolution after discovery is O(B+D) by B3.1; graph storage and memoization are O(B+D). Copying the verdict map into every per-key scan additionally costs O(K times number of supplied verdict entries) (`effects/snapshot.go:L1914-L1918`). Conflict reporting can reconstruct historical values and emit documents; its cost must be added when enabled, not included in an O(B+D) claim (`effects/snapshot.go:L2129-L2133`; `effects/conflicts.go:L149-L263`, `effects/conflicts.go:L309-L359`).

### D4. Transaction start, historical reads, and value reduction

`BeginTx` takes O(P) time/storage for peer progress plus constant state initialization, assuming clock evidence already initialized; no O(number-of-indexed-keys) snapshot is made (`effects/history_watermark.go:L31-L55`; `effects/context.go:L641-L659`).

For each newly requested closure, `prepare` performs live closure/arbitration, prepares each live key DAG, observes temporal evidence, computes historical frontiers, and performs historical closure/arbitration again. A useful accounting identity is

\[
T_{prepare}=T_{live-discovery}+\sum_k T_{DAG,k}+T_{clock-observe}
+T_{membership}+T_{historical-discovery}.
\]

These are actual distinct calls (`effects/transaction_snapshot.go:L261-L313`; `effects/historical.go:L100-L115`; `effects/snapshot_batch.go:L133-L181`). Directly requested K₀ can be small while K and H are large.

Cached `decided` entries bound **new membership decisions** within one transaction by the number of encountered identities. They do not make the decisions constant cost. `member` may call `contains` for each already-frozen participating key. Each `contains` can rebuild DAGs and descend behind successive snapshots. If there are s such rounds, its conservative bound is \(O(s T_{DAG}(H_a,E_a,F_a))\), plus frontier and proof-source checks, with \(s\le S+1\) in an acyclic finite history (`effects/transaction_snapshot.go:L79-L127`, `effects/transaction_snapshot.go:L153-L180`). Distinct membership checks can repeat those same traversals. Count them as \(\sum T_{contains}\), not O(H).

`historicalFrontier` itself is O(H_a+E_a) plus membership calls, with O(H_a+F_a) scratch space. A bind scan adds its participating-key lookup cost (`effects/historical.go:L41-L92`). Selected frontier reconstruction adds DAG preparation, own-bind effect collection, snapshot cloning, and \(\mathcal R\). Scalar arithmetic may be constant per effect; keyed/ordered/value-byte work is not. For example ordered placement searches elements and snapshot cloning copies collection structures (`effects/reduce.go:L517-L582`, `effects/reduce.go:L599-L661`). No correct bound can omit output size.

Live batch reads first reconstruct every unique requested key and discard those preliminary values before discovering the shared view. They then reconstruct results again; retries repeat this pipeline (`effects/snapshot_batch.go:L204-L239`). Transactional reads retain their lazy per-transaction views instead; do not attribute the ordinary-batch preliminary loop to every transactional read (`effects/context.go:L440-L442`).

### D5. Admission, NACK evaluation, and certificates

One `hasWritesSince` uses a visited-set traversal, but can launch fresh ancestry searches and bind-effect collections at encountered writes/binds. A safe finite bound is

\[
O\big(H_a+E_a+q_a(H_b+E_b)+\sum T_{bound-effects}\big),
\]

where qₐ is the number of fresh reachability queries. It may be quadratic in relevant history even for one key. `flushTx` runs it twice; NACK wrapper expansion invokes ancestry repeatedly again (`effects/txn.go:L102-L172`, `effects/txn.go:L265-L288`; `effects/context.go:L1301-L1311`, `effects/context.go:L1421-L1433`). `checkCompetingBinds` constructs another consumed-tip closure and current-history traversal per key, and can recollect predicate evidence per competitor (`effects/effect.go:L1634-L1732`). These are repeated questions with different boundaries; equivalence must be proved before sharing answers.

Subscriber union currently uses slice membership tests, costing O(total subscriber entries times (P+U)) in the ordinary path, with O(P+U) temporary storage. Graph routing adds its route/descriptor scans. Sending one serialized bind to U participants costs O(U) request state plus O(U times bind bytes) network payload; fanout latency is governed by the slowest required response, not the sum of RTTs (`effects/subscribers.go:L192-L229`; `effects/graph.go:L376-L402`; `effects/context.go:L1571-L1611`). This does not bound subsequent evidence ingestion or waiting on better-priority origins.

`nackCandidates` deduplicates within one NACK/key call, not globally across all replies. `evaluateNacks` gathers all candidates and may repeat classification on duplicates from different subscribers. `findPendingKey` is a linear scan of transaction keys (`effects/txn.go:L224-L243`, `effects/txn.go:L342-L374`, `effects/txn.go:L685-L692`). Costs include \(\sum T_{nack-discovery}\), fresh reachability/predicate work, and O(number-of-candidates times K_T) lookup overhead. `priorityPredecessors` scans local pending transactions and participating keys before its ordering checks (`effects/txn.go:L416-L435`).

The visited-set ancestry/preflight traversals need O(Hₐ+Eₐ) scratch space in a worst-case stacked graph; repeated sequential queries generally repeat allocation volume rather than retaining all their maps simultaneously. NACK evaluation additionally retains the combined candidate list, verdict map, and response payloads. Parallel requests and prefetch can make several such workspaces live together. Distinguish peak live space from summed bytes allocated across all passes (`effects/txn.go:L103-L116`, `effects/txn.go:L338-L374`, `effects/txn.go:L610-L624`; `effects/context.go:L1580-L1616`).

For certificate construction with X distinct subject binds, Y retained records, maximum subject key count k, and per-pair path-search history \(H_p,E_p\), a conservative bound is

\[
O\left(T_{own-records}+X^2k^2
+\sum_{\text{ordered pairs/shared keys}}(H_p+E_p)
+Y\log(Y+1)+YX\right).
\]

The \(X^2k^2\) term accounts for the nested subject loops and linear shared-key lookup; each path BFS can revisit the same history. Sorting pins and testing each with `slices.Contains(binds, tip)` gives the final two terms. Space is O(Y+X+maximum path-search workspace), plus referenced payloads (`effects/evidence.go:L185-L270`, `effects/evidence.go:L273-L299`).

Certificate evaluation costs O(Y+ownership refs) to gather records, followed by the ordinary per-key arbitration bound on explicit subjects. There is **no persistent derived-verdict cache in `proofVerdicts`**: it creates new records/keys/verdict maps and reruns arbitration at each call (`effects/evidence.go:L62-L107`). Reencountering the same certificate through multiple walks repeats that computation. Packaging is linear in unique owned records/references and serialized bytes per package, with O(Y+Z) temporary storage; the same records can be packaged separately by several emitted snapshots (`effects/evidence.go:L348-L409`; `effects/context.go:L1688-L1697`).

Retained memory is O(unique payload bytes + all owner-reference lists + indexes). It need not be O(number of outstanding transactions): completed certificates may retain old subjects and nested proof owners. Sharing payload identities avoids duplicate pool records; it does not eliminate duplicated reference arrays or repeated evaluation. No history-independent amortized bound follows from ownership alone (`effects/evidence.go:L164-L179`, `effects/evidence.go:L306-L323`; `effects/vertexpool.go:L339-L368`).

### D6. History ingestion, clocks, and reclamation

`collectCausalChain` and the outer `ingestNackTips` traversal are O(H_a+E_a+F_a) graph work with O(H_a+F_a) state, assuming constant-cost vertex actions. Both defer state-snapshot expansion until all relevant frontier branches converge. Ingestion also calls `ingestBackfill` per identity and then frontier closure, so the whole operation is not automatically linear (`effects/effect.go:L1840-L1918`, `effects/effect.go:L1928-L2038`). Parallel prefetch warms the cache; it does not remove the synchronous correctness traversal (`effects/effect.go:L2041-L2046`).

`closureOperation` shares per-key visit state within an invocation, including retries, uses union-by-size/path-shortening for cut joins, and remembers fetch attempts. These already remove some repeated work (`effects/frontier.go:L79-L177`, `effects/frontier.go:L325-L353`, `effects/frontier.go:L396-L438`). Remaining costs include sorting seed/live sets, reverse-link scans, pending-boundary scans and sorting per fetch round, per-domain range comparisons, and cross-key work:

\[
O\left(W_g+W_{reverse}+W_{join}
+\sum_i F_i\log(F_i+1)
+\sum_{j=1}^{R_f} B_j(\log(B_j+1)+M_j)\right),
\]

where Bⱼ is the pending-boundary size and Mⱼ the compared node-range count. Reverse parent lookup/insertion scans stored parent lists; a high-fanout vertex can cause quadratic total duplicate-check work in its reverse degree (`effects/vertexpool.go:L177-L212`). For stable finite history, at most O(H_a) distinct missing roots are attempted and Bⱼ≤H_a, giving a conservative O(Hₐ²(log(Hₐ+1)+M)) boundary-scheduling term, in addition to edge/reverse/join work. This is a worst-case upper bound, not a claim that measured ingestion realizes it (`effects/frontier.go:L621-L708`). Each new operation reconstructs this scratch state; persistent payload residency does not cache the entire closure computation.

Clock query cost is O(1) for a shared domain or adjacent anchor pair and O(M+E_M) for a nonadjacent pair, with O(M) temporary storage. A successful tightening clones O(M+E_M) state and runs the incremental constraint scan; introducing topology can require triangulation and additional shortest-path queries (`stn/clocks.go:L98-L168`, `stn/clocks.go:L173-L207`; `stn/stn.go:L92-L101`, `stn/stn.go:L137-L161`, `stn/stn.go:L171-L232`, `stn/stn.go:L241-L301`). With f new fill edges and elimination degrees dᵥ, a conservative topology bound is O(M+E_M+Σdᵥ²+(E_M+f)log(M+1)+f(M+E_M)); dense worst cases permit O(M⁴) through per-fill queries. This cost depends on clock domains/topology, not application keys (`stn/topology.go:L76-L133`). CAS contention can repeat merges; already-observed resident effects avoid normal repeated temporal observation work (`effects/temporal.go:L57-L78`, `effects/temporal.go:L114-L122`).

Compaction reclamation adds history traversal, per-peer witness checks, overlay scans, reference release, and output-state serialization. `historyBoundary` can scan O(U times (P+JP)) progress records; `beforeOverlays` may scan O(JP) per candidate cut. Witness intersections add snapshot-chain work (`effects/history_watermark.go:L152-L213`; `effects/dag.go:L458-L495`). Each creation ownership can be released once, which gives an amortized bound on that release itself, **not on all traversals used to discover when release is safe**. New views, lagging subscribers, old certificates, and active overlays can keep historical memory live.

### D7. Answer to the repeated-work questions

| Question | Established answer |
|---|---|
| Reconstructs previously established ordering? | Yes: certificate replay and per-read cross-key adjudication; local DAG cache does not memoize the global loser relation (`effects/evidence.go:L62-L107`; `effects/snapshot.go:L783-L789`). |
| Traverses history outside the final outcome's dependency cone? | It discovers whole bind/key closures before constructing priority edges. E proves that a smaller cone suffices **once the complete graph is known**; discovering that cone without the broader walk is a separate problem (`effects/snapshot.go:L1715-L1797`, `effects/snapshot.go:L1826-L1886`). |
| Repeats closures? | Yes: live then historical discovery, key revisits, fresh ancestry queries, per-NACK discovery; some per-call causal indexing and ingestion state are already shared (`effects/transaction_snapshot.go:L261-L313`; `effects/txn.go:L342-L374`; `effects/frontier.go:L135-L168`). |
| Rebuilds historical structures? | Yes: historical `d.prepare`, membership `contains`, and per-call graph descriptor reconstruction. Their observed boundaries can differ, so “unnecessary” requires equivalence proof (`effects/transaction_snapshot.go:L98-L124`; `effects/snapshot.go:L1329-L1334`; `effects/graph.go:L126-L137`). |
| Can cost scale with total history at fixed key count? | Yes, when the relevant ancestry/candidate/certificate closure grows to H=N, including without many current conflicts. This follows from the traversal bounds, not from benchmark scaling alone. |

## E. Minimal-evidence analysis

### E1. Define the question before minimizing

There are at least four different minimization problems:

1. Compute the same `lose_X(T)` for one **fixed closed evidence input** X.
2. Return the same `Flush` outcome, including ambiguity and prepublication rejection, under a specified response history.
3. Reconstruct the same values for all supported historical cuts.
4. Preserve all future outcomes under every admissible history extension and membership transition.

An answer to (1) need not solve (2)–(4). In particular, the abstract priority recurrence does not reproduce the earlier “already spoken” admission check or missing-response ambiguity (`effects/context.go:L1323-L1343`, `effects/context.go:L1436-L1456`, `effects/context.go:L1623-L1644`). A simplification must name which observable behavior it preserves.

For (4), define observational equivalence of histories relative to a query/extension class \(\mathcal Q\):

\[
H\equiv_{\mathcal Q}H'\iff
\forall q\in\mathcal Q:\;Result(H,q)=Result(H',q).
\]

This definition gives an abstract sufficient summary (the equivalence class), but does **not** establish a compact or efficiently computable representation. A finite H also trivially has a smallest subset preserving one answer if all subsets can be evaluated, but brute-force search may cost 2ᴴ evaluations and may fail to preserve future queries. Neither existence argument justifies removing records.

### E2. Priority predecessor closure: an exact conditional reduction

**Original algorithm:** discover the bind/key closure, build all competition edges, evaluate all candidate losses (A5, B3).

**Transformation:** for query T in a fixed graph, retain only

\[
Anc_C(T)=\{T\}\cup\{U:T\rightsquigarrow^*U\},
\]

and its relevant LOST seeds. For a batch, take the union over queried subjects. Discard other candidates and edges **from evaluation**, not necessarily from durable history.

**Equivalence proof:** the recurrence for every retained vertex mentions only its outgoing predecessors, all retained by transitive closure. Induction in increasing hash order gives identical loss values. No outside vertex can affect a retained recurrence. Complexity after the graph is available is O(B_T+D_T) time and space, instead of O(B+D), plus the cost of finding the cone.

**Retained information:** priority, exact competition adjacency, seed outcomes, and enough provenance to trust those facts for X. **Discarded information:** lower-priority nonancestors and disconnected components for this evaluation. **Maintenance cost:** an adjacency/reachability index, potentially O(B+D); constructing it from effects can still require the existing history work.

**Counterexample to dropping competitors of competitors:** initial x=0,y=0. Concurrent transactions A, B, C observe the initial values; A reads/writes x, B reads/writes x and y, C reads/writes y. Their binds share the initial per-key frontiers but no bind is in another's ancestry. Set hC<hB<hA. The complete competition graph has A—B—C. All evidence is available before outcome evaluation: C wins, B loses, A wins. If A keeps only its direct competitor B and omits C, B appears to win and A loses. This is a complete arbitration history; it is also the topology exercised by the existing concurrent test (`effects/txn_priority_test.go:L284-L357`).

**Lower-bound family:** extend this to a priority path T₀—T₁—…—Tₙ, with strictly increasing priority toward Tₙ. Starting from the endpoint, outcomes alternate. Adding or removing the highest-priority endpoint flips T₀. Without a trusted outcome boundary or index, an adversary can place the distinguishing record at the last examined position. Thus Ω(n) information inspection is necessary for that representation. Small application key count does not by itself bound n: at a common table evidence address, let Tᵢ observe `column = i` and carry a row write with `column = i+1`, all on concurrent branches. The symmetric predicate test gives exactly neighboring edges. This constructs a family of arbitration inputs, not an assertion that an adapter can commit every such transaction concurrently. It is not a lower bound on every possible precomputed representation; it is a reason that “only unresolved direct conflicts matter” needs a certification invariant.

### E3. Reuse certificate evaluation without deleting its proof

**Original:** each `proofVerdicts(owner, eff)` gathers owned records and replays arbitration (`effects/evidence.go:L62-L107`).

**Transformation:** regard `CertEval(Π)` as a pure derived value of an immutable package and evaluator semantics. Reuse that value for repeated evaluations of the **same package**.

**Equivalence proof:** if record identity implies immutable content, subject lists are fixed, evaluation does not consult live state, and the evaluator version/semantics is fixed, repeated calls have identical inputs; B3.1 applies. The packaged path uses only explicit records and subjects, which is the mechanism enabling this result (`effects/snapshot.go:L1954-L1969`). Consistent/no-conflicting seed inputs are implicit because package replay has no labels. Missing/unavailable evidence must not be cached as a successful result.

**Retain:** the package or an ownership-valid immutable identity for it, its subject-to-verdict map, semantic version assumptions, and historical source provenance. **Discard:** repeated computation, not evidence. **Counterexamples invalidating broader reuse:** the owner identity is reused with different bytes; a caller changes the subject set; predicate semantics change; a new competitor is mistaken for part of the old closed query; a historical view needs the original proof source but is given only a result from a later live snapshot. The last distinction is enforced by `contains` (`effects/transaction_snapshot.go:L106-L111`).

**Complexity:** for R replays, from R·Tcert to Tcert+O(R·X) if each consumer must merge X verdicts, with O(X) extra derived storage per cached owner. Sharing an immutable result could reduce lookup cost further, but consumers still may need all X outputs. Ownership and cache lifecycle are maintenance costs. This theorem does not authorize replacing every WON decision with a permanent win or dropping proof payloads.

### E4. Loss witnesses, win boundaries, and reusable decisions

**Original:** replay a package or complete competition graph to derive outcomes.

**Transformation:** on an already established fixed graph, store a decision derivation. To certify LOST(T), retain either a valid LOST seed or one competing higher-priority survivor U with a win derivation. To certify WON(T), retain evidence that **every** higher-priority competitor loses (or that none exists). Share derivation subgraphs.

**Proof:** direct induction over the Boolean recurrence. Loss needs one existential witness; win needs a universal predecessor condition. This asymmetry is the mathematical reason that a bare victory label cannot replace discovery of its scope.

**Retain:** witness edges, subject priorities, recursively needed outcomes, and completeness of the predecessor list for each claimed win. **Discard:** unchosen loss witnesses and irrelevant subgraphs for that fixed query. **Counterexample:** a proof consisting of “T has no known competitors” is true for X={T}; extend by unordered U with hU<hT on the same key and no disjointness evidence. U wins and T loses. The old proof's statement about X remains true; treating it as a statement about X∪{U} is false.

**Future stability obligation:** prove that certified survivor U can never be invalidated by an admissible extension, or attach enough boundary conditions to detect when replay must be reconsidered. Even LOST can reverse in the **unseeded** mathematical graph: A loses to B; add better C conflicting only with B, then B loses and A wins. The implementation's cached LOST is sticky, so replacing its evidence has to preserve that exact seeded semantics, not recompute a different unseeded graph (`effects/snapshot.go:L1836-L1848`, `effects/snapshot.go:L1853-L1872`).

**Complexity:** proof checking proportional to retained derivation nodes/edges plus boundary validation; potentially much less than original payload history. Worst case remains Θ(B+D), and a chain witness can span all history. Shared storage can avoid repeating common derivations; maintaining or invalidating them under extensions can itself touch Θ(B+D). No unconditional “constant-time certified transaction” claim follows.

### E5. Causal frontiers and reachability summaries

**Original:** ancestry walks and per-call vector construction from full effect records.

**Transformation:** for a fixed set of candidate binds, preserve their projected reachability relation, subject hashes, predicate match relation, and seed verdicts, rather than every connector's value payload. Run the same arbitration on that abstract relation.

**Proof of decision equivalence:** these are exactly the tests used to construct C and evaluate B3. Equal inputs yield equal edges and outcomes. This is a mathematical quotient for arbitration only. It does not preserve value reconstruction, historical containment, subscription history, proof transport semantics, or new candidate queries unless corresponding information is retained too.

**Counterhistories to frontier identities alone:** initial x=0. In H₁, T reads x=0, writes x=1, and binds; U observes T's bind, reads x=1, writes x=2, and binds. In H₂, both read x=0 and independently write their values, then bind. An ordinary later marker M depends on both binds in both histories; the exposed frontier is {M}. Choose hT<hU. In H₁ both binds are ordered and survive; in H₂ the unrefined competition rule loses U. Equal frontier cardinality, equal participating key, and the same terminal marker identity in these two alternative labelled histories do not determine reachability; M's dependencies require interpretation. These are alternative histories, not two payloads for one identity within one execution. The distinguishing information lies below M. A scalar max offset or count loses it too.

**Space/time:** an arbitrary candidate reachability matrix uses O(B²) bits; chain coordinates use O(Hχ) integers as in the existing index, with O(1) reachability queries. A frontier antichain represents a down-set compactly only when the ambient reachability relation remains available. Its width F does not bound the cost of interpreting it. A witness path can reduce retained positive-ancestry records, but searching for a minimum shared witness subgraph is a separate optimization problem; the implementation's repeated BFS is not proved minimal (`effects/evidence.go:L229-L299`). Incremental indexing must charge storage/update costs and account for reclamation and newly fetched ancestors.

### E6. Output-sensitive conflict discovery

**Original:** chain-interval concurrency enumeration followed by pairwise predicate evaluation (D3).

**Transformation:** for restricted evidence languages, treat predicate observations and row writes as an exact join. For equality on indexed columns, an inverted index can enumerate matching observation/write pairs. For ordered single-column ranges, an ordered structure can enumerate range matches. Then intersect with unordered-bind conditions and orient by priority.

**Equivalence obligation:** the join must produce exactly the source's three-valued `predicateMatches` result, include both directions, preserve the fallback for candidates lacking evidence, and retain all relevant causal-order checks. The current language includes AND/OR/NOT, column comparisons, NULL, typed comparisons, and numeric conversions; no general O(log n+matches) bound is asserted for it (`effects/predicate.go:L204-L278`, `effects/predicate.go:L280-L353`).

**Retain/discard:** retain exact observation/write evidence, its semantic interpretation, and candidate ancestry; discard enumerating pairs proved unmatched by an exact index. **Counterexample:** only index post-update values when an observation matched the pre-update row and the application's semantics require noticing its removal. That invalidates semantic dependency completeness unless the caller records corresponding evidence. Another failure is treating UNKNOWN as TRUE/FALSE differently from the current evaluator.

**Conditional complexity:** for a restricted equality/range workload with s evidence items and q actual matches, O(s log(s+1)+q) join construction/enumeration, plus ancestry queries and fallback candidates, rather than Θ(B²) pair tests. Storage O(s) or index-dependent; ingestion/updates pay index maintenance. In dense match cases q=Θ(B²), so no quadratic improvement is available. This is a theorem target for supported predicate classes, not a recommendation to change the current protocol.

### E7. Reuse historical preparations at the same boundary

**Original:** `transactionSnapshot.prepare` separately constructs live and historical views; `EmitGraph` reconstructs the observed descriptor for every emitted graph effect (`effects/transaction_snapshot.go:L261-L313`; `effects/graph.go:L126-L137`).

**Transformation:** common-subexpression elimination for identical immutable query inputs: address, selected frontier, active transaction effects, membership decisions, evidence closure/verdicts, visibility policy, and evaluator semantics. Reuse only the part whose inputs are equal.

**Proof:** deterministic reconstruction is substitutable under equal complete inputs and unchanged ownership. **Retain:** those inputs or trustworthy version identities and the prepared result. **Discard:** repeated traversal, not differing evidence. **Counterexample:** the local descriptor frontier stays unchanged while another key reveals a higher-priority competitor; the old loser set is stale. Another: reusing a later live descriptor changes graph routing relative to the originally observed frontier. Both are reasons a frontier-only memo is insufficient (`effects/snapshot.go:L783-L789`; `effects/graph.go:L69-L72`, `effects/graph.go:L126-L170`).

**Complexity:** if g graph emits truly share a preparation costing T, its preparation component can change from gT to T+O(g·validation), with O(prepared-view/result size) retained space. Full dependency validation can itself cost T; an asymptotic improvement requires a cheaper sound identity/invalidation test. This is why the profile alone cannot prove the work removable.

### E8. Compaction and cost proportional to unresolved work

**Original:** state snapshots cut value history; certificate packages and previous-snapshot links retain outcome evidence; overlays and subscriber progress constrain reclamation (A6).

**Transformation:** split completed history into (a) state sufficient for every supported read and (b) boundary constraints/decisions sufficient for every future validator; process only unresolved work above that boundary.

**Required theorem:** for every admissible extension Δ and supported view q,

\[
Result(H\cup\Delta,q)=Result(Summary(H)\cup\Delta,q).
\]

This universal statement must cover new cross-key competitors, missing peers returning, active transactions spanning the boundary, historical proof sources, predicate evidence, and ordinary causal writes where relevant. No such universal theorem is established by this investigation. Reusing a certified decision is safe only within its proved scope; an outcome bit does not certify that scope.

**Counterhistory:** initial x=0; long-running T observes x=0. Another transaction U commits x:=1 and the current state compacts to x=1. If reclamation deletes all evidence supporting T's observed frontier while T remains active, T cannot reconstruct/validate its original view merely from x=1. Similarly, retain the A—B portion of the priority chain while deleting C's decisive defeat of B: A's outcome changes. The implemented overlays and proof ownership specifically carry information excluded by a current-value-only summary (`effects/history_watermark.go:L40-L101`; `effects/evidence.go:L164-L179`).

**Conditional bound:** O(unresolved vertices + unresolved dependency edges + boundary size + query/output work), with update cost for maintaining that boundary. Boundary size can grow with old conflicts or active readers and may equal Θ(H); “unresolved only” is therefore not an unconditional bound. Safe amortization needs a potential argument charging every retained fact/update and proving when it becomes irrelevant. None follows just from the five-second compaction pacing or small K₀.

### E9. What can actually be concluded about minimum information

For fixed arbitration inputs, the priority predecessor cone is sufficient, and the exact reachability/predicate/seed quotient preserves the result. These are proofs. A loss can have a small witness; a win requires closure of a universal competitor question. For arbitrary future validation, no history-independent minimal certificate has been established. In the worst case a decision's dependency cone spans accumulated history, and without maintained summaries discovering it can require Ω(H) inspection.

The best-established near-term mathematical reduction is **reuse of a pure certificate evaluation with unchanged inputs while retaining its evidence**. The greatest potential asymptotic reduction is a future-stable boundary summary, but its proof obligations are substantially stronger. These conclusions do not authorize evidence deletion or implementation changes.

## F. Research opportunities and relation to performance

### F1. What was measured

The existing epsilon artifacts report median unprofiled lookup costs of 1.169474 ms for a 128-entry tree built in one transaction and 22.624072 ms for the same insertion order/topology built incrementally. Allocated bytes are 975,070 versus 30,640,429; allocations are 9,405 versus 97,391. These are existing measurements, not newly rerun benchmarks (`graph/bplus/benchmarks/2026-11-23-epsilon-profiles/README.md:L15-L37`; raw runs: `graph/bplus/benchmarks/2026-11-23-epsilon-profiles/reads.txt:L17-L25`).

The profile run records epsilon host/platform, test-binary SHA-256 hashes, commands, and timestamps in `graph/bplus/benchmarks/2026-11-23-epsilon-profiles/run.json:L1-L52`. Those artifacts are included in this investigation's source-state hash inventory. No fresh benchmark binary was built to assert byte-for-byte correspondence with the present source; the source explanations below are mechanisms in the audited tree, while timings remain evidence from the recorded run.

The paired lookup probes observe four context addresses in both 128-entry cases, for 1,000 lookups each. That is K₀, not K, H, B, or evidence-walk work (`graph/bplus/benchmarks/2026-11-23-epsilon-profiles/lookup-SingleTx-128/lookup.json:L1-L10`; `graph/bplus/benchmarks/2026-11-23-epsilon-profiles/lookup-Incremental-128/lookup.json:L1-L10`). Fixture construction flushes after every insertion only in Incremental; lookup makes a fresh context and aborts it after the read. The operation measures snapshot preparation and provisional observations, not successful read-only transaction certification (`graph/bplus/bench_test.go:L58-L124`).

The retained CPU/allocation profiles support history work as a major contributor. For Incremental-128, 91.68% of sampled allocated bytes are cumulatively below the descriptor, 93.14% below `transactionSnapshot.prepare`, 47.80% below `causalIndex.add`, and 37.38% below `bindKeyClosureFrom`; these stacks overlap and must not be added. Background marking accounts for 29.20% of sampled CPU (`graph/bplus/benchmarks/2026-11-23-epsilon-profiles/lookup-Incremental-128/alloc-space-cum.txt:L9-L34`; `graph/bplus/benchmarks/2026-11-23-epsilon-profiles/lookup-Incremental-128/cpu-cum.txt:L19-L29`). Allocation totals are cumulative bytes over a measurement interval, not retained live memory. CPU totals can exceed wall time because threads run concurrently.

### F2. Source-grounded mechanisms and competing explanations

| Observation | Algorithmic mechanism that can produce it | What is not established |
|---|---|---|
| Four observed addresses, expensive lookup | Descriptor starts `BeginTx`; preparation expands cross-key bind history, indexes ancestry, and repeats discovery for the historical view | K₀=4 does not prove only four histories or O(log entries) Engine work (`graph/bplus/tree.go:L179-L198`; `effects/transaction_snapshot.go:L261-L313`). |
| Same final topology, large history-dependent gap | Incremental construction creates many distinct bind envelopes/frontiers; one bulk transaction has a different envelope/evidence structure | Timing alone does not identify which of H, B, χ, revisits, or allocations drives the gap (`graph/bplus/bench_test.go:L100-L117`; `effects/context.go:L1376-L1473`). |
| Heavy `causalIndex.add` allocation | New per-call clock vectors and traversal frames; sequential candidate filtering can still require full index construction | Does not prove quadratic χ growth in this workload (`effects/causal_index.go:L72-L148`; `effects/snapshot.go:L2012-L2014`). |
| Expensive write preparation | Each `EmitGraph` reconstructs its observed descriptor and node state | Does not justify substituting the current descriptor or assuming all calls have identical evidence (`effects/graph.go:L126-L164`). |
| Five peers sometimes reduce preparation cost | With subscribers, commits emit proof snapshots; standalone bypasses that path | Not a causal estimate of certificate benefit: scheduling, compaction, and residency also differ (`effects/context.go:L1628-L1697`, `effects/context.go:L1711-L1714`). |
| Structural-operation Flush tails | Wider binds/effects and NACK ancestry ingestion trigger repeated closure work | Not simply more replication participants, and not a serial wall-time decomposition (`effects/effect.go:L1928-L2038`; `effects/frontier.go:L79-L221`). |

The existing structural traces keep the other-peer count at four while bound addresses vary from four to nine. Their largest split reports 224–226 unique NACK ancestry refs after SingleTx construction and 643–648 after Incremental. Flush-labelled CPU includes asynchronous graph publication started during `flushTx`; it cannot be equated to time blocked in validation (`graph/bplus/benchmarks/2026-11-23-epsilon-profiles/README.md:L127-L170`; `effects/context.go:L1361-L1369`; `effects/graph.go:L445-L454`).

This explains how the observed effects are possible without changing the B+ tree algorithm. It does not prove that all historical traversal is irrelevant or that a particular simplification gives a particular speedup. Two sizes, different history shapes, and a small benchmark sample do not identify an asymptotic exponent.

### F3. Discriminating experiments, without production changes

These are proposed research experiments, not implementation recommendations. Controlled test fixtures, read-only profile analysis, temporary overlays, or external instrumentation can perform them while preserving the production tree.

1. **Hold topology and values fixed; vary history dimensions independently.** Compare one long sequential bind chain, many concurrent branches, and a priority path with the same K₀ and payload sizes. Record H, E, B, χ, Q, D, and actual repeated visits. A long-chain cost with Q≈0 implicates preparation/ancestry; cost tracking Q implicates candidate comparison; χ tracking bytes implicates vector storage.
2. **Separate retained proof size from replay count.** Record unique proof-owner identities, total encounters, subjects/records per owner, and calls to `proofVerdicts`. Same owners repeatedly evaluated supports a computation-reuse opportunity; growing unique packages supports a retention/summary problem. Count nested shared ownership separately from wire bytes.
3. **Track read-stage boundaries.** Attribute live discovery, historical membership/contains, historical discovery, reconstruction, and descriptor decoding separately. Measure cold and resident histories, with identical frontiers and recorded evidence. This distinguishes repeated closure construction from fetch or decode costs. Do not assume a cache hit is zero work.
4. **Compare standalone and replicated evidence explicitly.** First inspect emitted binds, state snapshots, verdict snapshots, and proof subjects for identical operation traces. Then compare reconstruction on frozen captured fixtures with those exact histories. The existing one/five-peer timings cannot isolate network cost because histories differ.
5. **Resolve Flush tails with waits as well as CPU.** Collect goroutine/block/mutex traces and timestamps around required requests, priority-response waits, and synchronous NACK ingestion. Use the same structural ordinal and participant set. This discriminates request deadlines, local lock contention, asynchronous background CPU, and history-ingestion work.
6. **Test future-extension equivalence of summaries.** Enumerate small complete candidate graphs and compare full evaluation to predecessor-cone and proposed certificate summaries. Then generate valid Engine histories for surviving differences. Include a priority path, late competitor on another key, ordered connector below a snapshot, and an active historical view. A graph counterexample rejects a proposed theorem; a production defect requires valid publication/response outcomes too.
7. **Exercise membership coverage and visibility with full logs.** For each join/partition/departure schedule, record membership snapshots, subscriptions, both bootstrap rounds, emitted dependencies, all ACK/NACK results, horizon transitions, returned observations, and terminal outcomes. Test delayed higher-priority evidence past fallback without assuming the expected result. Only report a serializability violation after constructing the complete client history and excluding legal completions of ambiguous operations.

### F4. Ranking

Ranked first by potential asymptotic improvement; the proof-strength and risk columns deliberately prevent treating potential as a recommendation to implement.

| Rank | Research question | Conditional improvement | Mathematical status | Implementation risk if later pursued |
|---|---|---|---|---|
| 1 | Future-stable completed-history boundary, E8 | History-sized work to unresolved work plus boundary | Strongest benefit, weakest current equivalence evidence; universal extension theorem open | Very high: outcome finality, old readers, membership, recovery, compaction |
| 2 | Exact indexed candidate/predicate discovery, E2/E6 | Full closure/pair enumeration to relevant cone and actual matches | Cone theorem proved once graph known; discovery theorem only for restricted predicate languages | High: missed edges silently alter outcomes |
| 3 | Incrementally maintained ancestry/outcome derivations, E4/E5 | Repeated O(Hχ) indexing / O(B+D) replay toward changed-evidence work | Fixed-input equivalence proved; extension/invalidations can have global worst-case cost | High: out-of-order ingestion and reclamation |
| 4 | Reuse immutable certificate evaluation, E3 | R·Tcert to Tcert+consumer merge work | Pure-input theorem comparatively strong; owner/provenance and semantics conditions explicit | Moderate: stale cache scope, ownership, retained derived memory |
| 5 | Reuse equal historical/descriptor preparations, E7 | gT to T+g·validation when inputs truly shared | Conditional common-subexpression theorem; cheap validation not established | Moderate/high: unchanged local frontier can conceal changed cross-key evidence |
| 6 | Deduplicate history work across one response batch | Sum of repeated traversals toward union-of-needed-work size | Requires preserving per-key boundaries, failures, optional links, and publication ordering; current ingestion already shares within a call | Moderate/high: work scheduling affects completeness and visible frontiers |

If ranked by proof readiness instead, immutable certificate replay reuse is first. No row authorizes a code change; these are research obligations with conditions and counterexamples.

## G. Open questions

1. **Guarantee domain:** Which precise configurations, adapter behaviors, and membership transitions are covered by the intended serializable and strict-serializable contracts? Current causal writes explicitly have a different scope.
2. **Subscriber coverage:** What invariant proves the sampled subscriber union contains every necessary competing origin/witness during simultaneous bootstrap, joins, departures, and UnsafeMode operation?
3. **Certificate scope:** What theorem justifies suppressing cross-key expansion for a proven package when later competition is possible? Is the package a permanent outcome certificate or only a certificate for its explicit subject set?
4. **Proof construction completeness:** Can every required projected ordering path be found resident by `bindProofPath`, and are winner/defeated/used-predecessor subjects always sufficient to reproduce the response decision?
5. **Outcome stability:** Under what assumptions are exposed winners and retained LOST seeds irreversible? How do fallback promotion, backfill, and delayed higher-priority evidence preserve that invariant?
6. **Historical completeness:** Why does every lazy first access have enough evidence to extend the already exposed cut consistently, including frozen-key proof membership and newly discovered cross-key competitors?
7. **Predicate semantics:** Do all consumers record complete old/new row-membership effects, schema dependencies, and non-predicate reads when opting into refinement? What excludes partial evidence from granting a false exemption?
8. **Priority ties:** What enforces distinct arbitration hashes for competing binds given that the transaction counter is absent from the hash and clock samples need not be unique?
9. **Error contracts:** Why is tolerant missing-history behavior safe at each arbitration/prepublication caller, while strict historical/batch discovery rejects it? Which invariant reconciles those paths?
10. **Retention boundary:** Is the combination of common-snapshot witness, peer progress, active overlays, and proof ownership sufficient for every supported future validator, not merely current value reduction?
11. **Global serialization order:** What construction maps surviving key-projected constraints and application effect algebra to one transaction order, including predicate-exempt blind writes across multiple keys?
12. **Progress:** What fairness, delivery, bounded-churn, and evidence-retention assumptions give eventual successful commit or eventual definite resolution? Existing retry/timer code alone does not establish either.

These questions identify missing proofs or contract information. They are not twelve demonstrated defects. The fixed-input model and complexity bounds above provide a basis for resolving them without first changing the algorithms.
