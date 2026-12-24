# Frontier publication and subscription bootstrap

**Status, 24 December 2026.** Phases 1–4 are implemented against `9fa79c5`, which includes the
first-ACK reconciliation repair (`77fd5b7`). Phase 5 remains a proposal. Cold subscriptions still
use the checked bootstrap path. See the [separate observations](frontier-publication-observations.md)
for questions outside the publication work.

**The bind is the first publication of a transaction.** A context pins mutations and read observations
until publication or rollback. The ordinary subscription that lets a context access a key has its own
lifetime. Aborting a transaction can leave that subscription in place.

The longer-term goal is to let a cold subscriber begin serving a key after one round trip to a holder
when the holder can supply sufficient evidence. Keep this work inside the engine. Preserve the
zero-network warm path and existing safety, partial replication, retention and recovery guarantees.

## What changed in phases 1–4

- [Transaction publication](../effects/transaction_publication_test.go) checks preparation, rollback,
  concurrent writes and the first visible index change. For binds requiring a wait, the engine registers
  the horizon before the first projection. A separate two-engine test paused the origin just after the
  first index update. The first key named the bind while the second retained its previous frontier.
  An ordinary read still saw the prior absence in five runs. Moving only registration past the index
  updates in a temporary build exposed the pending value in all five runs. This checks the ordering
  required by [§6](../promises.md#im-about-to-tell-you-to-ignore-that).
- `OnLocalEffect` reports published local heads. A bind can still await its decision. `SetOnLocalMint`
  observes assigned IDs for diagnostics, including private records that may be discarded. CloudSync
  follows published heads and their dependencies.
- [Replay](../effects/frontier_replay_test.go) uses existing key-scoped creation ownership and
  the current published frontier. A borrowed record can still need its first publication. A failed
  acquisition cannot mark discovery complete. Notification, NACK and Cloud replay after eviction
  recovered the stored frontier in one graph read, with no additional reads on warm access.
- [Ordinary replies](../effects/remote_frontier_test.go) advertise surviving tips after closure.
  In the [four-peer test](../cluster/replication_reconcile_test.go), A learned two branches from late
  NACKs after B's ACK. With periodic anti-entropy disabled, B still had its previous frontier until it
  flushed to A. A's reply supplied both branches. No unsolicited fan-out was added.

### Closure measurement

Six alternating runs of [BenchmarkFrontierPublication](../effects/frontier_replay_bench_test.go)
on one CPU compared the working tree with `9fa79c5`. The baseline incorrectly restored the replayed
ancestor. These measurements describe work per replay. They say nothing about cold bootstrap RTTs.

| Chain depth | Median time | Pool lookups | Allocations | Allocated bytes | Expansions | Retained bytes |
|---|---|---|---|---|---|---|
| 1,024 | 4.577 → 1.050 µs | 6 → 1 | 22 → 7 | 1,464 → 368 | 0 → 0 | 0 → 0 |
| 4,096 | 4.376 → 1.034 µs | 6 → 1 | 22 → 7 | 1,464 → 368 | 0 → 0 | 0 → 0 |

Growing chains and forks continued to expand one vertex per arrival. At depth 1,024 both retained
664 bytes per arrival, and at 4,096 both retained 658 bytes. Fresh arrival timing varied across runs
without a statistically significant difference.

## What the frontier means

Use [promises.md](../promises.md) as the contract, especially §§5–10. The current protocol may
provide stronger guarantees than the contract requires. Keep these questions separate.

| Question                                                | Evidence to use                                                                                      |
|---------------------------------------------------------|------------------------------------------------------------------------------------------------------|
| Can I inspect this effect?                              | Acquisition and a pin covering its use                                                               |
| Which key is responsible for retaining this projection? | Key-scoped ownership, including the admission lifetime                                               |
| Should this arrival enter the published frontier?       | Its publication role and whether this key has already accounted for it                               |
| Can this reader use a published bind?                   | The reader's view, horizon and applicable verdict evidence                                           |
| Can this subscriber serve the key?                      | A sufficient local history for its obligations and coverage of the transition to ongoing replication |

A published bind can still be invisible, contested or ultimately lose. A subscriber can be ready
while another holder has an independent branch. A NACK advertises evidence. Certification determines
whether that evidence establishes competition.

## 1. Establish the transaction contract in tests

Start with two keys at known frontiers. Establish subscriptions before measuring so membership effects
are distinguishable from transaction effects. Pause a transaction after it reads one key and writes the
other, then again between preflight and bind publication. Exercise both an existing and an absent key.

- Another context must see the previous values and no independently published tentative tips through
  `ObserveInternal`, peer advertisements or ordinary replication. The writer must read its own writes.
- Fail a deferred subscription update on a later key after earlier work succeeded. Also force a late
  admission rejection and a bind preparation failure. Check all keys, subsequent writes, released pins
  and recovery. No unbound value or observation may become a frontier candidate. Check separately
  whether partially applied membership changes are permitted.
- Let a concurrent writer advance one key during the pause. A failed flush must preserve that advance.
  Restoring a saved frontier wholesale would discard it.
- Complete the bind in the successful control. Verify that readers respect visibility and that
  certification has the original read, absence and predicate evidence. Exercise both commit orders.

Review tests by the executions they distinguish.

| Existing test                                                                                                                                  | Action                                                                                                                       |
|------------------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------|
| [TestGetSnapshot_ExcludesPendingTxTips](../effects/emit_test.go)                                                                               | Replace the synthetic insertion of a completed transaction's tip into `pendingTxTips` with the paused execution above.       |
| [TestObservationsRemainCausalDependencies](../effects/observation_causality_test.go)                                                           | Separate compatibility with an already received standalone NOOP from requirements on new transactions.                       |
| [TestCompactionConsumesRemoteObservations](../effects/observation_causality_test.go)                                                           | Preserve the consumed-ancestor replay check using valid published history. Test legacy observation histories separately.     |
| [TestAdmissionHonorsReadBind](../effects/admission_test.go)                                                                                    | Keep the late competing read bind. Replace reliance on a pre-bind broadcast as the timing hook if that broadcast disappears. |
| [TestSSIWriteSkewOnAbsentKeys](../effects/ssi_absence_test.go), [TestSavepointRollbackPreventsWriteSkew](../effects/context_savepoint_test.go) | Keep the outcome assertions. Both competing transactions must never succeed in these executions.                             |
| [TestTransactionBatchRetainsReadObservations](../effects/transaction_batch_test.go)                                                            | Preserve evidence recovery, including a subscriber that starts serving a second projection later.                            |

Retire an implementation-specific assertion only after its intended guarantee has coverage.
Record existing branch failures separately. Do not waive a replay failure because its fixture also
tests an obsolete publication sequence.

## 2. Publish the bind directly

At baseline [flushTxWithProtection](../effects/context.go) replaced each observed frontier with the
transaction's last effect before constructing the bind. The new transition for one key is

| Moment                           | Published tips | Privately held evidence                            |
|----------------------------------|----------------|----------------------------------------------------|
| Observe A                        | A              | Frozen frontier A                                  |
| Stage transaction T              | A              | T depends on A, with read and write records pinned |
| Independent admissible Y arrives | A, Y           | T still names A                                    |
| Publish bind B                   | B, Y           | B names T as its new tip and A as consumed         |
| Fail before B instead            | A, Y           | Release T when no remaining obligation needs it    |

The example assumes Y survives validation and is independent of A. Revalidate each actual arrival.
Never remove a tip just because it appeared during preparation.

1. Preserve the exact observed dependencies, read markers, savepoints and tentative chain in the
   context. Audit [ownership transfer](../effects/context_history.go), mint hooks, cloud outbox,
   persistence and recovery. A record becoming available for acquisition must not advertise it as a tip.
2. Complete fallible preparation before publishing. [changePeer](../effects/subscribers.go) attaches
   peer state to an indexed leaf. Check deferred membership changes and freeze the correct subscriber set
   without relying on a tentative index update. Define cleanup on every pre-publication error.
3. Preserve both [admission checks](../effects/txn.go). Local predicate comparison already starts at
   the proposed `newTip`. Revalidate changed frontiers outside the node lock and retain the existing
   coherent publication check, bind installation and pending priority registration. Publish B against
   the exact consumed tips on each key. Keep all unconsumed branches.
4. Verify visibility ordering independently. The baseline indexed B before
   `horizon.Add`, while [HorizonSet.Empty](../effects/horizon.go) assumes prior registration.
   Pause a reader in that interval. Where invisibility is required, establish it before the first
   projection becomes reachable. Keep post-publication abort and ambiguity distinct from preparation failure.
5. Follow [batched receipt](../effects/transaction_batch.go) for new traffic. Check legacy individual
   notifications, NACK ingestion, ancestry, cloud and restart paths. An interrupted batch must leave
   no published transaction. Keep previously issued observation dependencies readable. Seeing a
   reader's NOOP never proves its later bind was observed.

**Exit check.** Demonstrate admission, priority responses, write skew prevention and visibility with
no independent publication of new transactional mutations or NOOPs. Audit every `pendingTxTips` and
`resolveTipDeps` consumer, including [historical retention](../effects/history_watermark.go).
Delete only responsibilities made redundant. Keep `pendingTxns` for published bind decisions.
No new serialization is proposed. Apply the [concurrency rules](../AGENTS.md) to any change in ordering.

## 3. Decide whether an arrival is a frontier candidate

Reproduce the ordered remote case in [TestBackfillFrontierDeliveryOrder](../effects/backfill_frontier_test.go).

```sh
go test ./effects -run '^TestBackfillFrontierDeliveryOrder$/^remote=true$/^order=\[0_1_2_3\]$' -count=1
```

With edges 1 → 2 → 4 and 1 → 3, publishing 4 consumes 2 and leaves {3, 4}. Replaying 4, 3,
then 2 produced {2, 3, 4} at baseline. The trace showed 2 resident, owned and explored. The walk marked it
live before skipping expansion of 4. The dependency survives in 4. The previous walk's consumption
flag disappears when the operation releases its work.

First trace why each path supplies a candidate. A duplicate may still need a pin, ownership, a wakeup
for a waiting fetch or a reply. Apply the same publication rule to ordinary receipt and delayed NACKs.
Test whether existing admission evidence suffices before adding state. Challenge any shortcut with
cache-only history, a rejected publication, simultaneous first deliveries, a lost CAS, a shared bind
owned on only one key, eviction and readmission. For a resident nontransactional effect, can this
delivery be the only operation responsible for introducing it or a descendant into the frontier?
Check what happens if another ingestion fails. A stale decision must not carry across a change of admission.

Keep `explored` for dependency discovery. Compare with `62406da` only if additional evidence is needed.
Its key-scoped reverse links could prove some consumption relationships. A missing link proves nothing.
Commit `4308678` removed those links and the closed-frontier cache. The ordered replay passed before
that commit and failed afterward. In [the incremental test](../effects/frontier_parent_test.go),
1,024 arrivals went from 2,047 expansions with the old cache disabled to 1,024.

**Exit check.** Replaying any consumed ancestor preserves the frontier. A genuine sibling survives.
A first publication of previously fetched history still succeeds. Measure expansions, pool lookups,
allocations and retained bytes on growing chains, deep replays and forks. A linear reverse scan on
each replay would hide the cost from expansion counts.

## 4. Use closure's result for ordinary replication

[HandleRemote](../effects/effect.go) previously compared incoming dependencies with the prior tips.
Given {K, Y}, an incoming W consuming K passes that check and the sender never learns Y.
Return the published live tips and completion status from [closure](../effects/frontier.go).
For ordinary effects advertise available survivors other than the incoming effect, including on a
duplicate that required no publication. Use the validated current frontier in that case.

| Receiver after processing W     | Reply evidence |
|---------------------------------|----------------|
| {W}                             | ACK            |
| {W, Y}                          | Advertise Y    |
| {Z}, where Z already consumed W | Advertise Z    |

Keep incomplete closure distinct from both competition and successful checked ingestion. Preserve
explicit refusal, authoritative availability checks, canonical addresses and the coordinated multi-key
bind response. Individually correct per-key results cannot replace that coordinated observation.

Keep [first-ACK reconciliation](../cluster/replication_reconcile_test.go) independent of caller completion.
With periodic anti-entropy disabled, test A learning Y through a late NACK and C subsequently flushing W.
Also test a quiescent C. Document which event propagates Y and what progress is promised without further
traffic. Audit duplicate hydration and authority checks only after identifying the invariant each protects.

## 5. Try one-holder bootstrap

Preserve [the existing checked path](../effects/snapshot.go) as the fallback. The proposed fast path is

1. C establishes local responsibility, registers its waiter and sends one selected holder A a
   subscription effect S requesting compaction.
2. A incorporates S and materializes a snapshot K over the exact frontier it used. It replicates K
   through ordinary ingestion to interested subscribers, including C. Concurrent arrivals remain live.
3. C correlates K with S, merges any concurrent local arrivals and completes readiness when it can
   serve the required view and account for the transition to ongoing delivery.

Prove three properties before enabling this path.

- **Closure.** A fresh state snapshot currently has ordinary dependencies. Establish what permits C
  to stop acquisition there. Include unresolved binds, verdicts, bypassing branches, older active views
  and cross-key evidence. C's sufficient starting point grants A no extra reclamation rights.
- **Membership.** Existing holders must learn C through ordinary ingestion. Preserve concurrent joins,
  departures and later unsubscriptions under replay. Check the subscriber sets frozen by subsequent binds.
- **Handoff coverage.** Account for changes during the transition from the captured history to
  ongoing replication, as required by [promises.md](../promises.md) §9. Identify what covers each
  change even if C never writes.

Test two executions separately before combining them.

1. **Subscription handoff.** Start with A and B in agreement. Schedule a write at A just after
   A captures K and delay delivery to C. Show how the write reaches C or remains covered by a
   recovery obligation. If K omits the write and ongoing replication takes no responsibility for
   it because C joined between the two steps, the handoff has a gap. Repeat around capture and
   membership propagation at each holder, including simultaneous subscribers choosing different holders.
2. **Independent branch.** Give B a branch Y unknown to A before C subscribes. Complete the handoff
   without concurrent writes. Absence of Y from K alone says nothing about handoff coverage. Check
   whether C can serve the promised view with A's evidence, then trace how ordinary reconciliation
   discovers Y. C can become ready before all holders converge.

Combine the cases by delivering Y to A during the handoff. Check how A accounts for that arrival
separately from whether A had to discover Y before capturing K.

Test absent keys, unavailable or mistaken holders, interrupted transfers, retries, restart and concurrent
waiters. SafeMode currently refuses bootstrap when a potentially authoritative holder is unaccounted
for. Before relaxing that refusal, show that the proposed readiness rule satisfies Swytch's existing
promises even if the missing holder has an independent branch. Exercise UnsafeMode separately.
Avoid duplicate full transfers, unbounded buffering and compulsory compaction of empty graphs.
If one response cannot distinguish two histories requiring different answers, record the execution
and try overlapping acquisition with the second probe.

## Measurement and stopping criteria

The motivating three-member UnsafeMode traversal reported 690 cold graphs, 2,760 probes and 690
ancestry fetches. At 20 ms simulated RTT those calls accounted for 46.22 of 47.24 seconds.
Use those figures as the baseline for comparison.

Run each stage independently with focused regressions and the race detector. Use real QUIC peers with
controlled latency for the final comparison. Vary RTT while holding graph shape and size fixed. Measure
individual cold-key readiness latency and its slope against RTT separately from throughput. Report
percentiles, requests, bytes per holder, ancestry fetches, graph reads, compaction work and fallback
frequency. Repeat warm reads and require zero subscription or ancestry traffic. Report any safety-mode
or workload limits alongside the latency result.
