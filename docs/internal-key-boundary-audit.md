# Internal-key boundary audit

Audited 2026-11-23 at HEAD `cf1220fee7c9ef99e71545077689a8705eb4cc3d`, including the existing uncommitted graph implementation. No engine behavior was changed for this audit. Diagnostic tests were injected through a Go overlay in `/tmp`; existing worktree changes were preserved.

**Conclusion: the implementation violates the agreed opaque-key invariant in several generic engine paths.** The five-peer discovery failure is consistent with subscription creation and readiness being redirected to the graph's main key. It does not establish a need for graph-specific discovery or readiness machinery.

The boundary is: construct an address once; normalize legacy transport and application input at their boundaries; thereafter carry the complete canonical address unchanged. Application scans remain logical-only. Graph predicate routing may explicitly inspect the descriptor and the observed subscription directory. That exception does not make a subscription to the main key a subscription to every internal address beneath it.

**1. Subscription identity and readiness collapse onto the main key — demonstrated.**

`effects/key_address.go:67` implements `subscription(key)` as `subscriptions.Load(ownerKey(key))`. `effects/snapshot.go:853` first consults that lookup, then constructs a new subscription using `retainKey(ownerKey(key))` and `logicalAddress(ownedName)` at lines 865–866. The emitted subscription and indexed frontier belong to the main key, not the requested internal address.

Consequently, an existing ready subscription to the main key satisfies a read of an internal address without discovering that address. Two internal siblings also share readiness. The paired probe passes for two logical keys and fails for two internal keys: the requested internal address has no subscription frontier, and its sibling appears subscribed.

Related violations:

- `effects/snapshot.go:688` reconstructs the bootstrap address from `logicalAddress(string(notify.GetKey()))`, which cannot preserve an internal wire address.
- `effects/memory.go:135` skips subscription teardown when `wireKey(key) == key`, explicitly assuming internal leaves do not own subscriptions.
- `effects/snapshot.go:965` and `effects/effect.go:2453` key bootstrap collectors by projected wire identity; see finding 7 for its ambiguity.

The real five-peer reproduction, `cluster/graph_discovery_test.go:15`, subscribes all peers to the main key, creates an internal node on one peer, then registers region predicates on the other four. Region registration correctly does not bootstrap the existing node. Explicit `GetSnapshotInternal(address)` subsequently returns nil state and no tips on all four readers, despite the writer holding the node. The node happens to be named `root`; it is distinct from the graph's main key.

**2. Subscriber sets and coordination use the main key's leaf — demonstrated.**

`subscriberAddress` in `effects/key_address.go:96` preserves logical canonical addresses but translates internal addresses to the main key's logical address. It is used by:

- `effects/subscribers.go:87`: adding peer subscribers;
- `effects/subscribers.go:138`: snapshot subscriber stamps;
- `effects/subscribers.go:178`: `PeerSubscribersInternal`;
- `effects/subscribers.go:211`: ordinary transaction participant collection;
- `effects/ancestry.go:76`: candidate holders for ancestry fetches.

Removal at `effects/subscribers.go:114` uses the exact supplied address, making add and remove asymmetric. In the probe, peer 2 subscribes to A and peer 3 to B. Both internal keys report `[2,3]`; removing peer 2 from A has no effect. A transaction touching only A coordinates with both peers, and A's snapshot stamps both subscribers. Logical controls preserve independent sets.

Membership pruning still exists, but it prunes the wrong underlying set. History boundaries also consume `PeerSubscribersInternal`, inheriting the alias. Complete cross-key transaction evidence remains necessary; this finding concerns selecting participants, not removing evidence from a transaction.

**3. Admission against the main key leaks into ownership and frontier installation — demonstrated predicate error, downstream impact traced in source.**

`effects/effect.go:72` defines `isServed` using `subscriptionName`, which extracts the main logical key. Subscribing to A therefore makes `isServed(B)` true for an unsubscribed sibling B. That differential check fails only for internal addresses.

This predicate controls retained ownership in `putIngested` (`effects/effect.go:86`) and cross-key frontier installation (`effects/frontier.go:98`). The aliased `subscription` lookup also controls remote-bind indexing at `effects/effect.go:1217,1231`, backfill at `1523,1536`, associated-frontier reconstruction at `effects/snapshot.go:292`, and NACK recovery at `effects/effect.go:2022`.

Checking the main-key subscription can be legitimate at the explicit graph admission boundary. Reusing that check as proof of an independently subscribed, current internal value is the violation. Fetching another key's causal evidence does not by itself grant live ownership of that key. The probe checks the ownership predicate; it is not a full eviction/refcount corruption reproduction.

**4. Generic operations infer graph semantics from a namespace — demonstrated for ordinary observations.**

`effects/graph.go:465` defines every nonlogical namespace as a graph address. `graphRouteForTips` at line 487 extracts the main key and interprets cross-key dependencies as descriptor observations. It does not require the reconstructed descriptor to have GRAPH type before reading its predicate directory.

Generic callers include ordinary NOOP emission (`effects/context.go:771`), compaction (`effects/context.go:328`), and locally minted verdict effects (`effects/effect.go:713`). These paths know that an address is internal and infer publication policy from that fact.

The probe writes an ordinary internal scalar with a cross-key dependency on an ordinary main-key scalar: no GRAPH collection, regions, or predicates. An ordinary NOOP then acquires an empty graph route and excludes its actual subscriber. The logical control retains that subscriber.

Historical predicate selection inside explicit `EmitGraph` is appropriate. Reinterpreting arbitrary internal keys as graphs inside generic observation, compaction, or verdict paths is not. The passing standalone compaction test below does not exercise this dependency-triggered branch. This audit also does not claim compaction should broadcast a new application write.

**5. Ordinary internal publications skip history accounting — demonstrated.**

`effects/history_watermark.go:117` skips every address classified by `isGraphAddress`, assuming another path records its selected recipients. A plain internal-key `Context.Emit` does broadcast, but records no history sent. Its logical control records the effect for peer 2.

The graph-specific repair at `effects/context.go:1575` and explicit graph publication accounting do not cover ordinary internal-key operations. Recipient accounting must reflect actual publication without inferring a collection algorithm from an address namespace.

**6. Safety rules and discovery filters inherit main-key meaning — safety demonstrated; filter coupling traced in source.**

`effects/effect.go:788` replaces the address with `ownerKey(key)` before matching safety rules. With default Safe mode and an Unsafe rule for `main`, a distinct internal key beneath `main` receives Unsafe mode. This is an unrequested inheritance policy.

`effects/keyfilter.go:234` probes both wire identity and decoded main-key identity. A main-key filter hit can therefore make unrelated internal nodes appear potentially present. This is conservative, so the audit does not claim that this positive alone loses data. It does couple discovery/fan-out to an owner relationship that generic filtering should not interpret. The holder selection in finding 2 reinforces the same coupling.

**7. A lossy wire projection is reused as authoritative identity — NACK and cloud collisions demonstrated.**

Let `I = keytrie.InternalKey("main", "a")` and `L = keytrie.LogicalAddress(I)`. L represents an application key whose literal bytes happen to equal an internal address. These are distinct canonical keys, and the application API correctly treats those bytes as ordinary application input. However, `WireKey(I) == WireKey(L)`.

- `effects/key_address.go:72` resolves NACK names through this projection. A mixed bind containing I and L can resolve a NACK for L to I through the envelope match at line 81. The overlay test reproduces the wrong address.
- `cluster/cloud_outbox.go:136` indexes `pendingKeys` by `Effect.Key`. Enqueuing the two distinct keys produces one pending entry.
- `cluster/cloud_read.go:80,85,222` uses projected names for cloud frontiers and pending lookup; `CloudKeyName` in `cluster/cloud_secrets.go:104` hashes that same identity. The two keys have identical cloud frontier names.
- Retirement at `cluster/cloud_outbox.go:325` can then unpin using the last upload's canonical address although the shared entry was pinned for another address. This is a source-level ownership risk; refcount damage was not tested.
- Bootstrap collectors (`effects/snapshot.go:965`, `effects/effect.go:2453`) and conflict indexes (`effects/conflicts.go:241`) also reuse projected names as identity. Their collision follows from the representation; separate end-to-end reproductions were not run.

Projection for an application-facing label or legacy wire field is a legitimate boundary operation. The projected value cannot substitute for canonical identity inside authoritative maps. Existing logical cloud names must remain backwards compatible; this finding does not authorize a new naming domain or prefix migration.

**Executed checks and limits.**

The overlay contains 12 top-level probes: 10 fail and 2 pass. Nine probes compare logical and internal cases; all nine logical controls pass. The remaining three probe safety inheritance, mixed-bind NACK ambiguity, and cloud ambiguity directly.

| Behavior | Logical control | Internal case | What the result establishes |
|---|---|---|---|
| Independent subscription creation/readiness | Pass | Fail | Subscription identity is translated |
| Independent subscribers and unsubscribe | Pass | Fail | Add/read/remove do not share the same identity |
| Transaction participant selection | Pass | Fail | Unrelated sibling subscribers enter coordination |
| Snapshot subscriber set | Pass | Fail | Compaction metadata inherits the alias |
| Ownership predicate for an unsubscribed sibling | Pass | Fail | Main-key admission is reused as ownership |
| Ordinary publication history | Pass | Fail | Internal publication skips sent-history accounting |
| Ordinary NOOP with a cross-key dependency | Pass | Fail | Namespace alone introduces graph routing |
| MVCC repeatable read and stale-write rejection | Pass | Pass | Already-resident standalone values preserve these guarantees |
| Compaction preserves a standalone value | Pass | Pass | Value reconstruction works in this limited case |

The existing `effects` and `keytrie` suites pass. Real transport tests `TestInternalAddressTransactionFetch` and `TestInternalAddressCloudReconcileAndPin` pass. `TestGraphNodeDiscoveryFivePeers` fails on all four readers.

These transport passes do not demonstrate independent internal subscriptions. The existing `TestInternalAddressUnsubscribePreservesOwner` at `effects/key_address_test.go:286` checks preservation of the main-key subscription and explicitly expects a main-key filter hit to qualify an internal node. It does not test independent internal readiness. More precisely than saying it proves subscription sharing, it protects owner-oriented behavior while leaving the required independence untested.

The MVCC and compaction passes concern already-resident standalone values. They do not prove cold distributed snapshot correctness, correct predicated compaction, complete transaction validation across independently subscribed regions, or eviction/rehydration correctness. It would be incorrect to report that all requested engine paths now operate opaquely.

Reproduction commands, from the repository root:

```sh
rtk proxy env GOCACHE=/tmp/engine-causal-trees-go-cache go test -overlay /tmp/engine-boundary-audit-overlay.json ./effects ./cluster -run '^TestBoundaryAudit' -v -count=1 -timeout 90s
rtk proxy env GOCACHE=/tmp/engine-causal-trees-go-cache go test ./effects ./keytrie -timeout 120s
rtk proxy env GOCACHE=/tmp/engine-causal-trees-go-cache go test ./cluster -run '^(TestInternalAddress.*|TestGraphNodeDiscoveryFivePeers)$' -v -count=1 -timeout 90s
```

Session-local evidence: `/tmp/engine-boundary-audit-effects_test.go`, `/tmp/engine-boundary-audit-cluster_test.go`, `/tmp/engine-boundary-audit-overlay.json`, `/tmp/engine-boundary-audit-probes.log`, `/tmp/engine-boundary-audit-existing.log`, and `/tmp/engine-boundary-audit-network.log`. The overlay uses existing package test helpers. These paths are temporary, not checked-in regression coverage.

**Boundary inventory and legitimate exceptions.**

The scan covered non-generated production Go and protobuf source. The inventory below records 144 helper declaration/call/classification sites; that count is not a count of violations. Related downstream and inline sites are identified separately here and in the findings.

- `keytrie/address.go`: address construction, framing, and component views are boundary helpers. Their existence is valid; caller purpose determines whether decoding violates the architecture.
- `keytrie/logical.go`: existing logical API adapters, logical-only scans/counts, logical eviction-hook adapter, and key-allocation ownership preserve application behavior. Engine eviction uses `SetEvictHooksInternal`, which passes complete addresses. This audit does not propose graph policy in storage.
- `effects/key_address.go:38`, `effects/vertexpool.go:294`, and `effects/wire.go:45`: legacy envelope normalization and serialization are transport boundaries. The inline namespace test at `wire.go:49` chooses legacy logical-only bind encoding.
- `effects/context.go:1500`: choosing a bind envelope by namespace is transport compatibility policy placed in the generic transaction builder. Flagged as boundary leakage; it does not show that transaction validation itself needs graph awareness.
- `effects/graph.go:73,264,330`: explicit graph emission, region-directory updates, and GRAPH directory membership pruning belong to the graph boundary. Routing must use the observed descriptor frontier and current ordinary subscription/membership constraints. Region registration does not imply a region bootstrap.
- `cluster/cloud_outbox.go:153,334`: choosing an internal pin API when an envelope supplies IKey is API/transport adaptation. The separate pending-map identity collision is the violation.
- `effects/effect.go:1010,1452`: treating a notification's wire key as logical affects the pre-fetch hint. This audit flags loss of identity context there; it does not claim the fetched effect is stored under that guessed address.
- `effects/effect.go:650` falls back to a legacy cloud-reader API using a projected name; `effects/snapshot.go:727` projects for `MayHold`. Compatibility adapters cannot establish namespace-distinct lookup. The built-in `CloudTipsInternal` still has finding 7's collision.
- `effects/memory_governor.go:44`: system-key eviction policy examines a projected name. This is engine policy rather than storage graph policy; it is still an interior projection to review, not evidence of a graph-specific eviction failure.
- Canonical IKey propagation, cloning, string conversion, exact comparisons, maps keyed by the address, and ordinary causal references are not violations. In particular, `effectHasAddress`, `effects/dag.go:614`, `effects/txn.go:136,654`, `effects/snapshot.go:2219`, `effects/transaction_snapshot.go:156,204`, `effects/predicate.go:91`, and `effects/durability.go:292` carry or compare opaque identity.
- Application-facing callbacks and conflict display names may project keys. Using those displayed names again as authoritative internal identities is a separate issue, as demonstrated for conflict indexing and cloud storage.

Before resuming the B+ tree, the acceptance condition is independent canonical identity through subscription creation/readiness/teardown, ownership, discovery, subscribers, transaction coordination, history accounting, and snapshots. Explicit graph routing must remain explicit; arbitrary internal values must not acquire graph behavior. Distinct binary application/internal identities must remain distinct across transport and persistence while preserving existing logical cloud names. Cold five-peer discovery and complete mixed-key transaction proof need to pass alongside the paired generic-operation checks.

The implementation repair is deliberately not part of this audit. No B+ tree work or production fix was performed.


**Enumerated helper sites (144).**

| Source site | Classification | Expression |
|---|---|---|
| `cluster/cloud_read.go:74` | Application/API adapter | `return cs.CloudTipsInternal(ctx, keytrie.LogicalAddress(key))` |
| `cluster/cloud_read.go:80` | Lossy projection used for identity (finding 7) | `name := CloudKeyName(cs.keyNameKey, []byte(keytrie.WireKey(key)))` |
| `cluster/cloud_read.go:85` | Lossy projection used for identity (finding 7) | `tips := cs.pendingTipsFor(keytrie.WireKey(key))` |
| `cluster/cloud_read.go:142` | Application/API adapter | `cs.markPendingInternal(keytrie.LogicalAddress(key))` |
| `cluster/cloud_read.go:222` | Lossy projection used for identity (finding 7) | `name := CloudKeyName(cs.keyNameKey, []byte(keytrie.WireKey(key)))` |
| `effects/ancestry.go:26` | Application/API adapter | `p.VisitAncestryInternal(logicalAddress(key), root, visit)` |
| `effects/ancestry.go:76` | Owner identity substitution (findings 1–3) | `if leaf := e.index.LoadDataInternal(subscriberAddress(key)); leaf != nil {` |
| `effects/ancestry.go:103` | Transport filter projection; not namespace-distinct | `return found && e.peerKeyFilters[i].hasBulk && !e.peerKeyFilters[i].maybeContains(wireKey(key))` |
| `effects/conflicts.go:197` | Application-facing conflict document label | `state := conflictKey{Key: bytes.Clone(keytrie.WireKeyBytes(kb.GetKey()))}` |
| `effects/conflicts.go:241` | Lossy projection used for identity (finding 7) | `key := string(keytrie.WireKeyBytes(kb.GetKey()))` |
| `effects/context.go:205` | Application/API adapter | `out = append(out, wireKey(k))` |
| `effects/context.go:236` | Application/API adapter | `return c.GetSnapshotInternal(logicalAddress(key))` |
| `effects/context.go:372` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(key)), IKey: []byte(key),` |
| `effects/context.go:457` | Application/API adapter | `internalKeys[i] = logicalAddress(key)` |
| `effects/context.go:547` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(key)), IKey: []byte(key),` |
| `effects/context.go:572` | Application/API adapter | `return c.WatchInternal(logicalAddress(key))` |
| `effects/context.go:604` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(key)), IKey: []byte(key),` |
| `effects/context.go:723` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(key)), IKey: []byte(key),` |
| `effects/context.go:771` | Graph inference inside generic operation (findings 4–5) | `if eff.GetNoop() != nil && isGraphAddress(string(eff.GetIKey())) {` |
| `effects/context.go:1157` | Exact comparison with a constructed system address | `if key == logicalAddress(FlushKey) {` |
| `effects/context.go:1277` | Application/API adapter | `c.engine.OnKeyDataAdded(wireKey(key))` |
| `effects/context.go:1282` | Application/API adapter | `c.engine.OnKeyDeleted(wireKey(key))` |
| `effects/context.go:1500` | Transport compatibility policy in generic builder | `if len(keytrie.WireKeyBytes(kb.GetKey())) == len(kb.GetKey()) {` |
| `effects/context.go:1510` | Wire envelope projection; retain canonical identity | `Key: bytes.Clone(keytrie.WireKeyBytes(canonicalKey)), IKey: canonicalKey,` |
| `effects/context.go:1575` | Graph inference inside generic operation (findings 4–5) | `if isGraphAddress(string(bindEff.GetIKey())) {` |
| `effects/context.go:1817` | Application/API adapter | `c.engine.OnKeyDataAdded(wireKey(key))` |
| `effects/context.go:1822` | Application/API adapter | `c.engine.OnKeyDeleted(wireKey(key))` |
| `effects/context.go:1848` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(key)), IKey: []byte(key),` |
| `effects/effect.go:73` | Owner identity substitution (findings 1–3) | `_, sub := e.subscriptions.Load(string(subscriptionName(key)))` |
| `effects/effect.go:624` | Application/API adapter | `return normalizeCloudTipCandidates(logicalAddress(key), candidates, localRoots, load)` |
| `effects/effect.go:650` | Compatibility fallback; loses namespace context | `return e.cloudReader.CloudTips(ctx, wireKey(key))` |
| `effects/effect.go:682` | Application/API adapter | `return e.InstallCloudTipsInternal(logicalAddress(key), tips, sidecar)` |
| `effects/effect.go:788` | Main-key policy/filter inheritance (finding 6) | `key = ownerKey(key)` |
| `effects/effect.go:901` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(key)), IKey: []byte(key),` |
| `effects/effect.go:1010` | Pre-fetch hint loses namespace context | `effectData, err = e.broadcaster.FetchFromAny(notify.GetOrigin(), e.fetchHint(logicalAddress(string(notify.GetKey()))))` |
| `effects/effect.go:1134` | Exact comparison with a constructed system address | `if !authoritative && key == logicalAddress(FlushKey) {` |
| `effects/effect.go:1180` | Exact comparison with a constructed system address | `if string(eff.GetIKey()) == logicalAddress(FlushKey) {` |
| `effects/effect.go:1373` | Application/API adapter | `e.OnKeyDataAdded(string(keytrie.WireKeyBytes(kb.GetKey())))` |
| `effects/effect.go:1386` | Application/API adapter | `e.OnKeyDataAdded(wireKey(key))` |
| `effects/effect.go:1391` | Application/API adapter | `e.OnKeyDeleted(wireKey(key))` |
| `effects/effect.go:1398` | Application/API adapter | `e.OnKeyDataAdded(wireKey(key))` |
| `effects/effect.go:1452` | Pre-fetch hint loses namespace context | `effectData, err = e.broadcaster.FetchFromAny(notify.GetOrigin(), e.fetchHint(logicalAddress(string(notify.GetKey()))))` |
| `effects/effect.go:1776` | Wire envelope projection; retain canonical identity | `Key:         []byte(wireKey(key)),` |
| `effects/effect.go:1823` | Wire envelope projection; retain canonical identity | `Key:          bytes.Clone(keytrie.WireKeyBytes(kb.GetKey())),` |
| `effects/effect.go:2244` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(key)), IKey: []byte(key),` |
| `effects/effect.go:2429` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(key)), IKey: []byte(key),` |
| `effects/effect.go:2453` | Lossy projection used for identity (finding 7) | `e.pendingBootstraps.Store(wireKey(key), collector)` |
| `effects/effect.go:2454` | Lossy projection used for identity (finding 7) | `defer e.pendingBootstraps.Delete(wireKey(key))` |
| `effects/graph.go:83` | Explicit graph boundary | `if !isGraphAddress(key) &#124;&#124; ownerKey(key) != deps.Key {` |
| `effects/graph.go:91` | Explicit graph boundary | `descriptor := logicalAddress(deps.Key)` |
| `effects/graph.go:465` | Graph inference inside generic operation (findings 4–5) | `func isGraphAddress(key string) bool { return len(key) > 0 && key[0] != keytrie.LogicalKeyPrefix[0] }` |
| `effects/graph.go:488` | Graph inference inside generic operation (findings 4–5) | `if !isGraphAddress(key) {` |
| `effects/graph.go:492` | Graph inference inside generic operation (findings 4–5) | `descriptor := subscriberAddress(key)` |
| `effects/history_watermark.go:117` | Graph inference inside generic operation (findings 4–5) | `if isGraphAddress(string(key)) {` |
| `effects/horizon.go:271` | Application/API adapter | `h.engine.OnKeyDataAdded(wireKey(k))` |
| `effects/key_address.go:40` | Legacy normalization/ingress validation | `eff.IKey = keytrie.LogicalAddressBytes(eff.GetKey())` |
| `effects/key_address.go:42` | Legacy normalization/ingress validation | `kb.Key = keytrie.LogicalAddressBytes(kb.GetKey())` |
| `effects/key_address.go:48` | Legacy normalization/ingress validation | `if keytrie.LogicalKey(eff.GetIKey()) == nil {` |
| `effects/key_address.go:52` | Legacy normalization/ingress validation | `if !bytes.Equal(eff.GetKey(), keytrie.WireKeyBytes(eff.GetIKey())) {` |
| `effects/key_address.go:61` | Owner identity substitution (findings 1–3) | `func subscriptionName(key []byte) []byte { return keytrie.LogicalKey(key) }` |
| `effects/key_address.go:63` | Address helper; audit callers separately | `func logicalAddress(key string) string { return keytrie.LogicalAddress(key) }` |
| `effects/key_address.go:64` | Address helper; audit callers separately | `func wireKey(key string) string        { return keytrie.WireKey(key) }` |
| `effects/key_address.go:65` | Address helper; audit callers separately | `func ownerKey(key string) string       { return keytrie.LogicalKeyString(key) }` |
| `effects/key_address.go:68` | Owner identity substitution (findings 1–3) | `return e.subscriptions.Load(ownerKey(key))` |
| `effects/key_address.go:86` | Lossy projection used for identity (finding 7) | `if bytes.Equal(keytrie.WireKeyBytes(kb.GetKey()), nack.GetKey()) {` |
| `effects/key_address.go:93` | Lossy projection used for identity (finding 7) | `return logicalAddress(key)` |
| `effects/key_address.go:96` | Owner identity substitution (findings 1–3) | `func subscriberAddress(key string) string {` |
| `effects/key_address.go:97` | Owner identity substitution (findings 1–3) | `if len(key) > 0 && key[0] == keytrie.LogicalKeyPrefix[0] {` |
| `effects/key_address.go:101` | Owner identity substitution (findings 1–3) | `return logicalAddress(ownerKey(key))` |
| `effects/keyfilter.go:71` | Transport filter projection; not namespace-distinct | `key = wireKey(key)` |
| `effects/keyfilter.go:109` | Transport filter projection; not namespace-distinct | `key = wireKey(key)` |
| `effects/keyfilter.go:234` | Main-key policy/filter inheritance (finding 6) | `owner := ownerKey(key)` |
| `effects/keyfilter.go:235` | Transport filter projection; not namespace-distinct | `key = wireKey(key)` |
| `effects/memory.go:136` | Owner identity substitution (findings 1–3) | `name := wireKey(key)` |
| `effects/memory_governor.go:44` | Engine eviction policy uses projected identity | `func(key string) bool { return !isSystemKey([]byte(wireKey(key))) },` |
| `effects/safety_config.go:159` | Application/API adapter | `return e.modeForKey(logicalAddress(key))` |
| `effects/safety_config.go:165` | Application/API adapter | `return e.ensureSubscribedBlocking(logicalAddress(key))` |
| `effects/safety_config.go:184` | Application/API adapter | `(*hook)(wireKey(key))` |
| `effects/serialization.go:140` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(key)), IKey: []byte(key),` |
| `effects/serialization.go:162` | Application/API adapter | `return e.CheckSerializationLeaderInternal(logicalAddress(key))` |
| `effects/serialization.go:185` | Application/API adapter | `e.RecordSerializationActivityInternal(logicalAddress(key))` |
| `effects/snapshot.go:570` | Application/API adapter | `return e.GetSnapshotInternal(logicalAddress(key))` |
| `effects/snapshot.go:688` | Readiness address reconstructed as logical (finding 1) | `return e.bootstrapSubscription(logicalAddress(string(notify.GetKey())), existing, notify, unsafe)` |
| `effects/snapshot.go:727` | Compatibility fallback; loses namespace context | `if e.cloudReader != nil && e.cloudReader.MayHold(wireKey(key)) {` |
| `effects/snapshot.go:865` | Owner identity substitution (findings 1–3) | `ownedName := e.retainKey(ownerKey(key))` |
| `effects/snapshot.go:866` | Owner identity substitution (findings 1–3) | `ownedKey := logicalAddress(ownedName)` |
| `effects/snapshot.go:883` | Wire envelope projection; retain canonical identity | `Key: []byte(wireKey(ownedKey)), IKey: []byte(ownedKey),` |
| `effects/snapshot.go:965` | Lossy projection used for identity (finding 7) | `e.pendingBootstraps.Store(wireKey(ownedKey), collector)` |
| `effects/snapshot.go:966` | Lossy projection used for identity (finding 7) | `defer e.pendingBootstraps.Delete(wireKey(ownedKey))` |
| `effects/snapshot_batch.go:196` | Application/API adapter | `internalKeys[i] = logicalAddress(key)` |
| `effects/subscribers.go:87` | Owner identity substitution (findings 1–3) | `ls := e.index.LoadDataInternal(subscriberAddress(key))` |
| `effects/subscribers.go:89` | Owner identity substitution (findings 1–3) | `ls, _ = e.index.LoadOrStoreDataInternal(subscriberAddress(key), &leafState{})` |
| `effects/subscribers.go:138` | Owner identity substitution (findings 1–3) | `ls := e.index.LoadDataInternal(subscriberAddress(key))` |
| `effects/subscribers.go:173` | Application/API adapter | `return e.PeerSubscribersInternal(logicalAddress(key))` |
| `effects/subscribers.go:178` | Owner identity substitution (findings 1–3) | `ls := e.index.LoadDataInternal(subscriberAddress(key))` |
| `effects/subscribers.go:211` | Owner identity substitution (findings 1–3) | `ls := c.engine.index.LoadDataInternal(subscriberAddress(key))` |
| `keytrie/address.go:44` | Address construction/framing/component boundary | `func InternalKey(key, internal string) string {` |
| `keytrie/address.go:67` | Address construction/framing/component boundary | `func splitInternalKey(address string) (key, internal string, ok bool) {` |
| `keytrie/address.go:72` | Address construction/framing/component boundary | `key, rest, ok := addressComponent(address[len(internalKeyPrefix+addressMagic):])` |
| `keytrie/address.go:77` | Address construction/framing/component boundary | `internal, rest, ok = addressComponent(rest)` |
| `keytrie/address.go:85` | Address construction/framing/component boundary | `func addressComponent(address string) (value, rest string, ok bool) {` |
| `keytrie/address.go:107` | Address construction/framing/component boundary | `func LogicalAddress(key string) string { return LogicalKeyPrefix + key }` |
| `keytrie/address.go:110` | Address construction/framing/component boundary | `func LogicalAddressBytes(key []byte) []byte {` |
| `keytrie/address.go:111` | Address construction/framing/component boundary | `address := make([]byte, len(LogicalKeyPrefix)+len(key))` |
| `keytrie/address.go:112` | Address construction/framing/component boundary | `copy(address, LogicalKeyPrefix)` |
| `keytrie/address.go:113` | Address construction/framing/component boundary | `copy(address[len(LogicalKeyPrefix):], key)` |
| `keytrie/address.go:120` | Address construction/framing/component boundary | `func WireKey(address string) string { return strings.TrimPrefix(address, LogicalKeyPrefix) }` |
| `keytrie/address.go:124` | Address construction/framing/component boundary | `func WireKeyBytes(address []byte) []byte {` |
| `keytrie/address.go:125` | Address construction/framing/component boundary | `if len(address) > 0 && address[0] == LogicalKeyPrefix[0] {` |
| `keytrie/address.go:126` | Address construction/framing/component boundary | `return address[len(LogicalKeyPrefix):]` |
| `keytrie/address.go:135` | Address construction/framing/component boundary | `func LogicalKey(address []byte) []byte {` |
| `keytrie/address.go:136` | Address construction/framing/component boundary | `if len(address) > 0 && address[0] == LogicalKeyPrefix[0] {` |
| `keytrie/address.go:140` | Address construction/framing/component boundary | `return internalLogicalKey(address)` |
| `keytrie/address.go:143` | Address construction/framing/component boundary | `func internalLogicalKey(address []byte) []byte {` |
| `keytrie/address.go:162` | Address construction/framing/component boundary | `func LogicalKeyString(address string) string {` |
| `keytrie/address.go:163` | Address construction/framing/component boundary | `if len(address) > 0 && address[0] == LogicalKeyPrefix[0] {` |
| `keytrie/address.go:167` | Address construction/framing/component boundary | `return internalLogicalKeyString(address)` |
| `keytrie/address.go:170` | Address construction/framing/component boundary | `func internalLogicalKeyString(address string) string {` |
| `keytrie/logical.go:32` | Logical API, accounting, or allocation ownership adapter | `const LogicalKeyPrefix = "\x00"` |
| `keytrie/logical.go:36` | Logical API, accounting, or allocation ownership adapter | `return c.InsertInternal(LogicalKeyPrefix+key, old, newTips)` |
| `keytrie/logical.go:41` | Logical API, accounting, or allocation ownership adapter | `return c.DeleteInternal(LogicalKeyPrefix+key, old)` |
| `keytrie/logical.go:46` | Logical API, accounting, or allocation ownership adapter | `return c.DeleteAndSnapshotInternal(LogicalKeyPrefix+key, old)` |
| `keytrie/logical.go:51` | Logical API, accounting, or allocation ownership adapter | `return c.ContainsInternal(LogicalKeyPrefix + key)` |
| `keytrie/logical.go:56` | Logical API, accounting, or allocation ownership adapter | `c.RemoveTipsInternal(LogicalKeyPrefix+key, refs)` |
| `keytrie/logical.go:75` | Logical API, accounting, or allocation ownership adapter | `c.rangeKeys(LogicalKeyPrefix, LogicalKeyPrefix+after, after != "", true, fn)` |
| `keytrie/logical.go:80` | Logical API, accounting, or allocation ownership adapter | `c.rangeKeys(LogicalKeyPrefix+prefix, "", false, true, fn)` |
| `keytrie/logical.go:124` | Logical API, accounting, or allocation ownership adapter | `return c.seekPrefix(LogicalKeyPrefix+prefix, "", false, 0, claim, true)` |
| `keytrie/logical.go:129` | Logical API, accounting, or allocation ownership adapter | `return c.seekPrefix(LogicalKeyPrefix+prefix, "", false, 1, claim, true)` |
| `keytrie/logical.go:134` | Logical API, accounting, or allocation ownership adapter | `return c.seekPrefix(LogicalKeyPrefix+prefix, LogicalKeyPrefix+after, strings.HasPrefix(after, prefix), 0, claim, true)` |
| `keytrie/logical.go:139` | Logical API, accounting, or allocation ownership adapter | `return c.seekPrefix(LogicalKeyPrefix+prefix, LogicalKeyPrefix+before, strings.HasPrefix(before, prefix), 1, claim, true)` |
| `keytrie/logical.go:144` | Logical API, accounting, or allocation ownership adapter | `return c.TryClaimKeyInternal(LogicalKeyPrefix + key)` |
| `keytrie/logical.go:149` | Logical API, accounting, or allocation ownership adapter | `return strings.TrimPrefix(c.GetHeadHintInternal(LogicalKeyPrefix+prefix), LogicalKeyPrefix)` |
| `keytrie/logical.go:154` | Logical API, accounting, or allocation ownership adapter | `c.SetHeadHintInternal(LogicalKeyPrefix+prefix, LogicalKeyPrefix+key)` |
| `keytrie/logical.go:159` | Logical API, accounting, or allocation ownership adapter | `return strings.TrimPrefix(c.GetTailHintInternal(LogicalKeyPrefix+prefix), LogicalKeyPrefix)` |
| `keytrie/logical.go:164` | Logical API, accounting, or allocation ownership adapter | `c.SetTailHintInternal(LogicalKeyPrefix+prefix, LogicalKeyPrefix+key)` |
| `keytrie/logical.go:185` | Logical API, accounting, or allocation ownership adapter | `return c.PinInternal(LogicalKeyPrefix + key)` |
| `keytrie/logical.go:190` | Logical API, accounting, or allocation ownership adapter | `return c.UnpinInternal(LogicalKeyPrefix + key)` |
| `keytrie/logical.go:195` | Logical API, accounting, or allocation ownership adapter | `return c.LoadDataInternal(LogicalKeyPrefix + key)` |
| `keytrie/logical.go:200` | Logical API, accounting, or allocation ownership adapter | `return c.LoadOrStoreDataInternal(LogicalKeyPrefix+key, def)` |
| `keytrie/logical.go:223` | Logical API, accounting, or allocation ownership adapter | `if logical, ok := strings.CutPrefix(key, LogicalKeyPrefix); ok {` |
| `keytrie/logical.go:230` | Logical API, accounting, or allocation ownership adapter | `logical, ok := strings.CutPrefix(key, LogicalKeyPrefix)` |
| `keytrie/logical.go:239` | Logical API, accounting, or allocation ownership adapter | `if strings.HasPrefix(key, LogicalKeyPrefix) {` |
| `keytrie/logical.go:251` | Logical API, accounting, or allocation ownership adapter | `leaf.ownedKey = c.retainKey(strings.TrimPrefix(key, LogicalKeyPrefix))` |
| `keytrie/logical.go:270` | Logical API, accounting, or allocation ownership adapter | `return leaf.key[len(LogicalKeyPrefix):]` |
