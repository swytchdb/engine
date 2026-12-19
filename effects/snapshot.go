/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

package effects

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"google.golang.org/protobuf/proto"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/memsize"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// leafState is the per-key payload attached to each critbit leaf (the trie's
// T). It carries the cached subdag for the key so reads reuse the prepared
// structure instead of rebuilding it. It is created once per key and mutated
// in place; later stages add eviction metadata (freq, last-access) alongside
// the subdag, which is why this is a struct rather than a bare subdag pointer.
type leafState struct {
	subdag atomic.Pointer[cachedDag]
	// cloudConsulted marks that the Cloud read-miss backstop has received one
	// complete answer for this key during this leaf's residency. It turns a
	// nil reduction from "not known — ask Cloud" into "authoritatively
	// nothing": while the leaf lives we are subscribed and replication keeps
	// the local view current, so one consult per residency is enough. Eviction
	// reclaims the leaf and the marker with it, re-arming the rehydrate.
	cloudConsulted atomic.Bool
	cold           atomic.Bool

	// cloudMu single-flights the Cloud consult for this leaf: concurrent
	// missers of the same key queue here instead of each paying the WAN
	// GetTips round-trip, then re-check cloudConsulted and serve
	// the winner's install. A failed consult leaves the marker false, so
	// the next miss retries.
	cloudMu sync.Mutex

	// In memory-only engines subscribers holds the peer IDs used by
	// flushTx to address bind broadcast without re-deriving it from the DAG
	// (reconstruct's Subscribers accumulator can return empty for legitimate
	// reasons — verdict-only snapshot at LCA, all-lost bind set, NoopEffect
	// chain). It lives on the leaf so it is reclaimed automatically when the key
	// is evicted. Permanent peer departure removes its entries; snapshot
	// production also prunes stale bootstrap/notification state against current
	// membership. Guarded by subMu; lazily allocated.
	subMu       sync.Mutex
	subscribers []pb.NodeID
	covered     atomic.Pointer[keytrie.TipSet]
}

// cachedDag is the reusable output of dag.prepare for a specific tip set: the
// fork-choice-sorted topological order and the LCA. It is immutable once
// published; a tip change produces a new one. Fork-choice adjudication
// (losersOnKey / bindKeyClosure) and ReduceChain still run fresh on every read
// against this structure — only the BFS+topo build is cached, so the answer
// remains derived from the DAG.
//
// It deliberately holds no *pb.Effect pointers: the vertex pool is the only
// owner of effect objects, and topoOrder doubles as the pin set — publishSubdag
// increfs every tip before the structure becomes reachable, so a cache hit can
// always re-materialize the node map from the pool. Holding pointers here
// instead used to let a subdag outlive its nodes' pool residency (an incref
// that raced reclaim silently no-op'd), accumulating gigabytes of heap-live
// effects invisible to vertex_count and unreachable by eviction.
type cachedDag struct {
	// May be retained on a leaf even when no value DAG has been cached.
	lastReclamation *reclamationAttempt
	foldLatches     bool
	bytes           int64
	tips            []Tip
	topoOrder       []Tip
	lcaTip          Tip
}

// evictedSubdag is the terminal sentinel releaseChainRefs installs on a
// leafState whose refs it has released. A dropped leaf can never accept
// another subdag: a racing read's publish would pin vertices on a leaf no
// release walk will ever visit again — an unevictable leak. publishSubdag
// refuses to displace it.
var evictedSubdag = &cachedDag{}

// tipsEqual reports whether two tip sets are equal as sets. Tip sets are
// small (usually one tip), so the quadratic membership check is cheap and
// avoids spurious cache misses from ordering differences.
func tipsEqual(a, b []Tip) bool {
	if len(a) != len(b) {
		return false
	}

	for _, x := range a {
		if !slices.Contains(b, x) {
			return false
		}
	}

	return true
}

// prepareDag populates d with the DAG structure for (key, tips), reusing the
// leaf's cached subdag when it matches tips and rebuilding + publishing it
// otherwise. Falls back to a transient build when the key has no leaf (not in
// the index) — nothing to cache against.
//
// A cache hit re-materializes d.nodes from the vertex pool: the subdag's pin
// (one ref per topoOrder tip, taken in publishSubdag) guarantees residency, so
// a miss means the pin was released underneath us — a concurrent eviction of
// this key between our subdag.Load and the pool read. That read races the same
// window a fresh walk does, so fall through to the full build and let it
// resolve (or surface the eviction) the same way.
func (e *Engine) prepareDag(d *dag, key string, tips []Tip) error {
	if e.index == nil {
		return d.prepare(tips)
	}

	ls, _ := e.index.LoadOrStoreDataInternal(key, &leafState{})
	if ls == nil {
		return d.prepare(tips)
	}

	cs := ls.subdag.Load()

	if cs != nil && cs != evictedSubdag && tipsEqual(cs.tips, tips) {
		if nodes, ok := e.materializeSubdag(cs); ok {
			d.nodes = nodes
			d.topoOrder = cs.topoOrder
			d.lcaTip = cs.lcaTip
			d.foldLatches = cs.foldLatches
			d.recordHistoryProcessed()

			return d.reclaimIfEligible(tips)
		}
	}

	d.compact = true
	if err := d.prepare(tips); err != nil {
		if !errors.Is(err, errEffectNotResident) {
			return err
		}
		// Failed ingestion can leave an unresolved frontier installed. Retry
		// closure only for an actually missing reconstruction dependency;
		// normal reads and reclaimed history never enter the fetch path.
		if err := d.ingest(tips); err != nil {
			return err
		}
	}

	e.publishSubdag(ls, d, tips)

	return nil
}

// materializeSubdag rebuilds the node map for a cached subdag from the vertex
// pool. Every tip is pool-resident by the pin invariant; ok=false means the
// pin was concurrently released (racing eviction) and the caller must rebuild.
func (e *Engine) materializeSubdag(cs *cachedDag) (map[Tip]*vertex, bool) {
	if e.effectCache == nil {
		return nil, false
	}

	nodes := make(map[Tip]*vertex, len(cs.topoOrder))
	for _, tip := range cs.topoOrder {
		v := e.effectCache.getVertex(tip)
		if v == nil {
			return nil, false
		}

		nodes[tip] = v
	}

	return nodes, true
}

// publishSubdag installs d's prepared structure as the leaf's cached subdag.
// The subdag's pin is what keeps the key's readable window resident: one
// pool reference per topoOrder tip, taken BEFORE the structure becomes
// reachable. Order matters — pin, publish, then release the displaced pin:
//
//   - An incref that fails (vertex missing or claimed by reclaim) means an
//     eviction of this key raced the build. Roll back and don't publish;
//     serving the transient d is still correct for this read, and the next
//     read rebuilds against the post-eviction index. Publishing anyway would
//     retain pool-dead effects off the pool's books — the exact off-books
//     residency the pin protocol exists to prevent.
//   - A losing CAS builder rolls back its own pin; the winner owns the leaf's
//     refs. The winner releases the displaced subdag's pin after the swap
//     (nodes present in both hold two refs for that instant, never zero).
//
// A tip that falls below a freshly-converged snapshot LCA simply isn't in the
// new topoOrder: releasing the old pin drops its read claim while its creation
// ref (held to eviction) keeps it resident for unconverged forks.
func (e *Engine) publishSubdag(ls *leafState, d *dag, tips []Tip) {
	if e.effectCache != nil {
		for i, tip := range d.topoOrder {
			if !e.effectCache.incref(tip) {
				for _, taken := range d.topoOrder[:i] {
					e.effectCache.decref(taken)
				}

				return
			}
		}
	}

	cs := &cachedDag{
		tips:        append([]Tip(nil), tips...),
		topoOrder:   d.topoOrder,
		lcaTip:      d.lcaTip,
		foldLatches: d.foldLatches,
	}

	old := ls.subdag.Load()
	if old != nil {
		cs.lastReclamation = old.lastReclamation
	}

	cs.bytes = cs.lastReclamation.bytes() + memsize.Alloc(int64(unsafe.Sizeof(*cs))) + memsize.Alloc(int64(cap(cs.tips))*16) + memsize.Alloc(int64(cap(cs.topoOrder))*16)
	e.cachedDagBytes.Add(cs.bytes)

	if old == evictedSubdag || !ls.subdag.CompareAndSwap(old, cs) {
		e.cachedDagBytes.Add(-cs.bytes)
		// Leaf evicted, or another builder won: roll back our pin. In the
		// eviction case releaseChainRefs already swept this leafState — a
		// publish here would pin vertices no release walk will ever visit.
		if e.effectCache != nil {
			for _, tip := range d.topoOrder {
				e.effectCache.decref(tip)
			}
		}

		return
	}

	if e.effectCache != nil && old != nil {
		for _, tip := range old.topoOrder {
			e.effectCache.decref(tip)
		}
	}

	if old != nil {
		e.cachedDagBytes.Add(-old.bytes)
	}
}

// verdictEntry holds a snapshot's verdict for a txnID; snapshotTip is the
// offset of the snapshot that supplied it. Historical membership requires this
// proof source to belong to the selected history.
type verdictEntry struct {
	verdict     pb.Verdict
	snapshotTip Tip
	proven      bool // established by retained proof or completed subscriber responses
	settled     bool // explicitly no outstanding subscribers; no further competition
}

func (v verdictEntry) settledWin() bool {
	return v.settled && v.verdict == pb.Verdict_WON
}

// verdictMap accumulates snapshot-supplied verdicts during a walk. Recorded
// losses suppress binds; wins with outstanding/unknown subscribers still compete.
type verdictMap map[string]verdictEntry

// harvest folds a snapshot's TxnVerdicts into the map. First-seen wins;
// disagreement is logged but not arbitrated (HLC is author-supplied and
// not a trustworthy tiebreaker).
func (v verdictMap) harvest(snapshotTip Tip, snap *pb.SnapshotEffect) {
	if snap == nil {
		return
	}

	for txnID, newVerdict := range snap.GetTxnVerdicts() {
		v.retain(txnID, verdictEntry{verdict: newVerdict, snapshotTip: snapshotTip})
	}
}

// retain keeps the first observed verdict, including when combining evidence
// from a live walk and a historical walk.
func (v verdictMap) retain(txnID string, entry verdictEntry) {
	if entry.verdict == pb.Verdict_VERDICT_UNSPECIFIED {
		return
	}

	existing, ok := v[txnID]
	if entry.settled && !existing.settled {
		v[txnID] = entry

		return
	}

	if existing.settled && !entry.settled {
		return
	}

	if entry.proven && !existing.proven {
		v[txnID] = entry

		return
	}

	if existing.proven && !entry.proven {
		return
	}

	if !ok {
		v[txnID] = entry

		return
	}

	if existing.verdict == entry.verdict {
		return
	}

	slog.Warn("snapshot verdict disagreement",
		"txn_id", txnID,
		"existing_verdict", existing.verdict,
		"existing_snapshot", existing.snapshotTip,
		"new_verdict", entry.verdict,
		"new_snapshot", entry.snapshotTip)
}

// preservesEmptyValue reports whether the type represents a value even when
// empty or metadata-only. JSON containers and graph descriptors are exempt
// from Redis empty-collection auto-delete.
func preservesEmptyValue(t pb.ValueType) bool {
	return t == pb.ValueType_TYPE_JSON || t == pb.ValueType_TYPE_JSON_OBJECT ||
		t == pb.ValueType_TYPE_JSON_ARRAY || t == pb.ValueType_TYPE_GRAPH
}

// filterSnapshot applies post-reconstruction filtering: key-level expiry,
// element-level expiry for KEYED collections, and auto-delete of empty
// collections (Redis semantics: empty lists/sets/hashes/zsets don't exist).
func filterSnapshot(result *pb.ReducedEffect) *pb.ReducedEffect {
	return filterSnapshotAt(result, time.Now())
}

// Historical Context reads use their established boundary for expiration.
// Live reads retain wall-clock expiration through filterSnapshot.
func filterSnapshotAt(result *pb.ReducedEffect, now time.Time) *pb.ReducedEffect {
	if result == nil {
		return nil
	}
	// Key-level expiry
	if result.GetExpiresAt() != nil && now.After(result.GetExpiresAt().AsTime()) {
		return nil
	}
	// Nested values manage their own emptiness: an empty object/array/graph (or a
	// meta-only root) is a real value, not a Redis empty-collection auto-delete.
	// (Cf. the TYPE_STREAM exception for empty streams below.)
	if preservesEmptyValue(result.GetTypeTag()) {
		return result
	}
	// Filter expired elements from KEYED collections
	if len(result.GetNetAdds()) > 0 {
		cloned := false

		for k, elem := range result.GetNetAdds() {
			if elem.GetExpiresAt() != nil && now.After(elem.GetExpiresAt().AsTime()) {
				if !cloned {
					// A reduced memo may own result. Clone only on the rare
					// expired-element path; ordinary reads remain allocation-free
					// here and never mutate the published snapshot.
					result = cloneReduced(result)
					cloned = true
				}

				delete(result.GetNetAdds(), k)
			}
		}
	}

	if result.GetCollection() == pb.CollectionKind_KEYED && result.GetMerge() == pb.MergeRule_LEXICAL {
		expired := func(el *pb.ReducedElement) bool {
			return el.GetExpiresAt() != nil && now.After(el.GetExpiresAt().AsTime())
		}
		if slices.ContainsFunc(result.GetOrderedElements(), expired) {
			result = cloneReduced(result)
			result.OrderedElements = slices.DeleteFunc(result.GetOrderedElements(), expired)
		}
	}
	// Partitions are data even when the root has no scalar or collection
	// elements. Apply root expiry above, but do not auto-delete their parent.
	if len(result.GetPartitions()) > 0 {
		return result
	}
	// Empty keyed collection = non-existent (Redis auto-delete)
	if result.GetCollection() == pb.CollectionKind_KEYED &&
		len(result.GetNetAdds()) == 0 && len(result.GetOrderedElements()) == 0 && result.GetScalar() == nil {
		return nil
	}
	// Empty ordered collection = non-existent (Redis auto-delete)
	// Exception: streams with a TypeTag should remain visible even when empty
	// (e.g., a stream with all entries trimmed). Lists auto-delete when empty.
	if result.GetCollection() == pb.CollectionKind_ORDERED &&
		len(result.GetOrderedElements()) == 0 && result.GetScalar() == nil &&
		result.GetTypeTag() != pb.ValueType_TYPE_STREAM {
		return nil
	}
	// Empty snapshot — either a metadata-only effect (subscription /
	// serialization, Op=UNKNOWN_OP) or a SCALAR DEL tombstone produced
	// by ReduceChain (Op=REMOVE_OP with no data fields, kept around for
	// causal continuity). Both are non-existent from the data perspective.
	if result.GetScalar() == nil && len(result.GetNetAdds()) == 0 && len(result.GetOrderedElements()) == 0 &&
		(result.GetOp() == pb.EffectOp_UNKNOWN_OP || result.GetOp() == pb.EffectOp_REMOVE_OP) {
		return nil
	}

	return result
}

// GetSnapshot returns the current materialized state of a key and the
// tip offsets the snapshot was derived from. Callers that perform
// read-modify-write (SETBIT, INCR, etc.) must pass the returned tips
// to Emit so the first effect depends on the tips the snapshot was
// actually computed from, not whatever the index contains at Emit time.
// The returned ReducedEffect is an immutable snapshot and may be shared by
// subsequent reads; callers that need to change it must clone it first.
//
// Cache hit returns immediately. On miss, walks the causal DAG from
// the index tip set and reconstructs via ReduceBranch + canonical merge.
// Unavailable ancestry returns an error, never a successful missing value.
func (e *Engine) GetSnapshot(key string) (*pb.ReducedEffect, []Tip, int, error) {
	return e.GetSnapshotInternal(logicalAddress(key))
}

// GetSnapshotInternal uses a complete trie address.
func (e *Engine) GetSnapshotInternal(key string) (*pb.ReducedEffect, []Tip, int, error) {
	// Free miss: nothing local (no tips, no subscription record) and no peer
	// filter admits the key — there is no state to bootstrap and no writer to
	// hear from, so announcing a subscription would be pure DAG noise (on
	// miss-heavy workloads the mint + self-install churn dominated memory).
	// The read is answered from the filters; a stale filter costs one
	// premature miss, the documented filter contract, and every read
	// re-evaluates. Authority is claimed exactly when it is exercised: a
	// write subscribes in Emit, and the Cloud backstop below subscribes when
	// a hydrate installs state.
	if !e.freeMissEligible(key) {
		if err := e.ensureSubscribed(key); err != nil {
			return nil, nil, 0, err
		}
	}

	result, tips, chainLen, err := e.reconstructLocal(key)
	// A capacity eviction can finish after subscription preparation and before
	// reconstruction obtains a missing vertex. Retry from the cold package after
	// reconstruction has released its locks.
	if err != nil && e.tier != nil {
		if ls := e.index.LoadDataInternal(key); ls != nil && ls.cold.Load() {
			if loadErr := e.hydrate(key, e.broadcaster != nil); loadErr == nil {
				result, tips, chainLen, err = e.reconstructLocal(key)
			}
		}
	}

	if err != nil {
		return nil, nil, 0, err
	}

	// Consult Cloud once for a key whose local tips contain only subscription
	// metadata. Ingest the available closure, then reconstruct from the complete
	// frontier: required missing history is an error, never a readable-subset
	// success or a fabricated miss. A successful empty reduction is authoritative
	// for this leaf's residency; subscriptions reconcile subsequent changes.
	if result == nil && e.cloudReader != nil && e.subscriptionOnlyTips(tips) &&
		(e.inMajorityPartition() || e.modeForKey(key) == UnsafeMode) {
		ls, _ := e.index.LoadOrStoreDataInternal(key, &leafState{})
		if ls == nil || !ls.cloudConsulted.Load() {
			if ls != nil {
				ls.cloudMu.Lock()
				defer ls.cloudMu.Unlock()
			}

			if ls == nil || !ls.cloudConsulted.Load() {
				installed, hydrateErr := e.hydrateFromCloud(key)
				if hydrateErr != nil {
					// Cloud may hold this key and we couldn't get a complete
					// answer: the read fails (client retries) rather than
					// fabricating a miss for data that exists.
					return nil, nil, 0, hydrateErr
				}

				if installed {
					// The hydrate made this node a holder of the key: subscribe
					// (idempotent when the read already did) so peer writes route
					// to us and the returned tips include our SubscriptionEffect
					// for RMW deps.
					if err := e.ensureSubscribed(key); err != nil {
						return nil, nil, 0, err
					}

					result, tips, chainLen, err = e.reconstructLocal(key)
					if err != nil {
						return nil, nil, 0, err
					}
				}

				if ls == nil {
					// The hydrate may have just created the leaf.
					ls, _ = e.index.LoadOrStoreDataInternal(key, &leafState{})
				}

				if ls != nil {
					ls.cloudConsulted.Store(true)
				}
			} else {
				// Lost the single-flight race: a concurrent reader already
				// resolved this leaf's Cloud consult while we waited on cloudMu.
				// Serve its result.
				result, tips, chainLen, err = e.reconstructLocal(key)
				if err != nil {
					return nil, nil, 0, err
				}
			}
		}
	}

	return result, tips, chainLen, nil
}

// awaitSubscription resolves an ensureSubscribed call that found an existing
// subscription record. UnsafeMode proceeds on whatever state is local (the
// background retry keeps healing unreachable tips); SafeMode waits for the
// bootstrap and re-checks after the wait, because ready may have been closed
// by a failure path (markFailed) rather than a successful bootstrap — the
// closeOnce + Store-before-close in markFailed ensures the re-load sees the
// up-to-date value.
func (e *Engine) awaitSubscription(key string, existing *subscriptionState, unsafe, allowAsync bool) error {
	if existing.incomplete.Load() {
		if unsafe {
			return nil
		}

		return ErrBootstrapIncomplete
	}

	select {
	case <-existing.ready:
	default:
		// An async announcement installs local authority, but does not prove
		// discovery complete. Upgrade it once when a transaction needs peers.
		existing.bootstrapMu.Lock()
		if notify := existing.announcement; notify != nil {
			if allowAsync {
				existing.bootstrapMu.Unlock()

				return nil
			}

			existing.announcement = nil
			existing.bootstrapMu.Unlock()
			// Retry work may outlive this caller's borrowed key buffer.
			return e.bootstrapSubscription(strings.Clone(key), existing, notify, unsafe)
		}
		existing.bootstrapMu.Unlock()
		<-existing.ready
	}

	if existing.incomplete.Load() {
		if unsafe {
			return nil
		}

		return ErrBootstrapIncomplete
	}

	return nil
}

// freeMissEligible reports whether a read of key can be answered "absent"
// without announcing a subscription: this node holds nothing (no subscription
// record, no index tips), no peer's key filter admits the key, and the
// cluster view is trustworthy (majority, or UnsafeMode where there is no
// majority to trust — a SafeMode minority falls through so ensureSubscribed
// surfaces ErrRegionPartitioned instead of fabricating a miss). No key is
// special-cased: whatever a key is for, holding nothing of it and hearing no
// claim on it means there is nothing to announce — a later write (or a peer's
// claim) puts it on the subscribe path like any other key.
func (e *Engine) freeMissEligible(key string) bool {
	if e.index.ContainsInternal(key) != nil {
		return false
	}

	if _, ok := e.subscription(key); ok || e.subscriptionErr() != nil {
		return false
	}

	if e.clusterMaybeHasKey(key) {
		return false // a peer may hold it: bootstrap required
	}

	if e.cloudReader != nil && e.cloudReader.MayHold(wireKey(key)) {
		// Cloud may hold it: the consult path below needs the subscription's
		// leaf to anchor the cloudConsulted marker that caps WAN round-trips.
		return false
	}

	return e.inMajorityPartition() || e.modeForKey(key) == UnsafeMode
}

// subscriptionOnlyTips reports whether tips carry no data history: every tip
// resolves to a SubscriptionEffect (vacuously true for an empty set). A tip
// whose effect is not cached is treated as data — reconstruction just walked
// these tips, so a cache miss here means the leaf is being torn down and the
// next read re-evaluates from scratch anyway.
func (e *Engine) subscriptionOnlyTips(tips []Tip) bool {
	for _, t := range tips {
		eff, ok := e.effectCache.Get(t)
		if !ok || eff.GetSubscription() == nil {
			return false
		}
	}

	return true
}

// reconstructLocal builds a key's materialized state from the tips already in
// the local index (installed by subscription bootstrap, peer arrivals, or a
// Cloud rehydrate). It never reaches outside the node for the frontier, so a nil
// result with no error means the cluster — as this node currently sees it —
// holds no committed value. Split out of GetSnapshot so the Cloud read-miss
// backstop can retry it after installing Cloud's frontier.
func (e *Engine) reconstructLocal(key string) (*pb.ReducedEffect, []Tip, int, error) {
	// Keep the leaf resident from frontier selection through reconstruction.
	// Eviction can otherwise release the last reference to a selected tip.
	if !e.index.PinInternal(key) {
		return nil, nil, 0, nil
	}
	defer e.index.UnpinInternal(key)

	// Read index tips once — these are the tips the returned snapshot
	// corresponds to.
	indexTips := e.index.ContainsInternal(key)

	var snapshotTips []Tip
	if indexTips != nil {
		snapshotTips = indexTips.Tips()
	}

	// Check index for tips
	if len(snapshotTips) == 0 {
		if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
			slog.Debug("GetSnapshot: no tips", "key", key)
		}

		return nil, nil, 0, nil
	}

	// Visibility fence: exclude in-progress tx tips, substitute pre-tx deps
	tipOffsets := e.resolveTipDeps(snapshotTips)
	if len(tipOffsets) == 0 {
		return nil, nil, 0, nil
	}

	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		slog.Debug("GetSnapshot: reconstructing", "key", key, "tips", tipOffsets)
	}

	var effective []Tip

	result, chainLen, err := e.reconstructRead(key, tipOffsets, "", nil, &effective, nil)
	if err != nil {
		// A missing dependency makes the value unknown, not absent. In
		// particular, membership observers must retain their last valid view.
		return nil, nil, 0, err
	}

	// Sync serialization state from reconstruction result before filtering
	// strips metadata-only snapshots. This populates the in-memory map so
	// the handler can do fast lookups without a full snapshot.
	e.updateSerializationState(key, result)

	// Targeted filter: surface a metadata-only ReducedEffect as nil so
	// callers don't see a "key exists" signal driven by the originator's
	// own SubscriptionEffect (installed by ensureSubscribed during this
	// call) or by a REMOVE_OP tombstone. A root with partitions is data.
	// Expiry, element-level expiry,
	// and empty-collection auto-delete are presentation concerns and stay
	// in filterSnapshot for the Context layer — engine.GetSnapshot must
	// return raw causal state for those cases per the test
	// TestGetSnapshot_ExpiredReconstructedStillReturnsState. When we
	// surface nil here, also zero chainLen so the caller's compaction
	// path doesn't dereference a nil result.
	if result != nil && !preservesEmptyValue(result.GetTypeTag()) && len(result.GetPartitions()) == 0 &&
		result.GetScalar() == nil && len(result.GetNetAdds()) == 0 && len(result.GetOrderedElements()) == 0 &&
		(result.GetOp() == pb.EffectOp_UNKNOWN_OP || result.GetOp() == pb.EffectOp_REMOVE_OP) {
		return nil, effective, 0, nil
	}
	// reconstruct may return a nil result with a non-zero chainLen when the
	// walk visits a verdict-only snapshot at the LCA, an all-lost bind set,
	// or a chain of NoopEffects. The caller's compaction branch keys on
	// chainLen and dereferences result; zero chainLen here so it doesn't.
	if result == nil {
		return nil, effective, 0, nil
	}

	return result, effective, chainLen, nil
}

// ensureSubscribed records local subscription and emits a SubscriptionEffect.
// On first access, broadcasts to ALL nodes and waits for NACKs with Tip sets
// so we can fetch remote state before GetSnapshot proceeds — UNLESS no peer
// holds the key (authoritative in the majority partition), in which case it
// announces the subscription fire-and-forget and returns without blocking
// (there is no remote state to fetch). Used by reads and non-tx writes.
//
// Returns ErrRegionPartitioned if the node is in a minority partition and
// cannot announce the subscription cluster-wide. Per the whitepaper (§3.3),
// a node must be subscribed to a key before any read or write.
//
// In UnsafeMode neither error is possible: there is no majority to gate on.
// Unreachable peers are skipped without retry, the bootstrap proceeds with
// whatever peers respond, and the branches merge later via anti-entropy.
func (e *Engine) ensureSubscribed(key string) error {
	return e.ensureSubscribedMode(key, subscriptionOrdinary)
}

// ensureSubscribedBlocking forces the synchronous bootstrap even when no peer
// currently holds the key. The transactional commit path uses this: its
// fork-choice base-sharing depends on the round-2 tip collection completing
// before the bind is emitted, so it must never take the async-announce path.
func (e *Engine) ensureSubscribedBlocking(key string) error {
	return e.ensureSubscribedMode(key, subscriptionBlocking)
}

type subscriptionMode uint8

const (
	subscriptionOrdinary subscriptionMode = iota
	subscriptionBlocking
)

func (e *Engine) failBootstrap(key string, state *subscriptionState) {
	// A remote peer may already have accepted this announcement. Leave its
	// durable identity pending for retry even if discovery failed.
	e.releaseBootstrap(key)
	state.markFailed()
}

func (e *Engine) completeBootstrap(key string, state *subscriptionState) error {
	if err := e.subscriptionErr(); err != nil {
		e.failBootstrap(key, state)

		return err
	}

	if e.usesSQLiteSubscriptions() {
		if err := e.subscriptionStore().publish(key, nil, false); err != nil {
			e.failBootstrap(key, state)

			return err
		}

		e.releaseBootstrap(key)
	}

	state.incomplete.Store(false)
	state.markReady()

	return nil
}

func (e *Engine) ensureSubscribedMode(key string, mode subscriptionMode) error {
	// A closed engine still permits projection of already resident tips.
	// There is no discovery or replication to perform after shutdown.
	if e.closed.Load() && e.index.ContainsInternal(key) != nil {
		return nil
	}

	e.tryHydrate(key)

	isUnsafe := e.modeForKey(key) == UnsafeMode
	if err := e.subscriptionErr(); err != nil {
		return err
	}

	record, present, err := e.subscriptionStore().local(key)
	if err != nil {
		return err
	}

	if present {
		if record.state != nil {
			return e.awaitSubscription(key, record.state, isUnsafe, mode == subscriptionOrdinary)
		}

		if len(record.pending) == 0 {
			return nil
		}
	}
	// Callers on the Redis hot path may borrow key from a pooled command
	// buffer. A new subscription outlives that command, so own the map/trie key
	// before publishing any state.
	e.effectCache.holdAdmission(key)
	defer e.effectCache.finishPublication(key)

	ownedKey := e.retainKey(key)

	state := &subscriptionState{ready: make(chan struct{}), ownedKey: true}
	state.bootstrapMu.Lock()
	if existing, loaded := e.subscriptions.LoadOrStore(ownedKey, state); loaded {
		state.bootstrapMu.Unlock()
		e.releaseKey(ownedKey)

		err := e.awaitSubscription(key, existing, isUnsafe, mode == subscriptionOrdinary)
		if err == nil && e.usesSQLiteSubscriptions() && mode != subscriptionOrdinary && !existing.incomplete.Load() {
			// An async creator can finish without running discovery.
			return e.ensureSubscribedMode(key, mode)
		}

		return err
	}

	if e.usesSQLiteSubscriptions() {
		// Another bootstrap may have committed between the first read and
		// acquiring this key's flight. Only the winner resumes a pending probe.
		saved, ok, err := e.subscriptionStore().local(key)
		if err != nil || ok {
			state.bootstrapMu.Unlock()

			if err != nil {
				e.failBootstrap(ownedKey, state)

				return err
			}

			if len(saved.pending) == 0 || (saved.async && mode == subscriptionOrdinary) {
				e.releaseBootstrap(ownedKey)
				state.markReady()

				return nil
			}

			if e.broadcaster == nil {
				e.failBootstrap(ownedKey, state)

				return ErrBootstrapIncomplete
			}

			notify := new(pb.OffsetNotify)
			if err := proto.Unmarshal(saved.pending, notify); err != nil {
				e.failBootstrap(ownedKey, state)

				return err
			}

			if saved.async {
				// Once blocking discovery starts, a crash must not downgrade it to
				// an ordinary announcement or mint a new subscription on retry.
				if err := e.subscriptionStore().publish(ownedKey, notify, false); err != nil {
					e.failBootstrap(ownedKey, state)

					return err
				}
			}

			return e.bootstrapSubscription(ownedKey, state, notify, isUnsafe)
		}
	}

	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		slog.Debug("ensureSubscribed: bootstrapping", "key", ownedKey)
	}

	hlc := timestamppb.New(e.clock.Now())
	eff := &pb.Effect{
		Key: []byte(wireKey(ownedKey)), IKey: []byte(ownedKey),
		Hlc:            hlc,
		NodeId:         uint64(e.nodeID),
		ForkChoiceHash: ComputeForkChoiceHash(e.nodeID, hlc),
		Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{
			SubscriberNodeId: uint64(e.nodeID),
		}},
	}

	data, err := e.effectCache.MarshalEffect(eff)
	if err != nil {
		// Marshal failure is a code bug; remove state so a fresh call
		// retries from scratch and concurrent waiters re-bootstrap.
		e.failBootstrap(ownedKey, state)
		state.bootstrapMu.Unlock()

		return err
	}

	offset := e.nextOffset()

	if e.effectCache != nil {
		if err := e.effectCache.Put(offset, eff); err != nil {
			e.failBootstrap(ownedKey, state)
			state.bootstrapMu.Unlock()

			return err
		}
	}

	var notify *pb.OffsetNotify
	if e.broadcaster != nil {
		notify = BuildOffsetNotify(e.nodeID, offset, eff, data, nil)
	}

	async := notify != nil && mode == subscriptionOrdinary &&
		(e.inMajorityPartition() || isUnsafe) && !e.clusterMaybeHasKey(ownedKey)
	if err := e.subscriptionStore().publish(ownedKey, notify, async); err != nil {
		e.failBootstrap(ownedKey, state)
		state.bootstrapMu.Unlock()

		if e.effectCache != nil {
			e.effectCache.decrefChainNode(ownedKey, offset)
		}

		return err
	}

	e.updateIndex(ownedKey, nil, offset)
	e.fireLocalEffect(offset, eff)

	if e.broadcaster == nil {
		if e.usesSQLiteSubscriptions() {
			e.releaseBootstrap(ownedKey)
		}

		state.markReady()
		state.bootstrapMu.Unlock()

		return nil
	}

	// Ordinary accesses can announce asynchronously when no peer holds the
	// key. This announcement does not claim discovery is complete.
	if async {
		// Durable waiters consult the pending record. In memory, keep
		// ready open until a blocking caller performs discovery.
		if e.usesSQLiteSubscriptions() {
			e.releaseBootstrap(ownedKey)
			state.markReady()
		} else {
			state.announcement = notify
		}

		go e.broadcaster.BroadcastWithData(notify, notify.GetEffectData())
		state.bootstrapMu.Unlock()

		return nil
	}

	state.bootstrapMu.Unlock()

	return e.bootstrapSubscription(ownedKey, state, notify, isUnsafe)
}

// bootstrapSubscription runs the same discovery for a new blocking subscription
// and an upgrade from an async announcement. Other callers wait on state.ready;
// no subscription lock is held during network or ancestry work.
func (e *Engine) bootstrapSubscription(ownedKey string, state *subscriptionState, notify *pb.OffsetNotify, isUnsafe bool) (result error) {
	succeeded := false
	defer func() {
		if succeeded {
			result = e.completeBootstrap(ownedKey, state)
		}
	}()

	// Register bootstrap collector before broadcasting so NACKs aren't missed
	collector := &bootstrapCollector{
		key:   ownedKey,
		nacks: make(chan *pb.NackNotify, 64),
	}

	e.pendingBootstraps.Store(r(notify.GetOrigin()), collector)
	defer e.pendingBootstraps.Delete(r(notify.GetOrigin()))

	// Send to each peer individually and wait for ACKs. Retry if no peers
	// responded (e.g. noise sessions not yet established after restart).
	peerIDs := e.broadcaster.PeerIDs()
	if len(peerIDs) == 0 {
		succeeded = true

		return nil
	}

	var allTipOffsets []Tip
	var missing []pb.NodeID

	bootstrapDeadline := time.After(30 * time.Second)

	for attempt := 0; ; attempt++ {
		allTipOffsets, missing = e.collectPeerTips(ownedKey, notify, peerIDs, allTipOffsets)
		if err := e.subscriptionErr(); err != nil {
			e.failBootstrap(ownedKey, state)

			return err
		}

		if len(missing) == len(peerIDs) {
			// UnsafeMode: unreachable peers never block. Proceed with local
			// state; the subscription announce reaches recovering peers via
			// the peer-recovery re-announce, and branches merge later.
			if isUnsafe {
				succeeded = true

				return nil
			}
			// No peers responded — noise sessions likely not ready yet. Retry.
			select {
			case <-bootstrapDeadline:
				slog.Warn("subscription bootstrap: no peers responded after retries",
					"key", ownedKey, "attempts", attempt+1)

				goto done
			case <-time.After(500 * time.Millisecond):
				slog.Debug("subscription bootstrap: retrying, no peers ACK'd",
					"key", ownedKey, "attempt", attempt+1)

				continue
			}
		}

		break
	}

done:

	// Minority partition check: if we couldn't reach a majority of peers,
	// the subscription wasn't announced cluster-wide. Transactions on
	// this key must not proceed. Delete the state so a later call
	// re-bootstraps once the partition resolves; mark failed so any
	// concurrent waiters re-check incomplete after their <-ready and
	// also surface ErrBootstrapIncomplete. UnsafeMode skips the gate:
	// there is no majority to protect, only branches to merge.
	if !isUnsafe && !e.broadcaster.InMajorityPartition() {
		e.failBootstrap(ownedKey, state)

		return ErrRegionPartitioned
	}

	// Second round: re-probe all peers to collect tips that arrived during
	// the first round. When multiple nodes subscribe concurrently, the
	// first round only gets each peer's pre-subscription tips. By now,
	// peers have received our subscription AND may have emitted their own.
	// A second probe collects those updated tips so all nodes converge on
	// the same tip set — critical for fork-choice conflict detection
	// (bindsShareBase requires shared consumed tips).
	allTipOffsets, missedAgain := e.collectPeerTips(ownedKey, notify, peerIDs, allTipOffsets)

	// A regional majority cannot vouch for a missing holder's frontier.
	// As in ancestryPeers, only a known negative filter can rule out a
	// non-subscriber. A missing filter leaves ownership unknown.
	if !isUnsafe && (len(missing) != 0 || len(missedAgain) != 0) {
		subscribers := e.PeerSubscribersInternal(ownedKey)
		filters := e.peerFilters.Load()
		key := wireKey(ownedKey)
		h := hashKey(key)
		for _, peer := range append(missing, missedAgain...) {
			pf := filters.find(peer)
			if slices.Contains(subscribers, peer) || pf == nil || !pf.hasBulk() || pf.maybeContains(h, key) {
				e.failBootstrap(ownedKey, state)
				return ErrBootstrapIncomplete
			}
		}
	}

	if len(allTipOffsets) == 0 {
		succeeded = true

		return nil
	}

	unique := compactTips(allTipOffsets)

	installed, skipped := e.walkAndInstall(ownedKey, unique)

	if skipped == 0 || (isUnsafe && installed > 0) {
		if skipped > 0 {
			slog.Debug("ensureSubscribed: bootstrap completed with partial reachability",
				"key", ownedKey, "installed", installed, "skipped", skipped)
		}
		// Recover subscribers that have been compacted into snapshots. The
		// NACK-response seeding above only learns peers that are live and
		// authoritative right now; a peer subscribed before the last compaction
		// (or one currently partitioned away) survives only in snapshot state.
		e.seedSubscribersFromDag(ownedKey)

		succeeded = true

		return nil
	}

	// Keep the subscription incomplete until every advertised tip is
	// reachable in SafeMode. UnsafeMode can proceed with a partial view.
	slog.Debug("ensureSubscribed: incomplete bootstrap, retrying in background",
		"key", ownedKey, "unreachable_tips", skipped)

	state.incomplete.Store(true)
	go e.retryBootstrap(ownedKey, state, unique, isUnsafe)

	if isUnsafe {
		return nil
	}

	return ErrBootstrapIncomplete
}

// seedSubscribersFromDag derives the net subscriber set for key from its DAG
// and merges it into the subscription store, augmenting the NACK-response seeding done
// during the bootstrap probe. This recovers subscribers compacted into
// snapshots whose raw SubscriptionEffects are no longer in the chain.
//
// Replay the same boundary as data reconstruction: the LCA snapshot supplies
// one subscription per member, and effects above it carry the changes.
func (e *Engine) seedSubscribersFromDag(key string) {
	cs := e.index.ContainsInternal(key)
	if cs == nil {
		return
	}

	tips := cs.Tips()
	if len(tips) == 0 {
		return
	}

	d := newDag(e, key, "")
	if err := d.prepare(tips); err != nil {
		slog.Debug("seedSubscribersFromDag: prepare failed", "key", key, "error", err)

		return
	}

	balance := make(map[pb.NodeID]int)

	err := d.iterate(func(_ Tip, eff *pb.Effect) error {
		if state := eff.GetSnapshot().GetState(); state != nil {
			// The snapshot stores its author's remote peers. The author itself
			// is also subscribed at this frontier.
			author := eff.GetNodeId()
			balance[pb.NodeID(author)]++

			for id, present := range state.GetSubscribers() {
				if present && id != author {
					balance[pb.NodeID(id)]++
				}
			}
		}

		if sub := eff.GetSubscription(); sub != nil {
			peer := pb.NodeID(sub.GetSubscriberNodeId())
			if sub.GetUnsubscribe() {
				balance[peer]--
			} else {
				balance[peer]++
			}
		}

		return nil
	})
	if err != nil {
		slog.Debug("seedSubscribersFromDag: replay failed", "key", key, "error", err)

		return
	}

	for peer, count := range balance {
		if count != 0 {
			e.addPeerSubscriber(key, peer)
		}
	}
}

// Bootstrap admits each reconstructible advertised tip independently. Ingestion
// merges it and its associated bind projections with the current frontiers.
func (e *Engine) walkAndInstall(key string, tips []Tip) (installed, skipped int) {
	for _, tipOff := range tips {
		op := newClosureOperation(e, make(map[Tip]error))
		// Closure can finish at an absent history boundary. The advertised
		// root itself must be available before bootstrap publishes it.
		op.validateArrival = func() error {
			v := e.effectCache.getVertex(tipOff)
			if _, ok := op.reserveForPublication(key, tipOff, v); !ok {
				return fmt.Errorf("bootstrap tip %v: %w", tipOff, errEffectNotResident)
			}

			return nil
		}
		_, _, err := op.publish(key, []Tip{tipOff}, true)
		op.release()

		if err != nil {
			slog.Debug("walkAndInstall: skipping unreachable tip", "key", key, "tip", tipOff, "error", err)

			skipped++

			continue
		}

		installed++
	}

	return
}

// retryBootstrap re-attempts an incomplete bootstrap on a fixed
// cadence until the required advertised tips become
// reachable or the engine closes. On engine shutdown, fails the
// subscription state so any caller parked on <-state.ready unblocks
// and re-checks incomplete (returning ErrBootstrapIncomplete) rather
// than waiting until process exit.
func (e *Engine) retryBootstrap(key string, state *subscriptionState, nackTips []Tip, isUnsafe bool) {
	const maxRetries = 10
	for attempt := range maxRetries {
		if e.closed.Load() {
			break
		}

		time.Sleep(500 * time.Millisecond)

		if e.closed.Load() {
			break
		}

		installed, skipped := e.walkAndInstall(key, nackTips)
		if skipped == 0 || (isUnsafe && installed > 0) {
			slog.Debug("retryBootstrap: complete",
				"key", key, "installed", installed, "of", len(nackTips))

			e.seedSubscribersFromDag(key)
			if err := e.completeBootstrap(key, state); err != nil {
				slog.Error("finish subscription retry", "error", err)
			}

			return
		}

		slog.Debug("retryBootstrap: still incomplete",
			"key", key, "tips", len(nackTips), "attempt", attempt+1)
	}

	slog.Warn("retryBootstrap: giving up, clearing subscription for re-bootstrap",
		"key", key, "tips", len(nackTips))
	e.failBootstrap(key, state)
}

// effectiveReadTips preserves the visible history observed by the read.
// A losing bind contributes no value, but dropping it from the frontier
// makes admission mistake it for a new competitor on every subsequent write.
func (d *dag) effectiveReadTips(tips []Tip, invisible map[Tip]struct{}) ([]Tip, error) {
	hidden := func(t Tip, eff *pb.Effect) bool {
		if _, blocked := invisible[t]; blocked {
			return true
		}

		return eff.GetTxnId() != "" && eff.GetNoop() == nil && eff.GetTxnBind() == nil
	}
	for _, t := range tips {
		if !hidden(t, d.nodes[t].effect()) {
			continue
		}

		visible, err := d.engine.historicalFrontier(context.Background(), d.key, tips, func(t Tip, eff *pb.Effect) (bool, error) {
			return !hidden(t, eff), nil
		})
		if err != nil || len(visible) <= 1 {
			return visible, err
		}
		// A visible sibling can already cover the base of a hidden bind.
		frontier, _, err := normalizeTipCandidates(d.key, visible, nil, func(t Tip) (*vertex, error) {
			return d.nodes[t], nil
		})

		return frontier, err
	}

	return tips, nil
}

// reconstruct rebuilds the materialized state for a key from its effect DAG.
//
// Walks the effect graph from tips to the nearest snapshot using the dag
// walker, which produces a causally ordered sequence with fork-choice
// ordering baked in. Cross-key verdicts select value ancestry; transaction
// operations above the common snapshot are applied at their winning bind.
//
// Returns the reduced result and the number of effects walked.
func (e *Engine) reconstruct(key string, tips []Tip, txID string) (*pb.ReducedEffect, int, error) {
	return e.reconstructWithView(key, tips, txID, nil)
}

func (e *Engine) reconstructWithView(key string, tips []Tip, txID string, view *snapshotReadView) (*pb.ReducedEffect, int, error) {
	return e.reconstructRead(key, tips, txID, view, nil, nil)
}

func (e *Engine) reconstructRead(key string, tips []Tip, txID string, view *snapshotReadView, effective *[]Tip, pending *transactionSnapshot) (*pb.ReducedEffect, int, error) {
	slog.Debug("reconstruct: start", "key", key, "tips", tips, "txn_id", txID)

	var (
		result           *pb.ReducedEffect
		subRootEffects   []*pb.Effect
		count            int
		crossKeyWalked   int
		d                *dag
		err              error
		bindsByKey       map[string][]Tip
		snapshotVerdicts verdictMap
		atomicallyLost   map[string]struct{}
	)

	// result aliases a cached snapshot's State whenever the walk adopts one;
	// it must be cloned exactly once before any mutation, after which the
	// accumulation below owns it and reduces in place (reduceChainOwned).
	// Cloning per visited node instead is quadratic in chain length.
	resultFromSnapshot := false
	ensureResultOwned := func() {
		if resultFromSnapshot {
			result = cloneReduced(result)
			resultFromSnapshot = false
		}
	}

	// Use the same visibility decisions for discovery, fork choice and reduction.
	visibility := view
	if visibility == nil {
		visibility = &snapshotReadView{engine: e}
	}

	var walkedByKey map[string]int

	if view != nil {
		bindsByKey, snapshotVerdicts = view.anchors, view.verdicts

		atomicallyLost = view.lost
		if pending == nil {
			walkedByKey = view.walked
		}
	} else {
		walks := make(map[string]*bindWalk)

		bindsByKey, snapshotVerdicts, err = e.bindKeyClosure(key, tips, walks, visibility.isInvisible)
		if err != nil {
			return nil, 0, err
		}

		atomicallyLost, walkedByKey, err = e.losersOnKeysAt(bindsByKey, func(k string) []Tip {
			if k == key {
				return tips
			}

			return e.index.ContainsInternal(k).Tips()
		}, snapshotVerdicts, visibility.isInvisible, true, walks, nil)
		if err != nil {
			return nil, 0, err
		}
	}

	// Only diagnostics need a total across the other keys.
	debug := slog.Default().Enabled(context.Background(), slog.LevelDebug)
	if debug {
		for k, walked := range walkedByKey {
			if k != key {
				crossKeyWalked += walked
			}
		}
	}

	if debug && (len(bindsByKey) > 1 || len(atomicallyLost) > 0 || len(snapshotVerdicts) > 0) {
		closure := make([]string, 0, len(bindsByKey))
		for k := range bindsByKey {
			closure = append(closure, k)
		}

		lost := make([]string, 0, len(atomicallyLost))
		for txn := range atomicallyLost {
			lost = append(lost, txn)
		}

		verdictSrcs := make([]string, 0, len(snapshotVerdicts))
		for txn, entry := range snapshotVerdicts {
			verdictSrcs = append(verdictSrcs, fmt.Sprintf("%s=%s@%v", txn, entry.verdict.String(), entry.snapshotTip))
		}

		slog.Debug("reconstruct: cross-key closure",
			"key", key,
			"closure", closure,
			"atomically_lost", lost,
			"snapshot_verdicts", verdictSrcs,
			"cross_key_walked", crossKeyWalked)
	}

	d = newDag(e, key, txID)
	if pending != nil {
		d.checkpoint = pending.checkpoints[key]
	}

	d.lost = atomicallyLost
	if view != nil && (view.historical || txID != "") {
		d.compact = d.checkpoint == nil && len(d.lost) == 0 && txID != "" && e.index != nil
		err = d.prepare(tips)
	} else if len(d.lost) != 0 || txID != "" {
		// A loss on another key can change this value DAG with identical
		// local tips. Shared DAG caches and reclamation use structural edges.
		err = d.prepare(tips)
		if errors.Is(err, errEffectNotResident) {
			err = d.ingest(tips)
		}
	} else {
		err = e.prepareDag(d, key, tips)
	}

	if err != nil {
		return nil, 0, err
	}

	// Propagate HorizonSet invisibility along DAG dep edges. A visible
	// bind whose causal chain reaches an invisible bind cannot be
	// honored: its writes describe a state that's only consistent if
	// the ancestor's pending verdict resolves WON. Until that verdict
	// lands, including the descendant while skipping the ancestor would
	// surface a "future without its past" (Elle :incompatible-order).
	// Walk d.topoOrder (parents before children, includes tx-data tips
	// iterate filters from the processor stream) and mark every tip
	// that transitively depends on an invisible bind.
	var dependsOnInvisible map[Tip]struct{}

	if view != nil || visibility.sawInvisible || (e.horizon != nil && !e.horizon.Empty()) {
		dependsOnInvisible = make(map[Tip]struct{})

		for _, t := range d.topoOrder {
			eff := d.nodes[t].effect()
			if txID != "" && view != nil {
				e.observeTemporal(t, eff, false)
			}

			if eff.GetTxnBind() != nil && visibility.isInvisible(eff.GetTxnId()) {
				dependsOnInvisible[t] = struct{}{}

				continue
			}

			for ref := range d.nodes[t].valueDeps(key, nil) {
				if _, ok := dependsOnInvisible[r(ref)]; ok {
					dependsOnInvisible[t] = struct{}{}

					break
				}
			}
		}
	}

	batches := d.boundValueEffects(dependsOnInvisible)

	var fold latchFold
	if d.foldLatches {
		fold.ancestry = &causalIndex{key: key, ids: make(map[Tip]int), load: func(t Tip) (*pb.Effect, error) { return d.nodes[t].effect(), nil }}
	}

	apply := func(tip Tip, batch []*pb.Effect) {
		if d.foldLatches {
			for _, eff := range batch {
				fold.add(tip, eff)
			}

			return
		}

		ensureResultOwned()

		result = reduceChainOwned(result, batch)
	}

	err = d.iterate(func(tip Tip, eff *pb.Effect) error {
		count++

		if snap := eff.GetSnapshot(); snap != nil && snap.GetState() != nil {
			fold.items = nil
			result = snap.GetState()
			resultFromSnapshot = true

			return nil
		}

		if eff.GetSubscription() != nil && len(eff.GetDeps()) == 0 {
			subRootEffects = append(subRootEffects, eff)

			return nil
		}

		if bind := eff.GetTxnBind(); bind != nil {
			if _, blocked := dependsOnInvisible[tip]; blocked {
				return nil
			}

			if _, lost := atomicallyLost[eff.GetTxnId()]; lost {
				if entry, fromSnap := snapshotVerdicts[eff.GetTxnId()]; fromSnap && entry.verdict == pb.Verdict_LOST {
					slog.Debug("reconstruct: skip bind (snapshot verdict LOST)",
						"key", key, "txn", eff.GetTxnId(),
						"snapshot", entry.snapshotTip)
				} else {
					slog.Debug("reconstruct: skip bind (atomically lost)", "key", key, "txn", eff.GetTxnId())
				}

				return nil
			}

			if entry, fromSnap := snapshotVerdicts[eff.GetTxnId()]; fromSnap && entry.verdict == pb.Verdict_WON {
				slog.Debug("reconstruct: include bind (snapshot verdict WON)",
					"key", key, "txn", eff.GetTxnId(),
					"snapshot", entry.snapshotTip)
			} else {
				slog.Debug("reconstruct: include bind", "key", key, "txn", eff.GetTxnId())
			}

			apply(tip, batches[tip])

			return nil
		}

		apply(tip, []*pb.Effect{eff})

		return nil
	})
	if err != nil {
		return nil, 0, err
	}

	if len(fold.items) > 0 {
		ensureResultOwned()

		result = fold.reduce(result)
	}

	if effective != nil {
		*effective, err = d.effectiveReadTips(tips, dependsOnInvisible)
		if err != nil {
			return nil, 0, err
		}
	}

	if count == 0 {
		return nil, 0, nil
	}

	if len(subRootEffects) > 0 {
		ensureResultOwned()

		result = reduceChainOwned(result, subRootEffects)
	}

	// A walk that adopted a snapshot with no reduction after it would return
	// the pooled effect's State itself; callers hand the result to
	// filterSnapshot, which writes fields. No-op when reductions already own
	// the result, so the single-clone invariant holds.
	ensureResultOwned()

	slog.Debug("reconstruct: done", "key", key, "txn_id", txID,
		"count", count, "cross_key_walked", crossKeyWalked,
		"result_nil", result == nil)

	// A partial value cannot stand in for the full frontier in a snapshot.
	if len(dependsOnInvisible) != 0 {
		return result, 0, nil
	}

	// A snapshot can compact only this key's history. Cross-key evidence
	// contributes to reconstruction cost, not this key's snapshot threshold.
	return result, len(d.topoOrder), nil
}

// walkBindEvidence follows the same common-snapshot boundary as reconstruction.
// Cross-key projections participate in boundary selection alongside indexed tips.
// A nil visitor requests just the graph for conflict heads.
func (e *Engine) walkBindEvidence(key string, tips []Tip, visit func(Tip, *pb.Effect)) error {
	_, err := e.walkBindEvidenceAt(key, tips, visit)

	return err
}

// Ingestion owns hydration. Readers may retry missing records, but certification
// uses this same resident selection without fetching any additional history.
func (d *dag) bindEvidence(tips []Tip) (evidenceGraph, error) {
	d.nodes = make(map[Tip]*vertex)
	d.topoOrder = nil
	d.lcaTip = Tip{}

	paths, err := d.profiledCollectPaths(tips, true, nil, bindEvidenceWalk)
	defer paths.recycle()

	if err != nil {
		return nil, err
	}

	if d.lcaTip != (Tip{}) {
		d.topoOrder = d.topoOrder[paths[d.lcaTip].order:]
	}
	// Only the suffix is evidence. Missing records outside it are irrelevant.
	nodes := make(evidenceGraph, len(d.topoOrder))
	for _, tip := range d.topoOrder {
		nodes[tip] = d.nodes[tip].effect()
		if nodes[tip] == nil {
			err = errEffectNotResident
		}
	}

	if d.lcaTip != (Tip{}) {
		nodes[d.lcaTip] = nil
	}

	return nodes, err
}

func (e *Engine) walkBindEvidenceAt(key string, tips []Tip, visit func(Tip, *pb.Effect)) (evidenceGraph, error) {
	d := newDag(e, key, "")
	failed := make(map[Tip]error)

	var nodes evidenceGraph

	load := func(t Tip) *pb.Effect {
		if eff := d.nodes[t].effect(); eff != nil {
			return eff
		}

		if _, attempted := failed[t]; attempted {
			return nil
		}

		eff, err := e.getEffect(key, t)
		if err != nil {
			failed[t] = err
		}

		return eff
	}

	for {
		var err error

		nodes, err = d.bindEvidence(tips)
		if err == nil {
			break
		}

		if !errors.Is(err, errEffectNotResident) {
			return nil, err
		}

		loaded := false

		for _, tip := range d.topoOrder {
			if d.nodes[tip] == nil && load(tip) != nil {
				loaded = true
			}
		}

		if !loaded {
			break
		}
	}

	// The selected state snapshot is inclusive. PrevSnapshot is not a
	// dependency and must not reopen history below that boundary.
	if visit != nil {
		for _, t := range d.topoOrder {
			if eff := load(t); eff != nil {
				visit(t, eff)
			}
		}
	}

	var failures []error

	for t, err := range failed {
		if _, seen := nodes[t]; seen {
			failures = append(failures, fmt.Errorf("required history %v: %w: %w", t, errEffectNotResident, err))
		}
	}

	return nodes, errors.Join(failures...)
}

// bindKeyClosure widens outward from startKey along bind cross-key links
// until a fixed point. A bind is atomic across every key it touches, so
// determining its outcome may require discovering competitors on other
// keys unless a proof already supplies the outcome.
//
// As each new key K' enters the closure, ensureSubscribed(K') is called
// synchronously. Without it, the local index has no tipset for K' and
// losersOnKey can't see any competitors there — the bind would silently
// surface as a winner. Failing the read on bootstrap error is correct:
// we can't reconstruct K without authoritative state on K'.
//
// The returned map contains every closure key and its unresolved bind anchors.
func (e *Engine) bindKeyClosure(startKey string, startTips []Tip, walks map[string]*bindWalk, isInvisible func(string) bool) (map[string][]Tip, verdictMap, error) {
	return e.bindKeyClosureWithVerdicts([]string{startKey}, func(key string) ([]Tip, error) {
		// Reconstruct the captured frontier. A later index update may introduce
		// unrelated history or hide a competitor from this read.
		if key == startKey {
			return startTips, nil
		}

		if err := e.ensureSubscribed(key); err != nil {
			return nil, err
		}

		return e.index.ContainsInternal(key).Tips(), nil
	}, walks, nil, isInvisible)
}

// bindWalk belongs to one discovery pass. Fork choice can reuse its bind
// envelopes and the verdicts already harvested for these exact inputs.
type bindWalk struct {
	frontier, anchors []Tip
	nodes             evidenceGraph
	binds             []Tip
	visited           int
}

// Seed discovery with decisions already made by the publishing transaction.
// Its own bind need not reopen every participant for each compacted key.
func (e *Engine) bindKeyClosureWithVerdicts(startKeys []string, tipsFor func(string) ([]Tip, error), walks map[string]*bindWalk, verdicts verdictMap, isInvisible func(string) bool) (map[string][]Tip, verdictMap, error) {
	if verdicts == nil {
		verdicts = make(verdictMap)
	}

	bindsByKey := make(map[string][]Tip)

	var queue []string

	queued := make(map[string]bool)
	for _, key := range startKeys {
		if !queued[key] {
			bindsByKey[key] = nil
			queue = append(queue, key)
			queued[key] = true
		}
	}

	// Visit participant frontiers before using foreign binds as starting
	// points. A settled outcome on a sibling key can make an otherwise
	// unreachable branch below this key's state snapshot unnecessary.
	type location struct {
		key string
		tip Tip
	}

	anchored := make(map[location]string)

	var (
		pending  []location
		failures map[string]error
	)

	enqueue := func(key string) {
		if !queued[key] {
			queue = append(queue, key)
			queued[key] = true
		}
	}

	for {
		if len(queue) == 0 {
			// A later round can prove a previously admitted bind. Discard its
			// anchor and recompute that walk, including any missing dependencies.
			for key, tips := range bindsByKey {
				if len(tips) == 0 {
					continue
				}

				remaining := slices.DeleteFunc(tips, func(t Tip) bool {
					return verdicts[anchored[location{key, t}]].proven
				})
				if len(remaining) != len(tips) {
					bindsByKey[key] = remaining
					enqueue(key)
				}
			}

			for _, a := range pending {
				if verdicts[anchored[a]].proven {
					continue
				}
				// A snapshot common to the indexed tips may not cover this bind.
				// Select the boundary again with the projection included.
				bindsByKey[a.key] = append(bindsByKey[a.key], a.tip)
				enqueue(a.key)
			}

			pending = pending[:0]

			if len(queue) == 0 {
				break
			}
		}

		k := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		queued[k] = false

		frontier, err := tipsFor(k)
		if err != nil {
			return nil, nil, err
		}

		walk := bindWalk{frontier: frontier, anchors: bindsByKey[k]}

		var proofErr error

		nodes, err := e.walkBindEvidenceAt(k, slices.Concat(frontier, walk.anchors), func(t Tip, eff *pb.Effect) {
			walk.visited++
			// Follow local ancestry to the visible base, but only visible
			// binds can introduce competition on other keys.
			if eff.GetTxnBind() != nil && (isInvisible == nil || !isInvisible(eff.GetTxnId())) {
				walk.binds = append(walk.binds, t)
			}

			if eff.GetSnapshot() != nil {
				proofErr = errors.Join(proofErr, e.harvestProofVerdicts(t, eff, verdicts))
			}
		})

		if proofErr != nil {
			return nil, nil, proofErr
		}

		if walks != nil {
			if err == nil {
				walk.nodes = nodes
				walks[k] = &walk
			} else {
				delete(walks, k)
			}
		}

		for _, t := range walk.binds {
			eff := nodes[t]
			// An owned proof supplies the historical cross-key outcome without
			// reopening another key's compacted value DAG. Bare cached labels
			// retain the legacy discovery path.
			if bind := eff.GetTxnBind(); bind != nil && !verdicts[eff.GetTxnId()].proven {
				for _, kb := range bind.GetKeys() {
					other := bindKeyString(kb)

					anchor := location{other, t}
					if _, seen := anchored[anchor]; other == k || seen {
						continue
					}

					anchored[anchor] = eff.GetTxnId()
					pending = append(pending, anchor)

					if _, known := bindsByKey[other]; !known {
						bindsByKey[other] = nil
						enqueue(other)
					}
				}
			}
		}

		if err != nil {
			if len(walk.anchors) == 0 {
				return nil, nil, err
			}

			if failures == nil {
				failures = make(map[string]error)
			}

			failures[k] = err
		} else {
			delete(failures, k)
		}
	}

	for _, err := range failures {
		return nil, nil, err
	}

	return bindsByKey, verdicts, nil
}

// losersOnKey returns the txnIDs of binds on `key` that lost fork choice,
// plus the count of effects walked. Binds with a LOST verdict in any
// reachable snapshot (or in snapshotVerdicts from the caller) bypass the
// pairwise hash comparison. WON only records a decision against the competitors
// known to that snapshot, so those binds still run pairwise hash + predicate
// refinement against concurrent binds. extraTips augments the starting set with bind envelopes
// the caller harvested on other closure keys.
func (e *Engine) losersOnKey(key string, extraTips []Tip, snapshotVerdicts verdictMap) (map[string]struct{}, int, error) {
	var isInvisible func(string) bool
	if e.horizon != nil && !e.horizon.Empty() {
		isInvisible = e.horizon.IsInvisible
	}

	return e.losersOnKeyAt(key, e.index.ContainsInternal(key).Tips(), extraTips, snapshotVerdicts, isInvisible, true)
}

func (e *Engine) losersOnKeyAt(key string, tips, extraTips []Tip, snapshotVerdicts verdictMap, isInvisible func(string) bool, reportConflicts bool) (map[string]struct{}, int, error) {
	losers, walked, _, err := e.forkChoicesOnKeyAt(key, tips, extraTips, snapshotVerdicts, isInvisible, reportConflicts, nil, nil, nil)

	return losers, walked, err
}

// losersOnKeysAt uses the existing per-key walks to discover conflict edges,
// then resolves them in hash priority across the whole transaction closure.
// A bind that loses on one key cannot eliminate another bind on a different
// key. Cached verdicts skip work; they do not change this ordering.
func (e *Engine) losersOnKeysAt(anchors map[string][]Tip, tipsFor func(string) []Tip, verdicts verdictMap, isInvisible func(string) bool, report bool, walks map[string]*bindWalk, packaged map[Tip]*pb.Effect) (map[string]struct{}, map[string]int, error) {
	competitors := make(map[string][]string)
	walked := make(map[string]int, len(anchors))
	losses := make(map[string]bool)

	for key, extra := range anchors {
		_, count, observed, err := e.forkChoicesOnKeyAt(key, tipsFor(key), extra, verdicts, isInvisible, report, func(winner, loser string) {
			competitors[loser] = append(competitors[loser], winner)
		}, walks, packaged)
		if err != nil {
			return nil, nil, err
		}

		walked[key] = count
		// A reused walk returns nil here. Shared losses are folded once below.
		// Indexes may advance after closure discovery. Preserve cached losses
		// found by this walk, without retaining its provisional pairwise losers.
		for txn, entry := range observed {
			if entry.verdict == pb.Verdict_LOST {
				losses[txn] = true
			}
		}
	}

	for txn, entry := range verdicts {
		if entry.verdict == pb.Verdict_LOST {
			losses[txn] = true
		}
	}

	var loses func(string) bool

	loses = func(txn string) bool {
		if lost, known := losses[txn]; known {
			return lost
		}
		// Edges always point to strictly smaller fork-choice hashes, so this
		// recursion is acyclic. Each transaction is evaluated once, after all
		// higher-priority competitors it needs have been evaluated.
		lost := false

		for _, other := range competitors[txn] {
			if !loses(other) {
				lost = true

				break
			}
		}

		losses[txn] = lost

		return lost
	}
	losers := make(map[string]struct{})

	for txn := range competitors {
		loses(txn)
	}

	for txn, lost := range losses {
		if lost {
			losers[txn] = struct{}{}
		}
	}

	return losers, walked, nil
}

func (e *Engine) forkChoicesOnKeyAt(key string, tips, extraTips []Tip, snapshotVerdicts verdictMap, isInvisible func(string) bool, reportConflicts bool, compete func(winner, loser string), walks map[string]*bindWalk, packaged map[Tip]*pb.Effect) (map[string]struct{}, int, verdictMap, error) {
	losers := make(map[string]struct{})

	startTips := append([]Tip(nil), tips...)

	if len(extraTips) > 0 {
		seen := make(map[Tip]struct{}, len(startTips))
		for _, t := range startTips {
			seen[t] = struct{}{}
		}

		for _, t := range extraTips {
			if _, ok := seen[t]; ok {
				continue
			}

			seen[t] = struct{}{}
			startTips = append(startTips, t)
		}
	}

	if len(startTips) == 0 {
		return losers, 0, nil, nil
	}

	// Reused walks visit only binds. Share their verdicts until a fresh
	// walk encounters a snapshot, keeping any new evidence local to this key.
	verdicts := snapshotVerdicts

	var local verdictMap

	type seenBind struct {
		txnID      string
		bindOffset Tip // bind anchor offset (the TransactionalBindEffect's own offset)
		newTip     Tip
		hash       []byte
	}

	var binds []seenBind

	walked := 0

	var proofErr error

	visit := func(t Tip, eff *pb.Effect) {
		walked++

		if snap := eff.GetSnapshot(); snap != nil && packaged == nil {
			if local == nil {
				local = make(verdictMap, len(snapshotVerdicts))
				maps.Copy(local, snapshotVerdicts)
				verdicts = local
			}

			if proofErr == nil {
				proofErr = e.harvestProofVerdicts(t, eff, local)
			}
		}

		if bind := eff.GetTxnBind(); bind != nil && (isInvisible == nil || !isInvisible(eff.GetTxnId())) {
			for _, kb := range bind.GetKeys() {
				if string(kb.GetKey()) == key && r(kb.GetNewTip()) != (Tip{}) {
					binds = append(binds, seenBind{
						txnID:      eff.GetTxnId(),
						bindOffset: t,
						newTip:     r(kb.GetNewTip()),
						hash:       eff.GetForkChoiceHash(),
					})

					break
				}
			}
		}
	}

	walk := walks[key]

	nodes := evidenceGraph(packaged)
	if packaged != nil {
		// Explicit proof membership, not a value frontier. Never expand data
		// ancestry or trust the cached labels when recomputing this proof.
		for _, t := range startTips {
			visit(t, packaged[t])
		}
	} else if walk != nil && slices.Equal(tips, walk.frontier) && slices.Equal(extraTips, walk.anchors) {
		nodes = walk.nodes
		for _, t := range walk.binds {
			visit(t, nodes[t])
		}

		walked = walk.visited
	} else {
		var err error

		nodes, err = e.walkBindEvidenceAt(key, startTips, visit)
		if err != nil || proofErr != nil {
			return nil, walked, nil, errors.Join(err, proofErr)
		}
	}

	type bindWithSource struct {
		seenBind

		verdictSrc Tip
	}

	var candidates []seenBind

	verdictAdjudicated := make(map[string]bindWithSource)

	for _, b := range binds {
		if entry, ok := verdicts[b.txnID]; ok {
			verdictAdjudicated[b.txnID] = bindWithSource{seenBind: b, verdictSrc: entry.snapshotTip}
			if entry.verdict == pb.Verdict_LOST {
				losers[b.txnID] = struct{}{}
			}

			if verdicts.adjudicated(b.txnID) {
				continue
			}
		}

		candidates = append(candidates, b)
	}

	if len(candidates) < 2 {
		return losers, walked, local, nil
	}

	// Discover higher-priority competitors first. A single-key evaluation
	// skips eliminated binds; a cross-key evaluation collects the conflict
	// edges and resolves them after every key's evidence has been gathered.
	slices.SortFunc(candidates, func(a, b seenBind) int { return bytes.Compare(a.hash, b.hash) })

	candidateTips := make([]Tip, len(candidates))
	for i, b := range candidates {
		candidateTips[i] = b.bindOffset
	}

	// Both ancestry and predicate evidence must stay inside discovery.
	ancestry := nodes.ancestry(key)
	ancestry.add(candidateTips...)

	// Check reporting eligibility once per envelope for this scan, and defer
	// document reads and effects until adjudication is complete.
	var reportable map[Tip]bool
	if reportConflicts && !strings.HasPrefix(key, conflictKeyPrefix) && len(candidates) > 1 {
		reportable = make(map[Tip]bool, len(candidates))
		for _, b := range candidates {
			if verdicts[b.txnID].verdict == pb.Verdict_WON {
				reportable[b.bindOffset] = e.unresolvedConflictTip(key, b.bindOffset, startTips, nodes, ancestry, walks)
			}
		}
	}

	type conflictPair struct {
		binds [2]Tip
		txns  [2]string
	}

	var conflicts []conflictPair

	seenConflicts := make(map[[2]string]struct{})

	// Evidence belongs to a candidate, not a pair. Collect it at most once
	// in this read, including when many concurrent candidates are disjoint.
	proofs := make([]*predicateEvidence, len(candidates))
	proof := func(i int) *predicateEvidence {
		if proofs[i] == nil {
			b := candidates[i]
			projection := collectTxnEffects(b.txnID, key, nodes.load, b.newTip)
			proofs[i] = &projection
		}

		return proofs[i]
	}

	chains := ancestry.candidateChains(candidateTips)

	// Only concurrent intervals can compete. Sequential prefixes and suffixes
	// are skipped even when other writers have forked elsewhere in history.
candidateLoop:
	for i := range candidates {
		b := &candidates[i]
		for _, chain := range chains {
			first, last := ancestry.concurrentRange(b.bindOffset, chain, candidateTips)
			for _, j := range chain[first:last] {
				if i == j {
					continue
				}

				other := &candidates[j]
				_, otherLost := losers[other.txnID]
				otherLost = otherLost && compete == nil
				// Conflict diagnostics still report every incompatible pair
				// with cached WON evidence, even if one is now eliminated.
				if otherLost && (!reportable[b.bindOffset] || !reportable[other.bindOffset]) {
					continue
				}

				if ancestry.cyclic && (ancestry.reaches(b.bindOffset, other.bindOffset) || ancestry.reaches(other.bindOffset, b.bindOffset)) {
					continue
				}

				if !ForkChoiceLess(other.hash, b.hash) {
					continue
				}

				if other.txnID != "" && b.txnID != "" {
					otherProof, ourProof := proof(j), proof(i)

					conflict, bothHadEvidence := predicateEvidenceConflict(*otherProof, *ourProof)
					if bothHadEvidence && !conflict {
						continue
					}
				}

				if compete != nil {
					compete(other.txnID, b.txnID)
				}

				if !otherLost {
					losers[b.txnID] = struct{}{}
				}

				canReport := reportable[b.bindOffset]
				if canReport && reportable[other.bindOffset] {
					pair := [2]string{b.txnID, other.txnID}
					if pair[1] < pair[0] {
						pair[0], pair[1] = pair[1], pair[0]
					}

					if _, seen := seenConflicts[pair]; !seen {
						seenConflicts[pair] = struct{}{}

						conflicts = append(conflicts, conflictPair{
							binds: [2]Tip{b.bindOffset, other.bindOffset},
							txns:  [2]string{b.txnID, other.txnID},
						})
					}
				}

				// Reporting needs every competing WON pair, even after this
				// candidate has already lost to another transaction.
				if !canReport && compete == nil {
					continue candidateLoop
				}
			}
		}
	}

	checks := make(map[string]conflictDocumentCheck)
	for _, pair := range conflicts {
		if err := e.emitConflict(key, pair.binds[0], pair.binds[1], checks); err != nil {
			slog.Warn("conflict report emission failed", "key", key, "txn", pair.txns[0], "competing_txn", pair.txns[1], "error", err)
		}
	}

	if len(binds) > 0 && slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		seen := make([]string, 0, len(binds))
		for _, b := range binds {
			hashPrefix := ""
			if len(b.hash) >= 4 {
				hashPrefix = fmt.Sprintf("%x", b.hash[:4])
			}

			suffix := ""

			if adj, ok := verdictAdjudicated[b.txnID]; ok {
				v := verdicts[b.txnID].verdict
				suffix = fmt.Sprintf(" verdict=%s src=%v", v.String(), adj.verdictSrc)
			}

			seen = append(seen, fmt.Sprintf("%s@%v#%s%s", b.txnID, b.newTip, hashPrefix, suffix))
		}

		loserList := make([]string, 0, len(losers))
		for txn := range losers {
			loserList = append(loserList, txn)
		}

		slog.Debug("losersOnKey: verdict",
			"key", key,
			"binds_seen", seen,
			"losers", loserList,
			"snapshot_adjudicated", len(verdictAdjudicated),
			"pairwise_candidates", len(candidates))
	}

	return losers, walked, local, nil
}

// boundValueEffects assigns the admitted suffix to its bind in reverse
// topological order. Only dependencies reachable from the bind's per-key
// NewTip belong to its batch. Rejected binds and history folded into the
// LCA contribute no operations. Reduction still places the batch at the
// bind's position relative to concurrent effects.
func (d *dag) boundValueEffects(invisible map[Tip]struct{}) map[Tip][]*pb.Effect {
	var (
		owners  map[Tip]Tip
		batches map[Tip][]*pb.Effect
	)

	for _, tip := range slices.Backward(d.topoOrder) {
		if tip == d.lcaTip {
			continue
		}

		eff := d.nodes[tip].effect()
		if eff.GetTxnBind() != nil {
			if _, blocked := invisible[tip]; blocked {
				continue
			}

			if _, loses := d.lost[eff.GetTxnId()]; loses {
				continue
			}

			if owners == nil {
				owners = make(map[Tip]Tip)
				batches = make(map[Tip][]*pb.Effect)
			}

			for ref := range d.nodes[tip].valueDeps(d.key, nil) {
				if dep := d.nodes[r(ref)].effect(); dep != nil && dep.GetTxnId() == eff.GetTxnId() {
					owners[r(ref)] = tip
				}
			}

			continue
		}

		bind, bound := owners[tip]
		if !bound {
			continue
		}

		if eff.GetSnapshot() == nil {
			batches[bind] = append(batches[bind], eff)
		}

		for _, dep := range eff.GetDeps() {
			if parent := d.nodes[r(dep)].effect(); parent != nil && parent.GetTxnId() == eff.GetTxnId() {
				owners[r(dep)] = bind
			}
		}
	}

	for _, batch := range batches {
		slices.Reverse(batch)
	}

	return batches
}

// collectBindEffects returns complete per-key transaction operations for
// conflict detection and reporting. Walks from the bind's NewTip following deps until it
// reaches the ConsumedTips (the pre-transaction state), collecting only
// effects that belong to the same transaction.
func (e *Engine) collectBindEffects(bindEff *pb.Effect, key string) ([]*pb.Effect, error) {
	return collectBindEffects(bindEff, key, func(t Tip) (*pb.Effect, error) { return e.getEffect(key, t) })
}

func collectBindEffects(bindEff *pb.Effect, key string, load func(Tip) (*pb.Effect, error)) ([]*pb.Effect, error) {
	bind := bindEff.GetTxnBind()
	txnID := bindEff.GetTxnId()

	var newTip Tip

	consumed := make(map[Tip]bool)

	for _, kb := range bind.GetKeys() {
		if string(kb.GetKey()) == key {
			newTip = r(kb.GetNewTip())
			for _, ct := range fromPbRefs(kb.GetConsumedTips()) {
				consumed[ct] = true
			}

			break
		}
	}

	var zero Tip
	if newTip == zero {
		return nil, nil
	}

	// Walk from NewTip back to ConsumedTips, collecting txn effects
	var effects []*pb.Effect

	visited := make(map[Tip]bool)

	stack := []Tip{newTip}
	for len(stack) > 0 {
		t := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if visited[t] || consumed[t] || t == zero {
			continue
		}

		visited[t] = true

		eff, err := load(t)
		if err != nil {
			return nil, err
		}

		if eff.GetTxnId() != txnID || !effectHasAddress(eff, key) {
			continue
		}

		effects = append(effects, eff)
		for _, dep := range eff.GetDeps() {
			stack = append(stack, r(dep))
		}
	}

	// Reverse: we walked tip→root, need root→tip for ReduceChain
	for i, j := 0, len(effects)-1; i < j; i, j = i+1, j-1 {
		effects[i], effects[j] = effects[j], effects[i]
	}

	return effects, nil
}

// getEffect returns the deserialized Effect at the given offset, fetching
// from the effect cache, peers, or the cloud CDN as needed. key is the key
// the walk runs on — it picks the fetch source order via fetchHint — and may
// be "" when the caller has no single-key context (cross-key bind
// adjudication), which defaults to peers-first.
func (e *Engine) getEffect(key string, offset Tip) (*pb.Effect, error) {
	return e.getEffectWithPins(key, offset, nil)
}

func (e *Engine) getEffectWithPins(key string, offset Tip, pins *[]Tip) (*pb.Effect, error) {
	if e.effectCache != nil {
		if cached, ok := e.effectCache.Get(offset); ok && (pins == nil || e.effectCache.incref(offset)) {
			if pins != nil {
				*pins = append(*pins, offset)
			}

			return cached, nil
		}
	}

	// Not in cache — try to fetch from remote
	if e.broadcaster == nil {
		return nil, fmt.Errorf("getEffect: offset %d not cached and no broadcaster", offset)
	}

	fetchedData, fetchErr := e.fetchEffect(key, toPbRef(offset), e.fetchHint(key))
	if fetchErr != nil {
		return nil, fmt.Errorf("getEffect: offset %d fetch failed: %w", offset, fetchErr)
	}

	if storeErr := e.storeWireData(offset, fetchedData, pins); storeErr != nil {
		return nil, fmt.Errorf("getEffect: failed to store fetched offset %d: %w", offset, storeErr)
	}
	// storeWireData puts it in effectCache; try again
	if e.effectCache != nil {
		if cached, ok := e.effectCache.Get(offset); ok {
			return cached, nil
		}
	}
	// Fallback: parse wire data directly
	eff, parseErr := parseWireEffect(fetchedData)
	if parseErr != nil {
		return nil, fmt.Errorf("getEffect: offset %d parse failed: %w", offset, parseErr)
	}

	return eff, nil
}

// parseWireEffect parses an effect from wire format bytes:
// [4-byte LE keyLen][key][protoData]
func parseWireEffect(wireData []byte) (*pb.Effect, error) {
	if len(wireData) <= 4 {
		return nil, fmt.Errorf("wire data too short: %d bytes", len(wireData))
	}

	keyLen := binary.LittleEndian.Uint32(wireData[:4])

	var protoData []byte
	if keyLen > 0 && uint32(len(wireData)) >= 4+keyLen {
		protoData = wireData[4+keyLen:]
	} else {
		protoData = wireData
	}

	eff := &pb.Effect{}
	if err := UnmarshalEffect(protoData, eff); err != nil {
		return nil, err
	}

	return eff, nil
}
