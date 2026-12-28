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

// Package vertexpool stores resident effects and tracks their references.
package vertexpool

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/puzpuzpuz/xsync/v4"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/memsize"
)

type Tip = keytrie.EffectRef

// vertexOverhead accounts for the wrapper and conservative concurrent-map slack.
var vertexOverhead = memsize.Alloc(int64(unsafe.Sizeof(Vertex{}))) + 96

// Vertex holds one immutable effect and its residency-specific bookkeeping.
// refs counts creation ownership and cached read-DAG pins. Whole-key eviction
// releases creation ownership; displacing a read DAG releases its pins.
type Vertex struct {
	eff      *pb.Effect
	bindKeys map[string]*pb.TransactionalBindEffect_KeyBind // immutable, indexed by complete trie address
	size     int64
	refs     atomic.Int32
	// isRoot means missing ancestry beyond this vertex need not be fetched.
	// Resident dependencies still participate in traversal and consumption.
	// Protected by creationMu.
	isRoot bool
	// A disk package can end at a shared bind on just one projection.
	// Protected by creationMu alongside isRoot.
	bindRoots map[string]struct{}
	// Temporal completion belongs to this resident copy, so eviction also
	// discards the bookkeeping. Bits are set only after evidence publication.
	temporal   atomic.Uint32
	creationMu sync.Mutex
	// Completed dependency discovery. Ownership remains specific to each key.
	explored atomic.Bool
}

// immutableKeyString borrows an engine-owned address. The string keeps
// the bytes alive after eviction. Never use on mutable or pooled input.
func immutableKeyString(key []byte) string {
	return unsafe.String(unsafe.SliceData(key), len(key))
}

func bindKeyString(kb *pb.TransactionalBindEffect_KeyBind) string {
	return immutableKeyString(kb.GetKey())
}

// Build before publication so readers need only the resident vertex.
func NewVertex(eff *pb.Effect) *Vertex {
	v := &Vertex{eff: eff}

	keys := eff.GetTxnBind().GetKeys()
	if len(keys) == 0 {
		return v
	}

	v.bindKeys = make(map[string]*pb.TransactionalBindEffect_KeyBind, len(keys))

	v.size += memsize.Map(len(keys), int64(unsafe.Sizeof("")+unsafe.Sizeof(keys[0])))
	for _, kb := range keys {
		v.bindKeys[bindKeyString(kb)] = kb
	}

	return v
}

// A missing dependency remains a nil effect throughout reconstruction.
func (v *Vertex) Effect() *pb.Effect {
	if v == nil {
		return nil
	}

	return v.eff
}

func (v *Vertex) HasAddress(key string) bool {
	if v.eff.GetTxnBind() != nil {
		_, ok := v.bindKeys[key]

		return ok
	}

	return string(v.eff.GetIKey()) == key
}

// Pool stores immutable effects by tip. Callers choose which keys to evict
// and when to drain the queue of unreferenced vertices.
type Pool struct {
	vertexBytes     atomic.Int64
	admissionGate   sync.RWMutex
	admissionShards [64]admissionShard
	evictionEpoch   atomic.Uint64

	m *xsync.Map[Tip, *Vertex]

	// reclaimQueue holds tips whose refcount just transitioned to zero — the
	// candidates the governor's per-tick DrainReclaim frees without ever scanning
	// the whole map. This is the sole reclaim mechanism: there is no full-map
	// fallback, at any pressure level, because every path to refs==0 enqueues
	// here — the two decrement sites (decref, DecrefChainNode) and born-at-zero
	// cache puts (PutSizedCache) — so the queue is by construction the complete
	// set of reclaimable vertices. Completeness is enforced by
	// TestRefcount_EvictAllReclaimsPool (evict every key, then the pool must be
	// empty); a future decrement site that forgets to enqueue fails that test
	// rather than silently leaking. The single governor goroutine consumes;
	// reclaimPending counts enqueued-but-undrained entries so the consumer
	// dequeues exactly the available set (UMPSCQueue.Dequeue blocks on empty, has
	// no Len). A stale or duplicate entry is harmless: DrainReclaim's
	// CAS(0→tombstone) fails on a re-referenced vertex and delete no-ops on an
	// absent one. UMPSCQueue's slot retention (it never zeroes dequeued items) is
	// safe here, unlike for evictedKey: Tip is a pointer-free value, so a retained
	// slot pins nothing.
	reclaimQueue   *xsync.UMPSCQueue[Tip]
	reclaimPending atomic.Int64

	hits   lookupCounter
	misses lookupCounter
	// reclaimed counts vertices freed by reclaimUnreferenced (refs-0 below-LCA
	// history and orphans) — pure storage churn, not cache eviction. delete()
	// is its only increment site. coldEvictions counts keys the index's bounded
	// sweep actually evicted under memory pressure (the real "evicted_keys"),
	// bumped once per victim in onLeafEvicted. These were conflated before: the
	// old single "evictions" counter only ever saw reclaim churn, so cold-key
	// eviction was invisible in telemetry.
	reclaimed     atomic.Uint64
	coldEvictions atomic.Uint64
}

func New() *Pool {
	return &Pool{
		m:            xsync.NewMap[Tip, *Vertex](),
		reclaimQueue: xsync.NewUMPSCQueue[Tip](),
	}
}

// Get returns the effect at tip.
func (p *Pool) Get(tip Tip) (*pb.Effect, bool) {
	v, ok := p.m.Load(tip)
	if !ok {
		p.misses.Add(1)

		return nil, false
	}

	p.hits.Add(1)

	return v.eff, true
}

func (p *Pool) GetVertex(tip Tip) *Vertex {
	v, ok := p.m.Load(tip)
	if !ok || v.refs.Load() < 0 {
		p.misses.Add(1)

		return nil
	}

	p.hits.Add(1)

	return v
}

func (v *Vertex) RootFor(key string) bool {
	v.creationMu.Lock()
	defer v.creationMu.Unlock()

	_, scoped := v.bindRoots[key]

	return v.isRoot || scoped
}

func (v *Vertex) MarkHydratedRoots(keys []string) {
	if len(v.bindKeys) == 0 || len(keys) == 0 {
		v.MarkRoot()

		return
	}

	v.creationMu.Lock()
	defer v.creationMu.Unlock()

	for _, key := range keys {
		if kb := v.bindKeys[key]; kb != nil {
			if v.bindRoots == nil {
				v.bindRoots = make(map[string]struct{})
			}

			v.bindRoots[bindKeyString(kb)] = struct{}{}
		}
	}
}

func (v *Vertex) Root() bool {
	v.creationMu.Lock()
	defer v.creationMu.Unlock()

	return v.isRoot
}

func (v *Vertex) MarkRoot() bool {
	v.creationMu.Lock()
	defer v.creationMu.Unlock()

	first := !v.isRoot
	v.isRoot = true

	return first
}

// missingCreationKeys returns only new owners. Ordinary effects own one key;
// binds own their distinct keys. Re-delivery of an owned effect allocates nothing.
func missingCreationKeys(eff *pb.Effect, existing func(string) bool, owns func([]byte) bool) []string {
	var keys []string

	add := func(key []byte) {
		if owns != nil && !owns(key) {
			return
		}

		address := immutableKeyString(key)
		if existing == nil || !existing(address) {
			keys = append(keys, address)
		}
	}

	if bind := eff.GetTxnBind(); bind != nil && len(bind.GetKeys()) > 0 {
		for _, kb := range bind.GetKeys() {
			add(kb.GetKey())
		}
	} else {
		add(eff.GetIKey())
	}

	slices.Sort(keys)

	return slices.Compact(keys)
}

func (p *Pool) lockEffectAdmission(eff *pb.Effect) *admissionShard {
	keys := eff.GetTxnBind().GetKeys()
	switch len(keys) {
	case 0:
		return p.lockAdmission(string(eff.GetIKey()))
	case 1:
		return p.lockAdmission(string(keys[0].GetKey()))
	default:
		p.admissionGate.Lock()

		return nil
	}
}

// Store accepts a normalized effect with its evidence already unpacked.
// When takeOwnership is set, owns selects keys to retain (nil selects all).
// A pin adds an independent reference before the vertex becomes visible.
func (p *Pool) Store(tip Tip, eff *pb.Effect, takeOwnership bool, owns func([]byte) bool, pin bool) error {
	if len(eff.GetEvidencePackage()) != 0 {
		return fmt.Errorf("unpack snapshot evidence before storing %v", tip)
	}

retry:
	v, loaded := p.m.Load(tip)

	if !loaded {
		evidence, err := p.pinEvidence(tip, eff)
		if err != nil {
			return err
		}

		nv := NewVertex(eff)
		nv.size += vertexOverhead + eff.EstimatedResidentBytes()

		var (
			shard *admissionShard
			keys  []string
		)

		if takeOwnership {
			shard = p.lockEffectAdmission(eff)
			keys = missingCreationKeys(eff, nil, owns)
		}

		creationRefs := len(keys)

		owners := creationRefs
		if pin {
			owners++
		}

		nv.refs.Store(int32(owners))
		p.vertexBytes.Add(nv.size)

		v, loaded = p.m.LoadOrStore(tip, nv)
		if !loaded {
			for _, key := range keys {
				p.addOwnerLocked(key, tip, nv)
			}
		}

		if takeOwnership {
			p.unlockAdmission(shard)
		}

		if loaded {
			p.ReleaseEvidence(evidence)
			p.vertexBytes.Add(-nv.size)
		} else {
			if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
				slog.Debug("vertex pool: installed effect", "offset", tip, "key", string(eff.GetIKey()),
					"creation_refs", creationRefs, "pinned", pin, "refs", owners)
			}

			if owners == 0 {
				p.enqueueReclaim(tip)
			}
		}
	}

	if loaded && (takeOwnership || pin) {
		var shard *admissionShard
		if takeOwnership {
			shard = p.lockEffectAdmission(eff)
		}

		v.creationMu.Lock()
		// Reclaim removes a claimed vertex while holding creationMu. A
		// successful re-ingestion must install into the current pool entry.
		if v.refs.Load() < 0 {
			v.creationMu.Unlock()

			if takeOwnership {
				p.unlockAdmission(shard)
			}

			goto retry
		}

		if takeOwnership {
			defer p.unlockAdmission(shard)
		}

		defer v.creationMu.Unlock()

		var keys []string

		if takeOwnership {
			keys = missingCreationKeys(eff, func(key string) bool { return p.shard(key).entries[key].owns(tip) }, owns)
			for _, key := range keys {
				p.addOwnerLocked(key, tip, v)
			}
		}

		added := len(keys)
		if pin {
			added++
		}

		if added == 0 {
			return nil
		}

		for {
			n := v.refs.Load()
			if v.refs.CompareAndSwap(n, n+int32(added)) {
				break
			}
		}

		if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
			slog.Debug("vertex pool: acquired references", "offset", tip, "creation_keys", keys, "pinned", pin)
		}
	}

	return nil
}

// delete removes tip from the pool and counts a reclaim. It does NOT touch the
// effect's deps: a vertex is kept alive by the tipsets and DAGs that reach it
// (its own creation/adoption refs), not by its parents, so freeing a vertex
// never cascades to its deps — a shared dep stays as long as another reacher
// still references it (which is why the reclaim queue, not a re-scan, is what
// catches each newly-zero vertex). Returns the per-vertex size estimate freed
// (telemetry only), or 0 if tip was absent. Its only caller is claimAndDelete.
func (p *Pool) delete(tip Tip) int64 {
	prev, loaded := p.m.LoadAndDelete(tip)
	if !loaded {
		return 0
	}

	p.reclaimed.Add(1)

	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		slog.Debug("vertex pool: deleted effect", "offset", tip, "key", string(prev.eff.GetIKey()),
			"kind", fmt.Sprintf("%T", prev.eff.GetKind()))
	}
	// claimAndDelete already changed refs from zero to the tombstone. Every
	// creation release updates accounting before dropping its reference, and
	// new owners must acquire a reference before changing it. The successful
	// CAS therefore publishes the final accounting and prevents further writes.
	p.vertexBytes.Add(-prev.size)
	// Each snapshot vertex owns its proof once, independently of the number
	// of keys, read DAGs, or outbox entries holding the snapshot itself.
	p.ReleaseEvidence(UniqueEvidence(prev.eff))

	return prev.size
}

// DecrefChainNode releases one creation reference on tip and returns its effect
// so the eviction reachable-walk (releaseChainRefs) can follow its deps. ok is
// false when tip is not resident — already reclaimed or never fetched — so there
// is nothing below it to release. A cache node or an already released key has
// no creation reference to drop, even when other keys or subdags still pin it.
func (p *Pool) DecrefChainNode(key string, tip Tip) (*pb.Effect, bool) {
	v, ok := p.m.Load(tip)
	if !ok {
		return nil, false
	}

	s := p.lockAdmission(key)

	v.creationMu.Lock()

	owner := s.entries[key]
	if owner.owns(tip) {
		if v.sharedSnapshot() {
			owner.snapshots--
		}

		p.removeOwnerLocked(key, owner, tip)
		p.decref(tip)
	}
	v.creationMu.Unlock()
	p.unlockAdmission(s)

	return v.eff, true
}

// AcquireCreation restores key ownership of a vertex held by a pending-history
// pin. That pin must remain held throughout acquisition, including accounting.
func (p *Pool) AcquireCreation(key string, tip Tip) *pb.Effect {
	v := p.GetVertex(tip)
	if v == nil {
		panic("pending history lost its vertex pin")
	}

	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	v.creationMu.Lock()
	defer v.creationMu.Unlock()

	if !s.entries[key].owns(tip) {
		p.addOwnerLocked(key, tip, v)

		if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
			slog.Debug("vertex pool: restored creation reference", "offset", tip, "owner_key", key)
		}

		v.refs.Add(1) // the caller's pin prevents reclamation
	}

	return v.eff
}

// RecordColdEviction counts one key evicted by the index's bounded sweep under
// memory pressure. Called once per victim from onLeafEvicted — the cold-key
// eviction the old conflated counter never saw.
func (p *Pool) RecordColdEviction() { p.coldEvictions.Add(1) }

// enqueueReclaim records a tip whose refcount just reached zero (or a
// born-at-zero cache put) as a reclaim candidate. Enqueue precedes the pending
// increment so the consumer's Swap-then-dequeue-n never observes a count for an
// item not yet in the queue.
func (p *Pool) enqueueReclaim(tip Tip) {
	p.reclaimQueue.Enqueue(tip)
	p.reclaimPending.Add(1)
}

// claimAndDelete frees the vertex at tip iff it is still a reclaimable refs==0
// vertex, returning the bytes freed (0 if it survived). The
// CAS(0→vertexTombstone) is the membership oracle: it fails if a concurrent
// incref or owned re-Put bumped refs above 0 since the candidate was enqueued —
// in which case the vertex is referenced again and must survive. incref treats a
// successful claim as "absent" and refuses to resurrect it, so delete after the
// claim is safe. Without the CAS this check-then-delete races incref and frees a
// referenced vertex.
func (p *Pool) claimAndDelete(tip Tip, v *Vertex) int64 {
	// Finish navigation/accounting updates before retiring their storage.
	v.creationMu.Lock()
	defer v.creationMu.Unlock()

	if !v.refs.CompareAndSwap(0, vertexTombstone) {
		return 0
	}

	return p.delete(tip)
}

// DrainReclaim frees every queued reclaim candidate, returning the bytes freed.
// This is the whole reclaim mechanism — the governor calls it every tick at any
// pressure level (via reclaimUnreferenced): O(transitions since the last tick),
// touching only refs==0 candidates, with no full-map scan, so it never pins a
// core or stalls the request path the way a rangeVertices sweep would.
// Single-consumer (the governor goroutine): the Swap-then-dequeue is not safe to
// run from two goroutines at once. A stale candidate (already reclaimed,
// re-referenced, or re-put as owned) is a cheap no-op via claimAndDelete. It
// dequeues exactly reclaimPending entries — the count enqueued so far — so the
// blocking UMPSCQueue.Dequeue never waits on an empty queue; entries enqueued
// concurrently after the Swap are counted into the next drain.
func (p *Pool) DrainReclaim() int64 {
	n := p.reclaimPending.Swap(0)

	var total int64

	for ; n > 0; n-- {
		tip := p.reclaimQueue.Dequeue()
		if v, ok := p.m.Load(tip); ok {
			total += p.claimAndDelete(tip, v)
		}
	}

	return total
}

// vertexTombstone marks a vertex reclaimUnreferenced has claimed for deletion.
// It is deeply negative so the refcount can never climb back to a live (>=0)
// value through ordinary increfs, and so incref can detect the claim and refuse
// to resurrect it. Reclaim CAS-claims 0 -> vertexTombstone, then deletes.
const vertexTombstone = math.MinInt32 / 2

// incref bumps the key-membership refcount of the vertex at tip and reports
// whether the reference was taken. It fails (false) for a non-resident tip and
// for a vertex reclaimUnreferenced has already claimed for deletion (refs < 0):
// the claim-then-delete is atomic with this CAS, so resurrecting a claimed
// vertex would let the pool free a vertex the caller still references.
//
// Callers that retain the effect beyond the current operation (subdag pins,
// the cloud outbox) MUST honor a false return — retaining a pointer without
// the ref recreates exactly the off-books residency this protocol exists to
// prevent: memory that is heap-live but invisible to the pool's accounting
// and unreachable by eviction.
func (p *Pool) incref(tip Tip) bool {
	if v, ok := p.m.Load(tip); ok {
		for {
			r := v.refs.Load()
			if r < 0 {
				return false // claimed for reclamation; do not resurrect
			}

			if v.refs.CompareAndSwap(r, r+1) {
				return true
			}
		}
	}

	return false
}

// Incref adds a DAG reference to the vertex at tip and reports whether the
// reference was taken. See incref for the failure contract.
func (p *Pool) Incref(tip Tip) bool { return p.incref(tip) }

// Decref releases a DAG reference on the vertex at tip.
func (p *Pool) Decref(tip Tip) { p.decref(tip) }

// decref lowers the key-membership refcount of the vertex at tip, if resident.
// A refcount that goes negative means a decref had no matching incref — a
// refcount-protocol bug that would let reclaimUnreferenced free a vertex the
// index or a cache still references (a missing read), or strand it forever
// (a leak). It is never correct, so it panics rather than silently underflowing.
func (p *Pool) decref(tip Tip) {
	if v, ok := p.m.Load(tip); ok {
		n := v.refs.Add(-1)
		if n < 0 {
			panic(fmt.Sprintf("vertex refcount underflow: tip=%v refs=%d (decref without matching incref)", tip, n))
		}

		if n == 0 {
			if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
				slog.Debug("vertex pool: released last reference", "offset", tip, "key", string(v.eff.GetIKey()),
					"caller", vertexReleaseCaller())
			}

			p.enqueueReclaim(tip) // last ref released — reclaim candidate
		}
	}
}

// Skip the pool's release wrappers so diagnostics identify the operation that
// gave up ownership, including callers of the exported Decref method.
func vertexReleaseCaller() string {
	var pcs [8]uintptr

	n := runtime.Callers(2, pcs[:])

	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		if !strings.HasSuffix(frame.File, "/vertexpool.go") || !more {
			return fmt.Sprintf("%s:%d", frame.Function, frame.Line)
		}
	}
}

// Bytes includes each resident vertex's independent charge and pool bookkeeping.
func (p *Pool) Bytes() int64 {
	return p.vertexBytes.Load() + int64(unsafe.Sizeof(*p))
}

// EntryCount returns the number of resident effects.
func (p *Pool) EntryCount() int { return p.m.Size() }

// Stats returns cumulative hit, miss, and reclaim counts. The third value is
// reclaimUnreferenced churn (vertices freed), not cache eviction — use
// ColdEvictions for keys dropped under memory pressure.
// Hit and miss totals are approximate during concurrent lookups.
func (p *Pool) Stats() (hits, misses, reclaimed uint64) {
	return p.hits.Load(), p.misses.Load(), p.reclaimed.Load()
}

// ColdEvictions returns the number of keys the index's bounded sweep evicted
// under memory pressure — the real "evicted_keys", distinct from reclaim churn.
func (p *Pool) ColdEvictions() uint64 { return p.coldEvictions.Load() }

// Reclaimed returns the number of vertices freed by reclaimUnreferenced
// (below-LCA history and orphans) — storage churn, not cache eviction.
func (p *Pool) Reclaimed() uint64 { return p.reclaimed.Load() }

// Lookup inspects residency without counting a cache request.
func (p *Pool) Lookup(t Tip) (*Vertex, bool) { return p.m.Load(t) }

func (p *Pool) Range(visit func(Tip, *Vertex) bool) { p.m.Range(visit) }

func (p *Pool) PendingReclaims() int64 { return p.reclaimPending.Load() }
func (p *Pool) EvictionEpoch() uint64  { return p.evictionEpoch.Load() }
func (p *Pool) ResidentBytes() int64   { return p.vertexBytes.Load() }

// State snapshots owned by a transaction cannot serve as shared cuts.
func (v *Vertex) sharedSnapshot() bool {
	return v.eff.GetTxnId() == "" && v.eff.GetSnapshot().GetState() != nil
}

func (v *Vertex) References() int32                                   { return v.refs.Load() }
func (v *Vertex) Bind(key string) *pb.TransactionalBindEffect_KeyBind { return v.bindKeys[key] }
func (v *Vertex) BindCount() int                                      { return len(v.bindKeys) }
func (v *Vertex) Explored() bool                                      { return v.explored.Load() }
func (v *Vertex) MarkExplored()                                       { v.explored.Store(true) }
func (v *Vertex) Temporal() uint32                                    { return v.temporal.Load() }
func (v *Vertex) MarkTemporal(bits uint32)                            { v.temporal.Or(bits) }
