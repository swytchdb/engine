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
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/crdt"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/memsize"
	"github.com/swytchdb/engine/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// isServed reports local subscription membership.
func (e *Engine) isServed(key []byte) bool {
	_, sub := e.subscriptions.Load(string(key))

	return sub
}

// The operation records its arrivals so they can leave the working set
// after discovery. A published projection has an independent lifetime.
func (e *Engine) putIngested(tip Tip, eff *pb.Effect, staged *[]Tip) error {
	if e.effectCache == nil {
		return nil
	}

	if err := e.effectCache.put(tip, eff, false, nil); err != nil {
		return err
	}

	if staged != nil {
		*staged = append(*staged, tip)
	}
	// Preserve the actual receipt observation even when the application has
	// not read this key yet. A later prepared DAG fills any missing parents.
	e.observeTemporal(tip, eff, true)

	return nil
}

// bootstrapCollector correlates replies to the same in-flight acquisition.
// Subscription callers join at either causal readiness or full completion.
type bootstrapCollector struct {
	published chan struct{} // coalesced wakeup for outstanding metadata
	causal    chan struct{} // a holder's post-enrollment history passed checked closure
	done      chan struct{} // all replies processed, err and repair are final
	repair    chan struct{} // only when unreachable tips require background recovery
	err       error
}

func (e *Engine) notifyKeyAdded(key string) {
	Hooks.OnKeyAdded.Run(func(cb func(*Engine, string)) {
		cb(e, wireKey(key))
	})

	if e.OnKeyDataAdded != nil {
		e.OnKeyDataAdded(wireKey(key))
	}
}

func (e *Engine) notifyKeyDeleted(key string) {
	Hooks.OnKeyDeleted.Run(func(cb func(*Engine, string)) {
		cb(e, wireKey(key))
	})

	if e.OnKeyDeleted != nil {
		e.OnKeyDeleted(wireKey(key))
	}
}

// Engine is the central coordinator for the causal effect log.
// The index and DAG synchronize their own state. Engine locks protect
// lifecycle transitions and shared bookkeeping; Context owns command-local state.
type Engine struct {

	// index is the per-key tip frontier. Its leaf payload is *leafState,
	// which carries the cached subdag (and, later, eviction metadata) for
	// each key — one structure, the trie, owns both the tips and the
	// derived read cache.
	index       *keytrie.Critbit[leafState]
	broadcaster Broadcaster // nil for standalone
	cloudReader CloudReader // nil when no cloud is configured (standalone/dev)

	nodeID       pb.NodeID
	capabilities []string
	location     []string
	clock        *crdt.HLC
	temporal     temporalEvidence

	nextOff atomic.Uint64

	historyMu       sync.Mutex
	historyOverlays *historyOverlay

	// Local subscriptions and their bootstrap state.
	subscriptions *xsync.Map[string, *subscriptionState]
	rttProvider   PeerRTTProvider

	// Transaction state
	pendingTxns *xsync.Map[keytrie.EffectRef, *pendingTxn]

	// Subscription bootstrapping: request reference → *bootstrapCollector
	pendingBootstraps *xsync.Map[Tip, *bootstrapCollector]

	// Per-node cluster key filters powering free read-misses (see
	// keyfilter.go and keyfilter_bloom.go). ownKeyFilter holds the keys this
	// node has data for; the cluster layer ships it to each peer at
	// connection establishment so peers can answer a read-miss without
	// subscribing. peerFilters caches each peer's keys — bulk from the
	// connection handshake, real-time from inbound SubscriptionEffects — and
	// is read without locks; peerFiltersMu serializes replacing it.
	// ownSnapshotMu guards the serialized filter and its version.
	ownKeyFilter   BloomChain
	ownFilterDirty atomic.Bool
	ownSnapshotMu  sync.Mutex
	ownFilterVer   uint64
	ownBloomBytes  []byte
	peerFilters    atomic.Pointer[peerFilterSet]
	peerFiltersMu  sync.Mutex

	// Live DAG history and access to local storage.
	effectCache *History

	// Memory governor lifecycle (owned-capacity eviction).
	memGovStop  chan struct{}
	memGovWg    sync.WaitGroup
	memPressure atomic.Pointer[memoryPressure]

	// memTarget is the resolved byte budget for resident engine data
	// (0 = unbounded). Exposed via MemoryTarget for heartbeat telemetry.
	memTarget       int64
	cacheTarget     int64
	goMemoryLimit   int64
	cachedDagBytes  atomic.Int64
	subscriberBytes atomic.Int64
	memWake         chan struct{}
	keyMemoryMu     sync.Mutex
	keyOwners       map[string]keyOwner
	keyHighWater    int
	keyBytes        int64

	// compressValues makes Emit store data values zstd-compressed inside the
	// effect (--compress). Write-side only: reading inflates unconditionally,
	// driven by the per-effect flag, never by this setting.
	compressValues bool

	// evictBudget is the current background batch's remaining key count.
	// The governor drains references and remeasures ownership between batches.
	evictBudget atomic.Int64

	// Each queued admission retains its exact set of projected tips until the
	// governor drains it. A readmission can acquire the same vertices meanwhile.
	//
	// This is deliberately a mutex+slice pair and NOT xsync's UMPSCQueue: that
	// queue never zeroes a dequeued slot and pools consumed segments fully
	// populated, so every evictedKey it ever carried — and the leafState → subdag
	// → effect-payload chain each one pins — stayed reachable for GC cycles after
	// being "drained". Under an eviction storm that phantom live set reached
	// gigabytes and locked the governor permanently over target. The buffers here
	// are explicitly cleared after every drain (see drainPendingReleases).
	releaseMu    sync.Mutex
	releaseItems []evictedKey
	releaseSpare []evictedKey

	closed atomic.Bool

	// Transaction ID counter
	txnIDCounter atomic.Uint64

	// Striped locks for per-key atomic operations
	locks [4096]sync.Mutex

	// Notification callbacks for published key changes.
	OnKeyDataAdded func(key string) // wake oldest waiter (data inserted)
	OnKeyDeleted   func(key string) // wake all waiters (key removed)
	keyChanged     atomic.Pointer[func(string)]

	// OnLocalEffect reports locally published frontier effects, including
	// binds, verdicts and subscription changes. The engine holds the vertex
	// for the call. Private records are reachable through a published head's
	// dependencies and never announced individually. Publication of a bind
	// precedes its decision. Hooks must be nonblocking and non-reentrant.
	localEffectMu sync.RWMutex
	OnLocalEffect func(offset Tip, eff *pb.Effect)
	onLocalMint   func(offset Tip, eff *pb.Effect)

	// Ephemeral pub/sub callbacks — fired from HandleRemote on
	// receive of wire-only effects that are never stored or indexed.
	// OnPubSubMessage delivers an inbound PUBLISH to local subscribers.
	OnPubSubMessage func(channel, payload []byte)
	// OnEphemeralSubscribe records / removes a remote peer's interest
	// in a routing key. unsubscribe=false means register, true means
	// drop. The routing key is the raw Effect.Key bytes — encoding is
	// the cluster router's concern, not the engine's.
	OnEphemeralSubscribe func(subscriberNodeID uint64, routingKey []byte, unsubscribe bool)

	// Horizon wait for bind visibility
	horizon *HorizonSet

	nodeMu sync.Mutex // bind publication / response ordering; see takeNodeLock
}

// subscriptionState tracks a subscription's readiness.
// The ready channel is closed once bootstrapping completes.
type subscriptionState struct {
	bootstrapMu  sync.Mutex       // serializes setup and upgrade from an async announcement
	announcement *pb.OffsetNotify // original announcement available for upgrade or recovery
	discovery    atomic.Pointer[bootstrapCollector]
	covered      atomic.Uint64 // peer returns covered by checked acquisition
	hasHistory   bool          // a holder was installed before a later discovery failure
	ownedKey     bool
	ready        chan struct{}
	incomplete   atomic.Bool // true if bootstrap saw unreachable effects
	closeOnce    sync.Once   // guards close(ready)
}

// markReady unblocks any waiters on this subscription state. Safe to
// call multiple times; subsequent calls are no-ops.
func (s *subscriptionState) markReady() {
	s.closeOnce.Do(func() { close(s.ready) })
}

// markFailed flips the state to incomplete and unblocks waiters. They
// re-check incomplete after the wait and return ErrBootstrapIncomplete
// rather than incorrectly interpreting a closed ready channel as
// success.
func (s *subscriptionState) markFailed() {
	s.incomplete.Store(true)
	s.markReady()
}

// NewTestEngine creates a minimal Engine for use in tests outside this package.
func NewTestEngine() *Engine {
	return NewEngine(EngineConfig{
		NodeID: 1,
	})
}

// KeyCount returns the number of keys in the index.
func (e *Engine) KeyCount() int64 {
	return e.index.Size()
}

// ScanKeys iterates over keys matching the glob pattern, starting after `after`.
// Pass empty string for `after` to start from the beginning.
// Return false from fn to stop iteration.
func (e *Engine) ScanKeys(after string, pattern string, fn func(key string) bool) {
	ranger := e.index.RangeFrom
	if after == "" {
		ranger = func(_ string, fn func(string) bool) { e.index.Range(fn) }
	}

	if pattern == "*" {
		ranger(after, fn)

		return
	}

	ranger(after, func(key string) bool {
		if keytrie.MatchGlob(key, pattern) {
			return fn(key)
		}

		return true
	})
}

// MatchKeys returns all keys matching the glob pattern.
// Uses a point-in-time snapshot for consistency.
func (e *Engine) MatchKeys(pattern string) []string {
	snap := e.index.Snapshot()

	return snap.MatchPattern(pattern)
}

// nextOffset returns a globally unique (nodeID, seq) Tip for the next effect.
func (e *Engine) nextOffset() Tip {
	seq := e.nextOff.Add(1)
	if seq == 0 {
		panic("effect sequence overflow")
	}

	return Tip{uint64(e.nodeID), seq}
}

// GetLock returns a striped lock for the given key using FNV-1a hashing.
func (e *Engine) GetLock(key string) *sync.Mutex {
	hash := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		hash ^= uint32(key[i])
		hash *= 16777619
	}

	return &e.locks[hash%uint32(len(e.locks))]
}

func newEngineBase() *Engine {
	e := &Engine{
		index:             keytrie.NewCritbit[leafState](),
		nodeID:            pb.NewNodeID(),
		clock:             crdt.NewHLC(),
		subscriptions:     xsync.NewMap[string, *subscriptionState](),
		pendingTxns:       xsync.NewMap[keytrie.EffectRef, *pendingTxn](),
		pendingBootstraps: xsync.NewMap[Tip, *bootstrapCollector](),
		effectCache:       newHistory(),
	}
	e.effectCache.engine = e
	e.index.SetFrontierObserver(func(key string, frontier *keytrie.TipSet) {
		// The index releases its lock before notifying observers. If a
		// newer publication overtook this one, finish with the current frontier.
		for {
			Hooks.OnStorageFrontier.Run(func(cb func(*Engine, string, bool, ...Tip)) {
				cb(e, key, frontier == nil, frontier.Tips()...)
			})
			current := e.index.ContainsInternal(key)
			if current == frontier {
				return
			}
			frontier = current
		}
	})

	return e
}

func (e *Engine) configure(cfg EngineConfig) {
	e.broadcaster = cfg.Broadcaster
	e.capabilities = slices.Clone(cfg.Capabilities)
	e.location = slices.Clone(cfg.Location)

	e.compressValues = cfg.CompressValues
	if e.location == nil {
		e.location = []string{"earth"}
	}

	e.configureIndexKeyOwnership()

	// Resolve the owned-cache budget. Go's collector limit and runtime heap
	// observations are independent of the cache eviction threshold.
	var memTarget int64
	if cfg.MemoryLimitPercent > 0 && cfg.MemoryLimitPercent <= 1.0 {
		memTarget = int64(float64(memsize.GetAvailableMemory()) * cfg.MemoryLimitPercent)
	} else if cfg.MemoryLimit > 0 {
		memTarget = cfg.MemoryLimit
	}

	e.memTarget = memTarget
	e.configureIndexEviction(memTarget)

	if cfg.Broadcaster != nil {
		e.horizon = newHorizonSet(e)
	}
}

func (e *Engine) NodeID() pb.NodeID {
	return e.nodeID
}

// Capabilities returns a copy of the frontend's startup declaration.
func (e *Engine) Capabilities() []string { return slices.Clone(e.capabilities) }

// Location returns a copy of the ordered fault-domain path supplied at startup.
func (e *Engine) Location() []string { return slices.Clone(e.location) }

// Region is the first location component. An explicitly empty path is flat.
func (e *Engine) Region() string {
	if len(e.location) == 0 {
		return ""
	}

	return e.location[0]
}

// PinKey adds a dynamic do-not-evict hold on key; UnpinKey releases it. The
// cloud outbox is the caller: a key with un-acked uploads must stay findable —
// evicting it frees almost nothing (the outbox pins the effect bytes) while
// unsubscribing makes the committed data invisible to the whole cluster until
// the ack lands. Reports whether a live leaf carried the operation.
func (e *Engine) PinKey(key string) bool   { return e.index.Pin(key) }
func (e *Engine) UnpinKey(key string) bool { return e.index.Unpin(key) }

// PinKeyInternal pins an existing leaf by its complete trie address.
func (e *Engine) PinKeyInternal(key string) bool { return e.index.PinInternal(key) }

// UnpinKeyInternal releases a pin on a complete trie address.
func (e *Engine) UnpinKeyInternal(key string) bool { return e.index.UnpinInternal(key) }

// generateTxnID returns a globally unique transaction ID.
// Format: "nodeID:hlc:seq" — unique across reboots (HLC provides time component).
func (e *Engine) generateTxnID() string {
	seq := e.txnIDCounter.Add(1)

	return fmt.Sprintf("%d:%d:%d", e.nodeID, e.clock.Now().UnixNano(), seq)
}

// EffectCache exposes the DAG for traversal and wire encoding.
func (e *Engine) EffectCache() *History {
	return e.effectCache
}

// AverageK exposes the index's current eviction threshold for telemetry.
func (e *Engine) AverageK() float64 {
	return e.index.EvictK()
}

// EvictStats exposes the index's adaptive-eviction internals for telemetry.
func (e *Engine) EvictStats() keytrie.EvictStats {
	return e.index.EvictStats()
}

// ArenaBytes returns the critbit index's slot-array footprint (the trie
// skeleton), distinct from the DAG's effect bytes (EffectCache().Bytes()).
// Exposed for telemetry so the two memory consumers can be compared directly.
func (e *Engine) ArenaBytes() int64 {
	if e.index == nil {
		return 0
	}

	return e.index.ArenaBytes()
}

// VertexCount returns the number of vertices indexed in the active history.
func (e *Engine) VertexCount() int {
	if e.effectCache == nil {
		return 0
	}

	return e.effectCache.EntryCount()
}

// MemoryTarget returns the configured resident byte budget (zero means unbounded).
func (e *Engine) MemoryTarget() int64 {
	return e.memTarget
}

// DropPeer releases per-peer cached state when a peer permanently leaves the
// cluster. Wired into PeerManager.SetPeerLifecycleHooks on the onRemoved hook
// (which fires only on genuine membership removal, not transient
// unreachability). Remove its subscriptions even on idle resident keys, whose
// next compaction or eviction may never happen. Range releases the trie lock
// between batches and before invoking the callback.
func (e *Engine) DropPeer(peer pb.NodeID) {
	e.removePeerKeyFilter(peer)

	e.index.RangeInternal(func(key string) bool {
		e.removePeerSubscriber(key, peer)

		return true
	})
}

// SetBroadcaster sets the broadcaster for replicating effects to peers.
// During startup, call this before starting the peer manager or serving client
// requests so incoming notifications see the initialized transaction horizon.
//
// Also lazy-inits the horizon set if not already present: NewEngine
// gates horizon on cfg.Broadcaster != nil, but the bootstrap path in
// beacon/runtime.go constructs the engine first (with a nil
// Broadcaster) and wires the PeerManager as broadcaster afterwards
// (chicken-and-egg: PeerManager needs engine to build the effect
// handler). Without this lazy init, horizon stays nil for the life
// of the engine and bind-arrival visibility isn't deferred — peers
// see aborting-txn effects before fork-choice has settled, which
// surfaces as Elle :incompatible-order on cross-node reads.
func (e *Engine) SetBroadcaster(b Broadcaster) {
	e.broadcaster = b

	if e.horizon == nil && b != nil {
		e.horizon = newHorizonSet(e)
	}
}

// SetRTTProvider supplies heartbeat measurements for subscription routing and peer recovery.
func (e *Engine) SetRTTProvider(p PeerRTTProvider) {
	e.rttProvider = p
}

// SetCloudReader installs the Cloud read backstop consulted on a read-miss. Nil
// leaves the engine free-missing as before (standalone / no cloud).
func (e *Engine) SetCloudReader(r CloudReader) {
	e.cloudReader = r
}

// cloudTipsBackstop caps a read-miss's Cloud GetTips round-trip. Liveness is
// keepalive's job — the cloud client pings both directions, so a dead or
// half-open connection errors out of the RPC on its own. This exists only for
// the case keepalive cannot see: a wedged-but-alive stream (healthy
// connection, stuck handler). It is deliberately generous because a tight
// deadline here treats slow as down — a cold dataplane rebuilding its store
// legitimately answers in seconds, and failing the read at 5s manufactured
// ErrCloudUnavailable errors for reads that were about to succeed.
const cloudTipsBackstop = 60 * time.Second

// ErrCloudUnavailable marks a read that could not be answered because the
// Cloud consult failed or returned a frontier we could not fully fetch. It
// must surface to the client as an error, never as a miss: Cloud provably
// holds data for the key, so answering "no such key" would be
// indistinguishable from data loss.
var ErrCloudUnavailable = errors.New("cloud unavailable")

// ErrEffectNotFound means a lookup returned no effect for the requested ID.
// A peer fetch reports this only on a definitive empty response. An engine
// lookup reports it when no provider supplied the record.
var ErrEffectNotFound = errors.New("effect not found")

// NormalizeCloudTipCandidates reduces Cloud's marker candidates to the
// maximal tips of the effect DAG. Cloud's tips directory is an index: stale
// markers can remain after a newer effect has dep-referenced them, so callers
// must not treat every returned marker as an independent logical frontier
// branch. localRoots seeds the same walk with this node's own current tips
// for key, so a candidate already covered by local ancestry the cluster
// itself produced — not yet reflected in Cloud's index — is dropped as
// superseded too. Only candidates, never localRoots, can be marked
// superseded: local tips aren't entries in Cloud's index and have nothing
// there to correct.
//
// Missing blobs do not abort normalization. A missing candidate can still be
// proven non-maximal when another candidate's or local root's readable
// ancestry names it. Any missing candidate that cannot be so proven remains a
// real tip and the caller's classification decides what to do with it.
func NormalizeCloudTipCandidates(key string, candidates, localRoots []Tip, load func(Tip) (*pb.Effect, error)) (realTips, superseded []Tip, err error) {
	return normalizeCloudTipCandidates(logicalAddress(key), candidates, localRoots, load)
}

func normalizeCloudTipCandidates(key string, candidates, localRoots []Tip, load func(Tip) (*pb.Effect, error)) (realTips, superseded []Tip, err error) {
	return normalizeTipCandidates(key, candidates, localRoots, func(tip Tip) (*vertex, error) {
		eff, loadErr := load(tip)
		if eff == nil || loadErr != nil {
			return nil, loadErr
		}

		return newVertex(eff), nil
	})
}

// hydrateFromCloud obtains Cloud's candidate tips and ingests their available
// closure. Reconstruction remains responsible for deciding whether that graph
// can produce a value. Transport failures surface as ErrCloudUnavailable.
func (e *Engine) hydrateFromCloud(key string) (installed bool, err error) {
	if e.cloudReader == nil {
		return false, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), cloudTipsBackstop)
	defer cancel()

	tips, sidecar, _, err := e.cloudReader.CloudTipsInternal(ctx, key)
	if err != nil {
		slog.Warn("cloud read-miss backstop: get tips failed; failing read", "key", key, "error", err)

		return false, fmt.Errorf("%w: get tips for %q: %w", ErrCloudUnavailable, key, err)
	}

	if len(tips) == 0 {
		return false, nil // Cloud holds nothing either: an authoritative miss.
	}

	if err := e.InstallCloudTipsInternal(key, tips, sidecar); err != nil {
		return false, err
	}

	return e.index.ContainsInternal(key) != nil, nil
}

// InstallCloudTips supplies Cloud's candidates and inline effects to the same
// closure walk as peer ingestion. It publishes graph relationships without
// selecting snapshots, reconstructing values, or filtering unreadable branches.
// Missing reports from GetTips describe only Cloud's storage; closure may still
// obtain that history from peers through the existing fetch path.
func (e *Engine) InstallCloudTips(key string, tips []Tip, sidecar []CloudEffect) error {
	return e.InstallCloudTipsInternal(logicalAddress(key), tips, sidecar)
}

// InstallCloudTipsInternal uses a complete trie address.
func (e *Engine) InstallCloudTipsInternal(key string, tips []Tip, sidecar []CloudEffect) error {
	op := newClosureOperation(e)
	defer op.release()

	// Inline records are the initial contribution of the discovery reply.
	// Compose them through the same filter before staging the final result.
	if len(sidecar) > 0 {
		inline := make(Effects, len(sidecar))
		ids := make([]Tip, 0, len(sidecar))
		for _, ce := range sidecar {
			if ce.Eff != nil {
				inline[ce.Tip] = ce.Eff
				ids = append(ids, ce.Tip)
			}
		}
		records := Hooks.applyGetEffects(e, key, false, inline, ids...)
		for _, id := range ids {
			if eff := records[id]; eff != nil {
				if err := e.putIngested(id, eff, &op.staged); err != nil {
					return err
				}
			}
		}
	}
	if err := op.installFrontier(key, tips); err != nil {
		return fmt.Errorf("%w: close cloud frontier for %q: %w", ErrCloudUnavailable, key, err)
	}
	return nil
}

// InstallFrontierInternal submits previously published tips for ordinary
// closure. Only this canonical projection is offered for publication.
// Subscription responsibility is established separately.
func (e *Engine) InstallFrontierInternal(key string, tips ...Tip) error {
	op := newClosureOperation(e)
	defer op.release()
	// The supplied records must exist. Previously published evidence can
	// have unresolved ancestry (for example a verdict about an unserved
	// projection). Receipt does not promise a complete subscription.
	records := Hooks.ApplyGetEffects(e, key, false, tips...)
	for _, tip := range tips {
		eff := records[tip]
		if eff == nil {
			return fmt.Errorf("frontier %q %v: %w", key, tip, ErrEffectNotFound)
		}
		if !effectHasAddress(eff, key) {
			return fmt.Errorf("frontier %q: invalid projection %v", key, tip)
		}
		if _, err := e.retainEffect(tip, eff, &op.staged); err != nil {
			return err
		}
	}
	op.projectionKey = key
	_, _, err := op.publish(key, tips, false)
	if err != nil && !errors.Is(err, ErrEffectNotFound) {
		return err
	}
	e.ownFilterAdd(key)
	return nil
}

func (op *closureOperation) installFrontier(key string, tips []Tip) error {
	e := op.engine
	// Order the actual index change with local publication. A stale
	// closure loses the CAS and retries discovery without holding nodeMu.
	op.cas = func(k string, old, next *keytrie.TipSet) (*keytrie.TipSet, bool) {
		lock := e.takeNodeLock()
		defer lock.release()
		return e.index.InsertInternal(k, old, next)
	}
	_, _, err := op.publish(key, tips, true)
	return err
}

// mintVerdict publishes the verdict locally before notifying peers.
func (e *Engine) mintVerdict(key string, currentSet *keytrie.TipSet, eff *pb.Effect, support []EffectRecord) (Tip, error) {
	e.effectCache.HoldAdmission(key)

	data, err := MarshalEffect(eff)
	if err != nil {
		e.effectCache.FinishPublication(key)

		return Tip{}, err
	}

	offset := e.nextOffset()
	if e.effectCache != nil {
		if err := e.effectCache.Put(offset, eff); err != nil {
			e.effectCache.FinishPublication(key)

			return Tip{}, err
		}
	}

	// On a key without a value frontier the verdict itself publishes
	// the bind as decision evidence. Keep that projection available even
	// when the other key relinquishes its own reference.
	for _, r := range support {
		if err := e.effectCache.put(r.Tip, r.Effect, true, func(k []byte) bool { return string(k) == key }); err != nil {
			e.effectCache.FinishPublication(key)
			return Tip{}, err
		}
	}
	e.updateIndex(key, currentSet, offset)
	Hooks.RunStoreEffects(e, key, append(support, EffectRecord{offset, eff})...)
	e.fireLocalEffect(offset, eff)

	if e.broadcaster != nil {
		notify := BuildOffsetNotify(e.nodeID, offset, eff, data, context.Background())
		e.broadcaster.BroadcastVerdict(notify)
	}

	e.effectCache.FinishPublication(key)
	e.reclaimPublished(key)

	return offset, nil
}

// Direct emissions have no private staging interval.
func (e *Engine) fireLocalEffect(offset Tip, eff *pb.Effect) {
	e.fireLocalMint(offset, eff)
	e.fireLocalPublication(offset, eff)
}

func (e *Engine) fireLocalMint(offset Tip, eff *pb.Effect) {
	e.observeTemporal(offset, eff, false)
	Hooks.OnLocalMint.Run(func(cb func(*Engine, Tip, *pb.Effect)) {
		cb(e, offset, eff)
	})

	e.localEffectMu.RLock()
	defer e.localEffectMu.RUnlock()

	if e.onLocalMint != nil {
		e.onLocalMint(offset, eff)
	}
}

// SetOnLocalMint observes assigned IDs synchronously, including private
// records which may be rolled back or never published. For diagnostics only.
// The hook can run under the node lock and must not block or call back into
// the engine. As with SetOnLocalEffect, replacement waits for active calls.
func (e *Engine) SetOnLocalMint(hook func(Tip, *pb.Effect)) {
	e.localEffectMu.Lock()
	e.onLocalMint = hook
	e.localEffectMu.Unlock()
}

func (e *Engine) fireLocalPublication(offset Tip, eff *pb.Effect) {
	e.recordHistorySent(offset, eff)
	Hooks.OnLocalEffect.Run(func(cb func(*Engine, Tip, *pb.Effect)) {
		cb(e, offset, eff)
	})

	e.localEffectMu.RLock()
	defer e.localEffectMu.RUnlock()

	if e.OnLocalEffect != nil {
		e.OnLocalEffect(offset, eff)
	}
}

// SetOnLocalEffect replaces the local publication hook. It waits for callbacks
// already in flight so their resources can be safely drained or torn down.
func (e *Engine) SetOnLocalEffect(hook func(offset Tip, eff *pb.Effect)) {
	e.localEffectMu.Lock()
	e.OnLocalEffect = hook
	e.localEffectMu.Unlock()
}

type Tip = keytrie.EffectRef

// r converts a protobuf EffectRef to an internal Tip.
func r(ref *pb.EffectRef) Tip {
	return Tip{ref.GetNodeId(), ref.GetOffset()}
}

// toPbRef converts an internal Tip to a protobuf EffectRef.
func toPbRef(t Tip) *pb.EffectRef {
	return &pb.EffectRef{NodeId: t[0], Offset: t[1]}
}

// toPbRefs converts a slice of tips to protobuf EffectRefs.
func toPbRefs(tips []Tip) []*pb.EffectRef {
	refs := make([]*pb.EffectRef, len(tips))
	for i, t := range tips {
		refs[i] = toPbRef(t)
	}

	return refs
}

// fromPbRefs converts protobuf EffectRefs to internal tips.
func fromPbRefs(refs []*pb.EffectRef) []Tip {
	tips := make([]Tip, len(refs))
	for i, ref := range refs {
		tips[i] = r(ref)
	}

	return tips
}

// Seed discovery with the decision before it leaves the local horizon.
// All compacted keys share competition discovery, never value roots.
func (e *Engine) verdictView(keys []string, snap *pb.SnapshotEffect) *snapshotReadView {
	if len(keys) == 0 {
		return nil
	}

	view := newSnapshotReadView(e, context.Background())
	view.verdicts = make(verdictMap, len(snap.GetTxnVerdicts()))

	view.invisible = make(map[string]bool, len(snap.GetTxnVerdicts()))
	for id, outcome := range snap.GetTxnVerdicts() {
		view.verdicts[id] = verdictEntry{verdict: outcome, proven: true}
		view.invisible[id] = false
	}
	// Match the verdict evidence a reader will see on the wire. An open
	// competition can still produce state without asserting settlement.
	maps.Insert(view.verdicts, settledSnapshotVerdicts(Tip{}, snap))

	if err := view.discover(keys, view.capture); err != nil {
		slog.Debug("verdict discovery failed", "error", err)

		return nil
	}

	return view
}

func (v *snapshotReadView) materializeVerdict(key string) *pb.ReducedEffect {
	if v == nil {
		return nil
	}
	// Share frozen visibility decisions, but only decline state for a
	// reduction that would actually omit an invisible bind.
	view := *v
	view.sawInvisible = false
	e := view.engine

	state, _, err := e.reconstructWithView(key, view.frontiers[key].resolved, "", &view)
	if err != nil || state == nil || view.sawInvisible {
		slog.Debug("verdict reconstruction skipped", "key", key, "error", err)

		return nil
	}

	state.Subscribers = e.snapshotSubscribers(key)

	return state
}

func (e *Engine) publishVerdict(key string, verdicts map[string]pb.Verdict, outstanding *pb.SubscriberSet, view *snapshotReadView, binds []EffectRecord) error {
	hlc := timestamppb.New(e.clock.Now())
	address := []byte(key)
	eff := &pb.Effect{
		Key: keytrie.WireKeyBytes(address), IKey: address,
		Hlc:            hlc,
		NodeId:         uint64(e.nodeID),
		ForkChoiceHash: ComputeForkChoiceHash(e.nodeID, hlc),
		Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
			TxnVerdicts:            verdicts,
			OutstandingSubscribers: outstanding,
		}},
	}

	snapshot := eff.GetSnapshot()

	var frontier snapshotFrontier
	if view != nil {
		frontier = view.frontiers[key]
	} else if set := e.index.ContainsInternal(key); set != nil {
		frontier = snapshotFrontier{index: set, resolved: set.Tips()}
	}

	currentSet := frontier.index
	if currentSet != nil {
		tips := currentSet.Tips()
		for _, t := range tips {
			cached, err := e.getEffect(key, t)
			if err != nil {
				continue
			}

			if cached.GetSnapshot() != nil {
				eff.GetSnapshot().PrevSnapshot = toPbRef(t)

				break
			}
		}
	}

	// A verdict without a local value frontier still follows the binds
	// it adjudicates. Only materialize state for the captured frontier.
	if len(frontier.resolved) == 0 {
		for _, r := range binds {
			eff.Deps = append(eff.Deps, toPbRef(r.Tip))
		}
	} else {
		binds = nil
		eff.Deps = toPbRefs(frontier.resolved)

		if view != nil {
			snapshot.State = view.materializeVerdict(key)
			snapshot.Collection = snapshot.GetState().GetCollection()
		}
	}

	offset, err := e.mintVerdict(key, currentSet, eff, binds)
	if err != nil {
		return err
	}

	slog.Debug("emitSnapshot",
		"key", key,
		"offset", offset,
		"verdicts", len(verdicts),
		"prev_snapshot", eff.GetSnapshot().GetPrevSnapshot())

	return nil
}

// applySnapshotVerdicts ends the horizon wait for each decided bind, even
// when subscribers are still outstanding. Reconstruction applies the
// outcomes and reconciles independently issued wins.
func (e *Engine) applySnapshotVerdicts(eff *pb.Effect) {
	if e.horizon == nil {
		return
	}

	snap := eff.GetSnapshot()
	if snap == nil || len(snap.GetTxnVerdicts()) == 0 {
		return
	}

	for txnID := range snap.GetTxnVerdicts() {
		e.horizon.MakeVisible(txnID)
	}
}

// HandleRemote acquires a remote effect. Ordinary replies advertise surviving
// frontier tips after closure. Bind replies observe all keys together, while
// private transaction records arrive in the bind batch.
//
// EffectData carries a length-prefixed key followed by the effect.
//
// The reply carries all divergent projections for this request.
func (e *Engine) HandleRemote(notify *pb.OffsetNotify) ([]*pb.NackNotify, error) {
	return e.handleRemote(notify, "")
}

// HandleSubscriptionInternal enrolls a peer through normal ingestion. A
// successful reply covers the frontier captured after membership took effect.
// The stream must carry an ordinary subscription for this exact trie address.
func (e *Engine) HandleSubscriptionInternal(key string, notify *pb.OffsetNotify) (*pb.NackNotify, error) {
	if key == "" || notify.GetOrigin() == nil || len(notify.GetEffectData()) == 0 {
		return nil, fmt.Errorf("incomplete subscription request")
	}

	nacks, err := e.handleRemote(notify, key)
	if err != nil {
		return nil, err
	}

	if len(nacks) == 0 {
		return &pb.NackNotify{Key: []byte(key), Conflicting: notify.GetOrigin(), NotSubscribed: true}, nil
	}

	return nacks[0], nil
}

func (e *Engine) handleRemote(notify *pb.OffsetNotify, handoffKey string) ([]*pb.NackNotify, error) {
	if notify == nil || notify.GetOrigin() == nil {
		return nil, nil
	}

	if tracing.Enabled() {
		remoteCtx := tracing.ExtractFromBytes(notify.GetTraceContext())

		_, handleSpan := tracing.Tracer().Start(remoteCtx, "effects.handle_remote",
			trace.WithAttributes(
				attribute.String("effect.key", tracing.Key(string(notify.GetKey()))),
				attribute.Int64("effect.offset", int64(notify.GetOrigin().GetOffset())),
				attribute.Int("effect.node_id", int(notify.GetOrigin().GetNodeId())),
			))
		defer handleSpan.End()
	}

	slog.Debug("HandleRemote: received",
		"offset", notify.GetOrigin().GetOffset(),
		"node", notify.GetOrigin().GetNodeId(),
		"key", notify.GetKey())

	eff, err := parseWireEffect(notify.GetEffectData())
	if err != nil {
		return nil, err
	}

	if transactionRecord(eff) {
		return nil, fmt.Errorf("transaction record received outside a batch")
	}

	if handoffKey != "" {
		sub := eff.GetSubscription()
		if !emptySubscription(eff) || sub.GetDiscovery() || sub.GetEphemeral() || sub.GetUnsubscribe() ||
			string(eff.GetIKey()) != handoffKey || !bytes.Equal(eff.GetKey(), notify.GetKey()) ||
			eff.GetNodeId() != notify.GetOrigin().GetNodeId() || eff.GetNodeId() != sub.GetSubscriberNodeId() || eff.GetNodeId() == uint64(e.nodeID) {
			return nil, fmt.Errorf("invalid subscription for %q", handoffKey)
		}
	}

	// Discovery is a wire-only request. Return the frontier on the request
	// itself so each holder's response is attributable even for an empty key.
	if sub := eff.GetSubscription(); sub != nil && sub.GetDiscovery() {
		key := immutableKeyString(eff.GetIKey())
		tips := e.index.ContainsInternal(key).Tips()

		nack := e.buildSubscriptionNack(key, notify.GetOrigin(), tips)
		if len(nack.GetTips()) != len(tips) {
			return nil, ErrBootstrapIncomplete
		}

		return []*pb.NackNotify{nack}, nil
	}

	// Ephemeral pub/sub subscription announce — wire-only, never stored.
	// Receiver records the announcing peer's interest in a per-peer table
	// owned by the cluster router. No NACK, no index, no log.
	//
	// Identity is taken from notify.Origin.NodeId (the engine-wide origin
	// field) rather than the payload's redundant SubscriberNodeId. Neither
	// is authenticated against the QUIC peer ID at this boundary — the
	// engine trusts payload origin everywhere — but using Origin keeps
	// one source of truth and prevents a malformed payload from claiming
	// a different subscriber than its own origin.
	if sub := eff.GetSubscription(); sub != nil && sub.GetEphemeral() {
		Hooks.OnEphemeralSubscribe.Run(func(cb func(*Engine, uint64, []byte, bool)) {
			cb(e, notify.GetOrigin().GetNodeId(), eff.GetKey(), sub.GetUnsubscribe())
		})

		if e.OnEphemeralSubscribe != nil {
			e.OnEphemeralSubscribe(notify.GetOrigin().GetNodeId(), eff.GetKey(), sub.GetUnsubscribe())
		}

		return nil, nil
	}

	// Ephemeral pub/sub message — wire-only PUBLISH payload, delivered
	// directly to local subscribers. Never stored, never indexed, never
	// re-broadcast.
	if msg := eff.GetPubsubMessage(); msg != nil {
		Hooks.OnPubSub.Run(func(cb func(*Engine, []byte, []byte)) {
			cb(e, msg.GetChannel(), msg.GetPayload())
		})

		if e.OnPubSubMessage != nil {
			e.OnPubSubMessage(msg.GetChannel(), msg.GetPayload())
		}

		return nil, nil
	}

	// Populate the cluster key filter from the originating peer BEFORE the
	// authority gate below. That gate early-returns for keys we don't yet
	// track — which are exactly the keys a read-only handler needs the filter
	// to know about (a peer's brand-new key). Recording the originator's
	// effect on K here is a safe over-approximation: worst case a needless
	// subscribe, never a wrong free-miss. peerFilterAdd skips self.
	if origin := pb.NodeID(eff.GetNodeId()); origin != e.nodeID {
		if bind := eff.GetTxnBind(); bind != nil {
			for _, kb := range bind.GetKeys() {
				e.peerFilterAdd(origin, string(kb.GetKey()))
			}
		} else if eff.GetData() != nil {
			e.peerFilterAdd(origin, string(eff.GetIKey()))
		} else if sub := eff.GetSubscription(); sub != nil && !sub.GetUnsubscribe() {
			e.peerFilterAdd(origin, string(eff.GetIKey()))
		}
	}

	// Authority gate: accept the effect only if we already track the
	// key locally — either subscribed to it, or the index already has
	// tips (a previous local write installed them).
	//
	// SubscriptionEffects are exempt and respond with an empty ACK so
	// ensureSubscribed isn't deadlocked when nobody yet has authority
	// for a brand-new key.
	//
	// TxnBinds touch multiple keys; collectSubscribers replicates them
	// to peers subscribed to any touched key, so the gate must accept
	// the bind when authority holds for any key in bind.Keys (not just
	// eff.Key, the canonical first key).
	key := immutableKeyString(eff.GetIKey())
	_, subscribed := e.subscriptions.Load(key)
	{
		authoritative := subscribed || e.index.ContainsInternal(key) != nil

		if !authoritative {
			if bind := eff.GetTxnBind(); bind != nil {
				for _, kb := range bind.GetKeys() {
					kbKey := bindKeyString(kb)
					if _, sub := e.subscriptions.Load(kbKey); sub || e.index.ContainsInternal(kbKey) != nil {
						authoritative = true

						break
					}
				}
			}
		}

		if !authoritative {
			if sub := eff.GetSubscription(); sub != nil {
				slog.Debug("HandleRemote: empty bootstrap response for no-authority subscription",
					"key", key, "offset", notify.GetOrigin(), "unsubscribe", sub.GetUnsubscribe())

				return nil, nil
			}

			slog.Debug("HandleRemote: dropping notify for key with no local authority",
				"key", key, "offset", notify.GetOrigin())

			return []*pb.NackNotify{{Key: eff.GetIKey(), NotSubscribed: true}}, nil
		}
	}

	// Validate fork_choice_hash: must be present and correct on all effects.
	// This hash is the global tiebreaker for ALL effect ordering (merges,
	// winner selection, DAG sort, FWW). Rejecting missing or incorrect
	// hashes prevents a malicious peer from gaming deterministic ordering.
	expected := ComputeForkChoiceHash(pb.NodeID(eff.GetNodeId()), eff.GetHlc())
	if !bytes.Equal(eff.GetForkChoiceHash(), expected) {
		return nil, fmt.Errorf("fork_choice_hash missing or mismatch for offset %v", notify.GetOrigin())
	}

	// Membership announcements publish directly, without a closure walk.
	membership := emptySubscription(eff)
	if membership {
		e.effectCache.HoldAdmission(key)
		defer e.effectCache.FinishPublication(key)
	}

	staged := make([]Tip, 0, 1)
	if err := e.putIngested(r(notify.GetOrigin()), eff, &staged); err != nil {
		return nil, err
	}
	defer e.effectCache.discardBatch(staged)

	// Verdict-snapshot arrival ends horizon wait for every txn it adjudicates.
	e.applySnapshotVerdicts(eff)

	// Register visibility before installing any projection. Receipt alone
	// makes no promise: a failed install cannot ACK a bind.
	if bind := eff.GetTxnBind(); bind != nil {
		slog.Debug("HandleRemote: processing remote bind", "offset", notify.GetOrigin())
		e.handleRemoteBind(bind, r(notify.GetOrigin()), eff.GetTxnId())
	}

	slog.Debug("HandleRemote: updating index",
		"key", key, "offset", notify.GetOrigin().GetOffset(),
		"deps", eff.GetDeps())

	var nacks []*pb.NackNotify
	canonicalIndexable := e.isServed(eff.GetIKey())
	indexed := canonicalIndexable
	if bind := eff.GetTxnBind(); bind != nil {
		// Publish all projections with one discovery lifetime, just as NACK
		// ingestion does. A fresh closure per key repeats the whole bind.
		frontiers := make(ingestedFrontiers)
		if canonicalIndexable {
			frontiers.add(key, r(notify.GetOrigin()))
		}

		for _, kb := range bind.GetKeys() {
			kbKey := bindKeyString(kb)
			if _, ok := e.subscriptions.Load(kbKey); ok {
				frontiers.add(kbKey, r(notify.GetOrigin()))
			}
		}

		if err := e.installBindFrontiers(frontiers); err != nil {
			return nil, err
		}

		indexed = len(frontiers) != 0
	} else if canonicalIndexable && membership {
		// Subscribe and unsubscribe consume no data tips. Publish exactly as
		// for a local subscription, without trying to join unrelated history.
		e.effectCache.attach(key, r(notify.GetOrigin()), e.effectCache.vertex(r(notify.GetOrigin())))
		e.updateIndex(key, nil, r(notify.GetOrigin()))
		Hooks.RunStoreEffects(e, key, EffectRecord{r(notify.GetOrigin()), eff})
	} else if canonicalIndexable {
		incoming := r(notify.GetOrigin())

		live, complete, err := e.installIngestedTipsWithOwnership(key, false, incoming)
		if !complete {
			if len(live) == 0 && err != nil {
				return nil, err
			}

			slog.Warn("frontier closure incomplete; retaining unresolved tips", "key", key, "error", err)
		}

		// The sender already has its own effect. Advertise the other
		// surviving evidence without inferring conflict from missing edges.
		if eff.GetSubscription() == nil {
			others := slices.DeleteFunc(live, func(tip Tip) bool { return tip == incoming })
			if len(others) != 0 {
				nack := e.buildEnrichedNack(key, notify.GetOrigin(), others)
				if len(nack.GetTips()) != 0 {
					nacks = append(nacks, nack)
				}
			}
		}
	}

	if indexed {
		// Request reclamation without delaying the replication ACK/NACK.
		defer e.wakeMemoryGovernor()
	}

	var prior []*pendingTxn

	// Only decide the response after installing every projection. A local
	// bind published first is visible here. A later publisher must validate
	// against the installed frontier, even if it began before this receipt.
	if bind := eff.GetTxnBind(); bind != nil {
		lock := e.takeNodeLock()

		for _, kb := range bind.GetKeys() {
			kbKey := bindKeyString(kb)

			kbTips := e.index.ContainsInternal(kbKey)
			if kbTips == nil {
				continue
			}
			// Check for divergence: are there current tips that the bind
			// doesn't know about? The bind knows about its ConsumedTips
			// and its own effects (NewTip + the bind offset itself).
			// Any other tip means a concurrent write happened — NACK.
			diverged := false

			for _, tip := range kbTips.Tips() {
				if tip != r(kb.GetNewTip()) && tip != r(notify.GetOrigin()) && !refsContain(kb.GetConsumedTips(), tip) {
					diverged = true

					break
				}
			}

			if diverged {
				slog.Debug("HandleRemote: bind has unknown tips, NACK",
					"key", kbKey, "consumed_tips", kb.GetConsumedTips(),
					"new_tip", kb.GetNewTip(),
					"current_tips", kbTips.Tips())
				// The sender already owns this bind. Return the other tips.
				tips := make([]Tip, 0, kbTips.Len())
				for _, tip := range kbTips.Tips() {
					if tip != r(notify.GetOrigin()) {
						tips = append(tips, tip)
					}
				}

				nacks = append(nacks, e.buildEnrichedNack(kbKey, notify.GetOrigin(), tips))
			}
		}

		prior = e.priorityCandidates()

		lock.release()

		prior = e.priorityPredecessors(prior, r(notify.GetOrigin()), eff)
	}

	// A handoff captures the frontier only after recording the subscriber.
	if sub := eff.GetSubscription(); sub != nil && eff.GetNodeId() != uint64(e.nodeID) {
		e.applyPeerChange(key, subOp{peer: pb.NodeID(eff.GetNodeId()), unsubscribe: sub.GetUnsubscribe()})

		slog.Debug("HandleRemote: remote subscription, bootstrap NACK",
			"key", key, "from_node", eff.GetNodeId(), "unsubscribe", sub.GetUnsubscribe())

		if handoffKey != "" {
			// Include the announcement if it is still live.
			if !indexed || !slices.Contains(e.PeerSubscribersInternal(key), pb.NodeID(eff.GetNodeId())) {
				return nil, ErrBootstrapIncomplete
			}
		}

		subscriptionTips := e.index.ContainsInternal(key).Tips()

		nack := e.buildSubscriptionNack(key, notify.GetOrigin(), subscriptionTips)
		if handoffKey != "" && len(nack.GetTips()) != len(subscriptionTips) {
			return nil, ErrBootstrapIncomplete
		}

		nacks = append(nacks, nack)
	}

	if len(prior) > 0 {
		var span trace.Span
		if tracing.Enabled() {
			_, span = tracing.Tracer().Start(tracing.ExtractFromBytes(notify.GetTraceContext()), "bind.priority_response", trace.WithAttributes(attribute.Int("prior", len(prior))))
		}

		nacks = e.finishPriorityResponse(notify.GetOrigin(), nacks, prior)

		if span != nil {
			span.End()
		}
	}

	// Fire notification callbacks for remote effects
	if bind := eff.GetTxnBind(); bind != nil {
		if e.horizon != nil {
			// Callbacks deferred to MakeVisible
		} else {
			// Bind effect: wake waiters for each bound key (spurious wakeups OK)
			for _, kb := range bind.GetKeys() {
				e.ownFilterAdd(string(kb.GetKey()))

				e.notifyKeyAdded(bindKeyString(kb))
			}
		}
	} else if data := eff.GetData(); data != nil {
		// Non-transactional data effect
		switch data.GetOp() {
		case pb.EffectOp_UNKNOWN_OP:
			// Unspecified operations do not trigger notifications.
		case pb.EffectOp_INSERT_OP:
			e.ownFilterAdd(key)

			e.notifyKeyAdded(key)
		case pb.EffectOp_REMOVE_OP:
			if len(data.GetId()) == 0 {
				e.notifyKeyDeleted(key)
			} else if data.GetCollection() == pb.CollectionKind_ORDERED || data.GetCollection() == pb.CollectionKind_KEYED {
				// Element remove on ordered/keyed collection — chain-wake
				e.ownFilterAdd(key)

				e.notifyKeyAdded(key)
			}
		}
	}

	return nacks, nil
}

// receiveFrontiers admits the advertised roots together. Only closure loads
// dependencies. A snapshot on any key can supply evidence for the batch.
func (e *Engine) receiveFrontiers(frontiers ingestedFrontiers) (verdictMap, error) {
	if len(frontiers) == 0 {
		return nil, nil
	}

	verdicts := make(verdictMap)

	var (
		err    error
		staged []Tip
	)
	defer func() { e.effectCache.discardBatch(staged) }()

	for key, tips := range frontiers {
		_, subscribed := e.subscriptions.Load(key)
		roots := slices.Collect(maps.Keys(tips))
		batch := Hooks.ApplyGetEffects(e, key, false, roots...)
		for _, tip := range roots {
			eff, loadErr := e.stageFrontierRoot(key, tip, batch[tip], &staged)
			if loadErr != nil {
				slog.Debug("frontier tip unavailable", "key", key, "ref", tip, "error", loadErr)
				delete(tips, tip)

				continue
			}

			if transactionRecord(eff) {
				delete(tips, tip)

				continue
			}

			if eff.GetSnapshot() != nil {
				err = errors.Join(err, e.harvestResponseVerdicts(tip, eff, verdicts))
			}

			if !subscribed {
				continue
			}

			e.applySnapshotVerdicts(eff)
		}

		if !subscribed || len(tips) == 0 {
			delete(frontiers, key)
		}
	}

	if len(frontiers) > 0 {
		e.installIngestedFrontiers(frontiers, verdicts)
	}

	return verdicts, err
}

func (e *Engine) stageFrontierRoot(key string, tip Tip, eff *pb.Effect, staged *[]Tip) (*pb.Effect, error) {
	if eff == nil {
		return nil, fmt.Errorf("frontier %v: %w", tip, ErrEffectNotFound)
	}

	if e.effectCache != nil {
		if v, ok := e.effectCache.nodes.Load(tip); ok && v.Effect() == eff {
			return e.retainEffect(tip, eff, staged)
		}
	}

	expected := ComputeForkChoiceHash(pb.NodeID(eff.GetNodeId()), eff.GetHlc())
	if !bytes.Equal(eff.GetForkChoiceHash(), expected) {
		return nil, fmt.Errorf("fork_choice_hash missing or mismatch for offset %v", tip)
	}

	return eff, e.putIngested(tip, eff, staged)
}

// Only the bind publishes transactional writes and read observations.
// Their records can still be fetched and walked as dependencies.
func transactionRecord(eff *pb.Effect) bool {
	return eff.GetTxnId() != "" && eff.GetTxnBind() == nil
}

// handleRemoteBind processes a TransactionalBindEffect received remotely.
func (e *Engine) handleRemoteBind(bind *pb.TransactionalBindEffect, bindOffset Tip, txnID string) {
	if e.horizon != nil {
		// Remote-arrival: hold the bind invisible until the originator's
		// verdict snapshot arrives (applySnapshotVerdicts in the ingestion
		// path), with a crash-fallback timer as backstop. Without this
		// wait, a reader sees the bind, then later a competitor arrives
		// and reconstruct picks a different winner — the earlier read
		// becomes a retroactive lie.
		e.horizon.Add(txnID, bindOffset, bind)
		e.horizon.ScheduleMakeVisible(txnID, horizonFallbackWait)
	}
}

// HandleReplicationNacks reconciles ordinary single-key fan-out replies.
// Targeted binds and blocking subscriptions collect their own responses.
func (e *Engine) HandleReplicationNacks(sent *pb.OffsetNotify, nacks []*pb.NackNotify) error {
	eff, err := parseWireEffect(sent.GetEffectData())
	if err != nil {
		return fmt.Errorf("decode sent effect: %w", err)
	}

	if eff.GetSubscription().GetUnsubscribe() {
		return nil
	}

	key := immutableKeyString(eff.GetIKey())
	origin := r(sent.GetOrigin())
	frontiers := make(ingestedFrontiers)

	for _, nack := range nacks {
		if !bytes.Equal(nack.GetKey(), eff.GetIKey()) || r(nack.GetConflicting()) != origin {
			return fmt.Errorf("NACK does not match sent effect %v on %q", origin, key)
		}

		// The peer reports its post-install frontier. Our own effect may
		// already have been consumed locally by the time the reply arrives.
		for _, ref := range nack.GetTips() {
			if tip := r(ref); tip != origin && tip != (Tip{}) {
				frontiers.add(key, tip)
			}
		}

		for _, detail := range nack.GetTipDetails() {
			if tip := r(detail.GetRef()); tip != origin && tip != (Tip{}) {
				frontiers.add(key, tip)
			}
		}
	}

	_, err = e.receiveFrontiers(frontiers)

	return err
}

// HandleNack ingests a direct reply carrying a canonical trie address.
func (e *Engine) HandleNack(nack *pb.NackNotify) error {
	if nack == nil {
		return nil
	}

	slog.Debug("HandleNack: received", "key", nack.GetKey(),
		"conflicting_offset", nack.GetConflicting().GetOffset(),
		"tip_count", len(nack.GetTips()))

	key := string(nack.GetKey())

	groups := []keyNacks{{key: key, details: nack.GetTipDetails()}}
	if _, err := e.receiveFrontiers(advertisedFrontiers(groups)); err != nil {
		return fmt.Errorf("ingest NACK for key %q: %w", nack.GetKey(), err)
	}

	return nil
}

// buildSubscriptionNack advertises resident history for membership and discovery.
// These replies do not adjudicate a transaction: bootstrap needs the tips, and
// asynchronous ingestion needs TipDetails.Ref. Ingestion
// reads classification and dependencies from the fetched effects. Expanding a
// shared bind here would repeat its entire write set for each subscribed key.
func (e *Engine) buildSubscriptionNack(key string, conflicting *pb.EffectRef, tips []Tip) *pb.NackNotify {
	nack := &pb.NackNotify{Key: []byte(key), Conflicting: conflicting}
	if e.effectCache == nil {
		return nack
	}

	records := Hooks.ApplyGetEffects(e, key, true, tips...)
	for _, tip := range tips {
		if records[tip] == nil {
			continue
		}

		ref := toPbRef(tip)
		nack.Tips = append(nack.Tips, ref)
		nack.TipDetails = append(nack.TipDetails, &pb.NackTipDetail{Ref: ref})
	}

	return nack
}

// buildEnrichedNack constructs a NackNotify advertising the subset
// of `tips` for which this node holds the bytes locally. A NACK is
// an authority claim that the receiver will walk, so tips whose
// bytes we don't hold are dropped — advertising them would propagate
// an unresolvable reference.
//
// Lookup is local-only: a remote fetch fallback would synchronously
// block the receive path with network I/O for every tip in every
// NACK.
func (e *Engine) buildEnrichedNack(key string, conflicting *pb.EffectRef, tips []keytrie.EffectRef) *pb.NackNotify {
	nack := &pb.NackNotify{
		Key:         []byte(key),
		Conflicting: conflicting,
	}

	if e.effectCache == nil {
		return nack
	}

	records := Hooks.ApplyGetEffects(e, key, true, tips...)
	for _, tp := range tips {
		eff := records[tp]
		if eff == nil {
			continue
		}

		nack.Tips = append(nack.Tips, toPbRef(tp))
		nack.TipDetails = append(nack.TipDetails, nackCandidateDetail(tp, eff))
	}

	return nack
}

// Include only evidence used by certification. A shared bind can appear
// once per key, so its full write set must stay out of these replies.
func nackCandidateDetail(tp Tip, eff *pb.Effect) *pb.NackTipDetail {
	detail := &pb.NackTipDetail{
		Ref:    toPbRef(tp),
		IsData: eff.GetData() != nil,
	}
	if bind := eff.GetTxnBind(); bind != nil {
		detail.IsBind = true
		detail.BindForkChoiceHash = ComputeForkChoiceHash(pb.NodeID(bind.GetOriginatorNodeId()), bind.GetTxnHlc())
	} else if !detail.GetIsData() {
		detail.Deps = eff.GetDeps()
	}

	return detail
}

// Evicted keys are detached under the trie lock and released by the governor.
type evictedKey struct {
	admission *keyAdmission
	key       string
	ls        *leafState
	ownedKey  bool
}

func (e *Engine) detachEvictedKey(key string, ls *leafState) bool {
	if e.closed.Load() {
		return false
	}

	admission, ok := e.detachAdmission(key)
	if !ok {
		return false
	}

	key = e.retainKey(key)
	e.releaseMu.Lock()
	e.releaseItems = append(e.releaseItems, evictedKey{key: key, ls: ls, ownedKey: true, admission: admission})
	e.releaseMu.Unlock()

	return true
}

func (e *Engine) onLeafEvicted(key string, _ []Tip, _ *leafState) {
	if e.closed.Load() {
		return
	}
	// Count the real cold-key eviction here (once per victim) — the bounded
	// sweep chose this key under memory pressure. Distinct from the vertex
	// reclaim churn delete() counts.
	e.effectCache.RecordColdEviction()

	// Async: the unsubscribe broadcast is network I/O and must not run under
	// the sweep lock. Future reads re-subscribe and bootstrap fresh.
	go e.broadcastUnsubscribe(key)
}

// Drop the key projection without disturbing other projections of shared binds.
func (e *Engine) releaseChainRefs(key string, tips []Tip, ls *leafState) {
	if e.effectCache == nil {
		return
	}

	e.releaseLeafState(key, ls)

	visited := make(map[Tip]struct{}, len(tips)*8)

	stack := append([]Tip(nil), tips...)
	for len(stack) > 0 {
		t := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if _, seen := visited[t]; seen {
			continue
		}

		visited[t] = struct{}{}

		eff, ok := e.effectCache.detach(key, t)
		if !ok {
			continue // not resident — nothing below to release
		}

		for dep := range keyDeps(key, eff) {
			stack = append(stack, r(dep))
		}
	}
}

func (e *Engine) releaseLeafState(key string, ls *leafState) {
	// Prevent a concurrent read from republishing on a detached leaf.
	if ls != nil {
		if cs := ls.subdag.Swap(evictedSubdag); cs != nil && cs != evictedSubdag {
			e.cachedDagBytes.Add(-cs.bytes)
		}

		ls.subMu.Lock()
		e.setSubscribers(ls, nil)
		ls.subMu.Unlock()
	}
}

// broadcastUnsubscribe announces that this node has given up authority on key
// with a dependency-free membership effect. Peers can process the departure
// even after the evicted data has been reclaimed.
func (e *Engine) broadcastUnsubscribe(key string) {
	if err := e.announceUnsubscribe(key, false); err != nil {
		slog.Error("broadcast unsubscribe", "error", err)
	}
}

// UnsubscribeBeforeLeave relinquishes a key on a departing ephemeral node.
// The caller must stop using the key and leave the cluster immediately after.
// The resident graph is discarded with the runtime.
func (e *Engine) UnsubscribeBeforeLeave(key string) error {
	e.dropSubscription(key)

	return e.announceUnsubscribe(key, true)
}

func (e *Engine) announceUnsubscribe(key string, leaving bool) error {
	if e.closed.Load() {
		return nil
	}

	if e.broadcaster != nil {
		hlc := timestamppb.New(e.clock.Now())
		offset := e.nextOffset()

		address := []byte(key)

		unsub := &pb.Effect{
			Key: keytrie.WireKeyBytes(address), IKey: address,
			Hlc:            hlc,
			NodeId:         uint64(e.nodeID),
			ForkChoiceHash: ComputeForkChoiceHash(e.nodeID, hlc),
			Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{
				SubscriberNodeId: uint64(e.nodeID),
				Unsubscribe:      true,
			}},
		}
		if data, err := MarshalEffect(unsub); err == nil {
			if e.effectCache != nil {
				if err := e.effectCache.put(offset, unsub, false, nil); err != nil {
					return err
				}
				defer e.effectCache.discardStaged(offset)
			}

			e.fireLocalEffect(offset, unsub)

			notify := BuildOffsetNotify(e.nodeID, offset, unsub, data, nil)
			if leaving {
				return e.sendBeforeLeave(notify)
			}

			e.broadcaster.Broadcast(notify)
		} else {
			return fmt.Errorf("marshal unsubscribe: %w", err)
		}
	}

	return nil
}

func (e *Engine) sendBeforeLeave(notify *pb.OffsetNotify) error {
	// The transport stops immediately after this call. Wait for replies
	// instead of abandoning unacknowledged departure notifications.
	peers := e.broadcaster.PeerIDs()
	errs := make([]error, len(peers))

	var wg sync.WaitGroup
	for i, peer := range peers {
		wg.Go(func() { _, errs[i] = e.broadcaster.ReplicateTo(notify, peer) })
	}

	wg.Wait()

	return errors.Join(errs...)
}

// ErrClosed indicates that the engine has stopped accepting work.
var ErrClosed = errors.New("engine is closed")

// Close performs graceful shutdown of the engine and its background components.
func (e *Engine) Close() error { return e.CloseWithDisconnect(nil) }

// CloseWithDisconnect drains modules before disconnecting transport.
func (e *Engine) CloseWithDisconnect(disconnect func()) error {
	if e.closed.Swap(true) {
		if disconnect != nil {
			disconnect()
		}

		return nil
	}

	if e.memGovStop != nil {
		close(e.memGovStop)
		e.memGovWg.Wait()
	}

	// A causal caller may already have returned. Let outstanding enrollment
	// finish publication before closing transport.
	e.pendingBootstraps.Range(func(_ Tip, b *bootstrapCollector) bool {
		if b.done != nil {
			<-b.done

			if b.repair != nil {
				<-b.repair
			}
		}

		return true
	})

	Hooks.Drain.Run(func(drain func(*Engine)) { drain(e) })

	if disconnect != nil {
		disconnect()
	}

	return nil
}

// storeWireData parses wire-format bytes and caches the deserialized effect.
// Wire format: [4-byte LE keyLen][key][protoData].
func (e *Engine) storeWireData(offset Tip, wireData []byte, staged *[]Tip) error {
	eff, err := parseWireEffect(wireData)
	if err != nil {
		return err
	}

	return e.putIngested(offset, eff, staged)
}
