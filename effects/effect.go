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
	"sync"
	"sync/atomic"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	clox "github.com/swytchdb/engine/cache"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/crdt"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// isServed reports local subscription membership.
func (e *Engine) isServed(key []byte) bool {
	_, sub := e.subscription(string(key))

	return sub
}

// Receipt makes an effect available to readers. A publisher holds a temporary
// pin until closure can adopt the projections it actually reaches.
func (e *Engine) putIngested(tip Tip, eff *pb.Effect, pins *[]Tip) error {
	if e.effectCache == nil {
		return nil
	}

	if err := e.effectCache.putWithPin(tip, eff, false, nil, pins != nil); err != nil {
		return err
	}

	if pins != nil {
		*pins = append(*pins, tip)
	}
	// Preserve the actual receipt observation even when the application has
	// not read this key yet. A later prepared DAG fills any missing parents.
	e.observeTemporal(tip, eff, true)

	return nil
}

// bootstrapCollector correlates replies to a discovery request. Background
// probes consume nacks. Subscription callers join the same in-flight work at
// either causal readiness or full completion.
type bootstrapCollector struct {
	key   string // canonical address of the request; replies carry its wire name
	nacks chan *pb.NackNotify

	published chan struct{} // coalesced wakeup for outstanding metadata
	causal    chan struct{} // a holder's post-enrollment history passed checked closure
	done      chan struct{} // all replies processed, err and repair are final
	repair    chan struct{} // only when unreachable tips require background recovery
	err       error
}

// Engine is the central coordinator for the causal effect log.
// The index and vertex pool synchronize their own state. Engine locks protect
// lifecycle transitions and shared bookkeeping; Context owns command-local state.
type Engine struct {
	tier     *diskTier
	recovery atomic.Pointer[recoveryRun]
	// index is the per-key tip frontier. Its leaf payload is *leafState,
	// which carries the cached subdag (and, later, eviction metadata) for
	// each key — one structure, the trie, owns both the tips and the
	// derived read cache.
	index         *keytrie.Critbit[leafState]
	broadcaster   Broadcaster // nil for standalone
	cloudReader   CloudReader // nil when no cloud is configured (standalone/dev)
	ancestryLoads sync.Map    // Tip -> *ancestryLoad, only while a producer is active

	nodeID       pb.NodeID
	capabilities []string
	location     []string
	buildVersion string
	clock        *crdt.HLC
	temporal     temporalEvidence

	// Durable engines reserve a disjoint range before publishing effects.
	nextOff atomic.Uint64

	historyMu       sync.Mutex
	historyOverlays *historyOverlay

	// Local subscriptions and their bootstrap state.
	subscriptions *xsync.Map[string, *subscriptionState]

	safety atomic.Pointer[safetyMap]

	// Transaction state
	pendingTxns   *xsync.Map[keytrie.EffectRef, *pendingTxn]
	txAbortCounts *xsync.Map[string, *atomic.Int32]

	// Adaptive serialization state (§5)
	rttProvider        PeerRTTProvider
	serializationState *xsync.Map[string, *keySerializationState]

	// Subscription bootstrapping: request reference → *bootstrapCollector
	pendingBootstraps *xsync.Map[Tip, *bootstrapCollector]

	// Per-node cluster key filters powering free read-misses (see
	// keyfilter.go and keyfilter_bloom.go). ownKeyFilter holds the keys this
	// node has data for; the cluster layer ships it to each peer at
	// connection establishment so peers can answer a read-miss without
	// subscribing. Until every member runs keyFilterBloomVersion, ownCuckoo
	// holds the same keys in the format older members read, under
	// keyFilterMu. peerFilters caches each peer's keys — bulk from the
	// connection handshake, real-time from inbound SubscriptionEffects — and
	// is read without locks; peerFiltersMu serializes replacing it.
	// ownSnapshotMu guards the marshaled own filters and their version.
	ownKeyFilter   BloomChain
	ownFilterDirty atomic.Bool
	keyFilterMu    sync.RWMutex
	ownCuckoo      CuckooChain
	cuckooRetired  atomic.Bool
	ownSnapshotMu  sync.Mutex
	ownFilterVer   uint64
	ownBloomBytes  []byte
	ownCuckooBytes []byte
	peerFilters    atomic.Pointer[peerFilterSet]
	peerFiltersMu  sync.Mutex

	// Deserialized effect store — effects are immutable once written.
	// Replaces the per-offset CloxCache; eviction is driven by the engine
	// memory governor (see startMemoryGovernor), not the pool itself.
	effectCache *VertexPool

	// Memory governor lifecycle (owned-capacity eviction).
	memGovStop  chan struct{}
	memGovWg    sync.WaitGroup
	memPressure atomic.Pointer[memoryPressure]

	// memTarget is the resolved byte budget the governor holds the pool under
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

	// Each queued admission retains its exact creation references until the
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

	closed     atomic.Bool
	subFailure atomic.Pointer[error]

	// Transaction ID counter
	txnIDCounter atomic.Uint64

	// Striped locks for per-key atomic operations
	locks [4096]sync.Mutex

	// Notification callbacks — fired after effects are durable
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

	// Anti-entropy
	antiEntropyStop chan struct{}
	antiEntropyWg   sync.WaitGroup

	// Debounced reconvergence — coalesces multiple peer recovery events
	// into a single background anti-entropy pass.
	reconvergeTrigger chan struct{}
}

// subscriptionState tracks a subscription's readiness.
// The ready channel is closed once bootstrapping completes.
type subscriptionState struct {
	bootstrapMu  sync.Mutex       // serializes setup and upgrade from an async announcement
	announcement *pb.OffsetNotify // original announcement available for upgrade or recovery
	discovery    atomic.Pointer[bootstrapCollector]
	hasHistory   bool // a holder was installed before a later discovery failure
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
	if e.tier != nil && e.tier.offsetLimit != 0 && seq > e.tier.offsetLimit {
		panic("durable effect offset range exhausted")
	}

	return Tip{uint64(e.nodeID), seq}
}

// GetLock returns a striped lock for the given key using FNV-1a hashing.
func (e *Engine) GetLock(key string) *sync.Mutex {
	return &e.locks[e.lockStripe(key)]
}

func (e *Engine) lockStripe(key string) uint32 {
	hash := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		hash ^= uint32(key[i])
		hash *= 16777619
	}

	return hash % uint32(len(e.locks))
}

// LockKeys holds the same stripes as GetLock until the returned function
// runs. Order by stripe, since different names can alias a mutex and even
// lexically sorted key sets can request the same two stripes in reverse.
func (e *Engine) LockKeys(keys []string) func() {
	if len(keys) == 0 {
		return func() {}
	}

	stripes := make([]uint32, len(keys))
	for i, key := range keys {
		stripes[i] = e.lockStripe(key)
	}

	slices.Sort(stripes)

	stripes = slices.Compact(stripes)
	for _, stripe := range stripes {
		e.locks[stripe].Lock()
	}

	return func() {
		for _, stripe := range slices.Backward(stripes) {
			e.locks[stripe].Unlock()
		}

		stripes = nil
	}
}

type safetyMap struct {
	defaultMode SafetyMode
	rules       []KeyRangeRule
}

func (sm *safetyMap) modeForKey(key string) SafetyMode {
	for _, rule := range sm.rules {
		if keytrie.MatchGlob(key, rule.Pattern) {
			return rule.Mode
		}
	}

	return sm.defaultMode
}

// newEngine initializes in-memory structures. OpenEngine owns startup/recovery.
func newEngine(cfg EngineConfig) *Engine {
	e := &Engine{
		index:              keytrie.NewCritbit[leafState](),
		broadcaster:        cfg.Broadcaster,
		nodeID:             pb.NewNodeID(),
		capabilities:       slices.Clone(cfg.Capabilities),
		location:           slices.Clone(cfg.Location),
		clock:              crdt.NewHLC(),
		rttProvider:        cfg.RTTProvider,
		serializationState: xsync.NewMap[string, *keySerializationState](),
		subscriptions:      xsync.NewMap[string, *subscriptionState](),
		pendingTxns:        xsync.NewMap[keytrie.EffectRef, *pendingTxn](),
		txAbortCounts:      xsync.NewMap[string, *atomic.Int32](),
		pendingBootstraps:  xsync.NewMap[Tip, *bootstrapCollector](),
		effectCache:        newVertexPool(),

		compressValues: cfg.CompressValues,
	}
	if e.location == nil {
		e.location = []string{"earth"}
	}

	e.configureIndexKeyOwnership()

	// Creation refs are seeded at PutSized (one per tipset a vertex occupies) and
	// released from the detached admission on cold eviction; read
	// adoption refs are maintained in publishSubdag. No per-transition trie hook
	// is needed — a superseded tip stays reachable and must keep its ref, so the
	// only refcount signals are creation, adoption, and whole-key removal.

	// Resolve the owned-cache budget. Go's collector limit and runtime heap
	// observations are independent of the cache eviction threshold.
	var memTarget int64
	if cfg.MemoryLimitPercent > 0 && cfg.MemoryLimitPercent <= 1.0 {
		memTarget = int64(float64(clox.GetAvailableMemory()) * cfg.MemoryLimitPercent)
	} else if cfg.MemoryLimit > 0 {
		memTarget = cfg.MemoryLimit
	}

	e.memTarget = memTarget
	e.configureIndexEviction(memTarget)
	e.buildVersion = cfg.BuildVersion

	// System keys ("__swytch:*": membership, flush, ...) are commutative
	// protocol metadata and must never be quorum-gated — a node has to be able
	// to register itself into a minority partition (you can't reach a majority
	// until you've joined, and can't join if joining needs a majority). Pin it
	// as the first rule so first-match-wins makes it an invariant no config can
	// override; the anchored pattern won't match user keys like "_foo".
	e.safety.Store(&safetyMap{
		defaultMode: cfg.DefaultMode,
		rules:       withSystemKeyException(cfg.KeyRangeRules),
	})

	if cfg.Broadcaster != nil {
		e.horizon = newHorizonSet(e)
	}

	e.retireOwnCuckoo()

	return e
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

// EffectCache returns the engine's deserialized effect cache for use by
// the fetch handler (serves effects from cache when the log is unavailable).
func (e *Engine) EffectCache() *VertexPool {
	return e.effectCache
}

// AverageK exposes the index's current eviction threshold for telemetry.
// k now lives on the critbit index (the vertex pool has no eviction policy of
// its own), so heartbeat stats read it from here rather than the effect cache.
func (e *Engine) AverageK() float64 {
	return e.index.EvictK()
}

// EvictStats exposes the index's adaptive-eviction internals for telemetry.
func (e *Engine) EvictStats() keytrie.EvictStats {
	return e.index.EvictStats()
}

// ArenaBytes returns the critbit index's slot-array footprint (the trie
// skeleton), distinct from the vertex pool's effect bytes (EffectCache().Bytes()).
// Exposed for telemetry so the two memory consumers can be compared directly.
func (e *Engine) ArenaBytes() int64 {
	if e.index == nil {
		return 0
	}

	return e.index.ArenaBytes()
}

// VertexCount returns the number of effects resident in the vertex pool.
func (e *Engine) VertexCount() int {
	if e.effectCache == nil {
		return 0
	}

	return e.effectCache.EntryCount()
}

// MemoryTarget returns the byte budget the governor holds the vertex pool
// under (0 = unbounded, no --maxmemory configured). The pool is byte-bounded
// rather than slot-bounded, so this is its capacity for heartbeat telemetry.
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

	if err := e.subscriptionStore().dropPeer(peer); err != nil {
		e.subscriptionError(err)

		return
	}

	if e.Durable() {
		e.refreshStorageRedundancy()
	}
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
	e.setStoragePeerSource(b)

	if e.horizon == nil && b != nil {
		e.horizon = newHorizonSet(e)
	}

	e.retireOwnCuckoo()
}

// SetRTTProvider supplies heartbeat measurements for subscription routing and leader selection.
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

// ErrCDNBlobMissing marks a definitive CDN 404, not a transport failure.
// Closure exhausts that boundary. Reconstruction separately determines whether
// the absent history is needed to produce a value.
var ErrCDNBlobMissing = errors.New("cdn blob missing")

// ErrEffectNotFound is a peer's definitive empty fetch response. An unreachable
// peer must return a transport error instead; closure cannot exhaust that path.
var ErrEffectNotFound = errors.New("effect not found on peer")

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
		if errors.Is(loadErr, ErrCDNBlobMissing) {
			return nil, nil
		}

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

	read := func(ctx context.Context, key string) ([]Tip, []CloudEffect, []Tip, error) {
		return e.cloudReader.CloudTips(ctx, wireKey(key))
	}
	if reader, ok := e.cloudReader.(interface {
		CloudTipsInternal(context.Context, string) ([]Tip, []CloudEffect, []Tip, error)
	}); ok {
		read = reader.CloudTipsInternal
	}

	tips, sidecar, _, err := read(ctx, key)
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
	op := newClosureOperation(e, make(map[Tip]error))
	defer op.release()

	for _, ce := range sidecar {
		if err := e.putIngested(ce.Tip, ce.Eff, &op.pins); err != nil {
			return err
		}
	}

	// Order the actual index change with local publication. A stale
	// closure loses the CAS and retries discovery without holding nodeMu.
	op.cas = func(k string, old, next *keytrie.TipSet) (*keytrie.TipSet, bool) {
		lock := e.takeNodeLock()
		defer lock.release()

		return e.index.InsertInternal(k, old, next)
	}
	if _, _, err := op.publish(key, tips, true); err != nil {
		return fmt.Errorf("%w: close cloud frontier for %q: %w", ErrCloudUnavailable, key, err)
	}

	return nil
}

// mintVerdict publishes the verdict locally before notifying peers.
func (e *Engine) mintVerdict(key string, currentSet *keytrie.TipSet, eff *pb.Effect) (Tip, error) {
	e.effectCache.holdAdmission(key)

	data, err := e.effectCache.MarshalEffect(eff)
	if err != nil {
		e.effectCache.finishPublication(key)
		return Tip{}, err
	}

	offset := e.nextOffset()
	if e.effectCache != nil {
		if err := e.effectCache.Put(offset, eff); err != nil {
			e.effectCache.finishPublication(key)
			return Tip{}, err
		}
	}

	e.updateIndex(key, currentSet, offset)
	e.fireLocalEffect(offset, eff)

	if e.broadcaster != nil {
		notify := BuildOffsetNotify(e.nodeID, offset, eff, data, context.Background())
		if b, ok := e.broadcaster.(VerdictBroadcaster); ok {
			b.BroadcastVerdict(notify, data)
		} else {
			e.broadcaster.BroadcastWithData(notify, data)
		}
	}

	e.effectCache.finishPublication(key)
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

// UpdateSafetyRules atomically replaces the key-range safety configuration.
func (e *Engine) UpdateSafetyRules(defaultMode SafetyMode, rules []KeyRangeRule) {
	e.safety.Store(&safetyMap{
		defaultMode: defaultMode,
		rules:       withSystemKeyException(rules),
	})
}

// withSystemKeyException returns a private copy of rules with the pinned
// "__swytch:*" UnsafeMode rule prepended. System keys are commutative protocol
// metadata that must never be quorum-gated, so first-match-wins makes this an
// invariant no config can override. Copying detaches the running config from
// the caller's slice, so later mutations can't reach into the live engine.
func withSystemKeyException(rules []KeyRangeRule) []KeyRangeRule {
	out := make([]KeyRangeRule, 0, len(rules)+1)

	out = append(out, KeyRangeRule{Pattern: logicalAddress("__swytch:*"), Mode: UnsafeMode})
	for _, rule := range rules {
		rule.Pattern = logicalAddress(rule.Pattern)
		out = append(out, rule)
	}

	return out
}

func (e *Engine) modeForKey(key string) SafetyMode {
	return e.safety.Load().modeForKey(key)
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

// emitSnapshot writes a verdict-carrying snapshot over the published tips.
func (e *Engine) emitSnapshot(key string, verdicts map[string]pb.Verdict, evidence *pb.BindEvidence, outstanding ...*pb.SubscriberSet) error {
	var pending *pb.SubscriberSet
	if len(outstanding) != 0 {
		pending = outstanding[0]
	}

	return e.emitVerdict(key, verdicts, evidence, pending, false)
}

// Seed discovery with the decision before it leaves the local horizon.
// All compacted keys share competition discovery, never value roots.
func (e *Engine) verdictView(keys []string, snap *pb.SnapshotEffect, frontiers map[string]snapshotFrontier) *snapshotReadView {
	if len(keys) == 0 {
		return nil
	}

	view := newSnapshotReadView(e, context.Background())
	maps.Copy(view.frontiers, frontiers)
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

func (e *Engine) verdictState(key string, deps []Tip, snap *pb.SnapshotEffect) *pb.ReducedEffect {
	view := e.verdictView([]string{key}, snap, map[string]snapshotFrontier{key: {resolved: deps}})

	return view.materializeVerdict(key)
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
	if e.subscriptionErr() != nil {
		return nil
	}

	return state
}

func (e *Engine) emitVerdict(key string, verdicts map[string]pb.Verdict, evidence *pb.BindEvidence, outstanding *pb.SubscriberSet, compact bool) error {
	var view *snapshotReadView
	if compact {
		view = e.verdictView([]string{key}, &pb.SnapshotEffect{TxnVerdicts: verdicts, OutstandingSubscribers: outstanding}, nil)
	}

	return e.publishVerdict(key, verdicts, evidence, outstanding, view, nil)
}

func (e *Engine) publishVerdict(key string, verdicts map[string]pb.Verdict, evidence *pb.BindEvidence, outstanding *pb.SubscriberSet, view *snapshotReadView, binds []Tip) error {
	hlc := timestamppb.New(e.clock.Now())
	address := []byte(key)
	eff := &pb.Effect{
		Key: keytrie.WireKeyBytes(address), IKey: address,
		Hlc:            hlc,
		NodeId:         uint64(e.nodeID),
		ForkChoiceHash: ComputeForkChoiceHash(e.nodeID, hlc),
		Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
			TxnVerdicts: verdicts,
			Evidence:    evidence,
		}},
	}

	snapshot := eff.GetSnapshot()
	snapshot.OutstandingSubscribers = outstanding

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
		eff.Deps = toPbRefs(compactTips(binds))
	} else {
		eff.Deps = toPbRefs(frontier.resolved)
		if view != nil {
			snapshot.State = view.materializeVerdict(key)
			snapshot.Collection = snapshot.GetState().GetCollection()
		}
	}

	offset, err := e.mintVerdict(key, currentSet, eff)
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

// applySnapshotVerdicts promotes every txn named in a SnapshotEffect's
// verdict map out of horizon. The verdict snapshot is emitted by the
// originator only after finishing the pending transaction (every subscriber
// responded, isRealConflict cleared), so its arrival is strictly stronger
// evidence than the 1×RTT timer that any concurrent competitor has had
// its chance. MakeVisible is idempotent — txns not in horizon are a
// no-op, and the timer-driven path remains as a crash fallback.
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
// standalone transaction records can only satisfy dependency acquisition.
//
// EffectData may be in wire format [4-byte LE keyLen][key][protoData] or
// raw proto bytes. Both are handled transparently.
//
// Returns all NACKs generated (one per diverged key) so the caller can
// send them synchronously as the ReplicateTo response.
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
		return &pb.NackNotify{Key: notify.GetKey(), Conflicting: notify.GetOrigin(), NotSubscribed: true}, nil
	}

	return nacks[0], nil
}

func (e *Engine) handleRemote(notify *pb.OffsetNotify, handoffKey string) (reply []*pb.NackNotify, retErr error) {
	if err := e.subscriptionErr(); err != nil {
		return nil, err
	}
	defer func() {
		if err := e.subscriptionErr(); err != nil {
			reply = nil
			retErr = errors.Join(retErr, err)
		}
	}()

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

	effectData := notify.GetEffectData()
	if len(effectData) == 0 {
		// Need to fetch from the originator
		if e.broadcaster == nil {
			return nil, nil
		}

		slog.Debug("HandleRemote: fetching missing effect data", "offset", notify.GetOrigin())

		var err error

		effectData, err = e.broadcaster.FetchFromAny(notify.GetOrigin(), PreferPeers)
		if err != nil {
			return nil, err
		}
	}

	// Parse wire format: [4-byte LE keyLen][key][protoData]
	// If it doesn't look like wire format, treat as raw proto bytes.
	protoData := effectData
	if len(effectData) > 4 {
		keyLen := binary.LittleEndian.Uint32(effectData[:4])
		if keyLen > 0 && uint32(len(effectData)) >= 4+keyLen {
			protoData = effectData[4+keyLen:]
		}
	}

	// Deserialize to inspect
	eff := &pb.Effect{}
	if err := UnmarshalEffect(protoData, eff); err != nil {
		return nil, err
	}

	if handoffKey != "" {
		sub := eff.GetSubscription()
		if !emptySubscription(eff) || transactionRecord(eff) || sub.GetDiscovery() || sub.GetEphemeral() || sub.GetUnsubscribe() ||
			string(eff.GetIKey()) != handoffKey || !bytes.Equal(eff.GetKey(), notify.GetKey()) ||
			eff.GetNodeId() != notify.GetOrigin().GetNodeId() || eff.GetNodeId() != sub.GetSubscriberNodeId() || eff.GetNodeId() == uint64(e.nodeID) {
			return nil, fmt.Errorf("invalid subscription for %q", handoffKey)
		}
	}

	// Discovery probes (anti-entropy) are ephemeral wire-only messages —
	// handle them before fork_choice_hash validation and log storage since
	// they are never persisted and only need to trigger a NACK response.
	if sub := eff.GetSubscription(); sub != nil && sub.GetDiscovery() {
		key := immutableKeyString(eff.GetIKey())
		slog.Debug("HandleRemote: discovery probe, sending NACK only",
			"key", key, "from_node", eff.GetNodeId())

		if e.broadcaster != nil {
			initialTips := e.index.ContainsInternal(key)

			var tipOffsets []keytrie.EffectRef
			if initialTips != nil {
				tipOffsets = initialTips.Tips()
			}

			nack := e.buildSubscriptionNack(key, notify.GetOrigin(), tipOffsets)
			e.broadcaster.SendNack(nack, pb.NodeID(notify.GetOrigin().GetNodeId()))
		}

		return nil, nil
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
		if e.OnEphemeralSubscribe != nil {
			e.OnEphemeralSubscribe(notify.GetOrigin().GetNodeId(), eff.GetKey(), sub.GetUnsubscribe())
		}

		return nil, nil
	}

	// Ephemeral pub/sub message — wire-only PUBLISH payload, delivered
	// directly to local subscribers. Never stored, never indexed, never
	// re-broadcast.
	if msg := eff.GetPubsubMessage(); msg != nil {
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
	_, subscribed := e.subscription(key)
	{
		authoritative := subscribed || e.index.ContainsInternal(key) != nil

		if !authoritative {
			if bind := eff.GetTxnBind(); bind != nil {
				for _, kb := range bind.GetKeys() {
					kbKey := bindKeyString(kb)
					if _, sub := e.subscription(kbKey); sub || e.index.ContainsInternal(kbKey) != nil {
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

			return []*pb.NackNotify{{Key: eff.GetKey(), NotSubscribed: true}}, nil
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
	membership := !transactionRecord(eff) && emptySubscription(eff)
	if membership {
		e.effectCache.holdAdmission(key)
		defer e.effectCache.finishPublication(key)
	}

	pins := make([]Tip, 0, 1)
	if err := e.putIngested(r(notify.GetOrigin()), eff, &pins); err != nil {
		return nil, err
	}
	defer e.effectCache.releaseEvidence(pins)

	// Legacy individual notifications can satisfy acquisition, including
	// concurrent waits for a bind's dependencies. A transaction record
	// cannot independently advance the frontier or convey a verdict.
	if transactionRecord(eff) {
		e.receivedEffect(r(notify.GetOrigin()))

		return nil, nil
	}

	// Verdict-snapshot arrival ends horizon wait for every txn it adjudicates.
	e.applySnapshotVerdicts(eff)

	// Register visibility before installing any projection. Receipt alone
	// makes no promise: a failed install cannot ACK a bind.
	if bind := eff.GetTxnBind(); bind != nil {
		slog.Debug("HandleRemote: processing remote bind", "offset", notify.GetOrigin())
		e.handleRemoteBind(bind, r(notify.GetOrigin()), eff.GetTxnId())
	}

	// The effect and its visibility bookkeeping are ready. Wake closure before
	// installing projections: those walks may themselves need the same bind.
	e.receivedEffect(r(notify.GetOrigin()))

	slog.Debug("HandleRemote: updating index",
		"key", key, "offset", notify.GetOrigin().GetOffset(),
		"deps", eff.GetDeps())

	var subscriptionTips []Tip

	var storedTips *keytrie.TipSet

	if eff.GetSubscription() != nil {
		// Adding the announcement invalidates the checkpoint for the
		// whole frontier, but the records it covered remain available.
		storedTips = e.storedSubscriptionTips(key)
		if handoffKey == "" {
			subscriptionTips = e.index.ContainsInternal(key).Tips()
		}
	}

	var nacks []*pb.NackNotify

	// Durable eviction keeps a confirmed subscription valid through publication.
	subscribedSnapshot := subscribed && eff.GetSnapshot() != nil && e.Durable()
	canonicalIndexable := subscribedSnapshot || e.isServed(eff.GetIKey())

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
			if _, ok := e.subscription(kbKey); ok {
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
		e.effectCache.acquireCreation(key, r(notify.GetOrigin()))
		e.updateIndex(key, nil, r(notify.GetOrigin()))
	} else if canonicalIndexable {
		incoming := r(notify.GetOrigin())

		live, complete, err := e.installIngestedTipsWithOwnership(key, subscribedSnapshot, incoming)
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
				// The sender already owns this bind. Echoing its complete
				// key list in every key's NACK makes the response quadratic
				// in transaction size. Preserve all other frontier evidence.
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
	// Existing notifications retain their pre-update reply semantics.
	if sub := eff.GetSubscription(); sub != nil && eff.GetNodeId() != uint64(e.nodeID) {
		if err := e.changePeer(key, pb.NodeID(eff.GetNodeId()), !sub.GetUnsubscribe()); err != nil {
			return nil, err
		}

		slog.Debug("HandleRemote: remote subscription, bootstrap NACK",
			"key", key, "from_node", eff.GetNodeId(), "unsubscribe", sub.GetUnsubscribe())

		if handoffKey != "" {
			// Include the announcement if it is still live. The whole
			// frontier is also a processing witness for storage policy.
			if !indexed || !slices.Contains(e.PeerSubscribersInternal(key), pb.NodeID(eff.GetNodeId())) {
				return nil, ErrBootstrapIncomplete
			}

			subscriptionTips = e.index.ContainsInternal(key).Tips()
		}

		nack := e.subscriptionReply(key, notify.GetOrigin(), subscriptionTips, storedTips)
		if e.tier != nil && len(nack.GetTips()) != len(subscriptionTips) {
			// A concurrent enrollment can already have invalidated the
			// checkpoint before this request. Resolve any remaining cold
			// tips locally before claiming a complete response.
			if err := e.loadColdGraph(key); err != nil {
				return nil, err
			}

			nack = e.buildSubscriptionNack(key, notify.GetOrigin(), subscriptionTips)
		}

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

				if e.OnKeyDataAdded != nil {
					e.OnKeyDataAdded(wireKey(bindKeyString(kb)))
				}
			}
		}
	} else if data := eff.GetData(); data != nil {
		// Non-transactional data effect
		switch data.GetOp() {
		case pb.EffectOp_UNKNOWN_OP:
			// Unspecified operations do not trigger notifications.
		case pb.EffectOp_INSERT_OP:
			e.ownFilterAdd(key)

			if e.OnKeyDataAdded != nil {
				e.OnKeyDataAdded(wireKey(key))
			}
		case pb.EffectOp_REMOVE_OP:
			if len(data.GetId()) == 0 {
				if e.OnKeyDeleted != nil {
					e.OnKeyDeleted(wireKey(key))
				}
			} else if data.GetCollection() == pb.CollectionKind_ORDERED || data.GetCollection() == pb.CollectionKind_KEYED {
				// Element remove on ordered/keyed collection — chain-wake
				e.ownFilterAdd(key)

				if e.OnKeyDataAdded != nil {
					e.OnKeyDataAdded(wireKey(key))
				}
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
		err  error
		pins []Tip
	)
	defer func() { e.effectCache.releaseEvidence(pins) }()

	for key, tips := range frontiers {
		_, subscribed := e.subscription(key)
		for tip := range tips {
			eff, loadErr := e.frontierRoot(key, tip, &pins)
			if loadErr != nil {
				slog.Debug("frontier tip unavailable", "key", key, "ref", tip, "error", loadErr)
				delete(tips, tip)

				continue
			}

			if transactionRecord(eff) {
				delete(tips, tip)
				e.receivedEffect(tip)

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

func (e *Engine) frontierRoot(key string, tip Tip, pins *[]Tip) (*pb.Effect, error) {
	if eff, err := e.localFrontierRecord(key, tip, pins); eff != nil || err != nil {
		return eff, err
	}

	if e.broadcaster == nil {
		return nil, ErrEffectNotFound
	}

	data, err := e.fetchEffect(key, toPbRef(tip), PreferPeers)
	if err != nil {
		return nil, err
	}

	eff, err := parseWireEffect(data)
	if err != nil {
		return nil, err
	}

	expected := ComputeForkChoiceHash(pb.NodeID(eff.GetNodeId()), eff.GetHlc())
	if !bytes.Equal(eff.GetForkChoiceHash(), expected) {
		return nil, fmt.Errorf("fork_choice_hash missing or mismatch for offset %v", tip)
	}

	return eff, e.putIngested(tip, eff, pins)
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

	// Ignore legacy abort_deps. A tentative tip does not establish a losing
	// bind; aborting by offset here can contradict fork choice and expose an
	// aborted transaction during reconstruction. Peer conflict responses decide
	// published binds. Local publication rechecks the observed frontier.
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
		if !bytes.Equal(nack.GetKey(), eff.GetKey()) || r(nack.GetConflicting()) != origin {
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

// HandleNack processes a NACK from a remote peer.
func (e *Engine) HandleNack(nack *pb.NackNotify) error {
	return e.handleNack(nack, nil)
}

// HandlePeerNack retains the transport sender for solicited discovery evidence.
func (e *Engine) HandlePeerNack(peer pb.NodeID, nack *pb.NackNotify) error {
	return e.handleNack(nack, &peer)
}

func (e *Engine) handleNack(nack *pb.NackNotify, peer *pb.NodeID) error {
	if nack == nil {
		return nil
	}

	slog.Debug("HandleNack: received", "key", nack.GetKey(),
		"conflicting_offset", nack.GetConflicting().GetOffset(),
		"tip_count", len(nack.GetTips()))

	// Delivery can wake the probe and retire its collector immediately.
	// Keep the canonical address from this lookup through publication.
	var key string
	if bc, ok := e.pendingBootstraps.Load(r(nack.GetConflicting())); ok {
		key = bc.key
		if string(nack.GetKey()) != wireKey(key) {
			return fmt.Errorf("discovery NACK %v: got key %q, want %q", r(nack.GetConflicting()), nack.GetKey(), wireKey(key))
		}
		if peer != nil {
			e.storagePeerFrontier(key, *peer, nack)
		}

		select {
		case bc.nacks <- nack:
		default: // channel full, drop
		}
	} else {
		key = e.nackKey(nack)
	}

	groups := []keyNacks{{key: key, details: nack.GetTipDetails()}}
	if _, err := e.receiveFrontiers(advertisedFrontiers(groups)); err != nil {
		return fmt.Errorf("ingest NACK for key %q: %w", nack.GetKey(), err)
	}

	return nil
}

// buildSubscriptionNack advertises resident history for membership and discovery.
// These replies do not adjudicate a transaction: bootstrap needs the tips, and
// asynchronous ingestion (including older peers) needs TipDetails.Ref. Ingestion
// reads classification and dependencies from the fetched effects. Expanding a
// shared bind here would repeat its entire write set for each subscribed key.
func (e *Engine) buildSubscriptionNack(key string, conflicting *pb.EffectRef, tips []Tip) *pb.NackNotify {
	return e.subscriptionReply(key, conflicting, tips, e.storedSubscriptionTips(key))
}

func (e *Engine) storedSubscriptionTips(key string) *keytrie.TipSet {
	// A writer error leaves previously published packages readable.
	if e.tier != nil {
		if ls := e.index.LoadDataInternal(key); ls != nil {
			return ls.covered.Load()
		}
	}

	return nil
}

func (e *Engine) subscriptionReply(key string, conflicting *pb.EffectRef, tips []Tip, available *keytrie.TipSet) *pb.NackNotify {
	nack := &pb.NackNotify{Key: e.nackWireKey(key, conflicting), Conflicting: conflicting}
	if e.effectCache == nil {
		return nack
	}

	for _, tip := range tips {
		if _, ok := e.effectCache.Get(tip); !ok && !available.Contains(tip) {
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
		Key:         e.nackWireKey(key, conflicting),
		Conflicting: conflicting,
	}

	if e.effectCache == nil {
		return nack
	}

	for _, tp := range tips {
		eff, ok := e.effectCache.Get(tp)
		if !ok {
			continue
		}

		nack.Tips = append(nack.Tips, toPbRef(tp))
		nack.TipDetails = append(nack.TipDetails, nackTipDetail(tp, eff))
	}

	return nack
}

// nackCandidateDetail is sufficient for local classification. The full key
// list is outgoing metadata, not an input to local fork choice.
func nackCandidateDetail(tp Tip, eff *pb.Effect) *pb.NackTipDetail {
	detail := &pb.NackTipDetail{
		Ref:             toPbRef(tp),
		Hlc:             eff.GetHlc(),
		IsTransactional: eff.GetTxnId() != "",
		Deps:            eff.GetDeps(),
	}
	if data := eff.GetData(); data != nil {
		detail.IsData = true
		detail.Collection = data.GetCollection()
		detail.ElementId = data.GetId()
		detail.Op = data.GetOp()
	}

	if bind := eff.GetTxnBind(); bind != nil {
		detail.IsBind = true
		detail.BindHlc = bind.GetTxnHlc()
		detail.BindNodeId = bind.GetOriginatorNodeId()
		detail.BindForkChoiceHash = ComputeForkChoiceHash(pb.NodeID(bind.GetOriginatorNodeId()), bind.GetTxnHlc())
	}

	return detail
}

// nackTipDetail preserves the existing outgoing per-key consumed-tip metadata.
func nackTipDetail(tp Tip, eff *pb.Effect) *pb.NackTipDetail {
	detail := nackCandidateDetail(tp, eff)
	if bind := eff.GetTxnBind(); bind != nil {
		for _, kb := range bind.GetKeys() {
			detail.BindConsumedTips = append(detail.BindConsumedTips, &pb.KeyConsumedTips{
				Key:          bytes.Clone(keytrie.WireKeyBytes(kb.GetKey())),
				ConsumedTips: kb.GetConsumedTips(),
			})
		}
	}

	return detail
}

// onLeafEvicted is the eviction-notify callback the index invokes after its
// bounded sweep soft-deletes a victim key's leaf (the cold-key teardown). This is
// the sole refcount-release site for cold eviction: the trie hook was retired
// (creation refs live at PutSized, adoption refs at publishSubdag), and unlike
// that hook this callback always carries the key and tips even when the leaf was
// never read (nil leafState) — the case the diff-based hook could not tell from a
// supersede. It releases the key's references, then unsubscribes cluster-wide so
// peers reduce us out of the subscriber set. Future reads re-subscribe and
// bootstrap fresh. The leaf is already soft-deleted by the sweep.
// evictedKey is a cold-evicted key queued for deferred creation-ref release; see
// Engine.releaseItems.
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
	e.effectCache.recordColdEviction()

	// Async: the unsubscribe broadcast is network I/O and must not run under
	// the sweep lock. Future reads re-subscribe and bootstrap fresh.
	go e.broadcastUnsubscribe(key)
}

// releaseChainRefs releases every refcount a key held once its tips are removed
// for flush or graph-tier release. The cached subdag's nodes each hold one
// read-adoption ref (publishSubdag), released first. Then the key's full
// reachable resident chain is walked from tips, scoped to this key (at a bind
// follow only the bind's NewTip for this key, else follow deps), decref'ing each
// visited vertex's creation ref exactly once via a visited set — so a shared bind
// or diamond dep is released once per key, never per parent. Unlike a read's bfs
// this walk does NOT stop at a snapshot LCA: it follows a snapshot's own deps so
// below-snapshot history is released too. The whole key is gone, so releasing
// below-LCA nodes is unconditionally safe here — no unconverged fork can still
// need them. decrefChainNode no-ops on absent tips, so a partially-resident
// chain is safe.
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

		eff, ok := e.effectCache.decrefChainNode(key, t)
		if !ok {
			continue // not resident — nothing below to release
		}

		for dep := range keyDeps(key, eff) {
			stack = append(stack, r(dep))
		}
	}
}

func (e *Engine) releaseLeafState(key string, ls *leafState) {
	// Terminal swap: after this, publishSubdag refuses to install into this
	// leafState, so no racing read can pin vertices on a leaf whose release
	// walk has already run. The sentinel also makes a double release (evict +
	// flush) a no-op.
	if ls != nil {
		if cs := ls.subdag.Swap(evictedSubdag); cs != nil && cs != evictedSubdag {
			e.cachedDagBytes.Add(-cs.bytes)

			for _, tip := range cs.topoOrder {
				e.effectCache.decref(tip)
			}
		}

		ls.subMu.Lock()
		e.setSubscribers(key, ls, nil)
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
	if e.Durable() {
		return fmt.Errorf("cannot discard a durable subscription")
	}
	if err := e.dropSubscription(key); err != nil {
		return err
	}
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
			// OnLocalEffect's contract is that the vertex is resident and owned
			// when the hook runs (the cloud outbox increfs it and panics on a
			// miss). This hand-rolled emit must install like rawEmit does. No
			// leaf will ever release the creation ref — the key is evicted and
			// unsubscribed — so it is dropped right after the hook: whoever
			// increfed there (or nobody) owns the vertex from here.
			if e.effectCache != nil {
				if err := e.effectCache.putWithPin(offset, unsub, true, nil, true); err != nil {
					return fmt.Errorf("store unsubscribe: %w", err)
				}
			}

			e.fireLocalEffect(offset, unsub)

			if e.effectCache != nil {
				e.effectCache.decrefChainNode(key, offset)
				e.effectCache.decref(offset)
			}

			notify := BuildOffsetNotify(e.nodeID, offset, unsub, data, nil)
			if leaving {
				return e.sendBeforeLeave(notify)
			}
			e.broadcaster.BroadcastWithData(notify, notify.GetEffectData())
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
		wg.Go(func() { _, errs[i] = e.broadcaster.ReplicateTo(notify, notify.GetEffectData(), peer) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Close performs graceful shutdown of the engine and its background components.
func (e *Engine) Close() error { return e.CloseWithDisconnect(nil) }

// CloseWithDisconnect lets the runtime keep acquisition available through
// the last durable publication, then drain transport before closing storage.
func (e *Engine) CloseWithDisconnect(disconnect func()) error {
	if e.closed.Swap(true) {
		if disconnect != nil {
			disconnect()
		}
		return nil
	}

	if e.antiEntropyStop != nil {
		close(e.antiEntropyStop)
		e.antiEntropyWg.Wait()
	}

	if e.memGovStop != nil {
		close(e.memGovStop)
		e.memGovWg.Wait()
	}

	// A causal caller may already have returned. Let outstanding enrollment
	// finish publication before saving the participant or closing transport.
	e.pendingBootstraps.Range(func(_ Tip, b *bootstrapCollector) bool {
		if b.done != nil {
			<-b.done

			if b.repair != nil {
				<-b.repair
			}
		}

		return true
	})

	var err error
	if e.tier != nil && e.tier.store != nil && e.tier.checkpointDir != "" {
		// Save subscription inventory even if a subsequent graph fails.
		err = e.saveParticipant()
		if err == nil {
			err = e.SyncStorage()
		}
		err = errors.Join(err, e.subscriptionErr())
	}
	if disconnect != nil {
		disconnect()
	}
	if e.effectCache != nil && e.effectCache.mirror != nil {
		e.reclaimUnreferenced()
		return errors.Join(err, e.effectCache.mirror.Close())
	}
	if e.tier != nil {
		return e.tier.close(err)
	}
	return err
}

// ReconvergeAllKeys triggers a debounced background anti-entropy pass
// to fetch any effects missed during the partition. Multiple calls
// within the debounce window are coalesced into a single pass.
// This replaces the previous approach of deleting all subscriptions,
// which caused a thundering herd of blocking re-bootstraps on the
// read path and cascading peer timeouts.
func (e *Engine) ReconvergeAllKeys() {
	if e.reconvergeTrigger == nil {
		return
	}
	// Non-blocking send — if a trigger is already pending, skip.
	select {
	case e.reconvergeTrigger <- struct{}{}:
	default:
	}
}

// StartAntiEntropy launches a background goroutine that periodically
// exchanges tips with peers and fetches missing effect chains.
// This ensures effects missed during partitions are eventually discovered
// without polluting the log with redundant subscription effects.
// Also starts the reconvergence debounce loop that coalesces peer
// recovery events into background anti-entropy passes.
func (e *Engine) StartAntiEntropy(interval time.Duration) {
	if e.broadcaster == nil {
		return
	}

	e.antiEntropyStop = make(chan struct{})
	e.reconvergeTrigger = make(chan struct{}, 1)
	e.antiEntropyWg.Add(1)
	// Periodic anti-entropy disabled: the reconvergence-on-peer-recovery
	// path handles partition recovery, and normal replication NACKs handle
	// divergence. The periodic sweep over all keys generates excessive
	// traffic and contributes to ACK timeout flapping.
	go e.reconvergeLoop()

	e.startSerializationRelease()
}

// reconvergeLoop waits for peer recovery triggers, debounces them over
// a 2-second window, then runs a single anti-entropy pass. This prevents
// cascading timeouts caused by the old approach of resetting all
// subscriptions on every peer recovery.
func (e *Engine) reconvergeLoop() {
	defer e.antiEntropyWg.Done()

	for {
		select {
		case <-e.antiEntropyStop:
			return
		case <-e.reconvergeTrigger:
		}

		// Debounce: wait 2s for additional recovery events to coalesce.
		debounce := time.NewTimer(2 * time.Second)

		draining := true
		for draining {
			select {
			case <-e.antiEntropyStop:
				debounce.Stop()

				return
			case <-e.reconvergeTrigger:
				// Another peer recovered — restart the debounce window.
				debounce.Reset(2 * time.Second)
			case <-debounce.C:
				draining = false
			}
		}

		if e.closed.Load() {
			return
		}

		slog.Info("reconverge: running anti-entropy after peer recovery")
		e.runAntiEntropy()
	}
}

// runAntiEntropy picks a random peer, asks for its tips on all keys
// we know about, and fetches any chains we're missing.
func (e *Engine) runAntiEntropy() {
	peers := e.broadcaster.PeerIDs()
	if len(peers) == 0 {
		return
	}

	keys := e.index.KeysInternal()

	local, err := e.subscriptionStore().keys()
	if err != nil {
		slog.Error("list subscriptions", "error", err)

		return
	}

	for _, key := range local {
		if e.index.ContainsInternal(key) == nil {
			keys = append(keys, key)
		}
	}

	for _, key := range keys {
		e.probeAndFetchKey(key)
	}
}

// probeAndFetchKey sends a subscription probe to all peers for a single key,
// collects their tips via NACKs, and fetches any missing effect chains.
// The probe is NOT persisted to the log — it's a lightweight wire-only message.
func (e *Engine) probeAndFetchKey(key string) {
	hlc := timestamppb.Now()
	address := []byte(key)
	eff := &pb.Effect{
		Key: keytrie.WireKeyBytes(address), IKey: address,
		Hlc:            hlc,
		NodeId:         uint64(e.nodeID),
		ForkChoiceHash: ComputeForkChoiceHash(e.nodeID, hlc),
		Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{
			SubscriberNodeId: uint64(e.nodeID),
			Discovery:        true,
		}},
	}

	data, err := e.effectCache.MarshalEffect(eff)
	if err != nil {
		return
	}

	// Probes share the reply namespace with subscription effects. Reserve
	// a unique origin even though the probe itself is never persisted.
	origin := e.nextOffset()
	notify := BuildOffsetNotify(e.nodeID, origin, eff, data, nil)

	collector := &bootstrapCollector{
		key:   key,
		nacks: make(chan *pb.NackNotify, 64),
	}

	e.pendingBootstraps.Store(origin, collector)
	defer e.pendingBootstraps.Delete(origin)

	var alivePeers []pb.NodeID
	if e.rttProvider != nil {
		alivePeers = e.rttProvider.AlivePeerIDs()
	} else {
		alivePeers = e.broadcaster.PeerIDs()
	}

	if len(alivePeers) == 0 {
		return
	}

	var (
		ackCount atomic.Int32
		wg       sync.WaitGroup
	)
	for _, pid := range alivePeers {
		wg.Add(1)
		go func(pid pb.NodeID) {
			defer wg.Done()

			if replies, err := e.broadcaster.ReplicateTo(notify, notify.GetEffectData(), pid); err == nil {
				for _, reply := range replies {
					e.storagePeerFrontier(key, pid, reply)
				}

				ackCount.Add(1)
			}
		}(pid)
	}

	wg.Wait()

	expected := int(ackCount.Load())
	if expected == 0 {
		return
	}

	// Collect tips from NACKs
	var allTipOffsets []Tip

	nackDeadline := time.After(5 * time.Second)

	received := 0
	for received < expected {
		select {
		case nack := <-collector.nacks:
			received++

			for _, tp := range nack.GetTips() {
				allTipOffsets = append(allTipOffsets, r(tp))
			}
		case <-nackDeadline:
			received = expected
		}
	}

	if len(allTipOffsets) == 0 {
		return
	}

	unique := compactTips(allTipOffsets)

	// Filter out tips we already have locally
	localTips := e.index.ContainsInternal(key)

	var missing []Tip

	for _, off := range unique {
		if localTips == nil || !localTips.Contains(off) {
			missing = append(missing, off)
		}
	}

	if len(missing) == 0 {
		return
	}

	slog.Debug("anti-entropy: found missing tips", "key", key, "missing", len(missing))

	frontiers := make(ingestedFrontiers)
	frontiers.add(key, missing...)

	if _, err := e.receiveFrontiers(frontiers); err != nil {
		slog.Debug("anti-entropy: tip recovery failed", "key", key, "error", err)
	}
}

// storeWireData parses wire-format bytes and caches the deserialized effect.
// Wire format: [4-byte LE keyLen][key][protoData].
func (e *Engine) storeWireData(offset Tip, wireData []byte, pins *[]Tip) error {
	if len(wireData) <= 4 {
		return fmt.Errorf("wire data too short: %d bytes", len(wireData))
	}

	keyLen := binary.LittleEndian.Uint32(wireData[:4])
	if keyLen == 0 || uint32(len(wireData)) < 4+keyLen {
		return fmt.Errorf("invalid wire data format")
	}

	protoData := wireData[4+keyLen:]

	eff := &pb.Effect{}
	if err := UnmarshalEffect(protoData, eff); err != nil {
		return err
	}

	return e.putIngested(offset, eff, pins)
}

// incrementAbortCount increments the abort counter for a key and returns
// true if the serialization threshold has been exceeded.
func (e *Engine) incrementAbortCount(key string) bool {
	if !adaptiveSerializationEnabled {
		return false
	}

	counter, _ := e.txAbortCounts.LoadOrStore(key, &atomic.Int32{})
	count := counter.Add(1)

	return int(count) >= DefaultSerializationThreshold
}

// resetAbortCount resets the abort counter for a key on successful commit.
func (e *Engine) resetAbortCount(key string) {
	if counter, ok := e.txAbortCounts.Load(key); ok {
		counter.Store(0)
	}
}
