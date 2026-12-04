package effects

import (
	"slices"
	"sync/atomic"
	"time"
	"unsafe"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/memsize"
	"github.com/swytchdb/engine/stn"
)

// HistoryProgress describes a peer's own publications and one local effect
// whose ancestry it processed. Processed is an exact witness, not a contiguous
// acknowledgement prefix: delivery on independent keys can finish out of order.
type HistoryProgress struct {
	Node, Minted, Processed uint64
	Heartbeat               time.Time // local monotonic send time of the last acknowledged tick
	Received                uint64    // our processed witness for this origin
}

type historyProgressProvider interface {
	HistoryProgress() []HistoryProgress
	RecordHistorySent(pb.NodeID, uint64)
	RecordHistoryProcessed(pb.NodeID, uint64)
}

// An overlay freezes reclamation evidence, not the live index or snapshot
// production. The intrusive list has one entry per active context, no effect
// references, and is protected by Engine.historyMu.
type historyOverlay struct {
	released   *atomic.Bool // allocated only when sampled by a reclamation attempt
	started    time.Time
	reads      map[string]map[Tip]struct{}
	progress   []HistoryProgress
	prev, next *historyOverlay
}

func (e *Engine) historyProgress() []HistoryProgress {
	var progress []HistoryProgress
	if provider, ok := e.broadcaster.(historyProgressProvider); ok {
		progress = provider.HistoryProgress()
	}

	return append(progress, HistoryProgress{Node: uint64(e.nodeID), Minted: e.nextOff.Load()})
}

func (e *Engine) pinHistory(overlay *historyOverlay) {
	if overlay.progress != nil { // only the owning context changes this field
		return
	}

	e.historyMu.Lock()
	defer e.historyMu.Unlock()

	overlay.started = e.clock.Now()
	overlay.progress = e.historyProgress()

	overlay.next = e.historyOverlays
	if overlay.next != nil {
		overlay.next.prev = overlay
	}

	e.historyOverlays = overlay
}

func (e *Engine) unpinHistory(overlay *historyOverlay) {
	if overlay.progress == nil {
		return
	}

	e.historyMu.Lock()
	defer e.historyMu.Unlock()

	if overlay.prev != nil {
		overlay.prev.next = overlay.next
	} else {
		e.historyOverlays = overlay.next
	}

	if overlay.next != nil {
		overlay.next.prev = overlay.prev
	}

	if overlay.released != nil {
		overlay.released.Store(true)
	}
	*overlay = historyOverlay{}
}

// Keep each concrete selection until this context publishes or aborts. The
// overlay is transaction-owned, even while Flush is building a bind.
func (e *Engine) retainReadTips(o *historyOverlay, key string, groups ...[]Tip) {
	if o == nil {
		return
	}

	e.historyMu.Lock()
	defer e.historyMu.Unlock()

	for _, tips := range groups {
		if len(tips) == 0 {
			continue
		}

		if o.reads == nil {
			o.reads = make(map[string]map[Tip]struct{})
		}

		if o.reads[key] == nil {
			o.reads[key] = make(map[Tip]struct{}, len(tips))
		}

		for _, tip := range tips {
			o.reads[key][tip] = struct{}{}
		}
	}
}

// ConstrainHistoryProgress applies active transaction overlays to outgoing
// evidence too: peers must not reclaim history our own transactions still need.
func (e *Engine) ConstrainHistoryProgress(peer pb.NodeID, my, your uint64) (uint64, uint64) {
	e.historyMu.Lock()
	defer e.historyMu.Unlock()

	for overlay := e.historyOverlays; overlay != nil; overlay = overlay.next {
		var received uint64

		for _, p := range overlay.progress {
			if p.Node == uint64(e.nodeID) {
				my = min(my, p.Minted)
			}

			if p.Node == uint64(peer) {
				received = p.Received
			}
		}

		your = min(your, received)
	}

	return my, your
}

func (e *Engine) recordHistorySent(tip Tip, eff *pb.Effect) {
	provider, ok := e.broadcaster.(historyProgressProvider)
	if !ok {
		return
	}

	keys := [][]byte{eff.GetIKey()}
	for _, kb := range eff.GetTxnBind().GetKeys() {
		keys = append(keys, kb.GetKey())
	}

	for _, key := range keys {
		// Subscribers remain obligations during partitions. The provider drops
		// departed membership entries, not temporarily unreachable peers.
		for _, peer := range e.PeerSubscribersInternal(string(key)) {
			provider.RecordHistorySent(peer, tip[1])
		}
	}
}

func (d *dag) recordHistoryProcessed() {
	if d.lcaTip != (Tip{}) {
		// The common snapshot covers every branch of this read. An arbitrary
		// visited effect could be on just one branch of an unresolved fork.
		d.engine.recordHistoryProcessed(d.lcaTip, d.nodes[d.lcaTip])
	}
}

func (e *Engine) recordHistoryProcessed(tip Tip, eff *pb.Effect) {
	provider, ok := e.broadcaster.(historyProgressProvider)
	if !ok {
		return
	}
	// A key-scoped walk does not certify every key in a bind. Neither
	// uncommitted data nor subscription metadata certify a data closure.
	if eff != nil && eff.GetTxnId() == "" && eff.GetTxnBind() == nil && eff.GetSubscription() == nil {
		provider.RecordHistoryProcessed(pb.NodeID(tip[0]), tip[1])
	}
}

// historyBoundary is scratch state for the existing LCA trimming traversal.
// Snapshot the transaction obligations before sampling the index. Commit may
// publish between the two observations, in which case both protect the branch.
type historyBoundary struct {
	protections      []historyProtection
	oldestOwner      *atomic.Bool
	heartbeatPeer    HistoryProgress
	peers            []HistoryProgress
	oldest           time.Time
	heartbeat        time.Time
	overlays         bool
	limits           map[uint64]HistoryProgress
	missingHeartbeat *HistoryProgress
}

// Progress is immutable after pinHistory; the read roots themselves are
// copied under historyMu into consecutive ranges in the proof's root list.
type historyProtection struct {
	released *atomic.Bool
	progress []HistoryProgress
	rootsEnd int
}

func (h *historyBoundary) limitOwner(node, limit uint64, processed bool) *atomic.Bool {
	for _, owner := range h.protections {
		var value uint64
		for _, p := range owner.progress {
			if p.Node == node {
				value = p.Minted
				if processed {
					value = p.Processed
				}
				break
			}
		}
		if value == limit {
			return owner.released
		}
	}
	return nil
}

// Remember the constraint that last narrowed the cut. This can only
// postpone a proof; it never authorizes releasing a vertex.
type reclamationAttempt struct {
	snapshot       Tip
	peer           HistoryProgress
	peerConstraint peerConstraint
	releases       [2]*atomic.Bool
}

type peerConstraint uint8

const (
	noPeerConstraint peerConstraint = iota
	peerHeartbeat
	peerWitnessProgress
)

func (a *reclamationAttempt) bytes() int64 {
	if a == nil {
		return 0
	}
	n := memsize.Alloc(int64(unsafe.Sizeof(*a)))
	for _, release := range a.releases {
		if release != nil {
			n += memsize.Alloc(int64(unsafe.Sizeof(atomic.Bool{})))
		}
	}
	return n
}

func (a *reclamationAttempt) unchanged(d *dag, peers []HistoryProgress) bool {
	if a == nil || (a.snapshot != (Tip{}) && a.snapshot != d.lcaTip) {
		return false
	}
	for _, released := range a.releases {
		if released != nil && released.Load() {
			return false
		}
	}
	if a.peerConstraint != noPeerConstraint {
		for _, p := range peers {
			if p.Node != a.peer.Node {
				continue
			}
			if a.peerConstraint == peerHeartbeat {
				return p.Heartbeat.Equal(a.peer.Heartbeat)
			}
			if p.Minted != a.peer.Minted {
				// Minted covers a prefix; any intervening effect can be ours.
				return false
			}
			return p.Processed == a.peer.Processed || !d.newProcessedWitness(a.peer, p)
		}
		return false // the constraining subscriber left
	}
	return true
}

// Processed names one local vertex. A report for a different key cannot
// improve this proof. Active overlays can also expose an intermediate exact
// counter as their caps are lifted, so check those before deferring.
func (d *dag) newProcessedWitness(before, after HistoryProgress) bool {
	onKey := func(offset uint64) bool {
		eff, ok := d.engine.effectCache.Get(Tip{uint64(d.engine.nodeID), offset})
		return !ok || effectHasAddress(eff, d.key)
	}
	if onKey(after.Processed) {
		return true
	}
	d.engine.historyMu.Lock()
	defer d.engine.historyMu.Unlock()
	for o := d.engine.historyOverlays; o != nil; o = o.next {
		for _, p := range o.progress {
			if p.Node == after.Node && p.Processed > before.Processed && p.Processed < after.Processed && onKey(p.Processed) {
				return true
			}
		}
	}
	return false
}

func (e *Engine) historyBoundary(key string, peers []HistoryProgress, h *historyBoundary, roots *[]Tip) {
	e.historyMu.Lock()

	h.overlays = e.historyOverlays != nil
	for o := e.historyOverlays; o != nil; o = o.next {
		if o.released == nil {
			o.released = new(atomic.Bool)
		}
		if h.oldest.IsZero() || o.started.Before(h.oldest) {
			h.oldest = o.started
			h.oldestOwner = o.released
		}

		for t := range o.reads[key] {
			*roots = append(*roots, t)
		}
		h.protections = append(h.protections, historyProtection{o.released, o.progress, len(*roots)})

		if o == e.historyOverlays {
			for _, p := range o.progress {
				h.limits[p.Node] = p
			}
		} else {
			for node, limit := range h.limits {
				var pinned HistoryProgress

				for _, p := range o.progress {
					if p.Node == node {
						pinned = p

						break
					}
				}

				limit.Minted = min(limit.Minted, pinned.Minted)
				limit.Processed = min(limit.Processed, pinned.Processed)
				h.limits[node] = limit
			}
		}
	}

	e.historyMu.Unlock()

	for _, p := range peers {
		if p.Heartbeat.IsZero() {
			h.missingHeartbeat = &p
			return
		}
		at := e.clock.Now().Add(-time.Since(p.Heartbeat))
		if h.heartbeat.IsZero() || at.Before(h.heartbeat) {
			h.heartbeat = at
			h.heartbeatPeer = p
		}
		if h.overlays {
			pinned := h.limits[p.Node]
			p.Minted = min(p.Minted, pinned.Minted)
			p.Processed = min(p.Processed, pinned.Processed)
		}
		h.peers = append(h.peers, p)
	}
}

func (e *Engine) reclamationPeers(key string) []HistoryProgress {
	subscribers := e.PeerSubscribersInternal(key)
	if len(subscribers) == 0 {
		return nil
	}

	var members []pb.NodeID
	if e.broadcaster != nil {
		members = e.broadcaster.PeerIDs()
	}

	progress := e.historyProgress()
	var peers []HistoryProgress

	for _, peer := range subscribers {
		if !slices.Contains(members, peer) {
			continue
		}

		p := HistoryProgress{Node: uint64(peer)}
		for _, known := range progress {
			if known.Node == p.Node {
				p = known

				break
			}
		}

		p.Received = 0 // outgoing evidence is irrelevant to local reclamation
		peers = append(peers, p)
	}
	return peers
}

// Add the MVCC roots required at the oldest time. Ambiguous inclusion must
// preserve both choices because a later observation can tighten the interval.
// A missing dependency leaves the retention proof incomplete.
func (c *compactionCoverage) project(e *Engine, key string, tips []Tip, when time.Time) bool {
	if when.IsZero() {
		return true
	}

	at := stn.Sample{Domain: uint64(e.nodeID), Tick: when.UnixNano()}

	clear(c.seen)

	clocks := e.clockEvidence()

	c.stack = append(c.stack[:0], tips...)
	for len(c.stack) > 0 {
		last := len(c.stack) - 1
		t := c.stack[last]

		c.stack = c.stack[:last]
		if _, ok := c.seen[t]; ok {
			continue
		}

		c.seen[t] = struct{}{}

		eff, ok := e.effectCache.Get(t)
		if !ok {
			return false
		}

		if !effectHasAddress(eff, key) {
			continue
		}

		lower, upper, err := clocks.Difference(at, effectSample(eff))
		if err != nil {
			return false
		}

		if lower <= 0 {
			c.roots = append(c.roots, t)
			if _, pending := e.pendingTxTips.Load(t); pending {
				c.roots = append(c.roots, e.resolveTipDeps([]Tip{t})...)
			}
		}

		if upper <= 0 {
			continue
		}

		before := len(c.stack)

		c.stack = appendHistoricalDeps(c.stack, key, eff)
		if len(c.stack) == before && eff.GetSubscription() == nil {
			// An empty historical value can require walking all the way to
			// this path's beginning to establish absence.
			c.roots = append(c.roots, t)
		}
	}

	return true
}
