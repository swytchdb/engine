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
	releases         []*atomic.Bool
	peers            []HistoryProgress
	oldest           time.Time
	heartbeat        time.Time
	overlays         bool
	limits           map[uint64]HistoryProgress
	missingHeartbeat bool
}

// A previous attempt can defer another proof, but never authorizes a release.
// A zero snapshot means progress was limited by peer or transaction evidence.
type reclamationAttempt struct {
	snapshot Tip
	peers    []HistoryProgress
	releases []*atomic.Bool
}

func (a *reclamationAttempt) bytes() int64 {
	if a == nil {
		return 0
	}
	return memsize.Alloc(int64(unsafe.Sizeof(*a))) +
		memsize.Alloc(int64(cap(a.peers))*int64(unsafe.Sizeof(HistoryProgress{}))) +
		memsize.Alloc(int64(cap(a.releases))*int64(unsafe.Sizeof((*atomic.Bool)(nil)))) +
		int64(len(a.releases))*memsize.Alloc(int64(unsafe.Sizeof(atomic.Bool{})))
}

func (a *reclamationAttempt) unchanged(snapshot Tip, peers []HistoryProgress) bool {
	if a == nil || (a.snapshot != (Tip{}) && a.snapshot != snapshot) || !slices.Equal(a.peers, peers) {
		return false
	}
	for _, released := range a.releases {
		if released.Load() {
			return false
		}
	}
	return true
}

func (e *Engine) historyBoundary(key string, peers []HistoryProgress, h *historyBoundary, roots *[]Tip) {
	e.historyMu.Lock()

	h.overlays = e.historyOverlays != nil
	for o := e.historyOverlays; o != nil; o = o.next {
		if o.released == nil {
			o.released = new(atomic.Bool)
		}
		h.releases = append(h.releases, o.released)
		if h.oldest.IsZero() || o.started.Before(h.oldest) {
			h.oldest = o.started
		}

		for t := range o.reads[key] {
			*roots = append(*roots, t)
		}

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
			h.missingHeartbeat = true
			return
		}
		at := e.clock.Now().Add(-time.Since(p.Heartbeat))
		if h.heartbeat.IsZero() || at.Before(h.heartbeat) {
			h.heartbeat = at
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
