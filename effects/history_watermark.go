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
	"slices"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/stn"
)

// HistoryTick identifies a tick in its origin's clock ring. Wall is an
// identity check across restarts, never compared with another node's clock.
type HistoryTick struct {
	Seq  uint64
	Wall int64
}

// HistoryProgress describes a peer's own publications and one local effect
// whose ancestry it processed. Processed is an exact witness, not a contiguous
// acknowledgement prefix: delivery on independent keys can finish out of order.
type HistoryProgress struct {
	Node, Minted, Processed uint64
	Heartbeat               time.Time   // local send time acknowledged safe for historical reads
	Observed                HistoryTick // latest tick received from this member before pinning
	temporalOnly            bool        // non-subscribers need no per-key graph witness
	Received                uint64      // our processed witness for this origin
}

type historyProgressProvider interface {
	HistoryProgress() []HistoryProgress
	RecordHistorySent(pb.NodeID, uint64)
	RecordHistoryProcessed(pb.NodeID, uint64)
}

// An overlay freezes reclamation evidence, not the live index or snapshot
// production. The intrusive list has one entry per active transaction, no effect
// references, and is protected by Engine.historyMu.
type historyOverlay struct {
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
func (e *Engine) ConstrainHistoryProgress(peer pb.NodeID, my, your uint64, echo HistoryTick) (uint64, uint64, HistoryTick) {
	e.historyMu.Lock()
	defer e.historyMu.Unlock()

	for overlay := e.historyOverlays; overlay != nil; overlay = overlay.next {
		var received uint64
		// Overlays are newest first. The oldest view supplies the last
		// tick known before it began, or zero for a then-unknown peer.
		echo = HistoryTick{}

		for _, p := range overlay.progress {
			if p.Node == uint64(e.nodeID) {
				my = min(my, p.Minted)
			}

			if p.Node == uint64(peer) {
				received = p.Received
				echo = p.Observed
			}
		}

		your = min(your, received)
	}

	return my, your, echo
}

func (e *Engine) recordHistorySent(tip Tip, eff *pb.Effect) {
	provider, ok := e.broadcaster.(historyProgressProvider)
	if !ok {
		return
	}

	// flushTx records the bind against its frozen participants. Looking
	// up the canonical key here could miss subscribers of other keys.
	if eff.GetTxnId() != "" || eff.GetTxnBind() != nil {
		return
	}

	for _, peer := range e.PeerSubscribersInternal(string(eff.GetIKey())) {
		provider.RecordHistorySent(peer, tip[1])
	}
}

func (d *dag) recordHistoryProcessed() {
	if d.lcaTip != (Tip{}) {
		// The common snapshot covers every branch of this read. An arbitrary
		// visited effect could be on just one branch of an unresolved fork.
		d.engine.recordHistoryProcessed(d.lcaTip, d.nodes[d.lcaTip].Effect())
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

// historyBoundary holds the temporal constraints for one reclamation proof.
// Snapshot the transaction obligations before sampling the index. Commit may
// publish between the two observations, in which case both protect the branch.
type historyBoundary struct {
	peers            []HistoryProgress
	oldest           time.Time
	heartbeat        time.Time
	overlays         bool
	limits           map[uint64]HistoryProgress
	missingHeartbeat bool
}

func (e *Engine) historyBoundary(key string, peers []HistoryProgress, h *historyBoundary, roots *[]Tip) {
	e.historyMu.Lock()

	h.overlays = e.historyOverlays != nil
	for o := e.historyOverlays; o != nil; o = o.next {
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

		if p.temporalOnly {
			continue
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
	// A member can first subscribe after its transaction has already begun.
	// Keep every member's temporal constraint, even while disconnected.
	if e.broadcaster == nil {
		return nil
	}

	members := e.broadcaster.PeerIDs()
	subscribers := e.PeerSubscribersInternal(key)
	progress := e.historyProgress()

	peers := make([]HistoryProgress, 0, len(members))
	for _, peer := range members {
		p := HistoryProgress{Node: uint64(peer)}
		for _, known := range progress {
			if known.Node == p.Node {
				p = known

				break
			}
		}

		p.temporalOnly = !slices.Contains(subscribers, peer)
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

	at := stn.Sample{Domain: uint64(e.nodeID), Epoch: e.clockEpoch(), Tick: when.UnixNano()}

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

		eff := e.vertex(key, t).Effect()
		if eff == nil {
			return false
		}

		if !effectHasAddress(eff, key) {
			continue
		}

		lower, upper, err := clocks.Difference(at, effectSample(t, eff))
		if err != nil {
			return false
		}

		if lower <= 0 {
			c.roots = append(c.roots, t)
		}

		// Historical selection steps from a bind to its consumed base.
		// Legacy standalone records may still be encountered on an older
		// path. Keep their predecessors as well as the observation.
		if upper <= 0 && !transactionRecord(eff) {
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
