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
	"cmp"
	"log/slog"
	"slices"
	"sync/atomic"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/internal/compatversion"
)

// keyFilterBloomVersion is the first version whose nodes read BloomChain key
// filters. Members older than that read only CuckooChain filters, so a node
// also keeps its own keys in one until every member runs this version.
const keyFilterBloomVersion = "1.8.0"

// peerKeyFilter is this node's view of which keys a single peer holds, from
// two sources kept separate:
//   - bulk: the peer's own filter, delivered at connection establishment.
//     Replaced wholesale when a newer version arrives (the version guards
//     against stale copies). The peer's filter is monotonic, so a newer bulk
//     is a superset of the old — replacing (not appending) avoids unbounded
//     duplication. A peer sends a BloomChain, and while any member is older
//     than keyFilterBloomVersion also the same keys as a CuckooChain, which
//     is all an older peer sends.
//   - realtime: append-only additions from inbound SubscriptionEffects, kept
//     across bulk replacements so a key announced since the last bulk is not
//     lost.
//
// Both only ever add — a stale entry is a safe false-positive (a needless
// subscribe, never a wrong miss).
//
// A connected peer whose bulk filter hasn't arrived yet is presumed to hold
// EVERYTHING: absence of knowledge must read as "must ask", never "definitely
// absent" — the inverse default fabricates authoritative misses for keys the
// peer actually holds. counted marks peers the connection layer has announced
// via NotePeerConnected; peerFilterSet.unfiltered counts those still lacking a
// bulk filter, so clusterMaybeHasKey can answer the conservative default
// without iterating peers on the read hot path.
//
// Lookups take no lock. Entries are reached through an immutable
// peerFilterSet; bulk is replaced atomically, realtime is a BloomChain, and
// bulk and counted change only under peerFiltersMu, which then publishes a
// new set with a recomputed unfiltered count.
type peerKeyFilter struct {
	nodeID   pb.NodeID
	bulk     atomic.Pointer[peerBulk]
	realtime BloomChain
	counted  atomic.Bool
}

// peerBulk is one bulk filter received from a peer, never modified once
// published: a BloomChain, or the CuckooChain of an older peer.
type peerBulk struct {
	ver    uint64
	bloom  *BloomChain
	cuckoo *CuckooChain
}

func (b *peerBulk) maybeContains(h keyHash, key string) bool {
	if b.bloom != nil {
		return b.bloom.containsHash(h)
	}

	return b.cuckoo.MaybeContains(key)
}

// supersedes reports whether b replaces cur: it is newer, or it is the
// BloomChain of the same version as the CuckooChain a peer sends alongside it.
// Both are complete at their version, so either answers soundly; the
// BloomChain answers faster.
func (b *peerBulk) supersedes(cur *peerBulk) bool {
	return cur == nil || b.ver > cur.ver || b.ver == cur.ver && b.bloom != nil && cur.bloom == nil
}

func (pf *peerKeyFilter) hasBulk() bool { return pf.bulk.Load() != nil }

// maybeContains takes the wire key both hashed, for BloomChains, and as is,
// for an older peer's CuckooChain.
func (pf *peerKeyFilter) maybeContains(h keyHash, key string) bool {
	if b := pf.bulk.Load(); b != nil && b.maybeContains(h, key) {
		return true
	}

	return pf.realtime.containsHash(h)
}

// peerFilterSet is a published list of peer filter entries. It is replaced,
// never modified, so a reader holding one needs no lock.
type peerFilterSet struct {
	peers      []*peerKeyFilter // sorted by nodeID
	unfiltered int              // counted peers without a bulk filter
}

func comparePeerFilter(pf *peerKeyFilter, peer pb.NodeID) int { return cmp.Compare(pf.nodeID, peer) }

func (s *peerFilterSet) find(peer pb.NodeID) *peerKeyFilter {
	if s == nil {
		return nil
	}

	if i, found := slices.BinarySearchFunc(s.peers, peer, comparePeerFilter); found {
		return s.peers[i]
	}

	return nil
}

// ownFilterAdd records that this node now holds data for key. Called from the
// data-added notification sites.
func (e *Engine) ownFilterAdd(key string) {
	key = wireKey(key)

	if e.ownKeyFilter.Add(key) {
		e.ownFilterChanged()
	}

	if !e.cuckooRetired.Load() {
		e.ownCuckooAdd(key)
	}
}

// ownFilterChanged marks the own filters for re-marshaling at a new version.
// Most changes find the flag set already; they skip the store so they don't
// contend for its cache line.
func (e *Engine) ownFilterChanged() {
	if !e.ownFilterDirty.Load() {
		e.ownFilterDirty.Store(true)
	}
}

// ownCuckooAdd keeps the own CuckooChain for members older than
// keyFilterBloomVersion. It checks its own membership rather than trusting
// the BloomChain: a key that is a false positive there must still be added
// here, or an older member would read a wrong miss.
func (e *Engine) ownCuckooAdd(key string) {
	// The own filter only grows, so once it reports a key it reports it for
	// good. Check under the shared lock so every flush of an already-known key
	// does not take the exclusive one.
	e.keyFilterMu.RLock()
	known := e.cuckooRetired.Load() || e.ownCuckoo.MaybeContains(key)
	e.keyFilterMu.RUnlock()

	if known {
		return
	}

	e.keyFilterMu.Lock()
	if !e.cuckooRetired.Load() && e.ownCuckoo.Add(key) {
		e.ownFilterChanged()
	}
	e.keyFilterMu.Unlock()
}

// ClusterVersionsChanged is called by the cluster layer when a member
// announces its version. Once every member runs keyFilterBloomVersion or
// later, this node stops keeping its keys in a CuckooChain.
func (e *Engine) ClusterVersionsChanged() { e.retireOwnCuckoo() }

// retireOwnCuckoo discards the own CuckooChain once no member needs it. It is
// never rebuilt: a member older than keyFilterBloomVersion that joins later
// gets no bulk filter from this node and presumes it holds every key, which
// costs that member its free read-misses, never a wrong one. A standalone
// engine keeps it, since it has no members to ask and may still join a
// cluster of older nodes.
func (e *Engine) retireOwnCuckoo() {
	if e.cuckooRetired.Load() || e.broadcaster == nil ||
		!compatversion.AtLeast(e.MinimumVersion(), keyFilterBloomVersion) {
		return
	}

	e.keyFilterMu.Lock()
	e.cuckooRetired.Store(true)
	e.ownCuckoo = CuckooChain{}
	e.keyFilterMu.Unlock()

	e.ownSnapshotMu.Lock()
	e.ownCuckooBytes = nil
	e.ownSnapshotMu.Unlock()
}

// ownFilterSnapshots returns the serialized own filters and their version,
// re-marshaling only when a filter changed since the last call. cuckoo is nil
// once retired.
func (e *Engine) ownFilterSnapshots() (bloom, cuckoo []byte, ver uint64) {
	e.ownSnapshotMu.Lock()
	defer e.ownSnapshotMu.Unlock()

	// Clear the flag before reading the filters. A change that set it before
	// is in what is read here; one that sets it after forces the next call to
	// marshal again at a higher version. So a version's filters hold at least
	// every key added before it, and a newer version holds more.
	if e.ownFilterDirty.Swap(false) {
		e.ownFilterVer++
		e.ownBloomBytes = nil
		e.ownCuckooBytes = nil
	}

	if e.ownBloomBytes == nil {
		e.ownBloomBytes = e.ownKeyFilter.marshal()
	}

	if e.ownCuckooBytes == nil && !e.cuckooRetired.Load() {
		e.keyFilterMu.RLock()

		if !e.cuckooRetired.Load() {
			b, err := e.ownCuckoo.MarshalBinary()
			if err != nil {
				slog.Error("ownFilterSnapshots: cuckoo marshal failed", "error", err)
			} else {
				e.ownCuckooBytes = b
			}
		}

		e.keyFilterMu.RUnlock()
	}

	return e.ownBloomBytes, e.ownCuckooBytes, e.ownFilterVer
}

// OwnBloomFilterSnapshot returns the serialized own BloomChain and its
// version. The cluster layer sends it to a peer at connection establishment.
func (e *Engine) OwnBloomFilterSnapshot() ([]byte, uint64) {
	bloom, _, ver := e.ownFilterSnapshots()

	return bloom, ver
}

// OwnKeyFilterSnapshot returns the serialized own CuckooChain, for members
// older than keyFilterBloomVersion, and its version: nil and 0 once every
// member runs that version. The cluster layer sends it alongside the
// BloomChain.
func (e *Engine) OwnKeyFilterSnapshot() ([]byte, uint64) {
	_, cuckoo, ver := e.ownFilterSnapshots()
	if cuckoo == nil {
		return nil, 0
	}

	return cuckoo, ver
}

// peerFilterAdd records, in real time, that peer announced interest in key
// (via a SubscriptionEffect). This is the load-bearing freshness signal: it
// fires synchronously with the majority-gated subscription broadcast, so a
// committed write's key is visible to every majority peer before the write acks.
func (e *Engine) peerFilterAdd(peer pb.NodeID, key string) {
	key = wireKey(key)

	if peer == e.nodeID {
		return
	}

	pf := e.peerFilters.Load().find(peer)
	if pf == nil {
		pf = e.editPeerFilter(peer, nil)
	}

	pf.realtime.Add(key)
}

// editPeerFilter applies edit to peer's entry under peerFiltersMu, creating
// the entry if absent, and publishes a new set if it created the entry or
// edit reports changing its bulk or counted state. Returns the entry.
func (e *Engine) editPeerFilter(peer pb.NodeID, edit func(*peerKeyFilter) bool) *peerKeyFilter {
	e.peerFiltersMu.Lock()
	defer e.peerFiltersMu.Unlock()

	var peers []*peerKeyFilter
	if cur := e.peerFilters.Load(); cur != nil {
		peers = cur.peers
	}

	i, found := slices.BinarySearchFunc(peers, peer, comparePeerFilter)

	var pf *peerKeyFilter
	if found {
		pf = peers[i]
	} else {
		pf = &peerKeyFilter{nodeID: peer}
		peers = slices.Insert(slices.Clone(peers), i, pf)
	}

	changed := edit != nil && edit(pf)
	if !found || changed {
		e.publishPeerFilters(peers)
	}

	return pf
}

// publishPeerFilters replaces the published set. Requires peerFiltersMu.
func (e *Engine) publishPeerFilters(peers []*peerKeyFilter) {
	if len(peers) == 0 {
		e.peerFilters.Store(nil)

		return
	}

	set := &peerFilterSet{peers: peers}
	for _, pf := range peers {
		if pf.counted.Load() && !pf.hasBulk() {
			set.unfiltered++
		}
	}

	e.peerFilters.Store(set)
}

// NotePeerConnected marks peer as a live cluster member whose key filter we
// may not have yet. Until its bulk filter arrives, the peer is presumed to
// hold every key (clusterMaybeHasKey answers true), so reads bootstrap for
// real instead of fabricating misses. Called by the cluster layer when a peer
// connection is registered.
func (e *Engine) NotePeerConnected(peer pb.NodeID) {
	if peer == e.nodeID {
		return
	}

	e.editPeerFilter(peer, func(pf *peerKeyFilter) bool {
		return !pf.counted.Swap(true)
	})
}

// CachePeerFilter applies a CuckooChain bulk filter from peer, if newer than
// what we've already applied. Delivered by the cluster layer at connection
// establishment; the arrival releases the peer from the "presumed to hold
// everything" default.
func (e *Engine) CachePeerFilter(peer pb.NodeID, data []byte, version uint64) {
	if peer == e.nodeID {
		return
	}
	// An empty filter is legitimate: a fresh node holds nothing, and saying
	// so is exactly what releases it from the presumed-everything default.
	var decoded CuckooChain
	if err := decoded.UnmarshalBinary(data); err != nil {
		slog.Warn("CachePeerFilter: undecodable filter from peer", "peer", peer, "error", err)

		return
	}

	e.cachePeerBulk(peer, &peerBulk{ver: version, cuckoo: &decoded})
}

// CachePeerBloomFilter applies a BloomChain bulk filter from peer, as
// CachePeerFilter does a CuckooChain.
func (e *Engine) CachePeerBloomFilter(peer pb.NodeID, data []byte, version uint64) {
	if peer == e.nodeID {
		return
	}

	decoded, err := unmarshalBloomChain(data)
	if err != nil {
		slog.Warn("CachePeerBloomFilter: undecodable filter from peer", "peer", peer, "error", err)

		return
	}

	e.cachePeerBulk(peer, &peerBulk{ver: version, bloom: decoded})
}

func (e *Engine) cachePeerBulk(peer pb.NodeID, bulk *peerBulk) {
	e.editPeerFilter(peer, func(pf *peerKeyFilter) bool {
		// Replace, don't append: the peer's filter is monotonic, so a newer
		// bulk is a superset of the old. Real-time adds live in pf.realtime
		// and are untouched.
		if !bulk.supersedes(pf.bulk.Load()) {
			return false
		}

		pf.bulk.Store(bulk)

		return true
	})
}

// removePeerKeyFilter drops a departed peer's filter. Deliberately forgets
// everything: if the peer reconnects it re-enters through NotePeerConnected
// as "presumed to hold everything" until a fresh bulk arrives — its key set
// may have grown while we weren't listening, and treating the stale filter
// as authority would fabricate misses for the new keys.
func (e *Engine) removePeerKeyFilter(peer pb.NodeID) {
	e.peerFiltersMu.Lock()
	defer e.peerFiltersMu.Unlock()

	cur := e.peerFilters.Load()
	if cur == nil {
		return
	}

	if i, found := slices.BinarySearchFunc(cur.peers, peer, comparePeerFilter); found {
		e.publishPeerFilters(slices.Delete(slices.Clone(cur.peers), i, i+1))
	}
}

// inMajorityPartition reports whether read-misses can be trusted. A node not
// in the majority may be missing recent writes, so it must fall back to a real
// subscribe rather than serve a filter-miss. Standalone (no broadcaster) is
// the whole cluster, so its local view is authoritative.
func (e *Engine) inMajorityPartition() bool {
	if e.broadcaster == nil {
		return true
	}

	return e.broadcaster.InMajorityPartition()
}

// clusterMaybeHasKey reports whether any peer may hold data for key. For a
// node in the majority partition a false return is authoritative: every
// connected peer has delivered its filter and none admits the key, so it has
// no committed, causally-prior value, and a read may return a miss without
// subscribing. A connected peer whose filter hasn't arrived yet forces true —
// the peer holds everything until it tells us otherwise. False-positives are
// safe — they fall through to a real subscribe + reconstruct.
func (e *Engine) clusterMaybeHasKey(key string) bool {
	set := e.peerFilters.Load()
	if set == nil {
		return false
	}

	if set.unfiltered > 0 {
		return true
	}

	key = wireKey(key)
	h := hashKey(key)

	for _, pf := range set.peers {
		if pf.maybeContains(h, key) {
			return true
		}
	}

	return false
}

// fetchHint orders FetchFromAny's sources for a fetch on key: a key some
// peer's filter claims is served peers-first (the cluster holds it — the CDN
// would be a WAN detour and, in bulk, a request storm the edge blocks); a key
// no peer claims is cloud state being rehydrated, CDN-first. Unknown key
// (cross-key bind adjudication) defaults to peers — those refs arrive via
// NACK chains a peer provably holds.
func (e *Engine) fetchHint(key string) FetchHint {
	if key == "" || e.clusterMaybeHasKey(key) {
		return PreferPeers
	}

	return PreferCDN
}
