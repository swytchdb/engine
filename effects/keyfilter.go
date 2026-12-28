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
)

// peerKeyFilter is this node's view of which keys a single peer holds, from
// two sources kept separate:
//   - bulk: the peer's own filter, delivered at connection establishment.
//     Replaced wholesale when a newer version arrives (the version guards
//     against stale copies). The peer's filter is monotonic, so a newer bulk
//     is a superset of the old — replacing (not appending) avoids unbounded
//     duplication.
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
// published.
type peerBulk struct {
	ver   uint64
	bloom *BloomChain
}

func (pf *peerKeyFilter) hasBulk() bool { return pf.bulk.Load() != nil }

func (pf *peerKeyFilter) maybeContains(h keyHash) bool {
	if b := pf.bulk.Load(); b != nil && b.bloom.containsHash(h) {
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
	// A dirty snapshot already includes all changes before its next marshal.
	if e.ownKeyFilter.Add(wireKey(key)) && !e.ownFilterDirty.Load() {
		e.ownFilterDirty.Store(true)
	}
}

// OwnBloomFilterSnapshot returns the serialized BloomChain and its version.
// Peers share the immutable bytes until the next change.
func (e *Engine) OwnBloomFilterSnapshot() ([]byte, uint64) {
	e.ownSnapshotMu.Lock()
	defer e.ownSnapshotMu.Unlock()

	// Clear the flag before reading the filter. A change that set it before
	// is in what is read here; one that sets it after forces the next call to
	// marshal again at a higher version. So a version's filter holds at least
	// every key added before it, and a newer version holds more.
	if e.ownFilterDirty.Swap(false) {
		e.ownFilterVer++
		e.ownBloomBytes = nil
	}

	if e.ownBloomBytes == nil {
		e.ownBloomBytes = e.ownKeyFilter.marshal()
	}

	return e.ownBloomBytes, e.ownFilterVer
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

// CachePeerBloomFilter installs a newer bulk filter from a peer.
func (e *Engine) CachePeerBloomFilter(peer pb.NodeID, data []byte, version uint64) {
	if peer == e.nodeID {
		return
	}

	decoded, err := unmarshalBloomChain(data)
	if err != nil {
		slog.Warn("CachePeerBloomFilter: undecodable filter from peer", "peer", peer, "error", err)

		return
	}

	bulk := &peerBulk{ver: version, bloom: decoded}

	e.editPeerFilter(peer, func(pf *peerKeyFilter) bool {
		// Replace, don't append: the peer's filter is monotonic, so a newer
		// bulk is a superset of the old. Real-time adds live in pf.realtime
		// and are untouched.
		if current := pf.bulk.Load(); current != nil && current.ver >= version {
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
		if pf.maybeContains(h) {
			return true
		}
	}

	return false
}

// fetchHint orders sources for a fetch on key: a key some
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

// MajorityFact supplies the executing transport's reachability view.
func (e *Engine) MajorityFact(current bool) bool {
	if e == nil || e.broadcaster == nil {
		return current
	}

	return e.broadcaster.InMajorityPartition()
}

// KeyHolderFact queries peer filters for a canonical trie address.
func (e *Engine) KeyHolderFact(key string, current bool) bool {
	if e == nil {
		return current
	}

	return e.clusterMaybeHasKey(key)
}
