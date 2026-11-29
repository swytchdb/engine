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
	"sync"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/memsize"
)

func subscriberSliceBytes(ids []pb.NodeID) int64 { return memsize.Alloc(int64(cap(ids)) * 8) }

// setSubscribers updates the engine charge from the owned backing arrays.
// The caller holds ls.subMu.
func (e *Engine) setSubscribers(ls *leafState, ids []pb.NodeID) {
	if cap(ids) != cap(ls.subscribers) {
		e.subscriberBytes.Add(subscriberSliceBytes(ids) - subscriberSliceBytes(ls.subscribers))
	}

	ls.subscribers = ids
}

// collectPeerTips announces a subscription concurrently, then folds the replies
// on the caller. Each worker owns one slot; Wait publishes those slots without
// a result mutex or atomic counter. Both bootstrap rounds use this same path.
func (e *Engine) collectPeerTips(key string, notify *pb.OffsetNotify, peers []pb.NodeID, tips []Tip) ([]Tip, int) {
	replies := make([]struct {
		nacks []*pb.NackNotify
		err   error
	}, len(peers))

	var wg sync.WaitGroup
	for i, peer := range peers {
		wg.Go(func() {
			replies[i].nacks, replies[i].err = e.broadcaster.ReplicateTo(notify, notify.GetEffectData(), peer)
		})
	}

	wg.Wait()

	acknowledged := 0

	for i, reply := range replies {
		if reply.err != nil {
			continue
		}

		acknowledged++
		// A NACK means this peer holds authoritative state for the key.
		if len(reply.nacks) > 0 {
			e.addPeerSubscriber(key, peers[i])
		}

		for _, nack := range reply.nacks {
			e.storagePeerFrontier(key, peers[i], nack)

			for _, ref := range nack.GetTips() {
				tips = append(tips, r(ref))
			}
		}
	}

	return tips, acknowledged
}

// addPeerSubscriber records that peer is subscribed to key. Idempotent.
// Called from ensureSubscribed (peers that NACK back during bootstrap)
// and HandleRemote (foreign SubscriptionEffect arrival). The subscriber set
// lives on the key's leaf; if the key has no leaf (never read/written or
// already evicted), there is nothing to subscribe to and the call is a no-op.
func (e *Engine) addPeerSubscriber(key string, peer pb.NodeID) {
	if peer == e.nodeID {
		return
	}

	ls := e.index.LoadDataInternal(key)
	if ls == nil {
		ls, _ = e.index.LoadOrStoreDataInternal(key, &leafState{})
	}

	if ls == nil {
		return
	}

	ls.subMu.Lock()
	if ls.subdag.Load() == evictedSubdag {
		ls.subMu.Unlock()

		return
	}

	added := !slices.Contains(ls.subscribers, peer)
	if added {
		e.setSubscribers(ls, append(ls.subscribers, peer))
	}
	ls.subMu.Unlock()

	if added && e.tier != nil {
		if down := e.tier.policy.down.Load(); down != nil && slices.Contains(*down, peer) {
			e.protectGraph(key)
		}
	}
}

// removePeerSubscriber removes peer from the subscriber set for key.
// Called from HandleRemote on a foreign unsubscribe SubscriptionEffect.
func (e *Engine) removePeerSubscriber(key string, peer pb.NodeID) {
	ls := e.index.LoadDataInternal(key)
	if ls == nil {
		return
	}

	ls.subMu.Lock()
	if i := slices.Index(ls.subscribers, peer); i >= 0 {
		e.setSubscribers(ls, shrinkSlice(slices.Delete(ls.subscribers, i, i+1)))
	}
	ls.subMu.Unlock()
}

// snapshotSubscribers returns the key's current subscriber set in the proto
// map form, for stamping into a compaction SnapshotEffect's reduced state so
// the set survives chain compaction and is available to a bootstrapping peer.
// Returns nil when there are no subscribers. Sourced from the authoritative
// leafState set — no DAG walk. Prune departed peers as well as filtering the
// snapshot: late notifications or old bootstrap snapshots must not accumulate
// stale IDs in a long-lived leaf. Configured but unreachable peers remain.
func (e *Engine) snapshotSubscribers(key string) map[uint64]bool {
	ls := e.index.LoadDataInternal(key)
	if ls == nil {
		return nil
	}

	ls.subMu.Lock()
	defer ls.subMu.Unlock()

	if e.broadcaster != nil {
		members := e.broadcaster.PeerIDs()
		e.setSubscribers(ls, shrinkSlice(slices.DeleteFunc(ls.subscribers, func(peer pb.NodeID) bool {
			return !slices.Contains(members, peer)
		})))
	}

	if len(ls.subscribers) == 0 {
		return nil
	}

	m := make(map[uint64]bool, len(ls.subscribers))
	for _, id := range ls.subscribers {
		m[uint64(id)] = true
	}

	return m
}

// PeerSubscribers returns the current subscriber set for key. The returned
// slice is a snapshot; callers may iterate without holding any lock. It is
// unfiltered by membership — flushTx's collectSubscribers applies the
// current-membership filter at broadcast time.
func (e *Engine) PeerSubscribers(key string) []pb.NodeID {
	return e.PeerSubscribersInternal(logicalAddress(key))
}

// PeerSubscribersInternal uses a complete trie address.
func (e *Engine) PeerSubscribersInternal(key string) []pb.NodeID {
	ls := e.index.LoadDataInternal(key)
	if ls == nil {
		return nil
	}

	ls.subMu.Lock()
	defer ls.subMu.Unlock()

	return slices.Clone(ls.subscribers)
}

// collectSubscribers returns distinct subscribers that are still cluster members.
// Unreachable members remain required; only departed peers are excluded. The
// leaf's subscriber set is authoritative, including after DAG compaction.
func (c *Context) collectSubscribers() []pb.NodeID {
	var members []pb.NodeID
	if c.engine.broadcaster != nil {
		members = c.engine.broadcaster.PeerIDs()
	}

	var result []pb.NodeID

	for key := range c.keys {
		ls := c.engine.index.LoadDataInternal(key)
		if ls == nil {
			continue
		}

		ls.subMu.Lock()
		for _, id := range ls.subscribers {
			if c.engine.broadcaster != nil && !slices.Contains(members, id) {
				continue
			}

			if !slices.Contains(result, id) {
				result = append(result, id)
			}
		}
		ls.subMu.Unlock()
	}

	return result
}

// competitionOutstanding covers the whole adjudicated competition, not just
// the committing bind's fan-out. Unknown membership cannot certify closure.
func (e *Engine) competitionOutstanding(proof *pb.BindEvidence, responded map[uint64]bool) *pb.SubscriberSet {
	if len(proof.GetBinds()) == 0 {
		return nil
	}

	required := make(map[uint64]bool)

	for _, ref := range proof.GetBinds() {
		eff, err := e.getEffect("", r(ref))

		bind := eff.GetTxnBind()
		if err != nil || bind.GetSubscribers() == nil {
			return nil
		}

		required[bind.GetOriginatorNodeId()] = true
		for _, id := range bind.GetSubscribers().GetNodeIds() {
			required[id] = true
		}
	}

	outstanding := &pb.SubscriberSet{}

	for id := range required {
		if !responded[id] {
			outstanding.NodeIds = append(outstanding.NodeIds, id)
		}
	}

	slices.Sort(outstanding.GetNodeIds())

	return outstanding
}

// verdictOutstanding accounts for closure independently of retained evidence.
// Predecessor snapshots already record their unanswered participants; carry
// those forward even when the predecessor intentionally has no proof package.
func (e *Engine) verdictOutstanding(bind Tip, defeated map[string]Tip, sources []Tip, responded map[uint64]bool) *pb.SubscriberSet {
	refs := make([]*pb.EffectRef, 0, 1+len(defeated))

	refs = append(refs, toPbRef(bind))
	for _, tip := range defeated {
		refs = append(refs, toPbRef(tip))
	}

	outstanding := e.competitionOutstanding(&pb.BindEvidence{Binds: refs}, responded)
	if outstanding == nil {
		return nil
	}

	for _, source := range sources {
		eff, err := e.getEffect("", source)

		prior := eff.GetSnapshot().GetOutstandingSubscribers()
		if err != nil || prior == nil {
			return nil
		}

		for _, id := range prior.GetNodeIds() {
			if !responded[id] {
				outstanding.NodeIds = append(outstanding.NodeIds, id)
			}
		}
	}

	slices.Sort(outstanding.GetNodeIds())
	outstanding.NodeIds = slices.Compact(outstanding.GetNodeIds())

	return outstanding
}

func (e *Engine) recordHistoryTargets(tip Tip, peers []pb.NodeID) {
	if provider, ok := e.broadcaster.(historyProgressProvider); ok {
		for _, peer := range peers {
			provider.RecordHistorySent(peer, tip[1])
		}
	}
}
