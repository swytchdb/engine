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
func (e *Engine) setSubscribers(key string, ls *leafState, ids []pb.NodeID) {
	if cap(ids) != cap(ls.subscribers) {
		e.subscriberBytes.Add(subscriberSliceBytes(ids) - subscriberSliceBytes(ls.subscribers))
	}

	changed := len(ids) != len(ls.subscribers)

	ls.subscribers = ids
	if changed {
		e.evaluateStoragePolicy(key, ls)
	}
}

// collectPeerTips announces a subscription concurrently, then folds the replies
// on the caller. Each worker owns one slot; Wait publishes those slots without
// a result mutex or atomic counter. Both bootstrap rounds use this same path.
func (e *Engine) collectPeerTips(key string, notify *pb.OffsetNotify, peers []pb.NodeID, tips []Tip) ([]Tip, []pb.NodeID) {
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

	var missing []pb.NodeID

	for i, reply := range replies {
		if reply.err != nil {
			missing = append(missing, peers[i])
			continue
		}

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

	return tips, missing
}

func (e *Engine) addPeerSubscriber(key string, peer pb.NodeID) {
	if err := e.changePeer(key, peer, true); err != nil {
		e.subscriptionError(err)
	}
}

func (e *Engine) removePeerSubscriber(key string, peer pb.NodeID) {
	if err := e.changePeer(key, peer, false); err != nil {
		e.subscriptionError(err)
	}
}

func (e *Engine) changePeer(key string, peer pb.NodeID, add bool) error {
	if err := e.subscriptionErr(); err != nil {
		return err
	}

	e.applyPeerChange(key, subOp{peer: peer, unsubscribe: !add})

	return nil
}

// Membership storage is in the leaf. Reapply just the staged delta to
// preserve unrelated subscriptions that arrived since the participant read.
func (e *Engine) applyPeerChange(key string, op subOp) {
	if op.peer == e.nodeID {
		return
	}

	ls := e.index.LoadDataInternal(key)
	if ls == nil {
		if op.unsubscribe {
			return
		}

		ls, _ = e.index.LoadOrStoreDataInternal(key, &leafState{})
		if ls == nil {
			// A subscription alone cannot create a trie leaf.
			return
		}
	}

	ls.subMu.Lock()
	defer ls.subMu.Unlock()

	if ls.subdag.Load() == evictedSubdag && !e.Durable() {
		return
	}

	e.setSubscribers(key, ls, op.apply(ls.subscribers))

	if e.Durable() {
		e.evaluateStoragePolicy(key, ls)
	}
}

func (e *Engine) peersLocked(key string, ls *leafState) []pb.NodeID {
	ids, err := e.subscriptionStore().peers(key, ls)
	if err != nil {
		e.subscriptionError(err)
	}

	return ids
}

// Snapshot membership is filtered against permanent departures. Durable
// removal is handled by DropPeer even for keys with no resident leaf.
func (e *Engine) snapshotSubscribers(key string) map[uint64]bool {
	ls := e.index.LoadDataInternal(key)
	if ls != nil {
		ls.subMu.Lock()
		defer ls.subMu.Unlock()
	}

	ids := e.peersLocked(key, ls)
	if e.broadcaster != nil {
		members := e.broadcaster.PeerIDs()

		ids = slices.DeleteFunc(ids, func(id pb.NodeID) bool { return !slices.Contains(members, id) })
		if !e.Durable() && ls != nil {
			e.setSubscribers(key, ls, shrinkSlice(ids))
		}
	}

	if len(ids) == 0 {
		return nil
	}

	m := make(map[uint64]bool, len(ids))
	for _, id := range ids {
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
	if ls != nil {
		ls.subMu.Lock()
		defer ls.subMu.Unlock()
	}

	return e.peersLocked(key, ls)
}

// collectSubscribers returns distinct subscribers that are still cluster members.
// Unreachable members remain required until explicit departure.
func (c *Context) collectSubscribers() []pb.NodeID {
	var members []pb.NodeID
	if c.engine.broadcaster != nil {
		members = c.engine.broadcaster.PeerIDs()
	}

	var result []pb.NodeID

	for key, ck := range c.keys {
		ids := c.engine.PeerSubscribersInternal(key)
		for _, op := range ck.subOps {
			if op.peer != c.engine.nodeID {
				ids = op.apply(ids)
			}
		}

		for _, id := range ids {
			if c.engine.broadcaster != nil && !slices.Contains(members, id) {
				continue
			}

			if !slices.Contains(result, id) {
				result = append(result, id)
			}
		}
	}

	return result
}

// canCertify checks missing replies after fan-out. A send failure or an
// ACK timeout alone says nothing about whether a subscriber is dead.
func (e *Engine) canCertify(subscribers []pb.NodeID, responded map[uint64]bool) bool {
	if len(responded) == len(subscribers)+1 {
		return true
	} // includes origin

	if e.rttProvider == nil || !e.inMajorityPartition() {
		return false
	}

	for _, peer := range subscribers {
		if !responded[uint64(peer)] && !e.rttProvider.DeclaredDead(peer) {
			return false
		}
	}

	return true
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
