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
	"fmt"
	"slices"
	"time"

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

// Route the single history request using the best available ownership
// evidence, then measured RTT. A slow or unreachable peer still enrolls.
func (e *Engine) subscriptionProvider(key string, peers []pb.NodeID) int {
	subscribers := e.PeerSubscribersInternal(key)
	filters := e.peerFilters.Load()
	wire := wireKey(key)
	h := hashKey(wire)

	var bestRTT time.Duration

	best, priority := -1, -1

	for i, peer := range peers {
		pf := filters.find(peer)
		rank := 0

		switch {
		case slices.Contains(subscribers, peer):
			rank = 3
		case pf != nil && pf.maybeContains(h, wire):
			rank = 2
		case pf == nil || !pf.hasBulk():
			rank = 1
		}

		var rtt time.Duration

		if e.rttProvider != nil {
			if e.rttProvider.DeclaredDead(peer) {
				rank = -1
			}

			rtt = e.rttProvider.GetRTT(peer)
		}

		if best < 0 || rank > priority || (rank == priority && rtt > 0 && (bestRTT == 0 || rtt < bestRTT)) {
			best, priority, bestRTT = i, rank, rtt
		}
	}

	return best
}

type subscriptionReply struct {
	peer     pb.NodeID
	nacks    []*pb.NackNotify
	err      error
	handoff  bool
	provider bool
	pins     []Tip
}

// RefreshSubscriptionFrom resends an existing local subscription tip to a
// provider outside the configured topology. This lets a seed learn a joining
// peer's address over its inbound connection using checked history.
func (e *Engine) RefreshSubscriptionFrom(key string, peer pb.NodeID) error {
	key = logicalAddress(key)
	if _, ok := e.subscription(key); !ok {
		return ErrAuthorityDropped
	}

	if _, ok := e.broadcaster.(SubscriptionFetcher); !ok {
		return ErrBootstrapIncomplete
	}

	for _, tip := range e.index.ContainsInternal(key).Tips() {
		if tip[0] != uint64(e.nodeID) {
			continue
		}

		sub, err := e.effectCache.GetStoredInternal(key, tip)
		if err != nil {
			return err
		}

		if sub.GetSubscription() == nil || sub.GetSubscription().GetUnsubscribe() {
			continue
		}

		data, err := e.effectCache.MarshalEffect(sub)
		if err != nil {
			return err
		}

		notify := BuildOffsetNotify(e.nodeID, tip, sub, data, nil)

		round := subscriptionRound{
			discovery: &bootstrapCollector{key: key, causal: make(chan struct{})},
			history:   subscriptionHistory{key: key},
			unsafe:    e.modeForKey(key) == UnsafeMode,
		}
		defer func() { e.effectCache.releaseEvidence(round.history.pins) }()

		e.collectSubscription(key, notify, []pb.NodeID{peer}, &round)

		if len(round.missing) != 0 || len(round.reprobe) != 0 || len(round.retry) != 0 {
			return ErrBootstrapIncomplete
		}

		if round.installed > 0 {
			e.seedSubscribersFromDag(key)
		}

		return e.subscriptionErr()
	}

	return nil
}

func (e *Engine) enrollPeer(key string, notify *pb.OffsetNotify, peer pb.NodeID, source SubscriptionFetcher, provider bool) subscriptionReply {
	reply := subscriptionReply{peer: peer, provider: provider}
	if source != nil {
		nack, err := source.SubscribeAncestry(key, notify, peer, provider,
			func(tip Tip) bool { return e.effectCache.getVertex(tip) != nil },
			func(tip Tip, data []byte, root bool) error {
				if !provider {
					return fmt.Errorf("unsolicited ancestry from peer %d", peer)
				}

				return e.receiveAncestry(tip, data, root, &reply.pins)
			})
		if err == nil && nack != nil {
			reply.handoff = true
			if !nack.GetNotSubscribed() {
				reply.nacks = []*pb.NackNotify{nack}
			}

			return reply
		}
		// Old peer or interrupted stream. Retry the ordinary announcement
		// and retain the second probe for this round.
	}

	reply.nacks, reply.err = e.broadcaster.ReplicateTo(notify, notify.GetEffectData(), peer)

	return reply
}

func (e *Engine) collectPeerTips(key string, notify *pb.OffsetNotify, peers []pb.NodeID, tips []Tip) ([]Tip, []pb.NodeID) {
	round := subscriptionRound{tips: tips}
	e.collectSubscription(key, notify, peers, &round)

	return round.tips, round.missing
}

// A round has a single consumer. Each peer sends one terminal reply, and
// only the chosen provider transfers ownership of streamed evidence pins.
type subscriptionRound struct {
	discovery *bootstrapCollector // nil for a legacy probe
	unsafe    bool
	reprobe   []pb.NodeID
	missing   []pb.NodeID
	history   subscriptionHistory
	tips      []Tip // legacy replies awaiting the second probe
	checked   map[Tip]bool
	installed int
	retry     []Tip
}

// Check each distinct tip once per round, including failures. A later
// holder often advertises exactly the history already published here.
func (s *subscriptionRound) install(e *Engine, key string, tips []Tip) bool {
	if len(tips) > 0 && s.checked == nil {
		s.checked = make(map[Tip]bool, len(tips))
	}

	complete := true

	for _, tip := range tips {
		success, seen := s.checked[tip]
		if !seen {
			success = e.installBootstrapTip(key, tip, &s.history)

			s.checked[tip] = success
			if success {
				s.installed++
			} else {
				s.retry = append(s.retry, tip)
			}
		}

		complete = complete && success
	}

	return complete
}

func (s *subscriptionRound) handoff(e *Engine, key string, tips []Tip) {
	if !s.install(e, key, tips) || s.discovery.hasHistory() {
		return
	}

	// Two first-time subscribers can exchange announcements before either
	// has heard from an existing holder. Those replies establish membership
	// but cannot by themselves supply an initial value or prove absence.
	if !e.subscriptionOnlyTips(tips) && e.subscriptionErr() == nil && (s.unsafe || e.inMajorityPartition()) {
		close(s.discovery.causal)
	}
}

// A publisher never waits for a subscriber. One pending wakeup covers
// every change because the receiver rechecks the published history.
func (e *Engine) notifySubscriptionProgress(key string) {
	if state, ok := e.subscriptions.Load(key); ok {
		if b := state.discovery.Load(); b != nil {
			select {
			case b.published <- struct{}{}:
			default:
			}
		}
	}
}

// A concurrent delivery may already have published the advertised history.
// Use exploration only to decide whether to try now. The usual checked
// installation still has to verify coverage of this projection.
func (e *Engine) subscriptionHistoryAvailable(tips []Tip) bool {
	for _, tip := range tips {
		v := e.effectCache.getVertex(tip)
		if v == nil || !v.explored.Load() {
			return false
		}
	}

	return true
}

func (e *Engine) collectSubscription(key string, notify *pb.OffsetNotify, peers []pb.NodeID, round *subscriptionRound) {
	var source SubscriptionFetcher
	if round.discovery != nil {
		source, _ = e.broadcaster.(SubscriptionFetcher)
	}

	provider := -1
	if source != nil {
		provider = e.subscriptionProvider(key, peers)
	}

	replies := make(chan subscriptionReply, len(peers))
	for i, peer := range peers {
		go func() {
			replies <- e.enrollPeer(key, notify, peer, source, i == provider)
		}()
	}

	// Metadata can arrive before its history. Do not start a duplicate fetch
	// while the designated provider is still streaming the same frontier.
	var pending [][]Tip

	waiting := provider >= 0

	for left := len(peers); left > 0; {
		var progress <-chan struct{}
		if len(pending) > 0 && !round.discovery.hasHistory() {
			progress = round.discovery.published
		}

		var reply subscriptionReply
		select {
		case <-progress:
			pending = slices.DeleteFunc(pending, func(tips []Tip) bool {
				if !e.subscriptionHistoryAvailable(tips) {
					return false
				}

				round.handoff(e, key, tips)

				return true
			})

			continue
		case reply = <-replies:
			left--
		}

		if !reply.handoff && round.discovery != nil {
			round.reprobe = append(round.reprobe, reply.peer)
		}

		if reply.provider {
			round.history.pins = reply.pins
			waiting = false
		}

		if reply.err != nil {
			round.missing = append(round.missing, reply.peer)
		} else if len(reply.nacks) > 0 {
			e.addPeerSubscriber(key, reply.peer)

			var tips []Tip

			for _, nack := range reply.nacks {
				e.storagePeerFrontier(key, reply.peer, nack)

				for _, ref := range nack.GetTips() {
					if !reply.handoff || r(ref) != r(notify.GetOrigin()) {
						tips = append(tips, r(ref))
					}
				}
			}

			switch {
			case !reply.handoff:
				round.tips = append(round.tips, tips...)
			case waiting && !e.subscriptionHistoryAvailable(tips):
				pending = append(pending, tips)
			default:
				round.handoff(e, key, tips)
			}
		}

		if reply.provider {
			for _, tips := range pending {
				round.handoff(e, key, tips)
			}

			pending = nil
		}
	}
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

// The losing origin answers for itself on the earlier win. Replies to its
// own bind neither discharge other subscribers nor reopen the winner's wait.
func (e *Engine) outstandingAfterLoss(source Tip) *pb.SubscriberSet {
	eff, err := e.getEffect("", source)
	if err != nil {
		// The outcome is known, but we cannot attest to closure.
		return nil
	}

	prior := eff.GetSnapshot().GetOutstandingSubscribers()
	if prior == nil {
		return nil
	}

	remaining := &pb.SubscriberSet{}

	for _, id := range prior.GetNodeIds() {
		if id != uint64(e.nodeID) {
			remaining.NodeIds = append(remaining.NodeIds, id)
		}
	}

	return remaining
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
