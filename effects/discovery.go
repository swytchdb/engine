// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// RefreshSubscription performs discovery even for an already restored
// subscription. A local frontier alone cannot establish what changed offline.
func (e *Engine) RefreshSubscription(key string, peers []pb.NodeID) error {
	if err := e.Subscribe(key); err != nil {
		return err
	}

	if len(peers) == 0 {
		return nil
	}

	address := logicalAddress(key)

	allowed := Hooks.ApplyFilterSubscribers(e, address, slices.Clone(peers))
	if e.broadcaster == nil || len(allowed) == 0 {
		return ErrBootstrapIncomplete
	}

	// An explicit refresh requires a frontier exchange with the selected peers.
	allReplied, err := e.probeAndFetchKey(address, e.nextOffset(), allowed)
	if err == nil && !allReplied {
		return ErrBootstrapIncomplete
	}

	return err
}

// Each returning subscriber may have spent the interruption in a different
// partition. A positive filter can also identify a newly interested peer.
// A negative filter never overrides a known subscriber.
func (e *Engine) returningHolders(key string, since uint64) []pb.NodeID {
	peers := Hooks.ApplyFilterSubscribers(e, key, e.rttProvider.RecoveredSince(since))
	subscribers := e.PeerSubscribersInternal(key)
	filters := e.peerFilters.Load()
	wire := wireKey(key)
	h := hashKey(wire)

	return slices.DeleteFunc(peers, func(peer pb.NodeID) bool {
		if slices.Contains(subscribers, peer) {
			return false
		}

		pf := filters.find(peer)

		return pf != nil && pf.hasBulk() && !pf.maybeContains(h)
	})
}

// Join a check for this key, then recheck its coverage. A second interruption
// can become visible while the first caller is still acquiring its frontier.
func (e *Engine) acquireInterrupted(key string, state *subscriptionState, through uint64) error {
	for {
		state.bootstrapMu.Lock()

		since := state.covered.Load()
		if since >= through {
			state.bootstrapMu.Unlock()

			return nil
		}

		if b := state.discovery.Load(); b != nil {
			state.bootstrapMu.Unlock()

			if err := b.wait(subscriptionBlocking); err != nil {
				return err
			}

			continue
		}

		peers := e.returningHolders(key, since)
		if len(peers) == 0 {
			state.covered.Store(through)
			state.bootstrapMu.Unlock()

			return nil
		}

		leaf := e.beginPublication(key)

		// The probe has a request identity but is never
		// published, persisted or added to either participant's frontier.
		origin := e.nextOffset()
		b := &bootstrapCollector{done: make(chan struct{})}
		state.discovery.Store(b)
		e.pendingBootstraps.Store(origin, b)
		state.bootstrapMu.Unlock()

		var allReplied bool

		switch current, ok := e.subscription(key); {
		case e.closed.Load():
			b.err = ErrClosed
		case !ok || current != state:
			b.err = ErrAuthorityDropped
		default:
			allReplied, b.err = e.probeAndFetchKey(key, origin, peers)
		}

		// A lost reply leaves coverage open for a later access. The current
		// operation can still use the history established by closure.
		if b.err == nil && allReplied {
			state.covered.Store(through)
		}

		e.endPublication(key, leaf)
		state.discovery.Store(nil)
		close(b.done)
		e.pendingBootstraps.Delete(origin)

		return b.err
	}
}

// Discovery supplies frontier candidates. Report peer responses separately
// from closure errors so an unavailable source cannot invalidate other replies.
func (e *Engine) probeAndFetchKey(key string, origin Tip, peers []pb.NodeID) (bool, error) {
	hlc := timestamppb.Now()
	eff := &pb.Effect{
		Key: []byte(wireKey(key)), IKey: []byte(key),
		Hlc:            hlc,
		NodeId:         uint64(e.nodeID),
		ForkChoiceHash: ComputeForkChoiceHash(e.nodeID, hlc),
		Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{
			SubscriberNodeId: uint64(e.nodeID),
			Discovery:        true,
		}},
	}

	data, err := MarshalEffect(eff)
	if err != nil {
		return false, err
	}

	notify := BuildOffsetNotify(e.nodeID, origin, eff, data, nil)
	replies := make(chan subscriptionReply, len(peers))

	for _, peer := range peers {
		go func() {
			nacks, err := e.broadcaster.ReplicateTo(notify, peer)

			reply := subscriptionReply{err: err}
			if len(nacks) == 1 {
				reply.nack = nacks[0]
			}

			replies <- reply
		}()
	}

	allReplied := true

	var candidates []Tip

	for range peers {
		reply := <-replies
		if reply.err != nil {
			allReplied = false

			continue
		}

		nack := reply.nack
		if nack == nil || r(nack.GetConflicting()) != origin || string(nack.GetKey()) != key {
			err = ErrBootstrapIncomplete

			continue
		}

		for _, ref := range nack.GetTips() {
			candidates = append(candidates, r(ref))
		}
	}

	if len(candidates) == 0 {
		return allReplied, err
	}

	// Compare identities without materializing a cold frontier.
	local, _, lookupErr := e.lookupFrontier(key, false)
	if lookupErr != nil {
		return allReplied, lookupErr
	}

	candidates = slices.DeleteFunc(candidates, local.Contains)
	if len(candidates) > 0 {
		op := newClosureOperation(e)
		defer op.release()

		if _, _, closeErr := op.publish(key, candidates, true); closeErr != nil {
			return allReplied, closeErr
		}

		e.seedSubscribersFromDag(key)
	}

	return allReplied, err
}
