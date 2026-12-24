// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"fmt"
	"log/slog"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
)

type localSubscription struct {
	state *subscriptionState
}

func (e *Engine) subscriptionStore() memorySubscriptions { return memorySubscriptions{e} }

// In memory the bootstrap state itself represents the local subscription.
// Peer operations run under the existing leaf lock.
type memorySubscriptions struct{ e *Engine }

func (m memorySubscriptions) local(key string) (localSubscription, bool, error) {
	st, ok := m.e.subscriptions.Load(key)

	return localSubscription{state: st}, ok, nil
}

// LoadOrStore of the bootstrap state already published it in memory.
func (m memorySubscriptions) publish(string, *pb.OffsetNotify, bool) error { return nil }

func (m memorySubscriptions) remove(key string) error {
	m.e.releaseBootstrap(key)

	return nil
}

func (m memorySubscriptions) keys() ([]string, error) {
	var keys []string

	m.e.subscriptions.Range(func(k string, _ *subscriptionState) bool {
		keys = append(keys, k)

		return true
	})

	return keys, nil
}

func (m memorySubscriptions) peers(_ string, ls *leafState) ([]pb.NodeID, error) {
	if ls == nil {
		return nil, nil
	}

	return slices.Clone(ls.subscribers), nil
}

// apply is shared by the private bind-time membership calculation and the
// in-memory update at publication. The caller owns the slice.
func (op subOp) apply(ids []pb.NodeID) []pb.NodeID {
	i := slices.Index(ids, op.peer)
	if !op.unsubscribe && i < 0 {
		return append(ids, op.peer)
	}

	if op.unsubscribe && i >= 0 {
		return shrinkSlice(slices.Delete(ids, i, i+1))
	}

	return ids
}

func (m memorySubscriptions) dropPeer(peer pb.NodeID) error {
	m.e.index.RangeInternal(func(key string) bool {
		m.e.removePeerSubscriber(key, peer)

		return true
	})

	return nil
}

// Some internal consumers (including vertex ownership callbacks) can only
// return a boolean. Never acknowledge or commit with unknown membership.
func (e *Engine) subscriptionError(err error) {
	err = fmt.Errorf("subscription storage: %w", err)
	if e.subFailure.CompareAndSwap(nil, &err) {
		slog.Error("subscription storage unavailable", "error", err)
	}
}

func (e *Engine) subscriptionErr() error {
	if p := e.subFailure.Load(); p != nil {
		return *p
	}

	return nil
}
