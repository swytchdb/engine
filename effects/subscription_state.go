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
	"iter"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Subscription describes current interest in a canonical trie address.
// Retry means discovery is required even for an ordinary read. Without an
// announcement it means enrollment has not yet started.
type Subscription struct {
	Key          string
	Local        bool
	Peers        []pb.NodeID
	Announcement *pb.OffsetNotify
	Retry        bool
}

// HasSubscriptionInternal reports local interest without loading a graph.
func (e *Engine) HasSubscriptionInternal(key string) bool {
	return e.index.ContainsInternal(key) != nil
}

// Only published leaves are subscriptions. A startup stub may have no
// synchronization or peer state until the first operation on the key.
func (e *Engine) subscription(key string) (*subscriptionState, bool) {
	ls := e.index.LoadDataInternal(key)
	if ls == nil {
		if e.index.ContainsInternal(key) == nil {
			return nil, false
		}

		ls, _ = e.index.LoadOrStoreDataInternal(key, &leafState{})
		if ls == nil {
			return nil, false
		}
	}

	return &ls.subscriptionState, true
}

// Subscriptions enumerates local and peer interest without fetching records.
func (e *Engine) Subscriptions() iter.Seq[Subscription] {
	return func(yield func(Subscription) bool) {
		e.index.RangeInternal(func(key string) bool {
			r := Subscription{Key: key, Local: true, Peers: e.PeerSubscribersInternal(key)}
			if ls := e.index.DataInternal(key); ls != nil {
				ls.bootstrapMu.Lock()
				r.Announcement = ls.announcement
				r.Retry = ls.retry || ls.pending.Load() && ls.announcement == nil
				ls.bootstrapMu.Unlock()
			}

			return yield(r)
		})
	}
}

// InstallSubscription restores routing and pending work for an existing leaf.
func (e *Engine) InstallSubscription(r Subscription) bool {
	if e.index.ContainsInternal(r.Key) == nil {
		return false
	}

	for _, peer := range r.Peers {
		e.addPeerSubscriber(r.Key, peer)
	}

	if r.Announcement != nil || r.Retry {
		state, ok := e.subscription(r.Key)
		if !ok {
			return false
		}

		state.announcement, state.retry = r.Announcement, r.Retry
		state.pending.Store(true)
	}

	return true
}
