package effects

import (
	"iter"
	"strings"

	"github.com/swytchdb/engine/memsize"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Subscription describes current interest in a canonical trie address.
// A pending announcement must finish discovery on the next blocking read.
type Subscription struct {
	Key          string
	Local        bool
	Peers        []pb.NodeID
	Announcement *pb.OffsetNotify
}

// Subscriptions enumerates local and peer interest without fetching records.
func (e *Engine) Subscriptions() iter.Seq[Subscription] {
	return func(yield func(Subscription) bool) {
		for _, key := range e.index.KeysInternal() {
			r := Subscription{Key: key, Peers: e.PeerSubscribersInternal(key)}
			if state, ok := e.subscriptions.Load(key); ok {
				state.bootstrapMu.Lock()

				r.Announcement = state.announcement
				if r.Announcement != nil {
					r.Local = true
				} else {
					select {
					case <-state.ready:
						r.Local = !state.incomplete.Load()
					default:
					}
				}
				state.bootstrapMu.Unlock()
			}

			if (r.Local || len(r.Peers) > 0) && !yield(r) {
				return
			}
		}
	}
}

// InstallSubscription installs existing interest before serving traffic.
// It does not create a frontier or mint another subscription.
func (e *Engine) InstallSubscription(r Subscription) bool {
	if e.index.ContainsInternal(r.Key).Len() == 0 {
		return false
	}

	for _, peer := range r.Peers {
		e.addPeerSubscriber(r.Key, peer)
	}

	if r.Local {
		s := &subscriptionState{ready: make(chan struct{}), ownedKey: true, announcement: r.Announcement}
		if s.announcement == nil {
			s.markReady()
		}

		if prev, loaded := e.subscriptions.LoadAndStore(strings.Clone(r.Key), s); !loaded || !prev.ownedKey {
			e.subscriptionKeyBytes.Add(memsize.Alloc(int64(len(r.Key))))
		}
	}

	return true
}
