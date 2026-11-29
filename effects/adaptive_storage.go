package effects

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// StoragePeerProgress combines a membership-scoped heartbeat witness and
// symmetric reachability sampled from the same peer incarnation.
type StoragePeerProgress struct {
	HistoryProgress

	Reachable bool
}
type (
	storagePeerSource interface{ StoragePeerProgress() []StoragePeerProgress }
	redundancyPolicy  struct {
		source    atomic.Pointer[storagePeerSource]
		down      atomic.Pointer[[]pb.NodeID]
		protected sync.Map // only keys whose subscriber redundancy deteriorated
		count     atomic.Int64
	}
)

func (p *redundancyPolicy) requires(key string) bool {
	if p.count.Load() == 0 {
		return false
	}

	_, ok := p.protected.Load(key)

	return ok
}

func (e *Engine) setStoragePeerSource(b Broadcaster) {
	if e.tier != nil {
		if s, ok := b.(storagePeerSource); ok {
			e.tier.policy.source.Store(&s)
		} else {
			e.tier.policy.source.Store(nil)
		}
	}
}

func (e *Engine) protectGraph(key string) {
	p := &e.tier.policy
	if _, loaded := p.protected.LoadOrStore(key, struct{}{}); !loaded {
		p.count.Add(1)

		ls := e.index.LoadDataInternal(key)
		if ls == nil || ls.covered.Load() != e.index.ContainsInternal(key) {
			e.scheduleGraph(key, true)
		}
	}
}

func (p *redundancyPolicy) forget(key string) {
	if _, ok := p.protected.LoadAndDelete(key); ok {
		p.count.Add(-1)
	}
}

// The governor samples membership once per second. Only a change in the
// unreachable membership set requires examining the local subscription inventory.
func (e *Engine) refreshStorageRedundancy() {
	p := &e.tier.policy

	src := p.source.Load()
	if src == nil {
		return
	}

	peers := (*src).StoragePeerProgress()

	var down []pb.NodeID

	for _, peer := range peers {
		if !peer.Reachable {
			down = append(down, pb.NodeID(peer.Node))
		}
	}

	slices.Sort(down)

	old := p.down.Load()
	if (old == nil && len(down) > 0) || (old != nil && !slices.Equal(*old, down)) {
		p.down.Store(&down)

		if len(down) > 0 {
			for _, key := range e.index.KeysInternal() {
				subscribers := e.PeerSubscribersInternal(key)
				for _, peer := range down {
					if slices.Contains(subscribers, peer) {
						if !e.replicatedFrontier(key, subscribers, peers) {
							e.protectGraph(key)
						}

						break
					}
				}
			}
		}
	}

	p.protected.Range(func(k, _ any) bool {
		key := k.(string)
		if e.index.ContainsInternal(key) == nil || e.replicatedFrontier(key, e.PeerSubscribersInternal(key), peers) {
			p.forget(key)
		}

		return true
	})
}

func (e *Engine) replicatedFrontier(key string, subscribers []pb.NodeID, peers []StoragePeerProgress) bool {
	f := e.index.ContainsInternal(key)
	if f == nil || len(f.Tips()) == 0 {
		return false
	}

	for _, p := range peers {
		if !p.Reachable || !slices.Contains(subscribers, pb.NodeID(p.Node)) {
			continue
		}

		covered := true

		for _, tip := range f.Tips() {
			authored := tip[0] == p.Node && tip[1] <= p.Minted

			processed := tip[0] == uint64(e.nodeID) && tip[1] == p.Processed
			if !authored && !processed {
				covered = false

				break
			}
		}

		if covered {
			return true
		}
	}

	return false
}

// ErrLocalDurability follows successful engine publication. A retry can
// duplicate a committed application operation.
var ErrLocalDurability = errors.New("write committed, local durability unconfirmed")

func (e *Engine) finishProtectedWrites(ctx context.Context, keys []string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var result error

	for _, key := range keys {
		if err := e.persistKey(ctx, key, false); err != nil {
			result = errors.Join(result, fmt.Errorf("%w for %q: %w", ErrLocalDurability, wireKey(key), err))
		}
	}

	return result
}

func (c *Context) protectedWriteKeys() []string {
	var keys []string
	if t := c.engine.tier; t != nil && t.policy.count.Load() != 0 {
		for key := range c.keys {
			if t.policy.requires(key) {
				keys = append(keys, key)
			}
		}
	}

	return keys
}

// A discovery response explicitly names the responder's frontier for this key.
// It can attest to a key after the heartbeat has moved on to a different key.
func (e *Engine) storagePeerFrontier(key string, peer pb.NodeID, n *pb.NackNotify) {
	if e.tier == nil || !e.tier.policy.requires(key) || n.GetNotSubscribed() || !slices.Contains(e.PeerSubscribersInternal(key), peer) {
		return
	}

	p := &e.tier.policy
	if down := p.down.Load(); down != nil && slices.Contains(*down, peer) {
		return
	}

	f := e.index.ContainsInternal(key)
	if f == nil || len(f.Tips()) == 0 {
		return
	}

	for _, tip := range f.Tips() {
		found := false

		for _, remote := range n.GetTips() {
			if r(remote) == tip {
				found = true

				break
			}
		}

		if !found {
			return
		}
	}

	p.forget(key)
}
