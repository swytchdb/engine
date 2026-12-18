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
	"github.com/swytchdb/engine/internal/graphstore"
)

// StoragePeerProgress combines a membership-scoped heartbeat witness and
// symmetric reachability sampled from the same peer incarnation.
type StoragePeerProgress struct {
	HistoryProgress

	Reachable bool
}
type (
	storagePeerSource interface{ StoragePeerProgress() []StoragePeerProgress }
	storagePeerSample struct {
		peers []StoragePeerProgress
		down  []pb.NodeID
	}
	redundancyPolicy struct {
		source    atomic.Pointer[storagePeerSource]
		sample    atomic.Pointer[storagePeerSample]
		protected sync.Map // only keys whose subscriber redundancy deteriorated
		count     atomic.Int64
		wake      chan struct{}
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

func (p *redundancyPolicy) wakeWorker() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *redundancyPolicy) forget(key string) {
	if _, ok := p.protected.LoadAndDelete(key); ok {
		p.count.Add(-1)
	}
}

func (e *Engine) monitorStorageRedundancy(stop <-chan struct{}) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			e.refreshStorageRedundancy()
		}
	}
}

// Sample membership independently of eviction and physical writes. Only a change in the
// unreachable membership set requires examining the local subscription inventory.
func (e *Engine) refreshStorageRedundancy() {
	p := &e.tier.policy

	src := p.source.Load()
	if src == nil {
		return
	}

	sample := &storagePeerSample{peers: (*src).StoragePeerProgress()}
	for _, peer := range sample.peers {
		if !peer.Reachable {
			sample.down = append(sample.down, pb.NodeID(peer.Node))
		}
	}

	slices.Sort(sample.down)
	old := p.sample.Swap(sample)

	review := func(key string) bool {
		ls := e.index.LoadDataInternal(key)
		if ls == nil {
			p.forget(key)
		} else {
			ls.subMu.Lock()
			e.evaluateStoragePolicy(key, ls)
			ls.subMu.Unlock()
		}

		return true
	}
	if len(sample.down) != 0 && (old == nil || !slices.Equal(old.down, sample.down)) {
		e.index.RangeInternal(review)
	} else {
		p.protected.Range(func(k, _ any) bool { return review(k.(string)) })
	}

	if p.count.Load() != 0 {
		p.wakeWorker()
	}
}

// Called with ls.subMu held by both subscription changes and heartbeat scans.
// A returning subscriber must demonstrate frontier coverage to lift protection.
func (e *Engine) evaluateStoragePolicy(key string, ls *leafState) {
	if e.tier == nil || ls.subdag.Load() == evictedSubdag {
		return
	}

	p := &e.tier.policy

	sample := p.sample.Load()
	if sample == nil {
		return
	}

	protected := p.requires(key)
	if !protected && len(sample.down) == 0 {
		return
	}

	if !e.needsLocalProtection(key, e.peersLocked(key, ls), sample.peers, protected) {
		if protected {
			p.forget(key)
		}

		return
	}

	if _, loaded := p.protected.LoadOrStore(key, struct{}{}); !loaded {
		p.count.Add(1)
		p.wakeWorker()
	}
}

// One proactive batch at a time. A rejected offer stays eligible on the next
// policy sample. The set contains keys only for the duration of protection.
func (e *Engine) protectStoredGraphs(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-e.tier.policy.wake:
			e.tier.policy.protected.Range(func(k, _ any) bool {
				select {
				case <-stop:
					return false
				default:
				}

				key := k.(string)

				t := e.tier
				if t.store.Err() != nil {
					return false
				}

				ls := e.index.LoadDataInternal(key)
				if ls == nil || ls.covered.Load() == e.index.ContainsInternal(key) || !t.policy.requires(key) {
					return true
				}

				batch, err := t.store.UpdateKeyIfIdle(t.storageAddress(key), e.buildProtectedGraph)
				if err != nil || batch == nil {
					return true
				}

				select {
				case <-batch.Done():
					return true
				case <-stop:
					return false
				}
			})
		}
	}
}

// Recheck at execution: a subscriber can acquire the frontier while this
// batch is waiting for a physical writer. An empty delta keeps the manifest.
func (e *Engine) buildProtectedGraph(key string, base []Tip, full bool) (*graphstore.Update, error) {
	address := key
	key = unpackStorageAddress(address)
	p := &e.tier.policy

	source := p.source.Load()
	if !p.requires(key) || source == nil || !e.needsLocalProtection(key, e.PeerSubscribersInternal(key), (*source).StoragePeerProgress(), true) {
		return &graphstore.Update{Tips: base}, nil
	}

	return e.tier.builder(address, base, full)
}

func (e *Engine) needsLocalProtection(key string, subscribers []pb.NodeID, peers []StoragePeerProgress, protected bool) bool {
	f := e.index.ContainsInternal(key)
	if f == nil {
		return false
	}

	for _, p := range peers {
		if !slices.Contains(subscribers, pb.NodeID(p.Node)) {
			continue
		}

		if !p.Reachable {
			protected = true

			continue
		}

		covered := len(f.Tips()) > 0

		for _, tip := range f.Tips() {
			authored := tip[0] == p.Node && tip[1] <= p.Minted

			processed := tip[0] == uint64(e.nodeID) && tip[1] == p.Processed
			if !authored && !processed {
				covered = false

				break
			}
		}

		if covered {
			return false
		}
	}

	return protected
}

// ErrLocalDurability follows successful engine publication. A retry can
// duplicate a committed application operation.
var ErrLocalDurability = errors.New("write committed, local durability unconfirmed")

func (e *Engine) finishProtectedWrites(ctx context.Context, keys []string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var result error

	for _, key := range keys {
		if err := e.persistKey(ctx, key); err != nil {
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
	if e.tier == nil || !e.tier.policy.requires(key) || n.GetNotSubscribed() {
		return
	}

	p := &e.tier.policy

	ls := e.index.LoadDataInternal(key)
	if ls == nil {
		return
	}

	ls.subMu.Lock()
	defer ls.subMu.Unlock()

	if !slices.Contains(e.peersLocked(key, ls), peer) {
		return
	}

	if sample := p.sample.Load(); sample != nil && slices.Contains(sample.down, peer) {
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
