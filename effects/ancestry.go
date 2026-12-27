package effects

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// AncestryFetcher streams a selected holder's available closure. have skips
// duplicate payload installation, not traversal. receive installs bytes only;
// isRoot records a culled history boundary. Otherwise nil bytes report a
// missing boundary from a completed stream. Replication
// reconciles further divergence; this is not a cluster-wide absence search.
type AncestryFetcher interface {
	FetchAncestry(ctx context.Context, key string, root Tip, peers []pb.NodeID, have func(Tip) bool, receive func(Tip, []byte, bool) error) error
}

// Only bootstrap has evidence from a previous holder in the same operation.
// Peers without this extension still serve an ordinary ancestry stream.
type incrementalAncestryFetcher interface {
	FetchMissingAncestry(ctx context.Context, key string, root Tip, peers []pb.NodeID, acquired []Tip,
		have func(Tip) bool, receive func(Tip, []byte, bool) error) error
}

// SubscriptionFetcher enrolls a subscriber before capturing a peer's
// frontier. Only one peer is asked for history. A nil error certifies receipt
// of the complete response, including an explicit refusal by a non-holder.
type SubscriptionFetcher interface {
	SubscribeAncestry(key string, notify *pb.OffsetNotify, peer pb.NodeID, history bool,
		have func(Tip) bool, receive func(Tip, []byte, bool) error) (*pb.NackNotify, error)
}

// VisitAncestry visits resident dependencies for a logical key, including
// missing boundaries.
// The consumer bounds the transfer by returning false. It never fetches, adds
// reverse links, publishes a frontier, or interprets snapshot state. Root
// markers travel with the records; they do not hide resident ancestry.
func (p *VertexPool) VisitAncestry(key string, root Tip, visit func(Tip, *pb.Effect, bool) bool) {
	p.VisitAncestryInternal(logicalAddress(key), root, visit)
}

// VisitAncestryInternal visits resident dependencies for a complete trie address.
func (p *VertexPool) VisitAncestryInternal(key string, root Tip, visit func(Tip, *pb.Effect, bool) bool) {
	_ = p.visitAncestry(key, []Tip{root}, nil, visit, nil) // resident-only traversal has no fallible load
}

// GetStoredInternal returns the exact requested effect. A complete trie
// address is only a disk lookup hint. Unknown keys and genuine misses return nil.
func (p *VertexPool) GetStoredInternal(key string, tip Tip) (*pb.Effect, error) {
	if eff, ok := p.Get(tip); ok || key == "" || p.loadGraph == nil {
		return eff, nil
	}

	err := p.loadGraph(key)
	if eff, ok := p.Get(tip); ok {
		return eff, nil
	}

	return nil, err
}

// VisitStoredAncestryInternal resolves the first missing boundary locally.
func (p *VertexPool) VisitStoredAncestryInternal(key string, root Tip, visit func(Tip, *pb.Effect, bool) bool) error {
	return p.visitAncestry(key, []Tip{root}, nil, visit, p.loadGraph)
}

// VisitStoredFrontierInternal visits shared ancestry once across all roots
// of one captured frontier. The caller transfers ownership of the work slice.
func (p *VertexPool) VisitStoredFrontierInternal(key string, roots, acquired []Tip, visit func(Tip, *pb.Effect, bool) bool) error {
	return p.visitAncestry(key, roots, acquired, visit, p.loadGraph)
}

func (p *VertexPool) visitAncestry(key string, stack, acquired []Tip, visit func(Tip, *pb.Effect, bool) bool, load func(string) error) error {
	var err error

	seen := make(map[Tip]struct{}, len(acquired))
	for _, tip := range acquired {
		seen[tip] = struct{}{}
	}

	for len(stack) > 0 {
		tip := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if _, ok := seen[tip]; ok {
			continue
		}

		seen[tip] = struct{}{}

		v := p.getVertex(tip)
		if v == nil && load != nil {
			err = load(key)
			load = nil
			v = p.getVertex(tip)
		}

		if v == nil && err != nil {
			return err
		}

		var eff *pb.Effect

		isRoot := false

		if v != nil {
			eff = v.eff
			isRoot = v.root()
		}

		if !visit(tip, eff, isRoot) {
			return err
		}

		if eff != nil {
			for ref := range keyDeps(key, eff) {
				if dep := r(ref); dep != (Tip{}) {
					stack = append(stack, dep)
				}
			}
		}
	}

	return err
}

// ancestryPeers uses existing subscription/filter evidence. Unknown filters
// remain candidates. Subscription knowledge and the effect's origin override
// negative filters; filters describe keys, not a complete history inventory.
func (e *Engine) ancestryPeers(key string, root Tip, source pb.NodeID) []pb.NodeID {
	peers := slices.Clone(e.broadcaster.PeerIDs())

	subscribers := e.PeerSubscribersInternal(key)

	filters := e.peerFilters.Load()
	if filters != nil {
		for _, pf := range filters.peers {
			if pf.counted.Load() {
				peers = append(peers, pf.nodeID)
			}
		}
	}

	wk := wireKey(key)
	h := hashKey(wk)

	slices.Sort(peers)
	peers = slices.Compact(peers)
	peers = slices.DeleteFunc(peers, func(peer pb.NodeID) bool {
		if peer == e.nodeID {
			return true
		}

		if peer == source || uint64(peer) == root[0] || slices.Contains(subscribers, peer) {
			return false
		}

		pf := filters.find(peer)

		return pf != nil && pf.hasBulk() && !pf.maybeContains(h, wk)
	})

	rand.Shuffle(len(peers), func(i, j int) { peers[i], peers[j] = peers[j], peers[i] })
	// Prefer a holder that just advertised this branch, then its origin.
	// A partition can leave the origin unreachable while the holder is live.
	for _, id := range [...]pb.NodeID{pb.NodeID(root[0]), source} {
		if i := slices.Index(peers, id); i > 0 {
			copy(peers[1:i+1], peers[:i])
			peers[0] = id
		}
	}

	if e.rttProvider != nil {
		live := 0

		for i, peer := range peers {
			if !e.rttProvider.DeclaredDead(peer) {
				peers[live], peers[i] = peers[i], peers[live]

				live++
				if live == 2 {
					break
				}
			}
		}
	}

	return peers[:min(2, len(peers))]
}

// A load only promises to make one effect resident. The stream follows the
// initiating key's projection, so other keys resume their own closure walks.
type ancestryLoad struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	key    string // empty for an incoming batch
}

func (e *Engine) beginAncestry(root Tip, key string) (*ancestryLoad, bool) {
	if v, ok := e.ancestryLoads.Load(root); ok {
		return v.(*ancestryLoad), false
	}

	ctx, cancel := context.WithCancelCause(context.Background())

	load := &ancestryLoad{ctx: ctx, cancel: cancel, key: key}
	if v, loaded := e.ancestryLoads.LoadOrStore(root, load); loaded {
		cancel(nil)

		return v.(*ancestryLoad), false
	}

	return load, true
}

func (e *Engine) endAncestry(root Tip, load *ancestryLoad, err error) {
	if e.ancestryLoads.CompareAndDelete(root, load) {
		load.cancel(err)
	}
}

func (e *Engine) receivedEffect(tip Tip) {
	if v, ok := e.ancestryLoads.LoadAndDelete(tip); ok {
		v.(*ancestryLoad).cancel(nil)
	}
}

func (p *VertexPool) getWithPins(tip Tip, pins *[]Tip) *pb.Effect {
	if p == nil {
		return nil
	}

	eff, ok := p.Get(tip)
	if !ok {
		return nil
	}

	if pins != nil {
		if !p.incref(tip) {
			return nil
		}

		*pins = append(*pins, tip)
	}

	return eff
}

// Advertised roots and holes discovered during closure share the same local
// acquisition path. A cold graph still owns the history on disk. A peer may
// lack the very edge that proves we have already consumed the incoming tip.
func (e *Engine) localFrontierRecord(key string, tip Tip, pins *[]Tip) (*pb.Effect, error) {
	if eff := e.effectCache.getWithPins(tip, pins); eff != nil || e.tier == nil || key == "" {
		return eff, nil
	}

	// Keep the existing bounded wait when peers can supply a slow local read.
	if err := e.hydrate(key, e.broadcaster != nil); err != nil && e.broadcaster == nil {
		return nil, err
	}

	return e.effectCache.getWithPins(tip, pins), nil
}

func (e *Engine) fetchFrontierAncestry(key string, root Tip, pins *[]Tip, bootstrap *subscriptionHistory) ([]Tip, error) {
	if e.tier != nil {
		if eff, err := e.localFrontierRecord(key, root, pins); eff != nil || err != nil {
			return nil, err
		}
	}

	fetcher, ok := e.broadcaster.(AncestryFetcher)
	if !ok || key == "" || e.effectCache == nil {
		_, err := e.getEffectWithPins(key, root, pins)

		return nil, err
	}

	for e.effectCache.getVertex(root) == nil {
		// CloseWithDisconnect drains registered discovery before saving
		// the participant. It still owns the transport for this work.
		if e.closed.Load() && bootstrap == nil {
			return nil, fmt.Errorf("ancestry download: engine closed")
		}

		load, owner := e.beginAncestry(root, key)
		if !owner {
			<-load.ctx.Done()
			// A failed fetch using a different projection says nothing about
			// our key's holders. A failed batch has no key and also retries.
			if cause := context.Cause(load.ctx); load.key == key && cause != context.Canceled && e.effectCache.getVertex(root) == nil {
				return nil, cause
			}

			continue
		}

		missing, err := e.downloadAncestry(fetcher, load, key, root, pins, bootstrap)
		e.endAncestry(root, load, err)

		return missing, err
	}

	return nil, nil
}

func (e *Engine) downloadAncestry(fetcher AncestryFetcher, load *ancestryLoad, key string, root Tip, pins *[]Tip, bootstrap *subscriptionHistory) ([]Tip, error) {
	var acquired []Tip

	var source pb.NodeID

	if bootstrap != nil && bootstrap.key == key {
		acquired, source = bootstrap.pins, bootstrap.source
	}

	peers := e.ancestryPeers(key, root, source)
	// Receipt may have won the race with registration or peer selection.
	if e.effectCache.getVertex(root) != nil {
		return nil, nil
	}

	var missing []Tip

	have := func(tip Tip) bool { return e.effectCache.getVertex(tip) != nil }
	receive := func(tip Tip, data []byte, isRoot bool) error {
		if len(data) == 0 && !isRoot {
			missing = append(missing, tip)
		}

		return e.receiveAncestry(tip, data, isRoot, pins)
	}

	var err error
	if incremental, ok := fetcher.(incrementalAncestryFetcher); ok && len(acquired) != 0 {
		err = incremental.FetchMissingAncestry(load.ctx, key, root, peers, acquired, have, receive)
	} else {
		err = fetcher.FetchAncestry(load.ctx, key, root, peers, have, receive)
	}

	// Ordinary replication can satisfy the root before the stream replies.
	// Only a complete ancestry stream may report missing boundaries.
	if load.ctx.Err() != nil && e.effectCache.getVertex(root) != nil {
		return nil, nil
	}

	return missing, err
}

// receiveAncestry makes an acquired record available to closure. Only a
// provider's actual history boundary can mark a vertex as a root.
func (e *Engine) receiveAncestry(tip Tip, data []byte, isRoot bool, pins *[]Tip) error {
	if len(data) > 0 {
		if err := e.storeWireData(tip, data, pins); err != nil {
			return err
		}
	}

	if isRoot {
		if v := e.effectCache.getVertex(tip); v != nil {
			v.markRoot()
		}
	}

	return nil
}
