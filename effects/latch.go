package effects

import (
	"bytes"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// A fork is normally replayed in canonical DFS order. A default must see the
// writes to its entry in its causal past before concurrent writes are folded
// over it. In particular Add(2) -> Latch(10) and Add(2) + Latch(10) differ.
// Queue only effects selected by the normal visibility and bind verdict walk.
type latchFold struct {
	items    []latchItem
	ancestry *causalIndex
}

type latchItem struct {
	tip    Tip
	effect *pb.Effect
}

func (f *latchFold) add(tip Tip, eff *pb.Effect) {
	index := len(f.items)

	if eff.GetData().GetMerge() == pb.MergeRule_LATCH {
		// Starting at the most recent edit, consider only operations on
		// this value. Cross competing writes until its causal predecessor.
		// Leave defaults tied in their original canonical fork order.
		for i, item := range slices.Backward(f.items) {
			if !affectsLatch(item.effect, eff) {
				continue
			}

			if f.ancestry.reaches(tip, item.tip) {
				break
			}

			if item.effect.GetData().GetMerge() != pb.MergeRule_LATCH {
				index = i
			}
		}
	}

	f.items = slices.Insert(f.items, index, latchItem{tip, eff})
}

// Consecutive operations from a visible bind form one reduction batch,
// preserving partition and branch metadata just as in ordinary replay.
func (f *latchFold) reduce(state *pb.ReducedEffect) *pb.ReducedEffect {
	var batch []*pb.Effect
	for i, item := range f.items {
		batch = append(batch, item.effect)
		if i+1 == len(f.items) || f.items[i+1].tip != item.tip {
			state = reduceChainOwned(state, batch)
			batch = batch[:0]
		}
	}

	return state
}

func affectsLatch(prior, latch *pb.Effect) bool {
	if isRootKeyDel(prior) {
		return true
	}

	if !bytes.Equal(prior.GetVirtual(), latch.GetVirtual()) {
		return false
	}

	a, b := prior.GetData(), latch.GetData()
	if a == nil {
		return false
	}

	return a.GetCollection() != b.GetCollection() || b.GetCollection() == pb.CollectionKind_SCALAR || bytes.Equal(a.GetId(), b.GetId())
}
