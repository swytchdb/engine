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
	"bytes"
	"encoding/binary"
	"maps"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// ReduceBranch reduces a linear chain of effects (oldest-first) into a single ReducedEffect.
func ReduceBranch(effects []*pb.Effect) *pb.ReducedEffect {
	return ReduceChain(nil, effects)
}

// ReduceChain reduces effects sequentially on top of a seed ReducedEffect.
// If seed is nil, behaves identically to ReduceBranch.
// This is used at DAG merge points: the seed is the merged result of
// concurrent dep subtrees, and effects are the linear chain above.
// The seed is never mutated; a clone is made before any modifications.
//
// Virtual partitions: effects carry an optional `virtual` partition key that
// addresses nested state WITHIN the key (empty = root partition). Flat keys
// (no virtual effects, no seed partitions) take the fast path and reduce
// byte-identically to the pre-nesting engine. Otherwise the chain is split by
// virtual and each partition reduces independently via reduceFlat, with a root
// key-level DEL wiping all partitions (it deletes the whole key).
func ReduceChain(seed *pb.ReducedEffect, effects []*pb.Effect) *pb.ReducedEffect {
	if (seed == nil || len(seed.GetPartitions()) == 0) && !hasVirtualEffects(effects) {
		return reduceFlat(seed, effects)
	}

	return reducePartitioned(seed, effects)
}

// hasVirtualEffects reports whether any effect addresses a non-root partition.
func hasVirtualEffects(effects []*pb.Effect) bool {
	for _, e := range effects {
		if len(e.GetVirtual()) > 0 {
			return true
		}
	}

	return false
}

// isRootKeyDel reports whether e is a key-level delete (REMOVE on a root-virtual
// SCALAR with no element id) — it tombstones the whole key, all partitions.
func isRootKeyDel(e *pb.Effect) bool {
	if len(e.GetVirtual()) > 0 {
		return false
	}

	d := e.GetData()

	return d != nil && d.GetOp() == pb.EffectOp_REMOVE_OP &&
		d.GetCollection() == pb.CollectionKind_SCALAR && len(d.GetId()) == 0
}

// reducePartitioned reduces a chain that touches virtual partitions. Root
// (virtual=="") effects reduce into the top-level ReducedEffect; non-root
// effects reduce into per-partition ReducedEffects hung off .Partitions. A
// root key-level DEL drops all prior state (whole-key delete).
func reducePartitioned(seed *pb.ReducedEffect, effects []*pb.Effect) *pb.ReducedEffect {
	// A root key-level DEL wipes everything before it (seed + all partitions);
	// split at the last one so the live tail reduces from a clean slate.
	liveSeed := seed

	live := effects
	for i, effect := range slices.Backward(effects) {
		if isRootKeyDel(effect) {
			liveSeed = nil
			live = effects[i:]

			break
		}
	}

	// Partition the live effects by virtual, preserving order within each.
	var rootChain []*pb.Effect

	partChains := make(map[string][]*pb.Effect)

	for _, e := range live {
		if v := string(e.GetVirtual()); v == "" {
			rootChain = append(rootChain, e)
		} else {
			partChains[v] = append(partChains[v], e)
		}
	}

	// Root partition: the exact flat reduction on the root seed. reduceFlat
	// clones via cloneReducedFlat, which excludes nested partitions, so the root
	// reduction never sees (nor carries) partition state — it's reattached below.
	root := reduceFlat(liveSeed, rootChain)

	// Non-root partitions: reduce new effects on top of the carried seed state.
	parts := make(map[string]*pb.ReducedEffect)

	for v, chain := range partChains {
		var base *pb.ReducedEffect
		if liveSeed != nil {
			base = liveSeed.GetPartitions()[v]
		}

		if rp := reduceFlat(base, chain); rp != nil {
			parts[v] = rp
		}
	}
	// Carry over seed partitions that received no new effects this chain. Share
	// the pointer (copy-on-write): published partitions are never mutated in
	// place — every writer goes through reduceFlat, which clones before mutating
	// and emits a fresh ReducedEffect — so the untouched partition is immutable.
	// Deep-cloning it here was the per-effect O(document) cost that made
	// reconstructing a partitioned key quadratic in its write count.
	if liveSeed != nil {
		for v, sp := range liveSeed.GetPartitions() {
			if _, touched := partChains[v]; !touched {
				parts[v] = sp
			}
		}
	}

	if len(parts) == 0 {
		return root
	}

	if root == nil {
		root = &pb.ReducedEffect{}
	}

	root.Partitions = parts

	return root
}

// reduceFlat reduces one partition's linear chain. This is the pre-nesting
// ReduceChain, unchanged — flat keys route here directly.
func reduceFlat(seed *pb.ReducedEffect, effects []*pb.Effect) *pb.ReducedEffect {
	if seed == nil && len(effects) == 0 {
		return nil
	}

	return reduceFlatOwned(cloneReducedFlat(seed), effects)
}

// reduceChainOwned is ReduceChain for a seed the caller exclusively owns: the
// seed is mutated and returned, never cloned. reconstruct accumulates through
// here once per visited DAG node — a defensive clone at each step would copy
// the whole accumulated state, making reconstruct quadratic in chain length.
//
// It dispatches on partitions exactly as ReduceChain does: only the flat case
// can reduce in place. A partitioned chain has to split by virtual key, so it
// routes through reducePartitioned and gives up the ownership optimization.
func reduceChainOwned(seed *pb.ReducedEffect, effects []*pb.Effect) *pb.ReducedEffect {
	if (seed == nil || len(seed.GetPartitions()) == 0) && !hasVirtualEffects(effects) {
		return reduceFlatOwned(seed, effects)
	}

	return reducePartitioned(seed, effects)
}

// reduceFlatOwned reduces a flat chain into a seed the caller exclusively owns,
// mutating and returning it rather than cloning.
func reduceFlatOwned(r *pb.ReducedEffect, effects []*pb.Effect) *pb.ReducedEffect {
	hadDel := false

	// A REMOVE_OP seed is a DEL marker — subsequent effects start fresh.
	if r != nil && r.GetOp() == pb.EffectOp_REMOVE_OP && len(effects) > 0 {
		r = nil
		hadDel = true
	}

	for _, e := range effects {
		data := e.GetData()
		meta := e.GetMeta()

		// Key-level DEL: op=REMOVE on a SCALAR with no element ID
		if data != nil && data.GetOp() == pb.EffectOp_REMOVE_OP && data.GetCollection() == pb.CollectionKind_SCALAR {
			r = nil
			hadDel = true

			continue
		}

		// MetaEffect: capture type tag and TTL, doesn't affect data reduction
		if meta != nil {
			if r == nil {
				r = &pb.ReducedEffect{}
			}

			if meta.GetTypeTag() != pb.ValueType_TYPE_UNSPECIFIED {
				r.TypeTag = meta.GetTypeTag()
			}

			if len(meta.GetElementId()) > 0 {
				// Per-element TTL set or persist. Replace the element, never
				// mutate it: element pointers are shared with cached snapshot
				// state (see cloneReduced), so an in-place ExpiresAt write
				// would leak into every observer of the cached copy.
				if r.GetCollection() == pb.CollectionKind_KEYED && r.GetMerge() == pb.MergeRule_LEXICAL {
					i, found := pb.SearchElementID(r.GetOrderedElements(), meta.GetElementId())
					if found {
						r.OrderedElements[i] = elementWithExpiry(r.GetOrderedElements()[i], meta)
					}
				} else if elem, ok := r.GetNetAdds()[string(meta.GetElementId())]; ok {
					r.NetAdds[string(meta.GetElementId())] = elementWithExpiry(elem, meta)
				}
			} else if meta.GetExpiresAt() != nil || meta.GetTypeTag() == pb.ValueType_TYPE_UNSPECIFIED {
				// Key-level TTL set (ExpiresAt>0) or persist (ExpiresAt=0 with no TypeTag).
				// Skip when ExpiresAt=0 and TypeTag is set — that's just a type tag update.
				r.ExpiresAt = meta.GetExpiresAt()
			}

			continue
		}

		// SubscriptionEffect: subscriber tracking is no longer part of the data
		// reduction pipeline — it lives on leafState.subscribers (authoritative,
		// maintained incrementally) and is stamped into a snapshot's reduced
		// state at emit time, not rebuilt on every read. Skip it here.
		if e.GetSubscription() != nil {
			continue
		}

		// SerializationEffect: track leader state (commutative metadata)
		if ser := e.GetSerialization(); ser != nil {
			if r == nil {
				r = &pb.ReducedEffect{Commutative: true}
			}

			if ser.GetRelease() {
				r.SerializationLeader = nil
			} else {
				id := ser.GetLeaderNodeId()
				r.SerializationLeader = &id
			}

			continue
		}

		// Skip non-data effects (bind, etc.)
		if data == nil {
			continue
		}

		if r == nil {
			r = reduceFirst(e, data)

			continue
		}

		r = reduceAccumulate(r, e, data)
	}

	// DEL was the last effective operation
	if r == nil && hadDel {
		last := effects[len(effects)-1]

		return &pb.ReducedEffect{
			Op:     pb.EffectOp_REMOVE_OP,
			Hlc:    last.GetHlc(),
			NodeId: last.GetNodeId(),
		}
	}

	// Update tip HLC/NodeID from last effect (causality stamp),
	// but ForkChoiceHash from FIRST effect (branch identity at fork point).
	// For X -> a1 -> a2 vs X -> b1 -> b2, the branch is identified by
	// a1 vs b1 — where it diverged — not by the tip.
	if r != nil && len(effects) > 0 {
		last := effects[len(effects)-1]
		r.Hlc = last.GetHlc()
		r.NodeId = last.GetNodeId()
		r.ForkChoiceHash = effects[0].GetForkChoiceHash()
	}

	return r
}

func elementWithExpiry(elem *pb.ReducedElement, meta *pb.MetaEffect) *pb.ReducedElement {
	return &pb.ReducedElement{Data: elem.GetData(), Hlc: elem.GetHlc(), NodeId: elem.GetNodeId(), ForkChoiceHash: elem.GetForkChoiceHash(), ExpiresAt: meta.GetExpiresAt()}
}

func reduceFirst(e *pb.Effect, d *pb.DataEffect) *pb.ReducedEffect {
	r := &pb.ReducedEffect{
		Op:             d.GetOp(),
		Merge:          d.GetMerge(),
		Collection:     d.GetCollection(),
		Hlc:            e.GetHlc(),
		NodeId:         e.GetNodeId(),
		Commutative:    isCommutative(d.GetMerge()),
		ForkChoiceHash: e.GetForkChoiceHash(),
	}
	// An element removal is a collection delta, not a whole-key tombstone.
	// Retain it across seeded folds without hiding later inserts in this batch.
	if d.GetOp() == pb.EffectOp_REMOVE_OP && d.GetCollection() != pb.CollectionKind_SCALAR {
		r.Op = pb.EffectOp_UNKNOWN_OP
	}

	if lexicalOrder(d) && (d.GetCollection() == pb.CollectionKind_KEYED || d.GetCollection() == pb.CollectionKind_ORDERED) {
		reduceLexical(r, e, d)

		return r
	}

	switch d.GetCollection() {
	case pb.CollectionKind_SCALAR:
		r.Scalar = cloneData(d)

	case pb.CollectionKind_KEYED:
		if d.GetMerge() == pb.MergeRule_LATCH {
			r.Merge = pb.MergeRule_LAST_WRITE_WINS // LATCH belongs to the entry.
		}

		r.NetAdds = make(map[string]*pb.ReducedElement)
		r.NetRemoves = make(map[string]bool)

		key := string(d.GetId())
		if d.GetOp() == pb.EffectOp_INSERT_OP {
			r.NetAdds[key] = elementFromData(e, d)
		} else {
			r.NetRemoves[key] = true
		}

	case pb.CollectionKind_ORDERED:
		r.NetRemoves = make(map[string]bool)
		if d.GetOp() == pb.EffectOp_INSERT_OP {
			r.OrderedElements = []*pb.ReducedElement{elementFromData(e, d)}
		} else {
			r.NetRemoves[string(d.GetId())] = true
		}
	}

	return r
}

func lexicalOrder(d *pb.DataEffect) bool {
	return d.GetMerge() == pb.MergeRule_LEXICAL || d.GetLexicalOrder()
}

func reduceAccumulate(r *pb.ReducedEffect, e *pb.Effect, d *pb.DataEffect) *pb.ReducedEffect {
	if d.GetMerge() == pb.MergeRule_LATCH && d.GetCollection() == pb.CollectionKind_SCALAR &&
		(r.GetScalar() != nil || len(r.GetNetAdds()) > 0 || len(r.GetOrderedElements()) > 0) {
		return r
	}
	// When switching to SCALAR, clear KEYED/ORDERED overlay state.
	// A SCALAR write (SET, BITOP) replaces the entire value — any
	// previous KEYED toggles or ORDERED elements are stale.
	if d.GetCollection() == pb.CollectionKind_SCALAR && r.GetCollection() != pb.CollectionKind_SCALAR {
		r.NetAdds = nil
		r.NetRemoves = nil
		r.OrderedElements = nil
	}

	// Update collection kind to match the data effect. This is necessary
	// when a MetaEffect created the ReducedEffect first (defaulting Collection
	// to SCALAR/0) and subsequent data effects use a different collection.
	r.Collection = d.GetCollection()

	switch d.GetCollection() {
	case pb.CollectionKind_SCALAR:
		reduceScalar(r, e, d)
	case pb.CollectionKind_KEYED:
		reduceKeyed(r, e, d)
	case pb.CollectionKind_ORDERED:
		reduceOrdered(r, e, d)
	}

	return r
}

func reduceScalar(r *pb.ReducedEffect, _ *pb.Effect, d *pb.DataEffect) {
	if r.GetScalar() == nil {
		r.Scalar = cloneData(d)
		r.Merge = d.GetMerge()

		return
	}

	// Once an ordinary operation consumes a default it uses the usual
	// absolute base. An ignored default leaves the existing rule intact.
	if r.GetMerge() == pb.MergeRule_LATCH && d.GetMerge() != pb.MergeRule_LATCH {
		r.Merge = pb.MergeRule_LAST_WRITE_WINS
		r.Scalar.Merge = pb.MergeRule_LAST_WRITE_WINS
	}

	switch d.GetMerge() {
	case pb.MergeRule_LATCH:
		// The scalar is already present.
	case pb.MergeRule_ADDITIVE_INT:
		switch r.GetMerge() {
		case pb.MergeRule_ADDITIVE_INT:
			r.Scalar.Value = &pb.DataEffect_IntVal{IntVal: r.GetScalar().GetIntVal() + d.GetIntVal()}
		case pb.MergeRule_LAST_WRITE_WINS:
			r.Scalar.Value = &pb.DataEffect_IntVal{IntVal: scalarIntBase(r.GetScalar()) + d.GetIntVal()}
			r.Scalar.Merge = pb.MergeRule_LAST_WRITE_WINS
			r.Merge = pb.MergeRule_LAST_WRITE_WINS
			r.Commutative = false
		case pb.MergeRule_ADDITIVE_FLOAT, pb.MergeRule_MAX_INT, pb.MergeRule_FIRST_WRITE_WINS, pb.MergeRule_MAX_BYTES, pb.MergeRule_LEXICAL, pb.MergeRule_LATCH:
			// Other base rules do not accumulate integer increments.
		}

	case pb.MergeRule_ADDITIVE_FLOAT:
		switch r.GetMerge() {
		case pb.MergeRule_ADDITIVE_FLOAT:
			r.Scalar.Value = &pb.DataEffect_FloatVal{FloatVal: r.GetScalar().GetFloatVal() + d.GetFloatVal()}
		case pb.MergeRule_LAST_WRITE_WINS:
			r.Scalar.Value = &pb.DataEffect_FloatVal{FloatVal: scalarFloatBase(r.GetScalar()) + d.GetFloatVal()}
			r.Scalar.Merge = pb.MergeRule_LAST_WRITE_WINS
			r.Merge = pb.MergeRule_LAST_WRITE_WINS
			r.Commutative = false
		case pb.MergeRule_ADDITIVE_INT, pb.MergeRule_MAX_INT, pb.MergeRule_FIRST_WRITE_WINS, pb.MergeRule_MAX_BYTES, pb.MergeRule_LEXICAL, pb.MergeRule_LATCH:
			// Other base rules do not accumulate floating-point increments.
		}

	case pb.MergeRule_LAST_WRITE_WINS:
		switch d.GetPlacement() {
		case pb.Placement_PLACE_AFTER, pb.Placement_PLACE_BEFORE, pb.Placement_PLACE_HEAD, pb.Placement_PLACE_TAIL:
			v := d.Decompress()
			scalar := r.GetScalar().Decompress()

			idx := 0
			if d.Reference != nil {
				idx = int(binary.BigEndian.Uint64(d.GetReference()))
			}

			switch d.GetPlacement() {
			case pb.Placement_PLACE_TAIL:
				idx = len(scalar)
			case pb.Placement_PLACE_HEAD:
				idx = 0
			case pb.Placement_PLACE_AFTER:
				idx++
			case pb.Placement_PLACE_BEFORE:
				// The reference already identifies the insertion offset.
			case pb.Placement_PLACE_NONE, pb.Placement_PLACE_SELF:
				// Replacement placements are handled by the outer switch.
			}

			next := make([]byte, len(scalar)+len(v))

			copy(next[:idx], scalar[:idx])
			copy(next[idx:], v)
			copy(next[idx+len(v):], scalar[idx:])

			r.Scalar.Value = &pb.DataEffect_Raw{Raw: next}
		case pb.Placement_PLACE_NONE, pb.Placement_PLACE_SELF:
			r.Scalar = cloneData(d)
		}

		r.Merge = pb.MergeRule_LAST_WRITE_WINS
		r.Commutative = false
		// A LWW write replaces the entire value — clear any inherited TTL.
		// If a TTL is desired, an explicit MetaEffect follows (EX/PX/KEEPTTL).
		r.ExpiresAt = nil

	case pb.MergeRule_LEXICAL:
		// Lexical ordering applies only to collections.

	case pb.MergeRule_FIRST_WRITE_WINS:
		// Keep the scalar already accumulated from the first write.

	case pb.MergeRule_MAX_INT:
		if d.GetIntVal() > r.GetScalar().GetIntVal() {
			r.Scalar.Value = &pb.DataEffect_IntVal{IntVal: d.GetIntVal()}
		}

	case pb.MergeRule_MAX_BYTES:
		a := r.GetScalar().Decompress()
		b := d.Decompress()
		// a may alias the stored effect's bytes (cloneData shares byte
		// slices, and Decompress returns the raw arm as-is), so never fold
		// b into it in place — that would rewrite pooled DAG history this
		// observer alone sees. Build the combined value in a fresh buffer;
		// bytes missing from the shorter side reduce as zero.
		result := make([]byte, max(len(a), len(b)))
		copy(result, a)

		for i := range b {
			if b[i] > result[i] {
				result[i] = b[i]
			}
		}

		r.Scalar.Value = &pb.DataEffect_Raw{Raw: result}
	}
}

func reduceKeyed(r *pb.ReducedEffect, e *pb.Effect, d *pb.DataEffect) {
	if lexicalOrder(d) {
		reduceLexical(r, e, d)

		return
	}

	if r.GetMerge() == pb.MergeRule_LEXICAL {
		r.NetAdds = make(map[string]*pb.ReducedElement, len(r.GetOrderedElements()))
		for _, el := range r.GetOrderedElements() {
			r.NetAdds[string(el.GetData().GetId())] = el
		}

		r.OrderedElements = nil
		r.Merge = d.GetMerge()
	}

	if r.NetAdds == nil {
		r.NetAdds = make(map[string]*pb.ReducedElement)
	}

	if r.NetRemoves == nil {
		r.NetRemoves = make(map[string]bool)
	}

	key := string(d.GetId())

	if d.GetOp() == pb.EffectOp_REMOVE_OP {
		if _, inAdds := r.GetNetAdds()[key]; inAdds {
			delete(r.GetNetAdds(), key)
		} else {
			r.NetRemoves[key] = true
		}

		return
	}

	// INSERT
	existing, exists := r.GetNetAdds()[key]
	if !exists {
		r.NetAdds[key] = elementFromData(e, d)
		delete(r.GetNetRemoves(), key)

		return
	}

	r.NetAdds[key] = reduceElement(existing, e, d)
}

// reduceElement applies scalar value semantics without changing collection
// membership or ordering. Snapshot elements and effect payloads are shared, so
// reduceScalar must receive a private DataEffect before it accumulates a value.
func reduceElement(existing *pb.ReducedElement, e *pb.Effect, d *pb.DataEffect) *pb.ReducedElement {
	if d.GetMerge() == pb.MergeRule_LATCH {
		return existing
	}

	value := &pb.ReducedEffect{
		Scalar:    cloneData(existing.GetData()),
		Merge:     existing.GetData().GetMerge(),
		ExpiresAt: existing.GetExpiresAt(),
	}
	// Previous lexical snapshots encoded the ordering rule in each value.
	if d.GetLexicalOrder() && value.GetMerge() == pb.MergeRule_LEXICAL {
		value.Merge = pb.MergeRule_LAST_WRITE_WINS
		value.Scalar.Merge = pb.MergeRule_LAST_WRITE_WINS
	}

	reduceScalar(value, e, d)

	result := &pb.ReducedElement{
		Data:           value.GetScalar(),
		Hlc:            existing.GetHlc(),
		NodeId:         existing.GetNodeId(),
		ForkChoiceHash: existing.GetForkChoiceHash(),
		ExpiresAt:      value.GetExpiresAt(),
	}
	if d.GetMerge() == pb.MergeRule_LAST_WRITE_WINS {
		result.Hlc = e.GetHlc()
		result.NodeId = e.GetNodeId()
		result.ForkChoiceHash = e.GetForkChoiceHash()
	}

	return result
}

// --- Ordered reduction ---

// Both lexical collection kinds store their live elements in one sorted slice.
func reduceLexical(r *pb.ReducedEffect, e *pb.Effect, d *pb.DataEffect) {
	id := string(d.GetId())
	// A lexical partition uses element IDs as both identity and sort key.
	// Positional lists retain their independent placement semantics.
	if len(r.GetNetAdds()) > 0 {
		r.OrderedElements = r.LexicalElements()
		r.NetAdds = nil
	} else if r.GetMerge() != pb.MergeRule_LEXICAL {
		slices.SortStableFunc(r.GetOrderedElements(), func(a, b *pb.ReducedElement) int {
			return bytes.Compare(a.GetData().GetId(), b.GetData().GetId())
		})
		r.OrderedElements = slices.CompactFunc(r.GetOrderedElements(), func(a, b *pb.ReducedElement) bool {
			return bytes.Equal(a.GetData().GetId(), b.GetData().GetId())
		})
	}

	r.Merge = pb.MergeRule_LEXICAL

	i, found := pb.SearchElementID(r.GetOrderedElements(), d.GetId())
	if d.GetOp() == pb.EffectOp_REMOVE_OP {
		if found {
			r.OrderedElements = slices.Delete(r.GetOrderedElements(), i, i+1)
		} else {
			if r.NetRemoves == nil {
				r.NetRemoves = make(map[string]bool)
			}

			r.NetRemoves[id] = true
		}
	} else {
		delete(r.GetNetRemoves(), id)

		if found && d.GetMerge() == pb.MergeRule_LATCH {
			return
		}

		elem := elementFromData(e, d)
		if d.GetMerge() == pb.MergeRule_LEXICAL && d.GetCollection() == pb.CollectionKind_KEYED {
			elem.Data.Merge = pb.MergeRule_LAST_WRITE_WINS
		}

		if found && d.GetLexicalOrder() && d.GetMerge() != pb.MergeRule_LATCH {
			elem = reduceElement(r.GetOrderedElements()[i], e, d)
		}

		if found {
			if d.GetCollection() == pb.CollectionKind_KEYED {
				elem.ExpiresAt = r.GetOrderedElements()[i].GetExpiresAt()
			}

			r.OrderedElements[i] = elem
		} else {
			r.OrderedElements = slices.Insert(r.GetOrderedElements(), i, elem)
		}
	}
}

func reduceOrdered(r *pb.ReducedEffect, e *pb.Effect, d *pb.DataEffect) {
	if lexicalOrder(d) {
		reduceLexical(r, e, d)

		return
	}

	if r.NetRemoves == nil {
		r.NetRemoves = make(map[string]bool)
	}

	id := string(d.GetId())
	if r.GetMerge() == pb.MergeRule_LEXICAL {
		r.Merge = d.GetMerge()
	}

	if d.GetOp() == pb.EffectOp_REMOVE_OP {
		idx := findOrderedByID(r.GetOrderedElements(), d.GetId())
		if idx >= 0 {
			r.OrderedElements = slices.Delete(r.GetOrderedElements(), idx, idx+1)
		} else {
			// Element from before this branch — track for merge
			r.NetRemoves[id] = true
		}

		return
	}

	elem := elementFromData(e, d)

	switch d.GetPlacement() {
	case pb.Placement_PLACE_HEAD:
		r.OrderedElements = slices.Insert(r.GetOrderedElements(), 0, elem)

	case pb.Placement_PLACE_TAIL, pb.Placement_PLACE_NONE:
		r.OrderedElements = append(r.OrderedElements, elem)

	case pb.Placement_PLACE_BEFORE:
		idx := findOrderedByID(r.GetOrderedElements(), d.GetReference())
		if idx >= 0 {
			r.OrderedElements = slices.Insert(r.GetOrderedElements(), idx, elem)
		} else {
			// Reference not found, treat as head (conservative)
			r.OrderedElements = slices.Insert(r.GetOrderedElements(), 0, elem)
		}

	case pb.Placement_PLACE_AFTER:
		idx := findOrderedByID(r.GetOrderedElements(), d.GetReference())
		if idx >= 0 {
			r.OrderedElements = slices.Insert(r.GetOrderedElements(), idx+1, elem)
		} else {
			// Reference not found, treat as tail (conservative)
			r.OrderedElements = append(r.OrderedElements, elem)
		}

	case pb.Placement_PLACE_SELF:
		// Update existing element in place (LSET)
		idx := findOrderedByID(r.GetOrderedElements(), d.GetId())
		if idx >= 0 {
			r.OrderedElements[idx] = reduceElement(r.GetOrderedElements()[idx], e, d)
		}
	}
}

func findOrderedByID(elements []*pb.ReducedElement, id []byte) int {
	for i, elem := range elements {
		if bytes.Equal(elem.GetData().GetId(), id) {
			return i
		}
	}

	return -1
}

// --- Helpers ---

func isCommutative(m pb.MergeRule) bool {
	switch m {
	case pb.MergeRule_ADDITIVE_INT, pb.MergeRule_ADDITIVE_FLOAT, pb.MergeRule_MAX_INT, pb.MergeRule_MAX_BYTES:
		return true
	case pb.MergeRule_LAST_WRITE_WINS, pb.MergeRule_FIRST_WRITE_WINS, pb.MergeRule_LEXICAL, pb.MergeRule_LATCH:
		// Lexical writes to the same entry can depend on their order.
		return false
	default:
		return false
	}
}

// cloneReduced creates a copy of a ReducedEffect with independent mutable
// sub-structures (Scalar, maps, slices). ReducedElement pointers within
// maps/slices are shared — callers must replace (not mutate) elements
// during reduction to avoid corrupting cached snapshots.
func cloneReduced(r *pb.ReducedEffect) *pb.ReducedEffect {
	c := cloneReducedFlat(r)
	if c == nil {
		return nil
	}

	if r.Partitions != nil {
		c.Partitions = make(map[string]*pb.ReducedEffect, len(r.GetPartitions()))
		for k, v := range r.GetPartitions() {
			c.Partitions[k] = cloneReduced(v)
		}
	}

	return c
}

// cloneReducedFlat clones a ReducedEffect's own (root) state — scalar fields,
// Scalar, and the NetAdds/NetRemoves/OrderedElements collections — WITHOUT
// recursing into nested partitions. reduceFlat uses this: it only reduces a
// single partition's flat state, and the root reduction wants partitions
// excluded (reducePartitioned reattaches them). cloneReduced builds on it.
func cloneReducedFlat(r *pb.ReducedEffect) *pb.ReducedEffect {
	if r == nil {
		return nil
	}

	c := &pb.ReducedEffect{
		Op:                  r.GetOp(),
		Merge:               r.GetMerge(),
		Collection:          r.GetCollection(),
		Hlc:                 r.GetHlc(),
		NodeId:              r.GetNodeId(),
		Commutative:         r.GetCommutative(),
		TypeTag:             r.GetTypeTag(),
		ExpiresAt:           r.GetExpiresAt(),
		SerializationLeader: r.SerializationLeader,
		ForkChoiceHash:      r.GetForkChoiceHash(),
	}
	if r.GetScalar() != nil {
		c.Scalar = cloneData(r.GetScalar())
	}

	if r.NetAdds != nil {
		c.NetAdds = make(map[string]*pb.ReducedElement, len(r.GetNetAdds()))
		maps.Copy(c.GetNetAdds(), r.GetNetAdds())
	}

	if r.NetRemoves != nil {
		c.NetRemoves = make(map[string]bool, len(r.GetNetRemoves()))
		maps.Copy(c.GetNetRemoves(), r.GetNetRemoves())
	}

	if r.OrderedElements != nil {
		c.OrderedElements = make([]*pb.ReducedElement, len(r.GetOrderedElements()))
		copy(c.GetOrderedElements(), r.GetOrderedElements())
	}
	// Subscribers is intentionally NOT cloned: it is not part of the read/data
	// reduction pipeline. A snapshot's State.Subscribers is read directly from
	// the cached effect at bootstrap; copying it on every read was the O(N)
	// per-read cost this refactor removes.
	return c
}

// cloneData creates a shallow copy of a DataEffect, sharing byte slices.
func cloneData(d *pb.DataEffect) *pb.DataEffect {
	result := &pb.DataEffect{
		Op:           d.GetOp(),
		Merge:        d.GetMerge(),
		LexicalOrder: d.GetLexicalOrder(),
		Collection:   d.GetCollection(),
		Placement:    d.GetPlacement(),
		Reference:    d.GetReference(),
		Id:           d.GetId(),
	}
	switch v := d.GetValue().(type) {
	case *pb.DataEffect_Raw:
		result.Value = &pb.DataEffect_Raw{Raw: v.Raw}
	case *pb.DataEffect_IntVal:
		result.Value = &pb.DataEffect_IntVal{IntVal: v.IntVal}
	case *pb.DataEffect_FloatVal:
		result.Value = &pb.DataEffect_FloatVal{FloatVal: v.FloatVal}
	case *pb.DataEffect_Compressed:
		// The CompressedValue is immutable once built; share it like the
		// byte slices above.
		result.Value = &pb.DataEffect_Compressed{Compressed: v.Compressed}
	case *pb.DataEffect_Child:
		result.Value = &pb.DataEffect_Child{Child: v.Child}
	}

	return result
}

func elementFromData(e *pb.Effect, d *pb.DataEffect) *pb.ReducedElement {
	return &pb.ReducedElement{
		Data:           cloneData(d),
		Hlc:            e.GetHlc(),
		NodeId:         e.GetNodeId(),
		ForkChoiceHash: e.GetForkChoiceHash(),
	}
}

// scalarIntBase returns d's value as an additive integer base: the typed
// IntVal arm when present, otherwise the parsed byte value (absent or
// unparsable reads as zero — deterministic on every observer).
func scalarIntBase(d *pb.DataEffect) int64 {
	if _, ok := d.GetValue().(*pb.DataEffect_IntVal); ok {
		return d.GetIntVal()
	}

	return rawToInt(d.Decompress())
}

// scalarFloatBase is scalarIntBase for float bases.
func scalarFloatBase(d *pb.DataEffect) float64 {
	if _, ok := d.GetValue().(*pb.DataEffect_FloatVal); ok {
		return d.GetFloatVal()
	}

	return rawToFloat(d.Decompress())
}

func rawToInt(b []byte) int64 {
	if len(b) == 0 {
		return 0
	}

	v, _ := parseInt(b)

	return v
}

func rawToFloat(b []byte) float64 {
	if len(b) == 0 {
		return 0
	}

	v, _ := parseFloat(b)

	return v
}
