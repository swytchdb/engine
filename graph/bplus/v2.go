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

package bplus

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph"
	"github.com/swytchdb/engine/graph/bplus/internal/pagev2"
	"github.com/swytchdb/engine/keytrie"
)

const AlgorithmV2 = "bplus/v2"

// OpenV2 opens a lexical tree at a complete descriptor address.
func OpenV2(key string) *Tree {
	return &Tree{key: key, v2: true}
}

// CreateV2 queues the descriptor of a new lexical graph tree.
func CreateV2(c *effects.Context, key string, opts Options) (tree *Tree, err error) {
	opts, err = opts.Normalized()
	if err != nil {
		return nil, err
	}

	c.BeginTx()
	sp := c.TakeSavepoint()

	defer func() {
		if err != nil {
			c.RestoreSavepoint(sp)
		}
	}()

	state, _, err := c.GetSnapshotInternal(key)
	if err != nil {
		return nil, err
	}

	if state != nil {
		return nil, ErrExists
	}

	g := graph.CreateGraph(key, AlgorithmV2)
	if err = g.Flush(c); err != nil {
		return nil, err
	}

	eff := addressed(key)
	eff.Virtual = []byte(optionsPartition)

	eff.Kind = &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Value: &pb.DataEffect_IntVal{IntVal: int64(opts.MaxKeys)}}}
	if err = c.Emit(eff); err != nil {
		return nil, err
	}

	return OpenV2(key), nil
}

func (t *Tree) descriptorV2(c *effects.Context, state *pb.ReducedEffect, tips []effects.Tip) (*operation, *pb.ReducedEffect, error) {
	if state.GetTypeTag() != pb.ValueType_TYPE_GRAPH || string(state.GetNetAdds()[pb.GraphAlgorithmKey].GetData().Decompress()) != AlgorithmV2 {
		return nil, nil, fmt.Errorf("%w: incompatible descriptor", ErrCorrupt)
	}

	opts := Options{MaxKeys: int(state.GetPartitions()[optionsPartition].GetScalar().GetIntVal())}
	if _, err := opts.Normalized(); err != nil || opts.MaxKeys == 0 {
		return nil, nil, ErrCorrupt
	}

	g, err := graph.GraphFromSnapshot(t.key, state, tips)
	if err != nil {
		return nil, nil, err
	}

	o := &operation{tree: t, ctx: c, opts: opts, graph: g, descriptorTips: tips, nodes: map[string]*node{}}

	return o, state, nil
}

func (o *operation) loadV2(n *node) error {
	builder, err := o.graph.GetNodeForPredicate(n.address, o.ctx, pagev2.PageType)
	if err != nil {
		return err
	}

	n.builder = builder
	n.tips = builder.Tips()
	n.region, _ = builder.Region(RegionLabel)
	p := builder.Value()

	n.Leaf, n.Parent, n.Prev, n.Next, n.Splits = p.Leaf(), string(p.Parent()), string(p.Prev()), string(p.Next()), uint64(p.Splits())
	if !n.Leaf {
		n.Children = []string{string(p.FirstChild())}
	}

	if n.region == "" || o.tree.Address(n.region) != n.address {
		return fmt.Errorf("%w: page lineage", ErrCorrupt)
	}

	// Routing alone observes no values. Leaf predicates include structural
	// changes, and emitV2 explicitly protects pages modified by rebalancing.
	return nil
}

// Evidence columns on a page are the entry ID and operation class. A structural write invalidates every observation on that page.
const (
	entryUpdate = iota
	entryInsert
	entryDelete
	structure
)

func addressed(addr string) *pb.Effect {
	address := []byte(addr)

	return &pb.Effect{Key: keytrie.WireKeyBytes(address), IKey: address}
}

func integer(v int) *pb.TypedValue { return &pb.TypedValue{Kind: pb.TypedValue_INT, IntVal: int64(v)} }
func blob(v []byte) *pb.TypedValue { return &pb.TypedValue{Kind: pb.TypedValue_BLOB, BlobVal: v} }
func cmp(col uint32, op pb.PredicateCmpOp, v *pb.TypedValue) *pb.Predicate {
	return &pb.Predicate{Kind: pb.Predicate_CMP, Col: col, Op: op, Literal: v}
}
func keyCmp(op pb.PredicateCmpOp, key []byte) *pb.Predicate { return cmp(0, op, blob(key)) }
func class(kind int) *pb.Predicate                          { return cmp(1, pb.PredicateCmpOp_CMP_EQ, integer(kind)) }

func allRows() *pb.Predicate { return &pb.Predicate{Kind: pb.Predicate_BOOL, BoolVal: true} }

func group(kind pb.Predicate_Kind, p ...*pb.Predicate) *pb.Predicate {
	return &pb.Predicate{Kind: kind, Children: p}
}

func (o *operation) observe(addr string, tips []effects.Tip, p *pb.Predicate) error {
	e := addressed(addr)
	e.Kind = &pb.Effect_Observation{Observation: &pb.ObservationEffect{Predicate: group(pb.Predicate_OR, class(structure), p)}}

	return o.ctx.Emit(e, tips)
}

func (o *operation) write(addr string, key []byte, kind int) error {
	e := addressed(addr)

	rw := pb.RowWriteEffect_UPDATE

	switch kind {
	case entryInsert:
		rw = pb.RowWriteEffect_INSERT
	case entryDelete:
		rw = pb.RowWriteEffect_DELETE
	}

	e.Kind = &pb.Effect_RowWrite{RowWrite: &pb.RowWriteEffect{Kind: rw, Pk: key, Columns: []*pb.TypedValue{blob(key), integer(kind)}}}

	return o.ctx.Emit(e)
}

func (o *operation) structural(addr string, tips []effects.Tip) error {
	if err := o.observe(addr, tips, allRows()); err != nil {
		return err
	}

	return o.write(addr, nil, structure)
}

// readPage loads routing metadata. Structural writers use load to materialize
// the mutable page arrays only when they need to split, borrow, or merge.
func (o *operation) readPage(address string) (*node, error) {
	if o.graph == nil {
		return o.load(address)
	}

	n := &node{address: address}
	if err := o.loadV2(n); err != nil {
		return nil, err
	}

	return n, nil
}

func (o *operation) scanV2Leaf(n *node, lo, hi []byte, limit int, result []Entry) ([]Entry, bool, error) {
	stop := false

	for c := n.builder.Value().Entries().SeekGE(string(lo)); c.Valid(); c.Next() {
		key := c.Key()
		if hi != nil && key >= string(hi) {
			stop = true

			break
		}

		result = append(result, Entry{[]byte(key), c.Value()})
		if limit > 0 && len(result) == limit {
			stop = true

			break
		}
	}

	if !o.ctx.TxnOpts().HasReadObservations() {
		return result, stop, nil
	}

	var conditions []*pb.Predicate
	if lo != nil {
		conditions = append(conditions, keyCmp(pb.PredicateCmpOp_CMP_GE, lo))
	}

	if hi != nil {
		conditions = append(conditions, keyCmp(pb.PredicateCmpOp_CMP_LT, hi))
	}

	if limit > 0 && len(result) == limit {
		conditions = append(conditions, keyCmp(pb.PredicateCmpOp_CMP_LE, result[len(result)-1].Key))
	}

	return result, stop, o.observe(n.address, n.tips, group(pb.Predicate_AND, conditions...))
}

func (o *operation) emitV2() error {
	var dirty []*node
	for _, n := range o.nodes {
		if n.dirty {
			dirty = append(dirty, n)
		}
	}

	slices.SortFunc(dirty, func(a, b *node) int { return strings.Compare(a.address, b.address) })

	for _, n := range dirty {
		if n.fresh && n.deleted {
			continue
		}

		if err := o.structural(n.address, n.tips); err != nil {
			return err
		}

		if n.fresh {
			n.builder = o.graph.CreateNode(n.address, pagev2.NewPage())
			n.builder.SetRegion(RegionLabel, n.region)
		}

		if n.deleted {
			n.builder.Delete()

			continue
		}

		p := n.builder.Value()
		p.SetLeaf(n.Leaf).SetParent([]byte(n.Parent)).SetPrev([]byte(n.Prev)).SetNext([]byte(n.Next)).SetSplits(int64(n.Splits))

		var first []byte
		if !n.Leaf {
			first = []byte(n.Children[0])
		}

		p.SetFirstChild(first)
		o.rebuildEntries(n, p)
	}

	return o.graph.Flush(o.ctx)
}

// Transfer entries whose IDs or payloads changed during structural maintenance.
func (o *operation) rebuildEntries(n *node, p *pagev2.Page) {
	entries := p.Entries()
	prior := entries.SeekGE("")

	for i, key := range n.Keys {
		k := string(key)
		for prior.Valid() && prior.Key() < k {
			entries.Remove(prior.Key())
			prior.Next()
		}

		var value []byte
		if n.Leaf {
			value = n.Values[i]
		} else {
			value = []byte(n.Children[i+1])
		}

		if prior.Valid() && prior.Key() == k {
			equal := bytes.Equal(prior.Value(), value)
			prior.Next()

			if equal {
				continue
			}
		}

		entries.Set(k, value)
	}

	for ; prior.Valid(); prior.Next() {
		entries.Remove(prior.Key())
	}
}

// editLeaf changes one entry within its existing routing interval.
func (o *operation) editLeaf(n *node, key, value []byte, kind int) error {
	p := n.builder.Value()

	pred := keyCmp(pb.PredicateCmpOp_CMP_EQ, key)
	if kind == entryDelete {
		p.Entries().Remove(string(key))
	} else {
		p.Entries().Set(string(key), value)
	}

	if err := o.observe(n.address, n.tips, pred); err != nil {
		return err
	}

	if err := o.write(n.address, key, kind); err != nil {
		return err
	}

	return o.graph.Flush(o.ctx)
}
