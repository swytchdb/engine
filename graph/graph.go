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

package graph

import (
	"errors"
	"fmt"
	"iter"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// ErrAlreadyExists reports an existing value where graph creation requires absence.
// CreateGraph itself does not perform an existence check.
var ErrAlreadyExists = errors.New("already exists")

// Direction selects one of a node's independent ordered relationship lists.
type Direction int

const (
	Left Direction = iota
	Right
	Up
	Down
)

// Graph holds one observed descriptor and the node builders used by an operation.
// GetNode caches each address with its concrete value-builder type. CreateNode,
// GetNode, and relationship references accept complete addresses unchanged.
//
// Use descriptor and node observations from the same context/read view. The
// caller chooses transaction boundaries; Bind relates the objects read and
// mutated in that transaction. Relationship addresses are data, not causal
// dependencies.
//
// Flush transfers pending effects into a context; the caller owns Context.Flush,
// Abort, savepoints, and transaction boundaries. Builders and their aliases are
// consumed on emission, including errors. Reload the graph after publication or
// abort. Graph and its builders are not safe for concurrent use.
type Graph struct {
	description Descriptor
	pending     map[string]EmitsGraph
}

// CreateNode registers a typed value at the supplied complete address without
// reading storage or deriving another address. New nodes have an empty observed
// frontier. This method does not check whether the address already exists or
// merge an existing pending node. Reusing an address replaces its pending builder.
func (g *Graph) CreateNode[T Value](address string, value T) *Node[T] {
	n := (&Node[T]{address: Address(address), fields: &NodeFields[T]{}}).SetValue(value)

	if g.pending == nil {
		g.pending = make(map[string]EmitsGraph)
	}

	g.pending[address] = n

	return n
}

// Link appends a reference from from to to in dir. Each call creates a distinct
// slot, even for the same address. It changes only from, without a reciprocal
// reference. An invalid direction is a no-op. Both nodes
// should come from this Graph so the changed builder is included in Flush.
func (g *Graph) Link[T, U Value](from *Node[T], to *Node[U], dir Direction) {
	if links := from.links(dir); links != nil {
		links.Append(string(to.address))
	}
}

// Unlink removes every currently observed slot referring to to in from's dir
// list. Removals target slot IDs, leaving unobserved concurrent appends intact.
// It does not delete the target or change reciprocal links. An absent reference
// or invalid direction is a no-op. Use UnlinkAt to remove just one slot.
func (g *Graph) Unlink[T, U Value](from *Node[T], to *Node[U], dir Direction) {
	if links := from.links(dir); links != nil {
		addresses := links.Values()
		for i, addresse := range slices.Backward(addresses) {
			if addresse == string(to.address) {
				links.Remove(i)
			}
		}
	}
}

// UnlinkAt removes the slot at index in the current local relationship list.
// It captures the slot's ID, so later or concurrent appends are not removed.
// The target node and reciprocal links remain unchanged. An invalid direction
// is a no-op; an out-of-range index panics, matching ListField.Remove.
func (g *Graph) UnlinkAt[T Value](from *Node[T], dir Direction, index int) {
	if links := from.links(dir); links != nil {
		links.Remove(index)
	}
}

// AttachChild links from to to in Down. If reciprocal is true it also links to
// to from in Up. The caller chooses the transaction boundary for the two changes.
func (g *Graph) AttachChild[T, U Value](from *Node[T], to *Node[U], reciprocal bool) {
	g.Link(from, to, Down)

	if reciprocal {
		g.Link(to, from, Up)
	}
}

// DetachChild removes the observed Down references from from to to and Up
// references from to to from. Neither node is deleted. Missing references are
// no-ops; the caller chooses the publication boundary.
func (g *Graph) DetachChild[T, U Value](from *Node[T], to *Node[U]) {
	g.Unlink(from, to, Down)
	g.Unlink(to, from, Up)
}

// NeighborAddresses evaluates the selected list's snapshot and pending effects,
// returning addresses in live slot order, including duplicates, and their count.
// It never sorts, reconciles, or removes links. An invalid direction returns an
// empty sequence. No node is loaded or emitted, and the returned addresses are
// not added to causal dependencies.
func (g *Graph) NeighborAddresses[T Value](
	from *Node[T],
	direction Direction,
) (iter.Seq[string], int) {
	if links := from.links(direction); links != nil {
		addresses := links.Values()

		return slices.Values(addresses), len(addresses)
	}

	return func(yield func(string) bool) {}, 0
}

// GetNode returns the pending typed node at from, or reads its snapshot and tips
// from c and seeds its generated body using typ. A cached node of another concrete
// T returns an error without rereading storage. Read and type-factory errors propagate.
//
// The node retains the tips returned by this exact read. Value lazily binds
// the runtime implementation; a missing snapshot seeds an empty value without
// queuing effects. The observed absence tips are retained.
func (g *Graph) GetNode[T Value](from string, c *effects.Context, typ Type[T]) (*Node[T], error) {
	return g.getNode(from, c.GetSnapshotInternal, typ)
}

// GetNodeForPredicate loads a node whose caller certifies the read with
// explicit predicate evidence. See effects.Context.ReadForPredicate.
func (g *Graph) GetNodeForPredicate[T Value](from string, c *effects.Context, typ Type[T]) (*Node[T], error) {
	return g.getNode(from, c.ReadForPredicate, typ)
}

// GetNodeCausal reads a navigation node without adding it to the transaction.
func (g *Graph) GetNodeCausal[T Value](from string, c *effects.Context, typ Type[T]) (*Node[T], error) {
	return g.getNode(from, c.ReadCausalInternal, typ)
}

func (g *Graph) getNode[T Value](from string, read func(string) (*pb.ReducedEffect, []effects.Tip, error), typ Type[T]) (*Node[T], error) {
	if g.pending == nil {
		g.pending = make(map[string]EmitsGraph)
	}

	if n, ok := g.pending[from]; ok {
		typed, ok := n.(*Node[T])
		if !ok {
			return nil, fmt.Errorf(
				"node %q: incompatible type: have %T, requested %T",
				from, n, (*Node[T])(nil),
			)
		}

		return typed, nil
	}

	snap, tips, err := read(from)
	if err != nil {
		return nil, err
	}

	n, err := FromSnap(snap, tips, typ)
	if err != nil {
		return nil, err
	}

	n.address = Address(from)
	// track pending node
	g.pending[from] = n

	return n, nil
}

// GetNeighbors loads the selected neighbor addresses through GetNode using c and
// typ. Results follow live slot order, including duplicates. It stops at the first
// error; nodes loaded before that error remain in the pending cache.
func (g *Graph) GetNeighbors[T, U Value](from *Node[T], c *effects.Context, direction Direction, typ Type[U]) ([]*Node[U], error) {
	neighbors, s := g.NeighborAddresses(from, direction)

	nodes := make([]*Node[U], 0, s)

	for address := range neighbors {
		n, err := g.GetNode(address, c, typ)
		if err != nil {
			return nil, err
		}

		nodes = append(nodes, n)
	}

	return nodes, nil
}

// Flush emits the descriptor, then pending nodes, into c without flushing or
// committing c. Node iteration order is unspecified. Success clears the pending
// node map; failure retains it, but earlier effects may already be in c and their
// builders must be treated as consumed. Abort or restore a savepoint on failure.
func (g *Graph) Flush(c *effects.Context) error {
	err := g.description.Emit(g.description.Address(), c, g.description.getTips())
	if err != nil {
		return err
	}

	for _, node := range g.pending {
		err := node.EmitGraphNode(c)
		if err != nil {
			return err
		}
	}

	g.pending = nil

	return nil
}

// GetDescriptor returns the shared descriptor builder. Entry-point edits through
// it are included in the next Flush.
func (g *Graph) GetDescriptor() Descriptor {
	return g.description
}

// CreateGraph queues descriptor initialization at a complete opaque address.
// It does not read storage or check existence. Graph.Flush emits pending
// descriptor and node effects; the caller owns Context.Flush and Abort.
func CreateGraph(onKey string, algorithm string) *Graph {
	d := NewDescriptor(onKey, algorithm)

	return &Graph{
		description: d,
		pending:     nil,
	}
}

// GraphFromSnapshot borrows desc and tips from a descriptor read at the supplied
// address. The snapshot seeds builders; it is not emitted. Keep the snapshot and
// tips immutable and load nodes in the same context/read view.
func GraphFromSnapshot(key string, desc *pb.ReducedEffect, tips []effects.Tip) (*Graph, error) {
	d, err := DescriptorFromSnap(key, desc, tips)
	if err != nil {
		return nil, err
	}

	return &Graph{
		description: d,
		pending:     map[string]EmitsGraph{},
	}, nil
}

// GraphFromDescriptor wraps a shared descriptor builder with an empty pending
// node cache. It does not clone builders or establish a new read observation.
func GraphFromDescriptor(key Descriptor) *Graph {
	return &Graph{
		description: key,
		pending:     map[string]EmitsGraph{},
	}
}
