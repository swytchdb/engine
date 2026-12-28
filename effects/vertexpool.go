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
	"unsafe"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/modules/vertexpool"
)

type (
	vertex       = vertexpool.Vertex
	keyAdmission = vertexpool.Admission
)

// VertexPool connects the resident store to engine ancestry walks and wire evidence.
type VertexPool struct {
	*vertexpool.Pool

	loadGraph func(string) error
}

func newVertexPool() *VertexPool { return &VertexPool{Pool: vertexpool.New()} }

func (p *VertexPool) Bytes() int64 { return p.Pool.Bytes() + int64(unsafe.Sizeof(*p)) }

func newVertex(eff *pb.Effect) *vertex { return vertexpool.NewVertex(eff) }

func (e *Engine) detachAdmission(key string) (*keyAdmission, bool) {
	return e.effectCache.DetachAdmission(key, e.dropSubscription)
}

// immutableKeyString borrows an engine-owned address. The string keeps
// the bytes alive after eviction. Never use on mutable or pooled input.
func immutableKeyString(key []byte) string {
	return unsafe.String(unsafe.SliceData(key), len(key))
}

func bindKeyString(kb *pb.TransactionalBindEffect_KeyBind) string {
	return immutableKeyString(kb.GetKey())
}

// Put stores an effect whose internal address has already been normalized.
// The caller is responsible for establishing this invariant before insertion.
//
// A re-Put of an already-resident tip keeps the existing vertex so its
// accumulated refcount survives: effects are immutable (a Tip is written once),
// so the payload and byte cost are identical. Replacing the vertex would reset
// refs to 0, letting reclaimUnreferenced free an effect the index still holds
// as a frontier tip — a premature free surfacing as a missing read. The
// resident fast-path reuses the known size on a re-delivery while still taking
// any missing creation ownership.
func (p *VertexPool) Put(tip Tip, eff *pb.Effect) error {
	return p.put(tip, eff, true, nil)
}

// PutSized preserves the serialized-length ingestion API. Owned allocations,
// rather than wire length, determine the memory charge.
//
// A new vertex is born with its creation refcount equal to the number of tipsets
// it occupies — its "walkable from a tipset" references, one per reaching tip.
// An ordinary effect is the tip of its single key, so it starts at 1; a bind
// commits a whole keyset and is the tip of each key, so it starts at len(Keys).
// This pins the vertex (interior chain nodes included, local or backfilled from a
// peer) until each occupying admission releases its creation reference. The count is stored before the
// vertex is published via LoadOrStore, so reclaimUnreferenced never observes a
// fresh vertex at 0 (a birth-race free). Read adoption layers further refs on top
// in publishSubdag.
//
// Re-putting adds only missing key ownership, even if an adoption pin already
// holds the vertex. Creation ownership is tracked separately from total refs.
func (p *VertexPool) PutSized(tip Tip, eff *pb.Effect, _ int) error {
	return p.put(tip, eff, true, nil)
}

// put publishes and accounts for a resident effect with complete trie addresses.
// Creation references are initialized before a vertex is published.
func (p *VertexPool) put(tip Tip, eff *pb.Effect, takeOwnership bool, owns func([]byte) bool) error {
	return p.putWithPin(tip, eff, takeOwnership, owns, false)
}

// pin reserves an independent reference before a new vertex is visible. Proof
// package installation uses it to protect cache-only records until their owner
// has acquired its references, even with reclamation running concurrently.
func (p *VertexPool) putWithPin(tip Tip, eff *pb.Effect, takeOwnership bool, owns func([]byte) bool, pin bool) error {
	if len(eff.GetEvidencePackage()) != 0 {
		clean, release, err := p.installEvidencePackage(tip, eff)
		if err != nil {
			return err
		}
		defer release()

		eff = clean
	}

	return p.Store(tip, eff, takeOwnership, owns, pin)
}

// PutSizedCache stores a fetched effect on a key we do NOT serve as a reclaimable
// cache entry: refs start at 0, so it carries no creation ref and reclaim frees
// it the moment no subdag adopts it. These are cross-key bind adjudication
// fetches (and remote effects on unsubscribed keys): a read that walks them
// holds them via the reconstruct dag for its duration, and they are refetchable
// from a peer, so they must not pin memory the way an owned effect's creation
// ref does. An already-resident owned tip is kept (LoadOrStore), never
// downgraded. protoLen semantics match PutSized.
//
// A freshly-stored entry is born at refs==0 and will never see a refs→0
// transition unless first adopted (publishSubdag) and then dropped, so it is
// enqueued as a reclaim candidate at birth — without this an un-adopted cache
// fetch would never be reclaimed (there is no full-map scan to catch it).
func (p *VertexPool) PutSizedCache(tip Tip, eff *pb.Effect, _ int) error {
	return p.put(tip, eff, false, nil)
}
