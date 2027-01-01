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
	"sync/atomic"
	"unsafe"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/memsize"
)

// A vertex can be shared by multiple projections of the same bind.
type vertex struct {
	eff            *pb.Effect
	bindKeys       map[string]*pb.TransactionalBindEffect_KeyBind
	size           int64
	root, explored atomic.Bool
	temporal       atomic.Uint32
	proof          map[Tip]*pb.Effect
}

// immutableKeyString borrows an engine-owned address. The string keeps
// the bytes alive after eviction. Never use on mutable or pooled input.
func immutableKeyString(key []byte) string {
	return unsafe.String(unsafe.SliceData(key), len(key))
}

func bindKeyString(kb *pb.TransactionalBindEffect_KeyBind) string {
	return immutableKeyString(kb.GetKey())
}

// Build before publication so readers need only the resident vertex.
func newVertex(eff *pb.Effect) *vertex {
	v := &vertex{eff: eff}

	keys := eff.GetTxnBind().GetKeys()
	if len(keys) == 0 {
		return v
	}

	v.bindKeys = make(map[string]*pb.TransactionalBindEffect_KeyBind, len(keys))

	v.size += memsize.Map(len(keys), int64(unsafe.Sizeof("")+unsafe.Sizeof(keys[0])))
	for _, kb := range keys {
		v.bindKeys[bindKeyString(kb)] = kb
	}

	return v
}

// A missing dependency remains a nil effect throughout reconstruction.
func (v *vertex) Effect() *pb.Effect {
	if v == nil {
		return nil
	}

	return v.eff
}

func (v *vertex) HasAddress(key string) bool {
	if v.eff.GetTxnBind() != nil {
		_, ok := v.bindKeys[key]

		return ok
	}

	return string(v.eff.GetIKey()) == key
}

func (v *vertex) Root() bool     { return v.root.Load() }
func (v *vertex) MarkRoot() bool { return !v.root.Swap(true) }

func (v *vertex) Bind(key string) *pb.TransactionalBindEffect_KeyBind {
	return v.bindKeys[key]
}

func (v *vertex) sharedSnapshot() bool {
	return v.eff.GetTxnId() == "" && v.eff.GetSnapshot().GetState() != nil
}

func (v *vertex) BindCount() int { return len(v.bindKeys) }

func (v *vertex) Explored() bool { return v.explored.Load() }

func (v *vertex) MarkExplored() { v.explored.Store(true) }

func (v *vertex) Temporal() uint32 { return v.temporal.Load() }

func (v *vertex) MarkTemporal(bits uint32) { v.temporal.Or(bits) }

// Vertices belong to the operation that builds them until publication.
func (e *Engine) makeVertex(t Tip, eff *pb.Effect) (*vertex, error) {
	v := newVertex(eff)
	if eff.GetSnapshot().GetEvidence() != nil || len(eff.GetEvidencePackage()) != 0 {
		if err := e.resolveProof(t, v); err != nil {
			return nil, err
		}
	}

	v.size += memsize.Alloc(int64(unsafe.Sizeof(*v))) + eff.EstimatedResidentBytes()

	return v, nil
}
