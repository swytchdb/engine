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
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/puzpuzpuz/xsync/v4"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/memsize"
)

// A vertex belongs to the engine DAG.
type vertex struct {
	eff            *pb.Effect
	bindKeys       map[string]*pb.TransactionalBindEffect_KeyBind
	size           int64
	root, explored atomic.Bool
	temporal       atomic.Uint32
	proof          map[Tip]*pb.Effect

	// Only accessed within the tip index's Compute. Identity distinguishes
	// a detached DAG from a later admission of the same key.
	owner       *keyAdmission
	projections map[string]*keyAdmission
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

// History indexes the live DAG and in-flight records for local traversal.
// A storage hit alone never establishes frontier membership.
type History struct {
	proofs sync.Map // legacy snapshot tip -> immutable proof DAG

	engine *Engine

	nodes                                   *xsync.Map[Tip, *vertex]
	admissionShards                         [64]admissionShard
	evictionEpoch, coldEvictions, reclaimed atomic.Uint64
	vertexBytes                             atomic.Int64
	hits, misses                            lookupCounter
}

func newHistory() *History {
	return &History{nodes: xsync.NewMap[Tip, *vertex]()}
}

// AddressOf resolves a reference-only message using the live graph.
// Without a known address it cannot be routed to storage.
func (p *History) AddressOf(t Tip) string {
	return string(p.vertex(t).Effect().GetIKey())
}

// GetEffect requests an immutable record. The result says nothing about
// whether this DAG contains the tip or any of its dependencies.
func (p *History) GetEffect(key string, t Tip) *pb.Effect {
	if p.engine == nil {
		return p.seed(t)
	}

	return Hooks.ApplyGetEffects(p.engine, key, false, t)[t]
}

func (p *History) localEffect(key string, t Tip) *pb.Effect {
	if p.engine == nil {
		return p.seed(t)
	}
	return Hooks.ApplyGetEffects(p.engine, key, true, t)[t]
}

// seed supplies the filter with records the DAG already holds, including
// legacy proof members that are not themselves frontier vertices.
func (p *History) seed(t Tip) *pb.Effect {
	if v := p.vertex(t); v != nil {
		return v.eff
	}

	var eff *pb.Effect

	p.proofs.Range(func(_, owner any) bool {
		eff = owner.(*vertex).proof[t]
		return eff == nil
	})

	return eff
}

// vertex checks the local working graph. Only use it for graph state.
func (p *History) vertex(t Tip) *vertex {
	v, ok := p.nodes.Load(t)
	if ok {
		p.hits.Add(1)
	} else {
		p.misses.Add(1)
	}

	return v
}

// Contains reports whether the working graph has a vertex for t.
func (p *History) Contains(t Tip) bool { return p.vertex(t) != nil }

func (p *History) Range(f func(Tip, *vertex) bool) { p.nodes.Range(f) }

func (p *History) EntryCount() int { return p.nodes.Size() }

func (p *History) Stats() (uint64, uint64, uint64) {
	return p.hits.Load(), p.misses.Load(), p.reclaimed.Load()
}

func (p *History) RecordColdEviction() { p.coldEvictions.Add(1) }

func (p *History) ColdEvictions() uint64 { return p.coldEvictions.Load() }

func (p *History) Reclaimed() uint64 { return p.reclaimed.Load() }

func (p *History) EvictionEpoch() uint64 { return p.evictionEpoch.Load() }

func (p *History) ResidentBytes() int64 { return p.vertexBytes.Load() }

func (p *History) Bytes() int64 { return p.ResidentBytes() + int64(unsafe.Sizeof(*p)) }

func (p *History) Put(t Tip, eff *pb.Effect) error { return p.put(t, eff, true, nil) }

func (p *History) PutSized(t Tip, eff *pb.Effect, _ int) error { return p.Put(t, eff) }

func (p *History) PutSizedCache(t Tip, eff *pb.Effect, _ int) error { return p.put(t, eff, false, nil) }

func (p *History) put(t Tip, eff *pb.Effect, publish bool, serves func([]byte) bool) error {
	v, err := p.stage(t, eff)
	if err != nil {
		return err
	}

	if publish {
		if len(v.bindKeys) == 0 {
			if serves == nil || serves(eff.GetIKey()) {
				p.attach(immutableKeyString(eff.GetIKey()), t, v)
			}
		} else {
			for key, b := range v.bindKeys {
				if serves == nil || serves(b.GetKey()) {
					p.attach(key, t, v)
				}
			}
		}
	}

	return nil
}

func (p *History) stage(t Tip, eff *pb.Effect) (*vertex, error) {
	if v, ok := p.nodes.Load(t); ok {
		return v, nil
	}

	v := newVertex(eff)
	if eff.GetSnapshot().GetEvidence() != nil || len(eff.GetEvidencePackage()) != 0 {
		if err := p.resolveProof(t, v); err != nil {
			return nil, err
		}

		eff = v.eff
	}

	v.size += memsize.Alloc(int64(unsafe.Sizeof(*v))) + 96 + eff.EstimatedResidentBytes()

	actual, loaded := p.nodes.LoadOrStore(t, v)
	if !loaded {
		p.vertexBytes.Add(v.size)

		if v.proof != nil {
			p.proofs.Store(t, v)
		}

	}

	return actual, nil
}

// Remove only the projection belonging to this generation of the key.
// An eviction batch can drain after another writer has reinstalled the tip.
func (p *History) unlink(t Tip, key string, a *keyAdmission) *vertex {
	var removed *vertex

	p.nodes.Compute(t, func(v *vertex, ok bool) (*vertex, xsync.ComputeOp) {
		if !ok {
			return nil, xsync.CancelOp
		}

		if a != nil {
			if len(v.bindKeys) == 0 {
				if v.owner != a {
					return v, xsync.CancelOp
				}

				v.owner = nil
			} else {
				if v.projections[key] != a {
					return v, xsync.CancelOp
				}

				delete(v.projections, key)
			}
		}

		if v.owner != nil || len(v.projections) > 0 {
			return v, xsync.CancelOp
		}

		removed = v

		return nil, xsync.DeleteOp
	})

	if removed != nil {
		p.vertexBytes.Add(-removed.size)

		if removed.proof != nil {
			p.proofs.CompareAndDelete(t, removed)
		}

		p.reclaimed.Add(1)
	}

	return removed
}

// An abandoned local mutation can be forgotten immediately. A completed
// acquisition may still be useful in the provider after the walk ends.
func (p *History) discardStaged(t Tip) { p.unlink(t, "", nil) }

func (p *History) discardBatch(ids []Tip) {
	for _, t := range ids {
		p.discardStaged(t)
	}
}
