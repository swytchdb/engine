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
	"maps"
	"sync"
	"sync/atomic"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/memsize"
)

// A key's published DAG holds its vertices directly. The common single
// vertex case needs no map. A bind may occur in several independent DAGs.
type keyDAG struct {
	dagMembers

	mu        sync.Mutex
	writers   atomic.Int32
	snapshots int
	capacity  int
	bytes     int64
}

// A stream can retain these references when the leaf sheds its DAG. The
// shared map remains protected by the owning keyDAG's mutex.
type dagMembers struct {
	first  Tip
	node   *vertex
	more   map[Tip]*vertex
	proofs int
}

func (e *Engine) dagFor(key string) *keyDAG {
	if e == nil || e.index == nil {
		return nil
	}

	if ls := e.index.DataInternal(key); ls != nil {
		return &ls.dag
	}

	return nil
}

func (d *keyDAG) vertex(t Tip) *vertex {
	if d == nil {
		return nil
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	return d.vertexLocked(t)
}

func (d *dagMembers) vertexLocked(t Tip) *vertex {
	if d.node != nil && t == d.first {
		return d.node
	}

	return d.more[t]
}

func (e *Engine) vertex(key string, t Tip) *vertex {
	return e.lookupVertex(e.dagFor(key), t)
}

func (e *Engine) lookupVertex(d *keyDAG, t Tip) *vertex {
	v := d.vertex(t)
	if v == nil {
		e.misses.Add(1)
	} else {
		e.hits.Add(1)
	}

	return v
}

// Only legacy snapshots have private proof members. They can supply a
// record to the acquisition filter without adding it to this projection.
func (e *Engine) seed(key string, t Tip) *pb.Effect {
	return e.dagFor(key).seed(t)
}

func (d *keyDAG) seed(t Tip) *pb.Effect {
	if d == nil {
		return nil
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	return d.seedLocked(t)
}

func (d *dagMembers) seedLocked(t Tip) *pb.Effect {
	if v := d.vertexLocked(t); v != nil {
		return v.eff
	}

	if d.proofs == 0 {
		return nil
	}

	if d.node != nil && d.node.proof[t] != nil {
		return d.node.proof[t]
	}

	for _, v := range d.more {
		if eff := v.proof[t]; eff != nil {
			return eff
		}
	}

	return nil
}

// HasProjection checks membership in the canonical key's DAG without
// acquiring the effect from storage.
func (e *Engine) HasProjection(key string, t Tip) bool {
	return e.dagFor(key).vertex(t) != nil
}

func resizeOwnershipMap[K comparable, V any](table *map[K]V, peak *int, width int64) int64 {
	count := len(*table)

	old := *peak
	if count == 0 {
		*table = nil
	} else if count > old {
		// The underlying table may have grown.
	} else if old > 8 && count <= old/4 {
		smaller := make(map[K]V, count)
		maps.Copy(smaller, *table)
		*table = smaller
	} else {
		return 0
	}

	*peak = count

	return ownershipMapBytes(count, width) - ownershipMapBytes(old, width)
}

func ownershipMapBytes(n int, width int64) int64 {
	if n == 0 {
		return 0
	}

	return memsize.Map(n, width)
}

func (e *Engine) attach(ls *leafState, t Tip, v *vertex) bool {
	if ls == nil {
		return false
	}

	d := &ls.dag
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.attachLocked(e, t, v)
}

func (d *keyDAG) attachProjectionLocked(e *Engine, nodes vertices, records []EffectRecord) []EffectRecord {
	for tip, v := range nodes {
		if d.attachLocked(e, tip, v) {
			records = append(records, EffectRecord{tip, v.Effect()})
		}
	}

	return records
}

func (d *keyDAG) attachLocked(e *Engine, t Tip, v *vertex) bool {
	if d.vertexLocked(t) != nil {
		return false
	}

	if v.sharedSnapshot() {
		d.snapshots++
	}

	if v.proof != nil {
		d.proofs++
	}

	size := v.size
	if d.node == nil {
		d.first, d.node = t, v
	} else {
		if d.more == nil {
			d.more = make(map[Tip]*vertex)
		}

		d.more[t] = v
		size += resizeOwnershipMap(&d.more, &d.capacity, 24)
	}

	d.bytes += size
	e.vertexBytes.Add(size)
	e.vertexCount.Add(1)

	return true
}

// Emit records dependencies before Flush samples the current frontier.
// Without this hold eviction between the two lets updateIndex CAS against
// nil and install a successor whose selected predecessor has disappeared.
// The publisher retains the payload until endPublication.
func (e *Engine) beginPublication(key string) *leafState {
	ls := e.index.DataInternal(key)
	if ls == nil {
		ls = e.index.EnsureDataInternal(key)
	}

	for ls != nil {
		ls.dag.mu.Lock()
		// A verdict can publish a new projection without having enrolled
		// for it. Accept traffic as soon as the leaf is visible, but leave
		// coverage outstanding until the ordinary enrollment path runs.
		writers := ls.dag.writers.Add(1)
		if writers == 1 && e.broadcaster != nil && e.index.ContainsInternal(key) == nil {
			ls.pending.Store(true)
		}
		ls.dag.mu.Unlock()
		// An eviction that already saw zero writers can still detach ls.
		// Ensure participates in mutations, so it sees the result of that
		// detach and gives us the replacement to retry on.
		current := e.index.EnsureDataInternal(key)
		if current == ls {
			return ls
		}

		ls.dag.writers.Add(-1)
		ls = current
	}

	return nil
}

func (e *Engine) endPublication(key string, ls *leafState) {
	if ls == nil {
		return
	}

	d := &ls.dag
	d.mu.Lock()
	if d.writers.Add(-1) == 0 {
		if d.node == nil && len(d.more) == 0 {
			e.index.DiscardDataInternal(key, ls)
		} else {
			e.evictForTest(key, ls)
		}
	}
	d.mu.Unlock()
}

func (e *Engine) canReclaim(key string) bool {
	d := e.dagFor(key)
	if d == nil {
		return false
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	return d.writers.Load() == 0 && d.snapshots >= 2
}

// An evicted leaf and its graph can still be in use by readers and streams.
// Remove its contribution to the budget without modifying the graph.
func (e *Engine) unchargeDAG(d *keyDAG) {
	d.mu.Lock()
	defer d.mu.Unlock()

	e.unchargeDAGLocked(d)
}

func (e *Engine) unchargeDAGLocked(d *keyDAG) {
	e.vertexBytes.Add(-d.bytes)

	n := len(d.more)
	if d.node != nil {
		n++
	}

	e.vertexCount.Add(-int64(n))
	e.reclaimed.Add(uint64(n))
}

// A snapshot cut retires a projection only on the key it covers.
func (d *keyDAG) detachLocked(e *Engine, t Tip) bool {
	v := d.vertexLocked(t)
	if v == nil {
		return false
	}

	if v.sharedSnapshot() {
		d.snapshots--
	}

	if v.proof != nil {
		d.proofs--
	}

	size := v.size

	if d.node != nil && d.first == t {
		d.node = nil
	} else {
		delete(d.more, t)
		size -= resizeOwnershipMap(&d.more, &d.capacity, 24)
	}

	d.bytes -= size
	e.vertexBytes.Add(-size)
	e.vertexCount.Add(-1)
	e.reclaimed.Add(1)

	return true
}
