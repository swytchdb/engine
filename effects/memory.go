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
	"runtime/metrics"
	"unsafe"

	"github.com/swytchdb/engine/memsize"
)

// MemoryStats separates cache ownership from GC/OS residency. Capacity estimates
// include allocator rounding and conservative map overhead; they are not an RSS
// measurement. Snapshots during mutations may span several
// transitions.
type MemoryStats struct {
	ResidentBytes, EffectBytes, IndexBytes, CachedDagBytes           int64
	SubscriberBytes, MetadataBytes, KeyBytes                         int64
	KeyFilterBytes                                                   int64 // independent cluster hints; excluded from ResidentBytes
	CacheTargetBytes, GoMemoryLimitBytes                             int64
	LiveHeapBytes, HeapObjectsBytes, HeapFreeBytes, RuntimeUsedBytes int64
	GCCycles                                                         uint64
	UnderPressure                                                    bool
}

type runtimeMemory struct {
	live, objects, free, used int64
	cycles                    uint64
}

func readRuntimeMemory() runtimeMemory {
	s := [...]metrics.Sample{
		{Name: "/gc/heap/live:bytes"},
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
	}
	metrics.Read(s[:])

	return runtimeMemory{
		live: int64(s[0].Value.Uint64()), objects: int64(s[1].Value.Uint64()),
		free: int64(s[2].Value.Uint64()),
		used: int64(s[3].Value.Uint64()) - int64(s[4].Value.Uint64()), cycles: s[5].Value.Uint64(),
	}
}

func (e *Engine) residentMemory() MemoryStats {
	s := MemoryStats{CacheTargetBytes: e.cacheTarget, GoMemoryLimitBytes: e.goMemoryLimit}
	s.EffectBytes = e.vertexBytes.Load()

	if e.index != nil {
		s.IndexBytes = e.index.ResidentBytes()
	}

	s.CachedDagBytes = e.cachedDagBytes.Load()
	s.SubscriberBytes = e.subscriberBytes.Load()
	// Keep the map entry and bucket slack estimate separate from the state.
	const subscriptionEntryBytes = 80

	stateBytes := memsize.Alloc(int64(unsafe.Sizeof(subscriptionState{})))
	// Pending transaction contents and transport/read buffers
	// use transient headroom and Go's collector, rather than cache eviction.
	s.MetadataBytes = int64(unsafe.Sizeof(*e)) + int64(e.subscriptions.Size())*(subscriptionEntryBytes+stateBytes)
	s.KeyBytes = e.subscriptionKeyBytes.Load()

	s.ResidentBytes = s.KeyBytes + s.EffectBytes + s.IndexBytes + s.CachedDagBytes + s.SubscriberBytes + s.MetadataBytes
	s.UnderPressure = e.memTarget > 0 && s.ResidentBytes > e.cacheTarget

	return s
}

// MemoryStats exposes both signals without materializing effects or walking DAGs.
func (e *Engine) MemoryStats() MemoryStats {
	s := e.residentMemory()
	r := readRuntimeMemory()
	s.LiveHeapBytes, s.HeapObjectsBytes, s.HeapFreeBytes, s.RuntimeUsedBytes, s.GCCycles = r.live, r.objects, r.free, r.used, r.cycles
	s.KeyFilterBytes = e.keyFilterBytes()

	return s
}

func (e *Engine) wakeMemoryGovernor() {
	if e.memWake != nil {
		select {
		case e.memWake <- struct{}{}:
		default:
		}
	}
}

func (e *Engine) dropSubscription(key string) {
	if state, ok := e.subscriptions.LoadAndDelete(key); ok && state.ownedKey {
		e.subscriptionKeyBytes.Add(-memsize.Alloc(int64(len(key))))
	}
}

// Cluster filters are monotonic hints, with a lifetime independent of local
// primary-cache eviction. Report them separately, outside the governor path.
func (e *Engine) keyFilterBytes() int64 {
	n := e.ownKeyFilter.residentBytes()

	e.ownSnapshotMu.Lock()
	n += memsize.Alloc(int64(cap(e.ownBloomBytes)))
	e.ownSnapshotMu.Unlock()

	set := e.peerFilters.Load()
	if set == nil {
		return n
	}

	n += memsize.Alloc(int64(unsafe.Sizeof(*set))) + memsize.Alloc(int64(cap(set.peers))*8)
	for _, pf := range set.peers {
		n += memsize.Alloc(int64(unsafe.Sizeof(*pf))) + pf.realtime.residentBytes()

		if bulk := pf.bulk.Load(); bulk != nil {
			n += memsize.Alloc(int64(unsafe.Sizeof(*bulk)))
			n += bulk.bloom.residentBytes()
		}
	}

	return n
}

func (c *BloomChain) residentBytes() int64 {
	segs := c.chain()

	n := memsize.Alloc(int64(cap(segs)) * 8)
	for _, s := range segs {
		// Each segment's lanes sit in an allocation padded to align them.
		n += memsize.Alloc(int64(unsafe.Sizeof(*s))) + memsize.Alloc(int64(len(s.words)+bloomLanes-1)*8)
	}

	return n
}
