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
	"context"
	"log/slog"
	"math"
	"runtime/debug"
	"strings"
	"time"

	"github.com/swytchdb/engine/keytrie"
)

// Decide the permanent leaf pin once, when the trie allocates the leaf.
func evictableLeaf(key string) bool {
	return !strings.HasPrefix(key, keytrie.LogicalKeyPrefix+"__swytch:")
}

func (e *Engine) configureIndexEviction(targetBytes int64) {
	e.index.SetEvictDetachInternal(e.detachEvictedKey)

	if targetBytes > 0 {
		e.index.SetEvictHooksInternal(evictableLeaf, e.onLeafEvicted, func() bool { return e.evictBudget.Load() > 0 })
	} else {
		e.index.SetEvictDeciderInternal(evictableLeaf)
	}
}

// startMemoryGovernor reclaims released vertices for every engine and evicts
// owned capacity only when a memory budget is configured.
// Go handles collection/scavenging independently of cache policy.
func (e *Engine) startMemoryGovernor(targetBytes int64) {
	// The Go limit belongs to the operator and covers more than owned cache
	// memory. A negative argument only reads it; never tune it for the caller.
	e.goMemoryLimit = debug.SetMemoryLimit(-1)
	if e.goMemoryLimit != math.MaxInt64 && e.goMemoryLimit <= targetBytes {
		slog.Warn("Go memory limit leaves no headroom above the cache budget; allow room for runtime and transient allocations",
			"go_memory_limit_bytes", e.goMemoryLimit, "cache_target_bytes", targetBytes)
	}

	e.cacheTarget = targetBytes
	e.memWake = make(chan struct{}, 1)
	e.memGovStop = make(chan struct{})

	e.memGovWg.Add(1)
	go e.memoryGovernorLoop()

	if e.tier != nil {
		e.tier.policy.wake = make(chan struct{}, 1)
		stop := e.memGovStop
		e.memGovWg.Go(func() { e.reclaimFlushedGraphs(stop) })
		e.memGovWg.Go(func() { e.monitorStorageRedundancy(stop) })
		e.memGovWg.Go(func() { e.protectStoredGraphs(stop) })
	}
}

func (e *Engine) memoryGovernorLoop() {
	defer e.memGovWg.Done()
	defer e.setMemoryPressure(false)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	// Coalesce write notifications; never scan accounting or walk references
	// once per write. All reference draining has one background consumer.
	wakeTimer := time.NewTimer(time.Hour)

	wakeTimer.Stop()
	defer wakeTimer.Stop()

	var wake <-chan time.Time

	for {
		select {
		case <-e.memGovStop:
			return
		case <-e.memWake:
			if wake == nil {
				// Detect pressure promptly: at bulk-ingest rates a 50ms
				// debounce admits hundreds of MiB before pacing can begin.
				wakeTimer.Reset(time.Millisecond)
				wake = wakeTimer.C
			}

			continue
		case <-wake:
			wake = nil
		case <-ticker.C:
		}

		if r := e.recovery.Load(); r != nil {
			r.checkMemory(e.cacheTarget)

			continue
		}

		if e.cacheTarget > 0 {
			e.evictToTarget(e.cacheTarget)
		} else {
			e.reclaimUnreferenced()
		}
	}
}

// evictToTarget uses ownership/capacity accounting only. Each bounded batch
// drains deferred releases before measuring again; GC timing cannot repeat a
// deficit that logical reclamation has already satisfied.
func (e *Engine) evictToTarget(target int64) MemoryStats {
	// Apply pacing before draining: producers can otherwise keep an expensive
	// reclaim pass busy while continuing to add owned state unchecked.
	e.setMemoryPressure(e.residentMemory().ResidentBytes > target)
	e.reclaimUnreferenced()

	s := e.residentMemory()

	e.setMemoryPressure(s.ResidentBytes > target)
	defer e.evictBudget.Store(0)

	if s.ResidentBytes <= target {
		if e.tier != nil {
			e.tier.noEvictionSince = time.Time{}
		}

		return s
	}

	for remaining := maxDrainPerTick; remaining > 0 && s.ResidentBytes > target; {
		keys := e.index.SizeInternal()
		if keys == 0 {
			break
		}

		avg := max(s.ResidentBytes/keys, 64)
		want := min(max((s.ResidentBytes-target)/avg, 1), int64(evictBatchSize), int64(remaining))
		e.evictBudget.Store(want)
		e.drainEvictBudget(int(want))

		drained := want - e.evictBudget.Load()
		if drained <= 0 {
			break // pinned state or the bounded CLOCK window needs another pass
		}

		remaining -= int(drained)

		e.reclaimUnreferenced()
		s = e.residentMemory()
		e.setMemoryPressure(s.ResidentBytes > target)
	}

	return s
}

// evictBatchSize bounds one sweep before the governor releases references and
// remeasures. It is deliberately independent of the GC cycle.
const evictBatchSize = 4096

// maxDrainPerTick caps the deficit the governor sets (and bulk-drains) per tick so
// a runaway overage can't try to evict the whole cache at once; the remainder is
// re-measured and drained on following ticks.
const maxDrainPerTick = 1 << 18 // 262144

// memoryPressure is one continuous period above the owned-capacity target.
// Only the governor publishes/closes it; writers only load and wait.
type memoryPressure struct {
	relieved chan struct{}
}

func (e *Engine) setMemoryPressure(over bool) {
	if over {
		if e.memPressure.Load() == nil {
			e.memPressure.Store(&memoryPressure{relieved: make(chan struct{})})
		}

		return
	}

	if pressure := e.memPressure.Swap(nil); pressure != nil {
		close(pressure.relieved)
	}
}

// Bound post-publication pacing so pinned state, a transaction holding locks,
// or replication needed for progress can never wait indefinitely for eviction.
// This is overload pacing, not a hard admission limit on individual effects.
const maxMemoryPacing = 25 * time.Millisecond

// backpressure coalesces a governor wake after publication. Above the owned
// target, pause new work on this producer until reclamation catches up, with
// a bounded escape for pinned state. Never wait on GC, RSS or OS scavenging;
// cancellation after publication only ends the wait, not the committed write.
func (e *Engine) backpressure(ctx context.Context) {
	e.wakeMemoryGovernor()

	pressure := e.memPressure.Load()
	if pressure == nil || e.closed.Load() {
		return
	}

	timer := time.NewTimer(maxMemoryPacing)
	defer timer.Stop()

	select {
	case <-pressure.relieved:
	case <-e.memGovStop:
	case <-ctx.Done():
	case <-timer.C:
	}
}

// drainEvictBudget evicts up to maxKeys keys, decrementing the shared evictBudget
// the governor sets from resident capacity. Only the governor drains in serving
// code, alternating bounded batches with reference release and remeasurement.
//
// Stops early when the budget is exhausted (at/under target) or when a sweep finds
// nothing evictable (all pinned / empty window this pass); the persistent clock
// hand means the next call resumes elsewhere in the arena.
func (e *Engine) drainEvictBudget(maxKeys int) {
	if r := e.recovery.Load(); r != nil {
		if e.evictBudget.Load() > 0 {
			r.cancel(errRecoveryMemory)
		}

		return
	}

	for maxKeys > 0 {
		b := e.evictBudget.Load()
		if b <= 0 {
			return
		}

		want := int(min(b, int64(maxKeys), evictBatchSize))

		var n int
		if e.tier != nil {
			n = e.index.EvictDataBatch(want, e.evictGraph)
		}
		// Give a healthy writer time to make a sampled key evictable.
		// Under sustained pressure a stalled or absent tier must give way to
		// ordinary whole-key eviction, including when inventory alone is too large.
		if e.tier != nil {
			if n > 0 {
				e.tier.noEvictionSince = time.Time{}
			} else if e.tier.noEvictionSince.IsZero() {
				e.tier.noEvictionSince = time.Now()
			}
		}

		if n == 0 && (e.tier == nil || e.tier.store.Err() != nil || time.Since(e.tier.noEvictionSince) > time.Second) {
			n = e.index.EvictBatch(want)
		}

		if n == 0 {
			return // nothing evictable right now; leave the budget for next time
		}

		e.evictBudget.Add(-int64(n))
		maxKeys -= n
	}
	// The caller drains deferred chain walks and reclaim candidates before
	// deciding whether another batch is needed.
}

// ReleaseQueueDepth returns the number of cold-evicted keys whose deferred
// ref-release walk has not yet run. Each pending entry pins its key's cached
// subdag and resident effect chain, so a persistently deep queue means the
// governor's reclaim pass is falling behind eviction and live heap will read
// high for memory eviction can't actually free yet.
func (e *Engine) ReleaseQueueDepth() int {
	e.releaseMu.Lock()
	n := len(e.releaseItems)
	e.releaseMu.Unlock()

	return n
}

// drainPendingReleases drops the refs in each detached admission. Single-consumer:
// only reclaimUnreferenced (on the governor goroutine) calls it. It swaps the
// buffer out under the lock (entries enqueued during the walks land in the
// spare and are drained next call), then zeroes every processed slot before
// reusing the buffer — an evictedKey's leafState pins the key's whole cached
// subdag → effect → payload chain, so a drained-but-unzeroed slot would keep
// gigabytes of evicted state GC-reachable.
func (e *Engine) drainPendingReleases() {
	e.releaseMu.Lock()
	batch := e.releaseItems
	e.releaseItems = e.releaseSpare[:0]
	e.releaseMu.Unlock()

	if len(batch) == 0 {
		e.releaseSpare = batch

		return
	}

	for _, ek := range batch {
		e.releaseLeafState(ek.key, ek.ls)
		e.effectCache.releaseAdmission(ek.key, ek.admission)

		if ek.ownedKey {
			e.releaseKey(ek.key)
		}
	}

	clear(batch)
	e.releaseSpare = batch[:0]
}

// reclaimUnreferenced releases the detached admissions for keys
// cold-evicted since the last call, then frees every pool vertex now at refcount
// zero by draining the candidate queue — no full-map scan. A vertex held by no
// tipset that reaches it and no cached subdag that adopted it is a released
// chain node, a reclaimable cache fetch, or a true orphan, and safe to free
// (getEffect re-fetches on the rare miss); every path to refs==0 enqueued it
// (decref, decrefChainNode, born-at-zero PutSizedCache), so the queue is the
// complete set of reclaimable vertices.
//
// Like drainReclaim it is single-consumer: the governor owns this operation.
// Close may drain after joining the governor; tests drain only without one.
func (e *Engine) reclaimUnreferenced() {
	if e.effectCache == nil {
		return
	}

	e.drainPendingReleases()

	total := e.effectCache.drainReclaim()
	if total > 0 {
		slog.Debug("vertex pool: reclaimed unreferenced effects",
			"vertex_overhead_bytes", total, "pool_resident_bytes", e.effectCache.Bytes())
	}
}
