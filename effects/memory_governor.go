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

// Evict cold keys only when a memory budget is configured.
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
	if targetBytes <= 0 {
		return
	}

	e.memWake = make(chan struct{}, 1)
	e.memGovStop = make(chan struct{})

	e.memGovWg.Add(1)
	go e.memoryGovernorLoop()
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

		e.evictToTarget(e.cacheTarget)
	}
}

// Remeasure the budget after each bounded eviction batch.
func (e *Engine) evictToTarget(target int64) MemoryStats {
	s := e.residentMemory()

	e.setMemoryPressure(s.ResidentBytes > target)
	defer e.evictBudget.Store(0)

	if s.ResidentBytes <= target {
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
// hand means the next call resumes elsewhere in the trie.
func (e *Engine) drainEvictBudget(maxKeys int) {
	for maxKeys > 0 {
		b := e.evictBudget.Load()
		if b <= 0 {
			return
		}

		want := int(min(b, int64(maxKeys), evictBatchSize))

		n := e.index.EvictBatchInternal(want, e.evictResidentData)
		if n == 0 {
			return // nothing evictable right now; leave the budget for next time
		}

		e.evictBudget.Add(-int64(n))
		maxKeys -= n
	}
}

// Only whole-key eviction relinquishes subscription responsibility.
func (e *Engine) evictResidentData(key string, ls *leafState) (keep, released bool) {
	if Hooks.ApplyShouldUnsubscribe(e, key) {
		return false, false
	}

	if ls == nil || e.closed.Load() || !ls.dag.mu.TryLock() {
		return true, false
	}
	defer ls.dag.mu.Unlock()

	if ls.dag.writers.Load() != 0 {
		return true, false
	}

	if !e.releaseResidencyLocked(key, ls) {
		return true, false
	}

	e.coldEvictions.Add(1)

	return true, true
}

// The caller holds dag.mu. Old readers keep their own references. The leaf
// remains live, so a later read may cache a freshly prepared DAG.
func (e *Engine) releaseResidencyLocked(key string, ls *leafState) bool {
	previous := e.index.EvictFrontierInternal(key, ls)
	if previous == nil {
		return false
	}
	// A batch read can finish preparing a cache entry after an earlier
	// eviction. Release that entry even if the leaf is already cold.
	cached := ls.subdag.Swap(nil)
	if cached != nil {
		e.cachedDagBytes.Add(-cached.bytes)
	}

	d := &ls.dag
	if d.node == nil && len(d.more) == 0 {
		return previous.Len() != 0 || cached != nil
	}

	e.unchargeDAGLocked(d)
	d.dagMembers = dagMembers{}
	d.bytes, d.capacity, d.snapshots = 0, 0, 0

	e.evictionEpoch.Add(1)

	return true
}
