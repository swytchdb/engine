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

package keytrie

import (
	"fmt"
	"testing"
)

func TestEvictionSkipsAlreadyEmptyPayloads(t *testing.T) {
	c := NewCritbit[int]()
	defer closeTestTrie(t, c)

	c.SetEvictHooks(nil, nil, nil)
	c.evictK.Store(2)

	for i, k := range []string{"empty", "cold", "protected", "hot"} {
		c.Insert(k, nil, NewTipSet(tip(uint64(i+1))))
		leaf := c.liveLeaf(LogicalAddress(k))
		leaf.lastAccess.Store(uint64(i + 1))
		leaf.freq.Store(int32(i + 1))
	}

	// Both the ordinary pass and the protected fallback must get past
	// their oldest leaf. Neither should count work on an empty payload.
	resident := map[string]bool{LogicalAddress("cold"): true, LogicalAddress("hot"): true}

	release := func(k string, _ *int) (bool, bool) {
		present := resident[k]
		delete(resident, k)

		return true, present
	}
	for i, want := range []int{1, 1, 0} {
		if got := c.EvictBatchInternal(1, release); got != want || c.Size() != 4 || c.ghostCount.Load() != 0 {
			t.Fatalf("pass %d released %d, want %d, live %d, ghosts %d", i, got, want, c.Size(), c.ghostCount.Load())
		}
	}

	if stats := c.EvictStats(); stats.EvictedUnprotected != 1 || stats.EvictedProtected != 1 {
		t.Fatalf("eviction counters %+v", stats)
	}
}

// Keep enough ghosts to exceed the stack scratch capacity, with pinned live
// leaves mixed into the same window.
func ghostWindowTrie(tb testing.TB) *Critbit[struct{}] {
	tb.Helper()

	c := NewCritbit[struct{}]()

	tb.Cleanup(func() { closeTestTrie(tb, c) })
	c.SetEvictHooks(nil, nil, nil)

	tips := NewTipSet(tip(1))

	for i := range 4096 {
		key := fmt.Sprintf("key:%04d", i)
		c.Insert(key, nil, tips)
		c.liveLeaf(LogicalKeyPrefix + key).lastAccess.Store(uint64(i + 1))
	}

	if got := c.EvictBatch(512); got != 512 {
		tb.Fatalf("initial eviction = %d, want 512", got)
	}

	if c.ghostCount.Load() <= minSweep {
		tb.Fatal("setup did not exceed stack scratch capacity")
	}

	c.Range(func(key string) bool {
		if !c.Pin(key) {
			tb.Fatalf("could not pin %q", key)
		}

		return true
	})

	return c
}

func TestEvictGhostWindowPreservesPinnedLeaves(t *testing.T) {
	c := ghostWindowTrie(t)
	ghosts, live := c.ghostCount.Load(), c.Size()

	// Every call must choose the next oldest ghost, leaving the pinned keys
	// intact. This exercises sorted ghost consumption beyond the stack buffer.
	for i := range 3 {
		c.evictHand = ""

		if got := c.EvictBatch(512); got != 1 {
			t.Fatalf("ghost reclaim = %d, want 1", got)
		}

		if findLeaf(c, fmt.Sprintf("key:%04d", i)) != nil {
			t.Fatalf("reclaim %d did not select the oldest ghost", i)
		}

		if c.Size() != live || c.ghostCount.Load() != ghosts-int64(i+1) {
			t.Fatal("ghost reclaim changed the live set or miscounted ghosts")
		}
	}
}

func BenchmarkEvictGhostWindow(b *testing.B) {
	c := ghostWindowTrie(b)
	b.ReportAllocs()

	for b.Loop() {
		c.evictHand = ""
		if got := c.EvictBatch(512); got != 1 {
			b.Fatalf("ghost reclaim = %d, want 1", got)
		}

		b.StopTimer()
		c.Insert("key:0000", nil, NewTipSet(tip(1)))

		c.evictHand = ""
		if !c.EvictBounded() {
			b.Fatal("failed to restore ghost window")
		}

		b.StartTimer()
	}
}
