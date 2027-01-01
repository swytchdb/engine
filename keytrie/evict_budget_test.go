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

func TestSweepBudgetIncludesGhosts(t *testing.T) {
	c := NewCritbit[struct{}]()

	t.Cleanup(func() { closeTestTrie(t, c) })
	c.SetEvictHooks(func(string) bool { return true }, nil, func() bool { return true })

	const count = minSweep * 10
	for i := range count {
		c.Insert(fmt.Sprintf("key:%04d", i), nil, NewTipSet(tip(uint64(i+1))))
	}

	if got := c.EvictBatch(minSweep); got != minSweep {
		t.Fatalf("evicted %d keys, want %d", got, minSweep)
	}

	c.evictHand = ""
	seen := 0

	c.sweepLeaves(minSweep, func(n *critNode[struct{}]) {
		if n.freq.Load() >= 0 {
			t.Fatal("ghost window advanced to a live key")
		}

		seen++
	})

	if seen != minSweep {
		t.Fatalf("sweep visited %d leaves, want %d", seen, minSweep)
	}

	c.evictHand = ""
	if !c.EvictBounded() || c.Size() != count-minSweep {
		t.Fatal("ghost-only window should reclaim a ghost and leave live keys alone")
	}
}

func TestSweepResumesAfterRemovedCursorAndWrapsOnce(t *testing.T) {
	c := NewCritbit[int]()
	defer closeTestTrie(t, c)

	for _, key := range []string{"a", "b", "c", "d"} {
		c.InsertInternal(key, nil, NewTipSet())
	}

	c.sweepLeaves(2, func(*critNode[int]) {})
	c.DeleteInternal("b", c.ContainsInternal("b"))

	var got string

	c.sweepLeaves(10, func(n *critNode[int]) { got += n.key })

	if got != "cda" {
		t.Fatalf("sweep after deleting b = %q, want cda", got)
	}
}
