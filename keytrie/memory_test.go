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
	"strings"
	"testing"
	"unsafe"

	"github.com/swytchdb/engine/memsize"
)

func TestMemoryFrontiersPayloadsAndDeadKeys(t *testing.T) {
	type payload [80]byte

	c := NewCritbit[payload]()

	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})

	key := strings.Repeat("key", 200)

	first := NewTipSet(tip(1))
	if _, ok := c.Insert(key, nil, first); !ok {
		t.Fatal("insert failed")
	}

	charge := c.extraBytes.Load

	initial := memsize.Alloc(int64(len(LogicalKeyPrefix+key))) + tipSetBytes(first)
	if charge() != initial {
		t.Fatalf("key/frontier charge = %d, want %d", charge(), initial)
	}

	if _, ok := c.Insert(key, NewTipSet(tip(999)), NewTipSet(tip(2))); ok {
		t.Fatal("stale CAS succeeded")
	}

	if charge() != initial {
		t.Fatal("failed CAS changed accounting")
	}

	refs := make([]EffectRef, 100)
	for i := range refs {
		refs[i] = tip(uint64(i + 10))
	}

	large := NewTipSet(refs...)
	if _, ok := c.Insert(key, first, large); !ok {
		t.Fatal("frontier replacement failed")
	}

	data := &payload{}
	c.LoadOrStoreData(key, data)

	expect := memsize.Alloc(int64(len(LogicalKeyPrefix+key))) + tipSetBytes(large) + memsize.Alloc(int64(unsafe.Sizeof(*data)))
	if charge() != expect {
		t.Fatalf("growing frontier/payload charge=%d want=%d", charge(), expect)
	}

	c.LoadOrStoreData(key, &payload{})

	if charge() != expect {
		t.Fatal("duplicate payload charged twice")
	}

	if c.DeleteAndSnapshot(key, large) == nil {
		t.Fatal("delete failed")
	}

	if charge() != 0 || c.NodeBytes() != 0 {
		t.Fatal("unlinked leaf remains in the cache budget")
	}
}

func TestMemoryGhostRetainsKeyCapacity(t *testing.T) {
	c := NewCritbit[struct{}]()

	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	c.SetEvictHooks(func(string) bool { return true }, nil, nil)

	key := strings.Repeat("ghost", 100)
	c.Insert(key, nil, NewTipSet(tip(1)))

	if c.EvictBatch(1) != 1 {
		t.Fatal("no victim")
	}

	got := c.extraBytes.Load()
	if got != memsize.Alloc(int64(len(LogicalKeyPrefix+key))) {
		t.Fatalf("ghost retained %d bytes, want key capacity", got)
	}
}

func TestMemoryAccountsForLinkedNodes(t *testing.T) {
	c := NewCritbit[int]()
	defer closeTestTrie(t, c)

	base := c.ResidentBytes()
	node := memsize.Alloc(int64(unsafe.Sizeof(critNode[int]{})))
	check := func(nodes int64) {
		t.Helper()

		if got, want := c.NodeBytes(), nodes*node; got != want || c.ResidentBytes() != base+want+c.extraBytes.Load() {
			t.Fatalf("node charge = %d, want %d, resident = %d", got, want, c.ResidentBytes())
		}
	}

	check(0)

	data := c.EnsureDataInternal("pending")

	check(1)
	c.Insert("live", nil, NewTipSet(tip(1)))
	check(3)

	if !c.EvictBounded() || c.ghostCount.Load() != 1 {
		t.Fatal("expected a ghost alongside the unpublished leaf")
	}

	check(3)
	c.DiscardDataInternal("pending", data)
	check(1)

	if !c.EvictBounded() || c.ResidentBytes() != base {
		t.Fatal("last ghost still charged after unlink")
	}

	check(0)
}
