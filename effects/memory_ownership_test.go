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
	"fmt"
	"strings"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func TestMemorySharedPrimaryKeyOwners(t *testing.T) {
	e := NewEngine(EngineConfig{DefaultMode: UnsafeMode})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	key := strings.Repeat("shared", 100)
	owned := e.retainKey(logicalAddress(key))
	e.subscriptions.Store(owned, &subscriptionState{ownedKey: true})
	e.index.Insert(key, nil, keytrie.NewTipSet(Tip{1, 1}))
	e.index.Range(func(indexKey string) bool {
		if indexKey != key {
			t.Fatal("logical iteration changed key")
		}

		return true
	})
	before := e.keyBytes

	if err := e.dropSubscription(logicalAddress(key)); err != nil {
		t.Fatal(err)
	}

	if e.keyBytes >= before {
		t.Fatal("subscription allocation was not released")
	}

	before = e.keyBytes

	e.index.SetEvictHooksInternal(func(string) bool { return true }, nil, nil)

	if e.index.EvictBatch(1) != 1 {
		t.Fatal("no eviction")
	}

	if e.keyBytes != before {
		t.Fatal("ghost lost its key charge")
	}

	if err := e.index.Close(); err != nil {
		t.Fatal(err)
	}

	if e.keyBytes != 0 || len(e.keyOwners) != 0 {
		t.Fatal("last key owner was not released")
	}
}

func TestMemoryClusterFiltersHaveIndependentBudget(t *testing.T) {
	e := NewEngine(EngineConfig{DefaultMode: UnsafeMode})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	before := e.MemoryStats()

	for i := range 5000 {
		key := fmt.Sprintf("filter-only:%d", i)
		e.ownFilterAdd(logicalAddress(key))
		e.peerFilterAdd(pb.NodeID(123), logicalAddress(key))
	}

	e.OwnKeyFilterSnapshot()

	after := e.MemoryStats()
	if after.ResidentBytes != before.ResidentBytes {
		t.Fatal("independent filters reduced primary capacity")
	}

	if after.KeyFilterBytes <= before.KeyFilterBytes {
		t.Fatal("filter observation did not grow")
	}
}
