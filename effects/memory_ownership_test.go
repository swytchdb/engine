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
)

func TestMemorySubscriptionAndLeafKeys(t *testing.T) {
	e := NewEngine(EngineConfig{Modules: TestPermissiveModules()})
	defer closeTestEngine(t, e)

	key := strings.Repeat("shared", 100)
	if err := e.Subscribe(key); err != nil {
		t.Fatal(err)
	}

	before := e.MemoryStats()
	if err := e.UnsubscribeBeforeLeave(logicalAddress(key)); err != nil {
		t.Fatal(err)
	}

	after := e.MemoryStats()
	if after.IndexBytes >= before.IndexBytes || before.MetadataBytes != after.MetadataBytes || e.index.Contains(key) != nil {
		t.Fatal("subscription did not share the trie's key lifetime")
	}
}

func TestMemoryClusterFiltersHaveIndependentBudget(t *testing.T) {
	e := NewEngine(EngineConfig{Modules: TestPermissiveModules()})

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

	e.OwnBloomFilterSnapshot()

	after := e.MemoryStats()
	if after.ResidentBytes != before.ResidentBytes {
		t.Fatal("independent filters reduced primary capacity")
	}

	if after.KeyFilterBytes <= before.KeyFilterBytes {
		t.Fatal("filter observation did not grow")
	}
}
