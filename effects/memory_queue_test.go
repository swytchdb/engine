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
	"runtime/debug"
	"strings"
	"testing"
)

func TestMemoryMaintenanceQueuesCannotCausePrimaryEviction(t *testing.T) {
	previous := debug.SetMemoryLimit(1 << 30)

	t.Cleanup(func() { debug.SetMemoryLimit(previous) })

	// The trie's maintenance queues allocate over 14 MB independently of the
	// primary budget. A small value and its indexes still fit in 1 MiB.
	const budget = int64(1 << 20)

	e := NewEngine(EngineConfig{Modules: TestPermissiveModules(), MemoryLimit: budget})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	close(e.memGovStop)
	e.memGovWg.Wait()
	e.memGovStop = nil

	value := strings.Repeat("v", 64<<10)

	c := e.NewContext()
	if err := c.Emit(scalarSet("small-primary", value)); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	before := e.residentMemory()
	if before.ResidentBytes >= budget {
		t.Fatalf("maintenance storage consumed the primary budget: %+v", before)
	}

	e.evictToTarget(budget)

	if e.KeyCount() != 1 || e.ColdEvictions() != 0 {
		t.Fatal("maintenance queues caused primary eviction")
	}

	result, _, _, err := e.GetSnapshot("small-primary")
	if err != nil || string(result.GetScalar().GetRaw()) != value {
		t.Fatalf("cached value changed: %v", err)
	}
}
