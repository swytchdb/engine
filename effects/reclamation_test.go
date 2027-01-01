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
	"testing"
	"testing/synctest"
	"time"
)

func stopMemoryGovernorForTest(e *Engine) {
	if e.memGovStop == nil {
		return
	}

	close(e.memGovStop)
	e.memGovWg.Wait()
	e.memGovStop = nil
}

func TestUnboundedEngineReclaimsCompactedHistory(t *testing.T) {
	for _, key := range []string{"key", "__swytch:members"} {
		t.Run(key, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := NewEngine(EngineConfig{Modules: TestPermissiveModules()})
				defer func() { _ = e.Close() }()

				for i := range 40 {
					c := e.NewContext()
					c.BeginTx()

					if _, _, err := c.GetSnapshot(key); err != nil {
						t.Fatal(err)
					}

					if err := c.Emit(scalarSet(key, fmt.Sprint(i))); err != nil {
						t.Fatal(err)
					}

					if err := c.Flush(); err != nil {
						t.Fatal(err)
					}
				}

				before := e.VertexCount()

				time.Sleep(2 * time.Second)
				synctest.Wait()

				if e.Reclaimed() == 0 || e.VertexCount() > before || e.VertexCount() >= 40 {
					t.Fatalf("history was not physically reclaimed: before=%d after=%d reclaimed=%d", before, e.VertexCount(), e.Reclaimed())
				}

				if e.ColdEvictions() != 0 || e.memPressure.Load() != nil {
					t.Fatal("unbounded engine evicted keys or applied memory pressure")
				}

				got, _, _, err := e.GetSnapshot(key)
				if err != nil || string(got.GetScalar().GetRaw()) != "39" {
					t.Fatalf("value after reclamation: %v, %v", got, err)
				}
			})
		})
	}
}
