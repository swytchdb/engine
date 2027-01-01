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
	"runtime"
	"testing"
)

// Separate key-count growth from queued-history growth on one key. Fixture
// emission is outside the timed loop, and every savepoint captures the same
// pending state. These are actual emitted effects, not fabricated slice sizes.
func BenchmarkContextSavepoint(b *testing.B) {
	for _, shape := range []struct{ keys, writes int }{
		{1, 1}, {64, 1}, {1024, 1}, {1, 64}, {1, 4096},
	} {
		b.Run(fmt.Sprintf("Keys%d/WritesPerKey%d", shape.keys, shape.writes), func(b *testing.B) {
			e := NewEngine(EngineConfig{})
			c := e.NewContext()

			b.Cleanup(func() {
				c.Abort()

				if err := e.Close(); err != nil {
					b.Error(err)
				}
			})

			c.BeginTx()

			for i := range shape.keys {
				key := fmt.Sprintf("key-%04d", i)
				for range shape.writes {
					if err := c.Emit(scalarSet(key, "value")); err != nil {
						b.Fatal(err)
					}
				}
			}

			var notices int
			for _, key := range c.keys {
				notices += len(key.notifies)
			}

			b.Run("Take", func(b *testing.B) {
				var sp *ContextSavepoint

				b.ReportAllocs()

				for b.Loop() {
					sp = c.TakeSavepoint()
				}

				runtime.KeepAlive(sp)
				b.ReportMetric(float64(notices), "queued-notices")
			})
			b.Run("Restore", func(b *testing.B) {
				sp := c.TakeSavepoint()

				b.ReportAllocs()

				for b.Loop() {
					c.RestoreSavepoint(sp)
				}

				b.ReportMetric(float64(notices), "queued-notices")
			})
		})
	}
}
