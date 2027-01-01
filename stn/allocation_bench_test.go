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

package stn

import (
	"fmt"
	"testing"
)

func BenchmarkUpperChain(b *testing.B) {
	for _, n := range []int{16, 128, 1024} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			pairs := make([]Pair, n-1)
			for i := range pairs {
				pairs[i] = Pair{i, i + 1}
			}

			s, err := New(n, pairs)
			if err != nil {
				b.Fatal(err)
			}

			for _, p := range pairs {
				if err := s.Constrain(p.A, p.B, 1); err != nil {
					b.Fatal(err)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				if got, err := s.Upper(0, n-1); err != nil || got != int64(n-1) {
					b.Fatalf("bound = %d, error = %v", got, err)
				}
			}
		})
	}
}

func BenchmarkClocks(b *testing.B) {
	for _, n := range []int{16, 128} {
		c, err := NewClocks(0)
		if err != nil {
			b.Fatal(err)
		}

		for i := 1; i < n; i++ {
			c, err = c.Before(Sample{Domain: uint64(i - 1)}, Sample{Domain: uint64(i)})
			if err != nil {
				b.Fatal(err)
			}
		}

		b.Run(fmt.Sprintf("Difference/%d", n), func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				lo, hi, err := c.Difference(Sample{Domain: uint64(n - 1)}, Sample{Domain: 0})
				if err != nil || lo != -Infinity || hi != 0 {
					b.Fatalf("bounds = [%d,%d], error = %v", lo, hi, err)
				}
			}
		})
		b.Run(fmt.Sprintf("Before/%d", n), func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				// Branch from the same snapshot so every iteration tightens
				// a bound without changing the benchmark's starting state.
				_, err := c.Before(Sample{Domain: 0, Tick: 1}, Sample{Domain: 1})
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
