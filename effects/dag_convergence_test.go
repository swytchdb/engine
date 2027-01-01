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
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func convergenceFixture(t testing.TB, history int) (*Engine, Tip, Tip, Tip, Tip) {
	t.Helper()

	e := newTestEngine(nil)

	var prev Tip

	for i := range history {
		tip := Tip{42, uint64(i + 1)}

		eff := dataEffect("key")
		eff.IKey = []byte(logicalAddress("key"))

		if prev != (Tip{}) {
			eff.Deps = toPbRefs([]Tip{prev})
		}

		if err := e.putFixture(tip, eff); err != nil {
			t.Fatal(err)
		}

		prev = tip
	}

	snapshot := Tip{42, uint64(history + 1)}
	if err := e.putFixture(snapshot, &pb.Effect{
		Key: []byte("key"), IKey: []byte(logicalAddress("key")), Deps: toPbRefs([]Tip{prev}),
		Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}},
	}); err != nil {
		t.Fatal(err)
	}

	left, right, merged := Tip{42, uint64(history + 2)}, Tip{42, uint64(history + 3)}, Tip{42, uint64(history + 4)}
	for _, tip := range []Tip{left, right, merged} {
		eff := dataEffect("key")
		eff.IKey = []byte(logicalAddress("key"))

		eff.Deps = toPbRefs([]Tip{snapshot, snapshot})
		if tip == merged {
			eff.Deps = toPbRefs([]Tip{left, right, left})
		}

		if err := e.putFixture(tip, eff); err != nil {
			t.Fatal(err)
		}
	}

	return e, snapshot, left, right, merged
}

func TestTopoCollectStopsAtConvergedSnapshot(t *testing.T) {
	for _, history := range []int{16, 4096} {
		t.Run(fmt.Sprint(history), func(t *testing.T) {
			e, snapshot, left, right, merged := convergenceFixture(t, history)
			for _, tc := range []struct {
				name string
				tips []Tip
				want int
			}{
				{"snapshot", []Tip{snapshot}, 1},
				{"duplicate-snapshot", []Tip{snapshot, snapshot}, 1},
				{"two-tips", []Tip{left, right}, 3},
				{"duplicate-tips", []Tip{right, left, right, left}, 3},
				{"merged", []Tip{merged}, 4},
			} {
				t.Run(tc.name, func(t *testing.T) {
					original := slices.Clone(tc.tips)
					d := newDag(e, logicalAddress("key"), "")
					d.nodes = make(map[Tip]*vertex)
					before, _, _ := e.DAGStats()
					paths, err := d.topoCollect(tc.tips)
					after, _, _ := e.DAGStats()

					if err != nil {
						t.Fatal(err)
					}

					if len(paths) != tc.want || after-before != uint64(tc.want) {
						t.Fatalf("visited %d vertices / %d pool reads, want %d independently of history", len(paths), after-before, tc.want)
					}

					if d.lcaTip != snapshot {
						t.Fatalf("common snapshot=%v, want %v", d.lcaTip, snapshot)
					}

					if !slices.Equal(tc.tips, original) {
						t.Fatal("modified caller's frontier")
					}
				})
			}
		})
	}
}

func BenchmarkTopoCollectConvergedSnapshot(b *testing.B) {
	for _, history := range []int{16, 4096} {
		b.Run(fmt.Sprint(history), func(b *testing.B) {
			e, _, left, right, _ := convergenceFixture(b, history)
			b.ReportAllocs()

			for b.Loop() {
				d := newDag(e, logicalAddress("key"), "")

				d.nodes = make(map[Tip]*vertex)
				if _, err := d.topoCollect([]Tip{left, right, left}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
