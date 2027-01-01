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

package beacon

import (
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func unchangedRoster(t testing.TB, count int) *Beacon {
	t.Helper()

	e := effects.NewEngine(effects.EngineConfig{})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	b := New(Config{NodeID: e.NodeID()}, e, nil)
	for i := range count {
		if err := b.publishMember(uint64(i+1), NewMember().SetAddr("127.0.0.1:7380")); err != nil {
			t.Fatal(err)
		}
	}

	var err error

	b.members, _, err = b.readMembership()
	if err != nil || len(b.members) != count {
		t.Fatalf("initial roster: %d members, want %d, err=%v", len(b.members), count, err)
	}

	return b
}

// Compare the whole refresh with the work required to acquire its references.
// The engine's reconstruction cost depends on history length. An unchanged
// roster should add no per-member allocations for declarations or routes.
func TestUnchangedMembershipRefreshAllocations(t *testing.T) {
	const count = 32

	b := unchangedRoster(t, count)
	refs := testing.AllocsPerRun(50, func() {
		snapshot, _, err := b.engine.NewReadOnlyContext().GetSnapshot(MembershipKey)
		if err != nil {
			t.Fatal(err)
		}

		roster, err := MembershipFromSnap(snapshot)
		if err != nil || len(roster.Members().Values()) != count {
			t.Fatalf("invalid roster: %v", err)
		}
	})
	refresh := testing.AllocsPerRun(50, func() {
		if err := b.refreshTopology(); err != nil {
			t.Fatal(err)
		}
	})

	// AllocsPerRun counts process-wide allocations. Allow small variations
	// between samples, but even one extra allocation per member is a regression.
	if refresh-refs >= count {
		t.Fatalf("unchanged refresh = %g allocations, acquiring references = %g", refresh, refs)
	}
}

// Measure the whole unchanged-projection path, including snapshot reads.
func BenchmarkMembershipRefresh(b *testing.B) {
	for _, count := range []int{1, 32, 256} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			beacon := unchangedRoster(b, count)
			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				if err := beacon.refreshTopology(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkParseMembership(b *testing.B) {
	roster := NewMembership()
	for i := 1; i <= 256; i++ {
		roster.Members().Set(fmt.Sprint(i), fmt.Sprintf("__swytch:member:%d-1", i))
	}

	snapshot := roster.Snapshot()
	member := NewMember().SetAddr("127.0.0.1:7380").Snapshot()
	read := func(uint64, string) (*pb.ReducedEffect, error) { return member, nil }

	b.ReportAllocs()

	for b.Loop() {
		if _, err := resolveMembership(snapshot, nil, 0, read); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseLiteralAddrs(b *testing.B) {
	for _, input := range []string{"127.0.0.1:7380", "127.0.0.1,127.0.0.2,127.0.0.3"} {
		b.Run(input, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				parseLiteralAddrs(input, 7380)
			}
		})
	}
}
