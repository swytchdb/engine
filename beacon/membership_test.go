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
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func testRoster(t testing.TB, e *effects.Engine) map[string]string {
	t.Helper()

	snapshot, _, err := e.NewReadOnlyContext().GetSnapshot(MembershipKey)
	if err != nil {
		t.Fatal(err)
	}

	roster, err := MembershipFromSnap(snapshot)
	if err != nil {
		t.Fatal(err)
	}

	return roster.Members().Values()
}

func TestMembershipCopyOnWrite(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		t.Run(map[bool]string{false: "raw", true: "compressed"}[compressed], func(t *testing.T) {
			e := effects.NewEngine(effects.EngineConfig{CompressValues: compressed})

			t.Cleanup(func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			})

			const (
				other   = ^uint64(0)
				address = "10.0.0.1:7379"
				changed = "10.0.0.1:7380"
			)

			b := New(Config{NodeID: e.NodeID(), AdvertiseAddr: address}, e, nil)
			if err := b.publishMember(other, NewMember().SetAddr("peer:7379")); err != nil {
				t.Fatal(err)
			}

			before := testRoster(t, e)
			if len(before) != 1 || !strings.HasPrefix(before["18446744073709551615"], "__swytch:member:18446744073709551615-") {
				t.Fatalf("unexpected roster %v", before)
			}

			if err := b.registerSelf(); err != nil {
				t.Fatal(err)
			}

			id := strconv.FormatUint(uint64(e.NodeID()), 10)
			first := testRoster(t, e)[id]

			if err := b.publishMember(uint64(e.NodeID()), NewMember().SetAddr(changed)); err != nil {
				t.Fatal(err)
			}

			second := testRoster(t, e)[id]
			if first == second {
				t.Fatalf("update reused %q", first)
			}

			members, _, err := b.readMembership()
			if err != nil {
				t.Fatal(err)
			}

			if len(members) != 2 || members[other].Addr != "peer:7379" || members[uint64(e.NodeID())].Addr != changed {
				t.Fatalf("unexpected projection %v", members)
			}

			if err := b.unregisterSelf(false); err != nil {
				t.Fatal(err)
			}

			if got := testRoster(t, e); !maps.Equal(got, before) {
				t.Fatalf("departure changed other entries: %v, want %v", got, before)
			}

			// Even after departure, both roster versions remain readable.
			for key, want := range map[string]string{first: address, second: changed} {
				if !strings.HasPrefix(key, "__swytch:member:"+id+"-") {
					t.Fatalf("unexpected member key %q", key)
				}

				state, err := b.readMember(uint64(e.NodeID()), key)
				if err != nil {
					t.Fatal(err)
				}

				member, err := MemberFromSnap(state)
				if err != nil {
					t.Fatal(err)
				}

				if got := member.Addr(); got != want {
					t.Errorf("%s = %q, want %q", key, got, want)
				}
			}
		})
	}
}

func TestResolveMembership(t *testing.T) {
	roster := NewMembership()
	roster.Members().
		Set("bad", "__swytch:member:bad-1").
		Set("0", "__swytch:member:0-1").
		Set("01", "__swytch:member:01-1").
		Set("1", "__swytch:member:1-old").
		Set("2", "__swytch:member:2-new").
		Set("3", "__swytch:member:4-new").
		Set("4", "unrelated-key").
		Set("5", "__swytch:member:5-self").
		Set("6", "__swytch:member:6-")

	previous := map[uint64]MemberInfo{
		1: {NodeID: 1, Key: "__swytch:member:1-old", Addr: "peer:1"},
		2: {NodeID: 2, Key: "__swytch:member:2-old", Addr: "peer:2"},
	}
	read := func(_ uint64, key string) (*pb.ReducedEffect, error) {
		if key != "__swytch:member:2-new" {
			t.Fatalf("unexpected member read %q", key)
		}

		return NewMember().SetAddr("changed:2").Snapshot(), nil
	}

	got, err := resolveMembership(roster.Snapshot(), previous, 5, read)
	if err != nil {
		t.Fatal(err)
	}

	if len(got) != 2 || got[1].Key != previous[1].Key || got[1].Addr != previous[1].Addr || got[2].Addr != "changed:2" {
		t.Fatalf("unexpected resolution: %v", got)
	}

	empty, err := resolveMembership(nil, previous, 0, read)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty roster: %v, %v", empty, err)
	}
}

func TestBeaconMemberDeclaration(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{CompressValues: true})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	capabilities := []string{"redis", "custom.plugin/v2", "dashboard"}
	location := []string{"eu", "fin", "DC2", "row12", "rack5"}
	cfg := Config{
		NodeID: e.NodeID(), AdvertiseAddr: "peer:7380",
		Capabilities: slices.Clone(capabilities), Location: slices.Clone(location),
	}
	b := New(cfg, e, nil)
	cfg.Capabilities[0], cfg.Location[1] = "changed", "changed"

	if err := b.registerSelf(); err != nil {
		t.Fatal(err)
	}

	var err error

	b.members, b.memberTips, err = b.readMembership()
	if err != nil {
		t.Fatal(err)
	}

	for range 2 {
		members := b.Members()
		if len(members) != 1 || !slices.Equal(members[0].Capabilities, capabilities) || !slices.Equal(members[0].Location, location) {
			t.Fatalf("unexpected member declaration: %+v", members)
		}

		members[0].Capabilities[0], members[0].Location[0] = "changed", "changed"
	}
}

func TestUnchangedMembershipDoesNotCopy(t *testing.T) {
	b := &Beacon{members: make(map[uint64]MemberInfo), memberTips: []effects.Tip{{1, 2}}}
	for id := range uint64(256) {
		b.members[id] = MemberInfo{NodeID: id, Addr: "peer:7380"}
	}

	// No peer manager: unchanged membership must not rebuild its connections.
	if allocs := testing.AllocsPerRun(100, func() { b.syncMembership(b.members, b.memberTips) }); allocs != 0 {
		t.Fatalf("unchanged membership allocated %g times", allocs)
	}
}
