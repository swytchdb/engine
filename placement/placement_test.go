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

package placement_test

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	. "github.com/swytchdb/engine/placement"
	"github.com/swytchdb/engine/placement/config"
)

var earth = Path{"earth"}

func TestLevels(t *testing.T) {
	a, b := Path{"earth", "eu", "dc1"}, Path{"earth", "us", "dc1"}
	for level, want := range []Path{earth, {"earth", "eu"}, a} {
		got, ok := a.Domain(uint32(level))
		if !ok || !slices.Equal(got, want) || !a.Within(want) {
			t.Fatalf("level %d: %v", level, got)
		}
	}

	if !a.Shares(b, 0) || a.Shares(b, 1) || a.Shares(b, 2) || earth.Shares(earth, 1) || a.Within(Path{"eu"}) {
		t.Fatal("domain identity")
	}

	members := Population{4: {Location: a}, 2: {Location: a}, 1: {Location: b}, 3: {Location: earth}}

	groups := members.Group(2)
	if len(groups) != 2 || !slices.Equal(groups[0].Members, []uint64{2, 4}) || !slices.Equal(groups[1].Members, []uint64{1}) {
		t.Fatal(groups)
	}
}

func holders(counts ...int) Population {
	m := Population{}

	for i, count := range counts {
		for range count {
			m[uint64(len(m)+1)] = Member{Location: Path{"earth", fmt.Sprint(i)}, Available: true, Holder: true}
		}
	}

	return m
}

func TestPlacement(t *testing.T) {
	p, err := config.NewRules().ResolvePolicy("key")
	if err != nil {
		t.Fatal(err)
	}

	if !EvaluatePlacement(p, earth, Population{42: {Location: earth, Available: true, Holder: true}}).Satisfied() {
		t.Fatal("default")
	}

	for _, tc := range []struct {
		d, f             uint32
		counts           []int
		domains, missing int
	}{
		{0, 0, nil, 1, 1},
		{0, 1, []int{2}, 1, 1},
		{0, 1, []int{3}, 0, 0},
		{1, 0, []int{0, 1, 0, 1, 1}, 0, 0},
		{1, 1, []int{9}, 2, 6},
		{1, 1, []int{3, 3, 3}, 0, 0},
		{1, 1, []int{3, 1, 2, 2}, 2, 2},
		{1, 2, []int{5, 5, 4}, 1, 1},
		{2, 2, nil, 5, 25},
	} {
		p.SetLevel(1).SetD(tc.d).SetF(tc.f)

		got := EvaluatePlacement(p, earth, holders(tc.counts...))
		if got.Satisfied() != (tc.missing == 0) || got.MissingHolders != tc.missing || got.MissingDomains != tc.domains {
			t.Errorf("%+v: %+v", tc, got)
		}
	}
}

func TestAvailability(t *testing.T) {
	m := holders(10)

	p := config.NewPolicy().SetF(1)
	for _, id := range []uint64{1, 8, 2, 3, 5, 7, 10, 6} {
		if !EvaluatePlacement(p, earth, m).Satisfied() {
			t.Fatalf("before losing %d", id)
		}

		member := m[id]
		member.Available = false
		m[id] = member
	}

	if r := EvaluatePlacement(p, earth, m); r.MissingHolders != 1 || len(r.Candidates) != 0 {
		t.Fatal(r)
	}
}

func TestReplication(t *testing.T) {
	fi, nl, us := Path{"earth", "eu", "fi"}, Path{"earth", "eu", "nl"}, Path{"earth", "us", "va"}
	blocked := Path{"earth", "eu", "fi", "dc4"}
	p := config.NewPolicy().SetRelative(true).SetRelativeLevel(1).SetLevel(1).SetF(1)

	euOK, usOK := Eligibility(p, fi), Eligibility(p, us)
	if !euOK(nl) || euOK(us) || !usOK(us) || usOK(nl) || Eligibility(p, earth)(fi) {
		t.Fatal("relative scope")
	}

	p.SetRelative(false)

	if err := p.Allow().SetPath("Europe", Path{"earth", "eu"}); err != nil {
		t.Fatal(err)
	}

	if ok := Eligibility(p, us); !ok(fi) || ok(us) {
		t.Fatal("absolute scope")
	}

	if err := p.Deny().SetPath("excluded", blocked); err != nil {
		t.Fatal(err)
	}

	if err := p.Allow().SetPath("Virginia", us); err != nil {
		t.Fatal(err)
	}

	if ok := Eligibility(p, us); !ok(us) || ok(blocked) || !ok(nl) {
		t.Fatal("absolute composition")
	}

	p.SetRelative(true)

	m := Population{
		1: {Location: fi, Available: true, Holder: true},
		2: {Location: nl, Available: true},
		3: {Location: us, Available: true, Holder: true},
		4: {Location: blocked, Available: true},
	}
	if r := EvaluatePlacement(p, fi, m); r.MissingHolders != 2 || !slices.Equal(r.Candidates, []uint64{2}) {
		t.Fatal(r)
	}

	if r := Durability(p).Evaluate(Witnesses{1: fi}); r.MissingHolders != 1 {
		t.Fatal(r)
	}
}

func TestPartitionRecruitment(t *testing.T) {
	p := config.NewPolicy().SetF(1)
	healed := Population{}

	for _, base := range []uint64{0, 3} {
		side := Population{}
		for id := base + 1; id <= base+3; id++ {
			side[id] = Member{Location: earth, Holder: id == base+1, Available: true}
		}

		r := EvaluatePlacement(p, earth, side)
		if r.Satisfied() || !slices.Equal(r.Candidates, []uint64{base + 2, base + 3}) {
			t.Fatal(r)
		}

		for _, id := range r.Candidates {
			m := side[id]
			m.Holder = true
			side[id] = m
		}

		if !EvaluatePlacement(p, earth, side).Satisfied() {
			t.Fatal(side)
		}

		maps.Copy(healed, side)
	}

	if r := EvaluatePlacement(p, earth, healed); !r.Satisfied() || len(r.Candidates) != 0 || len(healed) != 6 {
		t.Fatal(r)
	}
}

func TestCompleteAchievableDomain(t *testing.T) {
	p := config.NewPolicy().SetLevel(1).SetF(1)

	m := holders(2, 1, 1)
	for _, id := range []uint64{5, 6} {
		m[id] = Member{Location: m[3].Location, Available: true}
	}

	if r := EvaluatePlacement(p, earth, m); r.MissingHolders != 1 || !slices.Equal(r.Candidates, []uint64{5, 6}) {
		t.Fatal(r)
	}
}

func TestDurability(t *testing.T) {
	p := config.NewPolicy().SetLevel(1).SetD(1).SetF(1)
	target := Durability(p)

	m := holders(3, 3, 3)
	if !EvaluatePlacement(p, earth, m).Satisfied() {
		t.Fatal("placement")
	}
	// Check all 512 witness subsets against independent per-domain counts.
	for mask := range 512 {
		var counts [3]int

		witnesses := Witnesses{}

		for id, member := range m {
			if mask&(1<<(id-1)) != 0 {
				witnesses[id] = member.Location
				counts[(id-1)/3]++
			}
		}

		slices.Sort(counts[:])

		r := target.Evaluate(witnesses)
		if target.Confirm(witnesses) != r.Satisfied() {
			t.Fatalf("confirmation disagrees for %09b", mask)
		}

		if r.Satisfied() != (counts[1] >= 2) || r.MissingHolders != max(0, 2-counts[1])+max(0, 2-counts[2]) || len(r.Candidates) > 0 {
			t.Fatalf("mask %09b: %+v", mask, r)
		}
	}
}

func TestDistinctLevelZeroDomains(t *testing.T) {
	eu, olympus := Path{"earth", "eu"}, Path{"mars", "olympus"}
	m := Population{
		1: {Location: eu, Available: true, Holder: true},
		2: {Location: olympus, Available: true, Holder: true},
	}

	p := config.NewPolicy().SetD(1)
	if r := EvaluatePlacement(p, eu, m); r.QualifyingDomains != 2 || r.MissingDomains != 1 {
		t.Fatal(r)
	}

	if r := Durability(p).Evaluate(Witnesses{1: eu, 2: olympus}); !r.Satisfied() {
		t.Fatal(r)
	}

	p.SetD(0).SetRelative(true).SetRelativeLevel(0)

	for _, origin := range []Path{eu, olympus} {
		if r := EvaluatePlacement(p, origin, m); r.QualifyingDomains != 1 {
			t.Fatal(r)
		}
	}
}

func TestIndependentWitnesses(t *testing.T) {
	p := config.NewPolicy().SetF(1)
	m := holders(3)
	m[2] = Member{Location: earth, Holder: true}
	witnesses := Witnesses{1: earth}

	witnesses[1] = earth
	if Durability(p).Confirm(witnesses) {
		t.Fatal("duplicate witness")
	}

	witnesses[2] = earth
	if !Durability(p).Confirm(witnesses) || EvaluatePlacement(p, earth, m).Satisfied() {
		t.Fatal("unreachable witness must count only for durability")
	}

	p.SetLevel(2).SetD(1).SetF(0)

	if Durability(p).Confirm(witnesses) {
		t.Fatal("short declarations")
	}

	witnesses[1] = Path{"earth", "eu", "dc1"}

	witnesses[2] = Path{"earth", "us", "dc1"}
	if !Durability(p).Confirm(witnesses) {
		t.Fatal("distinct parents")
	}
}

func TestBoundaryAndMinimum(t *testing.T) {
	fi := Path{"earth", "eu", "fi"}
	nl := Path{"earth", "eu", "nl"}
	m := Population{
		1: {Location: fi, Available: true, Holder: true},
		2: {Location: fi, Available: true, Holder: true},
		3: {Location: fi, Available: true, Holder: true},
		4: {Location: nl, Available: true, Holder: true},
		5: {Location: nl, Available: true},
		6: {Location: nl, Available: true},
	}

	p := config.NewPolicy().SetF(1).SetRelative(true).SetRelativeLevel(1)
	for _, level := range []uint32{0, 2} {
		p.SetLevel(level)

		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}

		if r := EvaluatePlacement(p, fi, m); !r.Satisfied() || len(r.Candidates) != 0 {
			t.Fatal(r)
		}
	}

	p.SetD(1)

	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}

	if r := EvaluatePlacement(p, fi, m); r.MissingDomains != 2 || r.MissingHolders != 5 || !slices.Equal(r.Candidates, []uint64{5, 6}) {
		t.Fatal(r)
	}
}

func TestRecruitmentMustReduceDeficit(t *testing.T) {
	p := config.NewPolicy().SetF(1).SetLevel(1)
	m := holders(2)

	m[3] = Member{Location: Path{"earth", "other"}, Available: true}
	if r := EvaluatePlacement(p, earth, m); r.MissingHolders != 1 || len(r.Candidates) != 0 {
		t.Fatal(r)
	}
}

func BenchmarkConfirmDurability(b *testing.B) {
	p, err := config.PolicyFromSnap(config.NewPolicy().SetLevel(1).SetD(1).SetF(1).Snapshot())
	if err != nil {
		b.Fatal(err)
	}

	w := Witnesses{1: {"earth", "eu"}, 2: {"earth", "eu"}, 3: {"earth", "us"}, 4: {"earth", "us"}}
	target := Durability(p)

	b.ReportAllocs()

	for b.Loop() {
		if !target.Confirm(w) {
			b.Fatal("insufficient")
		}
	}
}

func TestDefaultWitness(t *testing.T) {
	target := Durability(config.NewPolicy())
	if target.Confirm(nil) || target.Evaluate(nil).Satisfied() {
		t.Fatal("missing witness")
	}

	w := Witnesses{1: earth}
	if !target.Confirm(w) || !target.Evaluate(w).Satisfied() {
		t.Fatal("one witness suffices")
	}

	w[2] = Path{"mars"}
	if r := target.Evaluate(w); r.QualifyingDomains != 2 {
		t.Fatal(r)
	}
}
