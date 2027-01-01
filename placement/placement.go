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

// Package placement evaluates one caller-supplied view of a key's protection.
// It retains no state. The caller supplies the original location of the key
// instance, even when evaluating it from a different member.
package placement

import (
	"cmp"
	"slices"
)

// Path is nonempty. Level zero is the first component (normally "earth").
type Path []string

func (p Path) Domain(level uint32) (Path, bool) {
	if uint64(level) >= uint64(len(p)) {
		return nil, false
	}

	n := int(level) + 1

	return p[:n:n], true
}

func (p Path) Within(domain Path) bool {
	return len(domain) > 0 && len(p) >= len(domain) && slices.Equal(p[:len(domain)], domain)
}

func (p Path) Shares(other Path, level uint32) bool {
	d, ok := p.Domain(level)

	return ok && other.Within(d)
}

// FaultPolicy supplies the counting parameters of a validated policy.
type FaultPolicy interface {
	Level() uint32
	D() uint32
	F() uint32
}

// Policy is a read-only view implemented by the generated config.Policy.
type Policy interface {
	FaultPolicy
	Relative() bool
	RelativeLevel() uint32
	Permitted() []Path
	Prohibited() []Path
}

// Eligibility returns the hard constraint for creation and replication.
// A short origin cannot establish a relative boundary.
func Eligibility(p Policy, origin Path) func(Path) bool {
	relative, level := p.Relative(), p.RelativeLevel()
	allowed, denied := p.Permitted(), p.Prohibited()

	return func(location Path) bool {
		return len(location) > 0 && (!relative || origin.Shares(location, level)) &&
			(len(allowed) == 0 || slices.ContainsFunc(allowed, location.Within)) &&
			!slices.ContainsFunc(denied, location.Within)
	}
}

// Population borrows immutable locations. Include available nonholders
// only if the caller considers them candidates for recruitment.
type Population map[uint64]Member

type Member struct {
	Location          Path
	Available, Holder bool
}

type Domain struct {
	Path    Path
	Members []uint64
}

// Group omits declarations too short to establish the requested domain.
// Group order is lexical by full path, then numeric by member ID.
func (members Population) Group(level uint32) []Domain {
	var ids []uint64

	for id, m := range members {
		if _, ok := m.Location.Domain(level); ok {
			ids = append(ids, id)
		}
	}

	slices.SortFunc(ids, func(a, b uint64) int {
		x, _ := members[a].Location.Domain(level)

		y, _ := members[b].Location.Domain(level)
		if c := slices.Compare(x, y); c != 0 {
			return c
		}

		return cmp.Compare(a, b)
	})

	var groups []Domain

	for _, id := range ids {
		path, _ := members[id].Location.Domain(level)
		if len(groups) == 0 || !slices.Equal(groups[len(groups)-1].Path, path) {
			groups = append(groups, Domain{Path: path})
		}

		g := &groups[len(groups)-1]
		g.Members = append(g.Members, id)
	}

	return groups
}

// Report describes a minimum. MissingHolders counts additions in the
// best existing domains, including whole domains still to be established.
// Candidates are suggestions and never count as established protection.
type Report struct {
	RequiredDomains, PerDomain                        int
	QualifyingDomains, MissingDomains, MissingHolders int
	Candidates                                        []uint64
}

func (r Report) Satisfied() bool { return r.RequiredDomains > 0 && r.MissingDomains == 0 }

// Prefix IDs are local to one evaluation. A label and its parent's ID
// identify a domain without copying, joining or sorting paths.
type prefix struct {
	parent int
	label  string
}
type domains map[prefix]int

func (d domains) id(path Path) int {
	parent := 0
	for _, label := range path {
		k := prefix{parent, label}

		id := d[k]
		if id == 0 {
			id = len(d) + 1
			d[k] = id
		}

		parent = id
	}

	return parent
}

// Count missing holders in the best partial domains first. The histogram
// only grows to the largest observed partial count, even for large budgets.
func (r *Report) deficit(counts map[int]int) {
	var frequency []int

	for _, count := range counts {
		if count >= r.PerDomain {
			r.QualifyingDomains++
		} else {
			for len(frequency) <= count {
				frequency = append(frequency, 0)
			}

			frequency[count]++
		}
	}

	r.MissingDomains = max(0, r.RequiredDomains-r.QualifyingDomains)
	r.MissingHolders = r.MissingDomains * r.PerDomain

	remaining := r.MissingDomains
	for i := len(frequency) - 1; i > 0 && remaining > 0; i-- {
		used := min(remaining, frequency[i])
		r.MissingHolders -= used * i
		remaining -= used
	}
}

// Witnesses contains distinct holders already qualified by the caller for
// this write and replication scope. Locations are borrowed and immutable.
type Witnesses map[uint64]Path

// DurabilityTarget is the computed witness threshold. It holds no Graph
// references and can be reused across writes governed by the same policy.
type DurabilityTarget struct {
	level              uint32
	domains, perDomain int
}

func Durability(p FaultPolicy) DurabilityTarget {
	return DurabilityTarget{p.Level(), int(p.D()) + 1, int(p.F()) + 1}
}

// Confirm stops at the first sufficient subset, without calculating deficits.
func (t DurabilityTarget) Confirm(w Witnesses) bool {
	if t.domains == 1 && t.perDomain == 1 {
		for _, path := range w {
			if _, ok := path.Domain(t.level); ok {
				return true
			}
		}

		return false
	}

	return t.domains > 0 && t.count(w, make(map[int]int), t.domains) == t.domains
}

// Evaluate reports the exact counts across all supplied witnesses.
func (t DurabilityTarget) Evaluate(w Witnesses) Report {
	counts := make(map[int]int)
	t.count(w, counts, 0)
	r := Report{RequiredDomains: t.domains, PerDomain: t.perDomain}
	r.deficit(counts)

	return r
}

// A zero stopAt requests a complete census.
func (t DurabilityTarget) count(w Witnesses, counts map[int]int, stopAt int) int {
	ids := make(domains)
	qualified := 0

	for _, path := range w {
		domain, ok := path.Domain(t.level)
		if !ok {
			continue
		}

		id := ids.id(domain)

		counts[id]++
		if counts[id] == t.perDomain {
			qualified++
			if qualified == stopAt {
				break
			}
		}
	}

	return qualified
}

// EvaluatePlacement counts available eligible holders. Only a shortfall
// requires inspecting potential recruits.
func EvaluatePlacement(p Policy, origin Path, members Population) Report {
	level := p.Level()
	r := Report{RequiredDomains: 2*int(p.D()) + 1, PerDomain: 2*int(p.F()) + 1}
	eligible := Eligibility(p, origin)
	ids := make(domains)
	counts := make(map[int]int)

	for _, m := range members {
		if !m.Holder || !m.Available || !eligible(m.Location) {
			continue
		}

		if domain, ok := m.Location.Domain(level); ok {
			counts[ids.id(domain)]++
		}
	}

	r.deficit(counts)

	if r.Satisfied() {
		return r
	}

	type gap struct {
		path       Path
		need       int
		candidates []uint64
	}

	var gaps []gap

	byDomain := make(map[int]int)

	for id, m := range members {
		if !m.Available || !eligible(m.Location) {
			continue
		}

		path, ok := m.Location.Domain(level)
		if !ok {
			continue
		}

		d := ids.id(path)

		need := r.PerDomain - counts[d]
		if need <= 0 {
			continue
		}

		i, found := byDomain[d]
		if !found {
			i = len(gaps)
			byDomain[d] = i

			gaps = append(gaps, gap{path: path, need: need})
		}

		if !m.Holder {
			gaps[i].candidates = append(gaps[i].candidates, id)
		}
	}
	// Prefer the smallest attainable gap, then the fewest new holders.
	residual := func(g gap) int { return max(0, g.need-len(g.candidates)) }

	slices.SortFunc(gaps, func(a, b gap) int {
		if c := cmp.Compare(residual(a), residual(b)); c != 0 {
			return c
		}

		if c := cmp.Compare(a.need, b.need); c != 0 {
			return c
		}

		return slices.Compare(a.path, b.path)
	})

	for _, g := range gaps[:min(len(gaps), r.MissingDomains)] {
		slices.Sort(g.candidates)
		r.Candidates = append(r.Candidates, g.candidates[:min(g.need, len(g.candidates))]...)
	}

	return r
}
