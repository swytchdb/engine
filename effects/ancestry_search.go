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
	"cmp"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Order independent candidates by the same fork-choice hashes used by DAG
// traversal. Use the caller's provider so cold effects also participate.
func ancestryOrder(tips []Tip, load func(Tip) (*pb.Effect, error)) []Tip {
	if len(tips) < 2 {
		return tips
	}

	ordered := make([]dagTip, 0, len(tips))
	for _, tip := range tips {
		eff, _ := load(tip)
		ordered = append(ordered, dagTip{tip: tip, eff: eff})
	}
	slices.SortFunc(ordered, func(a, b dagTip) int {
		if order := compareDagTips(a, b); order != 0 {
			return order
		}
		if order := cmp.Compare(a.tip[0], b.tip[0]); order != 0 {
			return order
		}
		return cmp.Compare(a.tip[1], b.tip[1])
	})

	result := make([]Tip, len(ordered))
	for i, candidate := range ordered {
		result[i] = candidate.tip
	}
	return result
}

// Ancestry walks pop from the end of their stack, so push later fork-choice
// candidates first. The caller retains ownership of its input slice.
func appendAncestryStack(stack, candidates []Tip, load func(Tip) (*pb.Effect, error)) []Tip {
	ordered := ancestryOrder(candidates, load)
	for i := len(ordered) - 1; i >= 0; i-- {
		stack = append(stack, ordered[i])
	}
	return stack
}

// ancestrySearch answers multiple reachability questions from the same roots
// with one lazy, key-scoped traversal. Missing vertices terminate a branch;
// only real dependency edges establish reachability. Keep it local to a check
// so a later check can retry history that was unavailable during this one.
type ancestrySearch struct {
	losses recordedLosses
	key    string
	load   func(Tip) (*pb.Effect, error)
	seen   map[Tip]bool
	stack  []Tip
}

func newAncestrySearch(key string, roots []Tip, load func(Tip) (*pb.Effect, error)) *ancestrySearch {
	s := &ancestrySearch{key: key, load: load, seen: make(map[Tip]bool)}
	ordered := ancestryOrder(roots, load)
	for i := len(ordered) - 1; i >= 0; i-- {
		s.push(ordered[i])
	}

	return s
}

func (s *ancestrySearch) push(tip Tip) {
	if tip == (Tip{}) || s.seen[tip] {
		return
	}

	s.seen[tip] = true
	s.stack = append(s.stack, tip)
}

func (s *ancestrySearch) contains(target Tip) bool {
	if target == (Tip{}) {
		return false
	}

	if s.seen[target] {
		return true
	}

	for len(s.stack) != 0 {
		tip := s.stack[len(s.stack)-1]
		s.stack = s.stack[:len(s.stack)-1]

		eff, err := s.load(tip)
		if err != nil || (eff.GetTxnBind() == nil && string(eff.GetIKey()) != s.key) {
			continue
		}

		s.losses.observe(eff)

		var deps []Tip
		for ref := range s.losses.deps(s.key, eff) {
			deps = append(deps, r(ref))
		}
		ordered := ancestryOrder(deps, s.load)
		for i := len(ordered) - 1; i >= 0; i-- {
			s.push(ordered[i])
		}

		if s.seen[target] {
			return true
		}
	}

	return false
}
