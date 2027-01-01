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
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// The verdict fixture tests traversal order only. It does not assert that a
// production transaction can publish this exact history.
func TestAncestrySearchIndependentOfRootEnumeration(t *testing.T) {
	const key = "\x00booking"
	base, private := Tip{1, 1}, Tip{2, 1}
	bind, loss, fork := Tip{2, 2}, Tip{5, 1}, Tip{4, 1}
	effects := map[Tip]*pb.Effect{
		base: {IKey: []byte(key), ForkChoiceHash: []byte{4}},
		bind: {
			IKey: []byte(key), TxnId: "loser", ForkChoiceHash: []byte{2},
			Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
				Keys: []*pb.TransactionalBindEffect_KeyBind{{
					Key: []byte(key), NewTip: toPbRef(private), ConsumedTips: toPbRefs([]Tip{base}),
				}},
			}},
		},
		loss: {
			IKey: []byte(key), ForkChoiceHash: []byte{1},
			Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
				TxnVerdicts: map[string]pb.Verdict{"loser": pb.Verdict_LOST},
			}},
		},
		fork: {IKey: []byte(key), ForkChoiceHash: []byte{3}, Deps: toPbRefs([]Tip{bind})},
	}
	load := func(tip Tip) (*pb.Effect, error) {
		if effect := effects[tip]; effect != nil {
			return effect, nil
		}
		return nil, errors.New("unavailable")
	}

	first := newAncestrySearch(key, []Tip{loss, fork}, load).contains(base)
	second := newAncestrySearch(key, []Tip{fork, loss}, load).contains(base)
	if first != second {
		t.Fatalf("same candidate set yielded different ancestry: loss-first=%t fork-first=%t", first, second)
	}
	// The lower hash wins even when its node ID is higher. The effects are
	// supplied only by the loader, as they would be for a cold key.
	ordered := ancestryOrder([]Tip{fork, loss}, load)
	if len(ordered) != 2 || ordered[0] != loss || ordered[1] != fork {
		t.Fatalf("candidate order follows node IDs or input order: %v", ordered)
	}
	stack := appendAncestryStack(nil, []Tip{fork, loss}, load)
	if stack[len(stack)-1] != loss {
		t.Fatalf("walk did not visit lower fork-choice hash first: %v", stack)
	}
	parent := Tip{6, 1}
	effects[parent] = &pb.Effect{IKey: []byte(key), Deps: toPbRefs([]Tip{loss, fork})}
	first = newAncestrySearch(key, []Tip{parent}, load).contains(base)
	effects[parent].Deps = toPbRefs([]Tip{fork, loss})
	second = newAncestrySearch(key, []Tip{parent}, load).contains(base)
	if first != second {
		t.Fatalf("same dependencies yielded different ancestry: loss-first=%t fork-first=%t", first, second)
	}
}
