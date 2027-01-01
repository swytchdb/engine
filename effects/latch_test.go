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
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func TestLatchHistories(t *testing.T) {
	const latch, add, set = pb.MergeRule_LATCH, pb.MergeRule_ADDITIVE_INT, pb.MergeRule_LAST_WRITE_WINS

	type write struct {
		rule    pb.MergeRule
		value   int64
		parents []int
	}
	for _, tc := range []struct {
		name   string
		writes []write
		tips   []int
		want   int64
		rule   pb.MergeRule
	}{
		{"default", []write{{latch, 10, nil}}, []int{0}, 10, latch},
		{"explicit zero", []write{{set, 0, nil}, {latch, 10, []int{0}}}, []int{1}, 0, set},
		{"existing delta", []write{{add, 2, nil}, {latch, 10, []int{0}}}, []int{1}, 2, add},
		{"consume default", []write{{latch, 10, nil}, {add, 2, []int{0}}}, []int{1}, 12, set},
		{"competing delta", []write{{latch, 10, nil}, {add, 2, nil}}, []int{0, 1}, 12, set},
		{"explicit replacement", []write{{latch, 10, nil}, {set, 7, nil}}, []int{0, 1}, 7, set},
		{"sequential defaults", []write{{latch, 10, nil}, {latch, 20, []int{0}}}, []int{1}, 10, latch},
		{"shared default", []write{{latch, 10, nil}, {add, 5, []int{0}}, {add, 5, []int{0}}}, []int{1, 2}, 20, set},
		{"shared absolute", []write{{set, 10, nil}, {add, 5, []int{0}}, {add, 5, []int{0}}}, []int{1, 2}, 20, set},
		{"competing defaults", []write{{latch, 10, nil}, {latch, 20, nil}}, []int{0, 1}, 10, latch},
		{"join then default", []write{{add, 2, nil}, {add, 5, nil}, {latch, 10, []int{0, 1}}}, []int{2}, 7, add},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, lexical := range []bool{false, true} {
				for _, reverseHash := range []bool{false, true} {
					log := newSnapshotLog()

					tips := make([]Tip, 0, len(tc.writes))
					for i, w := range tc.writes {
						deps := make([]Tip, 0, len(w.parents))
						for _, j := range w.parents {
							deps = append(deps, tips[j])
						}

						data := &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Merge: w.rule, Value: &pb.DataEffect_IntVal{IntVal: w.value}}
						if lexical {
							data.Collection = pb.CollectionKind_KEYED
							data.LexicalOrder = true
							data.Id = []byte("x")
						}

						hash := byte(i + 1)
						if reverseHash {
							hash = 255 - hash
						}

						tips = append(tips, log.putEffect(&pb.Effect{Key: []byte("value"), NodeId: uint64(i + 1), Hlc: sTs(int64(i + 1)), ForkChoiceHash: []byte{hash}, Deps: toPbRefs(deps), Kind: &pb.Effect_Data{Data: data}}))
					}

					frontier := make([]Tip, 0, len(tc.tips))
					for _, i := range tc.tips {
						frontier = append(frontier, tips[i])
					}

					for range 2 {
						eng := newSnapshotEngine(log)

						slices.Reverse(frontier)
						eng.index.Insert("value", nil, keytrie.NewTipSet(frontier...))

						state, _, _, err := eng.GetSnapshot("value")
						if err != nil {
							t.Fatal(err)
						}

						data := state.GetScalar()
						if lexical {
							if state.GetMerge() != pb.MergeRule_LEXICAL || len(state.GetOrderedElements()) != 1 {
								t.Fatal(state)
							}

							data = state.GetOrderedElements()[0].GetData()
						} else if state.GetMerge() != tc.rule {
							t.Fatal(state)
						}

						want := tc.want
						if tc.name == "competing defaults" && reverseHash {
							want = 20
						}

						if data.GetMerge() != tc.rule || data.GetIntVal() != want {
							t.Fatalf("lexical=%v reverseHash=%v: got %s(%d), want %s(%d)", lexical, reverseHash, data.GetMerge(), data.GetIntVal(), tc.rule, want)
						}
					}
				}
			}
		})
	}
}

// Start at a serialized snapshot boundary and reconstruct a later fork,
// including a delete racing a default that already observed the old value.
func TestLatchSnapshotBoundary(t *testing.T) {
	for _, rootRule := range []pb.MergeRule{pb.MergeRule_LATCH, pb.MergeRule_ADDITIVE_INT} {
		log := newSnapshotLog()
		eng := newSnapshotEngine(log)
		write := func(rule pb.MergeRule, n int64) *pb.Effect {
			return &pb.Effect{Key: []byte("counter"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Merge: rule, Value: &pb.DataEffect_IntVal{IntVal: n}}}}
		}
		seed := ReduceBranch([]*pb.Effect{write(rootRule, 10)})
		root := log.putEffect(&pb.Effect{Key: []byte("counter"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: seed}}})
		put := func(eff *pb.Effect, hash byte, deps ...Tip) Tip {
			eff.ForkChoiceHash = []byte{hash}
			eff.Deps = toPbRefs(deps)

			return log.putEffect(eff)
		}
		a := put(write(pb.MergeRule_ADDITIVE_INT, 5), 1, root)
		b := put(write(pb.MergeRule_ADDITIVE_INT, 5), 2, root)
		read := func(tips ...Tip) *pb.ReducedEffect {
			state, _, err := eng.reconstruct(logicalAddress("counter"), tips, "")
			if err != nil {
				t.Fatal(err)
			}

			return state
		}

		want := rootRule
		if want == pb.MergeRule_LATCH {
			want = pb.MergeRule_LAST_WRITE_WINS
		}

		state := read(a, b)
		if state.GetMerge() != want || state.GetScalar().GetIntVal() != 20 {
			t.Fatal(state)
		}

		del := write(pb.MergeRule_LAST_WRITE_WINS, 0)
		del.GetData().Op = pb.EffectOp_REMOVE_OP
		removed := put(del, 1, a, b)

		stale := put(write(pb.MergeRule_LATCH, 99), 2, a, b)
		if state := read(removed, stale); state.GetScalar() != nil {
			t.Fatal("stale default resurrected a deleted value", state)
		}

		fresh := put(write(pb.MergeRule_LATCH, 42), 3, removed, stale)
		if state := read(fresh); state.GetMerge() != pb.MergeRule_LATCH || state.GetScalar().GetIntVal() != 42 {
			t.Fatal(state)
		}
	}
}

func TestLatchInWinningBindAtFork(t *testing.T) {
	log := newSnapshotLog()
	eng := newSnapshotEngine(log)

	put := func(eff *pb.Effect, hash byte, deps ...Tip) Tip {
		eff.Key = []byte("counter")
		eff.ForkChoiceHash = []byte{hash}
		eff.Hlc = sTs(int64(hash))
		eff.NodeId = 1
		eff.Deps = toPbRefs(deps)

		return log.putEffect(eff)
	}
	delta := put(&pb.Effect{Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 2)}}, 1)
	def := put(&pb.Effect{TxnId: "defaults", Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_LATCH, 10)}}, 2)
	plus := put(&pb.Effect{TxnId: "defaults", Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 3)}}, 3, def)
	bind := put(&pb.Effect{TxnId: "defaults", Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{TxnHlc: sTs(2), OriginatorNodeId: 1, Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte("counter"), NewTip: toPbRef(plus)}}}}}, 4)
	eng.index.Insert("counter", nil, keytrie.NewTipSet(delta, bind))

	state, _, _, err := eng.GetSnapshot("counter")
	if err != nil || state.GetMerge() != pb.MergeRule_LAST_WRITE_WINS || state.GetScalar().GetIntVal() != 15 {
		t.Fatalf("snapshot: %v, error: %v", state, err)
	}
}
