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
	"sync"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func residentFrontierEffect(id uint64, deps ...uint64) *pb.Effect {
	eff := frontierEffect(id, deps...)
	eff.IKey = []byte(logicalAddress("k"))

	return eff
}

func frontierEffect(id uint64, deps ...uint64) *pb.Effect {
	eff := &pb.Effect{
		Key: []byte("k"), NodeId: 7, Hlc: sTs(int64(id)),
		Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 1)},
	}

	eff.ForkChoiceHash = ComputeForkChoiceHash(7, eff.GetHlc())
	for _, dep := range deps {
		eff.Deps = append(eff.Deps, toPbRef(Tip{7, dep}))
	}

	return eff
}

// Deliver the payload inline, then advertise its tip through NACK recovery.
func (e *Engine) handleBackfill(notify *pb.OffsetNotify) error {
	tip := r(notify.GetOrigin())

	eff, err := parseWireEffect(notify.GetEffectData())
	if err != nil {
		return err
	}

	op := newClosureOperation(e)
	defer op.release()

	if err := e.putIngested(tip, eff, op.staged); err != nil {
		return err
	}

	return op.publishBatch(ingestedFrontiers{string(eff.GetIKey()): {tip: {}}}, nil)
}

func TestBackfillFrontierMissingLink(t *testing.T) {
	e := newSnapshotEngine(nil)
	preSubscribe(e, "k")

	for _, id := range []uint64{1, 3} {
		eff := frontierEffect(id)
		if id == 3 {
			eff = frontierEffect(id, 2)
		}

		if err := e.handleBackfill(&pb.OffsetNotify{Origin: toPbRef(Tip{7, id}), EffectData: wireEffect(eff)}); err != nil {
			t.Fatal(err)
		}
	}

	requireFrontier(t, e, Tip{7, 1}, Tip{7, 3})

	if err := e.handleBackfill(&pb.OffsetNotify{Origin: toPbRef(Tip{7, 2}), EffectData: wireEffect(frontierEffect(2, 1))}); err != nil {
		t.Fatal(err)
	}

	requireFrontier(t, e, Tip{7, 3})
}

func TestBackfillFrontierConcurrentDelivery(t *testing.T) {
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote=%t", remote), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			preSubscribe(e, "k")

			const writers, length = 4, 32

			want := make([]Tip, 0, writers)

			var wg sync.WaitGroup

			for writer := range writers {
				want = append(want, Tip{7, uint64(writer*length + length)})

				wg.Go(func() {
					for i := length; i > 0; i-- {
						id := uint64(writer*length + i)

						eff := frontierEffect(id)
						if i > 1 {
							eff = frontierEffect(id, id-1)
						}

						notify := &pb.OffsetNotify{Origin: toPbRef(Tip{7, id}), EffectData: wireEffect(eff)}

						var err error
						if remote {
							_, err = e.HandleRemote(notify)
						} else {
							err = e.handleBackfill(notify)
						}

						if err != nil {
							t.Error(err)

							return
						}
					}
				})
			}

			wg.Wait()
			// Reverse delivery can leave redundant ancestors in the frontier.
			// Every chain head must survive and every tip must have been delivered.
			got := e.index.Contains("k")
			if !got.ContainsAll(want) {
				t.Fatalf("frontier %v missing one or more heads %v", got.Tips(), want)
			}

			for _, tip := range got.Tips() {
				if tip[0] != 7 || tip[1] == 0 || tip[1] > writers*length {
					t.Fatalf("frontier contains undelivered tip %v", tip)
				}
			}

			state, _, _, err := e.GetSnapshot("k")
			if err != nil || state.GetScalar().GetIntVal() != writers*length {
				t.Fatalf("concurrent recovered value = %v, error = %v", state, err)
			}
		})
	}
}

func TestBackfillFrontierBindKeys(t *testing.T) {
	for _, canonical := range []string{"k", "other"} {
		for _, advanced := range []bool{false, true} {
			t.Run(fmt.Sprintf("canonical=%s/advanced=%t", canonical, advanced), func(t *testing.T) {
				e := newSnapshotEngine(nil)
				preSubscribe(e, "k", "other")
				e.broadcaster = &mockBroadcaster{}
				other := frontierEffect(2)
				other.Key, other.IKey = []byte("other"), []byte(logicalAddress("other"))
				bind := frontierEffect(3)
				bind.Key, bind.IKey = []byte(canonical), []byte(logicalAddress(canonical))
				bind.Kind = &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
					Keys: []*pb.TransactionalBindEffect_KeyBind{
						{Key: []byte(logicalAddress("k")), NewTip: toPbRef(Tip{7, 1})},
						{Key: []byte(logicalAddress("other")), NewTip: toPbRef(Tip{7, 2})},
					},
				}}
				child := frontierEffect(4, 3)

				child.Key, child.IKey = []byte("other"), []byte(logicalAddress("other"))
				for i, eff := range []*pb.Effect{residentFrontierEffect(1), other, bind, child} {
					if err := e.putFixture(Tip{7, uint64(i + 1)}, eff); err != nil {
						t.Fatal(err)
					}
				}

				otherWant := Tip{7, 3}
				if advanced {
					otherWant = Tip{7, 4}
					e.index.Insert("other", e.index.Contains("other"), keytrie.NewTipSet(otherWant))
				}

				_ = e.HandleNack(&pb.NackNotify{Key: []byte(logicalAddress("k")), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, 3})}}})
				requireFrontier(t, e, Tip{7, 3})

				got := e.index.Contains("other")
				if !advanced && got.Len() != 0 || advanced && (got.Len() != 1 || !got.Contains(otherWant)) {
					t.Fatalf("other-key frontier = %v, want %v", got.Tips(), otherWant)
				}
			})
		}
	}
}

// Inspect the published tips without warming a cold projection.
func publishedTips(t testing.TB, e *Engine, key string) *keytrie.TipSet {
	t.Helper()

	current := e.index.Contains(key)
	if !current.IsStub() {
		return current
	}

	tips := Hooks.ApplyGetFrontier(e, logicalAddress(key), true)
	if len(tips) == 0 {
		t.Fatalf("no frontier for cold key %q", key)
	}

	return keytrie.NewTipSet(tips...)
}

func requireFrontier(t *testing.T, e *Engine, want ...Tip) {
	t.Helper()

	got := publishedTips(t, e, "k")
	if got.Len() != len(want) || !got.ContainsAll(want) {
		t.Fatalf("frontier = %v, want %v", got.Tips(), want)
	}
}

// Recovery must cache ancestry without turning it into independent tips. Check
// the index and the outgoing advertisement before a read can prune stale tips.
func TestBackfillFrontierSingleAdvertisedTip(t *testing.T) {
	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprintf("cached=%t", cached), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			preSubscribe(e, "k")

			bc := &frontierBroadcaster{fetchable: make(map[Tip][]byte), fetched: make(map[Tip]bool)}
			e.broadcaster = bc

			const n = 128
			for id := uint64(1); id <= n; id++ {
				eff := frontierEffect(id)
				if id > 1 {
					eff.Deps = toPbRefs([]Tip{{7, id - 1}})
				}

				tip := Tip{7, id}

				bc.fetchable[tip] = wireEffect(eff)
				if cached {
					eff.IKey = []byte(logicalAddress("k"))
					if err := e.putFixture(tip, eff); err != nil {
						t.Fatal(err)
					}
				}
			}

			if cached {
				e.index.Insert("k", nil, keytrie.NewTipSet(Tip{7, n}))
			}

			nack := &pb.NackNotify{Key: []byte(logicalAddress("k")), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, n})}}}
			for range 3 {
				_ = e.HandleNack(nack)
				requireFrontier(t, e, Tip{7, n})

				out := e.buildEnrichedNack(logicalAddress("k"), nil, e.index.Contains("k").Tips())
				if len(out.GetTips()) != 1 || len(out.GetTipDetails()) != 1 || r(out.GetTips()[0]) != (Tip{7, n}) {
					t.Fatalf("recovery advertised ancestors as current tips: %v", out.GetTips())
				}
			}

			for id := uint64(1); id <= n; id++ {
				if _, ok := e.residentEffect(Tip{7, id}); !ok {
					t.Fatalf("recovery omitted ancestor %d", id)
				}
			}

			e.broadcaster = nil

			state, _, _, err := e.GetSnapshot("k")
			if err != nil || state.GetScalar().GetIntVal() != n {
				t.Fatalf("recovered value = %v, error = %v", state, err)
			}
		})
	}
}

// Two concurrent branches share a root: 1 -> 2 -> 4 and 1 -> 3.
// Even when a child arrives before its missing parent, or an ancestor is
// redelivered after its descendants, only 3 and 4 belong in the frontier.
func TestBackfillFrontierDeliveryOrder(t *testing.T) {
	effects := []*pb.Effect{frontierEffect(1), frontierEffect(2, 1), frontierEffect(3, 1), frontierEffect(4, 2)}

	for _, remote := range []bool{false, true} {
		var visit func([]int, []int)

		visit = func(order, remaining []int) {
			if len(remaining) > 0 {
				for i, id := range remaining {
					visit(append(slices.Clone(order), id), slices.Delete(slices.Clone(remaining), i, i+1))
				}

				return
			}

			t.Run(fmt.Sprintf("remote=%t/order=%v", remote, order), func(t *testing.T) {
				e := newSnapshotEngine(nil)
				preSubscribe(e, "k")

				deliver := func(id int) {
					t.Helper()

					notify := &pb.OffsetNotify{Key: []byte("k"), Origin: toPbRef(Tip{7, uint64(id + 1)}), EffectData: wireEffect(effects[id])}

					var err error
					if remote {
						_, err = e.HandleRemote(notify)
					} else {
						err = e.handleBackfill(notify)
					}

					if err != nil {
						t.Fatal(err)
					}
				}
				for _, id := range order {
					deliver(id)
				}

				requireFrontier(t, e, Tip{7, 3}, Tip{7, 4})

				for _, id := range []int{3, 2, 1, 0} {
					deliver(id)
					requireFrontier(t, e, Tip{7, 3}, Tip{7, 4})
				}

				state, _, _, err := e.GetSnapshot("k")
				if err != nil || state.GetScalar().GetIntVal() != 4 {
					t.Fatalf("recovered branches = %v, error = %v", state, err)
				}
			})
		}
		visit(nil, []int{0, 1, 2, 3})
	}
}
