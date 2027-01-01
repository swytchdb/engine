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
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

type admissionArrivalBroadcaster struct {
	mockBroadcaster

	arrive func()
}

// Membership is sampled between preflight and the final admission check.
func (b *admissionArrivalBroadcaster) PeerIDs() []pb.NodeID {
	if arrive := b.arrive; arrive != nil {
		b.arrive = nil
		arrive()
	}

	return b.mockBroadcaster.PeerIDs()
}

// Observing an unbound reader's NOOP does not observe its later bind. Its
// consumed base differs from our observation. Check the bind itself.
func TestAdmissionHonorsReadBind(t *testing.T) {
	for _, late := range []bool{false, true} {
		for _, wrapped := range []bool{false, true} {
			t.Run(fmt.Sprintf("late=%t/wrapped=%t", late, wrapped), func(t *testing.T) {
				e := newTxnTestEngine(nil)
				defer func() { _ = e.Close() }()

				historicalTestWrite(t, e, map[string]string{"k": "base"}, false)
				base := e.index.Contains("k").Tips()[0]
				receive := func(tip Tip, eff *pb.Effect) {
					eff.NodeId = tip[0]
					eff.Hlc = sTs(int64(tip[1]))
					eff.ForkChoiceHash = ComputeForkChoiceHash(pb.NodeID(tip[0]), eff.GetHlc())

					data, err := MarshalEffect(eff)
					if err != nil {
						t.Fatal(err)
					}

					if _, err = e.HandleRemote(BuildOffsetNotify(pb.NodeID(tip[0]), tip, eff, data, nil)); err != nil {
						t.Fatal(err)
					}
				}
				observation := Tip{7, 100}

				record := &pb.Effect{Key: []byte("k"), NodeId: observation[0], Hlc: sTs(100), ForkChoiceHash: ComputeForkChoiceHash(7, sTs(100)), TxnId: "reader", Deps: toPbRefs([]Tip{base}), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}}
				defer pinTestRecord(t, e, observation, record)()

				writer := e.NewContext()
				writer.BeginTx()

				if err := writer.Emit(scalarSet("k", "writer")); err != nil {
					t.Fatal(err)
				}

				arrived := false

				arrive := func() {
					arrived = true
					reader := Tip{7, 101}
					receive(reader, &pb.Effect{Key: []byte("k"), TxnId: "reader", Deps: toPbRefs([]Tip{observation}), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
						OriginatorNodeId: 7, TxnHlc: sTs(101), Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte("k"), NewTip: toPbRef(observation), ConsumedTips: toPbRefs([]Tip{base})}},
					}}})

					if wrapped {
						receive(Tip{7, 102}, &pb.Effect{Key: []byte("k"), Deps: toPbRefs([]Tip{reader}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
							TxnVerdicts: map[string]pb.Verdict{"reader": pb.Verdict_WON}, OutstandingSubscribers: &pb.SubscriberSet{},
						}}})
					}

					if e.hasWritesSince(logicalAddress("k"), []Tip{observation}, writer.txnID) {
						t.Fatal("read-only bind dirtied write-only validation")
					}
				}
				if late {
					// Deliver the competing bind while the writer freezes membership.
					e.broadcaster = &admissionArrivalBroadcaster{arrive: arrive}
				} else {
					arrive()
				}

				published := false

				e.SetOnLocalEffect(func(_ Tip, eff *pb.Effect) {
					if eff.GetTxnBind() != nil {
						published = true
					}
				})

				err := writer.Flush()

				var detail *TxnAbortError

				stage := "preflight"
				if late {
					stage = "publication"
				}

				if !errors.As(err, &detail) || detail.Stage != stage || detail.CompetingTxn != "reader" ||
					detail.TxnID == "" || detail.Evidence != (Tip{7, 101}) || detail.Reason != "shared_key_fallback" {
					t.Fatalf("missing admission details: %+v", detail)
				}

				if !arrived || !errors.Is(err, ErrTxnAborted) || published {
					t.Fatalf("arrival=%t flush=%v published=%t", arrived, err, published)
				}
			})
		}
	}
}

func TestAdmissionStopsAtConsumedFrontier(t *testing.T) {
	for _, depth := range []int{16, 256, 2048} {
		t.Run(fmt.Sprint(depth), func(t *testing.T) {
			e, binds, _ := backfillHistory(depth, []string{"k"})
			defer func() { _ = e.Close() }()

			past := binds[len(binds)-1]
			e.updateIndex(logicalAddress("k"), nil, past)

			ours := Tip{99, 1}
			check := e.newAdmissionCheck(logicalAddress("k"), []Tip{past}, "ours", ours)
			loads := 0

			check.load = func(tip Tip) (*pb.Effect, error) {
				loads++

				if tip != ours {
					t.Fatalf("admission opened consumed history at %v", tip)
				}

				return e.getEffect(logicalAddress("k"), tip)
			}
			if check.changed() || loads != 0 {
				t.Fatal("unchanged frontier required history")
			}

			local := residentScalarSet("k", "ours")

			local.TxnId, local.Deps = "ours", toPbRefs([]Tip{past})
			if err := e.putFixture(ours, local); err != nil {
				t.Fatal(err)
			}

			e.updateIndex(logicalAddress("k"), e.index.Contains("k"), ours)

			if check.changed() || loads != 1 {
				t.Fatalf("publication recheck loaded %d effects", loads)
			}

			if check.changed() || loads != 1 {
				t.Fatal("repeated check reopened validated history")
			}
		})
	}
}

func TestAdmissionDisjointReadBindDoesNotHideEarlierCompetitor(t *testing.T) {
	for _, earlier := range []bool{false, true} {
		t.Run(fmt.Sprint(earlier), func(t *testing.T) {
			log := newSnapshotLog()

			e := newSnapshotEngine(log)
			defer func() { _ = e.Close() }()

			base := log.putEffect(scalarSet("k", "base"))
			readBind := func(txn string, row int64, dep Tip) Tip {
				observation := log.putEffect(&pb.Effect{Key: []byte("k"), TxnId: txn, Deps: toPbRefs([]Tip{dep}), Kind: &pb.Effect_Observation{Observation: &pb.ObservationEffect{
					Predicate: &pb.Predicate{Kind: pb.Predicate_CMP, Col: 0, Op: pb.PredicateCmpOp_CMP_EQ, Literal: &pb.TypedValue{Kind: pb.TypedValue_INT, IntVal: row}},
				}}})

				return log.putEffect(&pb.Effect{Key: []byte("k"), TxnId: txn, Deps: toPbRefs([]Tip{observation}), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
					Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte("k"), NewTip: toPbRef(observation), ConsumedTips: toPbRefs([]Tip{dep})}},
				}}})
			}

			dep := base
			if earlier {
				dep = readBind("earlier", 2, base)
			}

			current := readBind("disjoint", 1, dep)
			ours := log.putEffect(&pb.Effect{Key: []byte("k"), TxnId: "ours", Deps: toPbRefs([]Tip{base}), Kind: &pb.Effect_RowWrite{RowWrite: &pb.RowWriteEffect{
				Kind: pb.RowWriteEffect_INSERT, Columns: []*pb.TypedValue{{Kind: pb.TypedValue_INT, IntVal: 2}},
			}}})

			e.updateIndex(logicalAddress("k"), nil, current)

			check := e.newAdmissionCheck(logicalAddress("k"), []Tip{base}, "ours", ours)
			if got := check.changed(); got != earlier {
				t.Fatalf("rejected=%t want=%t competitor=%s", got, earlier, check.competingTxn)
			}
		})
	}
}

// A missing competing tip, or a missing operation of a resident bind,
// cannot be evidence of disjointness. Neither should start a peer request.
func TestAdmissionMissingEvidenceIsLocal(t *testing.T) {
	for _, resident := range []bool{false, true} {
		t.Run(fmt.Sprint(resident), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				t.Fatalf("admission fetched %v", tip)

				return nil, ErrEffectNotFound
			}}

			remote, absent := Tip{2, 2}, Tip{2, 1}
			if resident {
				bind := &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{
					{Key: []byte("k"), NewTip: toPbRef(absent)},
				}}
				putCutEffects(t, e, map[Tip]*pb.Effect{remote: {
					Key: []byte("k"), TxnId: "r", Kind: &pb.Effect_TxnBind{TxnBind: bind},
				}})
			}

			e.updateIndex(logicalAddress("k"), nil, remote)

			if !e.newAdmissionCheck(logicalAddress("k"), nil, "ours", Tip{1, 1}).changed() {
				t.Fatal("missing evidence admitted")
			}
		})
	}
}
