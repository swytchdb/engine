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
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

// A synthetic version of the el-0/el-4 incident, not a replay of its logs.
// el-4 has two state snapshots above a shared bind. el-0 still needs the
// bind and its own data to compare it with a concurrent, losing transaction.
// No verdict cache is supplied: reconstruction must derive the outcome.
type crossKeyHistory struct {
	engine             *Engine
	shared, competitor Tip
	data0, data4       Tip
	previous, latest   Tip
}

func newCrossKeyHistory(t *testing.T, gap bool) crossKeyHistory {
	t.Helper()

	log := newSnapshotLog()
	e := newSnapshotEngine(log)

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "el-0", "el-4")
	f := crossKeyHistory{engine: e}
	f.shared = closureBind(log, "shared", 1, []string{"el-0", "el-4"}, nil)
	bind, _ := e.residentEffect(f.shared)
	f.data0 = r(bind.GetTxnBind().GetKeys()[0].GetNewTip())
	f.data4 = r(bind.GetTxnBind().GetKeys()[1].GetNewTip())
	otherData := log.putEffect(&pb.Effect{
		Key: []byte("el-0"), TxnId: "competitor",
		Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("wrong"))},
	})
	f.competitor = log.putEffect(&pb.Effect{
		Key: []byte("el-0"), TxnId: "competitor", ForkChoiceHash: []byte{2},
		Deps: toPbRefs([]Tip{otherData}),
		Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
			Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte("el-0"), NewTip: toPbRef(otherData)}},
		}},
	})
	state := func(parent Tip) Tip {
		return log.putEffect(&pb.Effect{
			Key: []byte("el-4"), Deps: toPbRefs([]Tip{parent}),
			Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
				State: &pb.ReducedEffect{Scalar: scalarInsertRaw([]byte("100"))},
			}},
		})
	}

	parent := f.shared
	if gap {
		parent = log.putEffect(&pb.Effect{Key: []byte("el-4"), Deps: toPbRefs([]Tip{parent}), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}})
	}

	f.previous = state(parent)
	f.latest = state(f.previous)
	e.installIngestedTips(logicalAddress("el-0"), f.shared, f.competitor)
	e.installIngestedTips(logicalAddress("el-4"), f.latest)

	return f
}

func (f crossKeyHistory) compact(t *testing.T) {
	t.Helper()

	d := newDag(f.engine, logicalAddress("el-4"), "")

	if err := f.engine.reclaimHistory(d.key); err != nil {
		t.Fatal(err)
	}

	if err := d.prepare([]Tip{f.latest}); err != nil {
		t.Fatal(err)
	}

	if d.lcaTip != f.latest {
		t.Fatalf("el-4 LCA = %v, want %v", d.lcaTip, f.latest)
	}
}

// A private key can stop depending on the shared competition once its
// own frontier carries the settled outcome.
func (f crossKeyHistory) settle(t *testing.T) {
	t.Helper()

	outcomes := map[string]pb.Verdict{"shared": pb.Verdict_WON, "competitor": pb.Verdict_LOST}
	if err := f.engine.publishVerdict(logicalAddress("el-0"), outcomes, &pb.SubscriberSet{}, nil, nil); err != nil {
		t.Fatal(err)
	}
}

func TestCompactionPreservesOtherKeyBindOwnership(t *testing.T) {
	f := newCrossKeyHistory(t, false)
	p := f.engine

	shared := p.fixtureVertex(f.shared)
	if !p.HasProjection(logicalAddress("el-0"), f.shared) || !p.HasProjection(logicalAddress("el-4"), f.shared) {
		t.Fatal("missing initial shared projection")
	}

	f.compact(t)

	if p.fixtureVertex(f.shared) != shared || !p.HasProjection(logicalAddress("el-4"), f.shared) || !p.HasProjection(logicalAddress("el-4"), f.data4) {
		t.Fatal("unresolved el-0 bind lost its el-4 projection")
	}

	got, _, _, err := f.engine.GetSnapshot("el-0")
	if err != nil || string(got.GetScalar().GetRaw()) != "100" {
		t.Fatalf("unresolved read = %v, %v", got, err)
	}

	f.settle(t)
	f.compact(t)

	if p.fixtureVertex(f.shared) != shared {
		t.Fatal("el-4 compaction did not preserve el-0's reference to the shared bind")
	}

	if !p.HasProjection(logicalAddress("el-0"), f.shared) || p.HasProjection(logicalAddress("el-4"), f.shared) {
		t.Fatal("expected only el-0 to own the shared bind")
	}

	if _, ok := p.residentEffect(f.data4); ok {
		t.Fatal("el-4 data below both snapshots was not reclaimed")
	}

	for _, tip := range []Tip{f.data0, f.competitor, f.previous, f.latest} {
		if _, ok := p.residentEffect(tip); !ok {
			t.Fatalf("compaction reclaimed required vertex %v", tip)
		}
	}
	// el-0's own DAG remains complete after the other key's compaction.
	d := newDag(f.engine, logicalAddress("el-0"), "")
	if err := d.prepare(f.engine.index.Contains("el-0").Tips()); err != nil {
		t.Fatal(err)
	}

	if d.nodes[f.shared] == nil || d.nodes[f.data0] == nil {
		t.Fatal("el-0 no longer reaches its bind and data")
	}

	losers, choiceErr := f.engine.losersOnKey(logicalAddress("el-0"), nil, nil)
	if choiceErr != nil {
		t.Fatal(choiceErr)
	}

	if _, lost := losers["competitor"]; !lost || len(losers) != 1 {
		t.Fatalf("retained el-0 evidence gives losers %v, want only competitor", losers)
	}
	// Releasing the final key must release the shared envelope too.
	f.engine.dropFixtureDAG(logicalAddress("el-0"), nil)

	if _, ok := p.residentEffect(f.shared); ok {
		t.Fatal("shared bind leaked after both keys released their ownership")
	}
}

func TestBindReconstructionAfterOtherKeyCompaction(t *testing.T) {
	for _, gap := range []bool{false, true} {
		var baseline []*pb.ReducedEffect

		for _, compact := range []bool{false, true} {
			t.Run(fmt.Sprintf("gap=%t/compacted=%t", gap, compact), func(t *testing.T) {
				f := newCrossKeyHistory(t, gap)
				f.settle(t)

				if compact {
					f.compact(t)
				}
				// A strict batch exercises evidence discovery as well as value
				// reconstruction. Returning the competitor's value is also wrong.
				got, err := f.engine.GetSnapshots(context.Background(), []string{"el-0", "el-4"})
				if err != nil {
					t.Fatalf("reconstruct retained cross-key history: %v", err)
				}

				if len(got) != 2 {
					t.Fatalf("returned %d values, want 2", len(got))
				}

				for i, value := range got {
					if string(value.GetScalar().GetRaw()) != "100" {
						t.Errorf("key %d reconstructed %v, want shared transaction value 100", i, value)
					}

					if compact && (len(baseline) != len(got) || !proto.Equal(value, baseline[i])) {
						t.Errorf("key %d changed after reclamation: got %v, unreclaimed %v", i, value, baseline)
					}
				}

				if !compact {
					baseline = got
				}
			})
		}
	}
}

func TestCrossKeyClosureEquivalentDiscovery(t *testing.T) {
	transport := errors.New("peer unavailable")
	for _, tc := range []struct {
		name       string
		subscribed bool
		failure    error
	}{
		{name: "available", subscribed: true},
		{name: "unsubscribed", failure: transport},
		{name: "peer-absent", subscribed: true, failure: ErrEffectNotFound},
		{name: "cloud-absent", subscribed: true, failure: errTestProviderMiss},
		{name: "transport-failure", subscribed: true, failure: transport},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := newCrossKeyHistory(t, false)
			pool := source.engine
			noop := Tip{9, 1}
			putCutEffects(t, source.engine, map[Tip]*pb.Effect{
				noop: {Key: []byte("el-0"), Deps: toPbRefs([]Tip{source.shared}), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}},
			})

			var direct []Tip

			for _, ancestor := range []bool{false, true} {
				e := newTestEngine(nil)

				t.Cleanup(func() { _ = e.Close() })
				preSubscribe(e, "el-0")

				if tc.subscribed {
					preSubscribe(e, "el-4")
				}

				load := func(tip Tip) ([]byte, error) {
					if tip == source.data4 {
						if !tc.subscribed {
							t.Fatal("fetched the unsubscribed branch")
						}

						if tc.failure != nil {
							return nil, tc.failure
						}
					}

					eff, ok := pool.residentEffect(tip)
					if !ok {
						t.Fatalf("unexpected fetch %v", tip)
					}

					return wireEffect(eff), nil
				}

				e.broadcaster = &cutBroadcaster{load: load}

				incoming := source.shared
				if ancestor {
					incoming = noop
				}

				eff, _ := pool.residentEffect(incoming)

				op := newClosureOperation(e)
				if err := e.putIngested(incoming, eff, op.staged); err != nil {
					t.Fatal(err)
				}

				op.readOnly = true
				_, complete, err := op.run(logicalAddress("el-0"), []Tip{incoming}, false, false)

				wantFailure := tc.subscribed && tc.failure != nil
				if complete == wantFailure || errors.Is(err, ErrEffectNotFound) != wantFailure || (!wantFailure && err != nil) {
					t.Fatalf("ancestor=%t: complete=%t error=%v, want transport failure=%t", ancestor, complete, err, wantFailure)
				}

				var available []Tip

				for _, tip := range []Tip{source.shared, source.data0, source.data4} {
					_, resident := op.staged[tip]

					want := tip != source.data4 || tc.subscribed && tc.failure == nil
					if resident != want {
						t.Errorf("ancestor=%t: vertex %v resident=%t, want %t", ancestor, tip, resident, want)
					}

					if resident {
						available = append(available, tip)
					}
				}

				if ancestor && !slices.Equal(available, direct) {
					t.Errorf("ancestry discovery closure %v differs from direct receipt %v", available, direct)
				}

				op.release()

				direct = available
			}
		})
	}
}

// Folding a bind into another key's state does not prove that it won. The
// shared bind beats competitor on el-0, but loses to winner on el-4; therefore
// competitor must survive on el-0. The commit verdict survives folding.
func TestHistoricalBindRetainsOtherKeyLoss(t *testing.T) {
	f := newCrossKeyHistory(t, false)
	data, bind, snapshot, latest := Tip{2, 1}, Tip{2, 2}, Tip{2, 3}, Tip{2, 4}
	state := &pb.ReducedEffect{Scalar: scalarInsertRaw([]byte("other"))}
	receiveCutEffects(t, f.engine, map[Tip]*pb.Effect{
		data: {Key: []byte("el-4"), TxnId: "winner", Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("other"))}},
		bind: {
			Key: []byte("el-4"), TxnId: "winner", ForkChoiceHash: []byte{0}, Deps: toPbRefs([]Tip{data}),
			Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
				Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte("el-4"), NewTip: toPbRef(data)}},
			}},
		},
		snapshot: {Key: []byte("el-4"), Deps: toPbRefs([]Tip{f.latest, bind}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: state}}},
		latest:   {Key: []byte("el-4"), Deps: toPbRefs([]Tip{snapshot}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: state}}},
	})
	f.engine.installIngestedTips(logicalAddress("el-4"), latest)

	// As in flushTx, retain the result of the competition independently
	// of the data dependencies folded into the state snapshot.
	if err := f.engine.publishVerdict(logicalAddress("el-4"), map[string]pb.Verdict{
		"shared": pb.Verdict_LOST, "winner": pb.Verdict_WON,
	}, &pb.SubscriberSet{}, nil, nil); err != nil {
		t.Fatal(err)
	}

	got, err := f.engine.GetSnapshots(context.Background(), []string{"el-0", "el-4"})
	if err != nil {
		t.Fatal(err)
	}

	for i, want := range []string{"wrong", "other"} {
		if value := string(got[i].GetScalar().GetRaw()); value != want {
			t.Errorf("key %d reconstructed %q, want %q", i, value, want)
		}
	}
}

// Ingestion must close each subscribed key's branch of a shared bind without
// merging their value DAGs. Exercise both a directly received bind and a bind
// discovered in ancestry.
func TestBindIngestionClosesAllSubscribedKeys(t *testing.T) {
	for _, ancestor := range []bool{false, true} {
		for _, remote := range []bool{false, true} {
			t.Run(fmt.Sprintf("ancestor=%t/remote=%t", ancestor, remote), func(t *testing.T) {
				log := newSnapshotLog()
				base0 := log.putEffect(&pb.Effect{Key: []byte("el-0"), Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("old0"))}})
				base4 := log.putEffect(&pb.Effect{Key: []byte("el-4"), Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("old4"))}})

				keys := make([]*pb.TransactionalBindEffect_KeyBind, 0, 2)
				deps := make([]Tip, 0, 2)

				for i, key := range []string{"el-0", "el-4"} {
					consumed := toPbRefs([]Tip{[]Tip{base0, base4}[i]})
					data := log.putEffect(&pb.Effect{
						Key: []byte(key), TxnId: "shared", Deps: consumed,
						Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("100"))},
					})
					deps = append(deps, data)
					keys = append(keys, &pb.TransactionalBindEffect_KeyBind{
						Key: []byte(key), NewTip: toPbRef(data), ConsumedTips: consumed,
					})
				}

				bindTip := log.putEffect(&pb.Effect{
					Key: []byte("el-0"), TxnId: "shared", Deps: toPbRefs(deps),
					Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: keys}},
				})
				bind, _ := log.engine.residentEffect(bindTip)

				incomingTip, incoming := bindTip, bind
				if ancestor {
					incomingTip = log.putEffect(&pb.Effect{
						Key: []byte("el-0"), Deps: toPbRefs([]Tip{bindTip}),
						Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}},
					})
					incoming, _ = log.engine.residentEffect(incomingTip)
				}

				loads := make(map[Tip]int)

				var b Broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
					loads[tip]++

					eff, ok := log.engine.residentEffect(tip)
					if !ok {
						t.Fatalf("unexpected dependency fetch %v", tip)
					}

					return wireEffect(eff), nil
				}}

				e := newTestEngine(b)
				retainTestRecords(t, e)
				t.Cleanup(func() { _ = e.Close() })
				preSubscribe(e, "el-0", "el-4")

				notify := &pb.OffsetNotify{Origin: toPbRef(incomingTip), EffectData: wireEffect(incoming)}
				if remote {
					if _, err := e.HandleRemote(notify); err != nil {
						t.Fatal(err)
					}
				} else if err := e.handleBackfill(notify); err != nil {
					t.Fatal(err)
				}

				for i, key := range []string{"el-0", "el-4"} {
					if (remote && !ancestor) || i == 0 {
						requireCutTips(t, e.index.Contains(key).Tips(), []Tip{incomingTip})
					} else if e.index.Contains(key).Len() != 0 {
						t.Fatalf("discovery installed a frontier on %s", key)
					}

					data := r(bind.GetTxnBind().GetKeys()[i].GetNewTip())

					base := []Tip{base0, base4}[i]
					for _, tip := range []Tip{data, base} {
						if loads[tip] != 1 {
							t.Errorf("%s dependency %v fetched %d times during discovery", key, tip, loads[tip])
						}

						if got := Hooks.ApplyGetEffects(e, logicalAddress(key), false, tip)[tip]; got == nil {
							t.Errorf("unavailable %s dependency %v", key, tip)
						}
					}

					d := newDag(e, logicalAddress(key), "")
					if err := d.ingest([]Tip{bindTip}); err != nil {
						t.Fatal(err)
					}

					other := r(bind.GetTxnBind().GetKeys()[1-i].GetNewTip())
					if d.nodes[other] != nil {
						t.Errorf("%s DAG includes the other key's data %v", key, other)
					}
				}
			})
		}
	}
}
