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
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
	"google.golang.org/protobuf/proto"
)

// Both the ancestry stream and the single-record fallback use load.
// A successful stream costs one call. An unresolved boundary costs one
// attempt via each path, even when publication has to retry.
type cutBroadcaster struct {
	mockBroadcaster

	load func(Tip) ([]byte, error)
}

func (b *cutBroadcaster) FetchAncestryForKey(_ string, ref *pb.EffectRef, _ ...Tip) (map[Tip][]byte, error) {
	data, err := b.load(r(ref))

	return map[Tip][]byte{r(ref): data}, err
}

func residentCutEffect(tip Tip, deps ...Tip) *pb.Effect {
	eff := cutEffect(tip, deps...)
	eff.IKey = []byte(logicalAddress("k"))

	return eff
}

func cutEffect(tip Tip, deps ...Tip) *pb.Effect {
	return &pb.Effect{
		Key: []byte("k"), NodeId: tip[0], Deps: toPbRefs(deps),
		ForkChoiceHash: []byte{byte(tip[0]), byte(tip[1])},
		Kind:           &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 1)},
	}
}

func putCutEffects(t *testing.T, e *Engine, effects map[Tip]*pb.Effect) {
	t.Helper()
	storeCutEffects(t, effects, e.putFixture)
}

// Receipt of an advertised branch makes its records available without
// granting creation ownership to a projection before publication.
func receiveCutEffects(t *testing.T, e *Engine, effects map[Tip]*pb.Effect) {
	t.Helper()

	records := make(Effects)

	storeCutEffects(t, effects, func(tip Tip, eff *pb.Effect) error {
		records[tip] = eff

		return nil
	})
	supplyRecords(t, e, records)
}

func storeCutEffects(t *testing.T, effects map[Tip]*pb.Effect, put func(Tip, *pb.Effect) error) {
	t.Helper()

	for tip, eff := range effects {
		resident := proto.Clone(eff).(*pb.Effect)
		if err := prepareEffectAddress(resident); err != nil {
			t.Fatal(err)
		}

		if err := put(tip, resident); err != nil {
			t.Fatal(err)
		}
	}
}

func requireCutTips(t *testing.T, got, want []Tip) {
	t.Helper()

	set := keytrie.NewTipSet(got...)
	if len(got) != len(want) || !set.ContainsAll(want) {
		t.Fatalf("frontier = %v, want %v", got, want)
	}
}

func TestFrontierCutDominanceStillResolvesBoundary(t *testing.T) {
	old, middle, newest, gone := Tip{7, 1}, Tip{8, 1}, Tip{9, 1}, Tip{6, 1}

	transport := errors.New("peer unavailable")
	for _, failure := range []error{ErrEffectNotFound, errTestProviderMiss, transport} {
		for _, tips := range [][]Tip{{old, newest, middle}, {newest, middle, old}} {
			e := newSnapshotEngine(nil)
			putCutEffects(t, e, map[Tip]*pb.Effect{
				old: cutEffect(old, gone), middle: cutEffect(middle, old), newest: cutEffect(newest, middle),
			})

			loads := 0
			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				loads++

				if tip != gone {
					t.Fatalf("unexpected boundary %v", tip)
				}

				return nil, failure
			}}
			got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), tips)
			_ = e.Close()

			requireCutTips(t, got, []Tip{newest})

			if complete || !errors.Is(err, ErrEffectNotFound) {
				t.Fatalf("boundary %v: complete=%t error=%v", failure, complete, err)
			}

			if loads != 1 {
				t.Fatalf("new history boundary %v fetched %d times", failure, loads)
			}
		}
	}
}

func TestFrontierCutDependencyOrderUsesForkChoice(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse=%t", reverse), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			missing, old, middle, root := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}, Tip{7, 4}
			left, right, merged := Tip{7, 5}, Tip{8, 4}, Tip{7, 7}
			snapshot := cutEffect(root, middle)
			snapshot.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
				State: &pb.ReducedEffect{Scalar: scalarInsertRaw([]byte("base"))},
			}}
			other := cutEffect(right, middle)
			other.ForkChoiceHash = []byte{0}

			deps := []Tip{left, right}
			if reverse {
				slices.Reverse(deps)
			}

			putCutEffects(t, e, map[Tip]*pb.Effect{
				old: cutEffect(old, missing), middle: cutEffect(middle, old),
				root: snapshot, left: cutEffect(left, root), right: other,
				merged: cutEffect(merged, deps...),
			})
			// The right branch bypasses this marked snapshot. Its older
			// predecessor remains available so the test checks order only.
			e.vertex(logicalAddress("k"), root).MarkRoot()

			var fetched []Tip

			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				fetched = append(fetched, tip)
				if tip != missing {
					t.Fatalf("unexpected fetch %v", tip)
				}

				return wireEffect(cutEffect(missing)), nil
			}}

			got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{merged})
			if err != nil || !complete {
				t.Fatalf("closure incomplete: frontier=%v error=%v", got, err)
			}

			requireCutTips(t, got, []Tip{merged})

			if !slices.Equal(fetched, []Tip{missing}) {
				t.Fatalf("dependency traversal ignored fork choice: fetched=%v", fetched)
			}
		})
	}
}

func TestFrontierCutSingleTipLoadsRequiredHistory(t *testing.T) {
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote=%t", remote), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			preSubscribe(e, "k")

			loads := make(map[Tip]int)
			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				loads[tip]++
				switch tip {
				case (Tip{7, 2}):
					return wireEffect(frontierEffect(2, 1)), nil
				case (Tip{7, 1}):
					return wireEffect(frontierEffect(1)), nil
				default:
					t.Fatalf("unexpected fetch %v", tip)

					return nil, ErrEffectNotFound
				}
			}}
			notify := &pb.OffsetNotify{Origin: toPbRef(Tip{7, 3}), EffectData: wireEffect(frontierEffect(3, 2))}

			var err error
			if remote {
				_, err = e.HandleRemote(notify)
			} else {
				err = e.handleBackfill(notify)
			}

			if err != nil {
				t.Fatal(err)
			}

			requireFrontier(t, e, Tip{7, 3})

			for _, tip := range []Tip{{7, 1}, {7, 2}} {
				if _, resident := e.residentEffect(tip); !resident || loads[tip] != 1 {
					t.Fatalf("after ingestion: dependency %v resident=%t loads=%d", tip, resident, loads[tip])
				}
			}

			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				t.Fatalf("reconstruction fetched %v after ingestion", tip)

				return nil, ErrEffectNotFound
			}}

			state, _, err := e.reconstruct(logicalAddress("k"), []Tip{{7, 3}}, "")
			if err != nil || state.GetScalar().GetIntVal() != 3 {
				t.Fatalf("reconstruction: state=%v error=%v", state, err)
			}
		})
	}
}

func TestFrontierCutDiscoversUnrelatedRemoteHistories(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	a, b := Tip{7, 3}, Tip{8, 3}
	putCutEffects(t, e, map[Tip]*pb.Effect{
		a: cutEffect(a, Tip{7, 2}), b: cutEffect(b, Tip{8, 2}),
	})

	fetched := make(map[Tip]int)
	e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		fetched[tip]++
		if tip[1] == 0 {
			return wireEffect(cutEffect(tip)), nil
		}

		return wireEffect(cutEffect(tip, Tip{tip[0], tip[1] - 1})), nil
	}}

	got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{b, a})
	requireCutTips(t, got, []Tip{a, b})

	if !complete || err != nil {
		t.Fatalf("exhausted separate regions: complete=%t error=%v", complete, err)
	}

	for _, node := range []uint64{7, 8} {
		for id := range uint64(3) {
			want := 1
			if got := fetched[Tip{node, id}]; got != want {
				t.Fatalf("boundary %v fetched %d times, want %d", Tip{node, id}, got, want)
			}
		}
	}
}

func TestFrontierCutResidentPhasePrecedesRemoteLoads(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	a, b, x, y := Tip{7, 3}, Tip{8, 3}, Tip{7, 2}, Tip{8, 2}
	putCutEffects(t, e, map[Tip]*pb.Effect{
		a: cutEffect(a, x), x: cutEffect(x, Tip{7, 1}),
		b: cutEffect(b, y), y: cutEffect(y, Tip{8, 1}),
	})

	op := newClosureOperation(e)
	defer op.release()

	_, edges := countClosureWork(op)
	e.broadcaster = &cutBroadcaster{load: func(Tip) ([]byte, error) {
		for dep, parent := range map[Tip]Tip{x: a, y: b} {
			if edges[[2]Tip{parent, dep}] == 0 {
				t.Fatalf("remote load began before resident edge %v -> %v was visited", parent, dep)
			}
		}

		return nil, ErrEffectNotFound
	}}

	if _, _, err := op.publish(logicalAddress("k"), []Tip{a, b}, false); !errors.Is(err, ErrEffectNotFound) {
		t.Fatal(err)
	}

	requireFrontier(t, e, a, b)
}

func TestFrontierCutDownwardEncounterDiscoversEstablishedCut(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	x, middle, established, separate := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}, Tip{9, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{
		x: cutEffect(x), middle: cutEffect(middle, x),
		established: cutEffect(established, middle), separate: cutEffect(separate),
	})
	// Reverse links arise by establishing this region, not by fabricating
	// arbitrary upward edges in the fixture.
	e.installIngestedTips(logicalAddress("k"), established, separate)
	requireFrontier(t, e, established, separate)

	incoming, gap := Tip{8, 2}, Tip{8, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{incoming: cutEffect(incoming, gap)})

	loads := 0
	e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		loads++

		if tip != gap {
			t.Fatalf("unexpected fetch %v", tip)
		}

		return wireEffect(cutEffect(gap, x)), nil
	}}

	// Reconcile the supplied unknown region. Reaching X downward discovers
	// the previously established tip through its resident reverse chain.
	got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{incoming, separate})
	requireCutTips(t, got, []Tip{incoming, separate})

	if !complete || err != nil || loads != 1 {
		t.Fatalf("joined history: complete=%t error=%v loads=%d", complete, err, loads)
	}
}

func TestFrontierCutReclaimedParentWithoutBoundary(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	x, middle, old, current, separate := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}, Tip{7, 4}, Tip{9, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{
		x: cutEffect(x), middle: cutEffect(middle, x), old: cutEffect(old, middle),
		separate: cutEffect(separate),
	})
	e.installIngestedTips(logicalAddress("k"), old, separate)
	receiveCutEffects(t, e, map[Tip]*pb.Effect{current: cutEffect(current, old)})
	e.installIngestedTips(logicalAddress("k"), current)
	requireFrontier(t, e, current, separate)

	// Retire payloads from the established region while X survives. Its
	// reverse link remains evidence; it does not own the retired parent.
	for _, tip := range []Tip{middle, old} {
		e.detach(logicalAddress("k"), tip)
	}

	incoming := Tip{8, 1}
	receiveCutEffects(t, e, map[Tip]*pb.Effect{incoming: cutEffect(incoming, x)})
	e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		if tip != old {
			t.Fatalf("reverse navigation fetched reclaimed parent %v", tip)
		}

		return nil, ErrEffectNotFound
	}}

	got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{incoming, current, separate})
	requireCutTips(t, got, []Tip{incoming, current, separate})

	if complete || !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("no root was established: complete=%t error=%v", complete, err)
	}
}

func TestFrontierCutSharedBindNavigationStaysOnItsKey(t *testing.T) {
	for _, reclaim := range []bool{false, true} {
		t.Run(fmt.Sprintf("reclaimed=%t", reclaim), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			kRoot, otherRoot, bind := Tip{7, 1}, Tip{8, 1}, Tip{9, 1}
			kTip, otherTip, separate := Tip{7, 2}, Tip{8, 2}, Tip{10, 1}
			shared := cutEffect(bind)
			shared.Kind = &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
				Keys: []*pb.TransactionalBindEffect_KeyBind{
					{Key: []byte("k"), NewTip: toPbRef(kRoot)},
					{Key: []byte("other"), NewTip: toPbRef(otherRoot)},
				},
			}}
			otherBase, otherParent := cutEffect(otherRoot), cutEffect(otherTip, bind)
			otherBase.Key, otherParent.Key = []byte("other"), []byte("other")
			putCutEffects(t, e, map[Tip]*pb.Effect{
				kRoot: cutEffect(kRoot), otherRoot: otherBase, bind: shared,
				kTip: cutEffect(kTip, bind), otherTip: otherParent, separate: cutEffect(separate),
			})
			// Establish the other key first, so its reverse link is stored first.
			e.installIngestedTips(logicalAddress("other"), otherTip, otherRoot)
			e.installIngestedTips(logicalAddress("k"), kTip, separate)

			if reclaim {
				e.detach(logicalAddress("other"), otherTip)
			}

			incoming := Tip{11, 1}
			receiveCutEffects(t, e, map[Tip]*pb.Effect{incoming: cutEffect(incoming, bind)})
			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				t.Fatalf("key-scoped resident closure unexpectedly fetched %v", tip)

				return nil, ErrEffectNotFound
			}}
			// Publication must retain the existing frontier on k even when the
			// shared bind's sole reverse hint belongs to the other key. Production
			// supplies current tips; it does not recover them through reverse hints.
			e.installIngestedTips(logicalAddress("k"), incoming)
			requireFrontier(t, e, incoming, kTip, separate)
		})
	}
}

func TestFrontierCutSnapshotLabelsPreserveDirectedClosure(t *testing.T) {
	for mask := range 8 {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("snapshots=%03b/reverse=%t", mask, reverse), func(t *testing.T) {
				e := newSnapshotEngine(nil)
				defer func() { _ = e.Close() }()

				x, a, middle, b := Tip{7, 1}, Tip{8, 1}, Tip{9, 1}, Tip{9, 2}

				nodes := map[Tip]*pb.Effect{
					x: cutEffect(x), a: cutEffect(a, x), middle: cutEffect(middle, x), b: cutEffect(b, middle),
				}
				for bit, tip := range []Tip{x, middle, b} {
					if mask&(1<<bit) != 0 {
						nodes[tip].Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
					}
				}

				putCutEffects(t, e, nodes)

				tips := []Tip{a, middle, b}
				if reverse {
					slices.Reverse(tips)
				}

				e.installIngestedTips(logicalAddress("k"), tips...)
				// B consumes middle. Meeting at X does not consume A or B.
				requireFrontier(t, e, a, b)
			})
		}
	}
}

func TestFrontierCutProviderMissDoesNotCloseBoundary(t *testing.T) {
	transport := errors.New("peer unavailable")
	for _, failure := range []error{ErrEffectNotFound, errTestProviderMiss, transport} {
		t.Run(failure.Error(), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			a, b, shared, other := Tip{7, 2}, Tip{8, 2}, Tip{7, 1}, Tip{8, 1}
			putCutEffects(t, e, map[Tip]*pb.Effect{
				a: cutEffect(a, shared), b: cutEffect(b, shared, other),
			})

			loads := make(map[Tip]int)
			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				loads[tip]++
				if tip == shared {
					return nil, errTestProviderMiss
				}

				return nil, failure
			}}
			got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{a, b})
			requireCutTips(t, got, []Tip{a, b})

			if complete || !errors.Is(err, ErrEffectNotFound) {
				t.Fatalf("complete=%t error=%v for %v", complete, err, failure)
			}

			if errors.Is(err, errTestProviderMiss) || loads[shared] != 1 || loads[other] != 1 {
				t.Fatalf("boundary outcomes not preserved: error=%v loads=%v", err, loads)
			}
		})
	}
}

func TestFrontierCutRetryResolvesUnavailableConnection(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	a, gap, b := Tip{7, 1}, Tip{8, 1}, Tip{8, 2}
	putCutEffects(t, e, map[Tip]*pb.Effect{a: cutEffect(a), b: cutEffect(b, gap)})

	available, calls := false, 0
	e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		calls++

		if tip != gap {
			t.Fatalf("unexpected fetch %v", tip)
		}

		if !available {
			return nil, errors.New("partitioned")
		}

		return wireEffect(cutEffect(gap, a)), nil
	}}
	e.installIngestedTips(logicalAddress("k"), a, b)
	requireFrontier(t, e, a, b)

	available = true

	e.installIngestedTips(logicalAddress("k"), b)
	requireFrontier(t, e, b)

	if calls != 2 {
		t.Fatalf("loads=%d, want one miss and one retry", calls)
	}
}

func TestFrontierCutPublicationRetryIncludesConcurrentTip(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	old, gap, incoming, concurrent := Tip{7, 1}, Tip{8, 1}, Tip{8, 2}, Tip{9, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{
		old: cutEffect(old), concurrent: cutEffect(concurrent),
	})
	receiveCutEffects(t, e, map[Tip]*pb.Effect{incoming: cutEffect(incoming, gap)})
	e.installIngestedTips(logicalAddress("k"), old)

	loads := 0
	e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		loads++

		if tip != gap {
			t.Fatalf("unexpected fetch %v", tip)
		}

		before := e.index.Contains("k")
		if _, ok := e.index.Insert("k", before, keytrie.NewTipSet(old, concurrent)); !ok {
			t.Fatal("concurrent publication failed")
		}

		return wireEffect(cutEffect(gap, old)), nil
	}}
	e.installIngestedTips(logicalAddress("k"), incoming)
	requireFrontier(t, e, incoming, concurrent)

	if loads != 1 {
		t.Fatalf("CAS retry loaded the same immutable dependency %d times", loads)
	}

	before := e.index.Contains("k")
	e.installIngestedTips(logicalAddress("k"), incoming)

	if e.index.Contains("k") != before {
		t.Fatal("unchanged frontier publication invalidated its identity")
	}
}

func TestFrontierCutSharedHistoryWorkRemainsLinear(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	const length = 1000
	for id := uint64(1); id <= length; id++ {
		tip := Tip{7, id}
		putCutEffects(t, e, map[Tip]*pb.Effect{tip: cutEffect(tip, Tip{7, id - 1})})
	}

	a, b := Tip{8, 1}, Tip{9, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{
		a: cutEffect(a, Tip{7, length}), b: cutEffect(b, Tip{7, length}),
	})

	loads := 0

	e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		loads++

		if tip != (Tip{7, 0}) {
			t.Fatalf("unexpected fetch %v", tip)
		}

		return wireEffect(cutEffect(tip)), nil
	}}
	for attempt := range 3 {
		before, _, _ := e.DAGStats()
		e.installIngestedTips(logicalAddress("k"), a, b)
		requireFrontier(t, e, a, b)
		after, _, _ := e.DAGStats()
		// A repeated closure sees established reverse links throughout the
		// chain. Following each one to the tip would make work quadratic.
		limit := uint64(30 * length)
		if attempt > 0 {
			limit = 32
		}

		if after-before > limit || loads != 1 {
			t.Fatalf("attempt=%d lookups=%d loads=%d", attempt, after-before, loads)
		}
	}
}

func TestFrontierCutIngestionMatchesReachability(t *testing.T) {
	// Each graph is ingested in two phases. The first publication establishes
	// reverse links naturally; the second reconciles another advertised region.
	// The oracle uses only immutable forward edges and candidate reachability.
	const n = 5
	for graph := range 1 << (n * (n - 1) / 2) {
		var (
			reach [n][n]bool
			deps  [n][]Tip
			tips  [n]Tip
		)

		bit := 0

		for i := range n {
			// Distinct origins avoid asserting any cross-vertex ordering from
			// one origin's monotonic counters. Only the edges prove ancestry.
			tips[i] = Tip{uint64(i + 7), 1}
			for j := range i {
				if graph&(1<<bit) != 0 {
					reach[i][j] = true
					deps[i] = append(deps[i], tips[j])
				}

				bit++
			}
		}

		for k := range n {
			for i := range n {
				for j := range n {
					reach[i][j] = reach[i][j] || reach[i][k] && reach[k][j]
				}
			}
		}

		for _, reverseFork := range []bool{false, true} {
			e := newSnapshotEngine(nil)
			arrival := make(vertices)

			for i, tip := range tips {
				eff := residentCutEffect(tip, deps[i]...)

				fork := i
				if reverseFork {
					fork = n - i
				}

				eff.ForkChoiceHash = []byte{byte(fork)}
				if i == 4 {
					if err := e.putIngested(tip, eff, arrival); err != nil {
						t.Fatal(err)
					}

					continue
				}

				putCutEffects(t, e, map[Tip]*pb.Effect{tip: eff})
			}

			e.installIngestedTips(logicalAddress("k"), tips[0], tips[2])

			for phase, candidates := range [][]int{{0, 2}, {0, 2, 4}} {
				if phase == 1 {
					if _, _, err := e.installArrivals(logicalAddress("k"), true, arrival, tips[4]); err != nil {
						t.Fatal(err)
					}
				}

				var want []Tip

				for _, candidate := range candidates {
					consumed := false
					for _, other := range candidates {
						consumed = consumed || reach[other][candidate]
					}

					if !consumed {
						want = append(want, tips[candidate])
					}
				}

				got := e.index.Contains("k")
				if got.Len() != len(want) || !got.ContainsAll(want) {
					_ = e.Close()

					t.Fatalf("graph=%010b reverseFork=%t phase=%d frontier=%v want=%v", graph, reverseFork, phase, got.Tips(), want)
				}
			}

			_ = e.Close()
		}
	}
}

func TestFrontierCutReclaimedWhileOpening(t *testing.T) {
	transport := errors.New("peer unavailable")
	for _, tc := range []struct {
		name  string
		reply error
	}{
		{"available", nil},
		{"exhausted", ErrEffectNotFound},
		{"unavailable", transport},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			key := logicalAddress("k")
			base, middle, current, separate := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}, Tip{9, 1}

			preSubscribe(e, "k")
			receiveCutEffects(t, e, map[Tip]*pb.Effect{
				base: cutEffect(base), current: cutEffect(current, base),
			})
			e.installIngestedTips(key, current)
			receiveCutEffects(t, e, map[Tip]*pb.Effect{
				separate: cutEffect(separate, middle),
			})

			op := newClosureOperation(e)
			defer op.release()

			reclaimed := false
			op.observe = func(tip Tip, ref *pb.EffectRef) {
				if tip != separate || ref != nil || reclaimed {
					return
				}
				// Only the new branch needs middle. No other DAG holds it.
				if e.fixtureVertex(middle) != nil {
					t.Fatal("middle still resident")
				}

				reclaimed = true
			}
			loads := 0
			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				loads++
				if tip != middle || loads > 2 {
					t.Fatalf("unexpected fetch %v (attempt %d)", tip, loads)
				}

				if tc.reply != nil {
					return nil, tc.reply
				}

				return wireEffect(cutEffect(middle, base)), nil
			}}

			live, complete, err := op.publish(key, []Tip{separate}, true)

			const want = 1

			if !reclaimed || loads != want {
				t.Fatalf("reclaimed=%v fetches=%d", reclaimed, loads)
			}

			if tc.reply != nil {
				if complete || !errors.Is(err, ErrEffectNotFound) {
					t.Fatalf("complete=%v err=%v", complete, err)
				}

				requireFrontier(t, e, current)

				return
			}

			if !complete || err != nil {
				t.Fatalf("complete=%v err=%v", complete, err)
			}

			requireCutTips(t, live, []Tip{current, separate})
			requireFrontier(t, e, current, separate)

			if _, ok := e.residentEffect(middle); ok != (tc.reply == nil) {
				t.Fatalf("middle resident=%v", ok)
			}
		})
	}
}
