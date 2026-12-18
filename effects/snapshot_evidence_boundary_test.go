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

// bindKeyClosureFrom runs strict batch discovery with a captured frontier.
func (e *Engine) bindKeyClosureFrom(startKeys []string, tipsFor func(string) ([]Tip, error), walks map[string]*bindWalk) (map[string][]Tip, verdictMap, error) {
	return e.bindKeyClosureWithVerdicts(startKeys, tipsFor, walks, nil, nil)
}

// Both branches are present on the winner key. Its common state snapshot
// is base, so Alice and Bob are both visible without any injected tips.
func TestBindEvidence_ConcurrentBranchAboveCommonSnapshot(t *testing.T) {
	for _, snapshotFirst := range []bool{false, true} {
		name := "competitor-first"
		if snapshotFirst {
			name = "snapshot-first"
		}

		t.Run(name, func(t *testing.T) {
			log := newSnapshotLog()
			e := newSnapshotEngine(log)
			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				t.Fatalf("unexpected fetch beyond the discovered graph: %v", tip)

				return nil, ErrEffectNotFound
			}}
			base := log.putEffect(&pb.Effect{
				Key: []byte("winner"),
				// History below the actual common snapshot may be reclaimed.
				Deps: toPbRefs([]Tip{{99, 1}}),
				Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
					State: &pb.ReducedEffect{Scalar: scalarInsertRaw([]byte("base"))},
				}},
			})
			alice := closureBind(log, "alice", 1, []string{"winner", "payout:alice"}, map[string]Tip{"winner": base})
			bob := closureBind(log, "bob", 2, []string{"winner", "payout:bob"}, map[string]Tip{"winner": base})
			snapshot := log.putEffect(&pb.Effect{
				Key: []byte("winner"), Deps: toPbRefs([]Tip{alice}),
				Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
					State: &pb.ReducedEffect{Scalar: scalarInsertRaw([]byte("alice"))},
				}},
			})

			// Prove the distinction independently of the evidence walks.
			for _, tc := range []struct {
				tips []Tip
				lca  Tip
			}{{[]Tip{snapshot}, snapshot}, {[]Tip{snapshot, bob}, base}} {
				d := newDag(e, logicalAddress("winner"), "")
				if err := d.prepare(tc.tips); err != nil {
					t.Fatal(err)
				}

				if d.lcaTip != tc.lca {
					t.Fatalf("tips %v: LCA = %v, want %v", tc.tips, d.lcaTip, tc.lca)
				}
			}

			frontiers := map[string][]Tip{
				"winner":       {snapshot, bob},
				"payout:alice": {alice},
				"payout:bob":   {bob},
			}

			keys := []string{logicalAddress("winner"), logicalAddress("payout:bob")}
			if snapshotFirst {
				// bindKeyClosureFrom processes its key queue from the end.
				slices.Reverse(keys)
			}

			walks := make(map[string]*bindWalk)

			anchors, verdicts, err := e.bindKeyClosureFrom(keys, func(key string) ([]Tip, error) {
				return frontiers[wireKey(key)], nil
			}, walks)
			if err != nil {
				t.Fatal(err)
			}

			if !slices.Contains(anchors[logicalAddress("payout:alice")], alice) {
				t.Errorf("did not discover Alice above base: anchors=%v", anchors)
			}

			if len(verdicts) != 0 {
				t.Fatalf("fixture unexpectedly supplies cached verdicts: %v", verdicts)
			}

			lost, _, choiceErr := e.losersOnKeysAt(anchors, func(key string) []Tip {
				return frontiers[wireKey(key)]
			}, verdicts, nil, false, walks, nil)
			if choiceErr != nil {
				t.Fatal(choiceErr)
			}

			if _, ok := lost["bob"]; !ok || len(lost) != 1 {
				t.Errorf("fork choice = %v, want only Bob to lose", lost)
			}

			view := &snapshotReadView{anchors: anchors, verdicts: verdicts, lost: lost, historical: true}

			result, _, err := e.reconstructWithView(logicalAddress("payout:bob"), []Tip{bob}, "", view)
			if err != nil {
				t.Fatal(err)
			}

			if result != nil {
				t.Errorf("reconstructed losing transaction's payout: %v", result)
			}
		})
	}
}

func TestBindEvidence_ConcurrentSnapshots(t *testing.T) {
	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprintf("cached-verdicts=%t", cached), func(t *testing.T) {
			log := newSnapshotLog()
			e := newSnapshotEngine(log)
			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				t.Fatalf("unexpected fetch beyond the discovered graph: %v", tip)

				return nil, ErrEffectNotFound
			}}
			state := func(deps ...Tip) Tip {
				return log.putEffect(&pb.Effect{
					Key: []byte("winner"), Deps: toPbRefs(deps),
					Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
						State: &pb.ReducedEffect{Scalar: scalarInsertRaw([]byte("alice"))},
					}},
				})
			}
			base := state(Tip{99, 1}) // reclaimed history
			alice := closureBind(log, "alice", 1, []string{"winner"}, map[string]Tip{"winner": base})
			bob := closureBind(log, "bob", 2, []string{"winner"}, map[string]Tip{"winner": base})

			branch := state(alice, bob)
			if cached {
				branch = log.putEffect(&pb.Effect{
					Key: []byte("winner"), Deps: toPbRefs([]Tip{branch}),
					Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
						TxnVerdicts:  map[string]pb.Verdict{"alice": pb.Verdict_WON, "bob": pb.Verdict_LOST},
						PrevSnapshot: toPbRef(branch),
					}},
				})
			}

			noop := log.putEffect(&pb.Effect{
				Key: []byte("winner"), Deps: toPbRefs([]Tip{branch}),
				Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}},
			})
			tips := []Tip{state(noop), state(base)}

			anchors, verdicts, err := e.bindKeyClosureFrom([]string{logicalAddress("winner")}, func(string) ([]Tip, error) {
				return tips, nil
			}, nil)
			if err != nil {
				t.Fatal(err)
			}

			lost, _, choiceErr := e.losersOnKeysAt(anchors, func(string) []Tip { return tips }, verdicts, nil, false, nil, nil)
			if choiceErr != nil {
				t.Fatal(choiceErr)
			}

			if _, ok := lost["bob"]; !ok || len(lost) != 1 {
				t.Fatalf("losers=%v, want only Bob", lost)
			}

			view := &snapshotReadView{anchors: anchors, verdicts: verdicts, lost: lost, historical: true}

			result, _, err := e.reconstructWithView(logicalAddress("winner"), tips, "", view)
			if err != nil || string(result.GetScalar().GetRaw()) != "alice" {
				t.Fatalf("reconstructed %v, error=%v; want Alice", result, err)
			}
		})
	}
}

func TestBindEvidence_VerdictShortcutDoesNotExpandFoldedData(t *testing.T) {
	for _, resident := range []bool{false, true} {
		t.Run(fmt.Sprintf("resident=%t", resident), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			old, verdict, snapshot := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}
			metadata := &pb.Effect{
				Key: []byte("k"), Deps: toPbRefs([]Tip{old}),
				Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
					TxnVerdicts: map[string]pb.Verdict{"lost": pb.Verdict_LOST},
				}},
			}
			state := &pb.Effect{
				Key: []byte("k"), Deps: toPbRefs([]Tip{verdict}),
				Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
					State: &pb.ReducedEffect{}, PrevSnapshot: toPbRef(verdict),
				}},
			}
			putCutEffects(t, e, map[Tip]*pb.Effect{verdict: metadata})

			if resident {
				putCutEffects(t, e, map[Tip]*pb.Effect{snapshot: state})
			}

			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				if tip != snapshot {
					t.Fatalf("fetched folded data at %v", tip)
				}

				return wireEffect(state), nil
			}}

			_, verdicts, err := e.bindKeyClosureFrom([]string{logicalAddress("k")}, func(string) ([]Tip, error) {
				return []Tip{snapshot}, nil
			}, nil)
			if err != nil || verdicts["lost"].verdict != pb.Verdict_LOST {
				t.Fatalf("verdicts=%v, error=%v; want cached loss without folded data", verdicts, err)
			}
		})
	}
}

func TestBindEvidence_ReclaimedPredecessorDoesNotBreakBatch(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "k")

	winner := closureBind(log, "winner", 1, []string{"k"}, nil)
	loser := closureBind(log, "loser", 2, []string{"k"}, nil)

	proof, err := e.bindProof(winner, map[string]Tip{"loser": loser}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var previous Tip

	snapshots := make([]Tip, 0, 3)

	for range 3 {
		eff := bindEvidenceSnapshot("k", proof)

		eff.GetSnapshot().State = &pb.ReducedEffect{Scalar: scalarInsertRaw([]byte("100"))}
		if previous != (Tip{}) {
			eff.Deps = toPbRefs([]Tip{previous})
			eff.GetSnapshot().PrevSnapshot = toPbRef(previous)
		}

		previous = log.putEffect(eff)
		snapshots = append(snapshots, previous)
	}

	e.effectCache.releaseEvidence(evidenceTips(proof))
	e.updateIndex(logicalAddress("k"), nil, previous)

	before, err := e.GetSnapshots(context.Background(), []string{"k"})
	if err != nil {
		t.Fatal(err)
	}

	d := newDag(e, logicalAddress("k"), "")

	d.compact = true
	if err := d.prepare([]Tip{previous}); err != nil {
		t.Fatal(err)
	}

	e.reclaimUnreferenced()

	if _, ok := e.effectCache.Get(snapshots[0]); ok {
		t.Fatal("oldest predecessor was not reclaimed")
	}

	for _, tip := range snapshots[1:] {
		if _, ok := e.effectCache.Get(tip); !ok {
			t.Fatalf("required snapshot was reclaimed: %v", tip)
		}
	}

	after, err := e.GetSnapshots(context.Background(), []string{"k"})
	if err != nil {
		t.Fatalf("reclaimed predecessor broke readable batch: %v", err)
	}

	if len(after) != 1 || !proto.Equal(before[0], after[0]) {
		t.Fatalf("compaction changed value: before=%v after=%v", before, after)
	}

	_, verdicts, err := e.bindKeyClosureFrom([]string{logicalAddress("k")}, func(string) ([]Tip, error) {
		return []Tip{previous}, nil
	}, nil)
	if err != nil || !verdicts["winner"].proven || !verdicts["loser"].proven ||
		verdicts["winner"].verdict != pb.Verdict_WON || verdicts["loser"].verdict != pb.Verdict_LOST {
		t.Fatalf("compaction lost retained bind proof: verdicts=%v err=%v", verdicts, err)
	}
}

func TestBindEvidence_PredecessorFetchFailure(t *testing.T) {
	transport := errors.New("peer unavailable")
	for _, failure := range []error{nil, ErrEffectNotFound, transport} {
		for _, required := range []bool{false, true} {
			t.Run(fmt.Sprintf("failure=%v/required=%t", failure, required), func(t *testing.T) {
				e := newSnapshotEngine(nil)

				t.Cleanup(func() { _ = e.Close() })

				old, current := Tip{7, 1}, Tip{7, 2}
				metadata := cutEffect(old)
				metadata.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
					TxnVerdicts: map[string]pb.Verdict{"lost": pb.Verdict_LOST},
				}}
				snapshot := cutEffect(current, old)

				snapshot.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
					PrevSnapshot: toPbRef(old), State: &pb.ReducedEffect{},
				}}
				if required {
					// Without a state boundary, old is a required value dependency
					// as well as the shortcut target. Its failure must survive.
					snapshot.GetSnapshot().State = nil
				}

				putCutEffects(t, e, map[Tip]*pb.Effect{current: snapshot})
				e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
					if tip != old {
						t.Fatalf("unexpected fetch: %v", tip)
					}

					if failure != nil {
						return nil, failure
					}

					return wireEffect(metadata), nil
				}}

				_, verdicts, err := e.bindKeyClosureFrom([]string{logicalAddress("k")}, func(string) ([]Tip, error) {
					return []Tip{current}, nil
				}, nil)
				if required && failure != nil {
					if !errors.Is(err, failure) {
						t.Fatalf("required dependency failure lost: got %v, want %v", err, failure)
					}

					return
				}

				if err != nil {
					t.Fatal(err)
				}

				if failure == nil && verdicts["lost"].verdict != pb.Verdict_LOST {
					t.Fatalf("available predecessor verdict discarded: %v", verdicts)
				}
			})
		}
	}
}

// A bind observed on one key refers to retired history on another. Its
// outcome is independently available from a third participant's frontier.
func TestBindEvidenceSettledBeforeExpandingAnchors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		subscribers *pb.SubscriberSet
		verdict     pb.Verdict
	}{
		{"won", &pb.SubscriberSet{}, pb.Verdict_WON},
		{"lost", &pb.SubscriberSet{}, pb.Verdict_LOST},
		{"open", &pb.SubscriberSet{NodeIds: []uint64{9}}, pb.Verdict_WON},
		{"unknown", nil, pb.Verdict_WON},
	} {
		for _, order := range [][]string{
			{"source"},
			{"source", "proof", "folded"},
			{"source", "folded", "proof"},
			{"proof", "source", "folded"},
			{"proof", "folded", "source"},
			{"folded", "source", "proof"},
			{"folded", "proof", "source"},
		} {
			t.Run(tc.name+fmt.Sprint(order), func(t *testing.T) {
				log := newSnapshotLog()
				e := newSnapshotEngine(log)

				t.Cleanup(func() { _ = e.Close() })

				retired := Tip{7, 151587}
				prior := Tip{8, 228633}
				observed := log.putEffect(&pb.Effect{Key: []byte("source"), TxnId: "txn", Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}})
				bind := log.putEffect(&pb.Effect{Key: []byte("source"), TxnId: "txn", Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{
					{Key: []byte("source"), NewTip: toPbRef(observed)},
					{Key: []byte("proof"), NewTip: toPbRef(Tip{7, 151586})},
					{Key: []byte("folded"), NewTip: toPbRef(retired)},
				}}}})
				proof := log.putEffect(&pb.Effect{Key: []byte("proof"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
					// Verdict metadata alone cannot bound the value walk.
					TxnVerdicts: map[string]pb.Verdict{"txn": tc.verdict}, OutstandingSubscribers: tc.subscribers,
				}}})
				snapshot := log.putEffect(&pb.Effect{Key: []byte("folded"), Deps: toPbRefs([]Tip{prior}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
					State: &pb.ReducedEffect{Scalar: scalarInsertRaw([]byte("current"))},
				}}})
				frontiers := map[string][]Tip{"source": {bind}, "proof": {proof}, "folded": {snapshot}}

				var fetched []Tip

				e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
					fetched = append(fetched, tip)

					return nil, ErrEffectNotFound
				}}

				var keys []string
				for _, key := range order {
					keys = append(keys, logicalAddress(key))
				}

				walks := make(map[string]*bindWalk)

				anchors, verdicts, err := e.bindKeyClosureFrom(keys, func(k string) ([]Tip, error) { return frontiers[wireKey(k)], nil }, walks)
				if tc.subscribers == nil || len(tc.subscribers.GetNodeIds()) > 0 {
					if !errors.Is(err, ErrEffectNotFound) || len(fetched) == 0 || slices.ContainsFunc(fetched, func(t Tip) bool { return t != (Tip{7, 151586}) }) {
						t.Fatalf("unresolved competition: %v, fetched %v", err, fetched)
					}

					return
				}

				if err != nil || len(fetched) > 0 || !verdicts["txn"].settled {
					t.Fatalf("error %v, fetched %v, verdicts %v", err, fetched, verdicts)
				}

				key := logicalAddress("folded")
				if len(anchors[key]) != 0 {
					t.Fatalf("folded history added to value frontier: %v", anchors[key])
				}

				lost, _, choiceErr := e.losersOnKeysAt(anchors, func(k string) []Tip { return frontiers[wireKey(k)] }, verdicts, nil, false, walks, nil)
				if choiceErr != nil {
					t.Fatal(choiceErr)
				}

				if _, ok := lost["txn"]; ok != (tc.verdict == pb.Verdict_LOST) {
					t.Fatalf("lost: %v", lost)
				}

				state, _, err := e.reconstructWithView(key, []Tip{snapshot}, "", &snapshotReadView{historical: true, anchors: anchors, verdicts: verdicts, lost: lost})
				if err != nil || string(state.GetScalar().GetRaw()) != "current" || len(fetched) != 0 {
					t.Fatalf("state=%v, err=%v, fetched=%v", state, err, fetched)
				}
			})
		}
	}
}

// A shared bind can remain resident solely for the other key after normal
// compaction. It must not bring back the retired projection in either order.
func TestBindEvidenceRetiredProjection(t *testing.T) {
	for _, gap := range []bool{false, true} {
		f := newCrossKeyHistory(t, gap)
		f.settle(t)
		f.compact(t)

		e := f.engine
		if e.effectCache.ownsCreation(logicalAddress("el-4"), f.shared) {
			t.Fatal("projection still owned")
		}

		if _, ok := e.effectCache.Get(f.data4); ok {
			t.Fatal("folded payload still resident")
		}

		e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
			t.Fatalf("fetched retired ancestry %v", tip)

			return nil, ErrEffectNotFound
		}}

		for _, redeliver := range []bool{false, true} {
			if redeliver {
				// Acquiring the shared envelope again must leave the retired projection unowned.
				bind, ok := e.effectCache.Get(f.shared)
				if !ok {
					t.Fatal("shared bind missing")
				}

				if err := e.storeWireData(f.shared, wireEffect(bind), nil); err != nil {
					t.Fatal(err)
				}

				if e.effectCache.ownsCreation(logicalAddress("el-4"), f.shared) {
					t.Fatal("redelivery restored a retired projection")
				}
			}

			for _, keys := range [][]string{{"el-0", "el-4"}, {"el-4", "el-0"}, {"el-0"}} {
				got, err := e.GetSnapshots(context.Background(), keys)
				if err != nil {
					t.Fatal(err)
				}

				for i, v := range got {
					if string(v.GetScalar().GetRaw()) != "100" {
						t.Fatalf("keys=%v key=%s got %v", keys, keys[i], v)
					}
				}
			}
		}
	}
}

// A second transaction can expose a settled verdict only when its projection
// is explored. Any earlier error confined to the discarded anchor must go too.
func TestBindEvidenceLateSettlement(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		log := newSnapshotLog()
		e := newSnapshotEngine(log)

		t.Cleanup(func() { _ = e.Close() })

		state := func(key string, deps []Tip, verdicts map[string]pb.Verdict) Tip {
			return log.putEffect(&pb.Effect{Key: []byte(key), Deps: toPbRefs(deps), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
				State: &pb.ReducedEffect{}, TxnVerdicts: verdicts, OutstandingSubscribers: &pb.SubscriberSet{},
			}}})
		}
		missing := Tip{99, 1}
		old := closureBind(log, "old", 1, []string{"source", "folded", "via"}, map[string]Tip{"folded": missing})
		proof := state("via", []Tip{old}, map[string]pb.Verdict{"old": pb.Verdict_WON})
		next := closureBind(log, "next", 2, []string{"source", "via"}, map[string]Tip{"via": proof, "source": old})
		frontiers := map[string][]Tip{"source": {next}, "folded": nil}

		keys := []string{logicalAddress("source"), logicalAddress("folded")}
		if reverse {
			slices.Reverse(keys)
		}

		anchors, verdicts, err := e.bindKeyClosureFrom(keys, func(k string) ([]Tip, error) { return frontiers[wireKey(k)], nil }, nil)
		if err != nil || !verdicts["old"].settled || len(anchors[logicalAddress("folded")]) != 0 {
			t.Fatalf("reverse=%v error=%v anchors=%v verdicts=%v", reverse, err, anchors, verdicts)
		}
	}
}

// A sibling may have its own, newer state snapshot. Conflict reporting must
// recognize the merge above it without opening either snapshot's parents.
func TestBindEvidence_ConflictHeadsRespectParticipantCuts(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reuse=%t", reuse), func(t *testing.T) {
			log := newSnapshotLog()
			e := newSnapshotEngine(log)
			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				t.Fatalf("reporting fetched folded ancestry: %v", tip)

				return nil, ErrEffectNotFound
			}}
			base := func(key string, off uint64) Tip {
				return log.putEffect(&pb.Effect{Key: []byte(key), Deps: toPbRefs([]Tip{{99, off}}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}})
			}
			winner := base("winner", 1)
			payout := base("payout:alice", 2)
			alice := addConflictLottery(e, log, "alice", 1, map[string]Tip{"winner": winner, "payout:alice": payout})
			bob := addConflictLottery(e, log, "bob", 2, map[string]Tip{"winner": winner})
			merged := log.putEffect(&pb.Effect{Key: []byte("payout:alice"), Deps: toPbRefs([]Tip{alice, bob}), Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("merged"))}})
			e.updateIndex(logicalAddress("payout:alice"), nil, merged)
			key := logicalAddress("winner")

			var walks map[string]*bindWalk
			if reuse {
				walks = make(map[string]*bindWalk)
			}

			frontier := func(k string) []Tip { return e.index.ContainsInternal(k).Tips() }

			anchors, verdicts, err := e.bindKeyClosureFrom([]string{key}, func(k string) ([]Tip, error) { return frontier(k), nil }, walks)
			if err != nil {
				t.Fatal(err)
			}

			lost, _, choiceErr := e.losersOnKeysAt(anchors, frontier, verdicts, nil, true, walks, nil)
			if choiceErr != nil {
				t.Fatal(choiceErr)
			}

			if _, ok := lost["bob"]; !ok || len(lost) != 1 {
				t.Fatalf("losers: %v", lost)
			}

			if e.index.Contains(conflictDocumentPrefix+"alice") != nil {
				t.Fatal("reported resolved conflict")
			}
		})
	}
}
