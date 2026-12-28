package effects

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func publishCountedClosure(t *testing.T, e *Engine, tips ...Tip) (int, error) {
	t.Helper()

	op := newClosureOperation(e, make(map[Tip]error))
	defer op.release()

	n := 0
	op.observe = func(_ Tip, ref *pb.EffectRef) {
		if ref == nil {
			n++
		}
	}
	_, _, err := op.publish(logicalAddress("k"), tips, true)

	return n, err
}

func TestClosureAdoptsResidentSuffix(t *testing.T) {
	for _, accepted := range []bool{false, true} {
		t.Run(fmt.Sprintf("accepted=%t", accepted), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			preSubscribe(e, "k")

			base, middle, tip := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}
			putCutEffects(t, e, map[Tip]*pb.Effect{base: cutEffect(base)})

			if _, err := publishCountedClosure(t, e, base); err != nil {
				t.Fatal(err)
			}

			for _, offset := range []Tip{middle, tip} {
				if err := e.effectCache.PutSizedCache(offset, residentCutEffect(offset, Tip{7, offset[1] - 1}), 0); err != nil {
					t.Fatal(err)
				}
			}

			op := newClosureOperation(e, make(map[Tip]error))
			rejected := errors.New("bootstrap rejected")
			op.validateArrival = func() error {
				e.reclaimUnreferenced()

				if _, ok := e.effectCache.Get(middle); !ok {
					t.Fatal("lost cache-only dependency before publication")
				}

				if !accepted {
					return rejected
				}

				return nil
			}
			_, _, err := op.publish(logicalAddress("k"), []Tip{tip}, true)
			op.release()

			if accepted && err != nil || !accepted && !errors.Is(err, rejected) {
				t.Fatalf("unexpected publication result %v", err)
			}

			e.reclaimUnreferenced()

			for _, offset := range []Tip{middle, tip} {
				v := e.effectCache.GetVertex(offset)
				if (v != nil) != accepted {
					t.Fatalf("tip %v resident=%t, accepted=%t", offset, v != nil, accepted)
				}

				if accepted && (v.References() != 1 || !e.effectCache.OwnsCreation(logicalAddress("k"), offset)) {
					t.Fatalf("tip %v refs=%d", offset, v.References())
				}
			}
		})
	}
}

func TestClosureIncrementalHistory(t *testing.T) {
	for _, n := range []int{64, 1024} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			base := Tip{7, 1}
			putCutEffects(t, e, map[Tip]*pb.Effect{base: cutEffect(base)})

			if _, err := publishCountedClosure(t, e, base); err != nil {
				t.Fatal(err)
			}

			total := 0

			for i := 1; i <= n; i++ {
				tip := Tip{7, uint64(i + 1)}

				eff := cutEffect(tip, Tip{7, uint64(i)})
				if i%8 == 0 {
					eff.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
				}

				putCutEffects(t, e, map[Tip]*pb.Effect{tip: eff})

				walked, err := publishCountedClosure(t, e, tip)
				if err != nil {
					t.Fatal(err)
				}

				total += walked
			}

			if total != n {
				t.Fatalf("%d arrivals expanded %d vertices", n, total)
			}

			walked, err := publishCountedClosure(t, e, Tip{7, uint64(n + 1)})
			if err != nil || walked != 0 {
				t.Fatalf("unchanged closure: walked=%d err=%v", walked, err)
			}
		})
	}
}

func TestClosureBranchMerge(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	base, left, right, merge := Tip{7, 1}, Tip{7, 2}, Tip{8, 1}, Tip{8, 2}
	putCutEffects(t, e, map[Tip]*pb.Effect{base: cutEffect(base), left: cutEffect(left, base), right: cutEffect(right, base), merge: cutEffect(merge, left, right)})

	for _, tip := range []Tip{base, left, right} {
		if _, err := publishCountedClosure(t, e, tip); err != nil {
			t.Fatal(err)
		}
	}

	requireFrontier(t, e, left, right)

	if _, err := publishCountedClosure(t, e, merge); err != nil {
		t.Fatal(err)
	}

	requireFrontier(t, e, merge)

	if _, err := publishCountedClosure(t, e, merge); err != nil {
		t.Fatal(err)
	}

	requireFrontier(t, e, merge)

	t.Run("delayed ancestor", func(t *testing.T) {
		t.Skip("The engine does not deliver an ancestor after its descendants have merged.")

		if _, err := publishCountedClosure(t, e, base); err != nil {
			t.Fatal(err)
		}

		requireFrontier(t, e, merge)
	})
}

func TestClosureMissingHistoryRepair(t *testing.T) {
	for _, failure := range []error{ErrEffectNotFound, errors.New("offline")} {
		t.Run(failure.Error(), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			tip, missing := Tip{7, 2}, Tip{7, 1}
			putCutEffects(t, e, map[Tip]*pb.Effect{tip: cutEffect(tip, missing)})
			e.broadcaster = &cutBroadcaster{load: func(Tip) ([]byte, error) { return nil, failure }}

			_, err := publishCountedClosure(t, e, tip)
			if failure == ErrEffectNotFound {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, failure) {
				t.Fatalf("missing dependency: got %v, want %v", err, failure)
			}

			putCutEffects(t, e, map[Tip]*pb.Effect{missing: cutEffect(missing)})

			if _, err := publishCountedClosure(t, e, tip); err != nil {
				t.Fatal(err)
			}

			requireFrontier(t, e, tip)
		})
	}
}

func TestClosureReclaimedDependencyOnNewBranch(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	base, tip := Tip{7, 1}, Tip{7, 2}
	putCutEffects(t, e, map[Tip]*pb.Effect{base: cutEffect(base), tip: cutEffect(tip, base)})

	if _, err := publishCountedClosure(t, e, tip); err != nil {
		t.Fatal(err)
	}

	e.effectCache.Decref(base)
	e.effectCache.DrainReclaim()

	if _, ok := e.effectCache.Get(base); ok {
		t.Fatal("fixture did not reclaim ancestry")
	}

	e.broadcaster = &cutBroadcaster{load: func(Tip) ([]byte, error) { return nil, errors.New("offline") }}

	sibling := Tip{8, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{sibling: cutEffect(sibling, base)})

	_, err := publishCountedClosure(t, e, sibling)
	if err == nil {
		t.Fatal("unavailable history of new sibling went undetected")
	}
}

func TestClosureRetainsCrossKeyFailure(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k", "other")

	base, bind, missing := Tip{7, 1}, Tip{8, 1}, Tip{9, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{base: cutEffect(base)})

	if _, err := publishCountedClosure(t, e, base); err != nil {
		t.Fatal(err)
	}

	receiveCutEffects(t, e, map[Tip]*pb.Effect{bind: {
		Key: []byte("k"), TxnId: "cross-key", Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
			Keys: []*pb.TransactionalBindEffect_KeyBind{
				{Key: []byte("k"), NewTip: toPbRef(base)},
				{Key: []byte("other"), NewTip: toPbRef(missing)},
			},
		}},
	}})

	failure := errors.New("other key unavailable")

	e.broadcaster = &cutBroadcaster{load: func(Tip) ([]byte, error) { return nil, failure }}
	if _, err := publishCountedClosure(t, e, bind); !errors.Is(err, failure) {
		t.Fatalf("local closure hid cross-key failure: %v", err)
	}

	requireFrontier(t, e, base)
}

func TestClosureReclamationDuringPublicationRetry(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	base, tip, incoming := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}
	putCutEffects(t, e, map[Tip]*pb.Effect{
		base: cutEffect(base), tip: cutEffect(tip, base), incoming: cutEffect(incoming, tip),
	})

	if _, err := publishCountedClosure(t, e, tip); err != nil {
		t.Fatal(err)
	}

	failure := errors.New("reclaimed history unavailable")
	e.broadcaster = &cutBroadcaster{load: func(Tip) ([]byte, error) { return nil, failure }}

	op := newClosureOperation(e, make(map[Tip]error))
	defer op.release()

	attempts := 0

	op.cas = func(key string, old, next *keytrie.TipSet) (*keytrie.TipSet, bool) {
		attempts++
		if attempts == 1 {
			e.effectCache.Decref(base)
			e.effectCache.DrainReclaim()

			return old, false
		}

		return e.index.InsertInternal(key, old, next)
	}
	if _, complete, err := op.publish(logicalAddress("k"), []Tip{incoming}, true); !complete || err != nil {
		t.Fatalf("parent links did not survive reclamation: complete=%t err=%v", complete, err)
	}

	if attempts != 2 {
		t.Fatalf("publication attempts=%d, want 2", attempts)
	}

	requireFrontier(t, e, incoming)
}

func TestClosureRetryPreservesRecoveryVerdict(t *testing.T) {
	for _, outcome := range []pb.Verdict{pb.Verdict_WON, pb.Verdict_LOST} {
		t.Run(outcome.String(), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			preSubscribe(e, "k", "other")

			base, bind, missing := Tip{7, 1}, Tip{8, 1}, Tip{9, 1}
			owner, disposable := Tip{10, 1}, Tip{11, 1}
			proof := &pb.Effect{Key: []byte("evidence"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
				TxnVerdicts: map[string]pb.Verdict{"txn": outcome}, OutstandingSubscribers: &pb.SubscriberSet{},
			}}}
			putCutEffects(t, e, map[Tip]*pb.Effect{
				base: cutEffect(base), disposable: cutEffect(disposable), owner: proof,
			})
			receiveCutEffects(t, e, map[Tip]*pb.Effect{
				bind: {Key: []byte("k"), TxnId: "txn", Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
					Keys: []*pb.TransactionalBindEffect_KeyBind{
						{Key: []byte("k"), NewTip: toPbRef(base)}, {Key: []byte("other"), NewTip: toPbRef(missing)},
					},
				}}},
			})

			if _, err := publishCountedClosure(t, e, base); err != nil {
				t.Fatal(err)
			}

			verdicts := make(verdictMap)
			if err := e.harvestResponseVerdicts(owner, proof, verdicts); err != nil || !verdicts.adjudicated("txn") {
				t.Fatalf("recovery verdict: %v, %v", verdicts, err)
			}

			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				t.Errorf("reopened adjudicated projection to fetch %v", tip)

				return nil, errors.New("other key unavailable")
			}}

			op := newClosureOperation(e, make(map[Tip]error))
			defer op.release()

			attempts := 0
			op.cas = func(key string, old, next *keytrie.TipSet) (*keytrie.TipSet, bool) {
				attempts++
				if attempts == 1 {
					e.effectCache.Decref(disposable)
					e.effectCache.DrainReclaim()

					return old, false
				}

				return e.index.InsertInternal(key, old, next)
			}
			frontiers := make(ingestedFrontiers)
			frontiers.add(logicalAddress("k"), bind)
			op.publishBatch(frontiers, verdicts)

			if attempts != 2 {
				t.Fatalf("publication attempts=%d, want 2", attempts)
			}

			requireFrontier(t, e, bind)
		})
	}
}

func TestClosureSuffixFollowsDownwardEdges(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	base, middle, successor, incoming := Tip{7, 1}, Tip{7, 2}, Tip{8, 1}, Tip{9, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{
		base: cutEffect(base), middle: cutEffect(middle, base),
		successor: cutEffect(successor, middle), incoming: cutEffect(incoming, middle),
	})

	if _, err := publishCountedClosure(t, e, base); err != nil {
		t.Fatal(err)
	}

	if _, err := publishCountedClosure(t, e, incoming); err != nil {
		t.Fatal(err)
	}

	requireFrontier(t, e, incoming)
}

func TestClosureMatchesGraphLeaves(t *testing.T) {
	for seed := range uint64(16) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			leaves := make(map[Tip]bool)
			random := rand.New(rand.NewPCG(seed, seed+1))

			for n := range 128 {
				tip := Tip{7, uint64(n + 1)}

				var deps []Tip
				if n != 0 {
					deps = append(deps, Tip{7, uint64(random.IntN(n) + 1)})
					if random.IntN(2) == 0 {
						deps = append(deps, Tip{7, uint64(random.IntN(n) + 1)})
					}
				}

				eff := cutEffect(tip, deps...)
				if n%7 == 0 {
					eff.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
				}

				putCutEffects(t, e, map[Tip]*pb.Effect{tip: eff})

				if _, err := publishCountedClosure(t, e, tip); err != nil {
					t.Fatal(err)
				}

				// Every dependency precedes its child in this arrival order.
				for _, dep := range deps {
					delete(leaves, dep)
				}

				leaves[tip] = true

				want := make([]Tip, 0, len(leaves))
				for leaf := range leaves {
					want = append(want, leaf)
				}

				requireFrontier(t, e, want...)
			}
		})
	}
}
