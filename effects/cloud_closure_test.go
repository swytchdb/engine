package effects

import (
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestInstallCloudTipsRejectsMissingDependency(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")
	e.broadcaster = &holedFetchBroadcaster{}
	tip := Tip{7, 2}
	eff := residentFrontierEffect(2, 1)

	err := e.InstallCloudTips("k", []Tip{tip}, []CloudEffect{{Tip: tip, Eff: eff}})
	if !errors.Is(err, ErrEffectNotFound) || e.index.Contains("k").Len() != 0 {
		t.Fatalf("missing dependency: %v", err)
	}
}

func TestInstallCloudTipsConsumesLocalAncestor(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")

	ancestor, tip := Tip{7, 1}, Tip{7, 2}
	if err := e.putFixture(ancestor, residentFrontierEffect(1)); err != nil {
		t.Fatal(err)
	}

	e.installTips("k", []Tip{ancestor})

	err := e.InstallCloudTips("k", []Tip{tip}, []CloudEffect{{Tip: tip, Eff: residentFrontierEffect(2, 1)}})
	if err != nil {
		t.Fatal(err)
	}

	requireFrontier(t, e, tip)
}

func TestInstallCloudTipsFetchesBeyondSnapshot(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")

	bc := &frontierBroadcaster{
		fetchable: map[Tip][]byte{{7, 2}: wireEffect(frontierEffect(2, 1)), {7, 1}: wireEffect(frontierEffect(1))},
		fetched:   make(map[Tip]bool),
	}
	e.broadcaster = bc
	tip := Tip{7, 3}
	eff := residentFrontierEffect(3, 2)
	eff.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{
		Scalar: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 10),
	}}}

	err := e.InstallCloudTips("k", []Tip{tip}, []CloudEffect{{Tip: tip, Eff: eff}})
	if err != nil {
		t.Fatal(err)
	}

	if !bc.fetched[Tip{7, 2}] || !bc.fetched[Tip{7, 1}] {
		t.Fatalf("closure did not exhaust snapshot ancestry: %v", bc.fetched)
	}

	requireFrontier(t, e, tip)
}

func TestInstallCloudTipsRetriesMissingDependency(t *testing.T) {
	defer restoreStorageHooks()

	e := newSnapshotEngine(nil)
	defer closeTestEngine(t, e)

	preSubscribe(e, "k")

	tip, dep := Tip{7, 3}, Tip{7, 2}
	calls := 0

	provideTestEffects(1, func(_ *Engine, key string, id Tip, current *pb.Effect) *pb.Effect {
		if id == dep && key == logicalAddress("k") {
			calls++
			if calls > 1 {
				return residentFrontierEffect(2)
			}
		}

		return current
	})

	sidecar := []CloudEffect{{Tip: tip, Eff: residentFrontierEffect(3, 2)}}
	if err := e.InstallCloudTips("k", []Tip{tip}, sidecar); !errors.Is(err, ErrEffectNotFound) {
		t.Fatal(err)
	}

	if err := e.InstallCloudTips("k", []Tip{tip}, sidecar); err != nil {
		t.Fatal(err)
	}

	requireFrontier(t, e, tip)
}
