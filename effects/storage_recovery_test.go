package effects

import (
	"errors"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestBatchAcquisition(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	key := logicalAddress("k")
	a, b, c := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}
	x, y := residentCutEffect(a), residentCutEffect(b)

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	calls := 0

	Hooks.GetEffects.Add(1, func(engine *Engine, k string, local bool, current Effects, tips ...Tip) Effects {
		if engine != e || k != key {
			t.Fatal("wrong address")
		}

		calls++

		if slices.Contains(tips, a) {
			current[a] = x
		}

		return current
	})
	Hooks.GetEffects.Add(2, func(_ *Engine, k string, local bool, current Effects, tips ...Tip) Effects {
		calls++

		if k != key {
			t.Fatal(k)
		}

		if len(tips) == 3 && (!slices.Equal(tips, []Tip{a, b, c}) || current[a] != x) {
			t.Fatal("lost prior contribution or request")
		}

		if !local && slices.Contains(tips, b) {
			current[b] = y
		}

		return current
	})

	got := Hooks.ApplyGetEffects(e, key, false, a, b, c)
	if got[a] != x || got[b] != y || got[c] != nil {
		t.Fatalf("batch %+v", got)
	}

	got = Hooks.ApplyGetEffects(e, key, true, a, b, c)
	if got[a] != x || got[b] != nil || calls != 4 {
		t.Fatalf("local batch %+v calls %d", got, calls)
	}

	if v, err := e.getEffect(key, a); v != x || err != nil || e.HasProjection(key, a) {
		t.Fatalf("acquisition changed membership: %v", err)
	}

	if _, err := e.getEffect(key, c); !errors.Is(err, ErrEffectNotFound) {
		t.Fatal(err)
	}
}

func TestWalkRetainsFinalFilterResult(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	key, tip := logicalAddress("k"), Tip{7, 1}

	original, replacement := residentScalarSet("k", "original"), residentScalarSet("k", "replacement")
	if err := e.putFixture(tip, original); err != nil {
		t.Fatal(err)
	}

	Hooks.GetEffects.Add(1, func(_ *Engine, k string, _ bool, current Effects, tips ...Tip) Effects {
		if k != key || current[tip] != original || !slices.Equal(tips, []Tip{tip}) {
			t.Fatal("filter did not receive the published projection")
		}

		return Effects{tip: replacement}
	})

	staged := make(vertices)

	got, err := e.getEffectForWalk(key, tip, staged)
	if err != nil || got != replacement || staged[tip].Effect() != replacement || e.vertex(key, tip).Effect() != original {
		t.Fatalf("filter result disagrees with staged or published records: %v", err)
	}
}

func TestBatchAcquisitionMissIsScopedToKey(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	preSubscribe(e, "a", "b")

	a, b := logicalAddress("a"), logicalAddress("b")
	shared, left, right := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}
	x, y := scalarSet("a", "x"), scalarSet("b", "y")
	x.Deps, y.Deps = toPbRefs([]Tip{shared}), toPbRefs([]Tip{shared})
	receiveCutEffects(t, e, map[Tip]*pb.Effect{left: x, right: y})

	bind := historyTestBind("shared", "a", Tip{}, "b", Tip{})
	if err := prepareEffectAddress(bind); err != nil {
		t.Fatal(err)
	}

	var lookups []string

	Hooks.GetEffects.Add(1, func(_ *Engine, key string, _ bool, current Effects, tips ...Tip) Effects {
		if slices.Contains(tips, shared) {
			lookups = append(lookups, key)
			if key == b {
				current[shared] = bind
			}
		}

		return current
	})

	frontiers := make(ingestedFrontiers)
	frontiers.add(a, left)
	frontiers.add(b, right)
	e.installIngestedFrontiers(frontiers, nil)

	if !slices.Equal(lookups, []string{a, b}) || !e.HasProjection(b, shared) {
		t.Fatalf("shared bind looked up under %q", lookups)
	}
}

func TestReadOnlyDiscoveryRetainsOverlappingAcquisition(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	key := logicalAddress("k")
	tip, parent := Tip{7, 2}, Tip{7, 1}
	x, y := residentCutEffect(tip, parent), residentCutEffect(parent)
	earlier := make(vertices)

	Hooks.GetEffects.Add(1, func(_ *Engine, _ string, _ bool, current Effects, tips ...Tip) Effects {
		for _, t := range tips {
			switch t {
			case tip:
				current[t] = x
			case parent:
				// An overlapping walk finishes after discovery followed the tip
				// and before reconstruction consumes it.
				clear(earlier)

				current[t] = y
			}
		}

		return current
	})

	if _, err := e.getEffectForWalk(key, tip, earlier); err != nil {
		t.Fatal(err)
	}

	d := newDag(e, key, "")
	if err := d.ingest([]Tip{tip}); err != nil {
		t.Fatal(err)
	}

	if d.nodes[tip].Effect() != x || d.nodes[parent].Effect() != y || e.VertexCount() != 0 {
		t.Fatal("reader lost its graph or published its records")
	}
}

func TestRecoveryRequiresPublishedTips(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	key := logicalAddress("k")
	tip, parent := Tip{7, 2}, Tip{7, 1}

	Hooks.GetEffects.Add(1, func(_ *Engine, k string, _ bool, current Effects, tips ...Tip) Effects {
		if k != key {
			t.Fatal(k)
		}

		if slices.Contains(tips, tip) {
			current[tip] = residentCutEffect(tip, parent)
		}

		return current
	})

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	err := e.InstallFrontierInternal(key, tip, parent)
	if !errors.Is(err, ErrEffectNotFound) || e.index.ContainsInternal(key).Len() != 0 {
		t.Fatalf("incomplete recovery %v", err)
	}

	// Previously published tips can be known without establishing coverage.
	// A reader still needs the missing parent to reconstruct this value.
	if err := e.InstallFrontierInternal(key, tip); err != nil {
		t.Fatal(err)
	}

	d := newDag(e, key, "")
	if err := d.ingest([]Tip{tip}); !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("missing ancestor treated as a boundary: %v", err)
	}
}

func TestSnapshotEvidenceRequiredMiss(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	missing := Tip{7, 1}

	var calls []bool

	Hooks.GetEffects.Add(1, func(_ *Engine, key string, local bool, current Effects, tips ...Tip) Effects {
		if key != logicalAddress("k") || !slices.Equal(tips, []Tip{missing}) {
			t.Fatalf("evidence lookup %q %v", key, tips)
		}

		calls = append(calls, local)

		return current
	})

	snap := evidenceSnapshot("k", missing)
	if _, err := e.proofRecords(Tip{7, 2}, snap); !errors.Is(err, ErrEffectNotFound) {
		t.Fatal(err)
	}

	snap.IKey = nil // legacy snapshot awaiting wire encoding
	if _, err := e.MarshalEffect(snap); !errors.Is(err, ErrEffectNotFound) {
		t.Fatal(err)
	}

	if !slices.Equal(calls, []bool{false, true}) {
		t.Fatal(calls)
	}
}
