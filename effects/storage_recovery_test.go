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
	e.installIngestedFrontiers(t, frontiers)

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

func TestColdSubscriptionRequiresPublishedFrontier(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	key := logicalAddress("k")
	a, b, unrelated := Tip{7, 1}, Tip{8, 2}, Tip{9, 3}
	calls := 0

	var available []Tip

	Hooks.GetFrontier.Add(1, func(engine *Engine, k string, local bool, prior []Tip) []Tip {
		if engine != e || k != key || prior != nil {
			t.Fatalf("unexpected frontier request %q %v", k, prior)
		}

		calls++

		if local {
			return prior
		}

		return available
	})
	Hooks.GetFrontier.Add(2, func(_ *Engine, k string, local bool, prior []Tip) []Tip {
		if k != key || local && prior != nil || !local && !slices.Equal(prior, available) {
			t.Fatalf("lost frontier or acquisition context %q %v", k, prior)
		}

		calls++

		return prior
	})
	Hooks.GetEffects.Add(1, func(engine *Engine, k string, local bool, got Effects, tips ...Tip) Effects {
		if engine != e || k != key || local || !slices.Equal(tips, []Tip{a, b}) {
			t.Fatalf("unexpected projection %q %v", k, tips)
		}

		got[a], got[b], got[unrelated] = residentCutEffect(a), residentCutEffect(b), residentCutEffect(unrelated)

		return got
	})
	Hooks.PublishFrontier.Add(1, func(*Engine, string, bool, ...Tip) { t.Fatal("rehydration republished") })
	Hooks.StoreEffects.Add(1, func(*Engine, string, ...EffectRecord) { t.Fatal("rehydration stored records") })

	if got, err := e.frontier(key, false); err != nil || got != nil || calls != 0 {
		t.Fatal("an absent leaf triggered acquisition")
	}

	e.InstallStubInternal(key)

	var keys []string

	e.ScanKeys("", "*", func(k string) bool {
		keys = append(keys, k)

		return true
	})

	if e.KeyCount() != 1 || !slices.Equal(keys, []string{"k"}) || !slices.Equal(e.MatchKeys("k*"), keys) {
		t.Fatalf("cold inventory %q", keys)
	}

	if got := slices.Collect(e.Subscriptions()); len(got) != 1 || got[0].Key != key || calls != 0 || e.index.DataInternal(key) != nil {
		t.Fatal("enumeration did not preserve the bare stub")
	}

	if _, _, _, err := e.GetSnapshot("k"); !errors.Is(err, ErrEffectNotFound) || !e.isServed([]byte(key)) {
		t.Fatalf("missing frontier lost responsibility or fabricated absence: %v", err)
	}

	available = []Tip{a, b}

	if _, err := e.frontier(key, true); !errors.Is(err, ErrEffectNotFound) || !e.index.ContainsInternal(key).IsStub() {
		t.Fatalf("local-only lookup bypassed a miss: %v", err)
	}

	got, err := e.frontier(key, false)
	if err != nil || !slices.Equal(got.Tips(), available) || calls != 6 || e.VertexCount() != 2 || e.HasProjection(key, unrelated) {
		t.Fatalf("unexpected recovery %v, calls %d, vertices %d: %v", got, calls, e.VertexCount(), err)
	}
}

func TestObserveColdFrontierWithoutEffects(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	key := logicalAddress("k")
	e.InstallStubInternal(key)

	var published []Tip

	Hooks.GetFrontier.Add(1, func(_ *Engine, k string, local bool, _ []Tip) []Tip {
		if k != key || local {
			t.Fatalf("unexpected observation %q local=%v", k, local)
		}

		return published
	})
	Hooks.GetEffects.Add(1, func(*Engine, string, bool, Effects, ...Tip) Effects {
		t.Fatal("observation fetched effect bodies")

		return nil
	})

	c := e.NewContext()
	defer c.Abort()

	if _, err := c.ObserveInternal(key); !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("missing frontier treated as empty: %v", err)
	}

	published = []Tip{{7, 1}, {8, 2}}

	got, err := c.ObserveInternal(key)
	if err != nil || !slices.Equal(got, published) || !e.index.ContainsInternal(key).IsStub() {
		t.Fatalf("cold observation %v: %v", got, err)
	}

	got[0] = Tip{}

	if published[0] != (Tip{7, 1}) {
		t.Fatal("observation borrowed the provider's slice")
	}
}

func TestColdLookupOvertakenByWriteAndEviction(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	key := logicalAddress("k")
	old := Tip{7, 1}
	records := Effects{old: residentScalarSet("k", "old")}
	published := []Tip{old}

	Hooks.ShouldUnsubscribe.Add(1, func(*Engine, string, bool) bool { return false })
	Hooks.PublishFrontier.Add(1, func(_ *Engine, _ string, _ bool, tips ...Tip) { published = tips })
	Hooks.StoreEffects.Add(1, func(_ *Engine, _ string, batch ...EffectRecord) {
		for _, record := range batch {
			records[record.Tip] = record.Effect
		}
	})
	Hooks.GetEffects.Add(1, func(_ *Engine, _ string, _ bool, got Effects, tips ...Tip) Effects {
		for _, tip := range tips {
			got[tip] = records[tip]
		}

		return got
	})

	first := true

	Hooks.GetFrontier.Add(1, func(_ *Engine, _ string, _ bool, _ []Tip) []Tip {
		sampled := published

		if first {
			// A second operation rehydrates, publishes and evicts before
			// the first lookup can return its old answer.
			first = false

			durableSet(t, e, "k", "new")

			if _, released := e.evictResidentData(key, e.index.DataInternal(key)); !released || !e.index.ContainsInternal(key).IsStub() {
				t.Fatal("second operation did not evict")
			}
		}

		return sampled
	})
	e.InstallStubInternal(key)

	got, err := e.frontier(key, false)
	if err != nil || got.Contains(old) || !slices.Equal(got.Tips(), published) || e.HasProjection(key, old) {
		t.Fatalf("stale frontier installed %v, published %v: %v", got, published, err)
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

	e.InstallStubInternal(key)

	tips := []Tip{tip, parent}

	Hooks.GetFrontier.Add(1, func(_ *Engine, _ string, _ bool, _ []Tip) []Tip { return tips })

	_, err := e.frontier(key, false)
	if !errors.Is(err, ErrEffectNotFound) || !e.index.ContainsInternal(key).IsStub() || e.VertexCount() != 0 {
		t.Fatalf("incomplete recovery %v", err)
	}

	// Previously published tips can be known without establishing coverage.
	// A reader still needs the missing parent to reconstruct this value.
	tips = []Tip{tip}

	if _, err := e.frontier(key, false); err != nil {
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
