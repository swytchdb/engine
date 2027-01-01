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
	"sync"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestSubscriberHooks(t *testing.T) {
	var h EngineHooks

	key := logicalAddress("k")

	h.FilterSubscribers.Add(1, func(_ *Engine, _ string, peers []pb.NodeID) []pb.NodeID {
		return peers[1:]
	})
	h.FilterSubscribers.Add(10, func(e *Engine, k string, peers []pb.NodeID) []pb.NodeID {
		if e != nil || k != key || len(peers) != 1 || peers[0] != 2 {
			t.Fatalf("unexpected filter input %q %v", k, peers)
		}

		h.RunRecruit(e, k, 3)

		return peers
	})

	var recruited pb.NodeID

	h.Recruit.Add(1, func(e *Engine, k string, id pb.NodeID) {
		if e == nil && k == key {
			recruited = id
		}
	})

	got := h.ApplyFilterSubscribers(nil, key, []pb.NodeID{1, 2})
	if len(got) != 1 || got[0] != 2 || recruited != 3 {
		t.Fatalf("subscribers %v, recruited %v", got, recruited)
	}
}

func TestModuleHooks(t *testing.T) {
	defer restoreStorageHooks()

	var (
		opened *Engine
		drains int
	)

	Hooks.ModInit.Add(1, func(e *Engine, cfg EngineConfig) (EngineConfig, error) {
		opened = e
		cfg.MemoryLimit = 64 << 20

		return cfg, nil
	})
	Hooks.ModStart.Add(1, func(e *Engine) error {
		if e != opened || e.memTarget != 64<<20 || e.memGovStop != nil {
			t.Fatal("module started before configuration or after governor")
		}

		return nil
	})
	Hooks.Drain.Add(1, func(e *Engine) {
		if e != opened || !e.closed.Load() {
			t.Fatal("drain ran before shutdown or on wrong engine")
		}

		drains++
	})
	e := NewEngine(EngineConfig{})
	closeTestEngine(t, e)
	closeTestEngine(t, e)

	if drains != 1 {
		t.Fatalf("drains = %d", drains)
	}

	failure := errors.New("could not start")

	Hooks.ModStart.Add(2, func(*Engine) error { return failure })

	if _, err := OpenEngine(t.Context(), EngineConfig{}); !errors.Is(err, failure) || drains != 2 {
		t.Fatalf("failed startup: err=%v drains=%d", err, drains)
	}
}

func TestStartupIdentityFilters(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(restoreStorageHooks)
	Hooks.StartupNodeID.Add(2, func(_ *Engine, _ EngineConfig, current pb.NodeID) (pb.NodeID, error) {
		return current * 2, nil
	})
	Hooks.StartupNodeID.Add(1, func(_ *Engine, _ EngineConfig, current pb.NodeID) (pb.NodeID, error) {
		return current + 1, nil
	})
	Hooks.StartupOffset.Add(1, func(e *Engine, _ EngineConfig, current uint64) (uint64, error) {
		if e.NodeID() != 42 || current != 0 {
			t.Fatalf("identity=%d offset=%d", e.NodeID(), current)
		}

		return 100, nil
	})
	Hooks.StartupOffset.Add(2, func(_ *Engine, _ EngineConfig, current uint64) (uint64, error) { return current + 5, nil })
	Hooks.ModStart.Add(1, func(e *Engine) error {
		if got := e.nextOffset(); got != (Tip{42, 106}) {
			t.Fatalf("first tip %v", got)
		}

		return nil
	})
	e := NewEngine(EngineConfig{NodeID: 20})
	closeTestEngine(t, e)
}

func TestStartupFilterFailureDrainsBeforeServing(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(restoreStorageHooks)

	failure := errors.New("cannot reserve offsets")
	drained := false

	Hooks.StartupOffset.Add(1, func(*Engine, EngineConfig, uint64) (uint64, error) { return 0, failure })
	Hooks.ModStart.Add(1, func(*Engine) error {
		t.Fatal("started after reservation failed")

		return nil
	})
	Hooks.Drain.Add(1, func(*Engine) { drained = true })

	e, err := OpenEngine(t.Context(), EngineConfig{})
	if e != nil || !errors.Is(err, failure) || !drained {
		t.Fatalf("opened=%v drained=%v error=%v", e != nil, drained, err)
	}
}

func TestGetEffectHook(t *testing.T) {
	defer restoreStorageHooks()

	key := logicalAddress("k")
	calls := make(map[Tip]int)

	var e *Engine

	provideTestEffects(10, func(engine *Engine, address string, tip Tip, current *pb.Effect) *pb.Effect {
		if engine != e || address != key {
			t.Fatalf("unexpected request %p %q %v", engine, address, current)
		}

		calls[tip]++

		if current != nil {
			return current
		}

		eff := cutEffect(tip)
		eff.Hlc = sTs(int64(tip[1]))
		eff.ForkChoiceHash = ComputeForkChoiceHash(pb.NodeID(tip[0]), eff.GetHlc())

		return eff
	})

	e = NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	staged := make(vertices)

	tip := Tip{7, 1}
	if _, err := e.getEffectForWalk(key, tip, staged); err != nil || len(staged) != 1 || staged[tip] == nil {
		t.Fatalf("standalone acquisition: %v staged=%v", err, staged)
	}

	if _, err := e.getEffect(key, tip); err != nil || calls[tip] != 2 {
		t.Fatalf("cache hit: %v calls=%v", err, calls)
	}

	e.broadcaster = &mockBroadcaster{}

	root := Tip{7, 2}
	if _, err := e.stageFrontierRoot(key, root, Hooks.ApplyGetEffects(e, key, false, root)[root], staged); err != nil || calls[root] != 1 {
		t.Fatalf("frontier fallback: %v calls=%v", err, calls)
	}

	ancestor := Tip{7, 3}
	if _, err := e.getEffectForWalk(key, ancestor, staged); err != nil || calls[ancestor] != 1 || staged[ancestor] == nil || e.HasProjection(key, ancestor) {
		t.Fatalf("ancestry fallback: %v calls=%v", err, calls)
	}
}

var RegisterTestGraphstore func()

func provideTestEffects(priority int, lookup func(*Engine, string, Tip, *pb.Effect) *pb.Effect) {
	Hooks.GetEffects.Add(priority, func(e *Engine, key string, _ bool, current Effects, tips ...Tip) Effects {
		for _, id := range tips {
			if eff := lookup(e, key, id, current[id]); eff != nil {
				current[id] = eff
			}
		}

		return current
	})
}

func restoreStorageHooks() {
	Hooks.Reset()
	RegisterTestGraphstore()
	RegisterPeerAcquisition()
	RegisterTestPolicy()
}

func TestGetEffectPeerComposition(t *testing.T) {
	t.Cleanup(restoreStorageHooks)

	key := logicalAddress("k")
	tip := Tip{7, 1}

	var calls int

	peer := &cutBroadcaster{load: func(id Tip) ([]byte, error) {
		calls++

		if id != tip {
			return nil, ErrEffectNotFound
		}

		return wireEffect(cutEffect(id)), nil
	}}
	replacement := residentCutEffect(tip)

	var seen []*pb.Effect

	provideTestEffects(15, func(_ *Engine, _ string, _ Tip, current *pb.Effect) *pb.Effect {
		seen = append(seen, current)

		return replacement
	})

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	e.broadcaster = peer
	defer func() { e.broadcaster = nil }()

	staged := make(vertices)

	for _, id := range []Tip{tip, tip, {7, 2}} {
		if got, err := e.getEffectForWalk(key, id, staged); err != nil || got != replacement {
			t.Fatalf("filter result %p, err %v", got, err)
		}
	}

	if calls != 3 || len(seen) != 3 || seen[0] == nil || seen[0] == replacement || seen[1] == replacement || seen[2] != nil {
		t.Fatalf("peer calls = %d, filter inputs = %v", calls, seen)
	}
}

func TestMissingRequiredEffectIsNotAnAncestryBoundary(t *testing.T) {
	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	key, tip := logicalAddress("k"), Tip{7, 42}
	if eff, err := e.getEffect(key, tip); eff != nil || !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("required effect: got %v, %v", eff, err)
	}

	if eff, err := e.stageFrontierRoot(key, tip, Hooks.ApplyGetEffects(e, key, false, tip)[tip], nil); eff != nil || !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("required frontier: got %v, %v", eff, err)
	}

	// No provider supplied the record and no holder confirmed a boundary.
	_, complete, err := e.closeIngestedFrontier(key, []Tip{tip})
	if complete || !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("missing root: complete=%v err=%v", complete, err)
	}
}

func TestStorageHookAddressesAndIndependentDAGLifetime(t *testing.T) {
	t.Cleanup(restoreStorageHooks)

	e := newEngineBase()
	defer closeTestEngine(t, e)

	a, b := logicalAddress("a"), logicalAddress("b")
	tip := Tip{1, 5}
	eff := &pb.Effect{Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte(a)}, {Key: []byte(b)}}}}}
	stored, reclaimed := map[string]int{}, map[string]int{}

	Hooks.StoreEffects.Add(15, func(_ *Engine, key string, records ...EffectRecord) { stored[key] += len(records) })
	Hooks.ReclaimEffects.Add(15, func(engine *Engine, key string, tips ...Tip) {
		if engine != e || len(tips) != 1 || tips[0] != tip {
			t.Fatal("changed reclaimed identity")
		}

		reclaimed[key]++
	})

	if err := e.putFixture(tip, eff); err != nil {
		t.Fatal(err)
	}

	if len(stored) != 0 {
		t.Fatalf("store addresses %v", stored)
	}

	v := e.vertex(b, tip)
	if v.Effect() != eff {
		t.Fatal("eviction invalidated the active DAG")
	}

	e.detach(a, tip)

	if reclaimed[a] != 1 || reclaimed[b] != 0 || e.vertex(b, tip) == nil {
		t.Fatal("retiring a projection must leave the other projection live")
	}

	e.detach(b, tip)

	if len(reclaimed) != 2 || reclaimed[a] != 1 || reclaimed[b] != 1 {
		t.Fatalf("reclaim addresses %v", reclaimed)
	}

	if v.Effect() != eff || e.vertex(b, tip) != nil {
		t.Fatal("reader and active history have different lifetimes")
	}
}

func TestReadOnlyDiscoveryWithoutStorageRetention(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(restoreStorageHooks)

	e := newEngineBase()
	defer closeTestEngine(t, e)

	key, tip := logicalAddress("k"), Tip{1, 8}
	eff := residentCutEffect(tip)

	provideTestEffects(1, func(_ *Engine, _ string, id Tip, current *pb.Effect) *pb.Effect {
		if id == tip {
			return eff
		}

		return current
	})

	d := newDag(e, key, "")
	if err := d.ingest([]Tip{tip}); err != nil {
		t.Fatal(err)
	}

	if e.VertexCount() != 0 {
		t.Fatal("read-only discovery leaked a record")
	}

	if d.nodes[tip].Effect() != eff {
		t.Fatal("prepared DAG lost effect after discovery")
	}
}

func TestAncestryUsesProvidersWithoutAdmittingRecords(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(restoreStorageHooks)

	e := newEngineBase()
	defer closeTestEngine(t, e)

	key := logicalAddress("k")
	tip, parent := Tip{7, 2}, Tip{7, 1}
	records := map[Tip]*pb.Effect{tip: cutEffect(tip, parent), parent: cutEffect(parent)}

	for _, priority := range []int{1, 25} {
		provideTestEffects(priority, func(engine *Engine, address string, id Tip, current *pb.Effect) *pb.Effect {
			if engine != e || address != key {
				t.Fatal("filter lost the lookup identity")
			}

			if priority == 1 && id == tip || priority == 25 && id == parent {
				return records[id]
			}

			return current
		})
	}

	var visits int

	e.VisitAncestryInternal(key, tip, func(id Tip, eff *pb.Effect, root bool) bool {
		if eff == nil || eff != records[id] || root || e.HasProjection(key, id) {
			t.Fatalf("unexpected ancestry result for %v", id)
		}

		visits++

		return true
	})

	if visits != 2 || e.VertexCount() != 0 {
		t.Fatalf("visited %d records, graph contains %d", visits, e.VertexCount())
	}
}

func TestStartupOffsetCrossesClockBoundary(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(restoreStorageHooks)

	const boundary = 1 << 46

	Hooks.StartupOffset.Add(1, func(*Engine, EngineConfig, uint64) (uint64, error) {
		return boundary - 1, nil
	})

	e := NewEngine(EngineConfig{NodeID: 73})
	defer closeTestEngine(t, e)

	for seq := uint64(boundary); seq <= boundary+2; seq++ {
		tip := e.nextOffset()
		if tip != (Tip{73, seq}) {
			t.Fatalf("minted %v, want sequence %d", tip, seq)
		}

		if got := e.newTransactionSnapshot().at.Epoch; got != sampleEpoch(seq) {
			t.Fatalf("clock epoch %d after minting %v", got, tip)
		}
	}
}

func TestStartupWithoutStorage(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(restoreStorageHooks)

	e, err := OpenEngine(t.Context(), EngineConfig{DataDir: t.TempDir(), NodeID: 73})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestEngine(t, e)

	if e.nextOffset() != (Tip{73, 1}) {
		t.Fatal("unexpected storage or identity without providers")
	}
}

func TestIncomingFetchComposesWithoutForwarding(t *testing.T) {
	t.Cleanup(restoreStorageHooks)

	e := newTestEngine(&cutBroadcaster{load: func(id Tip) ([]byte, error) {
		t.Errorf("forwarded peer request for %v", id)

		return nil, ErrEffectNotFound
	}})
	defer closeTestEngine(t, e)

	key, tip := logicalAddress("k"), Tip{7, 42}
	want := cutEffect(tip)

	provideTestEffects(30, func(engine *Engine, address string, id Tip, current *pb.Effect) *pb.Effect {
		if engine == e && address == key && id == tip {
			return want
		}

		return current
	})

	var got *pb.Effect

	e.ServeFrontierInternal(key, []Tip{tip}, nil, func(_ Tip, record *pb.Effect, _ bool) bool {
		got = record

		return false
	})

	if got != want || e.HasProjection(key, tip) {
		t.Fatal("later provider should answer without changing the DAG")
	}
}

// retainTestRecords models storage that outlives a completed discovery.
// The engine fixture deliberately has no built-in cache.
func retainTestRecords(t *testing.T, engine *Engine) {
	t.Helper()
	t.Cleanup(restoreStorageHooks)

	var records sync.Map

	Hooks.StoreEffects.Add(0, func(e *Engine, _ string, batch ...EffectRecord) {
		if e == engine {
			for _, r := range batch {
				records.Store(r.Tip, r.Effect)
			}
		}
	})
	Hooks.ReclaimEffects.Add(0, func(e *Engine, _ string, tips ...Tip) {
		if e == engine {
			for _, id := range tips {
				records.Delete(id)
			}
		}
	})
	provideTestEffects(0, func(e *Engine, _ string, id Tip, current *pb.Effect) *pb.Effect {
		if e == engine && current == nil {
			if v, ok := records.Load(id); ok {
				return v.(*pb.Effect)
			}
		}

		return current
	})
}
