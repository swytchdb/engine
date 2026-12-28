package effects

import (
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/modules/graphstore"
)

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

func TestGetEffectHook(t *testing.T) {
	defer restoreStorageHooks()

	key := logicalAddress("k")
	calls := make(map[Tip]int)

	var e *Engine

	Hooks.GetEffect.Add(10, func(engine *Engine, address string, tip Tip, current *pb.Effect) *pb.Effect {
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

	var pins []Tip

	tip := Tip{7, 1}
	if _, err := e.getEffectWithPins(key, tip, &pins); err != nil || len(pins) != 1 || pins[0] != tip {
		t.Fatalf("standalone acquisition: %v pins=%v", err, pins)
	}
	defer e.effectCache.Decref(tip)

	if _, err := e.getEffect(key, tip); err != nil || calls[tip] != 2 {
		t.Fatalf("cache hit: %v calls=%v", err, calls)
	}

	e.broadcaster = &mockBroadcaster{}

	root := Tip{7, 2}
	if _, err := e.frontierRoot(key, root, nil); err != nil || calls[root] != 1 {
		t.Fatalf("frontier fallback: %v calls=%v", err, calls)
	}

	ancestor := Tip{7, 3}
	if _, err := e.fetchFrontierAncestry(key, ancestor, nil, nil); err != nil || calls[ancestor] != 1 || e.effectCache.GetVertex(ancestor) == nil {
		t.Fatalf("ancestry fallback: %v calls=%v", err, calls)
	}
}

func TestGetEffectColdGraphComposes(t *testing.T) {
	var observed *pb.Effect

	Hooks.GetEffect.Add(30, func(_ *Engine, _ string, _ Tip, current *pb.Effect) *pb.Effect {
		observed = current

		return current
	})
	t.Cleanup(restoreStorageHooks)
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)
	durableSet(t, e, "k", "v")

	key := logicalAddress("k")
	tip := e.index.ContainsInternal(key).Tips()[0]
	coldTestKey(t, e, "k")

	if e.effectCache.GetVertex(tip) != nil {
		t.Fatal("expected cold tip")
	}

	if eff, err := e.getEffect(key, tip); err != nil || eff == nil || observed != eff {
		t.Fatalf("disk lookup: %v %v", eff, err)
	}
}

func restoreStorageHooks() {
	Hooks.Reset()
	RegisterVertexPool()
	RegisterGraphstore()
	RegisterPeerAcquisition()
	RegisterTestPolicy()
}

func TestGraphstoreHydratesHistoryWithoutPublication(t *testing.T) {
	t.Cleanup(restoreStorageHooks)
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	key := logicalAddress("k")

	durableSet(t, e, "k", "first")
	first := e.index.ContainsInternal(key).Tips()[0]
	durableSet(t, e, "k", "second")
	last := e.index.ContainsInternal(key).Tips()[0]
	coldTestKey(t, e, "k")

	seen := make(map[Tip]int)

	Hooks.HydrateEffect.Add(10, func(engine *Engine, id Tip, eff *pb.Effect, root bool, keys ...string) {
		if engine != e || len(keys) != 1 || keys[0] != key || eff == nil {
			t.Errorf("unexpected hydration: %v %v", id, keys)
		}

		seen[id]++
	})

	fail := func(*Engine, Tip, *pb.Effect) { t.Error("recovery announced new history") }
	Hooks.OnLocalMint.Add(10, fail)
	Hooks.OnLocalEffect.Add(10, fail)
	Hooks.OnStorageFrontier.Add(10, func(*Engine, string, bool) { t.Error("recovery changed a frontier") })

	before := e.DiskReads()
	if got := Hooks.ApplyGetEffect(e, key, last); got == nil || string(got.GetData().GetRaw()) != "second" {
		t.Fatalf("requested effect = %v", got)
	}

	if seen[first] != 1 || seen[last] != 1 || e.DiskReads() != before+1 {
		t.Fatalf("hydrated %v, disk reads %d", seen, e.DiskReads()-before)
	}

	if got := Hooks.ApplyGetEffect(e, key, first); got == nil || string(got.GetData().GetRaw()) != "first" || e.DiskReads() != before+1 {
		t.Fatalf("sibling history not retained: %v", got)
	}
}

func TestHydrateEffectBindOwnershipAndRoot(t *testing.T) {
	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	a, b, c := logicalAddress("a"), logicalAddress("b"), logicalAddress("c")
	id := Tip{7, 42}

	bind := &pb.TransactionalBindEffect{}
	for i, key := range []string{a, b, c} {
		bind.Keys = append(bind.Keys, &pb.TransactionalBindEffect_KeyBind{Key: []byte(key), NewTip: toPbRef(Tip{7, uint64(i + 1)})})
	}

	eff := &pb.Effect{Kind: &pb.Effect_TxnBind{TxnBind: bind}}
	Hooks.RunHydrateEffect(e, id, eff, true, a, b)

	if !e.effectCache.OwnsCreation(a, id) || !e.effectCache.OwnsCreation(b, id) || e.effectCache.OwnsCreation(c, id) {
		t.Fatal("hydration must acquire only the supplied keys")
	}

	Hooks.RunHydrateEffect(e, id, eff, false, c)

	if !e.effectCache.OwnsCreation(c, id) {
		t.Fatal("missing third ownership")
	}

	for _, key := range []string{a, b, c} {
		visited := false

		e.effectCache.VisitAncestryInternal(key, id, func(_ Tip, _ *pb.Effect, root bool) bool {
			visited = true

			if root != (key != c) {
				t.Errorf("root for %q = %v", key, root)
			}

			return false
		})

		if !visited {
			t.Fatal("no hydrated bind")
		}
	}
}

func TestHydrationCacheFailureDoesNotVetoAcquisition(t *testing.T) {
	t.Cleanup(restoreStorageHooks)
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	key := logicalAddress("k")

	durableSet(t, e, "k", "requested")
	requested := e.index.ContainsInternal(key).Tips()[0]
	coldTestKey(t, e, "k")

	// The snapshot decodes successfully but the pool cannot pin its missing proof.
	rejected := Tip{7, 42}
	snapshot := &pb.Effect{IKey: []byte(key), Key: []byte("k"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
		Evidence: &pb.BindEvidence{Deps: []*pb.EffectRef{{NodeId: 7, Offset: 41}}},
	}}}

	body, err := MarshalEffect(snapshot)
	if err != nil {
		t.Fatal(err)
	}

	data, err := MarshalEffect(residentScalarSet("k", "requested"))
	if err != nil {
		t.Fatal(err)
	}

	done, err := e.tier.store.UpdateKey(e.tier.storageAddress(key), true, func(_ string, tips []Tip, _ bool) (*graphstore.Update, error) {
		return &graphstore.Update{Tips: tips, Replace: true, WriteRecords: func(emit func(graphstore.Record) error, _ graphstore.SharedEmitter) error {
			if err := emit(graphstore.Record{ID: rejected, Data: body}); err != nil {
				return err
			}

			return emit(graphstore.Record{ID: requested, Data: data})
		}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := done.Wait(); err != nil {
		t.Fatal(err)
	}

	seen := map[Tip]int{}

	Hooks.HydrateEffect.Add(10, func(_ *Engine, id Tip, _ *pb.Effect, _ bool, _ ...string) { seen[id]++ })

	before := e.StorageStats().ReadFailures

	got := Hooks.ApplyGetEffect(e, key, requested)
	if string(got.GetData().GetRaw()) != "requested" || seen[rejected] != 1 || seen[requested] != 1 {
		t.Fatalf("got %v, later observer saw %v", got, seen)
	}

	if _, ok := e.effectCache.Get(rejected); ok {
		t.Fatal("pool accepted snapshot without its proof")
	}

	if _, ok := e.effectCache.Get(requested); !ok {
		t.Fatal("pool did not receive subsequent record")
	}

	if !e.index.LoadDataInternal(key).cold.Load() {
		t.Fatal("partial cache marked resident")
	}

	if got := Hooks.ApplyGetEffect(e, key, rejected); got.GetSnapshot() == nil {
		t.Fatal("could not retrieve the uncached snapshot again")
	}

	if e.StorageStats().ReadFailures != before {
		t.Fatal("cache rejection counted as disk failure")
	}
}

func TestGraphstoreWithoutHydrationConsumers(t *testing.T) {
	dir := t.TempDir()
	writer := durableTestEngine(t, dir)
	durableSet(t, writer, "k", "disk")

	key := logicalAddress("k")
	tip := writer.index.ContainsInternal(key).Tips()[0]
	closeTestEngine(t, writer)

	Hooks.Reset()
	t.Cleanup(restoreStorageHooks)
	RegisterGraphstore()

	reader := durableTestEngine(t, dir)
	stopMemoryGovernorForTest(reader)

	// A provider must be able to answer again without anybody retaining
	// the result of the first acquisition.
	for range 2 {
		got := Hooks.ApplyGetEffect(reader, key, tip)
		if string(got.GetData().GetRaw()) != "disk" {
			t.Fatalf("disk lookup without consumers returned %v", got)
		}
	}

	if _, ok := reader.effectCache.Get(tip); ok {
		t.Fatal("graphstore populated an unregistered pool")
	}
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

	Hooks.GetEffect.Add(15, func(_ *Engine, _ string, _ Tip, current *pb.Effect) *pb.Effect {
		seen = append(seen, current)

		return replacement
	})

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	e.broadcaster = peer
	defer func() { e.broadcaster = nil }()

	for _, id := range []Tip{tip, tip, {7, 2}} {
		if got, err := e.getEffect(key, id); err != nil || got != replacement {
			t.Fatalf("filter result %p, err %v", got, err)
		}
	}

	if calls != 2 || len(seen) != 3 || seen[0] == nil || seen[0] == replacement || seen[1] != replacement || seen[2] != nil {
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

	if eff, err := e.frontierRoot(key, tip, nil); eff != nil || !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("required frontier: got %v, %v", eff, err)
	}

	// No provider supplied the record and no holder confirmed a boundary.
	_, complete, err := e.closeIngestedFrontier(key, []Tip{tip}, make(map[Tip]error))
	if complete || !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("missing root: complete=%v err=%v", complete, err)
	}
}
