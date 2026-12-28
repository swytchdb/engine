package effects

import (
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestModuleHooks(t *testing.T) {
	defer Hooks.Reset()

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
	defer Hooks.Reset()

	key := logicalAddress("k")
	calls := make(map[Tip]int)

	var e *Engine

	Hooks.GetEffect.Add(10, func(engine *Engine, address string, tip Tip, current *pb.Effect) *pb.Effect {
		if engine != e || address != key || current != nil {
			t.Fatalf("unexpected request %p %q %v", engine, address, current)
		}

		calls[tip]++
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

	if _, err := e.getEffect(key, tip); err != nil || calls[tip] != 1 {
		t.Fatalf("cache hit: %v calls=%v", err, calls)
	}

	e.broadcaster = &mockBroadcaster{}

	root := Tip{7, 2}
	if _, err := e.frontierRoot(key, root, nil); err != nil || calls[root] != 1 {
		t.Fatalf("frontier fallback: %v calls=%v", err, calls)
	}

	ancestor := Tip{7, 3}
	if _, err := e.fetchFrontierAncestry(key, ancestor, nil, nil); err != nil || calls[ancestor] != 1 || e.effectCache.getVertex(ancestor) == nil {
		t.Fatalf("ancestry fallback: %v calls=%v", err, calls)
	}
}

func TestGetEffectColdGraphBeforeHooks(t *testing.T) {
	Hooks.GetEffect.Add(10, func(*Engine, string, Tip, *pb.Effect) *pb.Effect {
		t.Fatal("external provider called for a local disk hit")

		return nil
	})
	t.Cleanup(Hooks.Reset)
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)
	durableSet(t, e, "k", "v")

	key := logicalAddress("k")
	tip := e.index.ContainsInternal(key).Tips()[0]
	coldTestKey(t, e, "k")

	if e.effectCache.getVertex(tip) != nil {
		t.Fatal("expected cold tip")
	}

	if eff, err := e.getEffect(key, tip); err != nil || eff == nil {
		t.Fatalf("disk lookup: %v %v", eff, err)
	}
}
