package cloxcache_test

import (
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/modules/cloxcache"
)

func closeTestEngine(t *testing.T, e *effects.Engine) {
	t.Helper()

	if err := e.Close(); err != nil {
		t.Errorf("close engine: %v", err)
	}
}

func TestStorageHooks(t *testing.T) {
	a := effects.NewEngine(effects.EngineConfig{})

	b := effects.NewEngine(effects.EngineConfig{})
	defer closeTestEngine(t, b)

	key := keytrie.LogicalAddress("x")
	other := keytrie.LogicalAddress("y")
	first, second := effects.Tip{1, 7}, effects.Tip{1, 8}
	x, y := &pb.Effect{IKey: []byte(key)}, &pb.Effect{IKey: []byte(other)}
	z := &pb.Effect{IKey: []byte(key)}
	h := effects.Hooks
	h.RunStoreEffects(a, key, effects.EffectRecord{Tip: first, Effect: x}, effects.EffectRecord{Tip: second, Effect: z})
	h.RunStoreEffects(b, other, effects.EffectRecord{Tip: first, Effect: y})

	got := h.ApplyGetEffects(a, key, true, first, second)
	if got[first] != x || got[second] != z || h.ApplyGetEffects(b, other, false, first)[first] != y {
		t.Fatal("lost batch member or crossed engine boundaries")
	}

	if a.VertexCount() != 0 {
		t.Fatal("storage inserted a vertex into the DAG")
	}

	h.RunReclaimEffects(a, key, first, second)

	got = h.ApplyGetEffects(a, key, false, first, second)
	if got[first] != nil || got[second] != nil || h.ApplyGetEffects(b, other, false, first)[first] != y {
		t.Fatal("reclaim affected the wrong entries")
	}

	h.RunStoreEffects(a, key, effects.EffectRecord{Tip: first, Effect: x})

	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	if h.ApplyGetEffects(a, key, false, first)[first] != nil {
		t.Fatal("drain retained the cache")
	}
}

func TestUnregistered(t *testing.T) {
	h := effects.Hooks

	h.Reset()
	defer func() {
		h.Reset()
		effects.RegisterPeerAcquisition()
		cloxcache.Register()
	}()

	e := effects.NewEngine(effects.EngineConfig{})
	defer closeTestEngine(t, e)

	tip := effects.Tip{1, 7}
	key := keytrie.LogicalAddress("x")
	eff := &pb.Effect{IKey: []byte(key)}
	h.RunStoreEffects(e, key, effects.EffectRecord{Tip: tip, Effect: eff})

	if h.ApplyGetEffects(e, key, false, tip)[tip] != nil {
		t.Fatal("unregistered cache served a record")
	}
}
