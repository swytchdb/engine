// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package graphstore

import (
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func closeTestEngine(t *testing.T, e *effects.Engine) {
	t.Helper()

	if err := e.Close(); err != nil {
		t.Errorf("close engine: %v", err)
	}
}

func TestRetainSubscriptionsOnlyOnActiveEngines(t *testing.T) {
	key := keytrie.LogicalAddress("k")

	database := effects.NewEngine(effects.EngineConfig{DataDir: t.TempDir()})
	defer closeTestEngine(t, database)

	cache := effects.NewEngine(effects.EngineConfig{})
	defer closeTestEngine(t, cache)

	if effects.Hooks.ApplyShouldUnsubscribe(database, key) || !effects.Hooks.ApplyShouldUnsubscribe(cache, key) {
		t.Fatal("Graphstore must only retain interest on the engine it serves")
	}
}

func TestStorageHooksWithoutFrontier(t *testing.T) {
	cfg := effects.EngineConfig{DataDir: t.TempDir()}
	e := effects.NewEngine(cfg)
	key := keytrie.LogicalAddress("k")
	a, b, missing := ID{7, 1}, ID{8, 2}, ID{7, 3}
	record := func(id ID) effects.EffectRecord {
		return effects.EffectRecord{Tip: id, Effect: &pb.Effect{NodeId: id[0], Key: []byte("k"), IKey: []byte(key)}}
	}
	effects.Hooks.RunStoreEffects(e, key, record(a), record(b))

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := effects.NewEngine(cfg)
	defer closeTestEngine(t, reopened)

	if reopened.VertexCount() != 0 {
		t.Fatal("replay promoted stored records without a published frontier")
	}

	got := effects.Hooks.ApplyGetEffects(reopened, key, true, a, missing, b)
	if got[a].GetNodeId() != a[0] || got[b].GetNodeId() != b[0] || got[missing] != nil {
		t.Fatalf("batch lookup returned %v", got)
	}

	// A batch may cross the boundary between the recovered package and
	// this process's asynchronous appends, in either request order.
	c := ID{9, 4}
	effects.Hooks.RunStoreEffects(reopened, key, record(c))

	for _, batch := range [][]ID{{a, missing, c}, {c, missing, a}} {
		got = effects.Hooks.ApplyGetEffects(reopened, key, true, batch...)
		if got[a].GetNodeId() != a[0] || got[c].GetNodeId() != c[0] || got[missing] != nil {
			t.Fatalf("mixed batch %v returned %v", batch, got)
		}
	}

	other := keytrie.LogicalAddress("other")
	if effects.Hooks.ApplyGetEffects(reopened, other, true, a)[a] != nil {
		t.Fatal("lookup crossed physical projections")
	}

	if reopened.VertexCount() != 0 {
		t.Fatal("lookup inserted a vertex into the DAG")
	}
}
