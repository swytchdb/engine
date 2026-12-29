// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"slices"
	"testing"

	"github.com/swytchdb/engine/keytrie"
)

func TestPendingPublicationHasNoFrontier(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	Hooks.OnStorageFrontier.Add(1, func(*Engine, string, bool, ...Tip) { t.Fatal("unpublished frontier") })

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	key := logicalAddress("k")

	leaf := e.beginPublication(key)
	if e.index.ContainsInternal(key) != nil || e.KeyCount() != 0 || len(e.index.KeysInternal()) != 0 {
		t.Fatal("pending writer made a key visible")
	}

	e.endPublication(key, leaf)

	if e.dagFor(key) != nil {
		t.Fatal("abandoned writer retained the graph")
	}
}

func TestFrontierObserverCanReadNewDAGWithoutStorage(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	key := logicalAddress("k")

	var observed []Tip

	Hooks.OnStorageFrontier.Add(1, func(e *Engine, k string, deleted bool, tips ...Tip) {
		if k != key || deleted {
			return
		}

		for _, tip := range tips {
			if e.GetEffect(k, tip) == nil {
				t.Errorf("announced %v without its record", tip)
			}

			observed = append(observed, tip)
		}
	})

	e := NewEngine(EngineConfig{})
	defer e.Close()

	first, second := Tip{7, 1}, Tip{7, 2}
	for _, id := range []Tip{first, second} {
		eff := residentScalarSet("k", "value")
		if id == second {
			eff.Deps = toPbRefs([]Tip{first})
		}

		if err := e.InstallCloudTipsInternal(key, []Tip{id}, []CloudEffect{{Tip: id, Eff: eff}}); err != nil {
			t.Fatal(err)
		}
	}

	if !slices.Equal(observed, []Tip{first, second}) {
		t.Fatalf("frontiers %v", observed)
	}
}

func TestPublicationWithoutProviderCompletion(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	key := logicalAddress("shared")

	var (
		queued             []EffectRecord
		frontier           []Tip
		drained, bindBatch bool
	)

	Hooks.OnStorageFrontier.Add(1, func(e *Engine, k string, deleted bool, tips ...Tip) {
		if k == key {
			frontier = tips
		}
	})
	Hooks.StoreEffects.Add(1, func(e *Engine, k string, records ...EffectRecord) {
		if k != key {
			t.Fatalf("unexpected key %q", k)
		}

		if len(frontier) == 0 || !slices.Equal(frontier, e.index.ContainsInternal(k).Tips()) {
			t.Fatalf("not published: %v", frontier)
		}

		for _, r := range records {
			if r.Effect.GetTxnBind() != nil {
				if len(records) != 2 || len(frontier) != 1 || frontier[0] != r.Tip {
					t.Fatal("transaction frontier must select the bind alone")
				}

				bindBatch = true
			}
		}

		queued = append(queued, records...)
	})
	Hooks.Drain.Add(1, func(e *Engine) {
		for _, r := range queued {
			if r.Effect == nil {
				t.Fatal("lost queued reference")
			}
		}

		drained = true
	})

	e := NewEngine(EngineConfig{})
	if err := e.Subscribe("shared"); err != nil {
		t.Fatal(err)
	}

	queued = nil // The subscription is a separate publication.
	c := e.NewContext()
	c.BeginTx()

	if err := c.Emit(scalarSet("shared", "discard")); err != nil {
		t.Fatal(err)
	}

	c.Abort()

	if len(queued) != 0 {
		t.Fatalf("unpublished effects: %v", queued)
	}

	c.BeginTx()

	if err := c.Emit(scalarSet("shared", "committed")); err != nil {
		t.Fatal(err)
	}

	if len(queued) != 0 {
		t.Fatal("stored staged transaction")
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	if drained || !bindBatch {
		t.Fatalf("drained=%v bind batch=%v", drained, bindBatch)
	}

	if got := durableValue(t, e, "shared"); got != "committed" {
		t.Fatal(got)
	}

	closeTestEngine(t, e)

	if !drained {
		t.Fatal("missing drain")
	}
}

func TestFrontierWithoutStorageAfterOverlappingPublication(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	key := logicalAddress("k")
	first, second := keytrie.NewTipSet(Tip{7, 1}), keytrie.NewTipSet(Tip{7, 2})

	var last []Tip

	Hooks.OnStorageFrontier.Add(1, func(e *Engine, k string, _ bool, tips ...Tip) {
		// The second CAS and both of its callbacks finish while the first
		// notification is still in progress.
		if slices.Equal(tips, first.Tips()) {
			if _, ok := e.index.InsertInternal(k, first, second); !ok {
				t.Fatal("second publication failed")
			}

			e.announceFrontier(k, second)
		}
	})
	Hooks.OnStorageFrontier.Add(2, func(_ *Engine, _ string, _ bool, tips ...Tip) {
		last = tips
	})

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	if _, ok := e.index.InsertInternal(key, nil, first); !ok {
		t.Fatal("first publication failed")
	}

	e.announceFrontier(key, first)

	if !slices.Equal(last, second.Tips()) {
		t.Fatalf("last announcement %v, want %v", last, second.Tips())
	}
}

func TestFrontierWithoutStorage(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	key := logicalAddress("k")

	var (
		announced []Tip
		removed   bool
	)

	Hooks.OnStorageFrontier.Add(1, func(_ *Engine, k string, deleted bool, tips ...Tip) {
		if k != key {
			t.Fatal(k)
		}

		removed, announced = deleted, tips
	})

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	durableSet(t, e, "k", "v")

	tips := e.index.ContainsInternal(key)
	if removed || len(announced) == 0 || !slices.Equal(announced, tips.Tips()) {
		t.Fatal(announced)
	}

	if got := durableValue(t, e, "k"); got != "v" {
		t.Fatal(got)
	}

	e.index.DeleteInternal(key, tips)

	if !removed || len(announced) != 0 {
		t.Fatal("missing deletion")
	}
}
