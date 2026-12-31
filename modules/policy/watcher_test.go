package policy

import (
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func emitSafetyTest(t *testing.T, e *effects.Engine, key, field, value string, remove bool) {
	t.Helper()

	ctx := e.NewContext()

	data := &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_Raw{Raw: []byte(value)}}
	if field != "" {
		data.Collection = pb.CollectionKind_KEYED
		data.Id = []byte(field)
	}

	if remove {
		data.Op = pb.EffectOp_REMOVE_OP
	}

	if err := ctx.Emit(&pb.Effect{Key: []byte(key), Kind: &pb.Effect_Data{Data: data}}); err != nil {
		t.Fatal(err)
	}

	if err := ctx.Flush(); err != nil {
		t.Fatal(err)
	}
}

func waitSafetyTest(t *testing.T, e *effects.Engine, want map[string]SafetyMode) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)

	for {
		match := true
		got := make(map[string]SafetyMode, len(want))

		for key, mode := range want {
			got[key] = SafetyModeForKey(e, key)
			if got[key] != mode {
				match = false
			}
		}

		if match {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("node %d policy did not update: got %v, want %v", e.NodeID(), got, want)
		}

		time.Sleep(time.Millisecond)
	}
}

func TestSafetyWatcherLoadsAndTracksOrdinaryEffects(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	emitSafetyTest(t, e, ClusterSafetyKey, "", "unsafe", false)
	emitSafetyTest(t, e, KeySafetyKey, "sessions::*", "safe", false)

	w := testWatcher(e)
	if err := w.start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer w.stop()

	waitSafetyTest(t, e, map[string]SafetyMode{"other": UnsafeMode, "sessions::a": SafeMode})
	emitSafetyTest(t, e, KeySafetyKey, "sessions::a", "unsafe", false)
	waitSafetyTest(t, e, map[string]SafetyMode{"sessions::a": UnsafeMode, "sessions::b": SafeMode})
	emitSafetyTest(t, e, KeySafetyKey, "sessions::a", "", true)
	waitSafetyTest(t, e, map[string]SafetyMode{"sessions::a": SafeMode})
	emitSafetyTest(t, e, KeySafetyKey, "", "", true)
	waitSafetyTest(t, e, map[string]SafetyMode{"sessions::a": UnsafeMode})
	emitSafetyTest(t, e, ClusterSafetyKey, "", "", true)
	waitSafetyTest(t, e, map[string]SafetyMode{"other": SafeMode, "sessions::a": SafeMode})
}

func TestSafetyWatcherInvalidConfigurationUsesDefaults(t *testing.T) {
	for _, tc := range []struct {
		name, key, field, value string
	}{
		{"cluster mode", ClusterSafetyKey, "", "typo"},
		{"cluster type", ClusterSafetyKey, "mode", "unsafe"},
		{"override mode", KeySafetyKey, "bad:*", "typo"},
		{"override type", KeySafetyKey, "", "unsafe"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := effects.NewEngine(effects.EngineConfig{})

			t.Cleanup(func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			})

			w := testWatcher(e)
			emitSafetyTest(t, e, ClusterSafetyKey, "", "unsafe", false)
			emitSafetyTest(t, e, KeySafetyKey, "sessions::*", "unsafe", false)

			if err := w.refresh(); err != nil {
				t.Fatal(err)
			}

			emitSafetyTest(t, e, tc.key, "", "", true)
			emitSafetyTest(t, e, tc.key, tc.field, tc.value, false)

			if err := w.refresh(); err != nil {
				t.Fatalf("invalid stored policy should fall back, not fail: %v", err)
			}

			// Neither a previous policy nor the valid sibling key may leave
			// application keys unsafe. Internal keys retain their exception.
			want := map[string]SafetyMode{
				"other": SafeMode, "sessions::a": SafeMode,
				"bad:a": SafeMode, ClusterSafetyKey: UnsafeMode,
				KeySafetyKey: UnsafeMode,
			}
			for key, mode := range want {
				if got := SafetyModeForKey(e, key); got != mode {
					t.Fatalf("fallback policy for %s = %s, want %s", key, got, mode)
				}
			}

			if err := w.start(t.Context()); err != nil {
				t.Fatalf("invalid stored policy prevented watcher startup: %v", err)
			}
			defer w.stop()

			// Repair both keys after startup. The subscription worker must
			// still be alive and apply the repaired
			emitSafetyTest(t, e, ClusterSafetyKey, "", "", true)
			emitSafetyTest(t, e, KeySafetyKey, "", "", true)
			emitSafetyTest(t, e, ClusterSafetyKey, "", "unsafe", false)
			emitSafetyTest(t, e, KeySafetyKey, "sessions::*", "safe", false)
			waitSafetyTest(t, e, map[string]SafetyMode{"other": UnsafeMode, "sessions::a": SafeMode})
		})
	}
}

func TestSafetyWatcherRefreshDoesNotEmitCompaction(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	for range 20 {
		emitSafetyTest(t, e, ClusterSafetyKey, "", "unsafe", false)
	}

	w := testWatcher(e)
	if err := w.refresh(); err != nil {
		t.Fatal(err)
	}

	var minted atomic.Int32

	e.SetOnLocalEffect(func(_ effects.Tip, _ *pb.Effect) { minted.Add(1) })

	for range 20 {
		if err := w.refresh(); err != nil {
			t.Fatal(err)
		}
	}

	if minted.Load() != 0 {
		t.Fatalf("observation emitted %d effects", minted.Load())
	}
}

func testWatcher(e *effects.Engine) *configurationWatcher {
	s := &runtimeState{}
	s.ready.Store(true)
	w := &configurationWatcher{engine: e, state: s, bindings: bindings{cluster: ClusterSafetyKey, keys: KeySafetyKey, placement: PlacementKey}, changed: make(chan struct{}, 1)}
	s.watcher.Store(w)
	runtimes.Store(e, s)
	return w
}
