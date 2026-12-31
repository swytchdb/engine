package beacon

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/modules/policy"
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

func waitSafetyTest(t *testing.T, e *effects.Engine, want map[string]policy.SafetyMode) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)

	for {
		match := true
		got := make(map[string]policy.SafetyMode, len(want))

		for key, mode := range want {
			got[key] = policy.SafetyModeForKey(e, key)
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

func TestStandaloneRuntimeWatchesSafetyKeys(t *testing.T) {
	rt, err := NewRuntime(t.Context(), RuntimeConfig{})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := rt.Stop(); err != nil {
			t.Error(err)
		}
	})
	emitSafetyTest(t, rt.Engine, policy.ClusterSafetyKey, "", "unsafe", false)
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.UnsafeMode})
	emitSafetyTest(t, rt.Engine, policy.ClusterSafetyKey, "", "typo", false)
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.SafeMode})
	emitSafetyTest(t, rt.Engine, policy.ClusterSafetyKey, "", "unsafe", false)
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.UnsafeMode})
	emitSafetyTest(t, rt.Engine, policy.KeySafetyKey, "sessions::*", "typo", false)
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.SafeMode, "sessions::a": policy.SafeMode})
	emitSafetyTest(t, rt.Engine, policy.KeySafetyKey, "sessions::*", "safe", false)
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.UnsafeMode, "sessions::a": policy.SafeMode})
}

func TestRuntimeSafetySubscriptionsAndLateJoin(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	start := func(join string) (*Runtime, string) {
		t.Helper()

		listener, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}

		port := listener.LocalAddr().(*net.UDPAddr).Port
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}

		address := fmt.Sprintf("127.0.0.1:%d", port)
		if join == "" {
			join = address
		}

		rt, err := NewRuntime(ctx, RuntimeConfig{
			ClusterPassphrase: t.Name(), ClusterPort: port, AdvertiseAddr: address, JoinAddr: join,
		})
		if err != nil {
			t.Fatal(err)
		}

		t.Cleanup(func() {
			if err := rt.Stop(); err != nil {
				t.Error(err)
			}
		})

		return rt, address
	}

	first, address := start("")
	second, _ := start(address)
	// Both policies were absent when these nodes started. Only the watcher
	// subscribes: do not read the backing keys to make propagation happen.
	emitSafetyTest(t, second.Engine, policy.ClusterSafetyKey, "", "unsafe", false)
	emitSafetyTest(t, second.Engine, policy.KeySafetyKey, "sessions::*", "safe", false)

	want := map[string]policy.SafetyMode{"other": policy.UnsafeMode, "sessions::a": policy.SafeMode}
	waitSafetyTest(t, first.Engine, want)
	waitSafetyTest(t, second.Engine, want)

	third, _ := start(address)
	for key, mode := range want {
		if got := policy.SafetyModeForKey(third.Engine, key); got != mode {
			t.Fatalf("startup policy for %s = %s, want %s", key, got, mode)
		}
	}

	emitSafetyTest(t, first.Engine, policy.ClusterSafetyKey, "", "safe", false)
	emitSafetyTest(t, first.Engine, policy.KeySafetyKey, "sessions::*", "unsafe", false)

	for _, rt := range []*Runtime{first, second, third} {
		waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.SafeMode, "sessions::a": policy.UnsafeMode})
	}
}
