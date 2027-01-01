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

func emitSafetyTest(t *testing.T, e *effects.Engine, key, field, value string) {
	t.Helper()

	ctx := e.NewContext()

	data := &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_Raw{Raw: []byte(value)}}
	if field != "" {
		data.Collection = pb.CollectionKind_KEYED
		data.Id = []byte(field)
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
	emitSafetyTest(t, rt.Engine, policy.ClusterSafetyKey, "", "unsafe")
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.UnsafeMode})
	emitSafetyTest(t, rt.Engine, policy.ClusterSafetyKey, "", "typo")
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.SafeMode})
	emitSafetyTest(t, rt.Engine, policy.ClusterSafetyKey, "", "unsafe")
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.UnsafeMode})
	emitSafetyTest(t, rt.Engine, policy.KeySafetyKey, "sessions::*", "typo")
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.SafeMode, "sessions::a": policy.SafeMode})
	emitSafetyTest(t, rt.Engine, policy.KeySafetyKey, "sessions::*", "safe")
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
	emitSafetyTest(t, second.Engine, policy.ClusterSafetyKey, "", "unsafe")
	emitSafetyTest(t, second.Engine, policy.KeySafetyKey, "sessions::*", "safe")

	want := map[string]policy.SafetyMode{"other": policy.UnsafeMode, "sessions::a": policy.SafeMode}
	waitSafetyTest(t, first.Engine, want)
	waitSafetyTest(t, second.Engine, want)

	third, _ := start(address)
	for key, mode := range want {
		if got := policy.SafetyModeForKey(third.Engine, key); got != mode {
			t.Fatalf("startup policy for %s = %s, want %s", key, got, mode)
		}
	}

	emitSafetyTest(t, first.Engine, policy.ClusterSafetyKey, "", "safe")
	emitSafetyTest(t, first.Engine, policy.KeySafetyKey, "sessions::*", "unsafe")

	for _, rt := range []*Runtime{first, second, third} {
		waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.SafeMode, "sessions::a": policy.UnsafeMode})
	}
}
