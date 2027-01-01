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

package policy

import (
	"sync/atomic"
	"testing"

	"github.com/swytchdb/engine/beacon/events"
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

func requireSafety(t *testing.T, e *effects.Engine, want map[string]SafetyMode) {
	t.Helper()

	for key, mode := range want {
		if got := SafetyModeForKey(e, key); got != mode {
			t.Fatalf("policy for %q = %s, want %s", key, got, mode)
		}
	}
}

func bindTestPolicy(t *testing.T, e *effects.Engine) {
	t.Helper()
	events.Hooks.ProvideFullTopology.Run(func(f func(*effects.Engine, []events.Participant)) {
		f(e, []events.Participant{{NodeID: e.NodeID(), Connected: true}})
	})

	for kind, key := range map[string]string{
		events.ClusterSafety: ClusterSafetyKey, events.KeySafety: KeySafetyKey, events.Placement: PlacementKey,
	} {
		events.Hooks.PolicyKeyAvailable.Run(func(f func(*effects.Engine, string, string)) { f(e, kind, key) })
	}

	events.Hooks.ClusterBootstrapComplete.Run(func(f func(*effects.Engine)) { f(e) })
}

func TestSafetyReadsCurrentConfiguration(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{Modules: []any{&events.Startup{Context: t.Context()}}})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	emitSafetyTest(t, e, ClusterSafetyKey, "", "unsafe", false)
	emitSafetyTest(t, e, KeySafetyKey, "sessions::*", "safe", false)

	bindTestPolicy(t, e)

	requireSafety(t, e, map[string]SafetyMode{"other": UnsafeMode, "sessions::a": SafeMode})
	emitSafetyTest(t, e, KeySafetyKey, "sessions::a", "unsafe", false)
	requireSafety(t, e, map[string]SafetyMode{"sessions::a": UnsafeMode, "sessions::b": SafeMode})
	emitSafetyTest(t, e, KeySafetyKey, "sessions::a", "", true)
	requireSafety(t, e, map[string]SafetyMode{"sessions::a": SafeMode})
	emitSafetyTest(t, e, KeySafetyKey, "", "", true)
	requireSafety(t, e, map[string]SafetyMode{"sessions::a": UnsafeMode})
	emitSafetyTest(t, e, ClusterSafetyKey, "", "", true)
	requireSafety(t, e, map[string]SafetyMode{"other": SafeMode, "sessions::a": SafeMode})
}

func TestSafetyReadsDoNotEmitCompaction(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{Modules: []any{&events.Startup{Context: t.Context()}}})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	for range 20 {
		emitSafetyTest(t, e, ClusterSafetyKey, "", "unsafe", false)
	}

	bindTestPolicy(t, e)

	var minted atomic.Int32

	e.SetOnLocalEffect(func(_ effects.Tip, _ *pb.Effect) { minted.Add(1) })

	for range 20 {
		requireSafety(t, e, map[string]SafetyMode{"other": UnsafeMode})
	}

	if minted.Load() != 0 {
		t.Fatalf("observation emitted %d effects", minted.Load())
	}
}

func TestClusterSafetyPatternPrecedence(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{Modules: []any{&events.Startup{Context: t.Context()}}})
	defer closeTestEngine(t, e)

	bindTestPolicy(t, e)

	for pattern, mode := range map[string]string{
		"*": "unsafe", "orders:*": "safe", "orders:public*": "unsafe",
		"orders:public-admin": "safe", "items:[ab]": "safe", "items:?": "unsafe",
		`literal\*`: "safe",
	} {
		emitSafetyTest(t, e, KeySafetyKey, pattern, mode, false)
	}

	requireSafety(t, e, map[string]SafetyMode{
		"orders:1": SafeMode, "orders:public1": UnsafeMode, "orders:public-admin": SafeMode,
		"items:a": UnsafeMode, "literal*": SafeMode, "other": UnsafeMode,
	})
}
