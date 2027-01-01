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
