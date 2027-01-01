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

package cloud

import (
	"context"
	"net/http"
	"testing"
	"time"

	dp "github.com/swytchdb/engine/cluster/proto/dataplane"
	"google.golang.org/grpc"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/modules/graphstore"
)

func resetHooks(t *testing.T) {
	t.Helper()
	effects.Hooks.Reset()
	t.Cleanup(func() {
		effects.Hooks.Reset()
		graphstore.Register()
		effects.RegisterPeerAcquisition()
		Register()
	})
}

func attachTestClient(t *testing.T, cs *CloudSync) {
	t.Helper()

	cs.ctx = context.Background()
	clients.Store(cs.engine, cs)
	t.Cleanup(func() { clients.CompareAndDelete(cs.engine, cs) })
}

func closeTestEngine(t *testing.T, e *effects.Engine) {
	t.Helper()

	if err := e.Close(); err != nil {
		t.Error(err)
	}
}

func TestCloudHooks(t *testing.T) {
	resetHooks(t)

	// These are execution identities only. No engine is opened.
	a, b := new(effects.Engine), new(effects.Engine)
	key := keytrie.InternalKey("books", "title")
	tip := effects.Tip{7, 42}
	want := &pb.Effect{Key: []byte(key)}
	cs := &CloudSync{pending: map[effects.Tip]pendingUpload{tip: {effect: want}}}

	get := func(e *effects.Engine) *pb.Effect {
		return effects.Hooks.ApplyGetEffects(e, key, false, tip)[tip]
	}
	if get(a) != nil {
		t.Fatal("empty registry supplied an effect")
	}

	Register()

	cs.engine = a
	attachTestClient(t, cs)

	if get(a) != want || get(b) != nil {
		t.Fatal("outbox lookup crossed engine boundaries")
	}

	earlier := &pb.Effect{}

	effects.Hooks.GetEffects.Add(1, func(_ *effects.Engine, _ string, _ bool, current effects.Effects, tips ...effects.Tip) effects.Effects {
		for _, tip := range tips {
			current[tip] = earlier
		}

		return current
	})

	if get(a) != earlier {
		t.Fatal("cloud replaced an earlier answer")
	}

	effects.Hooks.Reset()

	if get(a) != nil {
		t.Fatal("reset retained an effect provider")
	}

	effects.Hooks.OnLocalEffect.Run(func(func(*effects.Engine, effects.Tip, *pb.Effect)) {
		t.Fatal("reset retained the publication hook")
	})
}

func TestCloudMissLeavesNextProviderTheRequest(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			resetHooks(t)

			requests := 0
			cs := &CloudSync{httpClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				requests++

				return &http.Response{StatusCode: status, Body: http.NoBody}, nil
			})}}

			Register()
			attachTestClient(t, cs)

			key, tip := keytrie.InternalKey("books", "title"), effects.Tip{7, 42}
			want := &pb.Effect{Key: []byte(key)}

			effects.Hooks.GetEffects.Add(30, func(_ *effects.Engine, k string, _ bool, current effects.Effects, tips ...effects.Tip) effects.Effects {
				if k != key || len(tips) != 1 || tips[0] != tip || current[tip] != nil {
					t.Fatalf("fallback got %q, %v, %v", k, tips, current)
				}

				current[tip] = want

				return current
			})

			if got := effects.Hooks.ApplyGetEffects(nil, key, false, tip)[tip]; got != want || requests != 1 {
				t.Fatalf("got %v after %d requests", got, requests)
			}
		})
	}
}

// Block before sending anything. Tests can inspect the outbox and acknowledge
// it directly without opening a network connection.
type idleStream struct {
	dp.DataPlaneClient

	entered chan struct{}
}

func (s idleStream) WriteEffects(ctx context.Context, _ ...grpc.CallOption) (dp.DataPlane_WriteEffectsClient, error) {
	close(s.entered)
	<-ctx.Done()

	return nil, ctx.Err()
}

func TestCloudEngineLifecycle(t *testing.T) {
	resetHooks(t)
	Register()

	stream := idleStream{entered: make(chan struct{})}

	effects.Hooks.ModStart.Add(1, func(e *effects.Engine) error {
		if cs := ForEngine(e); cs != nil {
			cs.streamClient = stream
		}

		return nil
	})

	plain := effects.NewEngine(effects.EngineConfig{})
	defer closeTestEngine(t, plain)

	e, err := effects.OpenEngine(t.Context(), effects.EngineConfig{Modules: []any{Config{ConnectionSecret: "test-secret", Version: "test"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestEngine(t, e)

	cs := ForEngine(e)
	if cs == nil || ForEngine(plain) != nil {
		t.Fatal("cloud state does not match configuration")
	}

	select {
	case <-stream.entered:
	case <-time.After(time.Second):
		t.Fatal("upload worker never started")
	}

	var published effects.Tip

	e.SetOnLocalEffect(func(tip effects.Tip, _ *pb.Effect) { published = tip })

	if err := e.Subscribe("books"); err != nil {
		t.Fatal(err)
	}

	if published == (effects.Tip{}) || cs.pending[published].effect == nil {
		t.Fatal("publication did not reach both the hook and embedder")
	}

	if got := effects.Hooks.ApplyGetEffects(e, "books", false, published)[published]; got != cs.pending[published].effect {
		t.Fatal("hook did not serve pending publication")
	}

	if !cs.retire(published) {
		t.Fatal("failed to acknowledge publication")
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	if ForEngine(e) != nil || cs.ctx.Err() == nil {
		t.Fatal("cloud state or worker survived close")
	}
}

func TestCloudFailedOpenDrains(t *testing.T) {
	resetHooks(t)
	Register()

	var cs *CloudSync

	effects.Hooks.ModInit.Add(20, func(e *effects.Engine, cfg effects.EngineConfig) (effects.EngineConfig, error) {
		cs = ForEngine(e)

		return cfg, nil
	})

	effects.Hooks.ModStart.Add(1, func(*effects.Engine) error { return context.Canceled })

	_, err := effects.OpenEngine(t.Context(), effects.EngineConfig{Modules: []any{Config{ConnectionSecret: "test-secret"}}})
	if err == nil || cs == nil || ForEngine(cs.engine) != nil || cs.ctx.Err() == nil {
		t.Fatalf("failed startup left module active: %v", err)
	}
}

func TestGraphstoreBeforeCloud(t *testing.T) {
	cfg := effects.EngineConfig{DataDir: t.TempDir()}
	writer := effects.NewEngine(cfg)

	var id effects.Tip

	writer.SetOnLocalEffect(func(tip effects.Tip, eff *pb.Effect) {
		if eff.GetData() != nil {
			id = tip
		}
	})

	c := writer.NewContext()
	if err := c.Emit(cloudTestWrite("books", "local")); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	e, err := effects.OpenEngine(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestEngine(t, e)

	state, _, _, err := e.GetSnapshot("books")
	if err != nil || string(state.GetScalar().GetRaw()) != "local" || id == (effects.Tip{}) {
		t.Fatalf("recovered state %v, error %v", state, err)
	}

	requests := 0
	cs := &CloudSync{engine: e, httpClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		requests++

		return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
	})}}
	attachTestClient(t, cs)

	key := keytrie.LogicalAddress("books")

	got := effects.Hooks.ApplyGetEffects(e, key, false, id)[id]
	if string(got.GetData().GetRaw()) != "local" || requests != 0 || len(cs.pending) != 0 {
		t.Fatalf("disk hit: got %v, cloud requests %d, uploads %d", got, requests, len(cs.pending))
	}

	if got = effects.Hooks.ApplyGetEffects(e, key, false, effects.Tip{99, 42})[effects.Tip{99, 42}]; got != nil || requests != 1 {
		t.Fatalf("disk miss: got %v, cloud requests %d", got, requests)
	}
}
