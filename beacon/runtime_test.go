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
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func TestRuntimeKeepsTransportThroughDrain(t *testing.T) {
	const key = "drain-probe"

	for _, name := range []string{"ephemeral", "durable"} {
		t.Run(name, func(t *testing.T) {
			seedCfg := durableRuntimeConfig(t)
			seed := startDurableRuntime(t, t.Context(), seedCfg)
			emitSafetyTest(t, seed.Engine, key, "", "original")

			c := seed.Engine.NewContext()
			tips, err := c.Observe(key)
			c.Abort()

			if err != nil || len(tips) != 1 {
				t.Fatalf("seed tips=%v err=%v", tips, err)
			}

			ref := &pb.EffectRef{NodeId: tips[0][0], Offset: tips[0][1]}

			cfg := durableRuntimeConfig(t)

			cfg.JoinAddr = seedCfg.AdvertiseAddr
			if name == "ephemeral" {
				cfg.DataDir = ""
			}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			rt := startDurableRuntime(t, ctx, cfg)
			id := rt.Engine.NodeID()

			awaitRouting(t, ctx, func() bool { return slices.Contains(seed.PeerManager.PeerIDs(), id) })

			pm := rt.PeerManager
			fetch := func() ([]byte, error) {
				return pm.FetchFromAnyForKey(keytrie.LogicalAddress(key), ref)
			}

			want, err := fetch()
			if err != nil || len(want) == 0 {
				t.Fatalf("fetch before shutdown: %v", err)
			}

			var (
				got      []byte
				fetchErr error
			)

			effects.Hooks.Drain.Add(1, func(e *effects.Engine) {
				if e.NodeID() == id && fetch != nil {
					got, fetchErr = fetch()
				}
			})

			defer func() { fetch = nil }()

			cancel()

			if err := rt.Stop(); err != nil {
				t.Fatal(err)
			}

			if fetchErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("fetch during drain returned %d bytes, want %d, err=%v", len(got), len(want), fetchErr)
			}
		})
	}
}

func TestStandaloneStartupDeclaration(t *testing.T) {
	if rt, err := NewRuntime(t.Context(), RuntimeConfig{Location: []string{}}); err == nil {
		_ = rt.Stop()

		t.Fatal("accepted empty location")
	}

	for _, tt := range []struct {
		name     string
		location []string
		want     []string
		region   string
	}{
		{"default", nil, []string{"earth"}, "earth"},
		{"ordered", []string{"eu", "fin", "DC2"}, []string{"eu", "fin", "DC2"}, "eu"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := RuntimeConfig{Capabilities: []string{"fuse", "mine"}, Location: tt.location}

			rt, err := NewRuntime(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}

			t.Cleanup(func() {
				if err := rt.Stop(); err != nil {
					t.Error(err)
				}
			})

			cfg.Capabilities[0] = "changed"
			rt.Engine.Capabilities()[0] = "changed"

			if len(cfg.Location) > 0 {
				cfg.Location[0] = "changed"
			}

			if path := rt.Engine.Location(); len(path) > 0 {
				path[0] = "changed"
			}

			if got := rt.Engine.Capabilities(); !slices.Equal(got, []string{"fuse", "mine"}) {
				t.Errorf("capabilities = %v", got)
			}

			if got := rt.Engine.Location(); !slices.Equal(got, tt.want) || rt.Engine.Region() != tt.region {
				t.Errorf("location = %v, region = %q", got, rt.Engine.Region())
			}
		})
	}
}

func TestRuntimeFailedJoinReleasesResources(t *testing.T) {
	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	address := listener.LocalAddr().String()

	port := listener.LocalAddr().(*net.UDPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var registered bool

	var removed int

	rt, err := NewRuntime(ctx, RuntimeConfig{
		ClusterPassphrase: t.Name(), ClusterPort: port, AdvertiseAddr: address,
		// Cancel when the roster points to the new member record, then
		// count actual published removals.
		OnKeyDataAdded: func(key string) {
			if key == MembershipKey && !registered {
				registered = true

				cancel()
			}
		},
		OnLocalEffect: func(_ effects.Tip, eff *pb.Effect) {
			if string(eff.GetKey()) == MembershipKey && eff.GetData().GetOp() == pb.EffectOp_REMOVE_OP {
				if !registered {
					t.Error("membership removed before registration")
				}

				removed++
			}
		},
	})
	if rt != nil {
		if err := rt.Stop(); err != nil {
			t.Error(err)
		}

		t.Fatal("runtime returned after cancellation during registration")
	}

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("startup error = %v, want context cancellation", err)
	}

	if !registered || removed != 1 {
		t.Fatalf("want registration and one rollback, got registered=%t removals=%d", registered, removed)
	}

	// Failed startup must close the QUIC listener before returning to its caller.
	listener, err = net.ListenPacket("udp", address)
	if err != nil {
		t.Fatalf("failed startup retained listener: %v", err)
	}

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}
