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
	"errors"
	"slices"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/modules/policy"
	pc "github.com/swytchdb/engine/placement/config"
)

func publishPlacement(t *testing.T, e *effects.Engine, state uint8, d uint32) {
	t.Helper()

	tx := e.NewContext()

	snap, tips, err := tx.GetSnapshot(policy.PlacementKey)
	if err != nil {
		t.Fatal(err)
	}

	c, err := pc.ConfigurationFromSnap(snap)
	if err != nil {
		t.Fatal(err)
	}

	c.SetState(state).Proposed().Prefixes().Assign(keytrie.LogicalAddress("regional/")).SetRelative(true).SetRelativeLevel(0).SetD(d).SetLevel(1)

	if err := graph.Emit(c, policy.PlacementKey, tx, tips); err != nil {
		t.Fatal(err)
	}

	if err := tx.Flush(); err != nil {
		t.Fatal(err)
	}
}

func permitsRegional(e *effects.Engine, id pb.NodeID) bool {
	return len(effects.Hooks.ApplyFilterSubscribers(e, keytrie.LogicalAddress("regional/k"), []pb.NodeID{id})) != 0
}

func TestDurableLocationCompatibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	cfg := RuntimeConfig{DataDir: t.TempDir(), Location: []string{"eu", "nl"}}
	r := startDurableRuntime(t, ctx, cfg)
	id := r.Engine.NodeID()
	publishPlacement(t, r.Engine, pc.Active, 0)
	awaitRouting(t, ctx, func() bool { return !permitsRegional(r.Engine, id+1) })
	emitSafetyTest(t, r.Engine, "regional/k", "", "retained")

	if err := r.Stop(); err != nil {
		t.Fatal(err)
	}

	cfg.Location = []string{"us", "wa"}
	for range 2 {
		rt, err := NewRuntime(ctx, cfg)
		if rt != nil {
			_ = rt.Stop()
		}

		if !errors.Is(err, policy.ErrIneligible) {
			t.Fatalf("incompatible restart: %v", err)
		}
	}

	fresh := startDurableRuntime(t, ctx, RuntimeConfig{DataDir: t.TempDir(), Location: cfg.Location})
	if fresh.Engine.NodeID() == id || fresh.Engine.HasSubscriptionInternal(keytrie.LogicalAddress("regional/k")) {
		t.Fatal("new directory inherited obligations")
	}

	cfg.Location = []string{"eu", "de"}

	r = startDurableRuntime(t, ctx, cfg)
	if r.Engine.NodeID() != id || readRoutingValue(t, r.Engine, "regional/k") != "retained" {
		t.Fatal("compatible restart lost data")
	}
}

func TestPlacementRequiresClusterRefresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()

	a := durableRuntimeConfig(t)
	a.Location = []string{"eu", "nl"}
	a.DataDir = ""
	seed := startDurableRuntime(t, ctx, a)
	publishPlacement(t, seed.Engine, pc.Draft, 0)

	b := durableRuntimeConfig(t)
	b.JoinAddr = a.AdvertiseAddr
	b.Location = []string{"us", "wa"}
	peer := startDurableRuntime(t, ctx, b)

	id := peer.Engine.NodeID()
	if !permitsRegional(peer.Engine, seed.Engine.NodeID()) {
		t.Fatal("draft enforced")
	}

	if err := peer.Stop(); err != nil {
		t.Fatal(err)
	}

	publishPlacement(t, seed.Engine, pc.Active, 0)
	awaitRouting(t, ctx, func() bool { return !permitsRegional(seed.Engine, id) })
	emitSafetyTest(t, seed.Engine, "regional/k", "", "eu-only")
	empty := durableRuntimeConfig(t)
	empty.DataDir = ""
	empty.JoinAddr = a.AdvertiseAddr

	empty.Location = b.Location
	for _, cfg := range []RuntimeConfig{b, empty} {
		peer = startDurableRuntime(t, ctx, cfg)
		if permitsRegional(peer.Engine, seed.Engine.NodeID()) {
			t.Fatalf("returned with stale policy, durable=%v", cfg.DataDir != "")
		}

		if value := readRoutingValue(t, peer.Engine, "regional/k"); value != "" {
			t.Fatalf("acquired out-of-domain value %q", value)
		}
	}
}

func TestPlacementRecruitOrdinarySubscriptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)

	key := keytrie.LogicalAddress("regional/recruit")

	type request struct {
		from *effects.Engine
		id   pb.NodeID
	}

	requests := make(chan request, 32)

	effects.Hooks.Recruit.Add(10, func(e *effects.Engine, k string, id pb.NodeID) {
		if k == key {
			select {
			case requests <- request{e, id}:
			default:
			}
		}
	})
	t.Cleanup(effects.Hooks.Recruit.Reset)

	nodes := make([]*effects.Engine, 0, 3)
	seed := ""

	for _, dc := range []string{"nl", "de", "fr"} {
		cfg := durableRuntimeConfig(t)
		cfg.DataDir = ""

		cfg.Location = []string{"eu", dc}
		if seed == "" {
			seed = cfg.AdvertiseAddr
		}

		cfg.JoinAddr = seed
		rt := startDurableRuntime(t, ctx, cfg)
		nodes = append(nodes, rt.Engine)
	}

	e := nodes[0]
	publishPlacement(t, e, pc.Active, 1)
	awaitRouting(t, ctx, func() bool {
		for _, n := range nodes {
			// The relative policy excludes a peer with no reported location.
			if permitsRegional(n, 0) {
				return false
			}

			v, _ := observedTopology.Load(n)
			if peers := v.([]Participant); len(peers) != 3 || slices.ContainsFunc(peers, func(p Participant) bool { return !p.Connected }) {
				return false
			}
		}

		return true
	})
	// The embedding API receives a request and invokes the ordinary
	// subscription on the selected node outside the filter callback.
	if err := e.SubscribeInternal(key); err != nil {
		t.Fatal(err)
	}

	for len(e.PeerSubscribersInternal(key)) < 2 {
		select {
		case req := <-requests:
			if req.from != e {
				continue
			}

			i := slices.IndexFunc(nodes, func(n *effects.Engine) bool { return n.NodeID() == req.id })
			if i <= 0 {
				t.Fatalf("unexpected recruit %v", req.id)
			}

			if err := nodes[i].SubscribeInternal(key); err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatalf("subscriptions %v", e.PeerSubscribersInternal(key))
		}
	}

	emitSafetyTest(t, e, "regional/recruit", "", "replicated")

	_, tips, err := e.NewReadOnlyContext().GetSnapshotInternal(key)
	if err != nil || len(tips) != 1 {
		t.Fatalf("write tips %v: %v", tips, err)
	}
	// Check local receipt on both recruits without triggering acquisition.
	for _, peer := range nodes[1:] {
		awaitRouting(t, ctx, func() bool {
			return effects.Hooks.ApplyGetEffects(peer, key, true, tips...)[tips[0]] != nil
		})
	}
}
