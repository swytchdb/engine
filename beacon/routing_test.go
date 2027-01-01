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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/swytchdb/engine/beacon/events"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

// An example module. Its only source of participants is Beacon's actions.
var (
	observedTopology sync.Map
	observedStartup  sync.Map
)

func init() {
	Hooks.ProvideFullTopology.Add(50, func(e *effects.Engine, all []Participant) {
		observedTopology.Store(e, slices.Clone(all))
	})
	Hooks.UpsertTopology.Add(50, func(e *effects.Engine, p Participant) {
		old, ok := observedTopology.Load(e)
		if !ok {
			return
		}

		view := slices.Clone(old.([]Participant))
		for i, q := range view {
			if q.NodeID == p.NodeID {
				view[i] = p
			}
		}

		observedTopology.Store(e, view)
	})
	record := func(e *effects.Engine, args ...string) {
		v, _ := observedStartup.LoadOrStore(e, []string(nil))
		observedStartup.Store(e, append(v.([]string), args...))
	}
	events.Hooks.PolicyKeyAvailable.Add(1, func(e *effects.Engine, kind, key string) {
		record(e, kind, key)
	})
	// Register in reverse order to exercise the lifecycle priorities.
	events.Hooks.ClusterBootstrapComplete.Add(100, func(e *effects.Engine) { record(e, "storage") })
	events.Hooks.ClusterBootstrapComplete.Add(10, func(e *effects.Engine) { record(e, "policy") })
	effects.Hooks.Drain.Add(1, func(e *effects.Engine) {
		observedTopology.Delete(e)
		observedStartup.Delete(e)
	})
	effects.Hooks.FilterSubscribers.Add(5, func(e *effects.Engine, key string, ids []pb.NodeID) []pb.NodeID {
		if !strings.HasPrefix(key, keytrie.LogicalAddress("isolated-")) {
			return ids
		}

		view, ok := observedTopology.Load(e)
		if !ok {
			return ids
		}

		return slices.DeleteFunc(ids, func(id pb.NodeID) bool {
			return slices.ContainsFunc(view.([]Participant), func(p Participant) bool { return p.NodeID == id })
		})
	})
}

func awaitRouting(t *testing.T, ctx context.Context, condition func() bool) {
	t.Helper()

	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func readRoutingValue(t *testing.T, e *effects.Engine, key string) string {
	t.Helper()

	s, _, err := e.NewReadOnlyContext().GetSnapshot(key)
	if err != nil {
		t.Fatal(err)
	}

	return string(s.GetScalar().GetRaw())
}

func checkStartup(t *testing.T, e *effects.Engine) {
	t.Helper()

	want := []string{
		events.ClusterSafety, "__swytch::dc",
		events.KeySafety, "__swytch::kc",
		events.Placement, "__swytch::placement",
		"policy", "storage",
	}
	if v, ok := observedStartup.Load(e); !ok || !slices.Equal(v.([]string), want) {
		t.Fatalf("startup actions on return: %v", v)
	}
}

func TestStandaloneBootstrapHooks(t *testing.T) {
	r := startDurableRuntime(t, t.Context(), RuntimeConfig{})
	checkStartup(t, r.Engine)
}

func TestThreeNodeTopologyIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)

	nodes := make([]*effects.Engine, 0, 3)
	seed := ""

	for i := range 3 {
		cfg := durableRuntimeConfig(t)
		cfg.DataDir = ""

		cfg.Location = []string{"earth", fmt.Sprint(i)}
		if seed == "" {
			seed = cfg.AdvertiseAddr
		}

		cfg.JoinAddr = seed
		rt := startDurableRuntime(t, ctx, cfg)
		checkStartup(t, rt.Engine)
		nodes = append(nodes, rt.Engine)
	}

	for _, e := range nodes {
		awaitRouting(t, ctx, func() bool {
			v, ok := observedTopology.Load(e)
			if !ok {
				return false
			}

			view := v.([]Participant)
			if len(view) != len(nodes) {
				return false
			}

			for _, other := range nodes {
				if !slices.ContainsFunc(view, func(p Participant) bool {
					return p.NodeID == other.NodeID() && slices.Equal(p.Location, other.Location()) && p.Connected
				}) {
					return false
				}
			}

			return true
		})

		if err := e.Subscribe("control"); err != nil {
			t.Fatal(err)
		}
	}

	emitSafetyTest(t, nodes[0], "control", "", "shared")

	for _, e := range nodes {
		awaitRouting(t, ctx, func() bool { return readRoutingValue(t, e, "control") == "shared" })
	}

	for i, e := range nodes {
		if err := e.Subscribe("isolated-common"); err != nil {
			t.Fatal(err)
		}

		emitSafetyTest(t, e, "isolated-common", "", fmt.Sprint(i))
	}

	emitSafetyTest(t, nodes[0], "isolated-unique", "", "private")

	for i, e := range nodes {
		if got := readRoutingValue(t, e, "isolated-common"); got != fmt.Sprint(i) {
			t.Fatalf("node %d reads %q", i, got)
		}

		if peers := e.PeerSubscribers("isolated-common"); len(peers) > 0 {
			t.Fatalf("node %d enrolled %v", i, peers)
		}

		if i != 0 && readRoutingValue(t, e, "isolated-unique") != "" {
			t.Fatal("acquired filtered history")
		}
	}
}
