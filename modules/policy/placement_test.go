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
	"errors"
	"slices"
	"testing"

	"github.com/swytchdb/engine/beacon/events"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/placement"
	pc "github.com/swytchdb/engine/placement/config"
)

// Supply configuration, participants and subscribers through the production
// hooks. No engine, Beacon or transport is running.
func mockPlacement(t *testing.T, modules ...any) {
	t.Helper()

	cfg := effects.EngineConfig{NodeID: 1, Location: []string{"eu", "a"}, Modules: modules}
	effects.Hooks.ModInit.Apply(cfg, func(init func(*effects.Engine, effects.EngineConfig) (effects.EngineConfig, error), cfg effects.EngineConfig) effects.EngineConfig {
		next, err := init(nil, cfg)
		if err != nil {
			t.Fatal(err)
		}

		return next
	})
	t.Cleanup(func() { effects.Hooks.Drain.Run(func(f func(*effects.Engine)) { f(nil) }) })
	provideTestTopology(nil)
}

func provideTestTopology(e *effects.Engine) {
	events.Hooks.ProvideFullTopology.Run(func(f func(*effects.Engine, []events.Participant)) {
		f(e, []events.Participant{
			{NodeID: 1, Location: []string{"eu", "a"}, Connected: true},
			{NodeID: 2, Location: []string{"eu", "b"}, Connected: true},
			{NodeID: 3, Location: []string{"eu", "c"}, Connected: true},
			{NodeID: 4, Location: []string{"us", "d"}, Connected: true},
			{NodeID: 5, Location: []string{"eu", "e"}},
		})
	})
}

func TestPlacementRoutingAndRecruitment(t *testing.T) {
	c := pc.NewConfiguration()
	key := keytrie.LogicalAddress("regional/k")
	c.Current().Prefixes().Assign(keytrie.LogicalAddress("regional/")).SetRelative(true).SetRelativeLevel(0).SetD(1).SetLevel(1)
	mockPlacement(t, Config{Placement: c})

	var requests []pb.NodeID

	effects.Hooks.Recruit.Add(10, func(e *effects.Engine, k string, id pb.NodeID) {
		if e != nil || k != key {
			t.Fatalf("unexpected recruitment: %v %q", e, k)
		}

		requests = append(requests, id)
	})
	t.Cleanup(effects.Hooks.Recruit.Reset)

	got := effects.Hooks.ApplyFilterSubscribers(nil, key, []pb.NodeID{2, 4, 5})
	if !slices.Equal(got, []pb.NodeID{2, 5}) || !slices.Equal(requests, []pb.NodeID{3}) {
		t.Fatalf("filtered %v, recruited %v", got, requests)
	}

	requests = nil

	events.Hooks.UpsertTopology.Run(func(f func(*effects.Engine, events.Participant)) {
		f(nil, events.Participant{NodeID: 5, Location: []string{"eu", "e"}, Connected: true})
	})

	got = effects.Hooks.ApplyFilterSubscribers(nil, key, []pb.NodeID{2, 4, 5})
	if len(requests) != 0 || !slices.Equal(got, []pb.NodeID{2, 5}) {
		t.Fatalf("satisfied target: filtered %v, recruited %v", got, requests)
	}

	events.Hooks.ProvideFullTopology.Run(func(f func(*effects.Engine, []events.Participant)) { f(nil, nil) })

	if len(effects.Hooks.ApplyFilterSubscribers(nil, key, []pb.NodeID{2, 5})) != 0 {
		t.Fatal("retained departed members")
	}
}

func TestDeploymentUsesEligibleSubscribers(t *testing.T) {
	for _, tt := range []struct {
		name        string
		state       uint8
		peers, want []pb.NodeID
	}{
		{"inert draft", pc.Draft, []pb.NodeID{2, 4}, []pb.NodeID{2}},
		{"pending existing", pc.Pending, []pb.NodeID{2, 4}, []pb.NodeID{2}},
		{"pending empty after filtering", pc.Pending, []pb.NodeID{4}, []pb.NodeID{4}},
		{"deploying existing", pc.Deploying, []pb.NodeID{2, 4}, []pb.NodeID{2}},
		{"active", pc.Active, []pb.NodeID{2, 4}, []pb.NodeID{2, 4}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := pc.NewConfiguration().SetState(tt.state)
			c.Current().Fallback().SetRelative(true)

			key := keytrie.LogicalAddress("k")

			c.Proposed().Fallback().SetRelative(true)
			c.Proposed().Exact().Assign(key).SetRelative(false)
			mockPlacement(t, Config{Placement: c})

			got := effects.Hooks.ApplyFilterSubscribers(nil, key, tt.peers)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("peers %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEnrollmentAndRoutingUseSameDeployment(t *testing.T) {
	for _, tt := range []struct {
		name            string
		state           uint8
		existing, fresh bool
	}{
		{"Draft", pc.Draft, true, true},
		{"Pending", pc.Pending, true, false},
		{"Deploying", pc.Deploying, true, false},
		{"Active", pc.Active, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			keys := []struct {
				name  string
				peers []pb.NodeID
				allow bool
			}{
				{"eligible", []pb.NodeID{2}, tt.existing},
				{"outside", []pb.NodeID{4}, tt.fresh},
				{"empty", nil, tt.fresh},
			}
			cfg := effects.EngineConfig{DataDir: t.TempDir(), NodeID: 1, Location: []string{"eu", "a"}}

			seed := effects.NewEngine(cfg)
			for _, k := range keys {
				if err := seed.Subscribe(k.name); err != nil {
					t.Fatal(err)
				}
			}

			closeTestEngine(t, seed)

			c := pc.NewConfiguration().SetState(tt.state)
			c.Current().Fallback().SetRelative(true).SetRelativeLevel(0)

			if err := c.Proposed().Fallback().Deny().SetPath("Europe", placement.Path{"eu"}); err != nil {
				t.Fatal(err)
			}

			cfg.Modules = []any{Config{Placement: c}}

			e := effects.NewEngine(cfg)
			defer closeTestEngine(t, e)

			provideTestTopology(e)

			for _, k := range keys {
				t.Run(k.name, func(t *testing.T) {
					// A restored key can have peer subscribers while local enrollment is outstanding.
					key := keytrie.LogicalAddress(k.name)
					if !e.InstallSubscription(effects.Subscription{Key: key, Local: true, Peers: k.peers, Retry: true}) {
						t.Fatal("missing restored key")
					}

					routed := effects.Hooks.ApplyFilterSubscribers(e, key, []pb.NodeID{2})

					err := e.SubscribeInternal(key)
					if err != nil && !errors.Is(err, ErrIneligible) {
						t.Fatal(err)
					}

					if (len(routed) > 0) != k.allow || (err == nil) != k.allow {
						t.Fatalf("routed %v, enrollment %v, want both allowed=%v", routed, err, k.allow)
					}
				})
			}
		})
	}
}

func TestStartupWithoutGraphstore(t *testing.T) {
	mockPlacement(t, &events.Startup{Context: t.Context()})

	key := keytrie.LogicalAddress("app")
	if len(effects.Hooks.ApplyFilterSubscribers(nil, key, []pb.NodeID{2})) != 0 || effects.Hooks.ApplyCanTrustNegativeLookup(nil, key) {
		t.Fatal("application enabled before policy")
	}

	for _, key := range []string{keytrie.LogicalAddress(PlacementKey), keytrie.InternalKey("__swytch::conflicts::1", "item")} {
		if len(effects.Hooks.ApplyFilterSubscribers(nil, key, []pb.NodeID{4})) != 1 {
			t.Fatal("blocked system key")
		}
	}
}
