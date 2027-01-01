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
	"testing"
	"time"

	"github.com/swytchdb/engine/cluster"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/modules/policy"
)

// A subscription can predate the first usable path or survive a connection
// loss too short for the heartbeat timeout.
func TestDiscoveryRecoversMissedPolicyWrite(t *testing.T) {
	for _, path := range []string{"first contact", "before expiry", "after expiry"} {
		t.Run(path, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			source, sourcePeers := startDiscoveryPeer(t, ctx, effects.NewEngine(effects.EngineConfig{}))
			reader, readerPeers := startDiscoveryPeer(t, ctx, effects.NewEngine(effects.EngineConfig{}))

			health := readerPeers.HealthTable()

			if path != "first contact" {
				// Replace the reader's dial address while retaining the same node ID
				// and health record. The source has no outbound path yet.
				dial := func(addr string) {
					readerPeers.UpdateTopology(&cluster.ClusterConfig{
						NodeID: reader.NodeID(), TLSPassphrase: t.Name(),
						Nodes: []cluster.NodeConfig{
							{ID: reader.NodeID(), Address: readerPeers.ListenAddr()},
							{ID: source.NodeID(), Address: addr},
						},
					})
				}
				dial(sourcePeers.ListenAddr())

				if !readerPeers.WaitForPeer(ctx, source.NodeID()) {
					t.Fatal("initial dial did not complete")
				}

				for health.Get(source.NodeID()) == nil || !health.Get(source.NodeID()).IsReplicationTarget() {
					if ctx.Err() != nil {
						t.Fatal("initial path did not receive a heartbeat")
					}

					time.Sleep(time.Millisecond)
				}

				if value, _, _, err := reader.GetSnapshot(policy.ClusterSafetyKey); value != nil || err != nil {
					t.Fatalf("read before disconnect: value=%v, err=%v", value, err)
				}

				dial("127.0.0.1:0")
			}

			if path == "after expiry" {
				for !health.DeclaredDead(source.NodeID()) {
					if ctx.Err() != nil {
						t.Fatal("reader did not observe the interruption")
					}

					time.Sleep(time.Millisecond)
					health.CheckLiveness()
				}
			}

			before := health.RecoveryVersion()

			emitSafetyTest(t, source, policy.ClusterSafetyKey, "", "unsafe")

			value, _, _, err := reader.GetSnapshot(policy.ClusterSafetyKey)
			if err != nil || value != nil {
				t.Fatalf("disconnected reader: value=%v, err=%v", value, err)
			}

			connectDiscoveryPeers(t, ctx, source, sourcePeers, reader, readerPeers)

			if path == "before expiry" && !health.Get(source.NodeID()).IsReplicationTarget() {
				t.Fatal("lost heartbeat before reconnection")
			}

			for health.DeclaredDead(source.NodeID()) {
				if ctx.Err() != nil {
					t.Fatal("source did not return")
				}

				time.Sleep(time.Millisecond)
			}

			if after := health.RecoveryVersion(); after != before+1 {
				t.Errorf("recovery version %d -> %d, want one new recovery", before, after)
			}

			// The first read must see the missed write without polling or
			// another write from the source.
			value, _, _, err = reader.GetSnapshot(policy.ClusterSafetyKey)
			if err != nil || string(value.GetScalar().GetRaw()) != "unsafe" {
				t.Fatalf("first read after return: got %v, err=%v", value, err)
			}
		})
	}
}

func startDiscoveryPeer(t *testing.T, ctx context.Context, e *effects.Engine) (*effects.Engine, *cluster.PeerManager) {
	t.Helper()

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	pm, err := cluster.NewPeerManager(&cluster.ClusterConfig{
		NodeID: e.NodeID(), TLSPassphrase: t.Name(),
		Clock: cluster.ClockConfig{Interval: 50 * time.Millisecond, MinTimeout: 250 * time.Millisecond},
		Nodes: []cluster.NodeConfig{{ID: e.NodeID(), Address: "127.0.0.1:0"}},
	}, cluster.NewEngineEffectHandler(e), cluster.NewEngineLogReader(e))
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(pm.Stop)

	pm.SetKeyFilterProvider(e)

	e.SetBroadcaster(pm)

	if err := pm.Start(ctx); err != nil {
		t.Fatal(err)
	}

	e.SetRTTProvider(pm.HealthTable())

	if err := e.Subscribe(policy.ClusterSafetyKey); err != nil {
		t.Fatal(err)
	}

	return e, pm
}

func connectDiscoveryPeers(t *testing.T, ctx context.Context, source *effects.Engine, sourcePeers *cluster.PeerManager, reader *effects.Engine, readerPeers *cluster.PeerManager) {
	t.Helper()

	nodes := []cluster.NodeConfig{
		{ID: source.NodeID(), Address: sourcePeers.ListenAddr()},
		{ID: reader.NodeID(), Address: readerPeers.ListenAddr()},
	}
	sourcePeers.UpdateTopology(&cluster.ClusterConfig{NodeID: source.NodeID(), Nodes: nodes, TLSPassphrase: t.Name()})
	readerPeers.UpdateTopology(&cluster.ClusterConfig{NodeID: reader.NodeID(), Nodes: nodes, TLSPassphrase: t.Name()})

	if !sourcePeers.WaitForPeer(ctx, reader.NodeID()) || !readerPeers.WaitForPeer(ctx, source.NodeID()) {
		t.Fatal("peer streams did not connect")
	}
}
