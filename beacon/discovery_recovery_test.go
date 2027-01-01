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

// Reproduce the missed-write recovery path seen during the safety late-join
// test, without depending on a scheduling race: emit while the actual engines
// are disconnected, then read immediately after their QUIC path returns.
func TestDiscoveryRecoversMissedPolicyWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	source, sourcePeers := startDiscoveryPeer(t, ctx, effects.NewEngine(effects.EngineConfig{}))
	reader, readerPeers := startDiscoveryPeer(t, ctx, effects.NewEngine(effects.EngineConfig{}))

	// Deliver a last heartbeat, then let normal liveness detection expire it.
	health := readerPeers.HealthTable()
	readerPeers.HandleClockTick(source.NodeID(), &cluster.ClockTick{NodeID: source.NodeID(), Seq: 1, WallClock: time.Now().UnixNano()})

	for !health.DeclaredDead(source.NodeID()) {
		if ctx.Err() != nil {
			t.Fatal("reader did not observe the interruption")
		}

		time.Sleep(time.Millisecond)
		health.CheckLiveness()
	}

	emitSafetyTest(t, source, policy.ClusterSafetyKey, "", "unsafe")

	value, _, _, err := reader.GetSnapshot(policy.ClusterSafetyKey)
	if err != nil || value != nil {
		t.Fatalf("disconnected reader: value=%v, err=%v", value, err)
	}

	connectDiscoveryPeers(t, ctx, source, sourcePeers, reader, readerPeers)

	for health.DeclaredDead(source.NodeID()) {
		if ctx.Err() != nil {
			t.Fatal("source did not return")
		}

		time.Sleep(time.Millisecond)
	}

	// No second write or polling reads. The very first acquisition must
	// obtain the missed evidence despite the existing subscription.
	value, _, _, err = reader.GetSnapshot(policy.ClusterSafetyKey)
	if err != nil || string(value.GetScalar().GetRaw()) != "unsafe" {
		t.Fatalf("first read after return: got %v, err=%v", value, err)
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
