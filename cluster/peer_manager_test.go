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

package cluster

import (
	"net"
	"slices"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func TestPeerManagerStartStop(t *testing.T) {
	cfg := &ClusterConfig{
		NodeID: 0,
		Nodes: []NodeConfig{
			{ID: 0, Address: "127.0.0.1:0", Region: "test"},
		},
	}

	handler := &recordingHandler{}
	logReader := &mockLogReader{data: []byte("test-effect")}

	pm, err := NewPeerManager(cfg, handler, logReader)
	if err != nil {
		t.Fatalf("failed to create peer manager: %v", err)
	}

	tlsCfg := generateTestTLSConfig(t)
	pm.serverTLS = tlsCfg
	pm.clientTLS = tlsCfg

	if err := pm.Start(t.Context()); err != nil {
		t.Fatalf("failed to start peer manager: %v", err)
	}

	pm.Stop()

	// Stop must release the UDP socket before returning, including when
	// startup fails and the caller immediately retries on the same address.
	listener, err := net.ListenPacket("udp", pm.ListenAddr())
	if err != nil {
		t.Fatalf("stopped peer manager retained listener: %v", err)
	}

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPeerManagerBroadcastAndReceive(t *testing.T) {
	handler0 := &recordingHandler{}
	handler1 := &recordingHandler{}
	lr := &mockLogReader{data: []byte("test-effect")}

	pms := startNNodeCluster(t,
		[]EffectHandler{handler0, handler1},
		[]LogReader{lr, lr},
	)

	pms[0].Broadcast(&pb.OffsetNotify{
		Origin: &pb.EffectRef{NodeId: 0, Offset: 100},
		Key:    []byte("test-key"),
	})

	if !handler1.waitForCount(1, 5*time.Second) {
		t.Fatal("node 1 did not receive notification from node 0")
	}
}

func TestPeerManagerFetch(t *testing.T) {
	lr := &mockLogReader{data: []byte("fetched-effect-data")}
	handler := &recordingHandler{}

	pms := startNNodeCluster(t,
		[]EffectHandler{handler, handler},
		[]LogReader{lr, lr},
	)

	data, err := pms[1].FetchFromAnyForKey("", &pb.EffectRef{NodeId: 0, Offset: 1000}, effects.PreferPeers)
	if err != nil {
		t.Fatalf("fetch failed: %v", err)
	}

	if string(data) != "fetched-effect-data" {
		t.Fatalf("expected 'fetched-effect-data', got %q", data)
	}
}

func TestPeerManagerFetchUnavailablePeer(t *testing.T) {
	cfg := &ClusterConfig{
		NodeID: 0,
		Nodes: []NodeConfig{
			{ID: 0, Address: "127.0.0.1:0", Region: "test"},
		},
	}

	pm, err := NewPeerManager(cfg, &recordingHandler{}, &mockLogReader{})
	if err != nil {
		t.Fatalf("failed to create peer manager: %v", err)
	}

	tlsCfg := generateTestTLSConfig(t)
	pm.serverTLS = tlsCfg
	pm.clientTLS = tlsCfg

	if err := pm.Start(t.Context()); err != nil {
		t.Fatalf("failed to start: %v", err)
	}
	defer pm.Stop()

	_, fetchErr := pm.FetchFromAnyForKey("", &pb.EffectRef{NodeId: 99, Offset: 2}, effects.PreferPeers)
	if fetchErr != ErrPeerUnavailable {
		t.Fatalf("expected ErrPeerUnavailable, got %v", fetchErr)
	}
}

func TestLocationDeterminesReplicationRegion(t *testing.T) {
	cfg := &ClusterConfig{
		NodeID: 1, TLSPassphrase: t.Name(),
		Nodes: []NodeConfig{
			{ID: 1, Address: "127.0.0.1:0", Region: "old-local", Location: []string{"eu", "fin"}, Capabilities: []string{"fuse"}},
			{ID: 2, Address: "invalid-address", Region: "old-remote", Location: []string{"eu", "nl"}, Capabilities: []string{"redis"}},
		},
	}

	pm, err := NewPeerManager(cfg, &recordingHandler{}, &mockLogReader{})
	if err != nil {
		t.Fatal(err)
	}

	// Reuse the caller's config for the next declaration.
	cfg.Nodes[1].Location[0] = "us"
	cfg.Nodes[1].Capabilities[0] = "mysql"

	if err := pm.Start(t.Context()); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(pm.Stop)

	peer := pm.peers[2]
	if !peer.IsSameRegion() || pm.AllRegionPeersReachable() || pm.InMajorityPartition() {
		t.Fatal("unreachable EU peer must count toward local replication and majority")
	}

	if got := pm.config.Peers()[0]; !slices.Equal(got.Capabilities, []string{"redis"}) || !slices.Equal(got.Location, []string{"eu", "nl"}) {
		t.Fatalf("caller changed the active declaration: %+v", got)
	}

	// A topology refresh can include an obsolete copy of our own declaration.
	cfg.Nodes[0].Location[0] = "us"
	cfg.Nodes[0].Capabilities[0] = "mysql"
	pm.UpdateTopology(cfg)

	if self := pm.config.Self(); self.Region != "eu" || !slices.Equal(self.Location, []string{"eu", "fin"}) ||
		!slices.Equal(self.Capabilities, []string{"fuse"}) {
		t.Fatalf("refresh changed local startup declaration: %+v", self)
	}

	if pm.peers[2] != peer || peer.IsSameRegion() || !pm.AllRegionPeersReachable() || !pm.InMajorityPartition() {
		t.Fatal("new region must change local replication and majority without replacing the connection")
	}

	if got := pm.config.Peers()[0]; !slices.Equal(got.Capabilities, []string{"mysql"}) || !slices.Equal(got.Location, []string{"us", "nl"}) {
		t.Fatalf("stale peer declaration: %+v", got)
	}
}

func TestPeerManagerUpdateTopology(t *testing.T) {
	handler := &recordingHandler{}
	logReader := &mockLogReader{data: []byte("test")}

	cfg := &ClusterConfig{
		NodeID: 0,
		Nodes: []NodeConfig{
			{ID: 0, Address: "127.0.0.1:0", Region: "test"},
			{ID: 1, Address: "127.0.0.1:12345", Region: "test"},
		},
	}

	pm, err := NewPeerManager(cfg, handler, logReader)
	if err != nil {
		t.Fatalf("failed to create peer manager: %v", err)
	}

	tlsCfg := generateTestTLSConfig(t)
	pm.serverTLS = tlsCfg
	pm.clientTLS = tlsCfg

	if err := pm.Start(t.Context()); err != nil {
		t.Fatalf("failed to start: %v", err)
	}
	defer pm.Stop()

	if peerCount := len(pm.PeerIDs()); peerCount != 1 {
		t.Fatalf("expected 1 peer, got %d", peerCount)
	}

	// Add a new peer
	newCfg := &ClusterConfig{
		NodeID: 0,
		Nodes: []NodeConfig{
			{ID: 0, Address: pm.ListenAddr(), Region: "test"},
			{ID: 1, Address: "127.0.0.1:12345", Region: "test"},
			{ID: 2, Address: "127.0.0.1:12346", Region: "test"},
		},
	}
	pm.UpdateTopology(newCfg)

	if peerCount := len(pm.PeerIDs()); peerCount != 2 {
		t.Fatalf("expected 2 peers after add, got %d", peerCount)
	}

	// Remove a peer
	removeCfg := &ClusterConfig{
		NodeID: 0,
		Nodes: []NodeConfig{
			{ID: 0, Address: pm.ListenAddr(), Region: "test"},
			{ID: 2, Address: "127.0.0.1:12346", Region: "test"},
		},
	}
	pm.UpdateTopology(removeCfg)

	ids := pm.PeerIDs()
	if len(ids) != 1 {
		t.Fatalf("expected 1 peer after remove, got %d", len(ids))
	}

	if ids[0] != 2 {
		t.Fatal("expected peer 2 to remain")
	}
}
