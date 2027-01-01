// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package cluster

import (
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/swytchdb/engine/modules/policy"
)

func TestRecoveryTracksPeerAcrossOverlappingConnections(t *testing.T) {
	health := NewPeerHealthTable(ClockConfig{})
	hm := NewHeartbeatManager(1, health, ClockConfig{})
	dialed, inbound := make(chan struct{}), make(chan struct{})
	hm.connected(2, peerPaths{inbound: inbound})

	if health.RecoveryVersion() != 1 || !slices.Equal(health.RecoveredSince(0), []NodeId{2}) {
		t.Fatal("first inbound connection missed recovery")
	}

	if health.Get(2).IsReplicationTarget() {
		t.Fatal("connection established heartbeat liveness")
	}

	hm.ProcessInboundTick(2, &ClockTick{NodeID: 2, Seq: 1, WallClock: time.Now().UnixNano()})
	hm.connected(2, peerPaths{dialed: dialed})
	close(inbound)

	if health.RecoveryVersion() != 1 || !slices.Equal(health.RecoveredSince(0), []NodeId{2}) {
		t.Fatal("a second path interrupted continuous replication")
	}

	close(dialed)

	if len(health.RecoveredSince(0)) != 0 || !health.Get(2).IsReplicationTarget() {
		t.Fatal("losing the final path should affect discovery immediately and leave liveness intact")
	}

	hm.connected(2, peerPaths{dialed: make(chan struct{})})

	if health.RecoveryVersion() != 2 || !slices.Equal(health.RecoveredSince(1), []NodeId{2}) {
		t.Fatal("reconnection before heartbeat expiry missed recovery")
	}
}

func TestHeartbeatTracksIndependentInterruptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		health := NewPeerHealthTable(ClockConfig{})
		hm := NewHeartbeatManager(1, health, ClockConfig{})
		tick := func(id NodeId, seq uint64) {
			hm.ProcessInboundTick(id, &ClockTick{NodeID: id, Seq: seq, WallClock: time.Now().UnixNano()})
		}

		tick(2, 1)
		tick(3, 1)
		time.Sleep(4 * time.Second)
		health.CheckLiveness()

		if !health.DeclaredDead(2) || !health.DeclaredDead(3) || health.RecoveryVersion() != 0 {
			t.Fatal("heartbeat expiry alone should not trigger acquisition")
		}

		var wg sync.WaitGroup

		for _, id := range []NodeId{2, 3} {
			wg.Go(func() { tick(id, 2) })
		}

		wg.Wait()
		tick(2, 3)

		first := health.RecoveryVersion()
		peers := health.RecoveredSince(0)
		slices.Sort(peers)

		if first != 2 || !slices.Equal(peers, []NodeId{2, 3}) {
			t.Fatalf("concurrent returns: version %d peers %v", first, peers)
		}

		time.Sleep(4 * time.Second)
		tick(3, 4)
		health.CheckLiveness()

		if got := health.RecoveredSince(0); !slices.Equal(got, []NodeId{3}) {
			t.Fatalf("offline peer still selected: %v", got)
		}

		tick(2, 4)

		if got := health.RecoveredSince(first); !slices.Equal(got, []NodeId{2}) {
			t.Fatalf("missing second interruption: %v", got)
		}

		hm.RemovePeer(2)

		if got := health.RecoveredSince(first); len(got) != 0 {
			t.Fatalf("departed peer still selected: %v", got)
		}
	})
}

// Separate heartbeat delivery from real QUIC requests so the first acquisition
// sees two independent returns without relying on the transport's timing.
func TestAcquisitionAfterIndependentReturns(t *testing.T) {
	nodes := bootstrapNodes(t, 5, policy.UnsafeMode)
	a, b, c, d, other := nodes[0], nodes[1], nodes[2], nodes[3], nodes[4]

	const key = "counter"

	seedBootstrapKey(t, b, c, key)
	seedBootstrapKey(t, b, c, "later")

	cfg := ClockConfig{MinTimeout: time.Millisecond, MaxTimeout: time.Millisecond}
	health := NewPeerHealthTable(cfg)
	hm := NewHeartbeatManager(c.NodeID(), health, cfg)
	c.SetRTTProvider(health)

	tick := func(n *bootstrapNode, seq uint64) {
		hm.ProcessInboundTick(n.NodeID(), &ClockTick{NodeID: n.NodeID(), Seq: seq, WallClock: time.Now().UnixNano()})
	}
	for _, n := range []*bootstrapNode{b, d, other} {
		tick(n, 1)
	}

	time.Sleep(2 * time.Millisecond)
	health.CheckLiveness()

	// B and C extend the same base. D independently acquires the key
	// while disconnected. C's local subscription tip has been consumed.
	b.increment(t, key, 2, false)
	b.increment(t, "later", 8, false)
	c.increment(t, key, 4, false)
	d.increment(t, key, 16, false)
	other.increment(t, "unrelated", 32, false)

	connectBootstrapNodes(t, nodes)

	tick(a, 1)

	for _, n := range []*bootstrapNode{d, other} {
		bloom, version := n.OwnBloomFilterSnapshot()
		c.CachePeerBloomFilter(n.NodeID(), bloom, version)
	}

	c.assertValue(t, key, 5)

	for _, n := range []*bootstrapNode{b, d, other} {
		tick(n, 2)
	}

	if traffic := c.traffic(); traffic != [4]int64{} {
		t.Fatalf("return caused network work: %v", traffic)
	}

	c.assertValue(t, key, 23)

	after := c.traffic()
	// Each independent branch arrives in one stream, including D's subscription.
	if after != [4]int64{0, 0, 2, 2} {
		t.Fatalf("wanted only B's and D's branches: enrollments, providers, probes, fetches = %v", after)
	}

	c.assertValue(t, key, 23)

	if got := c.traffic(); got != after {
		t.Fatalf("warm read started more work: %v -> %v", after, got)
	}

	c.assertValue(t, "later", 9)

	if got := c.traffic(); got != [4]int64{0, 0, 3, 3} {
		t.Fatalf("expected just B for the second key: %v", got)
	}

	c.assertValue(t, "later", 9)
	c.assertValue(t, "later", 9)

	if got := c.traffic(); got != [4]int64{0, 0, 3, 3} {
		t.Fatalf("repeated discovery after successful acquisition: %v", got)
	}
}

func TestHeartbeatSupersedesPendingExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		health := NewPeerHealthTable(ClockConfig{})
		hm := NewHeartbeatManager(1, health, ClockConfig{})
		tick := func(seq uint64) {
			hm.ProcessInboundTick(2, &ClockTick{NodeID: 2, Seq: seq, WallClock: time.Now().UnixNano()})
		}

		tick(1)
		time.Sleep(4 * time.Second)
		health.CheckLiveness()
		tick(2)

		ph := health.Get(2)

		time.Sleep(4 * time.Second)

		now := time.Now()
		elapsed, _ := ph.clock.sinceLastArrival(now)

		tick(3)

		if ph.expire(now, elapsed) || health.DeclaredDead(2) || !slices.Equal(health.RecoveredSince(0), []NodeId{2}) {
			t.Fatal("stale timeout discarded a live replica or its recovery record")
		}
	})
}
