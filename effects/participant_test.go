// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestSubscriptionTransferAcrossOffsetRanges(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	durableSet(t, e, "a\x00b", "value")

	k := logicalAddress("a\x00b")
	e.addPeerSubscriber(k, 42)
	id, off := e.NodeID(), e.nextOff.Load()
	oldClock := e.newTransactionSnapshot().at

	tips := slices.Clone(e.index.ContainsInternal(k).Tips())

	interest := slices.Collect(e.Subscriptions())
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	for _, s := range interest {
		if !e.InstallSubscription(s) {
			t.Fatalf("cannot install %q", s.Key)
		}
	}

	if e.NodeID() != id || e.nextOff.Load() <= off {
		t.Fatal("identity or offset range not restored")
	}

	if _, ok := e.subscriptions.Load(k); !ok {
		t.Fatal("restored key has no subscription")
	}

	if peers := e.PeerSubscribersInternal(k); !slices.Equal(peers, []pb.NodeID{42}) {
		t.Fatal(peers)
	}

	if got := durableValue(t, e, "a\x00b"); got != "value" {
		t.Fatal(got)
	}

	if !slices.Equal(tips, e.index.ContainsInternal(k).Tips()) {
		t.Fatal("restart manufactured effects")
	}

	now := e.newTransactionSnapshot().at
	if oldClock.Domain != now.Domain || oldClock.Epoch == now.Epoch {
		t.Fatal("elapsed clock reused across restart")
	}

	e.DropPeer(42)
	interest = slices.Collect(e.Subscriptions())

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	for _, s := range interest {
		if !e.InstallSubscription(s) {
			t.Fatalf("cannot install %q", s.Key)
		}
	}

	if len(e.PeerSubscribersInternal(k)) != 0 {
		t.Fatal("removed peer restored")
	}
}

func TestSubscriptionPendingRestart(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	b := &mockBroadcaster{peerIDs: []pb.NodeID{2}, allRegionPeersReachable: true}
	e.SetBroadcaster(b)

	k := logicalAddress("pending")
	if err := e.ensureSubscribed(k); err != nil {
		t.Fatal(err)
	}

	waitForBroadcast(t, b)

	interest := slices.Collect(e.Subscriptions())
	if len(interest) != 1 || interest[0].Announcement == nil {
		t.Fatal("missing pending announcement")
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if !e.InstallSubscription(interest[0]) {
		t.Fatal("missing frontier")
	}

	g := &gatedBootstrapBroadcaster{gate: make(chan struct{})}
	g.peerIDs = []pb.NodeID{2}
	g.allRegionPeersReachable = true
	e.SetBroadcaster(g)
	before := e.nextOff.Load()

	done := make(chan error, 8)
	for range cap(done) {
		go func() { done <- e.ensureSubscribedBlocking(k) }()
	}

	close(g.gate)

	for range cap(done) {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}

	state, ok := e.subscriptions.Load(k)
	if !ok || state.announcement != nil || g.rounds.Load() != 1 || before != e.nextOff.Load() {
		t.Fatalf("discovery incomplete or duplicated: subscribed=%v rounds=%d", ok, g.rounds.Load())
	}
}
