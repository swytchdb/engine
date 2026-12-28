// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestDurableParticipant(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	durableSet(t, e, "a\x00b", "value")

	k := logicalAddress("a\x00b")
	e.addPeerSubscriber(k, 42)
	id, off := e.NodeID(), e.nextOff.Load()
	oldClock := e.newTransactionSnapshot().at

	tips := slices.Clone(e.index.ContainsInternal(k).Tips())
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if e.NodeID() != id || e.nextOff.Load() <= off {
		t.Fatal("identity or offset range not restored")
	}

	if _, ok := e.subscriptions.Load(k); !ok {
		t.Fatal("restored key has no subscription")
	}

	if peers := e.PeerSubscribersInternal(k); !slices.Equal(peers, []pb.NodeID{42}) {
		t.Fatal(peers)
	}

	if e.DiskReads() != 0 {
		t.Fatal("eager graph read")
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

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if len(e.PeerSubscribersInternal(k)) != 0 {
		t.Fatal("removed peer restored")
	}
}
