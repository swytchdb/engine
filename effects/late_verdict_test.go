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

package effects

import (
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// All engines enroll normally. During each booking only B can reply
// to the origin, supply missing history and receive the verdict.
type bookingLink struct {
	bindPublicationBroadcaster

	nodes    map[pb.NodeID]*Engine
	bind     Tip
	replies  []*pb.NackNotify
	verdicts []*pb.OffsetNotify
	timeout  bool
}

func (*bookingLink) GetRTT(pb.NodeID) time.Duration    { return time.Millisecond }
func (l *bookingLink) DeclaredDead(id pb.NodeID) bool  { return !l.timeout && id != l.peer.NodeID() }
func (*bookingLink) RecoveryVersion() uint64           { return 0 }
func (*bookingLink) RecoveredSince(uint64) []pb.NodeID { return nil }
func (l *bookingLink) ReplicateTo(n *pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error) {
	return l.nodes[target].HandleRemote(n)
}

func (l *bookingLink) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error) {
	n, decodeErr := decodeTestBind(body)
	if decodeErr != nil {
		return nil, decodeErr
	}

	if target != l.peer.NodeID() {
		return nil, errors.New("no bind reply")
	}

	l.bind = r(n.GetOrigin())
	replies, err := l.peer.HandleTransaction(n, batchReceiver(records, nil))
	l.replies = replies

	return replies, err
}

func (l *bookingLink) BroadcastVerdict(n *pb.OffsetNotify) {
	l.verdicts = append(l.verdicts, n)
}

func TestCertificationLearnsOpenWin(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		aliceFirst, extraSubscriber, timeout bool
	}{
		{name: "AliceHasPriority", aliceFirst: true},
		{name: "BobHasPriority"},
		{name: "DStillOutstanding", extraSubscriber: true},
		{name: "NoReplyFromA", timeout: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { checkLateBooking(t, tc.aliceFirst, tc.extraSubscriber, tc.timeout) })
		})
	}
}

func checkLateBooking(t *testing.T, aliceFirst, extraSubscriber, timeout bool) {
	a := NewEngine(EngineConfig{})
	b := NewEngine(EngineConfig{})
	c := NewEngine(EngineConfig{})

	defer closeTestEngine(t, a)
	defer closeTestEngine(t, b)
	defer closeTestEngine(t, c)

	// Choose the origins using the actual bind priorities at this virtual instant.
	now := timestamppb.Now()
	if ForkChoiceLess(ComputeForkChoiceHash(a.NodeID(), now), ComputeForkChoiceHash(c.NodeID(), now)) != aliceFirst {
		a, c = c, a
	}

	historicalTestWrite(t, b, map[string]string{"seat": "open", "booking": "none"}, false)
	nodes := map[pb.NodeID]*Engine{a.NodeID(): a, b.NodeID(): b, c.NodeID(): c}
	enroll := []*Engine{a, c}

	var remaining []uint64

	if extraSubscriber {
		d := NewEngine(EngineConfig{Location: []string{"remote"}})
		defer closeTestEngine(t, d)

		nodes[d.NodeID()] = d
		enroll = append(enroll, d)
		remaining = []uint64{uint64(d.NodeID())}
	}

	links := make(map[*Engine]*bookingLink)

	for id, e := range nodes {
		l := &bookingLink{nodes: nodes}
		l.peer = b
		l.allRegionPeersReachable = true

		for other := range nodes {
			if other != id {
				l.peerIDs = append(l.peerIDs, other)
			}
		}

		e.SetBroadcaster(l)
		links[e] = l
	}

	for _, e := range enroll {
		for _, k := range []string{"seat", "booking"} {
			if err := e.Subscribe(k); err != nil {
				t.Fatal(err)
			}
		}

		e.SetRTTProvider(links[e])
	}

	links[c].timeout = timeout

	book := func(e *Engine, name string) (string, error) {
		t.Helper()

		ctx := e.NewContext()
		defer ctx.Abort()

		ctx.BeginTx()
		id := ctx.txnID

		v, _, err := ctx.GetSnapshot("seat")
		if err != nil || string(v.GetScalar().GetRaw()) != "open" {
			t.Fatalf("%s read %v, err=%v", name, v, err)
		}

		if err := ctx.Emit(scalarSet("seat", name)); err != nil {
			t.Fatal(err)
		}

		if name == "Bob" {
			if err := ctx.Emit(scalarSet("booking", name)); err != nil {
				t.Fatal(err)
			}
		}

		return id, ctx.Flush()
	}

	alice, err := book(a, "Alice")
	if err != nil || len(links[a].verdicts) != 1 {
		t.Fatalf("Alice: %v, verdicts=%d", err, len(links[a].verdicts))
	}

	first := links[a].verdicts[0]
	win := r(first.GetOrigin())
	source, _ := a.residentEffect(win)
	s := source.GetSnapshot()

	initial := append([]uint64{uint64(c.NodeID())}, remaining...)
	slices.Sort(initial)

	if s.GetTxnVerdicts()[alice] != pb.Verdict_WON || !slices.Equal(s.GetOutstandingSubscribers().GetNodeIds(), initial) {
		t.Fatalf("expected Alice to win with %v outstanding: %v", initial, s)
	}

	if _, err := b.HandleRemote(first); err != nil {
		t.Fatal(err)
	}

	bob, err := book(c, "Bob")

	l := links[c]
	if !slices.ContainsFunc(l.replies, func(n *pb.NackNotify) bool { return refsContain(n.GetTips(), win) }) {
		t.Fatalf("B did not advertise Alice's verdict: %v", l.replies)
	}

	if !errors.Is(err, ErrTxnAborted) {
		t.Errorf("Bob must abort after learning Alice's win, got %v", err)
	}

	if len(l.verdicts) != 2 {
		t.Fatalf("expected C to publish Bob's loss on both keys, got %d verdicts", len(l.verdicts))
	}

	for _, n := range l.verdicts {
		effect, _ := c.residentEffect(r(n.GetOrigin()))

		snap := effect.GetSnapshot()
		if snap.GetTxnVerdicts()[alice] != pb.Verdict_WON || snap.GetTxnVerdicts()[bob] != pb.Verdict_LOST ||
			snap.GetOutstandingSubscribers() == nil || !slices.Equal(snap.GetOutstandingSubscribers().GetNodeIds(), remaining) {
			t.Errorf("%s: expected Alice won, Bob lost and C accounted for, got %v", n.GetKey(), snap)
		}

		if !refsContain(effect.GetDeps(), l.bind) || string(n.GetKey()) == "seat" && !refsContain(effect.GetDeps(), win) {
			t.Errorf("%s: verdict does not cover its predecessors: %v", n.GetKey(), effect.GetDeps())
		}

		if _, err := b.HandleRemote(n); err != nil {
			t.Fatal(err)
		}
	}

	for _, e := range []*Engine{b, c} {
		for key, want := range map[string]string{"seat": "Alice", "booking": "none"} {
			v, _, _, err := e.GetSnapshot(key)
			if got := string(v.GetScalar().GetRaw()); err != nil || got != want {
				t.Errorf("node %d: %s=%q, want %q, err=%v", e.NodeID(), key, got, want, err)
			}
		}
	}
}
