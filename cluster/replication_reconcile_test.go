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
	"slices"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

type delayedDivergence struct {
	*EngineEffectHandler

	release <-chan struct{}
	replies chan<- []*pb.NackNotify
}

func (h delayedDivergence) HandleOffsetNotify(n *pb.OffsetNotify) ([]*pb.NackNotify, error) {
	replies, err := h.EngineEffectHandler.HandleOffsetNotify(n)
	if h.release != nil {
		<-h.release
	}

	select {
	case h.replies <- replies:
	default:
	}

	return replies, err
}

// B can ACK immediately. C and D have independent writes that A has never
// seen. Their replies are the only way for A to learn about those branches.
func TestReplicationReconcilesAfterFirstACK(t *testing.T) {
	key := keytrie.InternalKey("counter", "child")
	release := make(chan struct{})
	first := make(chan []*pb.NackNotify, 1)
	later := make(chan []*pb.NackNotify, 1)
	engines := make([]*effects.Engine, 4)
	ids := make([]NodeId, 4)
	handlers := make([]EffectHandler, 4)
	readers := make([]LogReader, 4)

	for i := range engines {
		e := effects.NewEngine(effects.EngineConfig{})

		t.Cleanup(func() {
			if err := e.Close(); err != nil {
				t.Error(err)
			}
		})

		if err := e.SubscribeInternal(key); err != nil {
			t.Fatal(err)
		}

		engines[i] = e
		ids[i] = e.NodeID()

		h := NewEngineEffectHandler(e)

		switch i {
		case 0:
			handlers[i] = delayedDivergence{EngineEffectHandler: h, replies: later}
		case 1:
			handlers[i] = delayedDivergence{EngineEffectHandler: h, replies: first}
		default:
			handlers[i] = delayedDivergence{EngineEffectHandler: h, release: release}
		}

		readers[i] = NewEngineLogReader(e)
	}

	frontier := func(e *effects.Engine) []effects.Tip {
		t.Helper()

		c := e.NewContext()
		defer c.Abort()

		tips, err := c.ObserveInternal(key)
		if err != nil {
			t.Fatal(err)
		}

		return tips
	}
	notify := func(e *effects.Engine, tip effects.Tip) *pb.OffsetNotify {
		t.Helper()

		eff := e.GetEffect(key, tip)

		ok := eff != nil
		if !ok {
			t.Fatalf("missing effect %v", tip)
		}

		data, err := effects.MarshalEffect(eff)
		if err != nil {
			t.Fatal(err)
		}

		return effects.BuildOffsetNotify(e.NodeID(), tip, eff, data, nil)
	}
	write := func(e *effects.Engine, value int64) effects.Tip {
		t.Helper()

		c := e.NewContext()
		defer c.Abort()

		if err := c.Emit(&pb.Effect{Key: []byte(key), IKey: []byte(key), Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_ADDITIVE_INT, Collection: pb.CollectionKind_SCALAR,
			Value: &pb.DataEffect_IntVal{IntVal: value},
		}}}); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}

		return frontier(e)[0]
	}

	a, b := engines[0], engines[1]

	// Give A and B the same initial frontier so B has a clean ACK.
	base := notify(a, frontier(a)[0])
	if _, err := a.HandleRemote(notify(b, frontier(b)[0])); err != nil {
		t.Fatal(err)
	}

	for _, e := range engines[1:] {
		if _, err := e.HandleRemote(base); err != nil {
			t.Fatal(err)
		}
	}

	left := write(engines[2], 2)
	right := write(engines[3], 4)
	own := write(a, 1)
	n := notify(a, own)
	pms := startConfiguredNNodeCluster(t, handlers, readers, func(i int, pm *PeerManager) {
		engines[i].SetBroadcaster(pm)
	}, ids...)
	// Exercise both same-region tracking and cross-region fire-and-forget.
	pms[0].replicator.AddPeer(ids[3], "remote")

	done := make(chan error, 1)
	go func() { done <- pms[0].ReplicateAsync(n)() }()

	select {
	case err := <-done:
		close(release)

		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("first ACK waited for divergent peers")
	}

	select {
	case reply := <-first:
		if len(reply) != 0 {
			t.Fatalf("B returned %v instead of a clean ACK", reply)
		}
	default:
		t.Fatal("first ACK did not come from B")
	}

	deadline := time.Now().Add(5 * time.Second)

	for {
		tips := frontier(a)
		if slices.Contains(tips, own) && slices.Contains(tips, left) && slices.Contains(tips, right) {
			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("frontier %v, want own %v and delayed branches %v and %v", tips, own, left, right)
		}

		time.Sleep(10 * time.Millisecond)
	}

	state, _, _, err := a.GetSnapshotInternal(key)
	if err != nil || state.GetScalar().GetIntVal() != 7 {
		t.Fatalf("reconciled counter = %v, err=%v", state, err)
	}

	// Per-peer reconciliation is local. With no periodic anti-entropy,
	// learning C and D's branches at A does not itself write anything to B.
	if tips := frontier(b); !slices.Equal(tips, []effects.Tip{own}) {
		t.Fatalf("quiescent B: frontier %v, want only %v", tips, own)
	}

	// B writes over K. Send only to A so neither original holder can
	// supply the missing tips in a separate reply. A recognizes every
	// dependency of this write but must still return both surviving tips.
	pms[1].replicator.RemovePeer(ids[2])
	pms[1].replicator.RemovePeer(ids[3])
	write(b, 8)

	select {
	case replies := <-later:
		if len(replies) != 1 || string(replies[0].GetKey()) != key {
			t.Fatalf("expected one reply on the internal key, got %v", replies)
		}

		advertised := make([]effects.Tip, 0, len(replies[0].GetTips()))
		for _, ref := range replies[0].GetTips() {
			advertised = append(advertised, effects.Tip{ref.GetNodeId(), ref.GetOffset()})
		}

		if len(advertised) != 2 || !slices.Contains(advertised, left) || !slices.Contains(advertised, right) {
			t.Fatalf("A advertised %v, want exactly %v and %v", advertised, left, right)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("A never received B's flush")
	}

	deadline = time.Now().Add(5 * time.Second)

	for {
		tips := frontier(b)
		if len(tips) == 3 && slices.Contains(tips, left) && slices.Contains(tips, right) {
			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("B did not reconcile A's reply: %v", tips)
		}

		time.Sleep(10 * time.Millisecond)
	}

	state, _, _, err = b.GetSnapshotInternal(key)
	if err != nil || state.GetScalar().GetIntVal() != 15 {
		t.Fatalf("B after flush: counter = %v, err=%v", state, err)
	}
}

type blockedReconciliation struct {
	recordingHandler

	entered chan []*pb.NackNotify
	release chan struct{}
}

func (h *blockedReconciliation) HandleReplicationNacks(_ *pb.OffsetNotify, nacks []*pb.NackNotify) error {
	h.entered <- nacks

	<-h.release

	return nil
}

func TestReplicationFirstNACKDoesNotWaitForReconciliation(t *testing.T) {
	h := &blockedReconciliation{entered: make(chan []*pb.NackNotify, 4), release: make(chan struct{})}
	health := NewPeerHealthTable(ClockConfig{})
	r := NewReplicator(1, "local", health, nil, h, time.Second)
	r.AddPeer(2, "local")

	peer := health.GetOrCreate(2)
	peer.alive.Store(true)
	peer.symmetric.Store(true)

	r.transport = notificationTransportFunc(func(peer NodeId, packet []byte) (int, error) {
		request, _, err := parseNotifyPacket(packet)
		if err != nil {
			return 0, err
		}

		reply := MarshalNotifyNACKPacket(peer, request, []*pb.NackNotify{
			{NotSubscribed: true}, {Key: []byte("k")},
		})
		// A retransmitted response must not start a second reconciliation.
		for range 2 {
			r.HandleNotifyACKWithData(peer, request, 1, reply)
		}

		return len(packet), nil
	})

	done := make(chan error, 1)
	go func() { done <- r.Replicate(&pb.OffsetNotify{}).Wait() }()

	defer func() {
		close(h.release)
		r.Stop()

		if len(h.entered) != 0 {
			t.Error("unexpected reconciliation for refused, duplicate or targeted reply")
		}
	}()

	select {
	case nacks := <-h.entered:
		if len(nacks) != 1 || string(nacks[0].GetKey()) != "k" {
			t.Fatalf("reconciling unexpected NACKs: %v", nacks)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first NACK never reached reconciliation")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("replication blocked behind reconciliation")
	}

	nacks, err := r.ReplicateTo(&pb.OffsetNotify{}, 2)
	if err != nil || len(nacks) != 2 || !nacks[0].GetNotSubscribed() || string(nacks[1].GetKey()) != "k" {
		t.Fatalf("targeted response = %v, err=%v", nacks, err)
	}
}
