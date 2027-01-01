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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

type crossKeyDeliveryLink struct {
	bindPublicationBroadcaster

	minted, processed atomic.Uint64
	progress          HistoryProgress
	t                 *testing.T
	sent              chan struct{}
	deliver           chan struct{}
	verdicts          []*pb.OffsetNotify
}

func (l *crossKeyDeliveryLink) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	n, decodeErr := decodeTestBind(body)
	if decodeErr != nil {
		return nil, decodeErr
	}

	close(l.sent)
	<-l.deliver

	return l.peer.HandleTransaction(n, batchReceiver(records, nil))
}

func (l *crossKeyDeliveryLink) ReplicateAsync(n *pb.OffsetNotify) func() error {
	_, err := l.peer.HandleRemote(n)

	return func() error { return err }
}

func (l *crossKeyDeliveryLink) Broadcast(n *pb.OffsetNotify) {
	if _, err := l.peer.HandleRemote(n); err != nil {
		l.t.Errorf("broadcast: %v", err)
	}
}

// Model independent async per-key deliveries. No verdict is lost.
func (l *crossKeyDeliveryLink) BroadcastVerdict(n *pb.OffsetNotify) {
	l.verdicts = append(l.verdicts, n)
}

// Both transactions write x and a private key. Delaying the private broadcast
// still permits a transaction response to carry the same verdict.
func TestCrossKeyVerdictDelivery(t *testing.T) {
	t.Run("all", func(t *testing.T) { checkCrossKeyDelivery(t, false) })
	t.Run("delayed", func(t *testing.T) { checkCrossKeyDelivery(t, true) })
}

// Only the shared key has a verdict. The private verdict does not exist until
// after reclamation, so no peer, NACK or storage lookup can supply it early.
func TestCompactionWithoutPrivateVerdict(t *testing.T) {
	log := newSnapshotLog()

	e := newSnapshotEngine(log)
	defer closeTestEngine(t, e)

	const private = "payout:bob"

	shared := logicalAddress("winner")
	base := log.putEffect(scalarSet(private, "base"))
	alice := closureBind(log, "alice", 1, []string{"winner"}, nil)
	log.nodeID = 2
	bob := closureBind(log, "bob", 2, []string{"winner", private}, map[string]Tip{private: base})

	e.updateIndex(shared, nil, alice)
	e.updateIndex(shared, nil, bob)
	e.updateIndex(logicalAddress(private), nil, bob)

	outcomes := map[string]pb.Verdict{"alice": pb.Verdict_WON, "bob": pb.Verdict_LOST}
	if err := e.publishVerdict(shared, outcomes, &pb.SubscriberSet{}, nil, nil); err != nil {
		t.Fatal(err)
	}

	checkAbortedWrite(t, e, private, "before compaction")

	c := e.NewContext()
	defer c.Abort()

	compact := func(want string) {
		t.Helper()

		state, tips, _, err := e.GetSnapshot("winner")
		if err != nil || string(state.GetScalar().GetRaw()) != want {
			t.Fatalf("shared value %v, want %q: %v", state, want, err)
		}

		if err := c.emitStateSnapshot(shared, state, tips); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// A second snapshot makes the competition eligible for reclamation
	// on the shared key. The later write says nothing about Bob's payout.
	compact("alice")
	durableSet(t, e, "winner", "new")
	compact("new")

	if err := e.reclaimHistory(shared); err != nil {
		t.Fatal(err)
	}

	checkAbortedWrite(t, e, private, "after reclamation")

	if err := e.publishVerdict(logicalAddress(private), outcomes, &pb.SubscriberSet{}, nil, nil); err != nil {
		t.Fatal(err)
	}

	checkAbortedWrite(t, e, private, "after private verdict")
}

func checkAbortedWrite(t *testing.T, e *Engine, key, stage string) {
	t.Helper()

	v, _, _, err := e.GetSnapshot(key)
	if got := string(v.GetScalar().GetRaw()); err != nil || got != "base" {
		t.Errorf("%s: expected base, got %q err=%v", stage, got, err)
	}

	batch, err := e.GetSnapshots(t.Context(), []string{key})
	if err != nil || len(batch) != 1 || string(batch[0].GetScalar().GetRaw()) != "base" {
		t.Errorf("%s: batch expected base, got %v err=%v", stage, batch, err)
	}
}

func checkCrossKeyDelivery(t *testing.T, delay bool) {
	synctest.Test(t, func(t *testing.T) {
		es := [2]*Engine{NewEngine(EngineConfig{}), NewEngine(EngineConfig{})}

		var links [2]*crossKeyDeliveryLink

		keys := [2]string{"y", "z"}

		for i, e := range es {
			defer closeTestEngine(t, e)

			preSubscribe(e, "x", "y", "z")

			l := &crossKeyDeliveryLink{}
			l.t = t
			l.peer = es[1-i]
			l.peerIDs = []pb.NodeID{l.peer.NodeID()}
			l.allRegionPeersReachable = true
			e.SetBroadcaster(l)
			links[i] = l
		}

		historicalTestWrite(t, es[0], map[string]string{"y": "base", "z": "base"}, false)
		// Exceed the maximum read compaction threshold without synthetic history.
		for range 16 {
			historicalTestWrite(t, es[0], map[string]string{"x": "base"}, false)
		}

		synctest.Wait()

		var (
			results [2]error
			done    [2]chan struct{}
		)
		// Both binds must be published before either one arrives.
		gate := make(chan struct{})

		for i, e := range es {
			for _, k := range []string{"x", "y", "z"} {
				e.addPeerSubscriber(logicalAddress(k), es[1-i].NodeID())
			}

			links[i].sent = make(chan struct{})
			links[i].deliver = gate
			c := e.NewContext()
			c.BeginTx()

			for _, k := range []string{"x", keys[i]} {
				if err := c.Emit(scalarSet(k, keys[i])); err != nil {
					t.Fatal(err)
				}
			}

			done[i] = make(chan struct{})
			go func() {
				results[i] = c.Flush()
				close(done[i])
			}()
		}

		synctest.Wait()

		for _, l := range links {
			select {
			case <-l.sent:
			default:
				t.Fatalf("missing bind %v", results)
			}
		}

		close(gate)

		for _, finished := range done {
			<-finished
		}

		loser := 0
		if results[1] != nil {
			loser = 1
		}

		if !errors.Is(results[loser], ErrTxnAborted) || results[1-loser] != nil {
			t.Fatalf("expected one commit and one definite abort, got %v", results)
		}

		receiver := es[loser]
		k := keys[loser]

		var (
			delayed   *pb.OffsetNotify
			sawShared bool
		)

		for _, n := range links[1-loser].verdicts {
			if string(n.GetKey()) == "x" {
				sawShared = true
			}

			if string(n.GetKey()) == k {
				delayed = n

				if delay {
					continue
				}
			}

			if _, err := receiver.HandleRemote(n); err != nil {
				t.Fatal(err)
			}
		}

		if delayed == nil || !sawShared {
			t.Fatal("missing private or shared verdict")
		}

		checkAbortedWrite(t, receiver, k, "before compaction")

		c := receiver.NewContext()
		defer c.Abort()

		v, _, err := c.GetSnapshot("x")
		if err != nil {
			t.Fatal(err)
		}

		if got := string(v.GetScalar().GetRaw()); got != keys[1-loser] {
			t.Fatalf("shared value %q", got)
		}

		if c.keys[logicalAddress("x")] == nil {
			t.Fatal("no compaction")
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}

		synctest.Wait()
		checkAbortedWrite(t, receiver, k, "after compaction")

		// Give x a second state snapshot and a processed witness on both nodes.
		// The sibling broadcast can still be in flight when the governor runs.
		for range 16 {
			historicalTestWrite(t, receiver, map[string]string{"x": "new"}, false)
		}

		read := receiver.NewContext()
		defer read.Abort()

		if _, _, err := read.GetSnapshot("x"); err != nil {
			t.Fatal(err)
		}

		if err := read.Flush(); err != nil {
			t.Fatal(err)
		}

		synctest.Wait()

		for _, e := range es {
			if _, _, _, err := e.GetSnapshot("x"); err != nil {
				t.Fatal(err)
			}
		}

		synctest.Wait()
		time.Sleep(time.Millisecond)

		for i, l := range links {
			other := links[1-i]
			stamp := time.Now()

			m, p, echo := l.peer.ConstrainHistoryProgress(es[i].NodeID(), other.minted.Load(), other.processed.Load(), HistoryTick{Seq: 1, Wall: stamp.UnixNano()})
			if echo.Wall == 0 {
				t.Fatal("heartbeat still constrained")
			}

			l.progress = HistoryProgress{Node: uint64(l.peer.NodeID()), Minted: m, Processed: p, Heartbeat: stamp, Received: l.processed.Load()}
		}

		time.Sleep(time.Millisecond)

		reclaim := func() {
			historicalTestWrite(t, receiver, map[string]string{"x": "new"}, false)
			synctest.Wait()

			for _, e := range es {
				if _, _, _, err := e.GetSnapshot("x"); err != nil {
					t.Fatal(err)
				}
			}

			time.Sleep(time.Second)
			synctest.Wait()
		}
		reclaim()

		checkAbortedWrite(t, receiver, k, "after reclamation")

		if delay {
			if _, err := receiver.HandleRemote(delayed); err != nil {
				t.Fatal(err)
			}

			checkAbortedWrite(t, receiver, k, "after delivery")
			reclaim()
			checkAbortedWrite(t, receiver, k, "after verdict and reclamation")
		}
	})
}

// Use the counters recorded by normal publication and ingestion. Processed
// identifies one witnessed effect, not a prefix of delivered messages.
func (l *crossKeyDeliveryLink) HistoryProgress() []HistoryProgress {
	return []HistoryProgress{l.progress}
}

func (l *crossKeyDeliveryLink) RecordHistorySent(peer pb.NodeID, x uint64) {
	if peer == l.peer.NodeID() {
		advanceDeliveryCounter(&l.minted, x)
	}
}

func (l *crossKeyDeliveryLink) RecordHistoryProcessed(peer pb.NodeID, x uint64) {
	if peer == l.peer.NodeID() {
		advanceDeliveryCounter(&l.processed, x)
	}
}

func advanceDeliveryCounter(a *atomic.Uint64, x uint64) {
	for old := a.Load(); old < x; old = a.Load() {
		if a.CompareAndSwap(old, x) {
			return
		}
	}
}
