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

	pb "github.com/swytchdb/engine/cluster/proto"
)

type gatedBootstrapBroadcaster struct {
	mockBroadcaster

	rounds atomic.Int32
	binds  atomic.Int32
	gate   chan struct{}
}

func (b *gatedBootstrapBroadcaster) SubscribeAncestry(key string, _ *pb.OffsetNotify, _ pb.NodeID, _ bool, _ func(Tip) bool, _ func(Tip, []byte, bool) error) (*pb.NackNotify, error) {
	b.rounds.Add(1)
	<-b.gate

	return &pb.NackNotify{Key: []byte(key)}, nil
}

func (b *gatedBootstrapBroadcaster) ReplicateTransaction(_ []byte, _ []*pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	b.binds.Add(1)

	return nil, nil
}

func TestAsyncSubscriptionRequiresDiscoveryBeforeCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &gatedBootstrapBroadcaster{peerIDs: []pb.NodeID{2}, allRegionPeersReachable: true, gate: make(chan struct{})}
		e := newTestEngine(b)
		SetTestPolicy(e, true)

		c := e.NewContext()
		if err := e.ensureSubscribed(logicalAddress("fresh")); err != nil {
			t.Fatal(err)
		}

		synctest.Wait()

		state, _ := e.subscription(logicalAddress("fresh"))
		if !state.pending.Load() {
			t.Error("async announcement claimed completed discovery")
		}
		// Another ordinary caller may still use the async subscription.
		if err := e.ensureSubscribed(logicalAddress("fresh")); err != nil {
			t.Fatal(err)
		}

		c.BeginTx()

		done := make(chan error, 1)

		go func() {
			if err := c.Emit(dataEffect("fresh")); err != nil {
				done <- err

				return
			}

			done <- c.Flush()
		}()
		// Concurrent blocking callers must share the same discovery, not redo it.
		waiter := make(chan error, 1)
		go func() { waiter <- e.ensureSubscribedBlocking(logicalAddress("fresh")) }()

		synctest.Wait()

		if got := b.rounds.Load(); got != 1 {
			t.Errorf("rounds=%d, want 1", got)
		}

		if len(done) != 0 || len(waiter) != 0 || b.binds.Load() != 0 {
			t.Error("transaction or blocking caller escaped unfinished bootstrap")
		}

		close(b.gate)
		synctest.Wait()

		if err := <-done; err != nil {
			t.Fatal(err)
		}

		if err := <-waiter; err != nil {
			t.Fatal(err)
		}

		if b.rounds.Load() != 1 || b.binds.Load() != 1 {
			t.Errorf("rounds=%d binds=%d, want 1 and 1", b.rounds.Load(), b.binds.Load())
		}

		if state.pending.Load() {
			t.Error("successful discovery did not mark subscription ready")
		}
	})
}

func TestVerdictProjectionStillNeedsEnrollment(t *testing.T) {
	b := &gatedBootstrapBroadcaster{peerIDs: []pb.NodeID{2}, allRegionPeersReachable: true, gate: make(chan struct{})}
	close(b.gate)

	e := newTestEngine(b)
	defer closeTestEngine(t, e)

	key := logicalAddress("k")
	bind := Tip{2, 4}

	loser := historyTestBind("lost", "k", Tip{2, 2}, "other", Tip{2, 3})
	if err := prepareEffectAddress(loser); err != nil {
		t.Fatal(err)
	}

	if err := e.publishVerdict(key, map[string]pb.Verdict{"lost": pb.Verdict_LOST}, nil, nil, []EffectRecord{{bind, loser}}); err != nil {
		t.Fatal(err)
	}

	before := e.index.ContainsInternal(key)
	if !e.isServed([]byte(key)) || before.Len() != 1 || b.rounds.Load() != 0 {
		t.Fatal("verdict did not establish local interest independently of enrollment")
	}

	for s := range e.Subscriptions() {
		if s.Key == key && (!s.Retry || s.Announcement != nil) {
			t.Fatal("unannounced projection lost its coverage obligation")
		}
	}

	for range 2 {
		if err := e.Subscribe("k"); err != nil {
			t.Fatal(err)
		}
	}

	after := e.index.ContainsInternal(key)
	if b.rounds.Load() != 1 || after.Len() != 2 || !after.ContainsAll(before.Tips()) {
		t.Fatalf("enrollment rounds %d, frontier %v", b.rounds.Load(), after.Tips())
	}
}

func TestAsyncSubscriptionUpgradePropagatesPartition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &gatedBootstrapBroadcaster{peerIDs: []pb.NodeID{2}, allRegionPeersReachable: true, gate: make(chan struct{})}
		e := newTestEngine(b)
		SetTestPolicy(e, true)

		if err := e.ensureSubscribed(logicalAddress("fresh")); err != nil {
			t.Fatal(err)
		}

		synctest.Wait()

		state, _ := e.subscription(logicalAddress("fresh"))

		done := make(chan error, 1)
		go func() { done <- e.ensureSubscribedBlocking(logicalAddress("fresh")) }()

		synctest.Wait()

		b.allRegionPeersReachable = false
		close(b.gate)
		synctest.Wait()

		if err := <-done; !errors.Is(err, ErrRegionPartitioned) {
			t.Errorf("upgrade error=%v, want partition", err)
		}

		if current, ok := e.subscription(logicalAddress("fresh")); !ok || current != state || !state.pending.Load() {
			t.Error("failed upgrade dropped membership or completed coverage")
		}

		update := scalarSet("fresh", "received")
		update.NodeId, update.Hlc = 2, sTs(42)
		update.ForkChoiceHash = ComputeForkChoiceHash(2, update.GetHlc())

		data, err := MarshalEffect(update)
		if err != nil {
			t.Fatal(err)
		}

		tip := Tip{2, 42}
		if _, err := e.HandleRemote(BuildOffsetNotify(2, tip, update, data, nil)); err != nil ||
			!e.HasProjection(logicalAddress("fresh"), tip) || !state.pending.Load() {
			t.Fatalf("receipt while recovering changed participation or coverage: %v", err)
		}

		b.allRegionPeersReachable = true

		before := e.nextOff.Load()
		if err := e.ensureSubscribedBlocking(logicalAddress("fresh")); err != nil || state.pending.Load() || e.nextOff.Load() != before {
			t.Errorf("retry failed or minted another subscription: %v", err)
		}
	})
}
