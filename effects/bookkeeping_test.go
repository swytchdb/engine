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
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func TestHorizonDuplicatePreservesWaiters(t *testing.T) {
	e := newHorizonTestEngine()
	bind := testBind([]*pb.EffectRef{{NodeId: 1, Offset: 10}}, &pb.EffectRef{NodeId: 1, Offset: 20})
	e.horizon.Add("txn", Tip{1, 30}, bind)
	original, _ := e.horizon.entries.Load("txn")
	e.horizon.Add("txn", Tip{1, 30}, bind)

	current, _ := e.horizon.entries.Load("txn")
	if current != original {
		t.Fatal("duplicate bind replaced the entry on which readers wait")
	}

	done := make(chan struct{})

	go func() {
		<-original.ready
		close(done)
	}()

	e.horizon.MakeVisible("txn")

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reader remained blocked after promotion")
	}
}

func TestHorizonResolutionWakesAllWaiters(t *testing.T) {
	for _, abort := range []bool{false, true} {
		t.Run(fmt.Sprintf("abort=%t", abort), func(t *testing.T) {
			e := newHorizonTestEngine()
			bind := testBind([]*pb.EffectRef{{NodeId: 1, Offset: 10}}, &pb.EffectRef{NodeId: 1, Offset: 20})
			e.horizon.Add("txn", Tip{1, 30}, bind)
			entry, _ := e.horizon.entries.Load("txn")
			done := make(chan struct{}, 16)

			for range cap(done) {
				go func() {
					<-entry.ready

					done <- struct{}{}
				}()
			}

			select {
			case <-done:
				t.Fatal("reader passed an unresolved horizon")
			default:
			}

			if abort {
				e.horizon.Abort("txn")
			} else {
				e.horizon.MakeVisible("txn")
			}

			deadline := time.After(time.Second)

			for range cap(done) {
				select {
				case <-done:
				case <-deadline:
					t.Fatal("resolution did not wake every reader")
				}
			}

			// A redelivery gets a new wait, independent of the resolved entry.
			e.horizon.Add("txn", Tip{1, 30}, bind)

			next, _ := e.horizon.entries.Load("txn")
			select {
			case <-next.ready:
				t.Fatal("new entry reused a resolved notification")
			default:
			}

			e.horizon.Abort("txn")
		})
	}
}

func TestHorizonConcurrentLifecycle(t *testing.T) {
	e := newHorizonTestEngine()
	a := testBind([]*pb.EffectRef{{NodeId: 1, Offset: 10}}, &pb.EffectRef{NodeId: 1, Offset: 20})
	b := testBind([]*pb.EffectRef{{NodeId: 1, Offset: 40}}, &pb.EffectRef{NodeId: 1, Offset: 50})
	b.Keys[0].Key = []byte("k2")
	bridge := &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{a.GetKeys()[0], b.GetKeys()[0]}}

	for range 100 {
		e.horizon.Add("a", Tip{1, 30}, a)
		e.horizon.Add("b", Tip{1, 60}, b)

		start := make(chan struct{})

		var wg sync.WaitGroup
		for _, action := range []func(){
			func() { e.horizon.Add("bridge", Tip{1, 70}, bridge) },
			func() { e.horizon.ScheduleMakeVisible("b", time.Hour) },
			func() { e.horizon.MakeVisible("a") },
			func() { e.horizon.Abort("b") },
			func() { e.horizon.Abort("b") },
			func() { e.horizon.WaitForClear("a").Release() },
		} {
			wg.Go(func() {
				<-start
				action()
			})
		}

		close(start)
		wg.Wait()
		e.horizon.MakeVisible("bridge")

		if !e.horizon.Empty() || len(e.horizon.groups) != 0 {
			t.Fatal("resolved horizon retained entries or groups")
		}
	}
}

func TestHorizonMergedGroupNotifiesLiveKeysOnce(t *testing.T) {
	e := newHorizonTestEngine()
	a := testBind([]*pb.EffectRef{{NodeId: 1, Offset: 10}}, &pb.EffectRef{NodeId: 1, Offset: 20})
	b := testBind([]*pb.EffectRef{{NodeId: 1, Offset: 40}}, &pb.EffectRef{NodeId: 1, Offset: 50})
	b.Keys[0].Key = []byte("k2")
	bridge := &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{a.GetKeys()[0], b.GetKeys()[0]}}
	e.horizon.Add("a", Tip{1, 30}, a)
	e.horizon.Add("b", Tip{1, 60}, b)
	e.horizon.Add("bridge", Tip{1, 70}, bridge)
	e.horizon.Abort("b")

	var notified []string

	e.OnKeyDataAdded = func(key string) {
		notified = append(notified, key)
		// Callbacks must be able to reenter the horizon lifecycle.
		e.horizon.Abort("unknown")
	}
	done := make(chan struct{})

	go func() {
		e.horizon.MakeVisible("a")
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("promotion blocked in a reentrant callback")
	}

	if !slices.Equal(notified, []string{"k1", "k2"}) || !e.horizon.Empty() {
		t.Fatalf("merged promotion: notified %v, empty %v", notified, e.horizon.Empty())
	}
}

func TestCreationOwnershipReleasesCapacity(t *testing.T) {
	p := newVertexPool()

	bind := &pb.TransactionalBindEffect{}
	for i := range 128 {
		bind.Keys = append(bind.Keys, &pb.TransactionalBindEffect_KeyBind{Key: []byte(logicalAddress(fmt.Sprintf("key-%d", i)))})
	}
	// Repeated key declarations must still take only one ownership reference.
	bind.Keys = append(bind.Keys, bind.GetKeys()[0])
	eff := &pb.Effect{IKey: []byte(logicalAddress("")), Kind: &pb.Effect_TxnBind{TxnBind: bind}}

	tip := Tip{1, 1}
	if err := p.Put(tip, eff); err != nil {
		t.Fatal(err)
	}

	if !p.Incref(tip) {
		t.Fatal("failed to pin vertex")
	}

	v, _ := p.m.Load(tip)
	if v.refs.Load() != 129 {
		t.Fatalf("duplicate key acquired ownership: %d refs", v.refs.Load())
	}

	for _, key := range bind.GetKeys()[:127] {
		p.decrefChainNode(string(key.GetKey()), tip)
	}

	var count, capacity int
	for i := range p.admissionShards {
		count += len(p.admissionShards[i].entries)
		capacity += p.admissionShards[i].capacity
	}

	if count != 1 || capacity > 8 {
		t.Fatalf("one remaining owner retained %d entries and capacity %d", count, capacity)
	}

	p.decrefChainNode(string(bind.GetKeys()[127].GetKey()), tip)

	for i := range p.admissionShards {
		if s := &p.admissionShards[i]; s.entries != nil || s.capacity != 0 {
			t.Fatal("released ownership retained shard storage")
		}
	}

	if v.refs.Load() != 1 {
		t.Fatal("released ownership retained storage or consumed the independent pin")
	}

	p.Decref(tip)
	p.drainReclaim()

	if p.EntryCount() != 0 || p.vertexBytes.Load() != 0 {
		t.Fatal("released vertex retained storage or accounting")
	}
}

func TestSubscribersShrinkAndReturnIndependentSnapshots(t *testing.T) {
	e := newHorizonTestEngine()
	e.index.Insert("key", nil, keytrie.NewTipSet())

	for id := pb.NodeID(2); id < 130; id++ {
		e.addPeerSubscriber(logicalAddress("key"), id)
	}

	before := e.PeerSubscribers("key")
	for id := pb.NodeID(2); id < 129; id++ {
		e.removePeerSubscriber(logicalAddress("key"), id)
	}

	ls := e.index.LoadData("key")
	if cap(ls.subscribers) > 8 || len(before) != 128 {
		t.Fatal("unsubscribe retained excess capacity or changed a returned snapshot")
	}

	after := e.PeerSubscribers("key")
	after[0] = 99

	if got := e.PeerSubscribers("key"); !slices.Equal(got, []pb.NodeID{129}) {
		t.Fatalf("caller mutation changed subscribers: %v", got)
	}

	e.removePeerSubscriber(logicalAddress("key"), 129)

	if ls.subscribers != nil || e.subscriberBytes.Load() != 0 {
		t.Fatal("empty subscriber set retained storage")
	}
}

func TestPeerFiltersReleaseDepartedStorage(t *testing.T) {
	e := newHorizonTestEngine()
	baseline := e.keyFilterBytes()

	// Insert out of order, including duplicate connection announcements.
	for id := pb.NodeID(129); id >= 2; id-- {
		e.NotePeerConnected(id)
		e.NotePeerConnected(id)
	}

	if set := e.peerFilters.Load(); set.unfiltered != 128 || len(set.peers) != 128 {
		t.Fatal("duplicate connection added a peer twice")
	}

	e.peerFilterAdd(129, logicalAddress("retained"))

	for id := pb.NodeID(2); id < 129; id++ {
		e.DropPeer(id)
	}

	set := e.peerFilters.Load()
	if set.unfiltered != 1 || len(set.peers) != 1 || cap(set.peers) > 8 {
		t.Fatalf("departures retained peer storage: len=%d cap=%d unknown=%d", len(set.peers), cap(set.peers), set.unfiltered)
	}

	if !set.peers[0].maybeContains(hashKey("retained"), "retained") {
		t.Fatal("shrinking storage lost the remaining peer's filter")
	}

	e.DropPeer(129)
	e.DropPeer(129)

	if e.peerFilters.Load() != nil || e.keyFilterBytes() != baseline {
		t.Fatal("last departure retained filter storage or accounting")
	}

	e.NotePeerConnected(129)

	if !e.clusterMaybeHasKey(logicalAddress("new-after-reconnect")) {
		t.Fatal("reconnecting peer reused stale absence evidence")
	}
}
