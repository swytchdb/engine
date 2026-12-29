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
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func TestReclaim_KeepsUnreadKeyValue(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	dataOff := log.putEffect(&pb.Effect{
		Key: []byte("k"), Hlc: sTs(10), NodeId: 1,
		Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("hello"))},
	})
	tagOff := log.putEffect(&pb.Effect{
		Key: []byte("k"), Hlc: sTs(20), NodeId: 1, Deps: []*pb.EffectRef{toPbRef(dataOff)},
		Kind: &pb.Effect_Meta{Meta: &pb.MetaEffect{TypeTag: pb.ValueType_TYPE_STRING}},
	})
	e.index.Insert("k", nil, keytrie.NewTipSet(tagOff)) // tip = type-tag, value sits below it

	e.reclaimUnreferenced() // key never read → no subdag; must not shred the chain

	r, _, _, err := e.GetSnapshot("k")
	if err != nil {
		t.Fatal(err)
	}

	if r == nil || r.GetScalar() == nil || string(r.GetScalar().GetRaw()) != "hello" {
		t.Fatalf("value lost to reclamation: got %v — data effect was reclaimed out from under the tip", r)
	}
}

func TestHistory_ConcurrentReadsVsReclaim(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	e.index.SetEvictHooksInternal(
		evictableLeaf,
		e.onLeafEvicted,
		func() bool { return true },
	)

	const keys = 64

	names := make([]string, keys)
	for k := range keys {
		key := fmt.Sprintf("user:c%d", k)
		names[k] = key
		off := log.putEffect(&pb.Effect{
			Key: []byte(key), Hlc: sTs(int64(k + 1)), NodeId: 1,
			Kind: &pb.Effect_Data{Data: scalarInsertRaw(fmt.Appendf(nil, "v%d", k))},
		})
		e.index.Insert(key, nil, keytrie.NewTipSet(off))
	}

	var wg sync.WaitGroup

	stop := make(chan struct{})

	for g := range 8 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()

			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}

				_, _, _, _ = e.GetSnapshot(names[(i+g)%keys])
			}
		}(g)
	}

	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}

			e.reclaimUnreferenced()
		}
	})

	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()

	for iter := 0; e.index.Size() > 0; iter++ {
		if e.index.EvictBatch(256) == 0 {
			break
		}

		if iter > keys*2 {
			t.Fatalf("eviction stuck: %d keys still indexed", e.index.Size())
		}
	}

	e.reclaimUnreferenced()

	if cnt := e.effectCache.EntryCount(); cnt != 0 {
		t.Fatalf("concurrent reads vs reclaim: pool not empty after evict-all: %d vertices / %d bytes "+
			"(reader retained a detached index entry)", cnt, e.effectCache.Bytes())
	}
}

func TestHistory_SubscriptionLifecycleEvictAll(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	e.index.SetEvictHooksInternal(
		evictableLeaf,
		e.onLeafEvicted,
		func() bool { return true },
	)

	const n = 200
	for i := range n {
		key := fmt.Sprintf("user:s%d", i)
		if err := e.ensureSubscribed(logicalAddress(key)); err != nil {
			t.Fatalf("ensureSubscribed(%s): %v", key, err)
		}

		if _, _, _, err := e.GetSnapshot(key); err != nil {
			t.Fatalf("GetSnapshot(%s): %v", key, err)
		}
	}

	if sz := e.subscriptions.Size(); sz != n {
		t.Fatalf("expected %d subscriptions, got %d", n, sz)
	}

	for iter := 0; e.index.Size() > 0; iter++ {
		if e.index.EvictBatch(256) == 0 {
			break
		}

		if iter > n*2 {
			t.Fatalf("eviction stuck: %d keys still indexed", e.index.Size())
		}
	}

	e.reclaimUnreferenced()

	if cnt := e.effectCache.EntryCount(); cnt != 0 {
		t.Fatalf("pool not empty after evicting all subscribed keys: %d vertices / %d bytes",
			cnt, e.effectCache.Bytes())
	}
	// broadcastUnsubscribe (which deletes the subscriptions entry) runs async off
	// onLeafEvicted; give it a bounded window to drain.
	deadline := time.Now().Add(2 * time.Second)
	for e.subscriptions.Size() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	if sz := e.subscriptions.Size(); sz != 0 {
		t.Fatalf("subscriptions map leaked %d entries after evicting every key", sz)
	}
}

func TestHistory_ChurnEvictAllReleasesHistory(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	e.index.SetEvictHooksInternal(
		evictableLeaf,
		e.onLeafEvicted,
		func() bool { return true },
	)

	const (
		keys     = 100
		rewrites = 10
	)

	for k := range keys {
		key := fmt.Sprintf("user:k%d", k)

		var curTip Tip

		hasCur := false

		for w := range rewrites {
			eff := &pb.Effect{
				Key: []byte(key), Hlc: sTs(int64(k*1000 + w + 1)), NodeId: 1,
				Kind: &pb.Effect_Data{Data: scalarInsertRaw(fmt.Appendf(nil, "v%d-%d", k, w))},
			}
			if hasCur {
				eff.Deps = []*pb.EffectRef{toPbRef(curTip)}
			}

			off := log.putEffect(eff)

			var consumed *keytrie.TipSet
			if hasCur {
				consumed = keytrie.NewTipSet(curTip)
			}

			e.updateIndex(logicalAddress(key), consumed, off)
			curTip = off
			hasCur = true

			if _, _, _, err := e.GetSnapshot(key); err != nil {
				t.Fatalf("GetSnapshot(%s) w=%d: %v", key, w, err)
			}
		}
	}

	for iter := 0; e.index.Size() > 0; iter++ {
		if e.index.EvictBatch(256) == 0 {
			break
		}

		if iter > keys*2 {
			t.Fatalf("eviction stuck: %d keys still indexed", e.index.Size())
		}
	}

	e.reclaimUnreferenced()

	if cnt := e.effectCache.EntryCount(); cnt != 0 {
		t.Fatalf("churn: pool not empty after evict-all + reclaim: %d vertices / %d bytes still resident "+
			"(detached history still indexed)", cnt, e.effectCache.Bytes())
	}
}

// TestReleaseQueue_ZeroesDrainedEntries pins the release buffer's retention
// contract: after drainPendingReleases, no drained evictedKey may remain
// reachable through either buffer's backing array. A retained entry pins its
// leafState → cached subdag → effect payloads, so a queue that holds drained
// items (the failure mode of xsync's UMPSCQueue, which never zeroes dequeued
// slots and pools consumed segments fully populated) keeps gigabytes of
// evicted state live and the memory governor permanently over target.
func TestReleaseQueue_ZeroesDrainedEntries(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	e.index.SetEvictHooksInternal(
		evictableLeaf,
		e.onLeafEvicted,
		func() bool { return true },
	)

	const keys = 50
	for k := range keys {
		key := fmt.Sprintf("user:k%d", k)
		off := log.putEffect(&pb.Effect{
			Key: []byte(key), Hlc: sTs(int64(k + 1)), NodeId: 1,
			Kind: &pb.Effect_Data{Data: scalarInsertRaw(fmt.Appendf(nil, "v%d", k))},
		})
		e.updateIndex(logicalAddress(key), nil, off)

		if _, _, _, err := e.GetSnapshot(key); err != nil {
			t.Fatalf("GetSnapshot(%s): %v", key, err)
		}
	}

	for e.index.Size() > 0 {
		if e.index.EvictBatch(256) == 0 {
			break
		}
	}

	if got := e.ReleaseQueueDepth(); got == 0 {
		t.Fatal("expected pending releases after evict-all")
	}

	e.drainPendingReleases()

	if got := e.ReleaseQueueDepth(); got != 0 {
		t.Fatalf("ReleaseQueueDepth = %d after drain; want 0", got)
	}

	var zero evictedKey

	for _, buf := range [][]evictedKey{
		e.releaseItems[:cap(e.releaseItems)],
		e.releaseSpare[:cap(e.releaseSpare)],
	} {
		for i, ek := range buf {
			if ek.key != zero.key || ek.admission != nil || ek.ls != nil {
				t.Fatalf("drained entry %d still populated (key=%q admission=%p ls=%p); "+
					"the buffer must be cleared or it pins the evicted chain", i, ek.key, ek.admission, ek.ls)
			}
		}
	}
}

func TestHistory_EvictAllReleasesHistory(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	e.index.SetEvictHooksInternal(
		evictableLeaf,
		e.onLeafEvicted,
		func() bool { return true },
	)

	const n = 300
	for i := range n {
		key := fmt.Sprintf("user:k%d", i)
		off := log.putEffect(&pb.Effect{
			Key: []byte(key), Hlc: sTs(int64(10 + i)), NodeId: 1,
			Kind: &pb.Effect_Data{Data: scalarInsertRaw(fmt.Appendf(nil, "value-%d", i))},
		})
		e.index.Insert(key, nil, keytrie.NewTipSet(off))
		// Read it so the subdag and reduced memo are built and pin their vertices.
		if _, _, _, err := e.GetSnapshot(key); err != nil {
			t.Fatalf("GetSnapshot(%s): %v", key, err)
		}
	}

	if got := e.effectCache.EntryCount(); got < n {
		t.Fatalf("expected at least %d pooled effects after %d writes, got %d", n, n, got)
	}

	for iter := 0; e.index.Size() > 0; iter++ {
		if e.index.EvictBatch(512) == 0 {
			break
		}

		if iter > n {
			t.Fatalf("eviction made no progress: %d keys still indexed", e.index.Size())
		}
	}

	e.reclaimUnreferenced()

	if cnt := e.effectCache.EntryCount(); cnt != 0 {
		t.Fatalf("pool not empty after evict-all + reclaim: %d vertices still resident — "+
			"detached history remained indexed", cnt)
	}
}

func TestDiscardStagedPreservesPublishedHistory(t *testing.T) {
	p := newHistory()

	for i, key := range []string{"user:c", "__swytch:members", "user:o"} {
		id := Tip{1, uint64(i + 1)}
		if err := p.put(id, residentScalarSet(key, "data"), i == 2, nil); err != nil {
			t.Fatal(err)
		}

		p.discardStaged(id)

		if _, ok := p.residentEffect(id); ok != (i == 2) {
			t.Fatalf("unexpected residency of %q", key)
		}
	}
}

func TestPublishSubdag_IncompleteMap(t *testing.T) {
	e := newTestEngine(&mockBroadcaster{})
	p := e.effectCache

	resident := Tip{1, 1}

	if err := p.PutSized(resident, &pb.Effect{IKey: []byte(logicalAddress("user:k")), Key: []byte("user:k")}, 10); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	missing := Tip{1, 2} // never pooled

	ls := &leafState{}
	d := &dag{topoOrder: []Tip{resident, missing}, lcaTip: resident}
	e.publishSubdag(ls, d, []Tip{missing})

	if ls.subdag.Load() != nil {
		t.Fatal("subdag published despite a failed pin; it would serve a node the pool no longer owns")
	}

	p.detach(logicalAddress("user:k"), resident)

	if _, ok := p.residentEffect(resident); ok {
		t.Fatal("pin rollback left an extra ref on the resident vertex")
	}
}

func TestPublishSubdag_EvictedLeafRefusesPublish(t *testing.T) {
	e := newTestEngine(&mockBroadcaster{})
	p := e.effectCache

	tip := Tip{1, 1}

	if err := p.PutSized(tip, &pb.Effect{IKey: []byte(logicalAddress("user:k")), Key: []byte("user:k")}, 10); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	ls := &leafState{}
	e.releaseChainRefs(logicalAddress("user:k"), nil, ls) // eviction already swept this leaf

	d := &dag{topoOrder: []Tip{tip}, lcaTip: tip, nodes: map[Tip]*vertex{tip: p.vertex(tip)}}
	e.publishSubdag(ls, d, []Tip{tip})

	if ls.subdag.Load() != evictedSubdag {
		t.Fatal("publish displaced the evicted-leaf sentinel")
	}

	p.detach(logicalAddress("user:k"), tip)

	if _, ok := p.residentEffect(tip); ok {
		t.Fatal("racing publish pinned a vertex on an evicted leaf (ref leaked)")
	}
}

// TestEvictBounded_PinsSystemKey asserts the eviction sweep never selects a
// "__swytch:" key as a victim (the registered decider pins it), while a
// user key with the same frequency is evicted.
func TestEvictBounded_PinsSystemKey(t *testing.T) {
	bc := &mockBroadcaster{}
	e := newTestEngine(bc)
	e.index.SetEvictHooksInternal(
		evictableLeaf,
		e.onLeafEvicted,
		func() bool { return true },
	)

	const (
		sys = "__swytch:members"
		usr = "user:k"
	)

	e.index.Insert(sys, nil, keytrie.NewTipSet(Tip{1, 1}))
	e.index.Insert(usr, nil, keytrie.NewTipSet(Tip{1, 2}))

	for i := 0; i < 10 && e.index.Contains(usr) != nil; i++ {
		e.index.EvictBounded()
	}

	if e.index.Contains(sys) == nil {
		t.Fatal("system __swytch:members key was evicted; decider pin failed")
	}

	if e.index.Contains(usr) != nil {
		t.Fatal("user key was not evicted by the sweep")
	}
}

func TestPutSized_PromotesCacheEntryToOwned(t *testing.T) {
	e := newTestEngine(&mockBroadcaster{})
	eff := &pb.Effect{IKey: []byte(logicalAddress("user:k")), Key: []byte("user:k")}

	owned := Tip{1, 7}
	// first seen as cross-key cache
	if err := e.effectCache.PutSizedCache(owned, eff, 10); err != nil {
		t.Fatalf("PutSizedCache: %v", err)
	}
	// now served → promote to owned
	if err := e.effectCache.PutSized(owned, eff, 10); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	cacheOnly := Tip{1, 8}
	// stays a cache entry
	if err := e.effectCache.PutSizedCache(cacheOnly, eff, 10); err != nil {
		t.Fatalf("PutSizedCache: %v", err)
	}

	e.effectCache.discardStaged(cacheOnly)
	e.effectCache.discardStaged(owned)

	if _, ok := e.effectCache.residentEffect(owned); !ok {
		t.Fatal("owned re-put of a cache entry was reclaimed; published history must remain indexed")
	}

	if _, ok := e.effectCache.residentEffect(cacheOnly); ok {
		t.Fatal("plain cache entry survived reclaim; it carries no creation ref and must be freed")
	}
}

func TestRemoveTips_KeepsReachableAncestor(t *testing.T) {
	e := newTestEngine(&mockBroadcaster{})

	const key = "user:k"

	ancestor := Tip{1, 5}
	head := Tip{1, 6}

	if err := e.effectCache.PutSized(ancestor, &pb.Effect{IKey: []byte(logicalAddress(key)), Key: []byte(key)}, 10); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	if err := e.effectCache.PutSized(head, &pb.Effect{IKey: []byte(logicalAddress(key)), Key: []byte(key), Deps: []*pb.EffectRef{toPbRef(ancestor)}}, 10); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	e.index.Insert(key, nil, keytrie.NewTipSet(ancestor, head))

	// Prune the redundant ancestor from the frontier — it stays reachable via head.
	e.index.RemoveTips(key, []Tip{ancestor})
	e.reclaimUnreferenced()

	if _, ok := e.effectCache.residentEffect(head); !ok {
		t.Fatal("head tip was wrongly reclaimed")
	}

	if _, ok := e.effectCache.residentEffect(ancestor); !ok {
		t.Fatal("pruned ancestor was reclaimed while still reachable from the head tip")
	}

	tips := e.index.DeleteAndSnapshot(key, e.index.Contains(key))
	e.releaseChainRefs(logicalAddress(key), tips.Tips(), nil)
	e.reclaimUnreferenced()

	for _, tip := range []Tip{head, ancestor} {
		if _, ok := e.effectCache.residentEffect(tip); ok {
			t.Fatalf("removed chain retained %v", tip)
		}
	}
}

// TestBroadcastUnsubscribe_EmitsUnsub covers the eviction teardown: dropping a
// key emits a wire-level unsubscribe (so peers reduce us out of the subscriber
// set) as a dependency-free DAG element, and drops local
// subscription state.
func TestBroadcastUnsubscribe_EmitsUnsub(t *testing.T) {
	bc := &mockBroadcaster{}
	e := newTestEngine(bc)

	const key = "user:k"
	e.subscriptions.Store(logicalAddress(key), &subscriptionState{ready: make(chan struct{})})

	e.detachEvictedKey(logicalAddress(key), nil)
	e.broadcastUnsubscribe(logicalAddress(key))

	if _, ok := e.subscriptions.Load(logicalAddress(key)); ok {
		t.Fatal("did not drop subscription state")
	}

	if len(bc.broadcasts) != 1 {
		t.Fatalf("expected 1 wire broadcast (the unsubscribe); got %d", len(bc.broadcasts))
	}

	got := bc.broadcasts[0]
	if string(got.GetKey()) != key {
		t.Fatalf("broadcast key = %q, want %q", got.GetKey(), key)
	}

	protoStart := 4 + len(got.GetKey())
	if len(got.GetEffectData()) <= protoStart {
		t.Fatal("broadcast EffectData truncated")
	}

	parsed := &pb.Effect{}
	if err := UnmarshalEffect(got.GetEffectData()[protoStart:], parsed); err != nil {
		t.Fatalf("re-parse broadcast effect: %v", err)
	}

	sub := parsed.GetSubscription()
	if sub == nil {
		t.Fatal("broadcast was not a SubscriptionEffect")
	}

	if !sub.GetUnsubscribe() {
		t.Fatal("SubscriptionEffect.Unsubscribe = false; expected true")
	}

	if len(parsed.GetDeps()) != 0 {
		t.Fatalf("unsubscribe depends on evicted data: %v", parsed.GetDeps())
	}

	gotOff := r(got.GetOrigin())
	if gotOff[0] != uint64(e.nodeID) {
		t.Fatalf("unsub offset NodeID = %d; want %d", gotOff[0], e.nodeID)
	}

	if gotOff[1] == 0 {
		t.Fatal("unsub offset sequence is 0; expected nextOffset to produce a non-zero seq")
	}
}

func TestBroadcastUnsubscribe_HookSeesResidentVertex(t *testing.T) {
	bc := &mockBroadcaster{}
	e := newTestEngine(bc)

	const key = "user:k"
	e.subscriptions.Store(logicalAddress(key), &subscriptionState{ready: make(chan struct{})})

	var hookTip Tip

	var held *pb.Effect

	e.OnLocalEffect = func(offset Tip, eff *pb.Effect) {
		hookTip = offset

		held, _ = e.effectCache.residentEffect(offset)
		if held != eff {
			t.Fatal("hook cannot find unsubscribe")
		}
	}
	e.broadcastUnsubscribe(logicalAddress(key))

	if !held.GetSubscription().GetUnsubscribe() {
		t.Fatal("lost unsubscribe after delivery")
	}

	e.reclaimUnreferenced()

	if _, ok := e.effectCache.residentEffect(hookTip); ok {
		t.Fatal("unsub vertex survived reclaim after its last ref was released — a reference leaked")
	}
}

// TestBroadcastUnsubscribe_ShutdownShortCircuit asserts teardown during
// shutdown performs no state changes — the broadcaster may already be gone.
func TestBroadcastUnsubscribe_ShutdownShortCircuit(t *testing.T) {
	bc := &mockBroadcaster{}
	e := newTestEngine(bc)

	const key = "user:k"
	e.subscriptions.Store(logicalAddress(key), &subscriptionState{ready: make(chan struct{})})
	e.closed.Store(true)

	e.broadcastUnsubscribe(logicalAddress(key))

	if _, ok := e.subscriptions.Load(logicalAddress(key)); !ok {
		t.Fatal("shutdown short-circuit failed; subscription was dropped")
	}

	if len(bc.broadcasts) != 0 {
		t.Fatalf("shutdown short-circuit failed; expected 0 broadcasts, got %d", len(bc.broadcasts))
	}
}

// Exercise both the persisted leaf inventory and the governor's CLOCK sweep.
func TestMembershipLeafPinSurvivesRestart(t *testing.T) {
	for _, budget := range []int64{0, 64 << 20} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			cfg := EngineConfig{DataDir: t.TempDir(), MemoryLimit: budget}

			e, err := OpenEngine(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}

			const membership = "__swytch:members"
			durableSet(t, e, membership, "roster")
			durableSet(t, e, "ordinary", "value")

			if err := e.Close(); err != nil {
				t.Fatal(err)
			}

			e, err = OpenEngine(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}

			t.Cleanup(func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			})

			if got := durableValue(t, e, membership); got != "roster" {
				t.Fatalf("membership = %q", got)
			}

			for i := 0; i < 32 && e.index.Contains("ordinary") != nil; i++ {
				e.index.EvictBatch(2)
			}

			if e.index.Contains("ordinary") != nil || e.index.Contains(membership) == nil {
				t.Fatal("whole-key eviction should remove only the ordinary key")
			}
		})
	}
}

// TestEvictBounded_CASProtectsConcurrentWrites verifies that the eviction
// sweep's soft-delete and a concurrent updateIndex don't produce torn state:
// either the evict wins (key gone) or the write wins (key present with the new
// tip), never a half-applied mix.
func TestEvictBounded_CASProtectsConcurrentWrites(t *testing.T) {
	bc := &mockBroadcaster{}
	e := newTestEngine(bc)
	e.index.SetEvictHooksInternal(func(string) bool { return true }, e.onLeafEvicted, func() bool { return true })

	const (
		key        = "user:contended"
		iterations = 200
	)

	for i := range iterations {
		seedTip := Tip{1, uint64(1000 + i)}
		e.index.Insert(key, nil, keytrie.NewTipSet(seedTip))

		if err := e.effectCache.Put(seedTip, &pb.Effect{IKey: []byte(logicalAddress(key)), Key: []byte(key)}); err != nil {
			t.Fatalf("Put: %v", err)
		}

		newTip := Tip{1, uint64(2000 + i)}

		var wg sync.WaitGroup

		wg.Add(2)
		go func() {
			defer wg.Done()

			e.index.EvictBounded()
		}()
		go func() {
			defer wg.Done()

			e.updateIndex(logicalAddress(key), nil, newTip)
		}()

		wg.Wait()

		tips := e.index.Contains(key)
		if tips == nil {
			continue // evict won — key gone, no torn state
		}

		if !tips.Contains(newTip) {
			t.Fatalf("iter %d: key exists but newTip %v missing; got %v — torn state",
				i, newTip, tips.Tips())
		}

		e.index.DeleteAndSnapshot(key, tips)
	}
}
