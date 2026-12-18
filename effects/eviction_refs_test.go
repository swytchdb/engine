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
	"runtime"
	"sync"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestCreationRefs_ConcurrentReleaseAndReclaim(t *testing.T) {
	p := newVertexPool()
	eff := &pb.Effect{IKey: []byte(logicalAddress("key")), Key: []byte("key")}
	done := make(chan struct{})
	stopped := make(chan struct{})

	go func() {
		defer close(stopped)

		for {
			p.drainReclaim()

			select {
			case <-done:
				return
			default:
				runtime.Gosched()
			}
		}
	}()

	var writers sync.WaitGroup
	for worker := range 4 {
		writers.Go(func() {
			for i := range 1000 {
				tip := Tip{uint64(worker + 1), uint64(i + 1)}
				if err := p.Put(tip, eff); err != nil {
					t.Error(err)

					return
				}

				p.decrefChainNode(logicalAddress("key"), tip)
			}
		})
	}

	writers.Wait()
	close(done)
	<-stopped
	p.drainReclaim()

	if p.EntryCount() != 0 || p.vertexBytes.Load() != 0 {
		t.Fatal("concurrent release and reclamation retained vertices or accounting")
	}
}

func TestReleaseChainRefs_SharedBindPins(t *testing.T) {
	for _, owned := range []bool{false, true} {
		name := "cache"
		if owned {
			name = "owned"
		}

		t.Run(name, func(t *testing.T) {
			e := newTestEngine(&mockBroadcaster{})
			tip := Tip{1, 10}

			eff := &pb.Effect{IKey: []byte(logicalAddress("a")), Key: []byte("a"), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
				Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte(logicalAddress("a"))}, {Key: []byte(logicalAddress("b"))}},
			}}}
			if owned {
				if err := e.effectCache.PutSized(tip, eff, 10); err != nil {
					t.Fatalf("PutSized: %v", err)
				}
			} else {
				if err := e.effectCache.PutSizedCache(tip, eff, 10); err != nil {
					t.Fatalf("PutSizedCache: %v", err)
				}
			}

			a, b := &leafState{}, &leafState{}
			d := &dag{topoOrder: []Tip{tip}}
			e.publishSubdag(a, d, []Tip{tip})
			e.publishSubdag(b, d, []Tip{tip})
			e.releaseChainRefs(logicalAddress("a"), []Tip{tip}, a)
			// A later eviction walk may reach the same resident ancestor.
			// It must not consume b's creation reference or cached DAG pin.
			e.releaseChainRefs(logicalAddress("a"), []Tip{tip}, &leafState{})
			e.reclaimUnreferenced()

			if _, ok := e.materializeSubdag(b.subdag.Load()); !ok {
				t.Fatal("evicting a reclaimed a vertex still pinned by b")
			}

			if owned {
				// Dropping b's read cache must still leave its creation ref.
				e.publishSubdag(b, &dag{}, nil)
				e.reclaimUnreferenced()

				if _, ok := e.effectCache.Get(tip); !ok {
					t.Fatal("repeated eviction of a consumed b's creation reference")
				}
			}

			e.releaseChainRefs(logicalAddress("b"), []Tip{tip}, b)
			e.reclaimUnreferenced()

			if e.effectCache.EntryCount() != 0 {
				t.Fatal("released bind leaked")
			}
		})
	}
}

func TestPublishedBindOwnsOnlySubscribedKeys(t *testing.T) {
	for _, key := range []string{"a", "b"} {
		t.Run(key, func(t *testing.T) {
			e := newTestEngine(&mockBroadcaster{})
			tip := Tip{1, 10}
			eff := &pb.Effect{Key: []byte("a"), IKey: []byte(logicalAddress("a")), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
				Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte(logicalAddress("a"))}, {Key: []byte(logicalAddress("b"))}},
			}}}

			preSubscribe(e, key)
			addr := logicalAddress(key)

			var pins []Tip
			if err := e.putIngested(tip, eff, &pins); err != nil {
				t.Fatal(err)
			}

			e.reclaimUnreferenced()

			if e.effectCache.ownsCreation(addr, tip) || e.effectCache.getVertex(tip) == nil {
				t.Fatal("receipt should only pin the bind")
			}

			if err := e.installBindFrontiers(ingestedFrontiers{addr: {tip: {}}}); err != nil {
				t.Fatal(err)
			}

			e.effectCache.releaseEvidence(pins)
			e.reclaimUnreferenced()

			if !e.index.ContainsInternal(addr).Contains(tip) || !e.effectCache.ownsCreation(addr, tip) {
				t.Fatal("published projection lacks ownership")
			}

			if _, ok := e.effectCache.Get(tip); !ok {
				t.Fatal("bind on subscribed noncanonical key was reclaimed")
			}

			e.releaseChainRefs(logicalAddress(key), []Tip{tip}, nil)
			e.reclaimUnreferenced()

			if e.effectCache.EntryCount() != 0 {
				t.Fatal("bind retained ownership for an unsubscribed key")
			}
		})
	}
}

func TestCreationRefs_ConcurrentReacquireAndRelease(t *testing.T) {
	e := newTestEngine(&mockBroadcaster{})
	tip := Tip{1, 10}

	eff := &pb.Effect{IKey: []byte(logicalAddress("a")), Key: []byte("a"), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
		Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte(logicalAddress("a"))}, {Key: []byte(logicalAddress("b"))}},
	}}}
	if err := e.effectCache.PutSizedCache(tip, eff, 10); err != nil {
		t.Fatalf("PutSizedCache: %v", err)
	}

	if !e.effectCache.Incref(tip) {
		t.Fatal("failed to pin shared vertex")
	}

	var wg sync.WaitGroup
	for _, key := range []string{"a", "b"} {
		wg.Go(func() {
			owns := func(k []byte) bool { return string(k) == logicalAddress(key) }
			for range 1000 {
				if err := e.effectCache.put(tip, eff, true, owns); err != nil {
					t.Errorf("put: %v", err)

					return
				}

				if err := e.effectCache.put(tip, eff, true, owns); err != nil {
					t.Errorf("put: %v", err)

					return
				}

				e.effectCache.decrefChainNode(logicalAddress(key), tip)
				e.effectCache.decrefChainNode(logicalAddress(key), tip)
			}
		})
	}

	wg.Wait()
	e.reclaimUnreferenced()

	if _, ok := e.effectCache.Get(tip); !ok {
		t.Fatal("creation releases consumed the independent pin")
	}

	e.effectCache.Decref(tip)
	e.reclaimUnreferenced()

	if e.effectCache.EntryCount() != 0 {
		t.Fatal("repeated ownership changes leaked references")
	}
}

func TestPutSized_PromotesPinnedCacheEntry(t *testing.T) {
	e := newTestEngine(&mockBroadcaster{})
	tip := Tip{1, 10}

	eff := &pb.Effect{IKey: []byte(logicalAddress("a")), Key: []byte("a")}
	if err := e.effectCache.PutSizedCache(tip, eff, 10); err != nil {
		t.Fatalf("PutSizedCache: %v", err)
	}

	if !e.effectCache.Incref(tip) {
		t.Fatal("failed to pin cache entry")
	}

	if err := e.effectCache.PutSized(tip, eff, 10); err != nil {
		t.Fatalf("PutSized: %v", err)
	}
	// duplicate delivery must not add ownership twice
	if err := e.effectCache.PutSized(tip, eff, 10); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	e.effectCache.Decref(tip)
	e.reclaimUnreferenced()

	if _, ok := e.effectCache.Get(tip); !ok {
		t.Fatal("promotion failed while a cache pin was present")
	}

	e.releaseChainRefs(logicalAddress("a"), []Tip{tip}, nil)
	e.reclaimUnreferenced()

	if e.effectCache.EntryCount() != 0 {
		t.Fatal("duplicate delivery leaked a creation reference")
	}
}
