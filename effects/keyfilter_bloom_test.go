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
	"bytes"
	"fmt"
	"sync"
	"testing"
	"unsafe"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// markPeerFiltered gives peer an empty bulk filter, so its absence evidence
// counts.
func markPeerFiltered(e *Engine, peer pb.NodeID) {
	e.cachePeerBulk(peer, &peerBulk{bloom: &BloomChain{}})
}

func TestBloomChainHasNoFalseNegativesAcrossSegments(t *testing.T) {
	var c BloomChain

	const n = 60_000
	for i := range n {
		c.Add(fmt.Sprintf("key-%d", i))
	}

	if segs := len(c.chain()); segs < 3 {
		t.Fatalf("%d keys filled only %d segments", n, segs)
	}

	for i := range n {
		if !c.MaybeContains(fmt.Sprintf("key-%d", i)) {
			t.Fatalf("key-%d lost", i)
		}
	}
}

func TestBloomChainFalsePositivesStayWithinBudget(t *testing.T) {
	var c BloomChain

	for i := range 100_000 {
		c.Add(fmt.Sprintf("present-%d", i))
	}

	// The budgets sum to 1e-4; at 100k keys the model expects about 6e-5,
	// so about 64 of a million absent keys. Allow for the sampling noise in
	// how full each segment got.
	const probes = 1_000_000

	positives := 0

	for i := range probes {
		if c.MaybeContains(fmt.Sprintf("absent-%d", i)) {
			positives++
		}
	}

	if positives > 200 {
		t.Fatalf("%d false positives in %d absent keys (rate %.1e)", positives, probes, float64(positives)/probes)
	}
}

func TestBloomChainAddReportsChange(t *testing.T) {
	var c BloomChain

	if !c.Add("k") {
		t.Fatal("first add reported no change")
	}

	if c.Add("k") {
		t.Fatal("re-adding a key reported a change")
	}
}

// Every addition must be visible to its writer the moment Add returns, and to
// everyone after, while other writers add keys and extend the chain and
// readers query it.
func TestBloomChainConcurrentAdditionsStayVisible(t *testing.T) {
	var c BloomChain

	const writers, perWriter = 8, 10_000

	stop := make(chan struct{})

	var readers sync.WaitGroup
	for r := range 4 {
		readers.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					c.MaybeContains(fmt.Sprintf("r%d-%d", r, i))
				}
			}
		})
	}

	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range perWriter {
				key := fmt.Sprintf("w%d-%d", w, i)
				c.Add(key)

				if !c.MaybeContains(key) {
					t.Errorf("%s not visible after Add returned", key)

					return
				}
			}
		})
	}

	wg.Wait()
	close(stop)
	readers.Wait()

	for w := range writers {
		for i := range perWriter {
			if !c.MaybeContains(fmt.Sprintf("w%d-%d", w, i)) {
				t.Fatalf("w%d-%d lost", w, i)
			}
		}
	}

	if segs := len(c.chain()); segs < 3 {
		t.Fatalf("concurrent additions filled only %d segments", segs)
	}
}

func TestBloomChainRoundTrip(t *testing.T) {
	var c BloomChain

	for i := range 20_000 {
		c.Add(fmt.Sprintf("key-%d", i))
	}

	data := c.marshal()

	decoded, err := unmarshalBloomChain(data)
	if err != nil {
		t.Fatal(err)
	}

	if len(decoded.chain()) != len(c.chain()) {
		t.Fatalf("decoded %d segments of %d", len(decoded.chain()), len(c.chain()))
	}

	for i := range 20_000 {
		if !decoded.MaybeContains(fmt.Sprintf("key-%d", i)) {
			t.Fatalf("key-%d lost in transit", i)
		}
	}

	if !bytes.Equal(decoded.marshal(), data) {
		t.Fatal("re-marshaling a decoded chain changed it")
	}

	empty, err := unmarshalBloomChain((&BloomChain{}).marshal())
	if err != nil || empty.MaybeContains("anything") {
		t.Fatalf("empty chain did not round-trip: %v", err)
	}
}

func TestBloomChainRejectsMalformedInput(t *testing.T) {
	var c BloomChain
	c.Add("k")
	good := c.marshal()

	for name, data := range map[string][]byte{
		"empty":          nil,
		"format":         append([]byte{bloomChainFormat + 1}, good[1:]...),
		"truncated":      good[:len(good)-1],
		"trailing":       append(bytes.Clone(good), 0),
		"segment count":  {bloomChainFormat, 2},
		"too many":       {bloomChainFormat, byte(bloomMaxSegments + 1)},
		"count overflow": {bloomChainFormat, 255},
	} {
		if _, err := unmarshalBloomChain(data); err == nil {
			t.Errorf("%s: accepted malformed input", name)
		}
	}
}

func TestBloomSegmentsStartOnCacheLines(t *testing.T) {
	for i := range 4 {
		s := newBloomSegment(i)
		if addr := uintptr(unsafe.Pointer(unsafe.SliceData(s.words))); addr%64 != 0 {
			t.Fatalf("segment %d lanes start at %#x", i, addr)
		}

		if uint64(len(s.words)) != s.blocks*bloomLanes {
			t.Fatalf("segment %d has %d lanes for %d blocks", i, len(s.words), s.blocks)
		}
	}
}

func TestOwnFilterVersionAdvancesOnlyOnChange(t *testing.T) {
	e := newTestEngine(nil)

	e.ownFilterAdd(logicalAddress("a"))
	first, v1 := e.OwnBloomFilterSnapshot()

	again, v2 := e.OwnBloomFilterSnapshot()
	if v2 != v1 || !bytes.Equal(first, again) {
		t.Fatal("an unchanged filter advanced its version")
	}

	e.ownFilterAdd(logicalAddress("a"))

	if _, v := e.OwnBloomFilterSnapshot(); v != v1 {
		t.Fatal("re-adding a key advanced the version")
	}

	e.ownFilterAdd(logicalAddress("b"))

	data, v3 := e.OwnBloomFilterSnapshot()
	if v3 <= v1 {
		t.Fatal("a new key did not advance the version")
	}

	decoded, err := unmarshalBloomChain(data)
	if err != nil {
		t.Fatal(err)
	}

	for _, k := range []string{"a", "b"} {
		if !decoded.MaybeContains(wireKey(logicalAddress(k))) {
			t.Fatalf("snapshot lacks %q", k)
		}
	}

	// Both formats share the version while the cuckoo filter is kept.
	if _, cv := e.OwnKeyFilterSnapshot(); cv != v3 {
		t.Fatalf("cuckoo snapshot at version %d, bloom at %d", cv, v3)
	}
}

// Until every member runs keyFilterBloomVersion the node keeps its keys in a
// CuckooChain too; then it drops it for good, and the BloomChain still holds
// every key.
func TestOwnCuckooRetiredOnceEveryMemberIsCurrent(t *testing.T) {
	bc := &versionBroadcaster{}
	e := newTestEngine(bc)

	e.ownFilterAdd(logicalAddress("before"))
	e.ClusterVersionsChanged()

	if data, _ := e.OwnKeyFilterSnapshot(); data == nil {
		t.Fatal("dropped the cuckoo filter while a member's version is unknown")
	}

	bc.minimum = "1.7.9"

	e.ClusterVersionsChanged()

	data, ver := e.OwnKeyFilterSnapshot()
	if data == nil {
		t.Fatal("dropped the cuckoo filter while a member is older")
	}

	var chain CuckooChain
	if err := chain.UnmarshalBinary(data); err != nil || !chain.MaybeContains(wireKey(logicalAddress("before"))) || ver == 0 {
		t.Fatalf("cuckoo filter lacks a key: %v", err)
	}

	bc.minimum = keyFilterBloomVersion

	e.ClusterVersionsChanged()

	if data, ver := e.OwnKeyFilterSnapshot(); data != nil || ver != 0 {
		t.Fatal("kept the cuckoo filter once every member is current")
	}

	e.ownFilterAdd(logicalAddress("after"))

	if n := e.ownCuckoo.residentBytes(); n != 0 {
		t.Fatalf("retired cuckoo filter still holds %d bytes", n)
	}

	bloom, _ := e.OwnBloomFilterSnapshot()

	decoded, err := unmarshalBloomChain(bloom)
	if err != nil {
		t.Fatal(err)
	}

	for _, k := range []string{"before", "after"} {
		if !decoded.MaybeContains(wireKey(logicalAddress(k))) {
			t.Fatalf("bloom filter lacks %q", k)
		}
	}

	// It stays retired: a later, older member cannot bring it back.
	bc.minimum = "1.7.9"

	e.ClusterVersionsChanged()

	if data, _ := e.OwnKeyFilterSnapshot(); data != nil {
		t.Fatal("rebuilt a cuckoo filter that cannot hold the earlier keys")
	}
}

// A peer in compatibility mode sends both formats at one version; the Bloom
// filter wins whichever arrives first, and only a newer version replaces it.
func TestPeerBloomFilterSupersedesCuckooAtSameVersion(t *testing.T) {
	peer := newTestEngine(nil)
	for _, k := range []string{"alpha", "beta"} {
		peer.ownFilterAdd(logicalAddress(k))
	}

	bloom, ver := peer.OwnBloomFilterSnapshot()
	cuckoo, cver := peer.OwnKeyFilterSnapshot()

	if cver != ver {
		t.Fatalf("formats at versions %d and %d", cver, ver)
	}

	local := newTestEngine(nil)
	local.NotePeerConnected(2)

	bulk := func() *peerBulk { return local.peerFilters.Load().find(2).bulk.Load() }

	local.CachePeerFilter(2, cuckoo, ver)

	if b := bulk(); b == nil || b.cuckoo == nil {
		t.Fatal("cuckoo bulk not applied")
	}

	local.CachePeerBloomFilter(2, bloom, ver)

	if b := bulk(); b.bloom == nil {
		t.Fatal("bloom filter did not replace the same version's cuckoo filter")
	}

	local.CachePeerFilter(2, cuckoo, ver)

	if b := bulk(); b.bloom == nil {
		t.Fatal("same-version cuckoo filter replaced the bloom filter")
	}

	for _, k := range []string{"alpha", "beta"} {
		if !local.clusterMaybeHasKey(logicalAddress(k)) {
			t.Fatalf("peer key %q not visible", k)
		}
	}

	if local.clusterMaybeHasKey(logicalAddress("never-written")) {
		t.Fatal("unexpected false positive for a never-written key")
	}

	local.CachePeerBloomFilter(2, bloom, ver-1)

	if b := bulk(); b.ver != ver {
		t.Fatal("an older bloom filter replaced a newer one")
	}

	peer.ownFilterAdd(logicalAddress("gamma"))
	newer, nver := peer.OwnKeyFilterSnapshot()
	local.CachePeerFilter(2, newer, nver)

	if b := bulk(); b.cuckoo == nil || b.ver != nver {
		t.Fatal("a newer cuckoo filter did not replace an older bloom filter")
	}

	if !local.clusterMaybeHasKey(logicalAddress("gamma")) {
		t.Fatal("newer bulk's key not visible")
	}
}

func TestPeerFilterAddWithoutLocks(t *testing.T) {
	e := newTestEngine(nil)

	var wg sync.WaitGroup

	for p := range 4 {
		peer := pb.NodeID(10 + p)
		markPeerFiltered(e, peer)

		wg.Go(func() {
			for i := range 5_000 {
				e.peerFilterAdd(peer, logicalAddress(fmt.Sprintf("p%d-%d", p, i)))
			}
		})
	}

	wg.Go(func() {
		for i := range 20_000 {
			e.clusterMaybeHasKey(logicalAddress(fmt.Sprintf("q-%d", i)))
		}
	})
	wg.Wait()

	for p := range 4 {
		for i := range 5_000 {
			if !e.clusterMaybeHasKey(logicalAddress(fmt.Sprintf("p%d-%d", p, i))) {
				t.Fatalf("p%d-%d lost", p, i)
			}
		}
	}
}

func BenchmarkPeerFilterAddKnownKey(b *testing.B) {
	e := newTestEngine(nil)
	markPeerFiltered(e, 7)

	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = logicalAddress(fmt.Sprintf("known-%d", i))
		e.peerFilterAdd(7, keys[i])
	}

	b.RunParallel(func(it *testing.PB) {
		for i := 0; it.Next(); i++ {
			e.peerFilterAdd(7, keys[i&1023])
		}
	})
}

func BenchmarkClusterMaybeHasKeyAbsent(b *testing.B) {
	e := newTestEngine(nil)
	for p := range pb.NodeID(3) {
		markPeerFiltered(e, 10+p)

		for i := range 100_000 {
			e.peerFilterAdd(10+p, logicalAddress(fmt.Sprintf("p%d-%d", p, i)))
		}
	}

	b.RunParallel(func(it *testing.PB) {
		for it.Next() {
			e.clusterMaybeHasKey(logicalAddress("absent"))
		}
	})
}
