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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

type discoveryReplyPeer struct {
	*mockBroadcaster

	version atomic.Uint64
	probe   func(*pb.OffsetNotify) ([]*pb.NackNotify, error)
}

func (*discoveryReplyPeer) GetRTT(pb.NodeID) time.Duration { return time.Millisecond }
func (*discoveryReplyPeer) DeclaredDead(pb.NodeID) bool    { return false }
func (p *discoveryReplyPeer) RecoveryVersion() uint64      { return p.version.Load() }
func (p *discoveryReplyPeer) RecoveredSince(since uint64) []pb.NodeID {
	if since >= p.version.Load() {
		return nil
	}

	return slices.Clone(p.peerIDs)
}

func (p *discoveryReplyPeer) ReplicateTo(n *pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	return p.probe(n)
}

func newDiscoveryReader(t *testing.T, probe func(*pb.OffsetNotify) ([]*pb.NackNotify, error)) (*Engine, *discoveryReplyPeer) {
	t.Helper()

	e := NewEngine(EngineConfig{})

	t.Cleanup(func() { closeTestEngine(t, e) })

	for _, key := range []string{"leaf-a", "leaf-b"} {
		if err := e.Subscribe(key); err != nil {
			t.Fatal(err)
		}
	}

	p := &discoveryReplyPeer{mockBroadcaster: &mockBroadcaster{peerIDs: []pb.NodeID{7}}, probe: probe}
	e.SetBroadcaster(p)
	e.SetRTTProvider(p)
	p.version.Add(1)

	return e, p
}

func TestDiscoveryDistinctProbeOrigins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var origins []Tip

		e, _ := newDiscoveryReader(t, func(n *pb.OffsetNotify) ([]*pb.NackNotify, error) {
			origins = append(origins, r(n.GetOrigin()))

			return []*pb.NackNotify{{Conflicting: n.GetOrigin(), Key: []byte(logicalAddress(string(n.GetKey())))}}, nil
		})

		for _, key := range []string{"leaf-a", "leaf-b"} {
			if _, _, _, err := e.GetSnapshot(key); err != nil {
				t.Fatal(err)
			}
		}

		if len(origins) != 2 || origins[0] == origins[1] {
			t.Fatalf("consecutive discovery probes at the same instant: %v", origins)
		}
	})
}

func TestDiscoverySharesWorkWithoutCoveringALaterReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var probes atomic.Int32

		release := make(chan struct{})
		e, peer := newDiscoveryReader(t, func(n *pb.OffsetNotify) ([]*pb.NackNotify, error) {
			if string(n.GetKey()) == "leaf-a" && probes.Add(1) == 1 {
				<-release
			}

			return []*pb.NackNotify{{Conflicting: n.GetOrigin(), Key: []byte(logicalAddress(string(n.GetKey())))}}, nil
		})
		read := func() {
			if _, _, _, err := e.GetSnapshot("leaf-a"); err != nil {
				t.Error(err)
			}
		}

		for range 16 {
			go read()
		}

		synctest.Wait()

		if _, _, _, err := e.GetSnapshot("leaf-b"); err != nil {
			t.Fatal(err)
		}

		// A new reader arrives after the peer dropped out and returned
		// again. The delayed answer covers only the first interruption.
		peer.version.Add(1)

		go read()

		synctest.Wait()

		if got := probes.Load(); got != 1 {
			t.Errorf("same-key readers started %d concurrent probes", got)
		}

		close(release)
		synctest.Wait()

		if got := probes.Load(); got != 2 {
			t.Fatalf("second return did not get its own evidence: %d probes", got)
		}

		read()

		if got := probes.Load(); got != 2 {
			t.Fatalf("warm read started another probe: %d", got)
		}
	})
}

func TestDiscoveryRequiresMatchingFrontier(t *testing.T) {
	var calls int

	e, _ := newDiscoveryReader(t, func(n *pb.OffsetNotify) ([]*pb.NackNotify, error) {
		calls++
		switch calls {
		case 1:
			return nil, nil
		case 2:
			return []*pb.NackNotify{{Conflicting: n.GetOrigin(), Key: []byte(logicalAddress("leaf-b"))}}, nil
		case 3:
			return []*pb.NackNotify{{Conflicting: toPbRef(Tip{7, 42}), Key: []byte(logicalAddress(string(n.GetKey())))}}, nil
		default:
			return []*pb.NackNotify{{Conflicting: n.GetOrigin(), Key: []byte(logicalAddress(string(n.GetKey())))}}, nil
		}
	})

	for range 3 {
		if _, _, _, err := e.GetSnapshot("leaf-a"); !errors.Is(err, ErrBootstrapIncomplete) {
			t.Fatalf("unmatched response completed discovery: %v", err)
		}
	}

	for range 2 {
		if _, _, _, err := e.GetSnapshot("leaf-a"); err != nil {
			t.Fatal(err)
		}
	}

	if calls != 4 {
		t.Fatalf("matching empty frontier should cover the return: %d calls", calls)
	}
}

func TestDiscoveryNackCannotCrossKeys(t *testing.T) {
	tip := Tip{7, 1}

	e, _ := newDiscoveryReader(t, func(n *pb.OffsetNotify) ([]*pb.NackNotify, error) {
		return []*pb.NackNotify{{Key: []byte(logicalAddress("leaf-a")), Conflicting: n.GetOrigin(), Tips: toPbRefs([]Tip{tip})}}, nil
	})
	if err := e.putFixture(tip, residentScalarSet("leaf-a", "a")); err != nil {
		t.Fatal(err)
	}

	if _, _, _, err := e.GetSnapshot("leaf-b"); !errors.Is(err, ErrBootstrapIncomplete) {
		t.Fatalf("mismatched discovery reply: %v", err)
	}

	if e.index.Contains("leaf-b").Contains(tip) {
		t.Fatal("another leaf's tip reached the frontier")
	}
}

type discoverySources struct {
	selectiveBroadcaster

	unavailable pb.NodeID
}

func (s *discoverySources) ReplicateTo(n *pb.OffsetNotify, peer pb.NodeID) ([]*pb.NackNotify, error) {
	if peer == s.unavailable {
		return nil, errors.New("source disconnected")
	}

	return []*pb.NackNotify{{
		Key: []byte(logicalAddress(string(n.GetKey()))), Conflicting: n.GetOrigin(), Tips: s.nackTips,
	}}, nil
}

func TestDiscoveryClosesAvailableHistory(t *testing.T) {
	const key = "leaf-a"

	tip, data := makeReachableEffect(t, key, 12)
	missing := Tip{7, 11}

	for _, tt := range []struct {
		name       string
		peers      []pb.NodeID
		candidates []Tip
		dependency bool
	}{
		{"one source disappears", []pb.NodeID{7, 8}, []Tip{tip}, false},
		{"unavailable candidate", []pb.NodeID{7}, []Tip{tip, missing}, false},
		{"unavailable dependency", []pb.NodeID{7}, []Tip{tip}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e, peers := newDiscoveryReader(t, nil)
			peers.peerIDs = tt.peers

			body := data
			if tt.dependency {
				eff, err := parseWireEffect(data)
				if err != nil {
					t.Fatal(err)
				}

				eff.Deps = toPbRefs([]Tip{missing})
				body = wireEffect(eff)
			}

			sources := &discoverySources{unavailable: 8}
			sources.nackTips = toPbRefs(tt.candidates)
			sources.fetchable = map[Tip][]byte{tip: body}
			e.SetBroadcaster(sources)

			value, _, _, err := e.GetSnapshot(key)

			frontier := e.index.Contains(key)
			if tt.dependency {
				if !errors.Is(err, ErrEffectNotFound) || frontier.Contains(tip) {
					t.Fatalf("missing dependency: frontier=%v err=%v", frontier.Tips(), err)
				}

				return
			}

			if err != nil || string(value.GetScalar().GetRaw()) != "v" || !frontier.Contains(tip) || frontier.Contains(missing) {
				t.Fatalf("value=%v frontier=%v err=%v", value, frontier.Tips(), err)
			}
		})
	}
}

func TestDiscoveryLostReplyPreservesHistoryAndAllowsRetry(t *testing.T) {
	const key = "leaf-a"

	e, peers := newDiscoveryReader(t, nil)
	tip, data := makeReachableEffect(t, key, 12)
	sources := &discoverySources{}
	sources.nackTips = toPbRefs([]Tip{tip})
	sources.fetchable = map[Tip][]byte{tip: data}
	e.SetBroadcaster(sources)

	read := func() {
		t.Helper()

		value, _, _, err := e.GetSnapshot(key)
		if err != nil || string(value.GetScalar().GetRaw()) != "v" {
			t.Fatalf("value=%v err=%v", value, err)
		}
	}
	read()

	peers.version.Add(1)

	sources.unavailable = 7

	read()

	if err := e.RefreshSubscription(key, peers.peerIDs); !errors.Is(err, ErrBootstrapIncomplete) {
		t.Fatalf("explicit refresh without a reply: %v", err)
	}

	// The failed probe did not cover this interruption. The next access
	// can learn new history even before another connection event.
	sources.unavailable = 0
	next, body := makeReachableEffect(t, key, 13)
	sources.nackTips = toPbRefs([]Tip{next})

	sources.fetchable[next] = body
	if _, _, _, err := e.GetSnapshot(key); err != nil || !e.index.Contains(key).Contains(next) {
		t.Fatalf("retry: frontier=%v err=%v", e.index.Contains(key).Tips(), err)
	}
}

func TestNackBatchKeepsKeysAndRicherDetails(t *testing.T) {
	ref := toPbRef(Tip{7, 1})
	first := &pb.NackNotify{Key: []byte(logicalAddress("a")), TipDetails: []*pb.NackTipDetail{{Ref: ref}}}
	rich := &pb.NackNotify{Key: []byte(logicalAddress("a")), TipDetails: []*pb.NackTipDetail{{Ref: ref, IsBind: true, Deps: toPbRefs([]Tip{{7, 2}})}}}
	other := &pb.NackNotify{Key: []byte(logicalAddress("b")), TipDetails: rich.GetTipDetails()}
	before := proto.Clone(first)

	groups := groupNacks([]*pb.NackNotify{first, rich, rich, first, other})
	if len(groups) != 2 || groups[0].key != logicalAddress("a") || groups[1].key != logicalAddress("b") {
		t.Fatalf("key projections were merged: %v", groups)
	}

	if len(groups[0].details) != 1 || !groups[0].details[0].GetIsBind() || len(groups[0].details[0].GetDeps()) == 0 {
		t.Fatalf("richer duplicate details were lost: %v", groups[0].details)
	}

	if !proto.Equal(first, before) {
		t.Fatal("batching mutated a caller's response")
	}
}

type batchReplyBroadcaster struct {
	mockBroadcaster

	reply func(*pb.OffsetNotify, pb.NodeID) ([]*pb.NackNotify, error)
	fetch func(*pb.EffectRef) ([]byte, error)
}

func (b *batchReplyBroadcaster) ReplicateTransaction(body []byte, _ []*pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error) {
	n, decodeErr := decodeTestBind(body)
	if decodeErr != nil {
		return nil, decodeErr
	}

	return b.reply(n, target)
}

func (b *batchReplyBroadcaster) FetchAncestryForKey(_ string, ref *pb.EffectRef, _ ...Tip) (map[Tip][]byte, error) {
	data, err := b.fetch(ref)

	return map[Tip][]byte{r(ref): data}, err
}

func TestFlushTxDefersNackIngestionUntilFanoutCompletes(t *testing.T) {
	e := newTxnTestEngine(nil)
	preSubscribe(e, "k")

	seed := e.NewContext()
	if err := seed.Emit(scalarSet("k", "base")); err != nil {
		t.Fatal(err)
	}

	if err := seed.Flush(); err != nil {
		t.Fatal(err)
	}

	for _, peer := range []pb.NodeID{99, 100} {
		e.addPeerSubscriber(logicalAddress("k"), peer)
	}

	var fetches atomic.Int32

	received, release := make(chan struct{}), make(chan struct{})
	b := &batchReplyBroadcaster{peerIDs: []pb.NodeID{99, 100}, allRegionPeersReachable: true}
	b.fetch = func(ref *pb.EffectRef) ([]byte, error) {
		fetches.Add(1)

		return wireEffect(frontierEffect(ref.GetOffset())), nil
	}
	b.reply = func(n *pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error) {
		if target == 100 {
			<-release

			return nil, nil
		}

		nack := &pb.NackNotify{Key: []byte(logicalAddress("k")), Conflicting: n.GetOrigin(), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, 1}), IsData: true}}}

		close(received)

		return []*pb.NackNotify{nack, nack}, nil
	}
	e.broadcaster = b
	c := e.NewContext()
	c.BeginTx()

	if err := c.Emit(scalarSet("k", "local")); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	go func() { result <- c.Flush() }()

	select {
	case <-received:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("first peer did not reply")
	}

	if got := fetches.Load(); got != 0 {
		t.Errorf("ingested history before the final peer replied: %d fetches", got)
	}

	close(release)

	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("commit did not finish")
	}

	if got := fetches.Load(); got != 1 {
		t.Fatalf("duplicate tracked replies caused %d fetches, want 1", got)
	}

	if err := e.HandleNack(&pb.NackNotify{Key: []byte(logicalAddress("k")), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, 2})}}}); err != nil {
		t.Fatal(err)
	}

	if got := fetches.Load(); got != 2 {
		t.Fatalf("discovery reply was not ingested: %d fetches", got)
	}
}

func TestNackBatchDoesNotRepeatMissingAncestry(t *testing.T) {
	counts := make([]int, 0, 2)

	for _, copies := range []int{1, 4} {
		e := newSnapshotEngine(nil)
		preSubscribe(e, "k")

		calls := 0
		b := &batchReplyBroadcaster{}
		b.fetch = func(ref *pb.EffectRef) ([]byte, error) {
			calls++

			if ref.GetOffset() == 2 {
				return wireEffect(frontierEffect(2, 1)), nil
			}

			return nil, ErrEffectNotFound
		}
		e.broadcaster = b
		nack := &pb.NackNotify{Key: []byte(logicalAddress("k")), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, 2})}}}

		nacks := make([]*pb.NackNotify, copies)
		for i := range nacks {
			nacks[i] = nack
		}

		_, _ = e.receiveFrontiers(advertisedFrontiers(groupNacks(nacks)))

		counts = append(counts, calls)

		if !e.index.Contains("k").Contains(Tip{7, 2}) {
			t.Fatal("missing ancestry erased the advertised frontier")
		}
	}

	if counts[0] == 0 || counts[0] != counts[1] {
		t.Fatalf("duplicate NACKs repeated missing-ancestry work: %v", counts)
	}
}

func TestNackCandidatesDeduplicateAcrossPeerWrappers(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	bind := closureBind(log, "competitor", 2, []string{"k"}, nil)
	eff, _ := e.residentEffect(bind)
	ptxn := &pendingTxn{txnID: "local", forkChoiceHash: []byte{0}, keys: []pendingTxnKey{{key: logicalAddress("k")}}}

	nacks := make([]*pb.NackNotify, 0, 5)

	for range 4 {
		wrapper := log.putEffect(&pb.Effect{Key: []byte("k"), Deps: toPbRefs([]Tip{bind}), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}})
		wrapperEff, _ := e.residentEffect(wrapper)
		nacks = append(nacks, &pb.NackNotify{Key: []byte(logicalAddress("k")), TipDetails: []*pb.NackTipDetail{nackCandidateDetail(wrapper, wrapperEff)}})
	}

	nacks = append(nacks, &pb.NackNotify{Key: []byte(logicalAddress("k")), TipDetails: []*pb.NackTipDetail{nackCandidateDetail(bind, eff)}})
	groups := groupNacks(nacks)

	candidates, _, err := e.nackCandidates(ptxn, groups[0].key, groups[0].details)
	if err != nil || len(candidates) != 1 || r(candidates[0].GetRef()) != bind {
		t.Fatalf("duplicate candidates: %v, error=%v", candidates, err)
	}

	for _, responses := range [][]*pb.NackNotify{nacks[:4], nacks, slices.Concat(nacks, nacks)} {
		defeated, err := e.evaluateNacks(ptxn, responses)
		if err != nil || len(defeated) != 1 || defeated["competitor"] != bind {
			t.Fatalf("duplicate responses changed evaluation: %v, %v", defeated, err)
		}
	}
}

func TestNackBatchDoesNotTurnMissingPriorityEvidenceIntoAbort(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	bind := closureBind(log, "competitor", 1, []string{"k"}, nil)
	eff, _ := e.residentEffect(bind)
	nack := &pb.NackNotify{Key: []byte(logicalAddress("k")), TipDetails: []*pb.NackTipDetail{nackCandidateDetail(bind, eff)}}
	// Extending the actual advertised hash gives us strictly lower priority.
	ptxn := &pendingTxn{txnID: "local", forkChoiceHash: append(slices.Clone(nack.GetTipDetails()[0].GetBindForkChoiceHash()), 0), keys: []pendingTxnKey{{key: logicalAddress("k")}}}
	if _, err := e.evaluateNacks(ptxn, []*pb.NackNotify{nack, nack, nack, nack}); !errors.Is(err, ErrTxnAmbiguous) {
		t.Fatalf("unresolved higher-priority bind = %v, want ambiguous", err)
	}
}

type keyedNackBroadcaster struct {
	mockBroadcaster

	t     *testing.T
	loads []Tip
}

func (b *keyedNackBroadcaster) FetchAncestryForKey(key string, ref *pb.EffectRef, _ ...Tip) (map[Tip][]byte, error) {
	if key != logicalAddress("k") {
		b.t.Fatalf("wrong key hint %q", key)
	}

	tip := r(ref)

	b.loads = append(b.loads, tip)
	switch tip {
	case Tip{7, 3}:
		return map[Tip][]byte{r(ref): wireEffect(frontierEffect(3, 2))}, nil
	case Tip{7, 2}:
		s := frontierEffect(2, 1)
		s.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}

		return map[Tip][]byte{r(ref): wireEffect(s)}, nil
	default:
		return nil, ErrEffectNotFound
	}
}

func TestNackCollectsAvailableHistoryOnce(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")

	b := &keyedNackBroadcaster{t: t}
	e.broadcaster = b

	nack := &pb.NackNotify{
		Key:        []byte(logicalAddress("k")),
		TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, 3}), IsData: true}},
	}
	for range 2 {
		if err := e.HandleNack(nack); err != nil {
			t.Fatal(err)
		}

		requireFrontier(t, e, Tip{7, 3})
	}
	// The exhausted dependency gets one stream attempt and one single-record fallback.
	// The second reaches an explored vertex and does not reopen the gap.
	if want := []Tip{{7, 3}, {7, 2}, {7, 1}, {7, 1}}; !slices.Equal(b.loads, want) {
		t.Fatalf("loads %v, want %v", b.loads, want)
	}
}
