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

func (p *discoveryReplyPeer) ReplicateTo(n *pb.OffsetNotify, _ []byte, _ pb.NodeID) ([]*pb.NackNotify, error) {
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

			return []*pb.NackNotify{{Conflicting: n.GetOrigin(), Key: n.GetKey()}}, nil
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

			return []*pb.NackNotify{{Conflicting: n.GetOrigin(), Key: n.GetKey()}}, nil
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
			return []*pb.NackNotify{{Conflicting: n.GetOrigin(), Key: []byte("leaf-b")}}, nil
		case 3:
			return []*pb.NackNotify{{Conflicting: toPbRef(Tip{7, 42}), Key: n.GetKey()}}, nil
		default:
			return []*pb.NackNotify{{Conflicting: n.GetOrigin(), Key: n.GetKey()}}, nil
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
	e := newTestEngine(nil)
	preSubscribe(e, "leaf-a", "leaf-b")

	origin, tip := e.nextOffset(), Tip{7, 1}
	if err := e.effectCache.Put(tip, residentScalarSet("leaf-a", "a")); err != nil {
		t.Fatal(err)
	}

	bc := &bootstrapCollector{key: logicalAddress("leaf-b")}
	e.pendingBootstraps.Store(origin, bc)

	reply := e.buildSubscriptionNack(logicalAddress("leaf-a"), toPbRef(origin), []Tip{tip})
	if err := e.HandlePeerNack(7, reply); err == nil {
		t.Fatal("accepted another leaf's discovery response")
	}

	if e.index.ContainsInternal(bc.key).Contains(tip) {
		t.Fatal("another leaf's tip reached the collector or frontier")
	}
}

func TestNackBatchKeepsKeysAndRicherDetails(t *testing.T) {
	e := newTestEngine(nil)
	ref := toPbRef(Tip{7, 1})
	first := &pb.NackNotify{Key: []byte("a"), TipDetails: []*pb.NackTipDetail{{Ref: ref}}}
	rich := &pb.NackNotify{Key: []byte("a"), TipDetails: []*pb.NackTipDetail{{Ref: ref, IsBind: true, Deps: toPbRefs([]Tip{{7, 2}})}}}
	other := &pb.NackNotify{Key: []byte("b"), TipDetails: rich.GetTipDetails()}
	before := proto.Clone(first)

	groups := e.groupNacks([]*pb.NackNotify{first, rich, rich, first, other})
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

func (b *batchReplyBroadcaster) ReplicateMarshalled(n *pb.OffsetNotify, _ []byte, target pb.NodeID) ([]*pb.NackNotify, error) {
	return b.reply(n, target)
}

func (b *batchReplyBroadcaster) FetchFromAny(ref *pb.EffectRef, _ FetchHint) ([]byte, error) {
	return b.fetch(ref)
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

		nack := &pb.NackNotify{Key: []byte("k"), Conflicting: n.GetOrigin(), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, 1}), IsData: true}}}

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

	if err := e.HandleNack(&pb.NackNotify{Key: []byte("k"), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, 2})}}}); err != nil {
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
		nack := &pb.NackNotify{Key: []byte("k"), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, 2})}}}

		nacks := make([]*pb.NackNotify, copies)
		for i := range nacks {
			nacks[i] = nack
		}

		_, _ = e.receiveFrontiers(advertisedFrontiers(e.groupNacks(nacks)))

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
	eff, _ := e.effectCache.Get(bind)
	ptxn := &pendingTxn{txnID: "local", forkChoiceHash: []byte{0}, keys: []pendingTxnKey{{key: logicalAddress("k")}}}

	nacks := make([]*pb.NackNotify, 0, 5)

	for range 4 {
		wrapper := log.putEffect(&pb.Effect{Key: []byte("k"), Deps: toPbRefs([]Tip{bind}), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}})
		wrapperEff, _ := e.effectCache.Get(wrapper)
		nacks = append(nacks, &pb.NackNotify{Key: []byte("k"), TipDetails: []*pb.NackTipDetail{nackTipDetail(wrapper, wrapperEff)}})
	}

	nacks = append(nacks, &pb.NackNotify{Key: []byte("k"), TipDetails: []*pb.NackTipDetail{nackTipDetail(bind, eff)}})
	groups := e.groupNacks(nacks)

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
	eff, _ := e.effectCache.Get(bind)
	nack := &pb.NackNotify{Key: []byte("k"), TipDetails: []*pb.NackTipDetail{nackTipDetail(bind, eff)}}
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

func (b *keyedNackBroadcaster) FetchFromAny(ref *pb.EffectRef, _ FetchHint) ([]byte, error) {
	b.t.Fatalf("unkeyed fetch of %v", r(ref))

	return nil, ErrEffectNotFound
}

func (b *keyedNackBroadcaster) FetchFromAnyForKey(key string, ref *pb.EffectRef, _ FetchHint) ([]byte, error) {
	if key != logicalAddress("k") {
		b.t.Fatalf("wrong key hint %q", key)
	}

	tip := r(ref)

	b.loads = append(b.loads, tip)
	switch tip {
	case Tip{7, 3}:
		return wireEffect(frontierEffect(3, 2)), nil
	case Tip{7, 2}:
		s := frontierEffect(2, 1)
		s.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}

		return wireEffect(s), nil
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
		Key:         []byte("k"),
		TipDetails:  []*pb.NackTipDetail{{Ref: toPbRef(Tip{7, 3}), IsData: true}},
		CausalChain: toPbRefs([]Tip{{7, 3}, {7, 2}, {7, 1}}), // older sender
	}
	for range 2 {
		if err := e.HandleNack(nack); err != nil {
			t.Fatal(err)
		}

		requireFrontier(t, e, Tip{7, 3})
	}
	// The first delivery collects through state to an exhausted dependency.
	// The second reaches an explored vertex and does not reopen the gap.
	if want := []Tip{{7, 3}, {7, 2}, {7, 1}}; !slices.Equal(b.loads, want) {
		t.Fatalf("loads %v, want %v", b.loads, want)
	}
}
