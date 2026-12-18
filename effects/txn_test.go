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
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func tTs(nanos int64) *timestamppb.Timestamp {
	return timestamppb.New(time.Unix(0, nanos))
}

// testIsRealConflict is a shim for tests that predate the
// Engine-method signature. It spins up a minimal Engine so
// isRealConflict's predicate-refinement path can no-op out (it
// requires ptxn.txnID + a fetchable competing effect, neither of
// which these structural tests set up). When those two preconditions
// are absent, predicate refinement is bypassed and the test's
// shared-base + tie-break expectations match the pre-refinement
// behaviour.
func testIsRealConflict(t *testing.T, ptxn *pendingTxn, detail *pb.NackTipDetail) bool {
	t.Helper()

	e := &Engine{}

	return e.isRealConflict(ptxn, logicalAddress("k"), detail)
}

func newTestPendingTxn(keys ...pendingTxnKey) *pendingTxn {
	txnHLC := time.Unix(0, 100)

	return &pendingTxn{
		txnHLC:         txnHLC,
		originNode:     1,
		forkChoiceHash: ComputeForkChoiceHash(1, timestamppb.New(txnHLC)),
		bindOffset:     Tip{1, 9999},
		keys:           keys,
		done:           make(chan struct{}),
	}
}

func TestIsRealConflict_MetaEffect_NotConflict(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:        logicalAddress("k"),
		newTip:     Tip{1, 500},
		collection: pb.CollectionKind_SCALAR,
	})

	detail := &pb.NackTipDetail{
		Ref:             &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:             tTs(110),
		IsData:          false,
		IsBind:          false,
		IsTransactional: false,
	}

	if testIsRealConflict(t, ptxn, detail) {
		t.Fatal("MetaEffect should not be a real conflict")
	}
}

func TestIsRealConflict_NonTxSameElementID_NotConflict(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:        logicalAddress("k"),
		newTip:     Tip{1, 500},
		collection: pb.CollectionKind_KEYED,
		elementIDs: [][]byte{[]byte("field1")},
	})

	detail := &pb.NackTipDetail{
		Ref:        &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:        tTs(110),
		IsData:     true,
		Collection: pb.CollectionKind_KEYED,
		ElementId:  []byte("field1"),
	}

	if testIsRealConflict(t, ptxn, detail) {
		t.Fatal("non-transactional writes do not defeat a published bind, even on the same element")
	}
}

func TestIsRealConflict_DifferentElementID_NotConflict(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:        logicalAddress("k"),
		newTip:     Tip{1, 500},
		collection: pb.CollectionKind_KEYED,
		elementIDs: [][]byte{[]byte("field1")},
	})

	detail := &pb.NackTipDetail{
		Ref:        &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:        tTs(110),
		IsData:     true,
		Collection: pb.CollectionKind_KEYED,
		ElementId:  []byte("field2"),
	}

	if testIsRealConflict(t, ptxn, detail) {
		t.Fatal("different element ID should not be a real conflict")
	}
}

func TestIsRealConflict_NoopKey_NonTxWriteNotConflict(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:        logicalAddress("k"),
		newTip:     Tip{1, 500},
		readOnly:   true,
		collection: pb.CollectionKind_SCALAR,
	})

	detail := &pb.NackTipDetail{
		Ref:        &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:        tTs(110),
		IsData:     true,
		Collection: pb.CollectionKind_SCALAR,
	}

	if testIsRealConflict(t, ptxn, detail) {
		t.Fatal("a non-transactional write to a read key does not defeat a published bind")
	}
}

func TestIsRealConflict_NonTxDependsOnUnboundEffect_NotConflict(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:        logicalAddress("k"),
		newTip:     Tip{1, 500},
		collection: pb.CollectionKind_SCALAR,
	})

	// Observing a pre-bind effect does not observe our commit, but an ordinary
	// write still cannot establish a transaction loss after bind publication.
	detail := &pb.NackTipDetail{
		Ref:        &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:        tTs(110),
		IsData:     true,
		Collection: pb.CollectionKind_SCALAR,
		Deps:       []*pb.EffectRef{{NodeId: 1, Offset: 500}}, // depends on our newTip
	}

	if testIsRealConflict(t, ptxn, detail) {
		t.Fatal("non-transactional ancestry through a pre-bind tip must not cause an abort")
	}
}

// A NACK carrying a competing bind from another txn is resolved by
// ForkChoiceHash, the same arbiter reconstruct uses. We abort iff their
// hash is lower than ours; otherwise we win and continue.
func TestIsRealConflict_CompetingBind_TheirHashLower_WeAbort(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:          logicalAddress("k"),
		newTip:       Tip{1, 500},
		consumedTips: []Tip{{1, 300}},
		collection:   pb.CollectionKind_SCALAR,
	})
	// Find a (nodeID, hlc) pair whose hash sorts below ours.
	theirNode := pb.NodeID(2)

	theirHash := ComputeForkChoiceHash(theirNode, tTs(100))
	for !ForkChoiceLess(theirHash, ptxn.forkChoiceHash) {
		theirNode++
		theirHash = ComputeForkChoiceHash(theirNode, tTs(100))
	}

	detail := &pb.NackTipDetail{
		Ref:                &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:                tTs(100),
		IsBind:             true,
		BindHlc:            tTs(100),
		BindNodeId:         uint64(theirNode),
		BindForkChoiceHash: theirHash,
		BindConsumedTips: []*pb.KeyConsumedTips{
			{Key: []byte("k"), ConsumedTips: []*pb.EffectRef{{NodeId: 1, Offset: 400}}},
		},
	}
	if !testIsRealConflict(t, ptxn, detail) {
		t.Fatal("their lower hash → we must abort")
	}
}

func TestIsRealConflict_CompetingBind_OurHashLower_WeWin(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:          logicalAddress("k"),
		newTip:       Tip{1, 500},
		consumedTips: []Tip{{1, 300}},
		collection:   pb.CollectionKind_SCALAR,
	})
	// Find a (nodeID, hlc) pair whose hash sorts above ours.
	theirNode := pb.NodeID(2)

	theirHash := ComputeForkChoiceHash(theirNode, tTs(200))
	for ForkChoiceLess(theirHash, ptxn.forkChoiceHash) {
		theirNode++
		theirHash = ComputeForkChoiceHash(theirNode, tTs(200))
	}

	detail := &pb.NackTipDetail{
		Ref:                &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:                tTs(200),
		IsBind:             true,
		BindHlc:            tTs(200),
		BindNodeId:         uint64(theirNode),
		BindForkChoiceHash: theirHash,
		BindConsumedTips: []*pb.KeyConsumedTips{
			{Key: []byte("k"), ConsumedTips: []*pb.EffectRef{{NodeId: 1, Offset: 400}}},
		},
	}

	e := newTxnTestEngine(nil)
	if err := e.effectCache.Put(ptxn.keys[0].newTip, residentScalarSet("k", "ours")); err != nil {
		t.Fatal(err)
	}

	if err := e.effectCache.Put(r(detail.GetRef()), &pb.Effect{IKey: []byte(logicalAddress("k")), TxnId: "rival", Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{}}}); err != nil {
		t.Fatal(err)
	}

	if e.isRealConflict(ptxn, logicalAddress("k"), detail) {
		t.Fatal("our lower hash → we must win and continue")
	}
}

func TestIsRealConflict_NonTxCompetitor_NotConflict(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:        logicalAddress("k"),
		newTip:     Tip{1, 500},
		collection: pb.CollectionKind_SCALAR,
	})

	// Non-transactional data effect on same key
	detail := &pb.NackTipDetail{
		Ref:             &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:             tTs(110),
		IsData:          true,
		IsTransactional: false,
		Collection:      pb.CollectionKind_SCALAR,
	}

	if testIsRealConflict(t, ptxn, detail) {
		t.Fatal("non-transactional data on the same scalar key must not defeat a published bind")
	}
}

func TestIsRealConflict_InProgressTx_NotConflict(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:        logicalAddress("k"),
		newTip:     Tip{1, 500},
		collection: pb.CollectionKind_SCALAR,
	})

	// Transactional effect without a bind → in-progress, not competing yet
	detail := &pb.NackTipDetail{
		Ref:             &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:             tTs(110),
		IsData:          true,
		IsTransactional: true,
		IsBind:          false,
		Collection:      pb.CollectionKind_SCALAR,
	}

	if testIsRealConflict(t, ptxn, detail) {
		t.Fatal("in-progress tx effect without bind should not be a real conflict")
	}
}

func TestCommitAbortPendingTxn(t *testing.T) {
	ptxn := newTestPendingTxn()

	// Commit should succeed
	if !ptxn.finish(txnStateCommitted) {
		t.Fatal("first commit should succeed")
	}

	// Channel should be closed
	select {
	case <-ptxn.done:
	default:
		t.Fatal("done channel should be closed after commit")
	}

	if ptxn.state.Load() != txnStateCommitted {
		t.Fatal("state should be committed")
	}

	// Second commit should fail (already committed)
	if ptxn.finish(txnStateCommitted) {
		t.Fatal("second commit should fail")
	}

	// Abort should also fail
	if ptxn.finish(txnStateAborted) {
		t.Fatal("abort after commit should fail")
	}
}

func TestAbortThenCommit(t *testing.T) {
	ptxn := newTestPendingTxn()

	if !ptxn.finish(txnStateAborted) {
		t.Fatal("first abort should succeed")
	}

	select {
	case <-ptxn.done:
	default:
		t.Fatal("done channel should be closed after abort")
	}

	if ptxn.state.Load() != txnStateAborted {
		t.Fatal("state should be aborted")
	}

	if ptxn.finish(txnStateCommitted) {
		t.Fatal("commit after abort should fail")
	}
}

func TestIsRealConflict_SubscriptionEffect_NotConflict(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:        logicalAddress("k"),
		newTip:     Tip{1, 500},
		collection: pb.CollectionKind_SCALAR,
	})

	// SubscriptionEffect: not data, not bind
	detail := &pb.NackTipDetail{
		Ref:    &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:    tTs(110),
		IsData: false,
		IsBind: false,
	}

	if testIsRealConflict(t, ptxn, detail) {
		t.Fatal("SubscriptionEffect should not be a real conflict")
	}
}

func TestIsRealConflict_DependsOnBindOffset_NotConflict(t *testing.T) {
	ptxn := newTestPendingTxn(pendingTxnKey{
		key:        logicalAddress("k"),
		newTip:     Tip{1, 500},
		collection: pb.CollectionKind_SCALAR,
	})

	// Effect that depends on our bind offset → sequential
	detail := &pb.NackTipDetail{
		Ref:        &pb.EffectRef{NodeId: 1, Offset: 600},
		Hlc:        tTs(110),
		IsData:     true,
		Collection: pb.CollectionKind_SCALAR,
		Deps:       []*pb.EffectRef{{NodeId: 1, Offset: 9999}}, // depends on our bindOffset
	}

	if testIsRealConflict(t, ptxn, detail) {
		t.Fatal("effect depending on our bind should not conflict")
	}
}

// Both sides of NACK classification must apply the same reachability filters
// before declaring either bind defeated. A NACK that
// names a foreign bind which is causally-before our pending tx (i.e.,
// reachable from our tx via deps) must NOT add that bind's txnID to
// defeatedSet — otherwise the post-commit snapshot will record a LOST
// verdict for a transaction that committed cleanly elsewhere, and the
// wrong verdict propagates to every peer that harvests our snapshot.
//
// Jepsen run 25995596561 exhibited this: peer 11's commit at [11,39]
// recorded op-15 (which committed at node 101 ~500ms earlier with
// snapshot [101,18] = WON) as LOST. The cause was that defeatedCompetitor
// went straight to the hash compare without checking whether op-15 was
// reachable from peer 11's own bind chain.
func TestDefeatedCompetitor_TheirBindReachableViaDeps_NotDefeated(t *testing.T) {
	e := newTxnTestEngine(nil)

	// Their bind: hash all-ones (higher than ours, all-zeros).
	// Already committed in the past; lives in our effectCache.
	theirTxnID := "their-already-committed-tx"
	theirBindOffset := Tip{5, 100}

	theirHash := make([]byte, 32)
	for i := range theirHash {
		theirHash[i] = 0xff
	}

	theirBindHLC := tTs(50)
	if err := e.effectCache.Put(theirBindOffset, &pb.Effect{
		IKey:           []byte(logicalAddress("")),
		TxnId:          theirTxnID,
		NodeId:         5,
		Hlc:            theirBindHLC,
		ForkChoiceHash: theirHash,
		Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
			TxnHlc:           theirBindHLC,
			OriginatorNodeId: 5,
		}},
	}); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// NACK ordering follows the pending key's new tip to the earlier bind.
	ourTip := Tip{42, 199}
	write := residentScalarSet("k", "ours")
	write.Deps = toPbRefs([]Tip{theirBindOffset})

	if err := e.effectCache.Put(ourTip, write); err != nil {
		t.Fatalf("Put: %v", err)
	}

	ptxn := &pendingTxn{
		txnID:          "our-tx",
		forkChoiceHash: make([]byte, 32), // all-zeros: lower than 0xff..
		bindOffset:     Tip{42, 200},
		keys: []pendingTxnKey{
			{key: logicalAddress("k"), newTip: ourTip},
		},
		done: make(chan struct{}),
	}

	detail := &pb.NackTipDetail{
		Ref:                &pb.EffectRef{NodeId: 5, Offset: 100},
		IsBind:             true,
		IsTransactional:    true,
		BindHlc:            theirBindHLC,
		BindNodeId:         5,
		BindForkChoiceHash: theirHash,
		BindConsumedTips: []*pb.KeyConsumedTips{
			{Key: []byte("k"), ConsumedTips: []*pb.EffectRef{}},
		},
	}

	if defeated := e.defeatedNackTxn(t, ptxn, logicalAddress("k"), detail); defeated != "" {
		t.Fatalf("bind reachable from our tx via deps must not be marked defeated; got %q", defeated)
	}
}

// Referencing a pending transaction's NewTip observes its effects, not its
// commit. The two bind envelopes are still concurrent and use fork choice.
func TestDefeatedCompetitor_DetailDepsReferenceOurNewTip_StillCompetes(t *testing.T) {
	e := newTxnTestEngine(nil)

	theirTxnID := "their-tx"
	theirBindOffset := Tip{5, 600}

	theirHash := make([]byte, 32)
	for i := range theirHash {
		theirHash[i] = 0xff
	}

	theirBindHLC := tTs(200)
	if err := e.effectCache.Put(theirBindOffset, &pb.Effect{
		IKey:           []byte(logicalAddress("")),
		TxnId:          theirTxnID,
		NodeId:         5,
		Hlc:            theirBindHLC,
		ForkChoiceHash: theirHash,
		Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
			TxnHlc:           theirBindHLC,
			OriginatorNodeId: 5,
		}},
	}); err != nil {
		t.Fatalf("Put: %v", err)
	}

	ptxn := &pendingTxn{
		txnID:          "our-tx",
		forkChoiceHash: make([]byte, 32),
		bindOffset:     Tip{42, 9999},
		keys: []pendingTxnKey{
			{key: logicalAddress("k"), newTip: Tip{42, 500}},
		},
		done: make(chan struct{}),
	}

	detail := &pb.NackTipDetail{
		Ref:                &pb.EffectRef{NodeId: 5, Offset: 600},
		IsBind:             true,
		IsTransactional:    true,
		BindHlc:            theirBindHLC,
		BindNodeId:         5,
		BindForkChoiceHash: theirHash,
		Deps:               []*pb.EffectRef{{NodeId: 42, Offset: 500}},
		BindConsumedTips: []*pb.KeyConsumedTips{
			{Key: []byte("k"), ConsumedTips: []*pb.EffectRef{}},
		},
	}

	if err := e.effectCache.Put(ptxn.keys[0].newTip, residentScalarSet("k", "ours")); err != nil {
		t.Fatal(err)
	}

	if defeated := e.defeatedNackTxn(t, ptxn, logicalAddress("k"), detail); defeated != theirTxnID {
		t.Fatalf("observing our pre-bind tip must not exempt the competing bind; defeated=%q", defeated)
	}
}

// Control: a truly concurrent foreign bind with a higher hash than ours
// SHOULD still be marked defeated. The fix must not regress this case.
func TestDefeatedCompetitor_ConcurrentHigherHash_Defeated(t *testing.T) {
	e := newTxnTestEngine(nil)

	theirTxnID := "their-concurrent-tx"
	theirBindOffset := Tip{5, 100}

	theirHash := make([]byte, 32)
	for i := range theirHash {
		theirHash[i] = 0xff
	}

	theirBindHLC := tTs(50)
	if err := e.effectCache.Put(theirBindOffset, &pb.Effect{
		IKey:           []byte(logicalAddress("")),
		TxnId:          theirTxnID,
		NodeId:         5,
		Hlc:            theirBindHLC,
		ForkChoiceHash: theirHash,
		Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
			TxnHlc:           theirBindHLC,
			OriginatorNodeId: 5,
		}},
	}); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Our bind: NOT reachable to theirs. Independent deps.
	ourBindOffset := Tip{42, 200}
	if err := e.effectCache.Put(ourBindOffset, &pb.Effect{
		IKey: []byte(logicalAddress("")),
		Deps: []*pb.EffectRef{{NodeId: 7, Offset: 50}},
	}); err != nil {
		t.Fatalf("Put: %v", err)
	}

	ptxn := &pendingTxn{
		txnID:          "our-tx",
		forkChoiceHash: make([]byte, 32),
		bindOffset:     ourBindOffset,
		keys: []pendingTxnKey{
			{key: logicalAddress("k"), newTip: Tip{42, 199}},
		},
		done: make(chan struct{}),
	}

	detail := &pb.NackTipDetail{
		Ref:                &pb.EffectRef{NodeId: 5, Offset: 100},
		IsBind:             true,
		IsTransactional:    true,
		BindHlc:            theirBindHLC,
		BindNodeId:         5,
		BindForkChoiceHash: theirHash,
		BindConsumedTips: []*pb.KeyConsumedTips{
			{Key: []byte("k"), ConsumedTips: []*pb.EffectRef{}},
		},
	}

	if err := e.effectCache.Put(ptxn.keys[0].newTip, residentScalarSet("k", "ours")); err != nil {
		t.Fatal(err)
	}

	if defeated := e.defeatedNackTxn(t, ptxn, logicalAddress("k"), detail); defeated != theirTxnID {
		t.Fatalf("concurrent foreign bind with higher hash should be marked defeated; got %q want %q", defeated, theirTxnID)
	}
}
