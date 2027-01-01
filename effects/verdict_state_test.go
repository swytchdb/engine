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
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestStateBearingVerdictPublication(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")

	for range 16 {
		historicalTestWrite(t, e, map[string]string{"k": "before"}, false)
	}

	b := &batchBroadcaster{}
	b.peerIDs = []pb.NodeID{77}
	b.allRegionPeersReachable = true
	e.SetBroadcaster(b)
	SetTestPolicy(e, true)

	key := logicalAddress("k")
	e.addPeerSubscriber(key, 77)
	before := e.index.Contains("k").Tips()

	c := e.NewContext()
	defer c.Abort()

	c.BeginTx()
	id := c.txnID

	value, tips, err := c.ReadForPredicate(key)
	if err != nil || string(value.GetScalar().GetRaw()) != "before" || !tipsEqual(tips, before) {
		t.Fatalf("read value=%v tips=%v err=%v", value, tips, err)
	}

	if len(b.replicates) != 0 || len(b.broadcasts) != 0 || !tipsEqual(e.index.Contains("k").Tips(), before) {
		t.Fatal("transaction read published maintenance")
	}

	if err := c.Emit(&pb.Effect{Key: []byte("k"), Kind: &pb.Effect_Observation{Observation: &pb.ObservationEffect{Predicate: &pb.Predicate{Kind: pb.Predicate_CMP}}}}); err != nil {
		t.Fatal(err)
	}

	if err := c.Emit(scalarSet("k", "after")); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	if b.batchCount != 1 || len(b.records) != 2 || len(b.replicates) != 0 || len(b.broadcasts) != 1 {
		t.Fatalf("batch=%d records=%d other waits=%d broadcasts=%d", b.batchCount, len(b.records), len(b.replicates), len(b.broadcasts))
	}

	wire, err := parseWireEffect(b.broadcasts[0].GetEffectData())
	if err != nil {
		t.Fatal(err)
	}

	snap := wire.GetSnapshot()
	if wire.GetTxnId() != "" || snap.GetTxnVerdicts()[id] != pb.Verdict_WON || string(snap.GetState().GetScalar().GetRaw()) != "after" || !tipsEqual(fromPbRefs(wire.GetDeps()), []Tip{r(b.bind.GetOrigin())}) {
		t.Fatalf("wrong state or dependencies: %v", wire)
	}

	got, _, walked, err := e.GetSnapshot("k")
	if err != nil || walked != 1 || string(got.GetScalar().GetRaw()) != "after" {
		t.Fatalf("value=%v walked=%d err=%v", got, walked, err)
	}

	_, verdicts, err := e.bindKeyClosure(key, e.index.ContainsInternal(key).Tips(), nil, nil, make(vertices))
	if err != nil || verdicts[id].verdict != pb.Verdict_WON {
		t.Fatalf("boundary lost verdict: %v %v", verdicts, err)
	}
}

func TestStateBearingVerdictFork(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")

	key := logicalAddress("k")
	add := func(c *Context, n int64) {
		t.Helper()

		if err := c.Emit(&pb.Effect{Key: []byte("k"), Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, n)}}); err != nil {
			t.Fatal(err)
		}
	}
	left, right := e.NewContext(), e.NewContext()
	left.BeginTx()
	id := left.txnID
	add(left, 3)
	add(right, 5)

	if err := left.Flush(); err != nil {
		t.Fatal(err)
	}

	if err := right.Flush(); err != nil {
		t.Fatal(err)
	}

	deps := e.index.Contains("k").Tips()
	if len(deps) != 2 {
		t.Fatalf("expected fork: %v", deps)
	}

	outstanding := &pb.SubscriberSet{NodeIds: []uint64{77}}
	decisions := map[string]pb.Verdict{id: pb.Verdict_WON}

	view := e.verdictView([]string{key}, &pb.SnapshotEffect{TxnVerdicts: decisions, OutstandingSubscribers: outstanding})
	if err := e.publishVerdict(key, decisions, outstanding, view, nil); err != nil {
		t.Fatal(err)
	}

	tips := e.index.Contains("k").Tips()
	if len(tips) != 1 {
		t.Fatalf("unmerged tips: %v", tips)
	}

	eff, err := e.getEffect(key, tips[0])
	if err != nil {
		t.Fatal(err)
	}

	snap := eff.GetSnapshot()
	if !tipsEqual(deps, fromPbRefs(eff.GetDeps())) || snap.GetState().GetScalar().GetIntVal() != 8 || len(snap.GetOutstandingSubscribers().GetNodeIds()) != 1 {
		t.Fatalf("fork snapshot: %v", eff)
	}
}

func TestStateBearingVerdictReadOnly(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")
	historicalTestWrite(t, e, map[string]string{"k": "original"}, false)

	snapshots := 0

	for range 20 {
		c := e.NewContext()
		c.BeginTx()

		id := c.txnID
		if _, _, err := c.GetSnapshot("k"); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}

		eff, err := e.getEffect(logicalAddress("k"), e.index.Contains("k").Tips()[0])
		if err != nil {
			t.Fatal(err)
		}

		snap := eff.GetSnapshot()
		if snap.GetTxnVerdicts()[id] != pb.Verdict_WON {
			t.Fatal("missing verdict")
		}

		if snap.GetState() != nil {
			snapshots++

			if string(snap.GetState().GetScalar().GetRaw()) != "original" {
				t.Fatal("read changed value")
			}
		}
	}

	if snapshots < 2 || snapshots == 20 {
		t.Fatalf("state-bearing verdicts=%d", snapshots)
	}
}

// Inspect the actual in-flight bind during replication, before the peer
// responds. A different verdict cannot fold an invisible write into state.
type inspectVerdictBatch struct {
	batchBroadcaster

	engine  *Engine
	checked bool
}

func (b *inspectVerdictBatch) stateAtBind(bind *pb.OffsetNotify) (*pb.ReducedEffect, error) {
	key := logicalAddress("k")
	view := newSnapshotReadView(b.engine, context.Background())
	view.frontiers[key] = snapshotFrontier{resolved: []Tip{r(bind.GetOrigin())}}

	if err := view.discover([]string{key}, view.capture); err != nil {
		return nil, err
	}

	return view.materializeVerdict(key), nil
}

func (b *inspectVerdictBatch) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error) {
	bind, decodeErr := decodeTestBind(body)
	if decodeErr != nil {
		return nil, decodeErr
	}

	state, err := b.stateAtBind(bind)
	if err != nil {
		return nil, err
	}

	b.checked = state == nil

	return b.batchBroadcaster.ReplicateTransaction(body, records, target)
}

func TestStateBearingVerdictPendingBind(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")
	historicalTestWrite(t, e, map[string]string{"k": "before"}, false)
	b := &inspectVerdictBatch{engine: e}

	b.peerIDs = []pb.NodeID{77}
	b.allRegionPeersReachable = true
	e.SetBroadcaster(b)
	e.addPeerSubscriber(logicalAddress("k"), 77)
	historicalTestWrite(t, e, map[string]string{"k": "after"}, true)

	if !b.checked {
		t.Fatal("published partial state during an unrelated bind")
	}

	state, err := b.stateAtBind(b.bind)
	if err != nil {
		t.Fatal(err)
	}

	if string(state.GetScalar().GetRaw()) != "after" {
		t.Fatalf("resolved state=%v", state)
	}
}
