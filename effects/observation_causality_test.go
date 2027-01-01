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
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func pinObservation(t *testing.T, e *Engine, tip Tip, deps []Tip) func() {
	t.Helper()

	eff := &pb.Effect{
		Key: []byte("k"), NodeId: tip[0], Hlc: sTs(int64(tip[1])),
		ForkChoiceHash: ComputeForkChoiceHash(pb.NodeID(tip[0]), sTs(int64(tip[1]))),
		TxnId:          "remote-reader", Deps: toPbRefs(deps),
		Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}},
	}

	return pinTestRecord(t, e, tip, eff)
}

// Old engines could publish a standalone observation. Model an already
// installed legacy frontier separately from receipt of a new record.
func legacyObservation(t *testing.T, e *Engine, tip Tip) {
	t.Helper()

	base := e.index.Contains("k")
	defer pinObservation(t, e, tip, base.Tips())()

	if err := e.putFixture(tip, e.GetEffect(logicalAddress("k"), tip)); err != nil {
		t.Fatal(err)
	}

	e.updateIndex(logicalAddress("k"), base, tip)
}

func TestObservationsRemainCausalDependencies(t *testing.T) {
	for _, kind := range []string{"noop", "snapshot", "write", "verdict"} {
		t.Run(kind, func(t *testing.T) {
			e := newTxnTestEngine(nil)

			t.Cleanup(func() { _ = e.Close() })
			preSubscribe(e, "k")
			historicalTestWrite(t, e, map[string]string{"k": "value"}, false)

			observation := Tip{7, 100}
			legacyObservation(t, e, observation)

			var emitted *pb.Effect

			e.SetOnLocalMint(func(_ Tip, eff *pb.Effect) { emitted = eff })

			c := e.NewContext()
			defer c.Abort()

			var err error

			switch kind {
			case "noop":
				c.BeginTx()
				err = c.Emit(&pb.Effect{Key: []byte("k"), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}})
			case "snapshot":
				value, _, _, readErr := e.GetSnapshot("k")
				if readErr != nil {
					t.Fatal(readErr)
				}

				err = c.Emit(&pb.Effect{Key: []byte("k"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: value}}})
			case "write":
				c.BeginTx()
				err = c.Emit(scalarSet("k", "next"))
			case "verdict":
				err = e.publishVerdict(logicalAddress("k"), nil, nil, nil, nil)
			}

			if err != nil {
				t.Fatal(err)
			}

			if emitted == nil || !refsContain(emitted.GetDeps(), observation) {
				t.Fatalf("%s bypassed observed NOOP: %v", kind, emitted)
			}
		})
	}
}

func TestObservationDoesNotInvalidateTransaction(t *testing.T) {
	for _, watched := range []bool{false, true} {
		t.Run(map[bool]string{false: "read", true: "watch"}[watched], func(t *testing.T) {
			e := newTxnTestEngine(nil)

			t.Cleanup(func() { _ = e.Close() })
			preSubscribe(e, "k")
			historicalTestWrite(t, e, map[string]string{"k": "value"}, false)

			c := e.NewContext()
			defer c.Abort()

			if watched {
				if err := c.Watch("k"); err != nil {
					t.Fatal(err)
				}
			} else {
				c.BeginTx()

				if _, _, err := c.GetSnapshot("k"); err != nil {
					t.Fatal(err)
				}
			}

			defer pinObservation(t, e, Tip{7, 100}, e.index.Contains("k").Tips())()

			if watched {
				c.BeginTx()

				if !c.CheckWatches() {
					t.Fatal("another observation invalidated WATCH")
				}
			}

			if err := c.Emit(scalarSet("other", "committed")); err != nil {
				t.Fatal(err)
			}

			if err := c.Flush(); err != nil {
				t.Fatalf("observation prevented commit: %v", err)
			}
		})
	}
}

func TestCompactionConsumesRemoteHistory(t *testing.T) {
	e := newTxnTestEngine(nil)

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "k")
	historicalTestWrite(t, e, map[string]string{"k": "value"}, false)

	first := Tip{7, 100}

	for i := range 12 {
		tip := Tip{7, uint64(100 + i)}
		eff := frontierEffect(tip[1])
		eff.Kind = scalarSet("k", "value").GetKind()

		eff.Deps = toPbRefs(e.index.Contains("k").Tips())
		if _, err := e.HandleRemote(&pb.OffsetNotify{Origin: toPbRef(tip), EffectData: wireEffect(eff)}); err != nil {
			t.Fatal(err)
		}
	}

	c := e.NewContext()
	defer c.Abort()

	if _, _, err := c.GetSnapshot("k"); err != nil {
		t.Fatal(err)
	}

	if c.keys[logicalAddress("k")] == nil {
		t.Fatal("remote history did not trigger compaction")
	}

	snapshot := c.keys[logicalAddress("k")].lastOffset
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	// Reconciliation must recognize the old write as consumed, rather
	// than restoring it as a competing branch beside the snapshot.
	e.installIngestedTips(logicalAddress("k"), first)

	tips := e.index.Contains("k").Tips()
	if len(tips) != 1 || tips[0] != snapshot {
		t.Fatalf("compacted writes returned to the frontier: %v", tips)
	}

	value, _, walked, err := e.GetSnapshot("k")
	if err != nil || string(value.GetScalar().GetRaw()) != "value" || walked != 1 {
		t.Fatalf("compaction did not bound reconstruction: value=%v walked=%d err=%v", value, walked, err)
	}
}

func TestWriteBehindObservationInvalidatesTransaction(t *testing.T) {
	e := newTxnTestEngine(nil)

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "k")
	historicalTestWrite(t, e, map[string]string{"k": "before"}, false)

	c := e.NewContext()
	defer c.Abort()

	c.BeginTx()

	if _, _, err := c.GetSnapshot("k"); err != nil {
		t.Fatal(err)
	}

	historicalTestWrite(t, e, map[string]string{"k": "after"}, false)
	legacyObservation(t, e, Tip{7, 100})

	if err := c.Emit(scalarSet("other", "must abort")); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); !errors.Is(err, ErrTxnAborted) {
		t.Fatalf("write hidden by NOOP did not abort: %v", err)
	}
}

func TestObservingNoopDoesNotOrderBinds(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	base := log.putEffect(scalarSet("k", "base"))
	observation := log.putEffect(&pb.Effect{
		Key: []byte("k"), TxnId: "reader", Deps: toPbRefs([]Tip{base}),
		Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}},
	})
	write := scalarSet("k", "writer")
	write.TxnId, write.Deps = "writer", toPbRefs([]Tip{observation})
	writerTip := log.putEffect(write)
	makeBind := func(txn string, tip Tip, consumed Tip, hash byte) (*pb.Effect, Tip) {
		eff := &pb.Effect{
			Key: []byte("k"), TxnId: txn, Deps: toPbRefs([]Tip{tip}), ForkChoiceHash: []byte{hash},
			Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{
				{Key: []byte("k"), NewTip: toPbRef(tip), ConsumedTips: toPbRefs([]Tip{consumed})},
			}}},
		}

		return eff, log.putEffect(eff)
	}
	reader, readerBind := makeBind("reader", observation, base, 2)
	writer, writerBind := makeBind("writer", writerTip, observation, 1)

	e.updateIndex(logicalAddress("k"), nil, readerBind)
	e.updateIndex(logicalAddress("k"), nil, writerBind)

	check := e.newAdmissionCheck(logicalAddress("k"), []Tip{observation}, "writer", writerTip)
	if !check.changed() || check.competingTxn != "reader" {
		t.Errorf("observing reader's NOOP excused its competing bind: %q", check.competingTxn)
	}

	ptxn := &pendingTxn{txnID: "reader", bindOffset: readerBind, forkChoiceHash: reader.GetForkChoiceHash(), keys: []pendingTxnKey{{key: logicalAddress("k"), newTip: observation}}}
	detail := nackCandidateDetail(writerBind, writer)

	detail.BindForkChoiceHash = writer.GetForkChoiceHash()
	if !e.isRealConflict(ptxn, logicalAddress("k"), detail) {
		t.Error("writer observed our NOOP, not our bind; its winning bind must conflict")
	}

	losers, _, choiceErr := e.losersOnKeyAt(logicalAddress("k"), []Tip{readerBind, writerBind}, nil, nil, nil, false)
	if choiceErr != nil {
		t.Fatal(choiceErr)
	}

	if _, lost := losers["reader"]; !lost {
		t.Errorf("reconstruction treated observation as committed ordering: losers=%v", losers)
	}
}

func TestBindAncestryIsKeyScoped(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	first := closureBind(log, "first", 1, []string{"k", "other"}, nil)
	second := closureBind(log, "second", 2, []string{"k", "other"}, map[string]Tip{"other": first})

	ancestry := newCausalIndex(e, logicalAddress("k"))
	if ancestry.reaches(second, first) {
		t.Fatal("observing a bind on another key ordered concurrent branches on k")
	}

	if !newCausalIndex(e, logicalAddress("other")).reaches(second, first) {
		t.Fatal("lost the bind dependency on the key where it was observed")
	}
}
