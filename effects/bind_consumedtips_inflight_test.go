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

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

// TestBindConsumedTipsExcludeForeignInflightTip exercises the competing
// append from Jepsen run 27070432424. A:491 was acquired before B:527
// committed, but A:491's own transaction never bound.
func TestBindConsumedTipsExcludeForeignInflightTip(t *testing.T) {
	const key = "el-1"

	const foreignNode = pb.NodeID(7) // the op-801 origin (.92) analog

	bc := &txnMockBroadcaster{}
	e := newTxnTestEngine(bc) // nodeID 42 (the competing .217 analog)

	preSubscribe(e, key)

	base := Tip{99, 400}

	baseEff := &pb.Effect{
		Key: []byte(key), IKey: []byte(logicalAddress(key)),
		Hlc:            sTs(400),
		NodeId:         99,
		ForkChoiceHash: ComputeForkChoiceHash(99, sTs(400)),
		Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op:         pb.EffectOp_INSERT_OP,
			Merge:      pb.MergeRule_LAST_WRITE_WINS,
			Collection: pb.CollectionKind_ORDERED,
			Value:      &pb.DataEffect_Raw{Raw: []byte("90")},
		}},
	}
	if err := e.effectCache.Put(base, baseEff); err != nil {
		t.Fatalf("Put: %v", err)
	}

	e.index.Insert(key, nil, keytrie.NewTipSet(base))

	// A legacy notification arrives ahead of the decision.
	foreignInflight := Tip{uint64(foreignNode), 491}
	foreignEff := &pb.Effect{
		Key:            []byte(key),
		Hlc:            sTs(491),
		NodeId:         uint64(foreignNode),
		ForkChoiceHash: ComputeForkChoiceHash(foreignNode, sTs(491)),
		TxnId:          "7648358837138979750:1780772349384662707:68", // op-801's txn
		Deps:           []*pb.EffectRef{toPbRef(base)},
		Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op:         pb.EffectOp_INSERT_OP,
			Merge:      pb.MergeRule_LAST_WRITE_WINS,
			Collection: pb.CollectionKind_ORDERED,
			Value:      &pb.DataEffect_Raw{Raw: []byte("31947")}, // the dirty element
		}},
	}

	foreignData, err := MarshalEffect(foreignEff)
	if err != nil {
		t.Fatal(err)
	}

	notify := BuildOffsetNotify(foreignNode, foreignInflight, foreignEff, foreignData, nil)
	if _, err := e.HandleRemote(notify); err != nil {
		t.Fatal(err)
	}

	if idx := e.index.Contains(key); idx.Len() != 1 || !idx.Contains(base) {
		t.Fatalf("published unbound record: %v", idx.Tips())
	}

	ctx := e.NewContext()
	ctx.BeginTx()

	if err := ctx.Emit(dataEffect(key)); err != nil {
		t.Fatal(err)
	}

	if err := ctx.flushTx(); err != nil {
		t.Fatalf("local txn did not commit: %v", err)
	}

	// Locate the emitted bind through the verdict snapshot.
	bind := findBindOnKey(t, e, key)

	// Inspect its ConsumedTips for the key.
	var consumed []Tip

	for _, kb := range bind.GetKeys() {
		if string(kb.GetKey()) == logicalAddress(key) {
			consumed = fromPbRefs(kb.GetConsumedTips())

			break
		}
	}

	if len(consumed) != 1 || consumed[0] != base {
		t.Fatalf("bind.ConsumedTips[%s] = %v; want [%v] (the resolved pre-tx base)",
			key, consumed, base)
	}
}

// findBindOnKey returns the bind at a live tip or in its verdict evidence.
func findBindOnKey(t *testing.T, e *Engine, key string) *pb.TransactionalBindEffect {
	t.Helper()

	tips := e.index.Contains(key)
	if tips == nil {
		t.Fatalf("no index entry for key %q after commit", key)
	}

	for _, off := range tips.Tips() {
		eff := bindAtTip(t, e, off)

		if bind := eff.GetTxnBind(); bind != nil {
			return bind
		}
	}

	t.Fatalf("no TxnBind among index tips for key %q: %v", key, tips.Tips())

	return nil
}
