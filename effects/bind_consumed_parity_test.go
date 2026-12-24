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
	"sort"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

// TestBindConsumedTipsMatchEmittedDeps isolates the deps-vs-ConsumedTips
// parity asymmetry that produced the G1a / dirty-update in Jepsen run
// 27070432424 (element 31947, key el-1).
//
// A:491 arrived before its bind and ultimately aborted. B:527 must name
// the same committed base on el-1 in its emitted data and in its bind.
func TestBindConsumedTipsMatchEmittedDeps(t *testing.T) {
	const key = "el-1"

	bc := &mockBroadcaster{}
	e := newTestEngine(bc)

	preSubscribe(e, key)

	base := Tip{7, 100}    // committed base on el-1 (plays B:522)
	foreign := Tip{8, 200} // foreign in-flight tx tip on el-1 (plays A:491 / 31947)

	// (1) Committed base effect on el-1: in index + cache. No TxnId — fully
	// committed, the legitimate causal base.
	baseEff := &pb.Effect{
		Key: []byte(key), IKey: []byte(logicalAddress(key)),
		Hlc:            sTs(100),
		NodeId:         base[0],
		ForkChoiceHash: ComputeForkChoiceHash(pb.NodeID(base[0]), sTs(100)),
		Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op:         pb.EffectOp_INSERT_OP,
			Merge:      pb.MergeRule_LAST_WRITE_WINS,
			Collection: pb.CollectionKind_ORDERED,
			Value:      &pb.DataEffect_Raw{Raw: []byte("base")},
		}},
	}
	if err := e.effectCache.Put(base, baseEff); err != nil {
		t.Fatalf("Put: %v", err)
	}

	e.index.Insert(key, nil, keytrie.NewTipSet(base))

	// Simulate the individual notification from a legacy sender.
	foreignEff := &pb.Effect{
		Key:            []byte(key),
		Hlc:            sTs(200),
		NodeId:         foreign[0],
		ForkChoiceHash: ComputeForkChoiceHash(pb.NodeID(foreign[0]), sTs(200)),
		TxnId:          "foreign-inflight-txn-68",
		Deps:           toPbRefs([]Tip{base}),
		Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op:         pb.EffectOp_INSERT_OP,
			Merge:      pb.MergeRule_LAST_WRITE_WINS,
			Collection: pb.CollectionKind_ORDERED,
			Value:      &pb.DataEffect_Raw{Raw: []byte("31947")},
		}},
	}

	foreignData, err := MarshalEffect(foreignEff)
	if err != nil {
		t.Fatalf("MarshalEffect(foreign): %v", err)
	}

	foreignNotify := BuildOffsetNotify(
		pb.NodeID(foreign[0]), foreign, foreignEff, foreignData, nil,
	)
	if _, err := e.HandleRemote(foreignNotify); err != nil {
		t.Fatalf("HandleRemote(foreign in-flight tip): %v", err)
	}

	if idx := e.index.Contains(key); idx.Len() != 1 || !idx.Contains(base) {
		t.Fatalf("unbound record changed the published base: %v", idx.Tips())
	}

	ctx := e.NewContext()
	ctx.BeginTx()

	if err := ctx.Emit(dataEffect(key)); err != nil {
		t.Fatalf("Emit data effect: %v", err)
	}

	txnID := ctx.txnID // Flush's reset() clears ctx.txnID — capture it now
	if err := ctx.Flush(); err != nil {
		t.Fatalf("expected commit, got: %v", err)
	}

	// Locate the committed BIND on el-1 and the DATA effect it anchors.
	committedTips := e.index.Contains(key)
	if committedTips == nil {
		t.Fatal("el-1 has no tips after commit")
	}

	var (
		bindEff *pb.Effect
		dataEff *pb.Effect
	)

	for _, off := range committedTips.Tips() {
		eff := bindAtTip(t, e, off)

		if b := eff.GetTxnBind(); b != nil && eff.GetTxnId() == txnID {
			bindEff = eff
			// The bind's NewTip on el-1 points to our committed data effect.
			for _, kb := range b.GetKeys() {
				if string(kb.GetKey()) != logicalAddress(key) {
					continue
				}

				if d, ok := e.effectCache.Get(r(kb.GetNewTip())); ok {
					dataEff = d
				}
			}
		}
	}

	if bindEff == nil {
		t.Fatal("did not find our committed bind on el-1")
	}

	if dataEff == nil {
		t.Fatal("did not find the data effect anchored by our bind's el-1 NewTip")
	}

	// Extract the data effect's resolved Deps on el-1.
	depSet := offsetSet(fromPbRefs(dataEff.GetDeps()))

	// Extract the bind's ConsumedTips on el-1.
	var consumed []Tip

	for _, kb := range bindEff.GetTxnBind().GetKeys() {
		if string(kb.GetKey()) == logicalAddress(key) {
			consumed = fromPbRefs(kb.GetConsumedTips())
		}
	}

	consumedSet := offsetSet(consumed)

	t.Logf("data effect Deps[%s]      = %v", key, sortedTips(depSet))
	t.Logf("bind ConsumedTips[%s]     = %v", key, sortedTips(consumedSet))
	t.Logf("base (committed)          = %v", base)
	t.Logf("foreign (in-flight tx)    = %v", foreign)

	if !sameTipSet(depSet, consumedSet) || len(depSet) != 1 || !depSet[base] {
		t.Fatalf("expected base %v on %s, got Deps=%v and ConsumedTips=%v",
			base, key, sortedTips(depSet), sortedTips(consumedSet))
	}

	// Belt-and-suspenders: the foreign in-flight tip must not appear in
	// ConsumedTips at all — that is precisely the A:491 leak.
	if consumedSet[foreign] {
		t.Fatalf("committed bind ConsumedTips[%s] names the foreign in-flight "+
			"tx tip %v — this is the aborted-txn effect leak (G1a). ConsumedTips=%v",
			key, foreign, sortedTips(consumedSet))
	}
}

// --- small set helpers (test-local) ---

func offsetSet(tips []Tip) map[Tip]bool {
	m := make(map[Tip]bool, len(tips))
	for _, t := range tips {
		m[t] = true
	}

	return m
}

func sameTipSet(a, b map[Tip]bool) bool {
	if len(a) != len(b) {
		return false
	}

	for t := range a {
		if !b[t] {
			return false
		}
	}

	return true
}

func sortedTips(m map[Tip]bool) []Tip {
	out := make([]Tip, 0, len(m))
	for t := range m {
		out = append(out, t)
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i][0] != out[j][0] {
			return out[i][0] < out[j][0]
		}

		return out[i][1] < out[j][1]
	})

	return out
}
