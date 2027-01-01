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
	"slices"
	"testing"
	"testing/synctest"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestGetSnapshotReturnsEffectiveBindTips(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newHorizonTestEngine()

		e.broadcaster = &mockBroadcaster{}
		defer closeTestEngine(t, e)

		key := "k"
		preSubscribe(e, key)

		base := Tip{7, 1}
		makeEff := func(tip Tip, txn string, ts int64, deps ...Tip) *pb.Effect {
			h := sTs(ts)

			return &pb.Effect{Key: []byte(key), IKey: []byte(logicalAddress(key)), NodeId: tip[0], Hlc: h, TxnId: txn, ForkChoiceHash: ComputeForkChoiceHash(pb.NodeID(tip[0]), h), Deps: toPbRefs(deps)}
		}
		root := makeEff(base, "", 1)

		root.Kind = &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 10)}
		if _, err := e.HandleRemote(notifyWithFrame(base, root, wireEffect(root), nil)); err != nil {
			t.Fatal(err)
		}

		put := func(n uint64, id string, delta int64) Tip {
			d := makeEff(Tip{n, 2}, id, int64(20+n), base)
			d.Kind = &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, delta)}
			b := makeEff(Tip{n, 3}, id, int64(30+n), Tip{n, 2})
			b.Kind = &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte(logicalAddress(key)), ConsumedTips: toPbRefs([]Tip{base}), NewTip: toPbRef(Tip{n, 2})}}, OriginatorNodeId: n, TxnHlc: b.GetHlc()}}
			bn := notifyWithFrame(Tip{n, 3}, b, wireEffect(b), nil)

			_, err := e.HandleTransaction(bn, func(accept func(*pb.FetchResponse) error) error {
				return accept(&pb.FetchResponse{Ref: toPbRef(Tip{n, 2}), EffectData: wireEffect(d)})
			})
			if err != nil {
				t.Fatal(err)
			}

			return Tip{n, 3}
		}

		loser := put(2, "A", 1)

		early := e.NewContext()
		defer early.Abort()

		before, earlyTips, err := early.GetSnapshot(key)
		if err != nil {
			t.Fatal(err)
		}

		if value := before.GetScalar().GetIntVal(); value != 10 || !slices.Equal(earlyTips, []Tip{base}) {
			t.Fatalf("read before promotion = %d at %v, want 10 at %v", value, earlyTips, base)
		}

		winner := put(3, "B", 2)

		e.horizon.MakeVisible("B")

		fresh := e.NewContext()
		defer fresh.Abort()

		// Promotion exposes both competitors. Only the winner contributes value.
		current, tips, err := fresh.GetSnapshot(key)
		if err != nil {
			t.Fatal(err)
		}

		if value := current.GetScalar().GetIntVal(); value != 12 || !tipsEqual([]Tip{winner, loser}, tips) {
			t.Fatalf("fresh read = %d at %v, want 12 at %v and %v", value, tips, winner, loser)
		}

		write := &pb.Effect{Key: []byte(key), Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 100)}}
		if err := early.Emit(write, earlyTips); err != nil {
			t.Fatal(err)
		}

		eff, _ := early.keys[logicalAddress(key)].pendingEffect()
		if deps := fromPbRefs(eff.GetDeps()); !slices.Equal(deps, []Tip{base}) {
			t.Fatalf("write depends on %v, want %v", deps, base)
		}
	})
}
