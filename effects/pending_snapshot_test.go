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
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestPendingSnapshotReadRollbackAndCommit(t *testing.T) {
	e := newTestEngine(nil)
	defer closeTestEngine(t, e)

	tx := e.NewContext()

	tx.BeginTx()
	defer tx.Abort()

	read := func(want int64) {
		t.Helper()

		value, _, err := tx.GetSnapshot("counter")
		if err != nil || value.GetScalar().GetIntVal() != want {
			t.Fatalf("pending counter = %d, want %d, err=%v", value.GetScalar().GetIntVal(), want, err)
		}
	}
	increment := func(delta int64) {
		t.Helper()

		if err := tx.Emit(&pb.Effect{Key: []byte("counter"), Kind: &pb.Effect_Data{
			Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, delta),
		}}); err != nil {
			t.Fatal(err)
		}
	}

	for i := int64(1); i <= 16; i++ {
		increment(1)
		read(i)
	}
	// Another read of a long pending history should visit only the suffix
	// since its last snapshot. Pool reads count actual reconstruction work.
	before, _, _ := e.DAGStats()

	read(16)

	after, _, _ := e.DAGStats()
	if loads := after - before; loads > 8 {
		t.Fatalf("rereading the pending counter loaded %d vertices", loads)
	}

	at16 := tx.TakeSavepoint()

	for i := int64(1); i <= 8; i++ {
		increment(10)
		read(16 + 10*i)
	}

	if outside, _, _, err := e.GetSnapshot("counter"); err != nil || outside != nil {
		t.Fatalf("unpublished counter visible to another reader: %v, %v", outside, err)
	}

	tx.RestoreSavepoint(at16)
	read(16)
	increment(1)
	read(17)

	if err := tx.Flush(); err != nil {
		t.Fatal(err)
	}

	value, _, _, err := e.GetSnapshot("counter")
	if err != nil || value.GetScalar().GetIntVal() != 17 {
		t.Fatalf("committed counter = %d, want 17, err=%v", value.GetScalar().GetIntVal(), err)
	}
}

// A materialization inside X's write chain can be reached from its bind on
// "counter" even when X's only competitor is on "shared". Losing X preserves
// the base. Winning X applies both increments exactly once.
func TestPendingSnapshotCrossKeyVerdict(t *testing.T) {
	for _, win := range []bool{false, true} {
		t.Run(fmt.Sprint(win), func(t *testing.T) {
			log := newSnapshotLog()
			e := newSnapshotEngine(log)
			base := log.putEffect(&pb.Effect{Key: []byte("counter"), Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 10)}})
			shared := log.putEffect(scalarSet("shared", "base"))
			add := func(parent Tip, delta int64) Tip {
				return log.putEffect(&pb.Effect{
					Key: []byte("counter"), TxnId: "X", Deps: toPbRefs([]Tip{parent}),
					Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, delta)},
				})
			}
			first := add(base, 1)
			checkpoint := log.putEffect(&pb.Effect{
				Key: []byte("counter"), TxnId: "X", Deps: toPbRefs([]Tip{first}),
				Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{Scalar: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 11)}}},
			})
			last := add(checkpoint, 2)
			update := scalarSet("shared", "X")
			update.TxnId, update.Deps = "X", toPbRefs([]Tip{shared})
			sharedWrite := log.putEffect(update)
			x := log.putEffect(&pb.Effect{
				Key: []byte("shared"), TxnId: "X", ForkChoiceHash: []byte{2}, Deps: toPbRefs([]Tip{sharedWrite, last}),
				Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{
					{Key: []byte("shared"), ConsumedTips: toPbRefs([]Tip{shared}), NewTip: toPbRef(sharedWrite)},
					{Key: []byte("counter"), ConsumedTips: toPbRefs([]Tip{base}), NewTip: toPbRef(last)},
				}}},
			})
			hash := byte(1)

			want := int64(10)
			if win {
				hash, want = 3, 13
			}

			y := closureBind(log, "Y", hash, []string{"shared"}, map[string]Tip{"shared": shared})

			e.updateIndex(logicalAddress("shared"), nil, x)
			e.updateIndex(logicalAddress("shared"), nil, y)
			e.updateIndex(logicalAddress("counter"), nil, x)

			value, _, _, err := e.GetSnapshot("counter")
			if err != nil || value.GetScalar().GetIntVal() != want {
				t.Fatalf("counter = %d, want %d, err=%v", value.GetScalar().GetIntVal(), want, err)
			}
		})
	}
}
