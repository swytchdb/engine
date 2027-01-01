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

func BenchmarkSnapshotBatch(b *testing.B) {
	e := newTxnTestEngine(nil)

	c := e.NewContext()
	if err := c.Emit(&pb.Effect{Key: []byte("key"), Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("value"))}}); err != nil {
		b.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()

	for b.Loop() {
		values, err := e.GetSnapshots(context.Background(), []string{"key", "key"})
		if err != nil || len(values) != 2 || string(values[0].GetScalar().GetRaw()) != "value" {
			b.Fatalf("snapshot batch: %v, %v", values, err)
		}
	}
}

func BenchmarkNackWinningBind(b *testing.B) {
	e := newTxnTestEngine(nil)
	tip := Tip{2, 1}

	eff := &pb.Effect{IKey: []byte(logicalAddress("")), TxnId: "theirs", ForkChoiceHash: []byte{2}, Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{}}}
	if err := e.putFixture(tip, eff); err != nil {
		b.Fatal(err)
	}

	ours := &pendingTxn{txnID: "ours", forkChoiceHash: []byte{1}, bindOffset: Tip{1, 1}, keys: []pendingTxnKey{{key: logicalAddress("key"), newTip: Tip{1, 2}}}}
	detail := nackCandidateDetail(tip, eff)

	b.ReportAllocs()

	for b.Loop() {
		conflict, defeated := e.checkNackConflict(ours, logicalAddress("key"), detail)
		if conflict || defeated["theirs"] != tip {
			b.Fatalf("NACK decision: conflict=%t, defeated=%v", conflict, defeated)
		}
	}
}
