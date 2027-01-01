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

func TestSnapshotReadViewCapturedAbsence(t *testing.T) {
	e := newSnapshotEngine(newSnapshotLog())

	v := newSnapshotReadView(e, context.Background())
	if _, err := v.capture(logicalAddress("absent")); err != nil {
		t.Fatal(err)
	}

	e.updateIndex(logicalAddress("absent"), nil, Tip{1, 1})

	tips, err := v.capture(logicalAddress("absent"))
	if err != nil || len(tips) != 0 {
		t.Fatalf("captured absence changed: %v, %v", tips, err)
	}

	if v.valid() {
		t.Fatal("a newly created key did not invalidate captured absence")
	}
}

func TestNackBindDecision(t *testing.T) {
	for _, tt := range []struct {
		name     string
		txn      string
		hash     byte
		conflict bool
		defeated bool
	}{
		{name: "we win", txn: "theirs", hash: 3, defeated: true},
		{name: "they win", txn: "theirs", hash: 1, conflict: true},
		{name: "equal hashes", txn: "theirs", hash: 2},
		{name: "own bind", txn: "ours", hash: 1},
		{name: "unknown transaction", hash: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newTxnTestEngine(nil)
			tip := Tip{2, 1}

			eff := &pb.Effect{IKey: []byte(logicalAddress("key")), TxnId: tt.txn, ForkChoiceHash: []byte{tt.hash}, Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{}}}
			if err := e.putFixture(tip, eff); err != nil {
				t.Fatal(err)
			}

			ours := &pendingTxn{txnID: "ours", forkChoiceHash: []byte{2}, bindOffset: Tip{1, 1}}
			detail := &pb.NackTipDetail{Ref: toPbRef(tip), IsBind: true, BindForkChoiceHash: []byte{tt.hash}}

			conflict, defeated := e.checkNackConflict(ours, logicalAddress("key"), detail)
			if conflict != tt.conflict || (len(defeated) == 1 && defeated[tt.txn] == tip) != tt.defeated {
				t.Fatalf("conflict=%t, defeated=%v", conflict, defeated)
			}
		})
	}
}
