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

func contradictoryVerdictNack(t *testing.T, e *Engine) *pb.NackNotify {
	t.Helper()

	nack := &pb.NackNotify{Key: []byte(logicalAddress("evidence")), Conflicting: toPbRef(Tip{42, 100})}

	for i, outcome := range []pb.Verdict{pb.Verdict_WON, pb.Verdict_LOST} {
		owner := Tip{99, uint64(i + 1)}

		err := e.putFixture(owner, &pb.Effect{IKey: []byte(logicalAddress("evidence")), Key: []byte("evidence"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
			TxnVerdicts: map[string]pb.Verdict{"settled": outcome}, OutstandingSubscribers: &pb.SubscriberSet{},
		}}})
		if err != nil {
			t.Fatal(err)
		}

		nack.TipDetails = append(nack.TipDetails, &pb.NackTipDetail{Ref: toPbRef(owner)})
	}

	return nack
}

func TestHandleNackReturnsIngestionError(t *testing.T) {
	e := newSnapshotEngine(nil)
	if err := e.HandleNack(contradictoryVerdictNack(t, e)); !errors.Is(err, ErrTxnAmbiguous) {
		t.Fatalf("error = %v, want contradictory verdict error", err)
	}
}
