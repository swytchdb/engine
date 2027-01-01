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
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestTransactionReadsCreateStateSnapshots(t *testing.T) {
	for _, earlyRead := range []bool{false, true} {
		t.Run(fmt.Sprint(earlyRead), func(t *testing.T) {
			e := newTestEngine(nil)
			preSubscribe(e, "key")
			historicalTestWrite(t, e, map[string]string{"key": "old"}, false)
			older := e.NewContext()

			older.BeginTx()
			defer older.Abort()

			if earlyRead {
				if _, _, err := older.GetSnapshot("key"); err != nil {
					t.Fatal(err)
				}
			}

			snapshots := 0

			e.SetOnLocalEffect(func(_ Tip, eff *pb.Effect) {
				if eff.GetSnapshot().GetState() != nil {
					snapshots++

					if eff.GetTxnId() != "" {
						t.Error("maintenance snapshot belongs to the transaction")
					}
				}
			})

			for i := range 20 {
				tx := e.NewContext()
				tx.BeginTx()

				beforeRead := snapshots

				if _, _, err := tx.GetSnapshot("key"); err != nil {
					t.Fatal(err)
				}

				if snapshots != beforeRead {
					t.Fatal("transactional read published a maintenance snapshot")
				}

				if err := tx.Emit(scalarSet("key", fmt.Sprint(i))); err != nil {
					t.Fatal(err)
				}

				if err := tx.Flush(); err != nil {
					t.Fatal(err)
				}
			}

			if snapshots < 2 {
				t.Fatalf("transaction-only writes emitted %d state snapshots", snapshots)
			}

			got, _, _, err := e.GetSnapshot("key")
			if err != nil || string(got.GetScalar().GetRaw()) != "19" {
				t.Fatalf("live value=%v err=%v", got, err)
			}

			got, _, err = older.GetSnapshot("key")
			if err != nil || string(got.GetScalar().GetRaw()) != "old" {
				t.Fatalf("frozen value=%v err=%v", got, err)
			}
		})
	}
}

func TestTransactionBuildsOnReadSnapshot(t *testing.T) {
	for _, concurrentWrite := range []bool{false, true} {
		for _, abort := range []bool{false, true} {
			t.Run(fmt.Sprintf("concurrent=%t/abort=%t", concurrentWrite, abort), func(t *testing.T) {
				e := newTestEngine(nil)
				defer func() { _ = e.Close() }()

				preSubscribe(e, "key")

				for range 8 {
					historicalTestWrite(t, e, map[string]string{"key": "before"}, false)
				}

				oldFrontier := e.index.Contains("key").Tips()
				tx := e.NewContext()

				tx.BeginTx()
				defer tx.Abort()

				if concurrentWrite {
					historicalTestWrite(t, e, map[string]string{"key": "concurrent"}, false)
				}

				savepoint := tx.TakeSavepoint()

				value, frontier, err := tx.GetSnapshot("key")
				if err != nil || string(value.GetScalar().GetRaw()) != "before" {
					t.Fatalf("historical read: value=%v err=%v", value, err)
				}

				// Reads preserve the observed frontier. Compaction is carried
				// by a subsequent verdict, including across savepoint rollback.
				if !tipsEqual(frontier, oldFrontier) {
					t.Fatalf("read frontier=%v, want %v", frontier, oldFrontier)
				}

				if !concurrentWrite && !tipsEqual(e.index.Contains("key").Tips(), oldFrontier) {
					t.Fatal("read changed the committed frontier")
				}

				tx.RestoreSavepoint(savepoint)

				value, again, err := tx.GetSnapshot("key")
				if err != nil || string(value.GetScalar().GetRaw()) != "before" || !tipsEqual(again, frontier) {
					t.Fatalf("read after rollback rebuilt or changed its frontier: %v, %v, %v", value, again, err)
				}

				pending := tx.keys[logicalAddress("key")]

				observation, ok := pending.pendingEffect()
				if !ok || !tipsEqual(pending.initialTips.Tips(), frontier) ||
					!tipsEqual(fromPbRefs(observation.GetDeps()), frontier) {
					t.Fatalf("transaction did not build on the read snapshot: %v", observation)
				}

				if err := tx.Emit(scalarSet("key", "mine")); err != nil {
					t.Fatal(err)
				}

				value, _, err = tx.GetSnapshot("key")
				if err != nil || string(value.GetScalar().GetRaw()) != "mine" {
					t.Fatalf("read own write from snapshot: value=%v err=%v", value, err)
				}

				want := "mine"

				if abort {
					tx.Abort()

					want = "before"
				} else if err := tx.Flush(); concurrentWrite {
					if !errors.Is(err, ErrTxnAborted) {
						t.Fatalf("concurrent write was hidden by the snapshot: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}

				if concurrentWrite {
					want = "concurrent"
				}

				value, _, _, err = e.GetSnapshot("key")
				if err != nil || string(value.GetScalar().GetRaw()) != want {
					t.Fatalf("committed state: value=%v want=%q err=%v", value, want, err)
				}
			})
		}
	}
}
