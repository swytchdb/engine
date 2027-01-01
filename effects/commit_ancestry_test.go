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

func commitAncestryFixture(t *testing.T) (*Engine, Tip, Tip) {
	t.Helper()

	e := newTxnTestEngine(nil)
	historicalTestWrite(t, e, map[string]string{"k": "P"}, false)
	p := e.index.Contains("k").Tips()[0]

	var (
		bindTip Tip
		bind    *pb.Effect
	)

	e.SetOnLocalEffect(func(tip Tip, eff *pb.Effect) {
		if eff.GetTxnBind() != nil {
			bindTip, bind = tip, eff
		}
	})
	historicalTestWrite(t, e, map[string]string{"a": "B", "k": "B"}, true)
	e.SetOnLocalEffect(nil)

	if bind == nil {
		t.Fatal("missing fixture bind")
	}

	// Retain P alongside its descendant, as additional-key indexing can do.
	e.updateIndex(logicalAddress("k"), nil, p)

	return e, p, bindTip
}

func TestFlushTxRedundantConsumedAncestor(t *testing.T) {
	for _, write := range []bool{false, true} {
		name := "read-only"
		if write {
			name = "read-write"
		}

		t.Run(name, func(t *testing.T) {
			e, p, _ := commitAncestryFixture(t)
			defer func() { _ = e.Close() }()

			for range 3 {
				if !e.index.Contains("k").Contains(p) || e.index.Contains("k").Len() < 2 {
					t.Fatal("expected redundant ancestor at read")
				}

				tx := e.NewContext()
				tx.BeginTx()

				result, _, err := tx.GetSnapshot("k")
				if err != nil || string(result.GetScalar().GetRaw()) != "B" {
					t.Fatalf("read: result=%v err=%v", result, err)
				}

				if write {
					if err := tx.Emit(scalarSet("other", "committed")); err != nil {
						t.Fatal(err)
					}
				}

				if err := tx.Flush(); err != nil {
					t.Fatalf("redundant ancestor prevented progress: %v", err)
				}

				e.updateIndex(logicalAddress("k"), nil, p)
			}
		})
	}
}

func TestAdmissionChecksBindAncestry(t *testing.T) {
	for _, dependency := range []string{"shared-parent", "bind", "descendant"} {
		t.Run(dependency, func(t *testing.T) {
			e, p, b := commitAncestryFixture(t)
			consumed := []Tip{p}

			switch dependency {
			case "bind":
				consumed = append(consumed, b)
			case "descendant":
				historicalTestWrite(t, e, map[string]string{"k": "C"}, false)
				consumed = append(consumed, e.index.Contains("k").Tips()...)
			}

			check := e.newAdmissionCheck(logicalAddress("k"), consumed, "candidate", Tip{99, 1})

			want := dependency == "shared-parent"
			if got := check.changed(); got != want {
				t.Fatalf("admission rejected=%t, want %t", got, want)
			}
		})
	}
}

// A response now requires successful installation. Deliver a second real
// consumer after the read, including the savepoint path, then require that
// the stale writer cannot contradict the response.
func TestAdmissionAfterRemoteResponse(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprint(rollback), func(t *testing.T) {
			e, p, _ := commitAncestryFixture(t)
			defer func() { _ = e.Close() }()

			tx := e.NewContext()
			tx.BeginTx()

			sp := tx.TakeSavepoint()
			if _, _, err := tx.GetSnapshot("k"); err != nil {
				t.Fatal(err)
			}

			if rollback {
				tx.RestoreSavepoint(sp)

				if _, _, err := tx.GetSnapshot("k"); err != nil {
					t.Fatal(err)
				}
			}

			if err := tx.Emit(scalarSet("unrelated", "must not commit")); err != nil {
				t.Fatal(err)
			}

			other, write := Tip{99, 2}, Tip{99, 1}
			incoming := scalarSet("k", "other")
			incoming.TxnId = "remote"
			incoming.Deps = toPbRefs([]Tip{p})
			putCutEffects(t, e, map[Tip]*pb.Effect{write: incoming})

			bind := remoteWriteBind(other, write, []Tip{p})
			if _, err := e.HandleRemote(&pb.OffsetNotify{Key: bind.GetKey(), Origin: toPbRef(other), EffectData: wireEffect(bind)}); err != nil {
				t.Fatal(err)
			}

			if !e.index.Contains("k").Contains(other) {
				t.Fatal("response before installation")
			}

			if err := tx.Flush(); !errors.Is(err, ErrTxnAborted) {
				t.Fatalf("stale writer: %v", err)
			}

			if result, _, _, err := e.GetSnapshot("unrelated"); err != nil || result != nil {
				t.Fatalf("leaked write: %v %v", result, err)
			}
		})
	}
}
