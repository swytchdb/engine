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

func TestGraphDurabilityTransactions(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	for _, key := range []string{"a", "b"} {
		durableSet(t, e, key, "old")
	}

	c := e.NewContext()
	c.BeginTx()

	for _, key := range []string{"a", "b"} {
		if err := c.Emit(scalarSet(key, "committed")); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{"a", "b"} {
		if got := durableValue(t, e, key); got != "committed" {
			t.Fatal(key, got)
		}
	}

	c.BeginTx()

	for _, key := range []string{"a", "b"} {
		if err := c.Emit(scalarSet(key, "aborted")); err != nil {
			t.Fatal(err)
		}
	}

	c.Abort()

	for _, key := range []string{"a", "b"} {
		if got := durableValue(t, e, key); got != "committed" {
			t.Fatal(key, got)
		}
	}
}

func TestGraphDurabilityIndependentCompaction(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	stopMemoryGovernorForTest(e)
	c := e.NewContext()
	c.BeginTx()

	for _, key := range []string{"a", "b"} {
		if err := c.Emit(scalarSet(key, "shared")); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	var shared Tip

	for _, head := range publishedTips(t, e, "a").Tips() {
		e.VisitAncestry("a", head, func(id Tip, eff *pb.Effect, _ bool) bool {
			if eff.GetTxnBind() != nil {
				shared = id

				return false
			}

			return true
		})
	}

	if shared == (Tip{}) {
		t.Fatal("no bind")
	}

	for i := range 4 {
		durableSet(t, e, "a", fmt.Sprint(i))

		state, tips, _, err := e.GetSnapshot("a")
		if err != nil {
			t.Fatal(err)
		}

		ctx := e.NewContext()
		if err = ctx.emitStateSnapshot(logicalAddress("a"), state, tips); err != nil {
			t.Fatal(err)
		}

		if err = ctx.Flush(); err != nil {
			t.Fatal(err)
		}

		ctx.Abort()

		if _, _, _, err = e.GetSnapshot("a"); err != nil {
			t.Fatal(err)
		}
	}

	if durableValue(t, e, "a") != "3" || durableValue(t, e, "b") != "shared" {
		t.Fatal("compaction changed data")
	}

	closeTestEngine(t, e)

	e = durableTestEngine(t, dir)
	if durableValue(t, e, "a") != "3" || durableValue(t, e, "b") != "shared" {
		t.Fatal("recovery changed data")
	}
}

func TestGraphDurabilityConflictAbort(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	for _, key := range []string{"a", "b"} {
		durableSet(t, e, key, "before")
	}

	tx := e.NewContext()

	tx.BeginTx()
	defer tx.Abort()

	durableSet(t, e, "a", "concurrent")

	for _, key := range []string{"a", "b"} {
		value, _, err := tx.GetSnapshot(key)
		if err != nil || string(value.GetScalar().GetRaw()) != "before" {
			t.Fatalf("frozen %s=%v: %v", key, value, err)
		}

		if err = tx.Emit(scalarSet(key, "must abort")); err != nil {
			t.Fatal(err)
		}
	}

	if err := tx.Flush(); !errors.Is(err, ErrTxnAborted) {
		t.Fatalf("conflicting transaction: %v", err)
	}

	tx.Abort()

	for key, want := range map[string]string{"a": "concurrent", "b": "before"} {
		if got := durableValue(t, e, key); got != want {
			t.Fatalf("%s=%s, want %s", key, got, want)
		}
	}
}
