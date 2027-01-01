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

package testmodel

import (
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func TestGeneratedLatchedWrites(t *testing.T) {
	e := effects.NewTestEngine()

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	c := e.NewContext()
	c.BeginTx()

	value := NewDefaults()
	value.SetLabel("").SetLabelLatched("new").SetCountLatched(10).AddCount(2)
	entries := value.Values()
	entries.SetLatched("z", []byte("last"))
	entries.SetLatched("a", nil)
	entries.SetLatched("a", []byte("ignored"))
	entries.Set("m", []byte("middle"))
	entries.Remove("z")
	entries.SetLatched("z", []byte("restored"))
	value.Flags().SetLatched("default", false)
	value.Flags().SetLatched("default", true)

	if err := value.Emit("defaults", c, nil); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	state, _, _, err := e.GetSnapshot("defaults")
	if err != nil {
		t.Fatal(err)
	}

	wire, err := effects.MarshalEffect(&pb.Effect{Key: []byte("defaults"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: state}}})
	if err != nil {
		t.Fatal(err)
	}

	var restored pb.Effect
	if err := effects.UnmarshalEffect(wire, &restored); err != nil {
		t.Fatal(err)
	}

	seed := restored.GetSnapshot().GetState()

	got, err := DefaultsFromSnap(seed)
	if err != nil {
		t.Fatal(err)
	}

	if got.Count() != 12 || got.Label() != "" {
		t.Fatal(got.Count(), got.Label())
	}

	if flag, ok := got.Flags().Get("default"); !ok || flag {
		t.Fatal(flag, ok)
	}

	part := seed.GetPartitions()["values"]
	if part.GetMerge() != pb.MergeRule_LEXICAL || len(part.GetOrderedElements()) != 3 {
		t.Fatal(part)
	}

	for i, want := range []struct {
		k, v string
		rule pb.MergeRule
	}{{"a", "", pb.MergeRule_LATCH}, {"m", "middle", pb.MergeRule_LAST_WRITE_WINS}, {"z", "restored", pb.MergeRule_LATCH}} {
		d := part.GetOrderedElements()[i].GetData()
		if string(d.GetId()) != want.k || string(d.Decompress()) != want.v || d.GetMerge() != want.rule {
			t.Fatal(d)
		}
	}

	got.SetCount(0).SetCountLatched(7)

	if got.Count() != 0 {
		t.Fatal(got.Count())
	}

	got.Values().SetLatched("m", nil)
	got.Values().Set("a", []byte("changed"))

	if v, _ := got.Values().Get("m"); string(v) != "middle" {
		t.Fatal(v)
	}

	if v, _ := got.Values().Get("a"); string(v) != "changed" {
		t.Fatal(v)
	}
}
