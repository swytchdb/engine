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

package graph

import (
	"slices"
	"sync"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func TestGraphReferencesIndependentAddresses(t *testing.T) {
	e := scalarTestEngine(t)
	anchor := keytrie.InternalKey("objects", "catalog")
	target := keytrie.InternalKey("elsewhere", "another-graph")
	valueAddress := keytrie.LogicalAddress("shared-value")

	var (
		mu    sync.Mutex
		binds [][]string
	)

	e.SetOnLocalEffect(func(_ effects.Tip, effect *pb.Effect) {
		if bind := effect.GetTxnBind(); bind != nil {
			addresses := make([]string, 0, len(bind.GetKeys()))
			for _, key := range bind.GetKeys() {
				addresses = append(addresses, string(key.GetKey()))
			}

			mu.Lock()

			binds = append(binds, addresses)
			mu.Unlock()
		}
	})
	defer e.SetOnLocalEffect(nil)

	c := e.NewContext()
	defer c.Abort()

	c.BeginTx()

	g := CreateGraph(anchor, "catalog")
	other := CreateGraph(target, "independent")
	g.GetDescriptor().AddEntryPoint("graph", target)
	g.GetDescriptor().AddEntryPoint("value", valueAddress)
	other.GetDescriptor().AddEntryPoint("shared", valueAddress)

	n := g.CreateNode(valueAddress, NewString("initial"))
	if string(n.Address()) != valueAddress {
		t.Fatal("CreateNode changed the supplied address")
	}

	for _, graph := range []*Graph{g, other} {
		if err := graph.Flush(c); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	boundTogether := slices.ContainsFunc(binds, func(addresses []string) bool {
		return slices.Contains(addresses, anchor) && slices.Contains(addresses, target) && slices.Contains(addresses, valueAddress)
	})
	mu.Unlock()

	if !boundTogether {
		t.Fatal("creation did not bind the independently addressed objects")
	}

	c = e.NewContext()
	defer c.Abort()

	c.BeginTx()

	snap, tips, err := c.GetSnapshotInternal(anchor)
	if err != nil {
		t.Fatal(err)
	}

	g, err = GraphFromSnapshot(anchor, snap, tips)
	if err != nil {
		t.Fatal(err)
	}

	reference := string(g.GetDescriptor().GetEntryPoint("graph"))
	if reference != target {
		t.Fatal("graph reference changed the target address")
	}

	snap, tips, err = c.GetSnapshotInternal(reference)
	if err != nil {
		t.Fatal(err)
	}

	other, err = GraphFromSnapshot(reference, snap, tips)
	if err != nil {
		t.Fatal(err)
	}

	shared := string(other.GetDescriptor().GetEntryPoint("shared"))
	if shared != valueAddress || string(g.GetDescriptor().GetEntryPoint("value")) != shared {
		t.Fatal("references to the same object acquired different addresses")
	}

	n, err = other.GetNode(shared, c, StringType)
	if err != nil || n.Value().Value() != "initial" {
		t.Fatalf("read independent object: %v %v", n, err)
	}

	n.Value().Append(" updated")

	if err := other.Flush(c); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	// The application boundary still sees this object's original logical name.
	snap, _, _, err = e.GetSnapshot("shared-value")
	if err != nil || string(FieldSnapshot(snap, valueKey).GetScalar().Decompress()) != "initial updated" {
		t.Fatalf("updated object at original address: %v %v", snap, err)
	}
}
