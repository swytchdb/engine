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

package vertexpool

import (
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func TestCreationOwnershipReleasesCapacity(t *testing.T) {
	p := New()

	bind := &pb.TransactionalBindEffect{}
	for i := range 128 {
		bind.Keys = append(bind.Keys, &pb.TransactionalBindEffect_KeyBind{Key: []byte(keytrie.LogicalAddress(fmt.Sprintf("key-%d", i)))})
	}
	// Repeated key declarations must still take only one ownership reference.
	bind.Keys = append(bind.Keys, bind.GetKeys()[0])
	eff := &pb.Effect{IKey: []byte(keytrie.LogicalAddress("")), Kind: &pb.Effect_TxnBind{TxnBind: bind}}

	tip := Tip{1, 1}
	if err := p.Store(tip, eff, true, nil, false); err != nil {
		t.Fatal(err)
	}

	if !p.Incref(tip) {
		t.Fatal("failed to pin vertex")
	}

	v, _ := p.m.Load(tip)
	if v.refs.Load() != 129 {
		t.Fatalf("duplicate key acquired ownership: %d refs", v.refs.Load())
	}

	for _, key := range bind.GetKeys()[:127] {
		p.DecrefChainNode(string(key.GetKey()), tip)
	}

	var count, capacity int
	for i := range p.admissionShards {
		count += len(p.admissionShards[i].entries)
		capacity += p.admissionShards[i].capacity
	}

	if count != 1 || capacity > 8 {
		t.Fatalf("one remaining owner retained %d entries and capacity %d", count, capacity)
	}

	p.DecrefChainNode(string(bind.GetKeys()[127].GetKey()), tip)

	for i := range p.admissionShards {
		if s := &p.admissionShards[i]; s.entries != nil || s.capacity != 0 {
			t.Fatal("released ownership retained shard storage")
		}
	}

	if v.refs.Load() != 1 {
		t.Fatal("released ownership retained storage or consumed the independent pin")
	}

	p.Decref(tip)
	p.DrainReclaim()

	if p.EntryCount() != 0 || p.vertexBytes.Load() != 0 {
		t.Fatal("released vertex retained storage or accounting")
	}
}

func TestDurabilityReingestionWinsConcurrentReclaim(t *testing.T) {
	p := New()

	for i := range 256 {
		tip := Tip{71, uint64(i) * 64}

		eff := &pb.Effect{IKey: []byte(keytrie.LogicalAddress("race"))}
		if err := p.Store(tip, eff, false, nil, false); err != nil {
			t.Fatal(err)
		}

		v, _ := p.Lookup(tip)
		start := make(chan struct{})
		done := make(chan error, 2)

		go func() { <-start; p.claimAndDelete(tip, v); done <- nil }()
		go func() { <-start; done <- p.Store(tip, eff, true, nil, false) }()

		close(start)

		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}

		v, ok := p.Lookup(tip)
		if !ok || v.References() < 1 {
			t.Fatalf("successful re-ingestion lost to reclaim: %v", tip)
		}
	}
}

func TestDetachedAdmissionKeepsSharedBindUntilLastRelease(t *testing.T) {
	p := New()
	tip := Tip{1, 2}
	a, b := keytrie.LogicalAddress("a"), keytrie.LogicalAddress("b")
	bind := &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{
		{Key: []byte(a)}, {Key: []byte(b)},
	}}

	eff := &pb.Effect{Kind: &pb.Effect_TxnBind{TxnBind: bind}}
	if err := p.Store(tip, eff, true, nil, false); err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{a, b} {
		admission, ok := p.DetachAdmission(key, nil)
		if !ok || admission == nil {
			t.Fatal("missing admission")
		}

		p.DrainReclaim()

		if got, ok := p.Get(tip); !ok || got != eff {
			t.Fatal("detaching lost a pending reference")
		}

		p.ReleaseAdmission(key, admission)
		p.DrainReclaim()

		if _, ok := p.Get(tip); ok != (key == a) {
			t.Fatalf("unexpected residency after releasing %q", key)
		}
	}
}
