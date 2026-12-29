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
	"github.com/swytchdb/engine/keytrie"
)

func TestCreationOwnershipReleasesCapacity(t *testing.T) {
	p := newHistory()

	bind := &pb.TransactionalBindEffect{}
	for i := range 128 {
		bind.Keys = append(bind.Keys, &pb.TransactionalBindEffect_KeyBind{Key: []byte(keytrie.LogicalAddress(fmt.Sprintf("key-%d", i)))})
	}
	// Repeated key declarations must still take only one ownership reference.
	bind.Keys = append(bind.Keys, bind.GetKeys()[0])
	eff := &pb.Effect{IKey: []byte(keytrie.LogicalAddress("")), Kind: &pb.Effect_TxnBind{TxnBind: bind}}

	tip := Tip{1, 1}
	if err := p.Put(tip, eff); err != nil {
		t.Fatal(err)
	}

	if len(p.vertex(tip).projections) != 128 {
		t.Fatal("duplicate key acquired a second projection")
	}

	for _, key := range bind.GetKeys()[:127] {
		p.detach(string(key.GetKey()), tip)
	}

	var count, capacity int
	for i := range p.admissionShards {
		count += len(p.admissionShards[i].entries)
		capacity += p.admissionShards[i].capacity
	}

	if count != 1 || capacity > 8 {
		t.Fatalf("one remaining owner retained %d entries and capacity %d", count, capacity)
	}

	p.detach(string(bind.GetKeys()[127].GetKey()), tip)

	for i := range p.admissionShards {
		if s := &p.admissionShards[i]; s.entries != nil || s.capacity != 0 {
			t.Fatal("released ownership retained shard storage")
		}
	}

	if p.EntryCount() != 0 || p.vertexBytes.Load() != 0 {
		t.Fatal("released vertex retained storage or accounting")
	}
}

func TestDurabilityReingestionWinsConcurrentReclaim(t *testing.T) {
	p := newHistory()

	for i := range 256 {
		tip := Tip{71, uint64(i) * 64}

		eff := &pb.Effect{IKey: []byte(keytrie.LogicalAddress("race"))}
		if err := p.PutSizedCache(tip, eff, 0); err != nil {
			t.Fatal(err)
		}

		start := make(chan struct{})
		done := make(chan error, 2)

		go func() { <-start; p.discardStaged(tip); done <- nil }()
		go func() { <-start; done <- p.Put(tip, eff) }()

		close(start)

		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}

		_, ok := p.nodes.Load(tip)
		if !ok || !p.containsProjection(keytrie.LogicalAddress("race"), tip) {
			t.Fatalf("successful re-ingestion lost to reclaim: %v", tip)
		}
	}
}

func TestDetachedAdmissionKeepsSharedBindUntilLastRelease(t *testing.T) {
	p := newHistory()
	tip := Tip{1, 2}
	a, b := keytrie.LogicalAddress("a"), keytrie.LogicalAddress("b")
	bind := &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{
		{Key: []byte(a)}, {Key: []byte(b)},
	}}

	eff := &pb.Effect{Kind: &pb.Effect_TxnBind{TxnBind: bind}}
	if err := p.Put(tip, eff); err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{a, b} {
		admission, ok := p.DetachAdmission(key, nil)
		if !ok || admission == nil {
			t.Fatal("missing admission")
		}

		if got, ok := p.residentEffect(tip); !ok || got != eff {
			t.Fatal("detaching lost a pending reference")
		}

		p.ReleaseAdmission(key, admission)

		if _, ok := p.residentEffect(tip); ok != (key == a) {
			t.Fatalf("unexpected residency after releasing %q", key)
		}
	}
}
