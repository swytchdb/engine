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
	p := &Engine{}

	bind := &pb.TransactionalBindEffect{}
	for i := range 128 {
		bind.Keys = append(bind.Keys, &pb.TransactionalBindEffect_KeyBind{Key: []byte(keytrie.LogicalAddress(fmt.Sprintf("key-%d", i)))})
	}
	// Repeated key declarations must still take only one ownership reference.
	bind.Keys = append(bind.Keys, bind.GetKeys()[0])
	eff := &pb.Effect{IKey: []byte(keytrie.LogicalAddress("")), Kind: &pb.Effect_TxnBind{TxnBind: bind}}

	tip := Tip{1, 1}
	if err := p.putFixture(tip, eff); err != nil {
		t.Fatal(err)
	}

	if p.VertexCount() != 128 {
		t.Fatal("duplicate key acquired a second projection")
	}

	for _, key := range bind.GetKeys()[:127] {
		p.detach(string(key.GetKey()), tip)
	}

	last := string(bind.GetKeys()[127].GetKey())
	if p.VertexCount() != 1 || !p.HasProjection(last, tip) {
		t.Fatal("removing sibling projections dropped the remaining bind")
	}

	p.detach(last, tip)

	if p.VertexCount() != 0 || p.vertexBytes.Load() != 0 {
		t.Fatal("released vertex retained storage or accounting")
	}
}
