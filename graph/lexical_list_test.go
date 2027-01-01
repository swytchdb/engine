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
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestLexicalListFieldMutations(t *testing.T) {
	var owner Composite

	list := Bind(&owner, "entries", LexicalListType(Int64Codec))
	id := []byte{0xff}
	list.Put(id, 1)
	id[0] = 0
	list.Put(id, 2)
	list.Put([]byte{0xff}, 3)
	list.Remove(id)

	batch := owner.getEffects()
	if len(batch) != 4 {
		t.Fatalf("got %d effects, want 4", len(batch))
	}

	for i, effect := range batch {
		data := effect.GetData()
		if string(effect.GetVirtual()) != "entries" || data.GetMerge() != pb.MergeRule_LEXICAL || data.GetCollection() != pb.CollectionKind_ORDERED {
			t.Fatalf("effect %d: %v", i, effect)
		}
	}

	var values []int64

	for id, value := range list.Entries {
		if !slices.Equal(id, []byte{0xff}) {
			t.Fatalf("unexpected ID %x", id)
		}

		values = append(values, value)
	}

	if !slices.Equal(values, []int64{3}) {
		t.Fatalf("values = %v, want [3]", values)
	}
}
