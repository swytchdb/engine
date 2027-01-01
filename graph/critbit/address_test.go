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

package critbit

import (
	"testing"

	"github.com/swytchdb/engine/graph"
	"github.com/swytchdb/engine/keytrie"
)

func TestInternalDescriptorAddress(t *testing.T) {
	e := testEngine(t)
	address := keytrie.InternalKey("objects", "lookup-42")
	c := testContext(t, e)
	c.BeginTx()

	tree := Create(address, graph.StringType)
	for _, key := range []string{"ant", "cat", "dog"} {
		if err := tree.Insert(key, graph.NewString(key)); err != nil {
			t.Fatal(err)
		}
	}

	commit(t, tree, c)

	c = testContext(t, e)
	c.BeginTx()

	tree, err := Open(address, c, graph.StringType)
	if err != nil {
		t.Fatal(err)
	}

	requireValue(t, tree, "cat", "cat")

	if err := tree.Insert("cat", graph.NewString("updated")); err != nil {
		t.Fatal(err)
	}

	commit(t, tree, c)

	c = testContext(t, e)

	tree, err = Open(address, c, graph.StringType)
	if err != nil {
		t.Fatal(err)
	}

	entries, err := tree.Scan("ant", "dog", 0)
	if err != nil || len(entries) != 2 || entries[0].Key != "ant" || entries[1].Key != "cat" || entries[1].Value.Value() != "updated" {
		t.Fatalf("scan internal index: %v %v", entries, err)
	}
}
