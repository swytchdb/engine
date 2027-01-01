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

package bplus

import (
	"fmt"
	"testing"

	"github.com/swytchdb/engine/keytrie"
)

func TestTreeReferenceToIndependentDescriptor(t *testing.T) {
	e := testEngine(t)
	catalogAddress := keytrie.LogicalAddress("catalog")
	indexAddress := keytrie.InternalKey("objects", "index-42")

	c := e.NewContext()
	defer c.Abort()

	c.BeginTx()

	catalog, err := Create(c, catalogAddress, Options{MaxKeys: 3})
	if err != nil {
		t.Fatal(err)
	}

	index, err := Create(c, indexAddress, Options{MaxKeys: 3})
	if err != nil {
		t.Fatal(err)
	}

	for _, tree := range []*Tree{catalog, index} {
		if err := tree.Initialize(c); err != nil {
			t.Fatal(err)
		}
	}

	if err := catalog.Put(c, []byte("animals"), []byte(indexAddress)); err != nil {
		t.Fatal(err)
	}

	want := make(map[string][]byte)

	for i := range 24 {
		key := fmt.Sprintf("animal/%02d", i)

		want[key] = []byte(key)
		if err := index.Put(c, []byte(key), want[key]); err != nil {
			t.Fatal(err)
		}
	}

	flush(t, c)

	c = e.NewContext()
	defer c.Abort()

	address, found, err := Open(catalogAddress).Get(c, []byte("animals"))
	if err != nil || !found || string(address) != indexAddress {
		t.Fatalf("stored reference: %q %t %v", address, found, err)
	}

	index = Open(string(address))
	if err := index.Put(c, []byte("animal/03"), []byte("updated")); err != nil {
		t.Fatal(err)
	}

	if found, err := index.Delete(c, []byte("animal/04")); err != nil || !found {
		t.Fatalf("delete through reference: %t %v", found, err)
	}

	flush(t, c)

	want["animal/03"] = []byte("updated")
	delete(want, "animal/04")

	if stats := assertContents(t, e, Open(indexAddress), want); stats.Height < 2 {
		t.Fatal("test did not exercise page splits")
	}

	assertContents(t, e, Open(catalogAddress), map[string][]byte{"animals": []byte(indexAddress)})

	c = e.NewContext()
	defer c.Abort()

	if err := catalog.Put(c, []byte("animals"), []byte("aborted")); err != nil {
		t.Fatal(err)
	}

	if err := index.Put(c, []byte("animal/03"), []byte("aborted")); err != nil {
		t.Fatal(err)
	}

	c.Abort()
	assertContents(t, e, Open(indexAddress), want)
	assertContents(t, e, Open(catalogAddress), map[string][]byte{"animals": []byte(indexAddress)})
}
