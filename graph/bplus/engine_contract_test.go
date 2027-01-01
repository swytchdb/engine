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
	"testing"

	"github.com/swytchdb/engine/keytrie"
)

func TestCreateAndInitializeInCallerTransaction(t *testing.T) {
	e := testEngine(t)

	c := e.NewContext()
	defer c.Abort()

	c.BeginTx()

	address := keytrie.InternalKey("objects", "independent-index")

	tree, err := Create(c, address, Options{MaxKeys: 3})
	if err != nil {
		t.Fatal(err)
	}

	if err := tree.Initialize(c); err != nil {
		t.Fatal(err)
	}

	if err := tree.Put(c, []byte("cat"), []byte("mammal")); err != nil {
		t.Fatal(err)
	}

	flush(t, c)
	assertContents(t, e, Open(address), map[string][]byte{"cat": []byte("mammal")})
}
