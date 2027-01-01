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

package keytrie

import "sync/atomic"

// unlinkLeaf splices out the leaf and its parent under mutationMu. A reader
// that already loaded either node can still follow every link it observed.
func (c *Critbit[T]) unlinkLeaf(leaf *critNode[T]) bool {
	link := &c.root

	var (
		parentLink *atomic.Pointer[critNode[T]]
		parent     *critNode[T]
		dir        int
	)

	node := link.Load()
	for node != nil && !node.isLeaf {
		parentLink, parent = link, node
		dir = getDirection(leaf.key, node.bytePos, node.otherbits)
		link = &node.child[dir]
		node = link.Load()
	}

	if node != leaf {
		return false
	}

	if parent == nil {
		c.root.Store(nil)
	} else {
		parentLink.Store(parent.child[1-dir].Load())
	}

	c.leaves.Add(-1)
	c.extraBytes.Add(-c.keyBytes(leaf.key))
	c.releaseLeafKey(leaf)

	return true
}
