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

import "strings"

// Range callbacks can mutate the trie. A walk can finish on a detached path
// and has weak consistency with concurrent updates.
func (c *Critbit[T]) rangeKeys(prefix, after string, hasAfter bool, logical bool, fn func(string) bool) {
	c.rangeLeaves(prefix, after, hasAfter, logical, false, fn)
}

// RangeDataInternal visits addresses with attached payloads, including
// those whose first frontier is still being prepared.
func (c *Critbit[T]) RangeDataInternal(fn func(string) bool) {
	c.rangeLeaves("", "", false, false, true, fn)
}

func (c *Critbit[T]) rangeLeaves(prefix, after string, hasAfter, logical, data bool, fn func(string) bool) {
	if fn == nil || c.closed.Load() {
		return
	}

	root := c.findPrefixSubtree(c.root.Load(), prefix)
	walkLeaves(root, after, hasAfter, 0, func(leaf *critNode[T]) bool {
		visible := !leaf.isDeleted()
		if data {
			visible = leaf.data.Load() != nil
		}

		if !visible || !strings.HasPrefix(leaf.key, prefix) {
			return true
		}

		if logical {
			return fn(c.logicalLeafKey(leaf))
		}

		return fn(leaf.key)
	})
}

// walkLeaves visits linked leaves, including ghosts and pending keys, in
// ascending (0) or descending (1) order. A bounded walk starts strictly
// beyond boundary, even when the boundary key has since been unlinked.
// It returns false when visit stops the walk.
func walkLeaves[T any](root *critNode[T], boundary string, bounded bool, direction int, visit func(*critNode[T]) bool) bool {
	if root == nil {
		return true
	}

	stack := make([]*critNode[T], 0, 64)

	if bounded {
		node := root
		for !node.isLeaf {
			stack = append(stack, node)
			node = node.child[getDirection(boundary, node.bytePos, node.otherbits)].Load()
		}

		// If the boundary is absent, ascend to its insertion point. The
		// entire subtree there lies on the same side of the boundary.
		include := false

		if node.key != boundary {
			pos, bits := findCritBit(boundary, node.key)
			include = getDirection(node.key, pos, bits) != direction

			for len(stack) > 0 {
				parent := stack[len(stack)-1]
				if shouldInsertBefore(parent.bytePos, parent.otherbits, pos, bits) {
					break
				}

				node = parent
				stack = stack[:len(stack)-1]
			}
		}

		// Keep only the unvisited siblings on the way back up.
		path := stack
		stack = stack[:0]

		for _, parent := range path {
			if getDirection(boundary, parent.bytePos, parent.otherbits) == direction {
				stack = append(stack, parent.child[1-direction].Load())
			}
		}

		if include {
			stack = append(stack, node)
		}
	} else {
		stack = append(stack, root)
	}

	for len(stack) > 0 {
		node := stack[len(stack)-1]

		stack = stack[:len(stack)-1]
		if !node.isLeaf {
			stack = append(stack, node.child[1-direction].Load(), node.child[direction].Load())
		} else if !visit(node) {
			return false
		}
	}

	return true
}
