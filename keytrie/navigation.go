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

import (
	"strings"
)

// FirstWithPrefixInternal returns the smallest raw key starting with prefix.
func (c *Critbit[T]) FirstWithPrefixInternal(prefix string, claim bool) (string, bool, ReleaseClaimFunc) {
	return c.seekPrefix(prefix, "", false, 0, claim, false)
}

// LastWithPrefixInternal returns the largest raw key starting with prefix.
func (c *Critbit[T]) LastWithPrefixInternal(prefix string, claim bool) (string, bool, ReleaseClaimFunc) {
	return c.seekPrefix(prefix, "", false, 1, claim, false)
}

// NextWithPrefixInternal returns the next raw key after after starting with prefix.
func (c *Critbit[T]) NextWithPrefixInternal(prefix, after string, claim bool) (string, bool, ReleaseClaimFunc) {
	return c.seekPrefix(prefix, after, strings.HasPrefix(after, prefix), 0, claim, false)
}

// PrevWithPrefixInternal returns the previous raw key before before starting with prefix.
func (c *Critbit[T]) PrevWithPrefixInternal(prefix, before string, claim bool) (string, bool, ReleaseClaimFunc) {
	return c.seekPrefix(prefix, before, strings.HasPrefix(before, prefix), 1, claim, false)
}

func (c *Critbit[T]) seekPrefix(prefix, boundary string, bounded bool, direction int, claim bool, logical bool) (string, bool, ReleaseClaimFunc) {
	if c.closed.Load() {
		return "", false, nil
	}

	subtree := c.findPrefixSubtree(c.root.Load(), prefix)

	var leaf *critNode[T]

	walkLeaves(subtree, boundary, bounded, direction, func(node *critNode[T]) bool {
		if node.isDeleted() || !strings.HasPrefix(node.key, prefix) {
			return true
		}

		leaf = node

		return false
	})

	if leaf == nil {
		return "", false, nil
	}

	key := leaf.key
	if logical {
		key = c.logicalLeafKey(leaf)
	}

	if claim {
		return key, true, noop
	}

	return key, true, nil
}
