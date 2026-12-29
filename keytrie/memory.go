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
	"unsafe"

	"github.com/swytchdb/engine/memsize"
)

func tipSetBytes(tips *TipSet) int64 {
	if tips == nil {
		return 0
	}

	return memsize.Alloc(int64(unsafe.Sizeof(*tips))) + memsize.Alloc(int64(cap(tips.tips))*int64(unsafe.Sizeof(EffectRef{})))
}

func payloadBytes[T any](data *T) int64 {
	if data == nil {
		return 0
	}

	return memsize.Alloc(int64(unsafe.Sizeof(*data)))
}

// clearLeaf drops the trie's ownership of a frontier and payload. A reader
// may still hold either object independently.
func (c *Critbit[T]) clearLeaf(leaf *critNode[T], tips *TipSet) *T {
	data := leaf.data.Swap(nil)
	c.extraBytes.Add(-tipSetBytes(tips) - payloadBytes(data))
	c.addSize(leaf.key, -1)

	return data
}

func (c *Critbit[T]) keyBytes(key string) int64 {
	return memsize.Alloc(int64(len(key)))
}

// NodeBytes estimates the linked nodes. A nonempty binary crit-bit trie
// with n leaves has n-1 branches, including paths to ghosts and pending keys.
func (c *Critbit[T]) NodeBytes() int64 {
	n := c.leaves.Load()
	if n == 0 {
		return 0
	}

	return (2*n - 1) * memsize.Alloc(int64(unsafe.Sizeof(critNode[T]{})))
}

// ResidentBytes budgets the trie, linked nodes, cloned keys, current tip
// sets and payload headers. Shared key storage and payload contents are
// charged by their owners.
func (c *Critbit[T]) ResidentBytes() int64 {
	if c.closed.Load() {
		return 0
	}

	return int64(unsafe.Sizeof(*c)) + c.NodeBytes() + c.extraBytes.Load()
}
