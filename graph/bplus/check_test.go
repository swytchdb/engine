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
	"bytes"
	"fmt"

	"github.com/swytchdb/engine/effects"
)

// treeStats is diagnostic state used only by tests.
type treeStats struct{ Nodes, Leaves, Entries, Height int }

// checkTree walks the whole tree in one view, validating occupancy, separators,
// parent links, leaf depth, and both leaf-sibling directions. Normal operations
// never perform this whole-tree walk.
func checkTree(t *Tree, c *effects.Context) (treeStats, error) {
	o, err := t.operation(c)
	if err != nil {
		return treeStats{}, err
	}

	var stats treeStats

	seen := make(map[string]bool)

	var (
		leaves []*node
		walk   func(string, string, int, []byte, []byte) ([]byte, []byte, error)
	)

	walk = func(address, parent string, depth int, lower, upper []byte) ([]byte, []byte, error) {
		if seen[address] {
			return nil, nil, fmt.Errorf("%w: multiply referenced/cyclic page", ErrCorrupt)
		}

		seen[address] = true

		n, err := o.load(address)
		if err != nil {
			return nil, nil, err
		}

		stats.Nodes++

		if n.Parent != parent {
			return nil, nil, fmt.Errorf("%w: parent link", ErrCorrupt)
		}

		for _, key := range n.Keys {
			if lower != nil && bytes.Compare(key, lower) < 0 || upper != nil && bytes.Compare(key, upper) >= 0 {
				return nil, nil, fmt.Errorf("%w: key %x outside routing interval [%x,%x)", ErrCorrupt, key, lower, upper)
			}
		}

		if !t.v2 && parent != "" && len(n.Keys) < o.minimum(n) {
			return nil, nil, fmt.Errorf("%w: page underflow", ErrCorrupt)
		}

		if n.Leaf {
			if stats.Height != 0 && stats.Height != depth {
				return nil, nil, fmt.Errorf("%w: unequal leaf depths", ErrCorrupt)
			}

			stats.Height = depth
			stats.Leaves++
			stats.Entries += len(n.Keys)

			leaves = append(leaves, n)
			if len(n.Keys) == 0 {
				if !t.v2 && parent != "" {
					return nil, nil, fmt.Errorf("%w: empty nonroot leaf", ErrCorrupt)
				}

				return nil, nil, nil
			}

			return n.Keys[0], n.Keys[len(n.Keys)-1], nil
		}

		if n.Prev != "" || n.Next != "" || len(n.Keys) == 0 {
			return nil, nil, fmt.Errorf("%w: internal page shape", ErrCorrupt)
		}

		var minimum, maximum []byte

		for i, child := range n.Children {
			lo, hi := lower, upper
			if i > 0 {
				lo = n.Keys[i-1]
			}

			if i < len(n.Keys) {
				hi = n.Keys[i]
			}

			low, high, err := walk(child, n.address, depth+1, lo, hi)
			if err != nil {
				return nil, nil, err
			}

			if i == 0 {
				minimum = low
			} else if !t.v2 && (!bytes.Equal(n.Keys[i-1], low) || bytes.Compare(maximum, low) >= 0) {
				return nil, nil, fmt.Errorf("%w: separator or child range", ErrCorrupt)
			}

			maximum = high
		}

		return minimum, maximum, nil
	}
	if _, _, err := walk(t.RootAddress(), "", 1, nil, nil); err != nil {
		return treeStats{}, err
	}

	for i, n := range leaves {
		prev, next := "", ""
		if i > 0 {
			prev = leaves[i-1].address
		}

		if i+1 < len(leaves) {
			next = leaves[i+1].address
		}

		if n.Prev != prev || n.Next != next {
			return treeStats{}, fmt.Errorf("%w: sibling chain", ErrCorrupt)
		}
	}

	return stats, nil
}
