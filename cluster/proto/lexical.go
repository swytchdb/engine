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

package proto

import (
	"bytes"
	"slices"
)

// SearchElementID returns the lower bound and whether id occurs in a lexical collection.
func SearchElementID(elements []*ReducedElement, id []byte) (int, bool) {
	return slices.BinarySearchFunc(elements, id, func(el *ReducedElement, id []byte) int { return bytes.Compare(el.GetData().GetId(), id) })
}

// LexicalElements borrows the sorted slice of a lexical collection. Reading
// an ordinary keyed snapshot through a lexical map orders its existing entries.
func (r *ReducedEffect) LexicalElements() []*ReducedElement {
	if len(r.GetNetAdds()) == 0 {
		return r.GetOrderedElements()
	}

	elements := make([]*ReducedElement, 0, len(r.GetNetAdds()))
	for _, el := range r.GetNetAdds() {
		elements = append(elements, el)
	}

	slices.SortFunc(elements, func(a, b *ReducedElement) int { return bytes.Compare(a.GetData().GetId(), b.GetData().GetId()) })

	return elements
}
