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
