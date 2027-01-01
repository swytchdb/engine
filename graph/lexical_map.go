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

package graph

import pb "github.com/swytchdb/engine/cluster/proto"

// LexicalMapField uses unsigned string bytes as keys and iteration order.
type LexicalMapField[T any] struct {
	scope Composite
	codec Codec[T]
}

func LexicalMapType[T any](codec Codec[T]) Type[*LexicalMapField[T]] {
	return Type[*LexicalMapField[T]]{New: func() *LexicalMapField[T] { return &LexicalMapField[T]{codec: codec} }}
}
func (m *LexicalMapField[T]) Runtime() *Composite { return &m.scope }

func (m *LexicalMapField[T]) Set(key string, value T) {
	m.apply(key, m.codec.Encode(value))
}

func (m *LexicalMapField[T]) Remove(key string) {
	m.apply(key, &pb.DataEffect{Op: pb.EffectOp_REMOVE_OP})
}

func (m *LexicalMapField[T]) apply(key string, d *pb.DataEffect) {
	d.Id, d.Merge, d.Collection = []byte(key), pb.MergeRule_LEXICAL, pb.CollectionKind_KEYED
	m.scope.apply([]*pb.Effect{{Kind: &pb.Effect_Data{Data: d}}})
}

func (m *LexicalMapField[T]) Len() int {
	state := m.scope.current()

	return len(state.GetNetAdds()) + len(state.GetOrderedElements())
}

func (m *LexicalMapField[T]) Get(key string) (T, bool) {
	cursor, found := m.seek(key)
	if found {
		return cursor.Value(), true
	}

	var zero T

	return zero, false
}

// Floor returns the value at the greatest key less than or equal to key.
func (m *LexicalMapField[T]) Floor(key string) (T, bool) {
	c, found := m.seek(key)
	if !found {
		c.index--
	}

	if c.Valid() {
		return c.Value(), true
	}

	var zero T

	return zero, false
}

// SeekGE positions a cursor at the first key greater than or equal to key.
func (m *LexicalMapField[T]) SeekGE(key string) LexicalMapCursor[T] {
	c, _ := m.seek(key)

	return c
}

func (m *LexicalMapField[T]) seek(key string) (LexicalMapCursor[T], bool) {
	elems := m.scope.current().LexicalElements()
	i, ok := pb.SearchElementID(elems, []byte(key))

	return LexicalMapCursor[T]{elements: elems, index: i, decode: m.codec.Decode}, ok
}

// LexicalMapCursor borrows an immutable reduced view. Key and Value require
// a valid cursor. Only Value decodes a payload.
type LexicalMapCursor[T any] struct {
	elements []*pb.ReducedElement
	index    int
	decode   func(*pb.DataEffect) T
}

func (c LexicalMapCursor[T]) Valid() bool { return c.index >= 0 && c.index < len(c.elements) }
func (c LexicalMapCursor[T]) Key() string { return string(c.elements[c.index].GetData().GetId()) }
func (c LexicalMapCursor[T]) Value() T    { return c.decode(c.elements[c.index].GetData()) }
func (c *LexicalMapCursor[T]) Next()      { c.index++ }
