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

// LatchedMapField adds default writes to the ordinary map operations.
type LatchedMapField[T any] struct{ MapField[T] }

func LatchedMapType[T any](codec Codec[T]) Type[*LatchedMapField[T]] {
	return Type[*LatchedMapField[T]]{New: func() *LatchedMapField[T] {
		return &LatchedMapField[T]{MapField[T]{encode: codec.Encode, decode: codec.Decode}}
	}}
}

func (m *LatchedMapField[T]) SetLatched(key string, value T) {
	d := m.encode(value)
	d.Merge = pb.MergeRule_LATCH
	m.scope.ApplyField(key, d)
}

// LatchedLexicalMapField supports default writes and lexical seeks on one map.
type LatchedLexicalMapField[T any] struct{ LexicalMapField[T] }

func LatchedLexicalMapType[T any](codec Codec[T]) Type[*LatchedLexicalMapField[T]] {
	return Type[*LatchedLexicalMapField[T]]{New: func() *LatchedLexicalMapField[T] { return &LatchedLexicalMapField[T]{LexicalMapField[T]{codec: codec}} }}
}

func (m *LatchedLexicalMapField[T]) SetLatched(key string, value T) {
	d := m.codec.Encode(value)
	d.Merge = pb.MergeRule_LATCH
	d.LexicalOrder = true
	m.scope.ApplyField(key, d)
}
