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
