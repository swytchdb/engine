package graph

import (
	"maps"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestLexicalMapSnapshotSeek(t *testing.T) {
	decoded := 0
	codec := Int64Codec
	codec.Decode = func(d *pb.DataEffect) int64 {
		decoded++

		return d.GetIntVal()
	}
	typ := LexicalMapType(codec)

	m := typ.New()
	for i, k := range []string{"z", "\xff", "a", ""} {
		m.Set(k, int64(i))
	}

	state := m.Runtime().Snapshot()
	if state.GetCollection() != pb.CollectionKind_KEYED || state.GetMerge() != pb.MergeRule_LEXICAL || len(state.GetNetAdds()) != 0 || len(state.GetOrderedElements()) != 4 {
		t.Fatalf("lexical map storage: %v", state)
	}

	loaded, err := typ.FromSnapshot(state)
	if err != nil {
		t.Fatal(err)
	}

	c := loaded.SeekGE("b")
	if !c.Valid() || c.Key() != "z" || loaded.Len() != 4 || decoded != 0 {
		t.Fatal("seek or size decoded a payload")
	}

	if v, ok := loaded.Get("b"); ok || v != 0 || decoded != 0 {
		t.Fatal("missing key")
	}

	if v, ok := loaded.Floor("b"); !ok || v != 2 || decoded != 1 {
		t.Fatal("floor")
	}

	loaded.Remove("z")
	loaded.Set("\xff", 42)

	if c.Value() != 0 {
		t.Fatal("old cursor changed after removal")
	}

	c.Next()

	if c.Key() != "\xff" || c.Value() != 1 {
		t.Fatal("old cursor changed after replacement")
	}

	c.Next()

	if c.Valid() {
		t.Fatal("cursor overran end")
	}

	if v, ok := loaded.Get("\xff"); !ok || v != 42 || decoded != 4 {
		t.Fatalf("get %v %v, decoded %d", v, ok, decoded)
	}

	if _, ok := loaded.Get("z"); ok {
		t.Fatal("removed key survived")
	}

	if v, ok := loaded.Get(""); !ok || v != 3 {
		t.Fatal("missing empty key")
	}
}

func TestLexicalMapReadsExistingSnapshots(t *testing.T) {
	old := NewMap(StringCodec)
	old.Set("c", "three").Set("a", "one")

	list := LexicalListType(StringCodec).New()
	list.Put([]byte("c"), "three")
	list.Put([]byte("a"), "one")

	for _, source := range []Value{old, list} {
		m, err := LexicalMapType(StringCodec).FromSnapshot(source.Runtime().Snapshot())
		if err != nil {
			t.Fatal(err)
		}

		if m.Len() != 2 {
			t.Fatal(m.Len())
		}

		if v, ok := m.Get("c"); !ok || v != "three" {
			t.Fatal(v, ok)
		}

		m.Set("b", "two")
		m.Remove("a")

		c := m.SeekGE("")
		if c.Key() != "b" || c.Value() != "two" {
			t.Fatal("first entry")
		}

		c.Next()

		if c.Key() != "c" {
			t.Fatal("lost existing entry")
		}
	}
}

func TestMapReadsLexicalSnapshot(t *testing.T) {
	lexical := LexicalMapType(StringCodec).New()
	lexical.Set("b", "two")
	lexical.Set("a", "one")

	m, err := MapType(StringCodec).FromSnapshot(lexical.Runtime().Snapshot())
	if err != nil {
		t.Fatal(err)
	}

	if got, ok := m.Get("a"); !ok || got != "one" {
		t.Fatal(got, ok)
	}

	if !maps.Equal(m.Values(), map[string]string{"a": "one", "b": "two"}) {
		t.Fatal(m.Values())
	}

	m.Remove("b").Set("c", "three")

	if !maps.Equal(m.Values(), map[string]string{"a": "one", "c": "three"}) {
		t.Fatal(m.Values())
	}
}
