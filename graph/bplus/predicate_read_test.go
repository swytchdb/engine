package bplus

import (
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func TestV2RoutingAndPredicateReads(t *testing.T) {
	tree, e := newV2(t, 3)
	for _, key := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		c := e.NewContext()
		if err := tree.Put(c, []byte(key), []byte(key)); err != nil {
			t.Fatal(err)
		}

		flush(t, c)
	}

	counts := map[string]int{}

	var noops int

	e.SetOnLocalEffect(func(_ effects.Tip, eff *pb.Effect) {
		if eff.GetNoop() != nil {
			noops++
		}

		if eff.GetObservation() != nil {
			counts[string(eff.GetIKey())]++
		}
	})
	defer e.SetOnLocalEffect(nil)

	c := e.NewContext()
	for _, key := range []string{"a", "aa", "a", "aa"} {
		_, ok, err := tree.Get(c, []byte(key))
		if err != nil || ok != (key == "a") {
			t.Fatalf("get %s: %v %v", key, ok, err)
		}
	}

	flush(t, c)

	if noops != 0 || counts[tree.RootAddress()] != 0 || counts[tree.key] != 0 || len(counts) != 1 {
		t.Fatalf("NOOPs=%d predicates=%v", noops, counts)
	}

	for _, n := range counts {
		if n != 2 {
			t.Fatalf("leaf predicates=%d", n)
		}
	}
}

func TestV2ObservationSurvivesSplit(t *testing.T) {
	tree, e := newV2(t, 3)
	for _, key := range []string{"a", "b", "c", "d"} {
		c := e.NewContext()
		if err := tree.Put(c, []byte(key), []byte(key)); err != nil {
			t.Fatal(err)
		}

		flush(t, c)
	}

	reader := e.NewContext()
	if _, ok, err := tree.Get(reader, []byte("e")); err != nil || ok {
		t.Fatal(ok, err)
	}

	writer := e.NewContext()
	if err := tree.Put(writer, []byte("e"), []byte("e")); err != nil {
		t.Fatal(err)
	}

	flush(t, writer)

	if err := reader.Flush(); !errors.Is(err, effects.ErrTxnAborted) {
		t.Fatalf("stale gap read across split: %v", err)
	}
}

func TestV2SavepointRetainsDistinctPredicates(t *testing.T) {
	tree, e := newV2(t, 32)
	for _, key := range []string{"a", "b", "c"} {
		c := e.NewContext()
		if err := tree.Put(c, []byte(key), []byte("0")); err != nil {
			t.Fatal(err)
		}

		flush(t, c)
	}
	// Both transactions read a before their savepoint. The second reads
	// are distinct predicates on that same leaf and determine the writes.
	prepare := func(read, write string) *effects.Context {
		t.Helper()

		c := e.NewContext()
		get := func(key string) {
			value, ok, err := tree.Get(c, []byte(key))
			if err != nil || !ok || string(value) != "0" {
				t.Fatal(key, value, ok, err)
			}
		}
		get("a")

		sp := c.TakeSavepoint()

		get(read)
		c.RestoreSavepoint(sp)

		if err := tree.Put(c, []byte(write), []byte("1")); err != nil {
			t.Fatal(err)
		}

		return c
	}
	a, b := prepare("b", "c"), prepare("c", "b")
	flush(t, a)

	if err := b.Flush(); !errors.Is(err, effects.ErrTxnAborted) {
		t.Fatalf("write skew after savepoint rollback: %v", err)
	}
}
