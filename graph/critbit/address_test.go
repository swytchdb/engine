package critbit

import (
	"testing"

	"github.com/swytchdb/engine/graph"
	"github.com/swytchdb/engine/keytrie"
)

func TestInternalDescriptorAddress(t *testing.T) {
	e := testEngine(t)
	address := keytrie.InternalKey("objects", "lookup-42")
	c := testContext(t, e)
	c.BeginTx()

	tree := Create(address, graph.StringType)
	for _, key := range []string{"ant", "cat", "dog"} {
		if err := tree.Insert(key, graph.NewString(key)); err != nil {
			t.Fatal(err)
		}
	}

	commit(t, tree, c)

	c = testContext(t, e)
	c.BeginTx()

	tree, err := Open(address, c, graph.StringType)
	if err != nil {
		t.Fatal(err)
	}

	requireValue(t, tree, "cat", "cat")

	if err := tree.Insert("cat", graph.NewString("updated")); err != nil {
		t.Fatal(err)
	}

	commit(t, tree, c)

	c = testContext(t, e)

	tree, err = Open(address, c, graph.StringType)
	if err != nil {
		t.Fatal(err)
	}

	entries, err := tree.Scan("ant", "dog", 0)
	if err != nil || len(entries) != 2 || entries[0].Key != "ant" || entries[1].Key != "cat" || entries[1].Value.Value() != "updated" {
		t.Fatalf("scan internal index: %v %v", entries, err)
	}
}
