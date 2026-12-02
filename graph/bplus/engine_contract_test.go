package bplus

import (
	"testing"

	"github.com/swytchdb/engine/keytrie"
)

func TestCreateAndInitializeInCallerTransaction(t *testing.T) {
	e := testEngine(t)

	c := e.NewContext()
	defer c.Abort()

	c.BeginTx()

	address := keytrie.InternalKey("objects", "independent-index")

	tree, err := Create(c, address, Options{MaxKeys: 3})
	if err != nil {
		t.Fatal(err)
	}

	if err := tree.Initialize(c); err != nil {
		t.Fatal(err)
	}

	if err := tree.Put(c, []byte("cat"), []byte("mammal")); err != nil {
		t.Fatal(err)
	}

	flush(t, c)
	assertContents(t, e, Open(address), map[string][]byte{"cat": []byte("mammal")})
}
