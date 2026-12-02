package bplus

import (
	"fmt"
	"testing"

	"github.com/swytchdb/engine/keytrie"
)

func TestTreeReferenceToIndependentDescriptor(t *testing.T) {
	e := testEngine(t)
	catalogAddress := keytrie.LogicalAddress("catalog")
	indexAddress := keytrie.InternalKey("objects", "index-42")

	c := e.NewContext()
	defer c.Abort()

	c.BeginTx()

	catalog, err := Create(c, catalogAddress, Options{MaxKeys: 3})
	if err != nil {
		t.Fatal(err)
	}

	index, err := Create(c, indexAddress, Options{MaxKeys: 3})
	if err != nil {
		t.Fatal(err)
	}

	for _, tree := range []*Tree{catalog, index} {
		if err := tree.Initialize(c); err != nil {
			t.Fatal(err)
		}
	}

	if err := catalog.Put(c, []byte("animals"), []byte(indexAddress)); err != nil {
		t.Fatal(err)
	}

	want := make(map[string][]byte)

	for i := range 24 {
		key := fmt.Sprintf("animal/%02d", i)

		want[key] = []byte(key)
		if err := index.Put(c, []byte(key), want[key]); err != nil {
			t.Fatal(err)
		}
	}

	flush(t, c)

	c = e.NewContext()
	defer c.Abort()

	address, found, err := Open(catalogAddress).Get(c, []byte("animals"))
	if err != nil || !found || string(address) != indexAddress {
		t.Fatalf("stored reference: %q %t %v", address, found, err)
	}

	index = Open(string(address))
	if err := index.Put(c, []byte("animal/03"), []byte("updated")); err != nil {
		t.Fatal(err)
	}

	if found, err := index.Delete(c, []byte("animal/04")); err != nil || !found {
		t.Fatalf("delete through reference: %t %v", found, err)
	}

	flush(t, c)

	want["animal/03"] = []byte("updated")
	delete(want, "animal/04")

	if stats := assertContents(t, e, Open(indexAddress), want); stats.Height < 2 {
		t.Fatal("test did not exercise page splits")
	}

	assertContents(t, e, Open(catalogAddress), map[string][]byte{"animals": []byte(indexAddress)})

	c = e.NewContext()
	defer c.Abort()

	if err := catalog.Put(c, []byte("animals"), []byte("aborted")); err != nil {
		t.Fatal(err)
	}

	if err := index.Put(c, []byte("animal/03"), []byte("aborted")); err != nil {
		t.Fatal(err)
	}

	c.Abort()
	assertContents(t, e, Open(indexAddress), want)
	assertContents(t, e, Open(catalogAddress), map[string][]byte{"animals": []byte(indexAddress)})
}
