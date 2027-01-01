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

package bplus

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func newV2(t *testing.T, order int) (*Tree, *effects.Engine) {
	t.Helper()
	e := testEngine(t)
	c := e.NewContext()

	tree, err := CreateV2(c, keytrie.LogicalAddress("fruit"), Options{MaxKeys: order})
	if err != nil {
		t.Fatal(err)
	}

	if err = tree.Initialize(c); err != nil {
		t.Fatal(err)
	}

	flush(t, c)

	return tree, e
}

func TestV2SameLeafHistories(t *testing.T) {
	tree, e := newV2(t, 32)
	put := func(c *effects.Context, k, v string) {
		t.Helper()

		if err := tree.Put(c, []byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	c := e.NewContext()
	put(c, "cherry", "0")
	flush(t, c)

	a, b := e.NewContext(), e.NewContext()
	put(a, "berry", "1")
	put(b, "banana", "2")
	flush(t, a)
	flush(t, b)
	a, b = e.NewContext(), e.NewContext()
	put(a, "berry", "3")
	put(b, "banana", "4")
	flush(t, b)
	flush(t, a)
	a, b = e.NewContext(), e.NewContext()
	put(a, "apple", "5")

	if ok, err := tree.Delete(b, []byte("cherry")); err != nil || !ok {
		t.Fatalf("delete: %v %v", ok, err)
	}

	flush(t, a)
	flush(t, b)

	c = e.NewContext()

	rows, err := tree.Scan(c, nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}

	got := make([]string, 0, len(rows))
	for _, row := range rows {
		got = append(got, string(row.Key)+"="+string(row.Value))
	}

	if !slices.Equal(got, []string{"apple=5", "banana=4", "berry=3"}) {
		t.Fatal(got)
	}

	c.Abort()

	for _, tc := range []struct {
		key      string
		conflict bool
	}{{"avocado", false}, {"blueberry", true}, {"banana", true}} {
		a, b = e.NewContext(), e.NewContext()
		if _, err := tree.Scan(a, []byte("b"), []byte("c"), 0); err != nil {
			t.Fatal(err)
		}

		put(b, tc.key, "changed")
		flush(t, b)

		err := a.Flush()
		if tc.conflict && !errors.Is(err, effects.ErrTxnAborted) || !tc.conflict && err != nil {
			t.Fatalf("range vs %q: %v", tc.key, err)
		}
	}
}

func TestV2StructuralChanges(t *testing.T) {
	tree, e := newV2(t, 3)
	want := make(map[string][]byte)

	for i := range 24 {
		c := e.NewContext()

		k := []byte(fmt.Sprintf("%02d", i))
		if err := tree.Put(c, k, k); err != nil {
			t.Fatal(i, err)
		}

		flush(t, c)

		want[string(k)] = k
		assertContents(t, e, tree, want)
	}

	for i := range 24 {
		c := e.NewContext()
		k := []byte(fmt.Sprintf("%02d", i))

		ok, err := tree.Delete(c, k)
		if !ok || err != nil {
			t.Fatal(i, ok, err)
		}

		flush(t, c)
		delete(want, string(k))
		assertContents(t, e, tree, want)
	}

	c := e.NewContext()

	rows, err := tree.Scan(c, nil, nil, 0)
	if err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}

	c.Abort()
}

// Verify the published view through independent read paths, including a scan
// that starts inside the tree and crosses leaf boundaries.
func verifyV2View(t *testing.T, tree *Tree, e *effects.Engine, want map[string][]byte, lower, upper string, missing ...string) treeStats {
	t.Helper()
	stats := assertContents(t, e, tree, want)

	c := e.NewContext()
	defer c.Abort()

	var expected []string

	for k, value := range want {
		got, ok, err := tree.Get(c, []byte(k))
		if err != nil || !ok || !bytes.Equal(got, value) {
			t.Fatalf("Get(%q) = %q, %t, %v; want %q", k, got, ok, err, value)
		}

		if k >= lower && k < upper {
			expected = append(expected, k)
		}
	}

	for _, k := range missing {
		if _, ok, err := tree.Get(c, []byte(k)); err != nil || ok {
			t.Fatalf("deleted %q: found=%v err=%v", k, ok, err)
		}
	}

	slices.Sort(expected)

	rows, err := tree.Scan(c, []byte(lower), []byte(upper), 0)
	if err != nil {
		t.Fatal(err)
	}

	keys := make([]string, 0, len(rows))
	for _, row := range rows {
		keys = append(keys, string(row.Key))
		if !bytes.Equal(row.Value, want[string(row.Key)]) {
			t.Fatalf("range value for %q: %q", row.Key, row.Value)
		}
	}

	if !slices.Equal(keys, expected) {
		t.Fatalf("range [%q,%q): got %v want %v", lower, upper, keys, expected)
	}

	return stats
}

func TestV2CrossSplitThreshold(t *testing.T) {
	tree, e := newV2(t, 3)
	put := func(c *effects.Context, k, v string) {
		t.Helper()

		if err := tree.Put(c, []byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string][]byte{}

	c := e.NewContext()
	for _, key := range []string{"a", "m", "z"} {
		put(c, key, key)
		want[key] = []byte(key)
	}

	flush(t, c)

	// All these writers observe exactly MaxKeys. Each edits a different entry.
	keys := []string{"b", "n", "x", "m"}
	writers := make([]*effects.Context, 0, len(keys))

	for _, key := range keys {
		c := e.NewContext()
		put(c, key, "new")
		want[key] = []byte("new")

		writers = append(writers, c)
	}

	for _, c := range slices.Backward(writers) {
		flush(t, c)
	}

	if stats := verifyV2View(t, tree, e, want, "b", "z"); stats.Leaves != 1 {
		t.Fatalf("expected to exercise an overfull leaf: %+v", stats)
	}

	// A split would copy the old value of z. The structural transaction
	// must observe the concurrent edit or abort without publishing its pages.
	a, b := e.NewContext(), e.NewContext()
	put(a, "c", "c")
	put(b, "z", "late")
	flush(t, b)

	if err := a.Flush(); !errors.Is(err, effects.ErrTxnAborted) {
		t.Fatalf("stale split: %v", err)
	}

	want["z"] = []byte("late")
	verifyV2View(t, tree, e, want, "b", "z", "c")
	c = e.NewContext()
	put(c, "c", "c")
	flush(t, c)

	want["c"] = []byte("c")
	if stats := verifyV2View(t, tree, e, want, "b", "z"); stats.Height != 2 {
		t.Fatalf("split: %+v", stats)
	}
}

func TestV2DeleteAcrossMinimum(t *testing.T) {
	tree, e := newV2(t, 3)
	want := map[string][]byte{}

	for _, k := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		c := e.NewContext()
		if err := tree.Put(c, []byte(k), []byte(k)); err != nil {
			t.Fatal(err)
		}

		flush(t, c)

		want[k] = []byte(k)
	}
	// The middle leaf owns [c,e). Both deletions see its two entries,
	// including c, which also supplied the parent separator.
	keys := []string{"c", "d"}
	writers := make([]*effects.Context, 0, len(keys))

	for _, k := range keys {
		c := e.NewContext()
		if ok, err := tree.Delete(c, []byte(k)); !ok || err != nil {
			t.Fatal(k, ok, err)
		}

		writers = append(writers, c)

		delete(want, k)
	}

	for _, c := range writers {
		flush(t, c)
	}

	verifyV2View(t, tree, e, want, "c", "g", "c", "d")

	// Refill the empty interval, then delete from an already sparse leaf.
	c := e.NewContext()
	if err := tree.Put(c, []byte("cc"), []byte("v")); err != nil {
		t.Fatal(err)
	}

	flush(t, c)

	want["cc"] = []byte("v")
	verifyV2View(t, tree, e, want, "c", "g", "c", "d")

	c = e.NewContext()
	if ok, err := tree.Delete(c, []byte("cc")); !ok || err != nil {
		t.Fatal(ok, err)
	}

	flush(t, c)
	delete(want, "cc")
	verifyV2View(t, tree, e, want, "c", "g", "c", "d", "cc")
}

func TestV2PointConflictsAndLimitedRange(t *testing.T) {
	tree, e := newV2(t, 8)
	put := func(c *effects.Context, k, v string) {
		t.Helper()

		if err := tree.Put(c, []byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	// Split the root so all histories also share a read-only routing page.
	for _, key := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"} {
		c := e.NewContext()
		put(c, key, key)
		flush(t, c)
	}

	a, b := e.NewContext(), e.NewContext()
	put(a, "f", "one")
	put(b, "g", "two")
	flush(t, a)
	flush(t, b)
	// A no-change Put still depends on the value it observed.
	a, b = e.NewContext(), e.NewContext()
	put(a, "f", "one")
	put(b, "f", "three")
	flush(t, b)

	if err := a.Flush(); !errors.Is(err, effects.ErrTxnAborted) {
		t.Fatalf("stale no-change put: %v", err)
	}
	// An empty gap and the first matching entry are both part of this observation.
	for _, tc := range []struct {
		key   string
		abort bool
	}{{"h", false}, {"ef", true}} {
		a, b = e.NewContext(), e.NewContext()

		rows, err := tree.Scan(a, []byte("ea"), nil, 1)
		if err != nil || len(rows) != 1 || string(rows[0].Key) != "f" {
			t.Fatal(rows, err)
		}

		put(b, tc.key, "changed")
		flush(t, b)

		err = a.Flush()
		if tc.abort && !errors.Is(err, effects.ErrTxnAborted) || !tc.abort && err != nil {
			t.Fatalf("%q: %v", tc.key, err)
		}
	}

	a, b = e.NewContext(), e.NewContext()
	if _, err := tree.Scan(a, []byte("f"), []byte("g"), 0); err != nil {
		t.Fatal(err)
	}

	put(b, "f", "next")
	flush(t, a)

	if err := b.Flush(); !errors.Is(err, effects.ErrTxnAborted) {
		t.Fatalf("writer vs committed observation: %v", err)
	}
}

func TestV2ConcurrentBinaryKeys(t *testing.T) {
	tree, e := newV2(t, 8)

	const writerCount = 12

	writers := make([]*effects.Context, 0, writerCount)

	want := make(map[string][]byte)

	for i := range writerCount {
		key := []byte{0xff, byte(i)}

		c := e.NewContext()
		if err := OpenV2(tree.Key()).Put(c, key, key); err != nil {
			t.Fatal(err)
		}

		writers = append(writers, c)
		want[string(key)] = key
	}

	for _, c := range slices.Backward(writers) {
		flush(t, c)
	}

	assertContents(t, e, tree, want)
}

func TestOrderedSplitsBoundPageAddresses(t *testing.T) {
	tree, e := newV2(t, 3)

	c := e.NewContext()
	defer c.Abort()

	for i := range 160 {
		key := []byte(fmt.Sprintf("%04d", i))
		if err := tree.Put(c, key, key); err != nil {
			t.Fatal(err)
		}
	}

	op, err := tree.operation(c)
	if err != nil {
		t.Fatal(err)
	}

	leaf, err := op.find([]byte("0159"))
	if err != nil {
		t.Fatal(err)
	}

	if len(leaf.address) > len(tree.Address(""))+50 {
		t.Fatalf("rightmost leaf has a %d-byte address after 160 ascending inserts", len(leaf.address))
	}
}
