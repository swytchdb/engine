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

package keytrie

import (
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"weak"
)

func TestDetachedPathRemainsReadableUntilLastReference(t *testing.T) {
	c := NewCritbit[int]()
	defer closeTestTrie(t, c)

	c.Insert("a", nil, NewTipSet(tip(1)))
	c.Insert("b", nil, NewTipSet(tip(2)))

	value := 42
	c.LoadOrStoreData("a", &value)
	tips, data := c.Contains("a"), c.LoadData("a")

	root := c.root.Load()
	old := c.lookup(LogicalKeyPrefix + "a")

	branch, leaf := weak.Make(root), weak.Make(old)
	if !c.Delete("a", tips) || c.root.Load() != c.lookup(LogicalKeyPrefix+"b") {
		t.Fatal("sibling did not replace the detached parent")
	}

	c.Insert("a", nil, NewTipSet(tip(3)))

	if c.findBestMatch(root, LogicalKeyPrefix+"a") != old || old.key != LogicalKeyPrefix+"a" {
		t.Fatal("unlink or reinsertion invalidated a reader's path")
	}

	if c.lookup(LogicalKeyPrefix+"a") == old || c.LoadData("a") != nil {
		t.Fatal("reinsertion reused the detached leaf")
	}

	runtime.GC()
	runtime.GC()

	if branch.Value() != nil || leaf.Value() != nil {
		t.Fatal("the live trie retained an unlinked node")
	}

	if !tips.Contains(tip(1)) || data != &value || *data != 42 {
		t.Fatal("unlink invalidated a reader's tips or payload")
	}

	runtime.KeepAlive(c)
}

func TestRangeCallbacksCanReclaimPaths(t *testing.T) {
	for _, kind := range []string{"all", "from", "prefix"} {
		t.Run(kind, func(t *testing.T) {
			c := NewCritbit[struct{}]()

			t.Cleanup(func() { closeTestTrie(t, c) })

			var expected []string

			for i := range 200 {
				key := fmt.Sprintf("k:%03d", i)
				c.Insert(key, nil, NewTipSet(tip(1)))

				if kind != "from" || key > "k:050" {
					expected = append(expected, key)
				}
			}

			c.Insert("other", nil, NewTipSet(tip(1)))

			if kind != "prefix" {
				expected = append(expected, "other")
			}

			var got []string

			visit := func(key string) bool {
				got = append(got, key)
				c.Delete(key, c.Contains(key))

				return true
			}

			switch kind {
			case "all":
				c.Range(visit)
			case "from":
				c.RangeFrom("k:050", visit)
			case "prefix":
				c.RangePrefix("k:", visit)
			}

			if !slices.Equal(got, expected) {
				t.Fatalf("scan omitted or repeated keys across reclamation: got %v want %v", got, expected)
			}
		})
	}
}

func TestReclaimConcurrentReadersKeepStableKeys(t *testing.T) {
	c := NewCritbit[int]()

	t.Cleanup(func() { closeTestTrie(t, c) })

	const stable = 64

	var payloads [stable]int
	for i := range stable {
		key := fmt.Sprintf("stable:%03d", i)
		c.Insert(key, nil, NewTipSet(tip(1)))

		payloads[i] = i
		c.LoadOrStoreData(key, &payloads[i])
	}

	stop := make(chan struct{})

	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				for i := range stable {
					key := fmt.Sprintf("stable:%03d", i)
					if c.DataInternal(LogicalKeyPrefix+key) != &payloads[i] {
						t.Errorf("stable key %q lost its payload during unlink", key)

						return
					}

					if tips := c.Contains(key); tips == nil || !tips.Contains(tip(1)) {
						t.Errorf("stable key %q missing during reclamation", key)

						return
					}

					if data := c.LoadData(key); data == nil || *data != i {
						t.Errorf("stable payload %q changed", key)

						return
					}

					if exists, _ := c.TryClaimKey(key); !exists {
						t.Errorf("stable key %q could not be claimed", key)

						return
					}
				}

				first, firstOK, _ := c.FirstWithPrefix("stable:", false)
				last, lastOK, _ := c.LastWithPrefix("stable:", false)
				next, nextOK, _ := c.NextWithPrefix("stable:", "stable:000", false)

				prev, prevOK, _ := c.PrevWithPrefix("stable:", "stable:063", false)
				if !firstOK || !lastOK || !nextOK || !prevOK ||
					first != "stable:000" || last != "stable:063" || next != "stable:001" || prev != "stable:062" {
					t.Error("ordered lookup lost stable keys during reclamation")

					return
				}

				count := 0

				c.RangePrefix("stable:", func(string) bool {
					count++

					return true
				})

				if count != stable {
					t.Errorf("scan lost stable keys: %d", count)

					return
				}
			}
		})
	}

	for cycle := range 20 {
		for i := range 128 {
			c.Insert(fmt.Sprintf("churn:%d:%d", cycle, i), nil, NewTipSet(tip(2)))
		}

		for i := range 128 {
			key := fmt.Sprintf("churn:%d:%d", cycle, i)
			c.Delete(key, c.Contains(key))
		}
	}

	close(stop)
	readers.Wait()
}

// An insert into the sibling of a concurrently removed leaf must remain
// reachable after the parent is spliced out. Interleave the workers' keys
// so insertions and deletions modify the same paths.
func TestConcurrentUnlinkPreservesOtherInsertions(t *testing.T) {
	c := NewCritbit[int]()
	defer closeTestTrie(t, c)

	const workers, keys = 4, 4096

	var writers sync.WaitGroup
	for w := range workers {
		writers.Go(func() {
			for i := w; i < keys; i += workers {
				key := fmt.Sprintf("k:%04d", i)
				ref := tip(uint64(i + 1))
				c.Insert(key, nil, NewTipSet(ref))

				value := i
				c.LoadOrStoreData(key, &value)

				if i%2 == 0 {
					c.RemoveTips(key, []EffectRef{ref})
					c.Delete(key, c.Contains(key))
				}
			}
		})
	}

	writers.Wait()

	for i := range keys {
		key := fmt.Sprintf("k:%04d", i)
		if i%2 == 0 {
			if findLeaf(c, key) != nil {
				t.Fatalf("deleted key %q still linked", key)
			}

			continue
		}

		if data := c.LoadData(key); data == nil || *data != i || !c.Contains(key).Contains(tip(uint64(i+1))) {
			t.Fatalf("lost publication on %q", key)
		}
	}

	if c.Size() != keys/2 || c.leaves.Load() != keys/2 {
		t.Fatal("incorrect live or linked key count after concurrent unlink")
	}
}

func TestReclaimReleasesSharedKeysOnce(t *testing.T) {
	c := NewCritbit[int]()

	t.Cleanup(func() { closeTestTrie(t, c) })

	owners := make(map[string]int)

	c.SetKeyOwnership(func(key string) string {
		owners[key]++

		return key
	}, func(key string) {
		if owners[key] <= 0 {
			t.Errorf("key %q released without ownership", key)
		}

		owners[key]--
	})

	for _, key := range []string{"a", "b", "c", "d", "e"} {
		c.Insert(key, nil, NewTipSet(tip(1)))
	}

	old := c.lookup(LogicalKeyPrefix + "b")
	c.Delete("b", c.Contains("b"))

	if owners["b"] != 0 || old.ownedKey != "b" {
		t.Fatal("unlink must release ownership while preserving the escaped string")
	}

	c.Insert("b", nil, NewTipSet(tip(2)))

	if owners["b"] != 1 {
		t.Fatal("reinsertion did not acquire its own key")
	}

	for _, key := range []string{"c", "d"} {
		c.Delete(key, c.Contains(key))
	}

	if owners["a"] != 1 || owners["e"] != 1 || owners["c"] != 0 || owners["d"] != 0 {
		t.Fatalf("deletion changed shared key ownership: %v", owners)
	}

	closeTestTrie(t, c)

	for key, count := range owners {
		if count != 0 {
			t.Errorf("closed trie retains %d references to %q", count, key)
		}
	}
}
