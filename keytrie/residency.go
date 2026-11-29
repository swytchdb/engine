// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package keytrie

import (
	"cmp"
	"slices"
)

// EvictDataBatch samples the existing CLOCK policy without deleting keys.
// The consumer may release resident data while retaining subscription/frontier
// metadata. Callbacks run outside all trie locks and must revalidate residency.
func (c *Critbit[T]) EvictDataBatch(want int, evict func(string, *T) bool) int {
	if want <= 0 || c.closed.Load() {
		return 0
	}

	c.evictMu.Lock()
	c.reapMu.RLock()

	type candidate struct {
		key    string
		data   *T
		access uint64
	}

	items := make([]candidate, 0, max(want*2, minSweep))
	c.sweepLeaves(max(want*2, minSweep), func(n *critNode[T]) {
		if !n.deleted.Load() && !n.pinned && n.pins.Load() == 0 {
			items = append(items, candidate{n.key, n.data.Load(), n.lastAccess.Load()})
		}
	})
	c.reapMu.RUnlock()
	c.evictMu.Unlock()
	slices.SortFunc(items, func(a, b candidate) int {
		return cmp.Compare(a.access, b.access)
	})

	n := 0

	for _, item := range items {
		if evict(item.key, item.data) {
			n++
			if n == want {
				break
			}
		}
	}

	return n
}

// UnpinnedInternal samples eligibility under the existing trie policy.
func (c *Critbit[T]) UnpinnedInternal(key string, data *T) bool {
	c.reapMu.RLock()
	defer c.reapMu.RUnlock()

	n := c.liveLeaf(key)

	return n != nil && n.data.Load() == data && !n.pinned && n.pins.Load() == 0
}
