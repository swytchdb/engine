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
	"unsafe"
)

// PinInternal and eviction compete for the same leaf. Testing pins before
// detach alone would let a reader take a hold after eviction saw zero.
func (c *Critbit[T]) PinInternal(key string) bool {
	leaf := c.liveLeaf(key)
	if leaf == nil {
		return false
	}

	for {
		n := leaf.pins.Load()
		if n == evicting {
			// This particular detach may be vetoed. Wait for its result
			// before deciding whether the key is absent.
			c.mutationMu.RLock()
			defer c.mutationMu.RUnlock()

			leaf = c.liveLeaf(key)
			if leaf == nil {
				return false
			}

			leaf.pins.Add(1)

			return true
		}

		if leaf.pins.CompareAndSwap(n, n+1) {
			// Eviction may have finished between lookup and CAS.
			if leaf.isDeleted() {
				leaf.pins.Add(-1)

				return false
			}

			return true
		}
	}
}

// UnpinInternal releases one dynamic hold on key's live leaf. A missing or deleted
// leaf is a no-op because deleting the leaf also discards its holds.
// A negative count on a live leaf is an
// unpin without a matching pin: a protocol bug that would let the sweep evict
// a key another holder still protects, so it panics like a refcount underflow.
func (c *Critbit[T]) UnpinInternal(key string) bool {
	leaf := c.liveLeaf(key)
	if leaf == nil {
		return false
	}

	if n := leaf.pins.Add(-1); n < 0 {
		panic(fmt.Sprintf("keytrie: pin underflow on %q (unpin without matching pin)", key))
	}

	return true
}

// ContainsInternal returns a raw key's published tip set, or nil if absent.
func (c *Critbit[T]) ContainsInternal(key string) *TipSet {
	if leaf := c.lookup(key); leaf != nil {
		return leaf.tips.Load()
	}

	return nil
}

// DataInternal reads a payload without requiring a published frontier or
// recording an access. Detaching a leaf cannot invalidate a returned pointer.
func (c *Critbit[T]) DataInternal(key string) *T {
	if leaf := c.lookup(key); leaf != nil {
		return leaf.data.Load()
	}

	return nil
}

// DiscardDataInternal releases a payload when its first publication was
// abandoned. The caller must own the unused payload.
func (c *Critbit[T]) DiscardDataInternal(key string, data *T) {
	c.mutationMu.Lock()
	defer c.mutationMu.Unlock()

	leaf := c.lookup(key)
	if data != nil && leaf != nil && leaf.isDeleted() && leaf.data.CompareAndSwap(data, nil) {
		c.extraBytes.Add(-payloadBytes(data))

		if leaf.freq.Load() >= 0 {
			c.unlinkLeaf(leaf)
		}
	}
}

// LoadDataInternal reads the payload of a published key and records an access.
func (c *Critbit[T]) LoadDataInternal(key string) *T {
	leaf := c.lookup(key)
	if leaf == nil {
		return nil
	}

	data := leaf.data.Load()
	if leaf.isDeleted() {
		return nil
	}

	c.bumpAccess(leaf)

	return data
}

// bumpAccess records an access to leaf: it raises the frequency counter
// (saturating at maxLeafFreq) and stamps lastAccess from the monotonic clock.
// Lock-free; called on the hot read path. A ghost (freq < 0) is left alone —
// it is promoted explicitly when its key is re-inserted.
func (c *Critbit[T]) bumpAccess(leaf *critNode[T]) {
	// When eviction is inactive (no memory governor) nothing consumes the
	// freq/LRU/window data, so skip all of it — this keeps the read path free
	// of trie-global atomic contention in the default, no-eviction case.
	if !c.evictActive.Load() {
		return
	}

	for {
		f := leaf.freq.Load()
		if f < 0 || f >= maxLeafFreq {
			break
		}

		if leaf.freq.CompareAndSwap(f, f+1) {
			// Count a leaf crossing into protected status, but only while
			// instantaneously over the eviction target — CloxCache's
			// entryCount >= capacity guard. The graduation rate is
			// graduated/evictions; counting graduations while not under pressure
			// (cold start, or an idle pause after the governor brought us back
			// under target) inflates the numerator against a frozen denominator
			// and rails k. underPressure must be the *current* over-target
			// condition, not a "have we ever evicted" latch — a latch never falls
			// back to false, so the rate accumulates across pauses. The predicate
			// runs only at the crossing (once per leaf lifetime), not on every
			// read — except at k=0 (protection off), where every successful
			// bump counts: the question there is "does enough recurrence exist
			// to pay for protection at all", and once-per-residency crossings
			// can't push the rate past rateHigh even on a hot-set workload
			// (measured ≈0.25 on scan-burst — k never climbed and the policy
			// stayed LRU). Resident hits per eviction can.
			if k := c.evictK.Load(); (k == 0 || f == k) && c.underPressure != nil && c.underPressure() {
				c.reachedProt.Add(1)
			}

			break
		}
	}

	leaf.lastAccess.Store(monotonic())
	// Window accounting for adaptive-k: a live-leaf access is a hit. Sharded by
	// leaf address so the per-access increment doesn't serialize on one line.
	p := unsafe.Pointer(leaf)
	c.windowHits.add(p, 1)
	c.windowOps.add(p, 1)
}

// LoadOrStoreDataInternal returns the leaf payload for key, installing def if none is
// present yet (CAS, so concurrent callers agree on a single payload). Returns
// (nil, false) if the key is missing/deleted. The bool reports whether an
// existing payload was loaded (true) rather than def being stored (false).
//
// Locating the payload counts as an access: it bumps the leaf's frequency and
// last-access stamp, which is the signal the eviction policy learns from. The
// read path (reconstruct) calls this on every read, hit or miss.
//
// Only installation needs to exclude unlink. Recheck the leaf on that path.
func (c *Critbit[T]) LoadOrStoreDataInternal(key string, def *T) (*T, bool) {
	leaf := c.lookup(key)
	if leaf == nil {
		return nil, false
	}

	cur := leaf.data.Load()
	if leaf.isDeleted() {
		return nil, false
	}

	if cur != nil {
		c.bumpAccess(leaf)

		return cur, true
	}

	c.mutationMu.RLock()
	defer c.mutationMu.RUnlock()

	leaf = c.liveLeaf(key)
	if leaf == nil {
		return nil, false
	}

	c.bumpAccess(leaf)

	if leaf.data.CompareAndSwap(nil, def) {
		c.extraBytes.Add(payloadBytes(def))

		return def, false
	}

	return leaf.data.Load(), true
}
