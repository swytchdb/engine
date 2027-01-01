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
	"sync"
	"sync/atomic"
)

const maxLeafFreq = 15

// critNode represents an internal branch or a leaf; its role never changes.
// Structural fields come first for traversal locality. Leaf payloads belong to
// the consumer; the trie stores their pointers without inspecting their contents.
type critNode[T any] struct {
	child     [2]atomic.Pointer[critNode[T]]
	bytePos   uint32
	otherbits uint8
	isLeaf    bool
	// pinned is the eviction decider's verdict, fixed before publication.
	// pins counts dynamic holds taken by Pin/Unpin.
	pinned   bool
	key      string
	ownedKey string // canonical allocation returned by the configured key owner
	tips     atomic.Pointer[TipSet]
	// Negative frequency marks a ghost: a deleted leaf retaining its frequency
	// for a warm restart. Live accesses update frequency and recency atomically.
	freq           atomic.Int32
	pins           atomic.Int32
	lastAccess     atomic.Uint64
	data           atomic.Pointer[T]
	lastDecayEpoch atomic.Uint64
}

func noop() {}

func (n *critNode[T]) isDeleted() bool {
	return n.tips.Load() == nil
}

// Critbit is a crit-bit trie with per-leaf payload type T. Its existing key
// methods use the logical namespace transparently. Methods ending in Internal
// accept and return raw trie keys across all namespaces, without translation.
// Resource management (Close, eviction, reclamation) covers the whole trie.
type Critbit[T any] struct {
	root        atomic.Pointer[critNode[T]]
	size        atomic.Int64
	logicalSize atomic.Int64
	closed      atomic.Bool

	// The eviction cursor keeps just the last sampled address, never a subtree.
	evictMu        sync.Mutex
	evictHand      string
	evictClock     uint64        // reclaims since the last decay-epoch step (under evictMu)
	decayEvery     atomic.Uint64 // reclaims per freq-decay step (0 = auto-scale, MaxUint64 = disabled)
	decayEpochN    atomic.Uint64 // completed decay intervals; leaves absorb the delta on sweep visit
	evictK         atomic.Int32  // protected-freq threshold (adaptive)
	ghostCount     atomic.Int64  // soft-deleted leaves retained for warm restart
	windowHits     windowCounter // live accesses in the current adapt window (sharded)
	windowOps      windowCounter // total accesses (live + ghost) in the window (sharded)
	evictedProt    atomic.Uint64 // evicted with freq > k (protected fallback)
	evictedUnprot  atomic.Uint64 // evicted with freq <= k (unprotected)
	reachedProt    atomic.Uint64 // leaves whose freq crossed k under pressure
	prevHitRate    atomic.Uint64 // last window hit rate * 10000 (gradient input)
	rateLow        atomic.Uint32 // adaptive low graduation threshold * 10000
	rateHigh       atomic.Uint32 // adaptive high graduation threshold * 10000
	lastKDir       atomic.Int32  // direction of the last k change (+1/-1/0)
	lastAdaptCheck atomic.Uint64 // eviction count at the last adapt check
	evictDecider   func(key string) bool
	evictDetach    func(key string, data *T) bool
	evictNotify    func(key string, tips []EffectRef, data *T)
	// underPressure reports whether the consumer is currently over its eviction
	// target — the keytrie analogue of CloxCache's instantaneous
	// entryCount >= capacity check. A graduation (a leaf's freq crossing k) is
	// counted only while this is true, so adaptive-k measures the current
	// eviction episode instead of accumulating graduations across idle pauses.
	underPressure func() bool
	onFrontier    func(string, *TipSet)
	evictActive   atomic.Bool // true once eviction hooks are installed

	// refDelta, if set, is called on every leaf tip-set transition so the
	// consumer can maintain per-tip refcounts without re-deriving them at each
	// call site. added/removed are the tip-set delta; droppedData is the leaf
	// payload released by a delete or eviction (nil for a plain tip change), so
	// the consumer can release references the payload held. The trie owns the
	// "when"; the consumer owns the "what". Runs without any trie lock the
	// consumer could re-enter.
	refDelta func(added, removed []EffectRef, droppedData *T)

	// Optional shared logical key ownership, configured before publishing the trie.
	// The owner accounts for interned logical keys; the trie owns prefixed keys.
	retainKey  func(string) string
	releaseKey func(string)

	initOnce sync.Once

	// CAS writers can run together. An unlink must exclude them or a
	// successful CAS could publish into a detached parent and lose the key.
	// Readers need no lock: unlinked paths remain valid Go objects.
	mutationMu sync.RWMutex
	leaves     atomic.Int64 // includes ghosts and pending first publications
	extraBytes atomic.Int64 // key bytes, tip sets and payload headers
}

// NewCritbit creates a new crit-bit trie with leaf payload type T.
func NewCritbit[T any]() *Critbit[T] {
	c := &Critbit[T]{}
	c.ensureInit()

	return c
}

func (c *Critbit[T]) ensureInit() {
	c.initOnce.Do(func() {
		c.evictK.Store(defaultProtectedFreqThreshold)
		c.rateLow.Store(defaultRateLow)
		c.rateHigh.Store(defaultRateHigh)
	})
}

// Routing fields and key strings are immutable once a node is linked.
func (c *Critbit[T]) allocLeafNode(key string, ts *TipSet) *critNode[T] {
	n := &critNode[T]{isLeaf: true}
	c.retainLeafKey(n, key)
	n.pinned = c.evictDecider != nil && !c.evictDecider(n.key)
	n.tips.Store(ts)
	n.freq.Store(1)
	n.lastAccess.Store(monotonic())
	n.lastDecayEpoch.Store(c.decayEpoch())

	return n
}

func highestBit(b byte) uint8 {
	if b == 0 {
		return 0
	}

	b |= b >> 1
	b |= b >> 2
	b |= b >> 4

	return b ^ (b >> 1)
}

func findCritBit(a, b string) (bytePos uint32, otherbits uint8) {
	minLen := min(len(b), len(a))

	for i := range minLen {
		if a[i] != b[i] {
			return uint32(i), highestBit(a[i]^b[i]) ^ 0xFF
		}
	}

	if len(a) != len(b) {
		if len(a) < len(b) {
			a = b
		}

		// A zero byte produces 0xFF, the length-discrimination sentinel.
		return uint32(minLen), highestBit(a[minLen]) ^ 0xFF
	}

	return 0, 0
}

// getDirection uses branchless arithmetic matching the reference C implementation.
// otherbits has all bits set except the critical bit.
// (1 + uint16(otherbits | c)) >> 8 yields 1 when the critical bit is set in c, 0 otherwise.
func getDirection(key string, bytePos uint32, otherbits uint8) int {
	if int(bytePos) >= len(key) {
		return 0
	}

	c := key[bytePos]

	return int(1+uint16(otherbits|c)) >> 8
}

// InsertInternal attempts to store a TipSet for a raw trie key using CAS.
// It does not add a namespace prefix. A nil newTips is invalid.
// Use NewTipSet() to publish an empty frontier.
//
// For new keys (old is nil): CAS retry loop for tree structural insertion.
// For existing keys: single CAS comparing old to the current pointer.
//
// On success: returns (nil, true).
// On CAS failure: returns (currentTips, false) — the conflicting tip set.
func (c *Critbit[T]) InsertInternal(key string, old *TipSet, newTips *TipSet) (*TipSet, bool) {
	if newTips == nil {
		return nil, false
	}

	return c.insertInternal(key, old, newTips, nil)
}

// EnsureDataInternal returns the payload even before a first frontier is
// published. A leaf with only data is invisible to key readers and scans.
func (c *Critbit[T]) EnsureDataInternal(key string) *T {
	var data *T
	if _, ok := c.insertInternal(key, nil, nil, &data); !ok {
		return nil
	}

	return data
}

func (c *Critbit[T]) insertInternal(key string, old, newTips *TipSet, data **T) (*TipSet, bool) {
	if c.closed.Load() {
		return nil, false
	}

	c.ensureInit()

	for {
		c.mutationMu.RLock()

		if c.closed.Load() {
			c.mutationMu.RUnlock()

			return nil, false
		}

		rootNode := c.root.Load()

		bestLeaf := c.findBestMatch(rootNode, key)
		if bestLeaf != nil && bestLeaf.key == key {
			if data != nil {
				for {
					*data = bestLeaf.data.Load()
					if *data != nil {
						break
					}

					*data = new(T)
					if bestLeaf.data.CompareAndSwap(nil, *data) {
						c.extraBytes.Add(payloadBytes(*data))

						break
					}
				}

				c.mutationMu.RUnlock()

				return nil, true
			}
			// Nil tips denote a pending publication or a ghost. The CAS
			// publishes the first frontier and elects one writer to count it.
			if bestLeaf.tips.CompareAndSwap(old, newTips) {
				c.extraBytes.Add(tipSetBytes(newTips) - tipSetBytes(old))

				if old == nil {
					c.addSize(key, 1)
					c.promoteIfGhost(bestLeaf)
				}

				c.mutationMu.RUnlock()

				c.fireTipDelta(old, newTips, nil)

				return nil, true
			}

			tips := bestLeaf.tips.Load()

			c.mutationMu.RUnlock()

			return tips, false
		}

		if old != nil {
			c.mutationMu.RUnlock()

			return nil, false
		}

		link, node := &c.root, rootNode

		var (
			bytePos   uint32
			otherbits uint8
		)

		if bestLeaf != nil {
			bytePos, otherbits = findCritBit(key, bestLeaf.key)
			for node != nil && !node.isLeaf && shouldInsertBefore(node.bytePos, node.otherbits, bytePos, otherbits) {
				link = &node.child[getDirection(key, node.bytePos, node.otherbits)]
				node = link.Load()
			}

			// A concurrent insert may have introduced the same critical bit or
			// changed the matching leaf. Retry with the updated path.
			if node == nil || (!node.isLeaf && !shouldInsertBefore(bytePos, otherbits, node.bytePos, node.otherbits)) {
				c.mutationMu.RUnlock()

				continue
			}

			if node.isLeaf {
				actualPos, actualBits := findCritBit(key, node.key)
				if actualPos != bytePos || actualBits != otherbits {
					c.mutationMu.RUnlock()

					continue
				}
			}
		}

		newLeaf := c.allocLeafNode(key, newTips)
		charge := c.keyBytes(key) + tipSetBytes(newTips)

		if data != nil {
			*data = new(T)
			newLeaf.data.Store(*data)
			charge += payloadBytes(*data)
		}

		replacement := newLeaf

		if node != nil {
			replacement = &critNode[T]{bytePos: bytePos, otherbits: otherbits}
			dir := getDirection(key, bytePos, otherbits)
			replacement.child[dir].Store(newLeaf)
			replacement.child[1-dir].Store(node)
		}

		if link.CompareAndSwap(node, replacement) {
			c.leaves.Add(1)
			c.extraBytes.Add(charge)

			if data == nil {
				c.addSize(key, 1)
			}

			c.mutationMu.RUnlock()

			if data == nil {
				c.fireTipDelta(nil, newTips, nil)
			}

			return nil, true
		}

		c.releaseLeafKey(newLeaf)
		c.mutationMu.RUnlock()
	}
}

func (c *Critbit[T]) findBestMatch(node *critNode[T], key string) *critNode[T] {
	for node != nil && !node.isLeaf {
		node = node.child[getDirection(key, node.bytePos, node.otherbits)].Load()
	}

	return node
}

func shouldInsertBefore(newBytePos uint32, newOtherbits uint8, curBytePos uint32, curOtherbits uint8) bool {
	// Lower otherbits means a more significant bit within the same byte.
	return newBytePos < curBytePos || newBytePos == curBytePos && newOtherbits < curOtherbits
}

// fireTipDelta reports a leaf tip-set transition to the refDelta hook (if any).
// droppedData is the leaf payload released by a delete/eviction, else nil.
func (c *Critbit[T]) fireTipDelta(old, newTips *TipSet, droppedData *T) {
	if c.refDelta == nil {
		return
	}

	var added, removed []EffectRef

	if old != newTips {
		added = tipDifference(newTips.Tips(), old.Tips())
		removed = tipDifference(old.Tips(), newTips.Tips())
	}

	if len(added) > 0 || len(removed) > 0 || droppedData != nil {
		c.refDelta(added, removed, droppedData)
	}
}

// RemoveTipsInternal drops refs from key's tip set by CAS. Notify the
// consumer after releasing the mutation lock so it can re-enter the trie.
func (c *Critbit[T]) RemoveTipsInternal(key string, refs []EffectRef) {
	if len(refs) == 0 {
		return
	}

	c.mutationMu.RLock()

	leaf := c.liveLeaf(key)
	if leaf == nil {
		c.mutationMu.RUnlock()

		return
	}

	for {
		current := leaf.tips.Load()
		if current == nil {
			c.mutationMu.RUnlock()

			return
		}

		kept := tipDifference(current.tips, refs)
		if len(kept) == len(current.tips) {
			c.mutationMu.RUnlock()

			return // nothing to remove
		}

		newTips := &TipSet{tips: kept}
		if leaf.tips.CompareAndSwap(current, newTips) {
			c.extraBytes.Add(tipSetBytes(newTips) - tipSetBytes(current))
			c.mutationMu.RUnlock()

			if c.onFrontier != nil {
				c.onFrontier(key, newTips)
			}

			c.fireTipDelta(current, newTips, nil)

			return
		}
		// CAS failed, retry
	}
}

// DeleteInternal removes a raw trie key only if its tips match old.
func (c *Critbit[T]) DeleteInternal(key string, old *TipSet) bool {
	return c.DeleteAndSnapshotInternal(key, old) != nil
}

// DeleteAndSnapshotInternal removes a raw trie key only if its current tips match old
// (CAS). Returns the previous tip set on success, nil on failure.
func (c *Critbit[T]) DeleteAndSnapshotInternal(key string, old *TipSet) *TipSet {
	return c.removeLeaf(key, old, true)
}

// DetachInternal relinquishes local interest without announcing that the
// published frontier was deleted.
func (c *Critbit[T]) DetachInternal(key string, old *TipSet) bool {
	return c.removeLeaf(key, old, false) != nil
}

func (c *Critbit[T]) removeLeaf(key string, old *TipSet, announce bool) *TipSet {
	c.mutationMu.Lock()

	leaf := c.liveLeaf(key)
	if leaf == nil {
		c.mutationMu.Unlock()

		return nil
	}

	if !leaf.tips.CompareAndSwap(old, nil) {
		c.mutationMu.Unlock()

		return nil
	}

	droppedData := c.clearLeaf(leaf, old)
	c.unlinkLeaf(leaf)
	c.mutationMu.Unlock()

	if announce && c.onFrontier != nil {
		c.onFrontier(key, nil)
	}

	c.fireTipDelta(old, nil, droppedData)

	return old
}

// SizeInternal returns the live key count across all namespaces.
func (c *Critbit[T]) SizeInternal() int64 {
	if c.closed.Load() {
		return 0
	}

	return c.size.Load()
}

// RangeInternal iterates over raw trie keys in lexicographic order.
func (c *Critbit[T]) RangeInternal(fn func(key string) bool) {
	c.rangeKeys("", "", false, false, fn)
}

// RangeFromInternal iterates over raw keys after after; empty starts at the beginning.
func (c *Critbit[T]) RangeFromInternal(after string, fn func(key string) bool) {
	c.rangeKeys("", after, after != "", false, fn)
}

// RangePrefixInternal iterates over raw trie keys starting with prefix.
func (c *Critbit[T]) RangePrefixInternal(prefix string, fn func(key string) bool) {
	c.rangeKeys(prefix, "", false, false, fn)
}

func (c *Critbit[T]) findPrefixSubtree(node *critNode[T], prefix string) *critNode[T] {
	current := node
	for current != nil && !current.isLeaf {
		if int(current.bytePos) >= len(prefix) {
			return current
		}

		dir := getDirection(prefix, current.bytePos, current.otherbits)
		current = current.child[dir].Load()
	}

	return current
}

// KeysInternal returns raw keys from every namespace in lexicographic order.
func (c *Critbit[T]) KeysInternal() []string {
	if c.closed.Load() {
		return nil
	}

	result := make([]string, 0, c.size.Load())
	c.RangeInternal(func(key string) bool {
		result = append(result, key)

		return true
	})

	return result
}

// MatchPatternInternal matches a Redis-style glob against raw trie keys.
func (c *Critbit[T]) MatchPatternInternal(pattern string) []string {
	if c.closed.Load() {
		return nil
	}

	if pattern == "*" {
		return c.KeysInternal()
	}

	result := make([]string, 0)

	c.RangeInternal(func(key string) bool {
		if MatchGlob(key, pattern) {
			result = append(result, key)
		}

		return true
	})

	return result
}

// A reader can finish on the path it loaded even after an unlink.
func (c *Critbit[T]) lookup(key string) *critNode[T] {
	if c.closed.Load() {
		return nil
	}

	leaf := c.findBestMatch(c.root.Load(), key)
	if leaf == nil || leaf.key != key {
		return nil
	}

	return leaf
}

func (c *Critbit[T]) liveLeaf(key string) *critNode[T] {
	leaf := c.lookup(key)
	if leaf == nil || leaf.isDeleted() {
		return nil
	}

	return leaf
}

// TryClaimKeyInternal checks a raw key and returns a no-op release on success.
func (c *Critbit[T]) TryClaimKeyInternal(key string) (exists bool, release ReleaseClaimFunc) {
	if c.liveLeaf(key) == nil {
		return false, nil
	}

	return true, noop
}

func (c *Critbit[T]) GetHeadHintInternal(prefix string) string      { return "" }
func (c *Critbit[T]) SetHeadHintInternal(prefix string, key string) {}
func (c *Critbit[T]) GetTailHintInternal(prefix string) string      { return "" }
func (c *Critbit[T]) SetTailHintInternal(prefix string, key string) {}

// SnapshotInternal copies raw keys from every namespace. Concurrent mutations
// have the same weak consistency as RangeInternal. The copy is independent —
// mutations to either copy don't affect the other. TipSets are immutable so
// only pointers are copied. Leaf payloads (T) are NOT copied: a snapshot is a
// tip-only view used for SSI reads. O(n) in key count.
func (c *Critbit[T]) SnapshotInternal() KeyIndex {
	snap := NewCritbit[T]()

	c.RangeInternal(func(key string) bool {
		tips := c.ContainsInternal(key)
		if tips != nil {
			snap.InsertInternal(key, nil, tips)
		}

		return true
	})

	return snap
}

// Closed reports whether Close has been called. Mutations on a closed trie
// fail unconditionally, so CAS retry loops must check this to avoid spinning
// forever during shutdown.
func (c *Critbit[T]) Closed() bool {
	return c.closed.Load()
}

func (c *Critbit[T]) Close() error {
	c.mutationMu.Lock()
	defer c.mutationMu.Unlock()

	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}

	root := c.root.Swap(nil)
	c.size.Store(0)
	c.logicalSize.Store(0)
	c.ghostCount.Store(0)
	c.leaves.Store(0)
	c.extraBytes.Store(0)

	if c.releaseKey != nil {
		walkLeaves(root, "", false, 0, func(leaf *critNode[T]) bool {
			c.releaseLeafKey(leaf)

			return true
		})
	}

	return nil
}

// SetRemovalObserver observes tip removals and explicit key deletions.
// Ordinary publications are announced by the owner after installing the DAG.
func (c *Critbit[T]) SetRemovalObserver(fn func(string, *TipSet)) { c.onFrontier = fn }
