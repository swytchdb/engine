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

	"github.com/puzpuzpuz/xsync/v4"
)

const (
	defaultCritbitArenaChunkSize = 2048

	// maxLeafFreq caps the per-leaf access-frequency counter. The eviction
	// policy protects leaves whose freq exceeds the shard's adaptive
	// threshold; saturating keeps a hot key from running away.
	maxLeafFreq = 15

	// reapQueueCapacity bounds the pending-unlink queue. Deleted/evicted leaves
	// are pushed here at delete time (we already know which node went dead, so
	// there is no need to BFS the tree to rediscover them); a background worker
	// drains it in small batches under brief write-lock holds. On overflow a push
	// is dropped and a full-tree reap is scheduled as a backstop, so nothing leaks.
	reapQueueCapacity = 1 << 16

	// reapBatchSize is how many queued leaves the worker unlinks per write-lock
	// acquisition — small, so inserts interleave between batches instead of
	// stalling behind a whole-tree pass.
	reapBatchSize = 64
)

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
	keyOwned bool // an ownership callback retained this leaf's key
	key      string
	ownedKey string // canonical allocation returned by the configured key owner
	tips     atomic.Pointer[TipSet]
	deleted  atomic.Bool
	// Negative frequency marks a ghost: a deleted leaf retaining its frequency
	// for a warm restart. Live accesses update frequency and recency atomically.
	freq       atomic.Int32
	chunkIdx   uint32 // owning arena chunk, for reclamation
	lastAccess atomic.Uint64
	pins       atomic.Int32
	data       atomic.Pointer[T]
	// Sweep decay and ghost promotion can both update this under reapMu.RLock.
	lastDecayEpoch atomic.Uint64
}

func noop() {}

func (n *critNode[T]) isDeleted() bool {
	return n.deleted.Load()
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

	deletedCount atomic.Int64 // deleted-but-linked leaves still in the tree
	reapRunning  atomic.Bool  // prevents concurrent reap goroutines

	// reapQueue holds leaves that have gone dead (deleted/evicted) and need to be
	// unlinked from the tree. Populated at delete time, drained by a background
	// worker (see drainReap) so the unlink never rides the hot path. reapDropped
	// counts pushes lost to a full queue; a non-zero value schedules a full-tree
	// reap as a backstop.
	reapQueue     atomic.Pointer[xsync.MPMCQueue[*critNode[T]]]
	reapQueueOnce sync.Once // allocate only when a leaf needs unlinking
	reapDropped   atomic.Int64

	// Eviction policy (lifted from CloxCache as a single bounded domain;
	// see evict.go). Sweeps run serialized under evictMu — a cold path —
	// while the read path only bumps per-leaf freq/lastAccess + the window
	// counters. A sweep advances a CLOCK hand over the leaf arena's slots
	// (CloxCache's slot scan, adapted to the trie), reading them sequentially
	// rather than by per-sample tree descent. evictHand is the hand position,
	// mutated only under evictMu (no atomics needed).
	evictMu        sync.Mutex
	evictHand      uint64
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
	evictNotify    func(key string, tips []EffectRef, data *T)
	// underPressure reports whether the consumer is currently over its eviction
	// target — the keytrie analogue of CloxCache's instantaneous
	// entryCount >= capacity check. A graduation (a leaf's freq crossing k) is
	// counted only while this is true, so adaptive-k measures the current
	// eviction episode instead of accumulating graduations across idle pauses.
	underPressure func() bool
	onFrontier    func(string, *T, bool)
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
	// Two arenas of the same node type — leaves and internal nodes never migrate
	// between roles (isLeaf is set at alloc and never flipped), so a node born in
	// one arena dies there. Splitting them lets the eviction sweep scan only the
	// leaf arena (dense, no internal-node skipping) and lets the sweep reclaim a
	// whole leaf chunk once every slot in it is dead. Individual slots are never
	// reused in place; reclamation is at chunk granularity, and a
	// reclaimed chunk's slot range is recycled through a fresh, never-published
	// array via the arena free list (see dropChunk).
	leafArena     critbitArena[critNode[T]]
	internalArena critbitArena[critNode[T]]

	// reapMu protects node lifetimes and deletion transitions. Readers and
	// inserts share the read lock; deletion, eviction, and the reaper take the
	// write lock so revival cannot race with clearing a leaf or its accounting.
	reapMu sync.RWMutex
	// Incremented under the write lock when existing paths are detached. Range
	// cursors restart after their last key instead of following retired nodes.
	readRevision uint64
}

// NewCritbit creates a new crit-bit trie with leaf payload type T.
func NewCritbit[T any]() *Critbit[T] {
	c := &Critbit[T]{}
	c.ensureInit()

	return c
}

func (c *Critbit[T]) ensureInit() {
	c.initOnce.Do(func() {
		// Leaf slots are born deleted=true (and isLeaf=true) so the eviction sweep
		// skips a slot until allocLeafNode has written it and Insert has published
		// it (deleted=false) after linking. See the sweep in evict.go.
		c.leafArena.init(defaultCritbitArenaChunkSize, func(n *critNode[T]) {
			n.isLeaf = true
			n.deleted.Store(true)
		})
		c.internalArena.init(defaultCritbitArenaChunkSize, nil)
		c.evictK.Store(defaultProtectedFreqThreshold)
		c.rateLow.Store(defaultRateLow)
		c.rateHigh.Store(defaultRateHigh)
	})
}

// allocLeafNode returns a fresh leaf from the leaf arena. The node is born
// deleted=true (the arena init hook) and stays so while its fields are written,
// so the eviction sweep — which scans the leaf arena directly — skips it; the
// caller flips deleted=false only after linking it into the tree, which is also
// when its fields become visible to readers (release).
func (c *Critbit[T]) allocLeafNode(key string, ts *TipSet) *critNode[T] {
	n, ci := c.leafArena.alloc() // born deleted=true via the arena init hook
	n.chunkIdx = ci

	c.retainLeafKey(n, key)
	key = n.key
	c.leafArena.addExtra(ci, c.keyBytes(key)+tipSetBytes(ts))
	// A decider returning false means "do not evict" → pinned. When no decider is
	// installed, no sweep ever runs, so the default false is inert.
	n.pinned = c.evictDecider != nil && !c.evictDecider(key)
	n.tips.Store(ts)
	n.freq.Store(1) // start warm enough to survive one sweep
	n.lastAccess.Store(monotonic())
	// Start the decay epoch at "now": a recycled arena slot retains the epoch
	// of its previous occupant, and a stale epoch would make the sweep charge
	// this leaf for decay it never lived through.
	n.lastDecayEpoch.Store(c.decayEpoch())

	return n
}

func (c *Critbit[T]) allocInternalNode(bytePos uint32, otherbits uint8) *critNode[T] {
	n, ci := c.internalArena.alloc()
	n.chunkIdx = ci
	n.bytePos = bytePos
	n.otherbits = otherbits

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
// It does not add a namespace prefix.
//
// For new keys (old is nil): CAS retry loop for tree structural insertion.
// For existing keys: single CAS comparing old to the current pointer.
//
// On success: returns (nil, true).
// On CAS failure: returns (currentTips, false) — the conflicting tip set.
func (c *Critbit[T]) InsertInternal(key string, old *TipSet, newTips *TipSet) (*TipSet, bool) {
	if c.closed.Load() {
		return nil, false
	}

	c.ensureInit()

	for {
		c.reapMu.RLock()

		if c.closed.Load() {
			c.reapMu.RUnlock()

			return nil, false
		}

		// Load the root under the read lock so reclamation cannot detach and
		// clear a path before insertion finishes following it. A structural
		// CAS on a detached node would link a leaf into an unreachable subtree.
		rootNode := c.root.Load()

		bestLeaf := c.findBestMatch(rootNode, key)
		if bestLeaf != nil && bestLeaf.key == key {
			// Existing key — single CAS attempt.
			// If the leaf is deleted, the caller may pass old=nil (from Contains
			// returning nil). Accept that by swapping old to the actual current
			// pointer so the CAS can succeed.
			current := bestLeaf.tips.Load()
			if old == nil && bestLeaf.isDeleted() {
				old = current
			}

			if bestLeaf.tips.CompareAndSwap(old, newTips) {
				c.leafArena.addExtra(bestLeaf.chunkIdx, tipSetBytes(newTips)-tipSetBytes(old))

				if bestLeaf.deleted.CompareAndSwap(true, false) {
					c.addSize(key, 1)
					// A ghost (freq < 0) was never counted as a deleted leaf;
					// promote it instead of decrementing deletedCount.
					if bestLeaf.freq.Load() < 0 {
						c.promoteIfGhost(bestLeaf)
					} else {
						c.deletedCount.Add(-1)
					}
				}

				c.reapMu.RUnlock()

				if c.onFrontier != nil {
					c.onFrontier(key, bestLeaf.data.Load(), false)
				}

				c.fireTipDelta(old, newTips, nil)

				return nil, true
			}

			tips := bestLeaf.tips.Load()

			c.reapMu.RUnlock()

			return tips, false
		}

		// Locate the link to replace before allocating any arena slots. The
		// root and child links use the same publication and retirement path.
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
			// changed the matching leaf. Retry before allocating orphan slots.
			if node == nil || (!node.isLeaf && !shouldInsertBefore(bytePos, otherbits, node.bytePos, node.otherbits)) {
				c.reapMu.RUnlock()

				continue
			}

			if node.isLeaf {
				actualPos, actualBits := findCritBit(key, node.key)
				if actualPos != bytePos || actualBits != otherbits {
					c.reapMu.RUnlock()

					continue
				}
			}
		}

		newLeaf := c.allocLeafNode(key, newTips) // deleted until linked
		replacement := newLeaf

		if node != nil {
			replacement = c.allocInternalNode(bytePos, otherbits)
			dir := getDirection(key, bytePos, otherbits)
			replacement.child[dir].Store(newLeaf)
			replacement.child[1-dir].Store(node)
		}

		if link.CompareAndSwap(node, replacement) {
			newLeaf.deleted.Store(false)
			c.addSize(key, 1)
			c.reapMu.RUnlock()

			if c.onFrontier != nil {
				c.onFrontier(key, newLeaf.data.Load(), false)
			}

			c.fireTipDelta(old, newTips, nil)

			return nil, true
		}

		// Unlinked slots must be retired exactly once so they do not pin
		// their chunks. The leaf is still deleted, so eviction skips it.
		c.retireLeaf(newLeaf)

		if replacement != newLeaf {
			c.retireInternal(replacement)
		}

		c.reapMu.RUnlock()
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

// RemoveTipsInternal drops refs from key's tip set (CAS retry). The CAS runs under the
// reap read-lock like every other leaf-field mutation: compaction (write lock)
// relocates leaves, and a CAS landing on a relocated husk would be silently
// lost. The delta fires outside the lock (the hook may re-enter the trie).
func (c *Critbit[T]) RemoveTipsInternal(key string, refs []EffectRef) {
	if len(refs) == 0 {
		return
	}

	c.reapMu.RLock()

	leaf := c.liveLeaf(key)
	if leaf == nil {
		c.reapMu.RUnlock()

		return
	}

	for {
		current := leaf.tips.Load()
		if current == nil {
			c.reapMu.RUnlock()

			return
		}

		kept := tipDifference(current.tips, refs)
		if len(kept) == len(current.tips) {
			c.reapMu.RUnlock()

			return // nothing to remove
		}

		newTips := &TipSet{tips: kept}
		if leaf.tips.CompareAndSwap(current, newTips) {
			c.leafArena.addExtra(leaf.chunkIdx, tipSetBytes(newTips)-tipSetBytes(current))
			c.reapMu.RUnlock()

			if c.onFrontier != nil {
				c.onFrontier(key, leaf.data.Load(), false)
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
	tips, _ := c.deleteAndSnapshot(key, old, false)

	return tips
}

// DeleteForFlushInternal keeps reference accounting but skips the per-key
// storage observer. The database epoch invalidates the entire generation.
func (c *Critbit[T]) DeleteForFlushInternal(key string) (*TipSet, *T) {
	return c.deleteAndSnapshot(key, nil, true)
}

func (c *Critbit[T]) deleteAndSnapshot(key string, old *TipSet, flush bool) (*TipSet, *T) {
	c.reapMu.Lock()

	leaf := c.liveLeaf(key)
	if leaf == nil {
		c.reapMu.Unlock()

		return nil, nil
	}

	if flush {
		old = leaf.tips.Load()
	}

	if !leaf.tips.CompareAndSwap(old, nil) {
		c.reapMu.Unlock()

		return nil, nil
	}

	leaf.deleted.Store(true)
	// The tips CAS already detached old; release the payload and account both.
	droppedData := c.clearLeaf(leaf, old)
	deleted := c.deletedCount.Add(1)
	c.enqueueReap(leaf)

	c.reapMu.Unlock()

	// Release the tips and the payload's references — DeleteAndSnapshot bypasses
	// the eviction notify, so this is the only refcount signal for FlushIndex.
	if !flush && c.onFrontier != nil {
		c.onFrontier(key, droppedData, true)
	}

	c.fireTipDelta(old, nil, droppedData)

	live := c.size.Load()
	if deleted > 0 && deleted > (live+deleted)/10 {
		c.maybeReap()
	}

	return old, droppedData
}

// SizeInternal returns the live key count across all namespaces.
func (c *Critbit[T]) SizeInternal() int64 {
	if c.closed.Load() {
		return 0
	}

	return c.size.Load()
}

// ArenaBytes returns the combined slot-array footprint of the leaf and internal
// arenas. Append-only growth means this tracks the high-water mark of allocated
// nodes and only drops when a whole chunk is reclaimed — so it is the direct
// measure of trie-skeleton memory, distinct from the vertex pool's effect bytes.
func (c *Critbit[T]) ArenaBytes() int64 {
	if c.closed.Load() {
		return 0
	}

	return c.leafArena.bytes() + c.internalArena.bytes()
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

// liveLeaf resolves an exact, live key. The caller holds reapMu until it has
// finished using the node, including any mutation and memory accounting.
func (c *Critbit[T]) liveLeaf(key string) *critNode[T] {
	if c.closed.Load() {
		return nil
	}

	leaf := c.findBestMatch(c.root.Load(), key)
	if leaf == nil || leaf.key != key || leaf.isDeleted() {
		return nil
	}

	return leaf
}

// TryClaimKeyInternal checks a raw key and returns a no-op release on success.
func (c *Critbit[T]) TryClaimKeyInternal(key string) (exists bool, release ReleaseClaimFunc) {
	c.reapMu.RLock()
	defer c.reapMu.RUnlock()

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
	c.reapMu.Lock()
	defer c.reapMu.Unlock()

	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}

	c.root.Store(nil)
	c.readRevision++
	c.size.Store(0)
	c.logicalSize.Store(0)

	if c.releaseKey != nil {
		for _, chunk := range c.leafArena.list.Load().chunks {
			if chunk == nil {
				continue
			}

			for i := range chunk.nodes {
				c.releaseLeafKey(&chunk.nodes[i])
			}
		}
	}

	c.leafArena.clear()
	c.internalArena.clear()
	c.reapQueue.Store(nil)

	return nil
}

// SetFrontierObserver installs a startup-only observer of successful frontier
// transitions. The observer runs outside trie locks and may see a newer frontier.
func (c *Critbit[T]) SetFrontierObserver(fn func(string, *T, bool)) { c.onFrontier = fn }
