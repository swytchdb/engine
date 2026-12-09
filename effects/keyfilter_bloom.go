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

package effects

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/zeebo/xxh3"
)

// BloomChain is the cluster key filter: an approximate set of keys that only
// grows and has no false negatives, read and written without locks.
//
// It is a chain of blocked Bloom filters. A segment is an array of 64-byte
// blocks, each one cache line of eight 64-bit lanes; a key selects one block
// per segment and two bits in each of its lanes. Adding a key ORs its bits
// into the newest segment with atomic operations and a lookup loads them, so
// neither takes a lock, and no bit is ever moved or cleared: once Add
// returns, every lookup that starts later finds the key. Segments are never
// removed and every lookup checks all of them, so moving on to a new segment
// cannot lose a key either.
//
// Segment i is sized for bloomFirstCapacity<<i keys at a false-positive rate
// of 2.5e-5·0.75^i, so the rates of all segments together stay below 1e-4
// however long the chain grows, while the number of segments, and the cache
// lines an absent key costs, grows with the logarithm of the key count.
// bloomBitsPerKey holds each segment's size for that rate in this layout.
//
// A segment is left for a new one once about its capacity of keys has been
// added to it. The count is sampled to keep writers off a shared counter: an
// addition that changes the segment is counted only when the key's hash has
// its low bloomSampleBits bits clear, one key in 64. The number of keys a
// segment takes is therefore random. Its mean is the capacity and its
// standard deviation 8/sqrt(capacity) of it: about 12% for the first segment,
// shrinking for the larger ones after it. Nothing bounds it. A segment that
// takes more keys than its capacity answers more false positives than its
// share, which costs needless subscribes, never a wrong miss.
//
// Filters cross the wire, so the hash and layout are fixed by
// bloomChainFormat: a filter built on one node must answer identically on
// another, and any change that moves a key's bits needs a new format.
type BloomChain struct {
	segments atomic.Pointer[[]*bloomSegment] // oldest first; replaced, never modified
	grow     sync.Mutex                      // serializes adding segments
}

// keyHash is the one hash of a key that every segment's positions derive
// from, so a key is hashed once per lookup however many filters it checks.
type keyHash = xxh3.Uint128

func hashKey(key string) keyHash { return xxh3.HashString128(key) }

const (
	bloomLanes         = 8 // 64-bit lanes per block: one cache line
	bloomFirstCapacity = 4096
	bloomSampleBits    = 6

	// bloomChainFormat tags the wire layout: the format byte, the segment
	// count, then each segment's lanes as little-endian uint64s, oldest
	// segment first. A segment's size follows from its position.
	bloomChainFormat = 1
)

// bloomBitsPerKey[i] is the filter bits per key of segment i: the fewest that
// keep a full segment's false-positive rate within 2.5e-5·0.75^i for blocks of
// eight 64-bit lanes with two bits set per lane, where a block's key count is
// Poisson-distributed.
var bloomBitsPerKey = [...]uint64{
	27, 28, 29, 30, 31, 32, 33, 34, 36, 37, 38, 39, 40, 42, 43, 44, 46, 47, 49, 51,
	52, 54, 56, 58, 59, 61, 63, 65, 68, 70, 72, 75, 77, 80, 82, 85, 88, 91, 94, 98,
}

// bloomMaxSegments bounds the chain. The last segment alone is sized for more
// than 10^15 keys; were it ever reached, it would keep taking keys at a rising
// false-positive rate rather than refuse them.
const bloomMaxSegments = len(bloomBitsPerKey)

type bloomSegment struct {
	words  []uint64 // blocks*bloomLanes lanes, starting on a cache line
	blocks uint64
	seed   uint64
	limit  uint64 // sampled additions after which the chain adds a segment

	_       [64]byte      // keeps writers' counting off the line lookups read
	sampled atomic.Uint64 // sampled additions that changed this segment
}

func bloomSegmentCapacity(i int) uint64 { return uint64(bloomFirstCapacity) << i }

func bloomSegmentBlocks(i int) uint64 {
	const blockBits = bloomLanes * 64

	return (bloomSegmentCapacity(i)*bloomBitsPerKey[i] + blockBits - 1) / blockBits
}

func newBloomSegment(i int) *bloomSegment {
	blocks := bloomSegmentBlocks(i)

	return &bloomSegment{
		words:  cacheAlignedWords(blocks * bloomLanes),
		blocks: blocks,
		seed:   mix64(uint64(i+1) * 0x9e3779b97f4a7c15),
		limit:  bloomSegmentCapacity(i) >> bloomSampleBits,
	}
}

// cacheAlignedWords returns n zeroed words starting on a 64-byte boundary, so
// each block is one cache line.
func cacheAlignedWords(n uint64) []uint64 {
	buf := make([]uint64, n+bloomLanes-1)
	skip := uint64((bloomLanes - uintptr(unsafe.Pointer(unsafe.SliceData(buf)))/8%bloomLanes) % bloomLanes)

	return buf[skip : skip+n : skip+n]
}

// mix64 is the SplitMix64 finalizer.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31

	return x
}

// locate returns the index of the key's first lane in this segment and the
// bits it sets in each lane: two distinct bits per lane, drawn from twelve
// bits of the hash remixed with the segment's seed. The seed keeps a key's
// positions in one segment independent of its positions in the others.
func (s *bloomSegment) locate(h keyHash) (uint64, [bloomLanes]uint64) {
	block, _ := bits.Mul64(mix64(h.Lo^s.seed), s.blocks)
	first := mix64(h.Hi ^ s.seed)
	draws := [2]uint64{first, mix64(first ^ h.Lo)}

	var masks [bloomLanes]uint64

	for l := range masks {
		v := draws[l/5] >> (12 * (l % 5))
		a := v & 63
		b := (a + 1 + (v>>6&63)%63) & 63
		masks[l] = 1<<a | 1<<b
	}

	return block * bloomLanes, masks
}

func (s *bloomSegment) contains(h keyHash) bool {
	base, masks := s.locate(h)
	block := s.words[base : base+bloomLanes : base+bloomLanes]

	for l, m := range masks {
		if atomic.LoadUint64(&block[l])&m != m {
			return false
		}
	}

	return true
}

// insert sets the key's bits, reporting whether any was clear.
func (s *bloomSegment) insert(h keyHash) bool {
	base, masks := s.locate(h)
	block := s.words[base : base+bloomLanes : base+bloomLanes]
	changed := false

	for l, m := range masks {
		if atomic.LoadUint64(&block[l])&m != m {
			atomic.OrUint64(&block[l], m)

			changed = true
		}
	}

	return changed
}

func (c *BloomChain) chain() []*bloomSegment {
	if p := c.segments.Load(); p != nil {
		return *p
	}

	return nil
}

// MaybeContains reports whether key may be in the set; false is authoritative.
func (c *BloomChain) MaybeContains(key string) bool { return c.containsHash(hashKey(key)) }

func (c *BloomChain) containsHash(h keyHash) bool {
	segs := c.chain()
	// The newest segment is the largest, so the likeliest to hold the key.
	for _, seg := range slices.Backward(segs) {
		if seg.contains(h) {
			return true
		}
	}

	return false
}

// Add inserts key, reporting whether the set's answers changed: false when
// the chain already reported the key.
func (c *BloomChain) Add(key string) bool { return c.addHash(hashKey(key)) }

func (c *BloomChain) addHash(h keyHash) bool {
	// A key some segment already reports stays reported, so adding it again
	// would only spend the newest segment's capacity.
	if c.containsHash(h) {
		return false
	}

	segs := c.chain()
	if len(segs) == 0 {
		segs = c.extend(nil)
	}

	newest := segs[len(segs)-1]
	if !newest.insert(h) {
		return false
	}

	// Exactly one addition brings the count to the limit, so one writer
	// extends the chain. A writer still adding to this segment after that is
	// harmless: the key lands in a segment every lookup still checks.
	if h.Lo&(1<<bloomSampleBits-1) == 0 && newest.sampled.Add(1) == newest.limit {
		c.extend(newest)
	}

	return true
}

// extend adds a segment after newest, the chain's newest segment when the
// caller looked (nil for an empty chain), and returns the chain. It adds
// nothing if another writer already did.
func (c *BloomChain) extend(newest *bloomSegment) []*bloomSegment {
	c.grow.Lock()
	defer c.grow.Unlock()

	segs := c.chain()

	var last *bloomSegment
	if len(segs) > 0 {
		last = segs[len(segs)-1]
	}

	if last != newest || len(segs) == bloomMaxSegments {
		return segs
	}

	next := make([]*bloomSegment, len(segs)+1)
	copy(next, segs)
	next[len(segs)] = newBloomSegment(len(segs))
	c.segments.Store(&next)

	return next
}

// marshal serializes the chain in bloomChainFormat. Additions running
// concurrently may be partly included; one that returned before marshal
// started is included whole.
func (c *BloomChain) marshal() []byte {
	segs := c.chain()

	size := 2
	for _, s := range segs {
		size += len(s.words) * 8
	}

	out := make([]byte, 2, size)
	out[0] = bloomChainFormat
	out[1] = byte(len(segs))

	for _, s := range segs {
		for i := range s.words {
			out = binary.LittleEndian.AppendUint64(out, atomic.LoadUint64(&s.words[i]))
		}
	}

	return out
}

// unmarshalBloomChain decodes a chain from marshal. It checks the format and
// the exact length before allocating anything: the input comes from a peer.
func unmarshalBloomChain(data []byte) (*BloomChain, error) {
	if len(data) < 2 || data[0] != bloomChainFormat {
		return nil, errors.New("bloom chain: unknown format")
	}

	count := int(data[1])
	if count > bloomMaxSegments {
		return nil, errors.New("bloom chain: too many segments")
	}

	body := data[2:]

	var want uint64
	for i := range count {
		want += bloomSegmentBlocks(i) * bloomLanes * 8
	}

	if uint64(len(body)) != want {
		return nil, errors.New("bloom chain: length does not match its segments")
	}

	segs := make([]*bloomSegment, count)
	for i := range segs {
		s := newBloomSegment(i)
		for j := range s.words {
			s.words[j] = binary.LittleEndian.Uint64(body[j*8:])
		}

		body = body[len(s.words)*8:]
		segs[i] = s
	}

	c := &BloomChain{}
	if count > 0 {
		c.segments.Store(&segs)
	}

	return c, nil
}
