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

import "cmp"

type evictionCandidate[T any] struct {
	leaf   *critNode[T]
	access uint64
}

// evictionSample classifies one bounded sweep. Candidates can be detached
// or promoted before the eviction attempt, so the caller rechecks them.
type evictionSample[T any] struct {
	// Cold and protected leaves fill the front, ghosts fill the back.
	// A retained leaf may already be empty, even the oldest protected one.
	candidates                   []evictionCandidate[T]
	coldEnd, liveEnd, ghostStart int
	threshold                    int32
	epoch                        uint64
}

func (s *evictionSample[T]) consider(leaf *critNode[T]) {
	candidate := evictionCandidate[T]{leaf: leaf, access: leaf.lastAccess.Load()}
	if leaf.isDeleted() {
		if leaf.freq.Load() >= 0 || leaf.data.Load() != nil {
			return // pending publication
		}

		s.ghostStart--
		s.candidates[s.ghostStart] = candidate

		return
	}

	// Ghosts do not decay; pinned leaves do, so their frequency remains honest
	// if they are later unpinned. Decay precedes the protection decision.
	if s.epoch > 0 {
		decayLeaf(leaf, s.epoch)
	}

	if leaf.pinned || leaf.pins.Load() != 0 {
		return
	}

	// Zero disables frequency protection: every unpinned live leaf is eligible.
	s.candidates[s.liveEnd] = candidate
	if s.threshold == 0 || leaf.freq.Load() <= s.threshold {
		s.candidates[s.coldEnd], s.candidates[s.liveEnd] = candidate, s.candidates[s.coldEnd]
		s.coldEnd++
	}

	s.liveEnd++
}

func oldestCandidateFirst[T any](a, b evictionCandidate[T]) int {
	return cmp.Compare(a.access, b.access)
}

// Consume sampled ghosts in recency order, skipping concurrent promotions.
// Both capacity trimming and protected-leaf fallback use this same cursor.
func (c *Critbit[T]) reclaimOldestGhost(sample *evictionSample[T]) bool {
	for sample.ghostStart < len(sample.candidates) {
		leaf := sample.candidates[sample.ghostStart].leaf
		sample.ghostStart++

		if c.reclaimGhost(leaf) {
			return true
		}
	}

	return false
}
