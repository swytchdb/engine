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

package stn

// cardinality visits vertices by the number of already visited neighbors.
// Each bucket is a doubly linked list, so moving a vertex costs O(1) and a
// complete search costs O(V+E). A negative count marks a removed vertex.
type cardinality struct {
	first    []int // bucket heads, indexed by neighbor count
	vertices []cardinalityVertex
	max      int
}

type cardinalityVertex struct{ next, prev, count int }

func newCardinality(n int) cardinality {
	q := cardinality{first: make([]int, n), vertices: make([]cardinalityVertex, n)}
	for v := range n {
		q.first[v] = -1
		q.vertices[v] = cardinalityVertex{next: v - 1, prev: v + 1}
	}

	if n > 0 {
		q.first[0] = n - 1
		q.vertices[n-1].prev = -1
	}

	return q
}

func (q *cardinality) contains(v int) bool { return q.vertices[v].count >= 0 }

func (q *cardinality) remove(v int) {
	entry := &q.vertices[v]
	if entry.prev < 0 {
		q.first[entry.count] = entry.next
	} else {
		q.vertices[entry.prev].next = entry.next
	}

	if entry.next >= 0 {
		q.vertices[entry.next].prev = entry.prev
	}

	entry.count = -1
}

func (q *cardinality) increment(v int) {
	count := q.vertices[v].count + 1
	q.remove(v)

	next := q.first[count]
	q.vertices[v] = cardinalityVertex{next: next, prev: -1, count: count}
	q.first[count] = v

	if next >= 0 {
		q.vertices[next].prev = v
	}

	q.max = max(q.max, count)
}

func (q *cardinality) maximum() int {
	for q.max >= 0 && q.first[q.max] < 0 {
		q.max--
	}

	if q.max < 0 {
		return -1
	}

	return q.first[q.max]
}
