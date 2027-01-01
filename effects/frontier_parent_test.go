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
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestClosureParentLinksBoundIncrementalDiscovery(t *testing.T) {
	for _, length := range []int{64, 1024} {
		t.Run(fmt.Sprint(length), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			before, _, _ := e.DAGStats()
			total := 0

			preSubscribe(e, "k")

			arrivals := make(Effects)
			supplyRecords(t, e, arrivals)

			for n := 1; n <= length; n++ {
				tip := Tip{7, uint64(n)}

				var deps []Tip
				if n > 1 {
					deps = []Tip{{7, uint64(n - 1)}}
				}

				arrivals[tip] = residentCutEffect(tip, deps...)

				walked, err := publishCountedClosure(t, e, tip)
				if err != nil {
					t.Fatal(err)
				}

				total += walked
				if walked > 2 {
					t.Fatalf("arrival %d expanded %d vertices", n, walked)
				}

				requireFrontier(t, e, tip)
			}

			// Include publication maintenance in the work bound. This
			// chain has no snapshots, so it cannot yield a reclamation cut.
			after, _, _ := e.DAGStats()
			if after-before > uint64(12*length) {
				t.Fatalf("%d arrivals caused %d vertex lookups", length, after-before)
			}

			t.Logf("%d arrivals expanded %d vertices, %d pool hits", length, total, after-before)
		})
	}
}

func TestClosureParentLinksPreserveDelayedAncestorAndSibling(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	base, middle, current, sibling := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}, Tip{8, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{
		base: cutEffect(base), middle: cutEffect(middle, base),
		current: cutEffect(current, middle),
	})
	receiveCutEffects(t, e, map[Tip]*pb.Effect{sibling: cutEffect(sibling, base)})
	e.installIngestedTips(logicalAddress("k"), current)

	op := newClosureOperation(e)
	defer op.release()

	vertices, _ := countClosureWork(op)

	live, complete, err := op.publish(logicalAddress("k"), []Tip{base, sibling}, true)
	if !complete || err != nil {
		t.Fatalf("complete=%t err=%v", complete, err)
	}

	requireCutTips(t, live, []Tip{current, sibling})

	if vertices[base] != 0 || vertices[middle] != 0 {
		t.Fatalf("reopened established ancestry: %v", vertices)
	}
}

func TestClosureParentLinksAfterLocalPublication(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	key := logicalAddress("k")

	const length = 1024
	for n := 1; n <= length; n++ {
		tip := Tip{7, uint64(n)}

		var deps []Tip
		if n > 1 {
			deps = []Tip{{7, uint64(n - 1)}}
		}

		putCutEffects(t, e, map[Tip]*pb.Effect{tip: cutEffect(tip, deps...)})
	}

	for n := length; n <= length+64; n++ {
		tip := Tip{7, uint64(n)}
		if n > length {
			putCutEffects(t, e, map[Tip]*pb.Effect{tip: cutEffect(tip, Tip{7, uint64(n - 1)})})
		}

		e.updateIndex(key, e.index.ContainsInternal(key), tip)
		op := newClosureOperation(e)
		vertices, _ := countClosureWork(op)
		// Associated-key discovery retains its work without publishing a key.
		live, complete, err := op.run(key, []Tip{tip}, false, true)
		op.release()

		if !complete || err != nil {
			t.Fatalf("arrival %d: complete=%t err=%v", n, complete, err)
		}

		requireCutTips(t, live, []Tip{tip})

		limit := 2 // The arrival and its immediate predecessor.
		if n == length {
			limit = length // New key: establish all previously unknown history.
		}

		if len(vertices) > limit {
			t.Fatalf("arrival %d expanded %d vertices, limit %d", n, len(vertices), limit)
		}
	}
}
