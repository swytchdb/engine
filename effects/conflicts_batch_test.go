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
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestConflictReportUnavailableSibling(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	e, log, binds := conflictLottery(t, "alice", "bob")
	defer closeTestEngine(t, e)

	key, sibling := logicalAddress("winner"), logicalAddress("payout:alice")
	tips := e.index.ContainsInternal(key).Tips()
	saved := e.index.ContainsInternal(sibling).Tips()
	walks := make(map[string]*bindWalk)
	acquired := make(vertices)

	anchors, verdicts, err := e.bindKeyClosure(key, tips, walks, nil, acquired)
	if err != nil {
		t.Fatal(err)
	}

	// Discovery succeeded. Evict one participant before checking whether
	// newer dependencies have resolved the conflict report.
	Hooks.ShouldUnsubscribe.Add(1, func(*Engine, string, bool) bool { return false })

	if _, released := e.evictResidentData(sibling, e.index.DataInternal(sibling)); !released {
		t.Fatal("could not evict the sibling")
	}

	var available []Tip

	lookups := 0

	Hooks.GetFrontier.Add(1, func(_ *Engine, k string, _ bool, _ []Tip) []Tip {
		if k != sibling {
			t.Fatal(k)
		}

		lookups++

		return available
	})

	nodes := walks[key].nodes
	if _, err := e.unresolvedConflictTip(key, binds["alice"], tips, nodes, nodes.ancestry(key), walks, acquired); !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("unavailable sibling classified as resolved: %v", err)
	}

	lookups = 0

	lost, _, err := e.losersOnKeysAt(anchors, func(k string) []Tip {
		return walks[k].frontier
	}, verdicts, nil, true, walks, acquired, nil)
	if _, ok := lost["bob"]; err != nil || len(lost) != 1 || !ok || lookups == 0 {
		t.Fatalf("lost=%v lookups=%d err=%v", lost, lookups, err)
	}

	if e.index.Contains(conflictDocumentPrefix+"alice") != nil || e.index.Contains(conflictDocumentPrefix+"bob") != nil {
		t.Fatal("reported without checking the sibling")
	}
	// A fresh read still needs the sibling for discovery.
	if _, _, _, err := e.GetSnapshot("winner"); !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("missing required frontier: %v", err)
	}

	available = saved

	provideTestEffects(1, func(_ *Engine, k string, tip Tip, current *pb.Effect) *pb.Effect {
		if k == sibling && current == nil && log.entries[tip] != nil {
			return decodeFixture(t, log.entries[tip])
		}

		return current
	})

	if _, _, _, err := e.GetSnapshot("winner"); err != nil {
		t.Fatal(err)
	}

	conflictDocument(t, e, "alice")
	conflictDocument(t, e, "bob")
}

func TestConflictEffects_ManyWonTipsPreserveAdjudication(t *testing.T) {
	names := make([]string, 16)
	for i := range names {
		names[i] = fmt.Sprintf("txn-%02d", i)
	}

	e, _, _ := conflictLottery(t, names...)
	tips := e.index.Contains("winner").Tips()

	want, _, choiceErr := e.losersOnKeyAt(logicalAddress("winner"), tips, nil, nil, nil, false)
	if choiceErr != nil {
		t.Fatal(choiceErr)
	}

	documents := make(map[string]int)
	indexes := make(map[string]int)

	e.SetOnLocalEffect(func(_ Tip, eff *pb.Effect) {
		if eff.GetData() == nil {
			return
		}

		key := string(eff.GetKey())
		if strings.HasPrefix(key, conflictDocumentPrefix) {
			documents[key]++
		}

		if strings.HasPrefix(key, conflictIndexPrefix) {
			indexes[key]++
			// Notifications must not precede the referenced document.
			if key != conflictDirectory && e.index.Contains(conflictDocumentPrefix+string(eff.GetData().GetRaw())) == nil {
				t.Error("notification emitted before its document was published")
			}
		}
	})

	got, _, choiceErr := e.losersOnKeyAt(logicalAddress("winner"), tips, nil, nil, nil, true)
	if choiceErr != nil {
		t.Fatal(choiceErr)
	}

	if len(want) != len(names)-1 || !maps.Equal(got, want) {
		t.Fatalf("reporting changed adjudication: got %v, want %v", got, want)
	}

	for _, txn := range names {
		if documents[conflictDocumentPrefix+txn] != 1 {
			t.Fatalf("document for %s emitted %d times", txn, documents[conflictDocumentPrefix+txn])
		}
	}

	before := maps.Clone(indexes)

	if _, _, err := e.losersOnKeyAt(logicalAddress("winner"), tips, nil, nil, nil, true); err != nil {
		t.Fatal(err)
	}

	if !maps.Equal(before, indexes) {
		t.Fatal("existing documents did not suppress repeat notifications")
	}
}

func TestConflictEffects_BatchRetriesMissingHistory(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	missing := Tip{1, 42}
	addConflictLottery(e, log, "alice", 1, map[string]Tip{"winner": missing})
	addConflictLottery(e, log, "bob", 2, nil)
	addConflictLottery(e, log, "charlie", 3, nil)
	tips := e.index.Contains("winner").Tips()

	if _, _, err := e.losersOnKeyAt(logicalAddress("winner"), tips, nil, nil, nil, true); err == nil {
		t.Fatal("expected incomplete competition to fail")
	}

	if e.index.Contains(conflictDocumentPrefix+"alice") != nil {
		t.Fatal("incomplete evidence created a document gate")
	}

	if err := log.engine.putFixture(missing, &pb.Effect{
		Key: []byte("winner"), IKey: []byte(logicalAddress("winner")), NodeId: 1, Hlc: sTs(1),
		Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("undecided"))},
	}); err != nil {
		t.Fatal(err)
	}

	if _, _, err := e.losersOnKeyAt(logicalAddress("winner"), tips, nil, nil, nil, true); err != nil {
		t.Fatal(err)
	}

	for _, txn := range []string{"alice", "bob", "charlie"} {
		conflictDocument(t, e, txn)
	}
}

func BenchmarkConflictEffectsReportedWonTips(b *testing.B) {
	for _, n := range []int{8, 32} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			log := newSnapshotLog()

			e := newSnapshotEngine(log)
			for i := range n {
				addConflictLottery(e, log, fmt.Sprintf("txn-%02d", i), byte(i+1), nil)
			}

			tips := e.index.Contains("winner").Tips()
			if _, _, err := e.losersOnKeyAt(logicalAddress("winner"), tips, nil, nil, nil, true); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				if _, _, err := e.losersOnKeyAt(logicalAddress("winner"), tips, nil, nil, nil, true); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
