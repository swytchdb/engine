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
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/stn"
)

func TestMVCCViewOption(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts ContextOptions
		want string
	}{
		{"enabled", ContextWith(MysqlRepeatableRead...), "old"},
		{"disabled", ContextWith(MvccViewOff), "new"},
		{"disabled-with-observations", ContextWith(MvccViewOff, EmitReadObservations), "new"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := NewEngine(EngineConfig{})

			t.Cleanup(func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			})
			historicalTestWrite(t, e, map[string]string{"a": "old", "b": "old"}, false)
			tx := e.NewContext()
			tx.SetTxnOpts(tc.opts)

			tx.BeginTx()
			defer tx.Abort()

			for _, key := range []string{"a", "b"} {
				if key == "b" {
					tx.RefreshMvccView()
				}

				historicalTestWrite(t, e, map[string]string{key: "new"}, false)

				got, _, err := tx.GetSnapshot(key)
				if err != nil || string(got.GetScalar().GetRaw()) != tc.want {
					t.Fatalf("read %s = %v, %v, want %q", key, got, err, tc.want)
				}

				if !tc.opts.HasMvccView() && (tx.txSnapshot != nil || tx.history.progress != nil) {
					t.Fatal("disabled MVCC retained a historical view")
				}

				if slices.Contains(tx.PendingKeys(), key) != tc.opts.HasReadObservations() {
					t.Fatalf("unexpected read observations: %v", tx.PendingKeys())
				}
			}

			if err := tx.Emit(scalarSet("result", "written")); err != nil {
				t.Fatal(err)
			}

			if err := tx.Flush(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMVCCBlindWriteDefersReadViewAndConflictCheck(t *testing.T) {
	e := NewEngine(EngineConfig{})

	t.Cleanup(func() { _ = e.Close() })
	historicalTestWrite(t, e, map[string]string{"k": "base"}, true)
	base := e.index.Contains("k").Tips()

	writer := e.NewContext()

	writer.BeginTx()
	defer writer.Abort()

	historicalTestWrite(t, e, map[string]string{"k": "concurrent"}, true)

	if err := writer.Emit(scalarSet("k", "mine")); err != nil {
		t.Fatal(err)
	}

	key := logicalAddress("k")
	if got := writer.keys[key].initialTips.Tips(); !slices.Equal(got, base) {
		t.Fatalf("blind write consumed %v, want %v", got, base)
	}

	if writer.txSnapshot.views[key] != nil {
		t.Fatal("blind write prepared a value read")
	}

	got, _, err := writer.GetSnapshot("k")
	if err != nil || string(got.GetScalar().GetRaw()) != "mine" {
		t.Fatalf("read own write: value=%v error=%v", got, err)
	}

	if tips := writer.txSnapshot.views[key].frontiers[key].resolved; !slices.Equal(tips, base) {
		t.Fatalf("read selected %v, write consumed %v", tips, base)
	}

	if err := writer.Flush(); !errors.Is(err, ErrTxnAborted) {
		t.Fatalf("commit after competing write: %v", err)
	}
}

func TestMVCCCompletedBindSelectsOnlyAccessedFrontiers(t *testing.T) {
	for _, width := range []int{2, 128} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			e := NewEngine(EngineConfig{})

			t.Cleanup(func() { _ = e.Close() })

			writer := e.NewContext()
			writer.BeginTx()

			for i := range width {
				if err := writer.Emit(scalarSet(fmt.Sprintf("key-%04d", i), fmt.Sprint(i))); err != nil {
					t.Fatal(err)
				}
			}

			if err := writer.Flush(); err != nil {
				t.Fatal(err)
			}

			reader := e.NewContext()

			reader.BeginTx()
			defer reader.Abort()

			for n, i := range []int{width - 1, 0} {
				got, _, err := reader.GetSnapshot(fmt.Sprintf("key-%04d", i))
				if err != nil || string(got.GetScalar().GetRaw()) != fmt.Sprint(i) {
					t.Fatalf("read %d: value=%v err=%v", i, got, err)
				}

				if got := len(reader.txSnapshot.decided); got != n+1 {
					t.Fatalf("selected %d effects for %d accessed frontiers in a %d-key bind", got, n+1, width)
				}
			}
		})
	}
}

// Both reads must use the normal reconstruction snapshot boundary, even after
// another key has been frozen and even without bind evidence for old data.
func TestMVCCReconstructsCompactedHistoricalFrontiers(t *testing.T) {
	for _, future := range []bool{false, true} {
		t.Run(fmt.Sprintf("newer-snapshot=%t", future), func(t *testing.T) {
			log := newSnapshotLog()
			e := newSnapshotEngine(log)

			t.Cleanup(func() { _ = e.Close() })

			s := &transactionSnapshot{engine: e, at: stn.Sample{Domain: 1, Tick: 500}, expiryAt: time.Now(), clocks: e.clockEvidence()}

			for _, key := range []string{"a", "b"} {
				makeSnapshot := func(stamp int64, value string, deps ...Tip) Tip {
					return log.putEffect(&pb.Effect{
						Key: []byte(key), NodeId: 1, Hlc: sTs(stamp), Deps: toPbRefs(deps),
						Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
							Collection: pb.CollectionKind_SCALAR,
							State:      &pb.ReducedEffect{Collection: pb.CollectionKind_SCALAR, Op: pb.EffectOp_INSERT_OP, Scalar: scalarInsertRaw([]byte(value))},
						}},
					})
				}
				old := makeSnapshot(100, "old-"+key, Tip{99, 99})

				current := old
				if future {
					current = makeSnapshot(600, "new-"+key, old)
				}

				e.index.Insert(key, nil, keytrie.NewTipSet(current))

				internal := logicalAddress(key)

				tips, err := s.tips(context.Background(), internal)
				if err != nil || !slices.Equal(tips.Tips(), []Tip{old}) {
					t.Fatalf("historical tips for %s: %v, %v", key, tips, err)
				}

				got, _, err := e.reconstructWithView(internal, tips.Tips(), "reader", s.views[internal])
				if err != nil || string(got.GetScalar().GetRaw()) != "old-"+key {
					t.Fatalf("reconstructed %s: %v, %v", key, got, err)
				}
			}
		})
	}
}

func TestMVCCHistoricalFrontierIgnoresCrossKeyObservations(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)

	t.Cleanup(func() { _ = e.Close() })

	put := func(key, value string, stamp int64, deps ...Tip) Tip {
		eff := scalarSet(key, value)
		eff.NodeId, eff.Hlc, eff.Deps = 1, sTs(stamp), toPbRefs(deps)

		return log.putEffect(eff)
	}
	old := put("a", "old-a", 100)
	other := put("b", "not-a", 200)
	supplyRecords(t, e, Effects{other: e.vertex(logicalAddress("b"), other).Effect()})
	current := put("a", "new-a", 600, old, other)
	s := &transactionSnapshot{engine: e, at: stn.Sample{Domain: 1, Tick: 500}, clocks: e.clockEvidence(), decided: make(map[Tip]bool)}

	tips, err := e.historicalFrontier(context.Background(), logicalAddress("a"), []Tip{current}, func(tip Tip, eff *pb.Effect) (bool, error) {
		return s.member(context.Background(), tip, eff)
	})
	if err != nil || !slices.Equal(tips, []Tip{old}) {
		t.Fatalf("historical tips contain another key: %v, %v", tips, err)
	}

	got, _, err := e.reconstructWithView(logicalAddress("a"), tips, "reader", nil)
	if err != nil || string(got.GetScalar().GetRaw()) != "old-a" {
		t.Fatalf("reconstructed: %v, %v", got, err)
	}
}

func TestMVCCReconstructionStillRequiresValueHistory(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)

	t.Cleanup(func() { _ = e.Close() })

	eff := scalarSet("a", "value")
	eff.NodeId, eff.Hlc, eff.Deps = 1, sTs(100), toPbRefs([]Tip{{99, 99}})
	tip := log.putEffect(eff)
	e.index.Insert("a", nil, keytrie.NewTipSet(tip))
	s := &transactionSnapshot{engine: e, at: stn.Sample{Domain: 1, Tick: 500}, clocks: e.clockEvidence(), decided: make(map[Tip]bool)}

	tips, err := s.writeTips(context.Background(), logicalAddress("a"))
	if err != nil || !slices.Equal(tips, []Tip{tip}) {
		t.Fatalf("frontier selection demanded value history: %v, %v", tips, err)
	}

	if _, _, err := e.reconstructWithView(logicalAddress("a"), tips, "reader", nil); err == nil {
		t.Fatalf("reconstruction hid required missing history: %v", err)
	}
}

func TestMVCCHistoricalBindRetreatsToConsumedTips(t *testing.T) {
	for _, first := range []string{"a", "b"} {
		t.Run(first, func(t *testing.T) {
			e := NewEngine(EngineConfig{})

			t.Cleanup(func() { _ = e.Close() })

			historicalTestWrite(t, e, map[string]string{"a": "old-a", "b": "old-b"}, true)

			oldTips := map[string][]Tip{"a": e.index.Contains("a").Tips(), "b": e.index.Contains("b").Tips()}
			reader := e.NewContext()

			reader.BeginTx()
			defer reader.Abort()

			historicalTestWrite(t, e, map[string]string{"a": "new-a", "b": "new-b"}, true)

			keys := []string{"a", "b"}
			if first == "b" {
				slices.Reverse(keys)
			}

			for range 2 {
				for _, key := range keys {
					got, tips, err := reader.GetSnapshot(key)
					if err != nil || string(got.GetScalar().GetRaw()) != "old-"+key || !slices.Equal(tips, oldTips[key]) {
						t.Fatalf("historical %s: value=%v tips=%v err=%v", key, got, tips, err)
					}
				}
			}
		})
	}
}

func TestMVCCTemporalChoiceSurvivesEvidenceTightening(t *testing.T) {
	for _, included := range []bool{false, true} {
		t.Run(fmt.Sprint(included), func(t *testing.T) {
			e := &Engine{}
			s := &transactionSnapshot{at: stn.Sample{Domain: 1, Tick: 500}, clocks: e.clockEvidence(), decided: make(map[Tip]bool)}
			eff := &pb.Effect{NodeId: 2, Hlc: sTs(100)}
			tip := Tip{2, 1}

			if !included {
				eff.NodeId, eff.Hlc = 1, sTs(600)
			}

			if got, err := s.member(context.Background(), tip, eff); err != nil || got != included {
				t.Fatalf("initial selection: included=%t err=%v", got, err)
			}

			if included {
				var err error

				s.clocks, err = s.clocks.Before(stn.Sample{Domain: 1, Tick: 600}, effectSample(tip, eff))
				if err != nil {
					t.Fatal(err)
				}
			}

			if got, err := s.member(context.Background(), tip, eff); err != nil || got != included {
				t.Fatalf("reversed selection: included=%t err=%v", got, err)
			}
		})
	}
}
