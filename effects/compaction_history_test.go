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
	"fmt"
	"slices"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

// Compaction must preserve the history selected by an existing transaction,
// including keys it has not accessed yet. Exercise the normal snapshot emission
// and reclamation paths so future history releases must preserve this contract.
func TestCompactionPreservesTransactionHistory(t *testing.T) {
	for _, readBefore := range []bool{false, true} {
		t.Run(fmt.Sprintf("read-before=%t", readBefore), func(t *testing.T) {
			e := newTestEngine(nil)

			t.Cleanup(func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			})
			preSubscribe(e, "k")
			historicalTestWrite(t, e, map[string]string{"k": "old"}, false)
			oldTip := e.index.Contains("k").Tips()[0]

			tx := e.NewContext()

			tx.BeginTx()
			defer tx.Abort()

			if readBefore {
				got, _, err := tx.GetSnapshot("k")
				if err != nil || string(got.GetScalar().GetRaw()) != "old" {
					t.Fatalf("initial transaction read: value=%v error=%v", got, err)
				}
			}

			// Exceed the standalone compaction threshold using public writes.
			for range 6 {
				historicalTestWrite(t, e, map[string]string{"k": "new"}, false)
			}

			compactor := e.NewContext()
			defer compactor.Abort()

			if _, _, err := compactor.GetSnapshot("k"); err != nil {
				t.Fatal(err)
			}

			ck := compactor.keys[logicalAddress("k")]
			if ck == nil {
				t.Fatal("read did not emit a compaction snapshot")
			}

			snapshot, ok := ck.pendingEffect()
			if !ok || snapshot.GetSnapshot().GetState() == nil {
				t.Fatal("compaction did not emit a state snapshot")
			}

			if err := compactor.Flush(); err != nil {
				t.Fatal(err)
			}

			// A second snapshot makes the first an eligible reclamation
			// boundary once enough new effects have accumulated.

			for range 6 {
				historicalTestWrite(t, e, map[string]string{"k": "new"}, false)
			}

			if _, _, err := compactor.GetSnapshot("k"); err != nil {
				t.Fatal(err)
			}

			if compactor.keys[logicalAddress("k")] == nil {
				t.Fatal("read did not emit the second compaction snapshot")
			}

			if err := compactor.Flush(); err != nil {
				t.Fatal(err)
			}

			// Adopt the compacted DAG, dropping the previous cached DAG's pins,
			// then drain any references compaction made reclaimable.
			got, _, _, err := e.GetSnapshot("k")
			if err != nil || string(got.GetScalar().GetRaw()) != "new" {
				t.Fatalf("live read after compaction: value=%v error=%v", got, err)
			}

			got, _, err = tx.GetSnapshot("k")
			if err != nil || string(got.GetScalar().GetRaw()) != "old" {
				t.Fatalf("transaction history lost after compaction: value=%v error=%v", got, err)
			}

			tx.Abort()
			// Ending the transaction removes its overlay. The following
			// publication can release the protected history.
			historicalTestWrite(t, e, map[string]string{"k": "later"}, false)

			if _, _, _, err := e.GetSnapshot("k"); err != nil {
				t.Fatal(err)
			}

			if _, present := e.residentEffect(oldTip); present {
				t.Fatal("history remained pinned after the transaction ended and compaction ran")
			}
		})
	}
}

type historyBroadcaster struct {
	mockBroadcaster

	progress  []HistoryProgress
	processed []Tip
}

func (b *historyBroadcaster) HistoryProgress() []HistoryProgress {
	progress := slices.Clone(b.progress)
	for i := range progress {
		if progress[i].Heartbeat.IsZero() {
			progress[i].Heartbeat = time.Now()
		}
	}

	return progress
}
func (b *historyBroadcaster) RecordHistorySent(pb.NodeID, uint64) {}
func (b *historyBroadcaster) RecordHistoryProcessed(node pb.NodeID, count uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.processed = append(b.processed, Tip{uint64(node), count})
}

func TestCompactionRequiresSubscriberEvidence(t *testing.T) {
	for _, tc := range []struct {
		name       string
		members    []pb.NodeID
		progress   []HistoryProgress
		witness    Tip
		reclaimOld bool
	}{
		{name: "disconnected", members: []pb.NodeID{2}, witness: Tip{42, 9}},
		{name: "unrelated-higher-completion", members: []pb.NodeID{2}, progress: []HistoryProgress{{Node: 2, Processed: 10}}, witness: Tip{42, 9}},
		{name: "processed-witness", members: []pb.NodeID{2}, progress: []HistoryProgress{{Node: 2, Processed: 9}}, witness: Tip{42, 9}, reclaimOld: true},
		{name: "peer-authored-witness", members: []pb.NodeID{2}, progress: []HistoryProgress{{Node: 2, Minted: 3}}, witness: Tip{2, 3}, reclaimOld: true},
		{name: "unknown-other-subscriber", members: []pb.NodeID{2, 3}, progress: []HistoryProgress{{Node: 2, Minted: 3}}, witness: Tip{2, 3}},
		{name: "other-subscriber-removed", members: []pb.NodeID{2}, progress: []HistoryProgress{{Node: 2, Minted: 3}}, witness: Tip{2, 3}, reclaimOld: true},
		{name: "all-subscribers-removed", witness: Tip{2, 3}, reclaimOld: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &historyBroadcaster{progress: tc.progress}
			b.peerIDs = tc.members

			e := newTestEngine(b)
			defer func() { _ = e.Close() }()

			old, cut, latest := Tip{42, 1}, Tip{42, 8}, Tip{42, 20}
			for tip, eff := range map[Tip]*pb.Effect{
				old:        {Key: []byte("k"), Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("old"))}},
				cut:        {Key: []byte("k"), Deps: toPbRefs([]Tip{old}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}},
				tc.witness: {Key: []byte("k"), Deps: toPbRefs([]Tip{cut}), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}},
				latest:     {Key: []byte("k"), Deps: toPbRefs([]Tip{tc.witness}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}},
			} {
				eff.NodeId = tip[0]

				eff.Hlc = sTs(int64(tip[1]))
				eff.IKey = []byte(logicalAddress("k"))

				if err := e.putFixture(tip, eff); err != nil {
					t.Fatal(err)
				}
			}

			e.index.Insert("k", nil, keytrie.NewTipSet(latest))
			e.addPeerSubscriber(logicalAddress("k"), 2)
			e.addPeerSubscriber(logicalAddress("k"), 3)

			if err := e.reclaimHistory(logicalAddress("k")); err != nil {
				t.Fatal(err)
			}

			if v := e.fixtureVertex(cut); v == nil || v.Root() != tc.reclaimOld {
				t.Fatalf("retained snapshot root marker does not match reclamation: %v", tc.reclaimOld)
			}

			if _, present := e.residentEffect(old); present == tc.reclaimOld {
				t.Fatalf("old history present=%t, want reclaimed=%t", present, tc.reclaimOld)
			}

			if _, present := e.residentEffect(latest); !present {
				t.Fatal("reclaimed the live LCA snapshot")
			}

			if len(tc.members) != 0 {
				if _, present := e.residentEffect(cut); !present {
					t.Fatal("reclaimed the snapshot needed beneath the peer's witness")
				}
			}
		})
	}
}

func TestCommitCoversReadRootsBeforeRetiringTransaction(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "a", "b")
	historicalTestWrite(t, e, map[string]string{"a": "old", "b": "old"}, false)

	tx := e.NewContext()

	tx.BeginTx()
	defer tx.Abort()

	txnID := tx.txnID

	before := map[string]Tip{}
	for _, key := range []string{"a", "b"} {
		before[key] = e.index.Contains(key).Tips()[0]
		if _, _, err := tx.GetSnapshot(key); err != nil {
			t.Fatal(err)
		}

		if err := tx.Emit(scalarSet(key, "new")); err != nil {
			t.Fatal(err)
		}
	}

	check := func(key string, tracked bool) {
		t.Helper()

		proof := compactionPool.Get().(*compactionCoverage)
		defer proof.recycle()

		e.historyBoundary(logicalAddress(key), nil, &proof.boundary, &proof.roots)

		if slices.Contains(proof.roots, before[key]) != tracked {
			t.Fatalf("key %s roots %v, tracked=%t", key, proof.roots, tracked)
		}

		frontier := e.index.Contains(key).Tips()
		if len(frontier) != 1 {
			t.Fatalf("key %s frontier %v", key, frontier)
		}

		eff, _ := e.residentEffect(frontier[0])
		if verdict, ok := eff.GetSnapshot().GetTxnVerdicts()[txnID]; !ok || verdict != pb.Verdict_WON {
			t.Fatalf("key %s has no indexed commit verdict for %s", key, txnID)
		}
	}
	calls := 0
	e.OnKeyDataAdded = func(string) {
		calls++

		for key := range before {
			check(key, true)
		}
	}

	if err := tx.Flush(); err != nil {
		t.Fatal(err)
	}

	if calls != 2 {
		t.Fatalf("got %d commit notifications", calls)
	}

	for key := range before {
		check(key, false)
	}
}

// A delayed publication can be older than every active transaction but newer
// in the DAG than the concrete frontier a transaction already selected.
func TestCompactionProtectsConcreteReadsAndSilentSubscribers(t *testing.T) {
	for _, source := range []string{"transaction", "heartbeat", "late-subscription", "witness", "frozen-witness"} {
		t.Run(source, func(t *testing.T) {
			now := time.Now()
			b := &historyBroadcaster{}

			e := newTestEngine(b)
			defer func() { _ = e.Close() }()

			preSubscribe(e, "k")

			key := logicalAddress("k")

			const prefix = 128

			base, previous, latest := Tip{42, prefix + 1}, Tip{42, prefix + 2}, Tip{42, prefix + 4}
			e.nextOff.Store(prefix + 10)

			// A repeated retention proof would load the whole prefix, even
			// though the current value is covered by the latest snapshot.
			chain := make(map[Tip]*pb.Effect)

			for i := uint64(1); i <= prefix; i++ {
				tip := Tip{42, i}

				eff := cutEffect(tip)
				if i > 1 {
					eff.Deps = toPbRefs([]Tip{{42, i - 1}})
				}

				eff.Hlc = sTs(now.Add(-4*time.Minute).UnixNano() + int64(i))
				chain[tip] = eff
			}

			putCutEffects(t, e, chain)

			data := cutEffect(base, Tip{42, prefix})
			data.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{Scalar: scalarInsertRaw([]byte("base"))}}}
			data.Hlc = sTs(now.Add(-3 * time.Minute).UnixNano())
			putCutEffects(t, e, map[Tip]*pb.Effect{base: data})
			e.index.Insert("k", nil, keytrie.NewTipSet(base))

			tx := e.NewContext()
			defer tx.Abort()

			if source == "transaction" {
				tx.BeginTx()

				if _, _, err := tx.GetSnapshot("k"); err != nil {
					t.Fatal(err)
				}
			} else {
				b.peerIDs = []pb.NodeID{2, 3}

				b.progress = []HistoryProgress{{Node: 2, Processed: latest[1], Heartbeat: now}, {Node: 3, Processed: latest[1], Heartbeat: now.Add(-2 * time.Minute)}}
				if source == "witness" || source == "frozen-witness" {
					b.progress[1].Heartbeat = now
					b.progress[1].Processed = 1 // predates the first snapshot
				}

				if source == "frozen-witness" {
					tx.BeginTx()

					b.progress[1].Processed = latest[1]
				}

				e.addPeerSubscriber(key, 2)
				// Beta's transaction began before its first subscription to
				// the key. Its watermark still protects the earlier value.
				if source != "late-subscription" {
					e.addPeerSubscriber(key, 3)
				}
			}

			for i, tip := range []Tip{previous, latest} {
				parent := base
				if i == 1 {
					parent = previous
				}

				snap := cutEffect(tip, parent)
				snap.Hlc = sTs(now.Add(-time.Minute + time.Duration(i)*time.Second).UnixNano())
				snap.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
				receiveCutEffects(t, e, map[Tip]*pb.Effect{tip: snap})
			}

			e.installIngestedTips(key, latest)
			unrelated := e.NewContext()

			unrelated.BeginTx()
			defer unrelated.Abort()

			read := func() {
				t.Helper()

				d := newDag(e, key, "")

				if err := e.prepareDag(d, key, e.index.ContainsInternal(key).Tips()); err != nil {
					t.Fatal(err)
				}

				if d.lcaTip != latest {
					t.Fatalf("retention changed the read LCA to %v", d.lcaTip)
				}
			}
			read()

			if e.fixtureVertex(previous).Root() {
				t.Fatal("released below an in-use frontier")
			}

			unrelated.Abort()

			checkSkipped := func(reason string) {
				t.Helper()

				before, _, _ := e.DAGStats()

				read()

				after, _, _ := e.DAGStats()
				if after-before >= prefix || e.fixtureVertex(previous).Root() {
					t.Fatalf("%s reconsidered the blocked cut: %d loads", reason, after-before)
				}
			}
			checkSkipped("unrelated context closing")

			if source == "witness" {
				b.progress[1].Heartbeat = now.Add(time.Second)

				checkSkipped("heartbeat without a new witness")

				foreign := Tip{42, prefix + 3}
				f := cutEffect(foreign)
				f.Key = []byte("other")
				putCutEffects(t, e, map[Tip]*pb.Effect{foreign: f})
				// A context captures a same-key witness between two reads.
				// The next report names another key, so reclamation can wait.
				b.progress[1].Processed = previous[1]

				tx.BeginTx()

				b.progress[1].Processed = foreign[1]

				checkSkipped("processed witness on another key")
				tx.Abort()
			}

			next := Tip{42, latest[1] + 1}
			write := cutEffect(next, latest)
			write.Hlc = sTs(now.UnixNano())
			receiveCutEffects(t, e, map[Tip]*pb.Effect{next: write})
			e.installIngestedTips(key, next)

			before, _, _ := e.DAGStats()

			read()

			after, _, _ := e.DAGStats()
			if after-before >= prefix {
				t.Fatalf("changed value traversed protected history: %d loads", after-before)
			}

			if _, ok := e.residentEffect(Tip{42, 1}); !ok {
				t.Fatal("changed value released protected history")
			}

			switch source {
			case "transaction", "frozen-witness":
				tx.Abort()
			case "heartbeat", "late-subscription":
				b.progress[1].Heartbeat = now
			default:
				b.progress[1].Processed = latest[1]
			}

			checkSkipped("read after retention ended")

			arrival := Tip{42, next[1] + 1}
			eff := cutEffect(arrival, next)
			eff.Hlc = sTs(now.Add(time.Second).UnixNano())
			receiveCutEffects(t, e, map[Tip]*pb.Effect{arrival: eff})
			e.installIngestedTips(key, arrival)

			if !e.fixtureVertex(previous).Root() {
				t.Fatal("next publication did not advance the boundary after retention ended")
			}
		})
	}
}

func TestCompactionRetainsTwoSnapshots(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	old, previous, between, latest := Tip{42, 1}, Tip{42, 2}, Tip{42, 3}, Tip{42, 4}
	for tip, eff := range map[Tip]*pb.Effect{
		old:      {Key: []byte("k"), Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("old"))}},
		previous: {Key: []byte("k"), Deps: toPbRefs([]Tip{old}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}},
		between:  {Key: []byte("k"), Deps: toPbRefs([]Tip{previous}), Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("new"))}},
		latest:   {Key: []byte("k"), Deps: toPbRefs([]Tip{between}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}},
	} {
		eff.IKey = []byte(logicalAddress("k"))
		if err := e.putFixture(tip, eff); err != nil {
			t.Fatal(err)
		}
	}

	for _, current := range []Tip{previous, latest} {
		if _, ok := e.index.Insert("k", e.index.Contains("k"), keytrie.NewTipSet(current)); !ok {
			t.Fatal("failed to install snapshot frontier")
		}

		if err := e.reclaimHistory(logicalAddress("k")); err != nil {
			t.Fatal(err)
		}

		if _, present := e.residentEffect(old); present != (current == previous) {
			t.Fatalf("frontier %v: oldest history present=%t", current, present)
		}

		for _, retained := range []Tip{previous, between, latest} {
			if _, present := e.residentEffect(retained); !present {
				t.Fatalf("frontier %v: reclaimed retained snapshot or intervening history %v", current, retained)
			}
		}
	}
}

func TestCompactionExcludesCrossKeyObservation(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	// The foreign observation leads back to k, but only folded is on k's
	// proven ancestry below the preceding common snapshot.
	observed, foreign, folded, previous, latest := Tip{42, 1}, Tip{42, 2}, Tip{42, 3}, Tip{42, 4}, Tip{42, 5}
	nodes := map[Tip]*pb.Effect{
		observed: cutEffect(observed), foreign: cutEffect(foreign, observed),
		folded: cutEffect(folded), previous: cutEffect(previous, foreign, folded),
		latest: cutEffect(latest, previous),
	}

	nodes[foreign].Key = []byte("other")
	for _, tip := range []Tip{previous, latest} {
		nodes[tip].Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
	}

	putCutEffects(t, e, nodes)
	e.index.Insert("k", nil, keytrie.NewTipSet(latest))

	if err := e.reclaimHistory(logicalAddress("k")); err != nil {
		t.Fatal(err)
	}

	for tip := range nodes {
		if _, present := e.residentEffect(tip); present != (tip != folded) {
			t.Fatalf("tip %v resident=%t, only %v should be reclaimed", tip, present, folded)
		}
	}
}

func TestOrdinaryPendingWriteAcrossCompaction(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")
	preSubscribe(e, "other")

	increment := func() *pb.Effect {
		return &pb.Effect{Key: []byte("k"), Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 1)}}
	}
	writeBoth := func() {
		t.Helper()

		c := e.NewContext()
		defer c.Abort()

		if err := c.Emit(increment()); err != nil {
			t.Fatal(err)
		}

		if err := c.Emit(scalarSet("other", "live")); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	writeBoth()

	otherBase := e.index.Contains("other").Tips()[0]

	writer := e.NewContext()
	defer writer.Abort()

	_, tips, err := writer.GetSnapshot("k")
	if err != nil {
		t.Fatal(err)
	}

	if err := writer.Emit(increment(), tips); err != nil {
		t.Fatal(err)
	}

	if writer.history.progress != nil {
		t.Fatal("ordinary writer registered a transaction history overlay")
	}
	// Advance both keys through several snapshot generations while the
	// ordinary writer's branch is still unpublished.
	for range 3 {
		for range 6 {
			writeBoth()
		}

		reader := e.NewContext()
		for _, key := range []string{"k", "other"} {
			if _, _, err := reader.GetSnapshot(key); err != nil {
				t.Fatal(err)
			}
		}

		if err := reader.Flush(); err != nil {
			t.Fatal(err)
		}

		for _, key := range []string{"k", "other"} {
			if _, _, _, err := e.GetSnapshot(key); err != nil {
				t.Fatal(err)
			}
		}
	}

	if _, present := e.residentEffect(otherBase); present {
		t.Fatal("pending writer retained unrelated history")
	}

	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}

	got, _, _, err := e.GetSnapshot("k")
	if err != nil || got.GetScalar().GetIntVal() != 20 {
		t.Fatalf("published fork: value=%v error=%v", got, err)
	}
}

func TestHistoryOverlaysConstrainEvidenceUntilTransactionEnds(t *testing.T) {
	b := &historyBroadcaster{progress: []HistoryProgress{{Node: 2, Minted: 22, Processed: 5, Received: 17, Observed: HistoryTick{Seq: 11, Wall: 101}}}}
	b.peerIDs = []pb.NodeID{2}

	e := newTestEngine(b)
	defer func() { _ = e.Close() }()

	e.nextOff.Store(7)
	older := e.NewContext()

	older.BeginTx()
	defer older.Abort()

	e.nextOff.Store(9)

	b.progress[0].Received = 22
	b.progress[0].Observed = HistoryTick{Seq: 14, Wall: 104}
	newer := e.NewContext()

	newer.BeginTx()
	defer newer.Abort()

	check := func(wantMy, wantYour uint64, wantEcho HistoryTick) {
		t.Helper()

		my, your, echo := e.ConstrainHistoryProgress(2, 12, 30, HistoryTick{Seq: 20, Wall: 110})
		if echo != wantEcho {
			t.Fatalf("history echo = %v, want %v", echo, wantEcho)
		}

		if my != wantMy || your != wantYour {
			t.Fatalf("effective counts=(%d,%d), want=(%d,%d)", my, your, wantMy, wantYour)
		}
	}
	check(7, 17, HistoryTick{Seq: 11, Wall: 101})
	older.Abort()
	check(9, 22, HistoryTick{Seq: 14, Wall: 104})

	if err := newer.Flush(); err != nil {
		t.Fatal(err)
	}

	check(12, 30, HistoryTick{Seq: 20, Wall: 110})

	if e.historyOverlays != nil {
		t.Fatal("completed transactions retained their overlays")
	}
}

func TestHistoryProgressRetriesIncompleteIngestion(t *testing.T) {
	b := &historyBroadcaster{}

	e := newTestEngine(b)
	defer func() { _ = e.Close() }()

	snapshot, missing := Tip{7, 3}, Tip{8, 2}
	if err := e.putFixture(snapshot, &pb.Effect{IKey: []byte(logicalAddress("k")), Key: []byte("k"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}}); err != nil {
		t.Fatal(err)
	}

	e.installIngestedTips(logicalAddress("k"), snapshot, missing)

	if len(b.processed) != 0 {
		t.Fatal("incomplete ingestion advertised processed history")
	}

	// The provider can now supply the advertised tip. Only closure may
	// attach it to the key.
	supplyRecords(t, e, Effects{missing: {
		IKey: []byte(logicalAddress("k")), Key: []byte("k"), Deps: toPbRefs([]Tip{snapshot}),
		Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("new"))},
	}})
	// Retrying the same arrivals repairs ancestry and advances evidence.
	e.installIngestedTips(logicalAddress("k"), snapshot, missing)

	if !slices.Contains(b.processed, missing) {
		t.Fatal("a repaired duplicate arrival did not advance progress")
	}
}

func TestCompactionAdvancesPastEndedOverlayWhileNewerTransactionLives(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")
	historicalTestWrite(t, e, map[string]string{"k": "old"}, false)
	oldTip := e.index.Contains("k").Tips()[0]
	older := e.NewContext()

	older.BeginTx()
	defer older.Abort()

	compact := func(value string) Tip {
		t.Helper()

		for range 6 {
			historicalTestWrite(t, e, map[string]string{"k": value}, false)
		}

		c := e.NewContext()
		defer c.Abort()

		if _, _, err := c.GetSnapshot("k"); err != nil {
			t.Fatal(err)
		}

		if c.keys[logicalAddress("k")] == nil {
			t.Fatal("compaction did not emit a snapshot")
		}

		tip := c.keys[logicalAddress("k")].lastOffset
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}

		if _, _, _, err := e.GetSnapshot("k"); err != nil {
			t.Fatal(err)
		}

		return tip
	}
	compact("old") // preceding dominant snapshot retained for the newer reader
	boundary := compact("old")
	newer := e.NewContext()

	newer.BeginTx()
	defer newer.Abort()

	compact("new")

	if _, ok := e.residentEffect(oldTip); !ok {
		t.Fatal("oldest transaction lost its history")
	}

	older.Abort()
	historicalTestWrite(t, e, map[string]string{"k": "newer"}, false)

	if _, _, _, err := e.GetSnapshot("k"); err != nil {
		t.Fatal(err)
	}

	if _, ok := e.residentEffect(oldTip); ok {
		t.Fatal("newer transaction unnecessarily retained history below its snapshot")
	}

	if _, ok := e.residentEffect(boundary); !ok {
		t.Fatal("reclamation removed the newer transaction's snapshot boundary")
	}

	got, _, err := newer.GetSnapshot("k")
	if err != nil || string(got.GetScalar().GetRaw()) != "old" {
		t.Fatalf("newer transaction read after reclamation: value=%v error=%v", got, err)
	}
}

func TestCompactionRetainsAncestryForDelayedNotification(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")

	var delayed *pb.OffsetNotify

	for i := range 8 {
		historicalTestWrite(t, e, map[string]string{"k": fmt.Sprint(i)}, false)

		if i == 2 {
			tip := e.index.Contains("k").Tips()[0]
			eff, _ := e.residentEffect(tip)

			data, err := MarshalEffect(eff)
			if err != nil {
				t.Fatal(err)
			}

			delayed = BuildOffsetNotify(e.nodeID, tip, eff, data, context.Background())
		}
	}

	compactor := e.NewContext()
	defer compactor.Abort()

	if _, _, err := compactor.GetSnapshot("k"); err != nil {
		t.Fatal(err)
	}

	if err := compactor.Flush(); err != nil {
		t.Fatal(err)
	}

	if _, _, _, err := e.GetSnapshot("k"); err != nil {
		t.Fatal(err)
	}

	if _, err := e.HandleRemote(delayed); err != nil {
		t.Fatal(err)
	}

	got, _, _, err := e.GetSnapshot("k")
	if err != nil || string(got.GetScalar().GetRaw()) != "7" {
		t.Fatalf("delayed notification broke compacted state: value=%v error=%v", got, err)
	}
}

// A snapshot can release older history only if it covers every surviving
// branch that still depends on that history.
func TestCompactionDoesNotMarkBranchOnlySnapshotAsRoot(t *testing.T) {
	for _, rightThroughRoot := range []bool{false, true} {
		t.Run(fmt.Sprintf("rightThroughRoot=%t", rightThroughRoot), func(t *testing.T) {
			e := newTestEngine(nil)
			defer func() { _ = e.Close() }()

			base, old, middle, snapshot := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}, Tip{7, 4}
			left, right, merged := Tip{7, 5}, Tip{8, 4}, Tip{7, 7}
			state := func(tip Tip, deps ...Tip) *pb.Effect {
				eff := cutEffect(tip, deps...)
				eff.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
					State: &pb.ReducedEffect{
						Collection: pb.CollectionKind_SCALAR,
						Scalar:     scalarInsertRaw([]byte("value")),
					},
				}}

				return eff
			}

			rightDep := middle
			if rightThroughRoot {
				rightDep = snapshot
			}

			putCutEffects(t, e, map[Tip]*pb.Effect{
				base: cutEffect(base), old: cutEffect(old, base),
				middle: cutEffect(middle, old), snapshot: state(snapshot, middle),
				left: cutEffect(left, snapshot), right: cutEffect(right, rightDep),
				merged: state(merged, left, right),
			})
			e.index.Insert("k", nil, keytrie.NewTipSet(merged))

			if err := e.reclaimHistory(logicalAddress("k")); err != nil {
				t.Fatal(err)
			}

			marked := e.fixtureVertex(snapshot).Root()

			_, retained := e.residentEffect(base)
			if marked != rightThroughRoot || retained == rightThroughRoot {
				t.Fatalf("snapshot root=%t base retained=%t, right branch through root=%t",
					marked, retained, rightThroughRoot)
			}
		})
	}
}

func TestCompactionRetainsCommonSnapshotsDuringRejoin(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		for _, newerWitness := range []bool{false, true} {
			t.Run(fmt.Sprintf("reverse=%t/newerWitness=%t", reverse, newerWitness), func(t *testing.T) {
				b := &historyBroadcaster{progress: []HistoryProgress{{Node: 2, Minted: 3}}}
				b.peerIDs = []pb.NodeID{2}

				e := newTestEngine(b)
				defer func() { _ = e.Close() }()

				old, previous, witness, common := Tip{42, 1}, Tip{42, 2}, Tip{2, 3}, Tip{42, 4}
				left, leftSnapshot, right, rightSnapshot, latest := Tip{42, 5}, Tip{42, 6}, Tip{2, 7}, Tip{2, 8}, Tip{42, 9}
				snapshot := func(tip Tip, value int64, deps ...Tip) *pb.Effect {
					eff := cutEffect(tip, deps...)
					eff.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{
						Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_ADDITIVE_INT,
						Collection: pb.CollectionKind_SCALAR, Commutative: true,
						Scalar: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, value),
					}}}

					return eff
				}

				nodes := map[Tip]*pb.Effect{
					old: cutEffect(old), previous: snapshot(previous, 1, old), witness: cutEffect(witness, previous),
					common: snapshot(common, 2, witness), left: cutEffect(left, common), leftSnapshot: snapshot(leftSnapshot, 3, left),
					right: cutEffect(right, common), rightSnapshot: snapshot(rightSnapshot, 3, right),
					latest: snapshot(latest, 4, leftSnapshot, rightSnapshot),
				}
				if reverse {
					slices.Reverse(nodes[latest].GetDeps())
					nodes[leftSnapshot].ForkChoiceHash, nodes[rightSnapshot].ForkChoiceHash = nodes[rightSnapshot].GetForkChoiceHash(), nodes[leftSnapshot].GetForkChoiceHash()
				}

				if newerWitness {
					b.progress[0].Minted = rightSnapshot[1]
				}

				putCutEffects(t, e, nodes)
				e.index.Insert("k", nil, keytrie.NewTipSet(latest))
				e.addPeerSubscriber(logicalAddress("k"), 2)

				if err := e.reclaimHistory(logicalAddress("k")); err != nil {
					t.Fatal(err)
				}

				retained := previous
				if newerWitness {
					retained = common
				}

				if v := e.fixtureVertex(retained); v == nil || !v.Root() {
					t.Fatalf("missing retained common boundary %v", retained)
				}

				for _, tip := range []Tip{common, left, leftSnapshot, right, rightSnapshot, latest} {
					if _, ok := e.residentEffect(tip); !ok {
						t.Fatalf("reclaimed rejoining history %v", tip)
					}
				}

				for _, tip := range []Tip{leftSnapshot, rightSnapshot} {
					if e.fixtureVertex(tip).Root() {
						t.Fatalf("branch snapshot marked as root: %v", tip)
					}
				}

				if _, ok := e.residentEffect(old); ok {
					t.Fatal("eligible history below common boundary was retained")
				}

				if _, ok := e.residentEffect(witness); ok == newerWitness {
					t.Fatalf("subscriber boundary ignored: witness resident=%t", ok)
				}

				// The peer writes against its branch while the merged snapshot is arriving.
				delayed := Tip{2, 10}
				putCutEffects(t, e, map[Tip]*pb.Effect{delayed: cutEffect(delayed, rightSnapshot)})

				state, _, err := e.reconstruct(logicalAddress("k"), []Tip{latest, delayed}, "")
				if err != nil || state.GetScalar().GetIntVal() != 5 {
					t.Fatalf("rejoining reconstruction=%v error=%v, want 5", state, err)
				}
			})
		}
	}
}

func BenchmarkReclamationReadRoots(b *testing.B) {
	for _, width := range []int{1, 1024, 16384} {
		b.Run(fmt.Sprint(width), func(b *testing.B) {
			e := newTestEngine(nil)
			defer func() { _ = e.Close() }()

			key := logicalAddress("k")

			previous, latest := Tip{42, 1}, Tip{42, 2}
			for _, t := range []Tip{previous, latest} {
				snap := residentCutEffect(t)
				snap.Hlc = sTs(1)

				snap.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
				if t == latest {
					snap.Deps = toPbRefs([]Tip{previous})
				}

				if err := e.putFixture(t, snap); err != nil {
					b.Fatal(err)
				}
			}

			e.index.Insert("k", nil, keytrie.NewTipSet(latest))
			e.nextOff.Store(uint64(width + 3))
			tx := e.NewContext()

			tx.BeginTx()
			defer tx.Abort()

			roots := make([]Tip, width)
			for i := range roots {
				roots[i] = Tip{42, uint64(3 + i)}
				if err := e.putFixture(roots[i], residentCutEffect(roots[i], latest)); err != nil {
					b.Fatal(err)
				}
			}

			e.retainReadTips(&tx.history, key, roots)

			if err := e.reclaimHistory(key); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				if err := e.reclaimHistory(key); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// A sequence allocator runs short transactions while the inserting statement
// retains its older MVCC boundary. A fresh reader must not walk protected
// history to prove reclamation, even when its value DAG is private.
func TestHotKeyTransactionsReadWithoutReclamation(t *testing.T) {
	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	older := e.NewContext()

	older.BeginTx()
	defer older.Abort()

	const rounds = 256
	for i := range rounds {
		c := e.NewContext()
		c.BeginTx()

		before, _, _ := e.DAGStats()

		value, _, err := c.GetSnapshot("counter")
		if err != nil || i > 0 && string(value.GetScalar().GetRaw()) != fmt.Sprint(i-1) {
			t.Fatalf("round %d: %v, %v", i, value, err)
		}

		if i >= rounds/2 {
			after, _, _ := e.DAGStats()
			if after-before >= rounds {
				t.Fatalf("round %d loaded %d vertices with an unchanged retention boundary", i, after-before)
			}
		}

		if err := c.Emit(scalarSet("counter", fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	if value, _, err := older.GetSnapshot("counter"); err != nil || value != nil {
		t.Fatalf("older transaction should see the original absence: %v, %v", value, err)
	}
}
