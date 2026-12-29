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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Use real Context-emitted history and the normal fetch/prepare path. Fetching
// its newest effect naturally discovers the child before its dependencies;
// no effects, timestamps, DAG edges, or index frontiers are fabricated.
func TestTemporalFetchedHistoryObservedOnce(t *testing.T) {
	source := NewEngine(EngineConfig{Modules: TestPermissiveModules()})
	reader := NewEngine(EngineConfig{Modules: TestPermissiveModules()})

	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Error(err)
		}

		if err := source.Close(); err != nil {
			t.Error(err)
		}
	})

	const key = "temporal-fetched-history"

	var newest Tip

	source.SetOnLocalEffect(func(tip Tip, eff *pb.Effect) {
		if eff.GetData() != nil {
			newest = tip
		}
	})
	historicalTestWrite(t, source, map[string]string{key: "old"}, false)
	historicalTestWrite(t, source, map[string]string{key: "new"}, false)

	if err := reader.ensureSubscribed(logicalAddress(key)); err != nil {
		t.Fatal(err)
	}

	reader.broadcaster = &bootstrapBroadcaster{remoteEngine: source}

	var clockReads atomic.Uint64

	origin := time.Now()

	reader.clock.SetClock(func() time.Time {
		clockReads.Add(1)

		return origin.Add(time.Since(origin))
	})

	var staged []Tip
	defer func() { reader.effectCache.discardBatch(staged) }()

	eff, err := reader.getEffectForWalk(logicalAddress(key), newest, &staged)
	if err != nil {
		t.Fatal(err)
	}

	if len(eff.GetDeps()) == 0 {
		t.Fatal("emitted history has no dependencies")
	}

	v, ok := reader.effectCache.nodes.Load(newest)
	if !ok {
		t.Fatal("fetched effect missing from cache")
	}

	if got := v.Temporal(); got != temporalReceiptObserved {
		t.Fatalf("expected receipt with dependencies still missing, got %b", got)
	}

	if got := clockReads.Load(); got != 1 {
		t.Fatalf("fetch recorded %d receipts, want one", got)
	}

	initialEvidence := reader.clockEvidence()
	initialHits := reader.effectCache.lookupHits()

	const repeats = 100
	for range repeats {
		if got, err := reader.getEffect(logicalAddress(key), newest); err != nil || got != eff {
			t.Fatalf("cached read: effect=%p err=%v", got, err)
		}
	}

	if got := reader.effectCache.lookupHits() - initialHits; got != repeats {
		t.Fatalf("cache hits walked dependencies: %d lookups for %d reads", got, repeats)
	}

	if clockReads.Load() != 1 || reader.clockEvidence() != initialEvidence {
		t.Fatal("cached reads sampled receipts or published evidence")
	}

	d := newDag(reader, logicalAddress(key), "")
	if err := d.ingest([]Tip{newest}); err != nil {
		t.Fatal(err)
	}
	// Ingestion fetches the absent parents. The explicit dependency pass
	// must finish the child's evidence without sampling another receipt.
	beforeCompletion := clockReads.Load()

	for _, tip := range d.topoOrder {
		reader.observeInGraph(tip, d.nodes[tip].Effect(), false, d.nodes)
	}

	if got := v.Temporal(); got != temporalDepsObserved|temporalReceiptObserved {
		t.Fatalf("prepared history did not complete observation: %b", got)
	}

	if clockReads.Load() != beforeCompletion {
		t.Fatal("dependency completion resampled receipts")
	}

	data, _, err := reader.reconstruct(logicalAddress(key), []Tip{newest}, "")
	if err != nil || string(data.GetScalar().GetRaw()) != "new" {
		t.Fatalf("fetched reconstruction: %v, %v", data, err)
	}

	wire, err := reader.broadcaster.FetchFromAnyForKey(logicalAddress(key), toPbRef(newest))
	if err != nil {
		t.Fatal(err)
	}

	stableEvidence := reader.clockEvidence()
	stableReceipts := clockReads.Load()
	stableHits := reader.effectCache.lookupHits()

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range repeats {
				// Completed DAG observations and duplicate deliveries must
				// also skip dependency lookup and solver work.
				reader.observeTemporal(newest, eff, false)

				if err := reader.storeWireData(newest, wire, nil); err != nil {
					t.Error(err)

					return
				}
			}
		})
	}

	wg.Wait()

	if reader.effectCache.lookupHits() != stableHits || clockReads.Load() != stableReceipts || reader.clockEvidence() != stableEvidence {
		t.Fatal("completed observation repeated dependency/receipt work")
	}
}
