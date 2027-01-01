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
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func TestBackfillBatchDefersAllKeysAndSharesClosure(t *testing.T) {
	keys := []string{"a", "b", "c"}

	e, binds, records := backfillHistory(16, keys)
	defer func() { _ = e.Close() }()

	latest := binds[len(binds)-1]

	frontiers := make(ingestedFrontiers)
	for _, key := range keys {
		frontiers.add(logicalAddress(key), latest)
	}

	for _, key := range keys {
		if e.index.Contains(key).Len() != 0 {
			t.Fatalf("replay published %s before the batch completed", key)
		}
	}

	op := newClosureOperation(e)
	defer op.release()

	vertices, edges := countClosureWork(op)
	publications := make(map[string]int)
	op.cas = func(key string, leaf *leafState, old, next *keytrie.TipSet) (*keytrie.TipSet, bool) {
		publications[key]++

		return op.commit(key, leaf, old, next)
	}

	if err := op.publishBatch(frontiers, nil); err != nil {
		t.Fatal(err)
	}

	for _, key := range keys {
		requireCutTips(t, e.index.Contains(key).Tips(), []Tip{latest})

		if publications[logicalAddress(key)] != 1 {
			t.Fatalf("%s published %d times", key, publications[logicalAddress(key)])
		}
	}

	for tip, eff := range records {
		want := 1
		if eff.GetTxnBind() != nil {
			want = len(keys) // each key has its own dependency projection
		}

		if vertices[tip] != want {
			t.Errorf("%v expanded %d times, want %d", tip, vertices[tip], want)
		}

		for _, dep := range eff.GetDeps() {
			if edges[[2]Tip{tip, r(dep)}] != 1 {
				t.Errorf("edge %v -> %v traversed %d times", tip, r(dep), edges[[2]Tip{tip, r(dep)}])
			}
		}
	}
}

func TestNackBatchPublishesOnlyAdvertisedKeysAfterAllGroups(t *testing.T) {
	e, binds, _ := backfillHistory(4, []string{"a", "b", "unserved"})
	defer func() { _ = e.Close() }()

	e.index.Delete("unserved", e.index.Contains("unserved"))
	preSubscribe(e, "last")

	latest := binds[len(binds)-1]
	missing := Tip{99, 1}
	fetched := false
	e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		if tip != missing {
			t.Fatalf("unexpected fetch %v", tip)
		}

		fetched = true

		for _, key := range []string{"a", "b"} {
			if e.index.Contains(key).Len() != 0 {
				t.Fatalf("%s published before the last NACK group was ingested", key)
			}
		}

		return nil, ErrEffectNotFound
	}}
	_, _ = e.receiveFrontiers(advertisedFrontiers(groupNacks([]*pb.NackNotify{
		{Key: []byte(logicalAddress("a")), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(latest)}}},
		{Key: []byte(logicalAddress("last")), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(missing)}}},
	})))

	if !fetched {
		t.Fatal("last group was not ingested")
	}

	requireCutTips(t, e.index.Contains("a").Tips(), []Tip{latest})

	if e.index.Contains("b").Len() != 0 {
		t.Fatal("NACK history published an unadvertised sibling")
	}

	if e.index.Contains("unserved").Len() != 0 {
		t.Fatal("replayed bind published an unsubscribed key")
	}
}

func TestBackfillBatchIncludesSiblingPublicationAndCASRetry(t *testing.T) {
	source, binds, records := backfillHistory(4, []string{"a", "b"})
	defer closeTestEngine(t, source)

	e := newSnapshotEngine(nil)
	defer closeTestEngine(t, e)

	preSubscribe(e, "a", "b")

	// The donor owns both projections. Receipt on this engine pins the
	// same records until each key actually publishes its projection.
	pins := make(vertices)
	for tip, eff := range records {
		if err := e.putIngested(tip, eff, pins); err != nil {
			t.Fatal(err)
		}
	}

	latest, concurrent := binds[len(binds)-1], Tip{9, 1}
	if err := e.putFixture(concurrent, residentScalarSet("b", "concurrent")); err != nil {
		t.Fatal(err)
	}

	frontiers := make(ingestedFrontiers)
	frontiers.add(logicalAddress("a"), latest)

	frontiers.add(logicalAddress("b"), latest) // also advertised on b

	op := newClosureOperation(e)

	op.staged = pins
	defer op.release()

	vertices, _ := countClosureWork(op)
	attempts := make(map[string]int)
	op.cas = func(key string, leaf *leafState, old, next *keytrie.TipSet) (*keytrie.TipSet, bool) {
		attempts[key]++
		if key == logicalAddress("a") {
			// The sibling was already explored during a's closure. Its new
			// frontier must still be incorporated when b is published.
			e.updateIndex(logicalAddress("b"), nil, concurrent)
		} else if attempts[key] == 1 {
			if _, ok := e.index.InsertInternal(key, old, keytrie.NewTipSet(old.Tips()...)); !ok {
				t.Fatal("could not force CAS retry")
			}
		}

		return op.commit(key, leaf, old, next)
	}

	if err := op.publishBatch(frontiers, nil); err != nil {
		t.Fatal(err)
	}

	requireCutTips(t, e.index.Contains("a").Tips(), []Tip{latest})
	requireCutTips(t, e.index.Contains("b").Tips(), []Tip{latest, concurrent})

	if attempts[logicalAddress("b")] != 2 || vertices[latest] != 2 || vertices[concurrent] != 1 {
		t.Fatalf("retry repeated closure or missed new history: attempts=%v vertices=%v", attempts, vertices)
	}
}

func TestBackfillBatchRetriesMissingSiblingHistoryNextBatch(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "a", "b")

	bind, data, missing, old := Tip{7, 1}, Tip{7, 2}, Tip{8, 1}, Tip{9, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{old: scalarSet("b", "old")})
	receiveCutEffects(t, e, map[Tip]*pb.Effect{
		data: scalarSet("a", "value"),
		bind: {Key: []byte("a"), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
			Keys: []*pb.TransactionalBindEffect_KeyBind{
				{Key: []byte("a"), NewTip: toPbRef(data)},
				{Key: []byte("b"), NewTip: toPbRef(missing)},
			},
		}}},
	})
	e.updateIndex(logicalAddress("b"), nil, old)

	failure, loads := errors.New("peer unavailable"), 0
	e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		loads++

		if tip != missing {
			t.Fatalf("unexpected fetch %v", tip)
		}

		return nil, failure
	}}
	frontiers := make(ingestedFrontiers)
	frontiers.add(logicalAddress("a"), bind)
	frontiers.add(logicalAddress("b"), bind)

	for batch := 1; batch <= 2; batch++ {
		e.installIngestedFrontiers(t, frontiers)

		if loads != batch { // One filter traversal per batch.
			t.Fatalf("missing history fetched %d times after %d batches", loads, batch)
		}

		requireCutTips(t, e.index.Contains("b").Tips(), []Tip{bind, old})
	}

	bridge := residentScalarSet("b", "bridge")

	bridge.Deps = toPbRefs([]Tip{old})
	if err := e.putFixture(missing, bridge); err != nil {
		t.Fatal(err)
	}

	e.installIngestedFrontiers(t, frontiers)
	requireCutTips(t, e.index.Contains("b").Tips(), []Tip{bind})
}

type timeoutHistoryBroadcaster struct{ historyBroadcaster }

func (*timeoutHistoryBroadcaster) FetchAncestryForKey(string, *pb.EffectRef, ...Tip) (map[Tip][]byte, error) {
	return nil, context.DeadlineExceeded
}

func TestBatchHistoryProgressWithPartialClosure(t *testing.T) {
	for _, tc := range []struct {
		name                                          string
		associated, advertised, strict                bool
		healthyProjection, transitive, indexedFailure bool
	}{
		{name: "unrelated precheck", advertised: true},
		{name: "strict rejects unrelated failure", advertised: true, strict: true},
		{name: "required advertised projection", associated: true, advertised: true},
		{name: "required evidence projection", associated: true},
		{name: "healthy projection alongside unrelated advertisement", associated: true, advertised: true, healthyProjection: true},
		{name: "required transitive evidence", associated: true, transitive: true},
		{name: "required existing index on associated key", associated: true, healthyProjection: true, indexedFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			preSubscribe(e, "a", "b", "c", "d")

			bc := &timeoutHistoryBroadcaster{}
			e.broadcaster = bc
			a, b, c := Tip{1, 5}, Tip{2, 5}, Tip{3, 5}
			base, shared, missing := Tip{1, 1}, Tip{1, 2}, Tip{2, 1}
			first := cutEffect(a)
			second := cutEffect(b, missing)
			first.Key, second.Key = []byte("a"), []byte("b")

			records := map[Tip]*pb.Effect{a: first, b: second, c: scalarSet("c", "ready")}
			if tc.associated {
				first.Deps = toPbRefs([]Tip{shared})

				projection := missing
				if tc.healthyProjection {
					projection = Tip{2, 2}
					records[projection] = scalarSet("b", "ready")
					second.Deps = toPbRefs([]Tip{shared, missing})
				} else {
					second.Deps = toPbRefs([]Tip{shared})
				}

				if tc.transitive {
					projection = Tip{2, 3}
					local := Tip{2, 4}
					records[local] = scalarSet("b", "base")
					records[projection] = historyTestBind("nested", "b", local, "d", missing)
				}

				records[base] = scalarSet("a", "base")
				records[shared] = historyTestBind("shared", "a", base, "b", projection)
			}

			putCutEffects(t, e, records)

			if tc.indexedFailure {
				e.index.Insert("b", e.index.Contains("b"), keytrie.NewTipSet(b))
			}

			f := make(ingestedFrontiers)
			f.add(logicalAddress("a"), a)
			f.add(logicalAddress("c"), c)

			if tc.advertised {
				f.add(logicalAddress("b"), b)
			}

			if tc.strict {
				if err := e.installBindFrontiers(f, nil); !errors.Is(err, ErrEffectNotFound) {
					t.Fatalf("strict result: %v", err)
				}

				if e.index.Contains("a").Len() != 0 || len(bc.processed) != 0 {
					t.Fatal("strict batch published or recorded progress")
				}

				return
			}

			e.installIngestedFrontiers(t, f)
			requireCutTips(t, e.index.Contains("a").Tips(), []Tip{a})

			if tc.advertised {
				requireCutTips(t, e.index.Contains("b").Tips(), []Tip{b})
			}

			wantA := !tc.associated || tc.healthyProjection && !tc.indexedFailure
			if slices.Contains(bc.processed, a) != wantA || slices.Contains(bc.processed, b) || !slices.Contains(bc.processed, c) {
				t.Fatalf("processed %v, want c and a only when independent", bc.processed)
			}
		})
	}
}

func historyTestBind(txn, key string, local Tip, other string, projection Tip) *pb.Effect {
	return &pb.Effect{Key: []byte(key), TxnId: txn, Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
		Keys: []*pb.TransactionalBindEffect_KeyBind{
			{Key: []byte(key), NewTip: toPbRef(local)},
			{Key: []byte(other), NewTip: toPbRef(projection)},
		},
	}}}
}
