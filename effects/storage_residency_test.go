// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestColdAdmissionAndCertificationUseLocalProviders(t *testing.T) {
	Hooks.Reset()
	defer restoreStorageHooks()

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	key := logicalAddress("k")
	base, next := Tip{7, 1}, Tip{7, 2}
	noop := residentCutEffect(next, base)
	noop.Kind = &pb.Effect_Noop{Noop: &pb.NoopEffect{}}
	records := Effects{base: residentCutEffect(base), next: noop}
	e.updateIndex(key, nil, next)

	Hooks.GetEffects.Add(1, func(engine *Engine, address string, local bool, got Effects, tips ...Tip) Effects {
		if engine != e || address != key || !local {
			t.Fatalf("acquisition for %q, local only %v", address, local)
		}

		for _, tip := range tips {
			got[tip] = records[tip]
		}

		return got
	})

	check := e.newAdmissionCheck(key, []Tip{base}, "ours", Tip{8, 1})
	if check.changed() {
		t.Fatalf("no-op changed the observation: %v", check.abort)
	}

	txn := &pendingTxn{keys: []pendingTxnKey{{key: key, newTip: base}}}
	order := e.nackOrder(txn, key, nackCandidateDetail(next, noop))
	if order.err != nil || !order.ancestry.reaches(next, base) {
		t.Fatalf("missing causal order: %v", order.err)
	}

	if e.VertexCount() != 0 {
		t.Fatal("local evidence lookup established DAG membership")
	}
}

// A peer enrolling after our read adds a frontier tip without changing
// the observed value. Its announcement must participate in causal ordering.
func TestSubscriptionAfterDurableRead(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	durableSet(t, e, "k", "before")
	key := logicalAddress("k")

	tx := e.NewContext()
	tx.BeginTx()
	defer tx.Abort()

	read, tips, err := tx.ReadForPredicate(key)
	if err != nil || string(read.GetScalar().GetRaw()) != "before" {
		t.Fatalf("read %v, error %v", read, err)
	}

	peer := NewEngine(EngineConfig{NodeID: 7})
	defer closeTestEngine(t, peer)

	if err := peer.Subscribe("k"); err != nil {
		t.Fatal(err)
	}

	member := peer.index.ContainsInternal(key).Tips()[0]
	announcement := peer.GetEffect(key, member)
	data, err := MarshalEffect(announcement)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := e.HandleSubscriptionInternal(key, BuildOffsetNotify(peer.NodeID(), member, announcement, data, nil)); err != nil {
		t.Fatal(err)
	}

	if !e.index.ContainsInternal(key).Contains(member) || !e.isServed([]byte(key)) {
		t.Fatal("lost subscription or announcement frontier")
	}

	if e.evictionTest.immediate() && e.VertexCount() != 0 {
		t.Fatal("expected a non-resident DAG")
	}

	if Hooks.ApplyGetEffects(e, key, true, member)[member].GetSubscription() == nil {
		t.Fatal("announcement unavailable locally")
	}

	if err := tx.Emit(scalarSet("k", "after"), tips); err != nil {
		t.Fatal(err)
	}

	if err := tx.Flush(); err != nil {
		t.Fatalf("subscription changed admission: %v", err)
	}

	if got := durableValue(t, e, "k"); got != "after" {
		t.Fatal(got)
	}
}

func TestConcurrentDurableBranches(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	durableSet(t, e, "k", "original")
	old := e.index.Contains("k").Tips()

	// Both writers observed exactly the same frontier.
	results := make(chan error, 2)
	for _, value := range []string{"left", "right"} {
		go func() {
			c := e.NewContext()
			if err := c.Emit(scalarSet("k", value), old); err != nil {
				results <- err
				return
			}

			results <- c.Flush()
		}()
	}

	if a, b := <-results, <-results; a != nil || b != nil {
		t.Fatalf("writes: %v, %v", a, b)
	}

	tips := e.index.Contains("k").Tips()
	if len(tips) != 2 {
		t.Fatalf("lost branch: %v", tips)
	}

	want := durableValue(t, e, "k")
	if want != "left" && want != "right" {
		t.Fatal(want)
	}

	closeTestEngine(t, e)
	e = durableTestEngine(t, dir)
	requireFrontier(t, e, tips...)

	if got := durableValue(t, e, "k"); got != want {
		t.Fatalf("restart changed fork choice from %q to %q", want, got)
	}
}

func TestDurableFrontierOnArrival(t *testing.T) {
	for _, branch := range []string{"descendant", "concurrent"} {
		t.Run(branch, func(t *testing.T) {
			e := durableTestEngine(t, t.TempDir())
			durableSet(t, e, "k", "first")
			old := e.index.Contains("k").Tips()
			incoming := Tip{7, 42}
			eff := scalarSet("k", "second")
			eff.NodeId, eff.Hlc = 7, sTs(42)
			eff.ForkChoiceHash = ComputeForkChoiceHash(7, eff.Hlc)
			if branch == "descendant" {
				eff.Deps = toPbRefs(old)
			}

			data, err := MarshalEffect(eff)
			if err != nil {
				t.Fatal(err)
			}

			replies, err := e.HandleRemote(BuildOffsetNotify(7, incoming, eff, data, nil))
			if err != nil {
				t.Fatal(err)
			}

			if branch == "concurrent" {
				requireFrontier(t, e, incoming, old[0])
				if len(replies) != 1 || len(replies[0].GetTips()) != 1 || r(replies[0].GetTips()[0]) != old[0] {
					t.Fatalf("missing divergence: %v", replies)
				}
			} else {
				requireFrontier(t, e, incoming)
				if got := durableValue(t, e, "k"); got != "second" {
					t.Fatal(got)
				}
			}
		})
	}
}

func TestDurableBindWithPinnedSibling(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	for _, k := range []string{"a", "b"} {
		durableSet(t, e, k, "old")
	}

	if !e.PinKey("b") {
		t.Fatal("cannot pin b")
	}
	defer e.UnpinKey("b")

	tx := e.NewContext()
	tx.BeginTx()
	for _, k := range []string{"a", "b"} {
		if err := tx.Emit(scalarSet(k, "new")); err != nil {
			t.Fatal(err)
		}
	}

	if err := tx.Flush(); err != nil {
		t.Fatal(err)
	}

	var shared Tip
	for _, k := range []string{"a", "b"} {
		var bind Tip
		e.ServeFrontierInternal(logicalAddress(k), e.index.Contains(k).Tips(), nil, func(id Tip, eff *pb.Effect, _ bool) bool {
			if eff.GetTxnBind() == nil {
				return true
			}

			bind = id
			return false
		})

		if bind == (Tip{}) || shared != (Tip{}) && bind != shared {
			t.Fatalf("expected the shared bind on %s, got %v", k, bind)
		}
		shared = bind

		if e.evictionTest.immediate() && e.HasProjection(logicalAddress(k), bind) != (k == "b") {
			t.Fatalf("unexpected bind residency on %s", k)
		}

		if got := durableValue(t, e, k); got != "new" {
			t.Fatalf("%s=%q", k, got)
		}
	}
}
