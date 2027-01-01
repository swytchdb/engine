// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"slices"
	"testing"
	"testing/synctest"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestValueDeletionRetainsSubscription(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	key := logicalAddress("k")

	durableSet(t, e, "k", "before")
	e.addPeerSubscriber(key, 7)
	sub, _ := e.subscription(key)
	c := e.NewContext()

	remove := &pb.Effect{Key: []byte("k"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{
		Op: pb.EffectOp_REMOVE_OP, Collection: pb.CollectionKind_SCALAR,
	}}}
	if err := c.Emit(remove); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	if got, ok := e.subscription(key); !ok || sub != got || !slices.Contains(e.PeerSubscribers("k"), 7) {
		t.Fatal("value deletion discarded local or peer interest")
	}

	tombstone := publishedTips(t, e, "k")
	closeTestEngine(t, e)

	e = durableTestEngine(t, dir)
	if !e.index.Contains("k").IsStub() || e.VertexCount() != 0 || tombstone.Len() != 1 {
		t.Fatal("expected cold subscription to a deleted value")
	}

	if v, tips, _, err := e.GetSnapshot("k"); err != nil || v != nil || !slices.Equal(tips, tombstone.Tips()) {
		t.Fatalf("deleted value %v, tips %v: %v", v, tips, err)
	}

	next := scalarSet("k", "after")
	next.NodeId, next.Hlc, next.Deps = 7, sTs(42), toPbRefs(tombstone.Tips())
	next.ForkChoiceHash = ComputeForkChoiceHash(7, next.GetHlc())

	data, err := MarshalEffect(next)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := e.HandleRemote(BuildOffsetNotify(7, Tip{7, 42}, next, data, nil)); err != nil {
		t.Fatal(err)
	}

	if got := durableValue(t, e, "k"); got != "after" {
		t.Fatalf("did not participate after deletion: %q", got)
	}
}

func TestGovernorKeepsGraphstoreSubscription(t *testing.T) {
	dir := t.TempDir()

	e := NewEngine(EngineConfig{DataDir: dir, MemoryLimit: 64 << 20})
	defer closeTestEngine(t, e)

	stopMemoryGovernorForTest(e)

	key := logicalAddress("k")

	if err := e.Subscribe("k"); err != nil {
		t.Fatal(err)
	}

	if !e.PinKey("k") {
		t.Fatal("cannot pin key")
	}

	durableSet(t, e, "k", "first")
	e.addPeerSubscriber(key, 7)

	if got := durableValue(t, e, "k"); got != "first" {
		t.Fatal(got)
	}

	tips := e.index.ContainsInternal(key)
	sub, ok := e.subscription(key)

	before := e.residentMemory()
	if !ok || before.EffectBytes == 0 || !e.evictionTest.immediate() && before.CachedDagBytes == 0 {
		t.Fatal("expected a subscribed, resident key")
	}

	target := before.ResidentBytes - 1
	if e.evictToTarget(target).EffectBytes != before.EffectBytes || !e.UnpinKey("k") {
		t.Fatal("governor touched a pinned key")
	}

	after := e.evictToTarget(target)
	if after.EffectBytes != 0 || after.CachedDagBytes != 0 || e.VertexCount() != 0 || e.ColdEvictions() != 1 {
		t.Fatalf("resident data after eviction: %+v", after)
	}

	if current, _ := e.subscription(key); current != sub || !e.index.ContainsInternal(key).IsStub() ||
		!slices.Contains(e.PeerSubscribersInternal(key), 7) {
		t.Fatal("expected a cold subscription with the original peers")
	}

	e.evictToTarget(after.ResidentBytes - 1)

	if e.ColdEvictions() != 1 {
		t.Fatal("counted an already cold key twice")
	}

	e.setMemoryPressure(false)

	// Deliver an ordinary update before any local read can reheat the DAG.
	next := scalarSet("k", "second")
	next.NodeId, next.Hlc, next.Deps = 7, sTs(42), toPbRefs(tips.Tips())
	next.ForkChoiceHash = ComputeForkChoiceHash(7, next.GetHlc())

	data, err := MarshalEffect(next)
	if err != nil {
		t.Fatal(err)
	}

	id := Tip{7, 42}
	if _, err := e.HandleRemote(BuildOffsetNotify(7, id, next, data, nil)); err != nil {
		t.Fatal(err)
	}

	requireFrontier(t, e, id)

	if got := durableValue(t, e, "k"); got != "second" {
		t.Fatal(got)
	}

	if current, _ := e.subscription(key); current != sub {
		t.Fatal("update or read needed a fresh subscription")
	}
}

func TestShouldUnsubscribePerKey(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	synctest.Test(t, func(t *testing.T) {
		bc := &mockBroadcaster{}

		e := newTestEngine(bc)
		defer closeTestEngine(t, e)

		e.configureIndexEviction(1)

		keep, drop := logicalAddress("keep"), logicalAddress("drop")
		if !Hooks.ApplyShouldUnsubscribe(e, keep) {
			t.Fatal("default eviction retained the subscription")
		}

		Hooks.ShouldUnsubscribe.Add(1, func(engine *Engine, key string, current bool) bool {
			if engine != e || !current || key != keep && key != drop {
				t.Fatalf("unexpected decision for %q, current %t", key, current)
			}

			return key != keep
		})
		Hooks.ShouldUnsubscribe.Add(2, func(_ *Engine, key string, current bool) bool {
			if current != (key == drop) {
				t.Fatalf("lost previous decision for %q", key)
			}

			return current
		})

		preSubscribe(e, "keep", "drop")

		for i, k := range []string{"keep", "drop"} {
			tip := Tip{7, uint64(i + 1)}
			if err := e.putFixture(tip, residentScalarSet(k, "value")); err != nil {
				t.Fatal(err)
			}

			e.updateIndex(logicalAddress(k), nil, tip)
		}

		e.evictBudget.Store(2)
		e.drainEvictBudget(2)
		synctest.Wait()

		if e.evictBudget.Load() != 0 || e.VertexCount() != 0 || !e.isServed([]byte(keep)) || e.isServed([]byte(drop)) ||
			!e.index.ContainsInternal(keep).IsStub() || e.index.ContainsInternal(drop) != nil {
			t.Fatal("governor did not apply the per-key decisions")
		}

		if len(bc.broadcasts) != 1 || string(bc.broadcasts[0].GetKey()) != "drop" {
			t.Fatalf("unsubscribe broadcasts: %v", bc.broadcasts)
		}

		if err := e.UnsubscribeBeforeLeave(keep); err != nil || e.isServed([]byte(keep)) {
			t.Fatalf("explicit departure: %v", err)
		}
	})
}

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

	if !publishedTips(t, e, "k").Contains(member) || !e.isServed([]byte(key)) {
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
	old := publishedTips(t, e, "k").Tips()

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

	tips := publishedTips(t, e, "k").Tips()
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
			old := publishedTips(t, e, "k").Tips()
			incoming := Tip{7, 42}
			eff := scalarSet("k", "second")
			eff.NodeId, eff.Hlc = 7, sTs(42)

			eff.ForkChoiceHash = ComputeForkChoiceHash(7, eff.GetHlc())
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

		e.ServeFrontierInternal(logicalAddress(k), publishedTips(t, e, k).Tips(), nil, func(id Tip, eff *pb.Effect, _ bool) bool {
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
