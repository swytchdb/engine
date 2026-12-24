// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"errors"
	"runtime"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Exercise both windows through real Context reads. Membership sampling gives
// another writer a turn after preflight, without blocking inside nodeMu.
func TestTransactionFirstPublicationIsBind(t *testing.T) {
	bc := &admissionArrivalBroadcaster{}
	bc.peerIDs = []pb.NodeID{99}
	bc.allRegionPeersReachable = true

	e := newTxnTestEngine(bc)
	defer closeTestEngine(t, e)

	e.horizon = newHorizonSet(e)
	keys := []string{"read", "absent", "write", "created"}
	preSubscribe(e, keys...)
	historicalTestWrite(t, e, map[string]string{"read": "before", "write": "before"}, false)
	e.addPeerSubscriber(logicalAddress("read"), 99)

	base := map[string][]Tip{}
	for _, k := range keys {
		base[k] = e.index.Contains(k).Tips()
	}

	broadcasts := bc.broadcastCount()
	tx := e.NewContext()
	tx.BeginTx()

	id := tx.txnID
	for _, k := range keys[:2] {
		if _, _, err := tx.GetSnapshot(k); err != nil {
			t.Fatal(err)
		}
	}

	for _, k := range keys[2:] {
		if err := tx.Emit(scalarSet(k, "next")); err != nil {
			t.Fatal(err)
		}

		if v, _, err := tx.GetSnapshot(k); err != nil || string(v.GetScalar().GetRaw()) != "next" {
			t.Fatalf("read own write on %s: %v, %v", k, v, err)
		}
	}

	checkPrivate := func() {
		t.Helper()

		reader := e.NewContext()
		defer reader.Abort()

		for _, k := range keys {
			tips, err := reader.ObserveInternal(logicalAddress(k))
			if err != nil || !slices.Equal(tips, base[k]) {
				t.Errorf("observed %s at %v, want %v: %v", k, tips, base[k], err)
			}

			nack := e.buildSubscriptionNack(logicalAddress(k), nil, tips)
			if got := appendRefs(nil, nack.GetTips()); !slices.Equal(got, base[k]) {
				t.Errorf("advertised %s at %v, want %v", k, got, base[k])
			}

			v, _, err := reader.GetSnapshot(k)
			if err != nil || (len(base[k]) == 0 && v != nil) || (len(base[k]) != 0 && string(v.GetScalar().GetRaw()) != "before") {
				t.Errorf("read %s while preparing: %v, %v", k, v, err)
			}
		}

		if bc.broadcastCount() != broadcasts {
			t.Error("broadcast transaction data before publishing a bind")
		}
	}
	checkPrivate()

	checked := false
	bc.arrive = func() {
		checked = true

		checkPrivate()
	}

	var bind *pb.TransactionalBindEffect

	e.SetOnLocalEffect(func(_ Tip, eff *pb.Effect) {
		if eff.GetTxnBind() != nil {
			bind = eff.GetTxnBind()
		}
	})
	// Capture visibility at the very first index change, before Flush has an
	// opportunity to register the horizon later or send the first request.
	first := map[string]bool{}

	e.SetOnKeyChanged(func(k string) {
		if _, seen := first[k]; !seen {
			first[k] = e.horizon.IsInvisible(id)
		}
	})

	if err := tx.Flush(); err != nil {
		t.Fatal(err)
	}

	if !checked || len(bind.GetKeys()) != len(keys) || len(first) != len(keys) || e.horizon.IsInvisible(id) {
		t.Fatalf("missing publication or completion: checked=%v bind=%v first=%v", checked, bind, first)
	}

	for _, kb := range bind.GetKeys() {
		k := wireKey(bindKeyString(kb))
		if !first[k] {
			t.Errorf("first publication on %s preceded horizon registration", k)
		}

		if got := appendRefs(nil, kb.GetConsumedTips()); !slices.Equal(got, base[k]) {
			t.Errorf("bind consumed %v on %s, expected %v", got, k, base[k])
		}

		if eff, ok := e.effectCache.Get(r(kb.GetNewTip())); !ok || eff.GetTxnId() != id || (eff.GetNoop() != nil) != slices.Contains(keys[:2], k) {
			t.Errorf("missing transaction evidence on %s: %v", k, eff)
		}
	}

	for _, k := range keys[2:] {
		if v, _, _, err := e.GetSnapshot(k); err != nil || string(v.GetScalar().GetRaw()) != "next" {
			t.Fatalf("committed %s: %v, %v", k, v, err)
		}
	}
}

func TestTransactionPreparationFailure(t *testing.T) {
	for _, failure := range []string{"membership", "admission", "encoding"} {
		t.Run(failure, func(t *testing.T) {
			bc := &admissionArrivalBroadcaster{}
			bc.peerIDs = []pb.NodeID{99, 100}
			bc.allRegionPeersReachable = true

			e := newTxnTestEngine(bc)
			defer closeTestEngine(t, e)

			preSubscribe(e, "k", "absent", "member")
			historicalTestWrite(t, e, map[string]string{"k": "old"}, false)
			before := e.index.Contains("k").Tips()
			tx := e.NewContext()
			tx.BeginTx()

			if _, _, err := tx.GetSnapshot("absent"); err != nil {
				t.Fatal(err)
			}

			if err := tx.Emit(scalarSet("k", "private")); err != nil {
				t.Fatal(err)
			}

			if err := tx.Emit(&pb.Effect{Key: []byte("member"), Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 99}}}); err != nil {
				t.Fatal(err)
			}

			private := make([]Tip, 0, len(tx.keys))
			for _, ck := range tx.keys {
				private = append(private, ck.lastOffset)
			}

			storageErr := errors.New("membership unavailable")

			var advance Tip

			bc.arrive = func() {
				switch failure {
				case "membership":
					// The memory backend cannot fail an individual update. Inject
					// its sticky error at the last membership read instead.
					e.subscriptionError(storageErr)
				case "admission":
					historicalTestWrite(t, e, map[string]string{"k": "advance"}, false)
					advance = e.index.Contains("k").Tips()[0]
				}
			}

			if failure == "encoding" {
				tx.txnID = "\xff" // invalid UTF-8 in the bind, after valid data frames
			}

			err := tx.Flush()
			if err == nil || (failure == "admission" && !errors.Is(err, ErrTxnAborted)) || (failure == "membership" && !errors.Is(err, storageErr)) {
				t.Fatalf("wrong failure: %v", err)
			}

			e.subFailure.Store(nil) // restore the test store before examining subsequent writes

			if failure == "admission" {
				if advance == (Tip{}) {
					t.Fatal("concurrent writer did not run")
				}

				before = []Tip{advance}
				eff, _ := e.effectCache.Get(advance)

				if slices.ContainsFunc(private, func(tip Tip) bool { return refsContain(eff.GetDeps(), tip) }) {
					t.Fatal("concurrent writer inherited private dependencies")
				}
			}

			if got := e.index.Contains("k").Tips(); !slices.Equal(got, before) {
				t.Errorf("lost previous or concurrent frontier: got %v, want %v", got, before)
			}

			if e.index.Contains("absent").Len() != 0 || e.index.Contains("member").Len() != 0 || len(e.PeerSubscribers("member")) != 0 {
				t.Error("failed preparation published a read or a membership change")
			}

			e.effectCache.drainReclaim()

			for _, tip := range private {
				if _, ok := e.effectCache.Get(tip); ok {
					t.Errorf("leaked private effect %v", tip)
				}
			}

			if err := tx.Emit(scalarSet("k", "later")); err != nil {
				t.Fatal(err)
			}

			if err := tx.Flush(); err != nil {
				t.Fatal(err)
			}

			eff, _ := e.effectCache.Get(e.index.Contains("k").Tips()[0])
			if deps := appendRefs(nil, eff.GetDeps()); !slices.Equal(deps, before) {
				t.Errorf("later write depends on %v, want %v", deps, before)
			}
		})
	}
}

func TestBindFreezesStagedMembership(t *testing.T) {
	bc := &mockBroadcaster{peerIDs: []pb.NodeID{98, 99, 100}, allRegionPeersReachable: true}

	e := newTxnTestEngine(bc)
	defer closeTestEngine(t, e)

	preSubscribe(e, "new", "old")
	historicalTestWrite(t, e, map[string]string{"old": "prior"}, false)
	e.addPeerSubscriber(logicalAddress("old"), 98)

	tx := e.NewContext()
	tx.BeginTx()

	change := func(k string, id uint64, leave bool) {
		t.Helper()

		if err := tx.Emit(&pb.Effect{Key: []byte(k), Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: id, Unsubscribe: leave}}}); err != nil {
			t.Fatal(err)
		}
	}
	change("new", 99, false)
	change("old", 98, true)

	sp := tx.TakeSavepoint()

	change("new", 100, false)
	tx.RestoreSavepoint(sp)

	if len(e.PeerSubscribers("new")) != 0 || !slices.Equal(e.PeerSubscribers("old"), []pb.NodeID{98}) {
		t.Fatal("staging changed subscriber membership")
	}

	if err := tx.Flush(); err != nil {
		t.Fatal(err)
	}

	if got := e.PeerSubscribers("new"); !slices.Equal(got, []pb.NodeID{99}) || len(e.PeerSubscribers("old")) != 0 {
		t.Fatalf("published membership new=%v old=%v", got, e.PeerSubscribers("old"))
	}

	if got := findBindOnKey(t, e, "new").GetSubscribers().GetNodeIds(); !slices.Equal(got, []uint64{99}) || !slices.Equal(bc.replicateToPeers, []pb.NodeID{99}) {
		t.Fatalf("bind participants=%v, contacted=%v", got, bc.replicateToPeers)
	}
}

func TestTransactionRecordsAreOnlyDependencies(t *testing.T) {
	for _, noop := range []bool{false, true} {
		t.Run(map[bool]string{true: "read", false: "write"}[noop], func(t *testing.T) {
			e := newTxnTestEngine(nil)
			defer closeTestEngine(t, e)

			preSubscribe(e, "k")
			historicalTestWrite(t, e, map[string]string{"k": "old"}, false)

			key := logicalAddress("k")
			base := e.index.Contains("k").Tips()
			tip, bind := Tip{7, 200}, Tip{7, 201}
			eff := frontierEffect(tip[1])

			eff.TxnId, eff.Deps = "remote", toPbRefs(base)
			if noop {
				eff.Kind = &pb.Effect_Noop{Noop: &pb.NoopEffect{}}
			} else {
				eff.Kind = scalarSet("k", "next").GetKind()
			}

			n := &pb.OffsetNotify{Origin: toPbRef(tip), EffectData: wireEffect(eff)}
			deliver := func() {
				t.Helper()

				if _, err := e.HandleRemote(n); err != nil {
					t.Fatal(err)
				}

				if err := e.handleBackfill(n); err != nil {
					t.Fatal(err)
				}

				if err := e.InstallCloudTips("k", []Tip{tip}, nil); err != nil {
					t.Fatal(err)
				}
			}
			deliver()

			if got := e.index.Contains("k").Tips(); !slices.Equal(got, base) || e.effectCache.ownsCreation(key, tip) {
				t.Fatalf("standalone record changed index or ownership: %v", got)
			}

			b := remoteWriteBind(bind, tip, base)
			if _, err := e.HandleRemote(&pb.OffsetNotify{Origin: toPbRef(bind), EffectData: wireEffect(b)}); err != nil {
				t.Fatal(err)
			}

			deliver()

			if got := e.index.Contains("k").Tips(); !slices.Equal(got, []Tip{bind}) || !e.effectCache.ownsCreation(key, tip) {
				t.Fatalf("bind failed to adopt record, or replay changed frontier: %v", got)
			}
		})
	}
}

func TestRecoveryKeepsUnboundRecordsOffFrontier(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{true: "legacy log", false: "graph"}[legacy], func(t *testing.T) {
			dir := t.TempDir()

			open := durableTestEngine
			if legacy {
				open = legacyTestEngine
			}

			e := open(t, dir)
			durableSet(t, e, "k", "base")

			if err := e.Subscribe("empty"); err != nil {
				t.Fatal(err)
			}

			before := map[string][]Tip{"k": slices.Clone(e.index.Contains("k").Tips()), "empty": slices.Clone(e.index.Contains("empty").Tips())}
			tx := e.NewContext()
			tx.BeginTx()

			if err := tx.Emit(scalarSet("k", "private")); err != nil {
				t.Fatal(err)
			}

			if _, _, err := tx.GetSnapshot("empty"); err != nil {
				t.Fatal(err)
			}
			// Model an older log that persisted individual records before
			// the bind. Recovery must still leave the prior heads intact.
			if legacy {
				if err := tx.persistPending(); err != nil {
					t.Fatal(err)
				}
			}

			sp := tx.TakeSavepoint()
			tx.Abort()

			ordinary := e.NewContext()
			if err := ordinary.Emit(scalarSet("k", "discarded")); err != nil {
				t.Fatal(err)
			}

			pinned := ordinary.TakeSavepoint()
			ordinary.Abort()
			closeTestEngine(t, e)

			recovered := open(t, dir)
			for k, want := range before {
				if got := recovered.index.Contains(k).Tips(); !slices.Equal(got, want) {
					t.Errorf("recovered %s at %v, want %v", k, got, want)
				}
			}

			if got := durableValue(t, recovered, "k"); got != "base" {
				t.Fatalf("recovered value %q", got)
			}

			runtime.KeepAlive(sp)
			runtime.KeepAlive(pinned)
		})
	}
}
