// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/internal/graphstore"
)

// Capture the actual emitted counter and subscription effects. Deliver the
// same identities to a second engine, including duplicates after convergence.
func flushNotices(t *testing.T, e *Engine) []*pb.OffsetNotify {
	t.Helper()

	var out []*pb.OffsetNotify

	e.SetOnLocalEffect(func(id Tip, eff *pb.Effect) {
		if string(eff.GetIKey()) != epochAddress {
			return
		}

		data, err := e.effectCache.MarshalEffect(eff)
		if err != nil {
			t.Error(err)

			return
		}

		out = append(out, BuildOffsetNotify(e.nodeID, id, eff, data, nil))
	})
	defer e.SetOnLocalEffect(nil)

	if err := e.FlushIndex(); err != nil {
		t.Fatal(err)
	}

	if len(out) == 0 {
		t.Fatal("no epoch effects emitted")
	}

	return out
}

func deliverEpoch(notices []*pb.OffsetNotify, e *Engine) error {
	for _, n := range notices {
		if _, err := e.HandleRemote(n); err != nil {
			return err
		}
	}

	return nil
}

func closeEpochEngine(t *testing.T, e *Engine) {
	t.Helper()

	if err := e.Close(); err != nil {
		t.Errorf("close engine: %v", err)
	}
}

func TestDatabaseEpochPartitionMerge(t *testing.T) {
	a := NewEngine(EngineConfig{NodeID: 7})
	b := NewEngine(EngineConfig{NodeID: 8})

	defer closeEpochEngine(t, a)
	defer closeEpochEngine(t, b)
	// Establish a common epoch before disconnecting.
	if err := deliverEpoch(flushNotices(t, a), b); err != nil {
		t.Fatal(err)
	}

	left, right := flushNotices(t, a), flushNotices(t, b)
	for _, e := range []*Engine{a, b} {
		if v := e.flushGeneration.Load(); v != 2 {
			t.Fatalf("partition epoch %d", v)
		}

		durableSet(t, e, "key", "partition")
	}

	for i, e := range []*Engine{a, b} {
		incoming := [][]*pb.OffsetNotify{right, left}[i]
		if err := deliverEpoch(incoming, e); err != nil {
			t.Fatal(err)
		}

		if v := e.flushGeneration.Load(); v != 3 || e.index.Contains("key") != nil {
			t.Fatalf("merge epoch %d key %v", v, e.index.Contains("key"))
		}

		durableSet(t, e, "key", "merged")

		if err := deliverEpoch(incoming, e); err != nil {
			t.Fatal(err)
		}

		if got := durableValue(t, e, "key"); got != "merged" {
			t.Fatal(got)
		}
	}
}

func TestDatabaseEpochStalledPeerFlush(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	durableSet(t, e, "old", "cold")
	durableSet(t, e, "reuse", "before")
	durableSet(t, e, "__swytch:keep", "system")

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	if !e.EvictResident("old") {
		t.Fatal("expected cold key")
	}

	source := NewEngine(EngineConfig{NodeID: 7})
	defer closeEpochEngine(t, source)

	incoming := flushNotices(t, source)
	// Hold the physical lock for the epoch graph itself. Its checkpoint and
	// reclamation cannot finish until the receiver has already responded.
	started, release := make(chan struct{}), make(chan struct{})

	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	_, err := e.tier.store.UpdateKey(epochAddress, true, func(string, []Tip, bool) (*graphstore.Update, error) {
		close(started)
		<-release

		return &graphstore.Update{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	<-started

	done := make(chan error, 1)
	go func() { done <- deliverEpoch(incoming, e) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("peer flush blocked on disk")
	}

	if e.index.Contains("old") != nil || e.flushGeneration.Load() != 1 {
		t.Fatal("peer flush did not take effect")
	}

	durableSet(t, e, "reuse", "after")
	// Even an admitted eviction cannot publish a package from an epoch
	// that has yet to reach the store.
	address := e.storageAddress(logicalAddress("reuse"))

	early, err := e.tier.store.UpdateKey(address, true, e.tier.builder)
	if err != nil {
		t.Fatal(err)
	}

	if err = early.Wait(); !errors.Is(err, graphstore.ErrIncomplete) {
		t.Fatalf("future package: %v", err)
	}

	if tips, err := e.tier.store.Frontier(address); err != nil || len(tips) != 0 {
		t.Fatalf("unrecoverable package published: %v %v", tips, err)
	}

	close(release)

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if e.flushGeneration.Load() != 1 || e.index.Contains("old") != nil || durableValue(t, e, "reuse") != "after" || durableValue(t, e, "__swytch:keep") != "system" {
		t.Fatal("incorrect restart inventory")
	}
}

func TestDatabaseEpochLatePublication(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	durableSet(t, e, "reuse", "old")

	key := logicalAddress("reuse")
	started, release := make(chan struct{}), make(chan struct{})

	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	old, err := e.tier.store.UpdateKey(key, true, func(address string, base []Tip, full bool) (*graphstore.Update, error) {
		u, err := e.buildGraph(address, base, full)
		if err != nil {
			return nil, err
		}

		write := u.WriteRecords
		u.WriteRecords = func(emit func(graphstore.Record) error) error {
			err := write(emit)

			close(started)
			<-release

			return err
		}

		return u, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	<-started

	if err = e.FlushIndex(); err != nil {
		t.Fatal(err)
	}

	durableSet(t, e, "reuse", "new")

	if err = e.persistKey(context.Background(), key, true); err != nil {
		t.Fatal(err)
	}

	close(release)

	if err = old.Wait(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)

	for {
		tips, err := e.tier.store.Frontier(key)
		if err != nil {
			t.Fatal(err)
		}

		if len(tips) == 0 {
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("late old package escaped reclamation")
		}

		time.Sleep(time.Millisecond)
	}

	if err = e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if v := durableValue(t, e, "reuse"); v != "new" {
		t.Fatal(v)
	}
}

func TestDatabaseEpochFailedTier(t *testing.T) {
	e, err := OpenEngine(t.Context(), EngineConfig{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := e.Close(); !errors.Is(err, graphstore.ErrClosed) {
			t.Errorf("close: %v", err)
		}
	}()

	durableSet(t, e, "local", "x")

	if err = e.tier.store.Close(); err != nil {
		t.Fatal(err)
	}

	if err = e.FlushIndex(); err != nil || e.index.Contains("local") != nil {
		t.Fatalf("local flush: %v", err)
	}

	source := NewEngine(EngineConfig{NodeID: 7})
	defer closeEpochEngine(t, source)

	durableSet(t, e, "remote", "x")

	if err = deliverEpoch(flushNotices(t, source), e); err != nil || e.index.Contains("remote") != nil {
		t.Fatalf("peer flush: %v", err)
	}

	if err = e.SyncStorage(); !errors.Is(err, graphstore.ErrClosed) {
		t.Fatalf("sync: %v", err)
	}
}

func TestDatabaseEpochRestartBeforeReclamation(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	durableSet(t, e, "forgotten", "old")

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	key := logicalAddress("forgotten")

	records, tips, err := e.tier.store.Read(key)
	if err != nil || len(tips) == 0 || len(records) == 0 {
		t.Fatalf("checkpoint: tips=%v err=%v", tips, err)
	}

	if err = e.FlushIndex(); err != nil {
		t.Fatal(err)
	}

	if err = e.Close(); err != nil {
		t.Fatal(err)
	}
	// Recreate the on-disk cut between durable epoch publication and
	// background reclamation using the original checkpoint bytes and frontier.
	s, err := graphstore.Open(filepath.Join(dir, "graphs"))
	if err != nil {
		t.Fatal(err)
	}

	batch, err := s.UpdateKey(key, true, func(string, []Tip, bool) (*graphstore.Update, error) {
		return &graphstore.Update{Replace: true, Tips: tips, WriteRecords: func(emit func(graphstore.Record) error) error {
			for _, record := range records {
				if err := emit(record); err != nil {
					return err
				}
			}

			return nil
		}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err = batch.Wait(); err != nil {
		t.Fatal(err)
	}

	if err = s.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if e.index.Contains("forgotten") != nil || e.flushGeneration.Load() != 1 {
		t.Fatal("obsolete graph imported")
	}
}

func TestDatabaseEpochDiscoveryFiltersStaleFrontier(t *testing.T) {
	bc := &mockBroadcaster{}

	e := newTestEngine(bc)
	defer closeEpochEngine(t, e)

	durableSet(t, e, "k", "stale")

	probe := func(key string, epoch uint64) int {
		eff := &pb.Effect{Key: []byte(key), Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 2, Discovery: true, DatabaseEpoch: epoch}}}

		data, err := MarshalEffect(eff)
		if err != nil {
			t.Fatal(err)
		}

		if _, err = e.HandleRemote(BuildOffsetNotify(2, Tip{2, 1}, eff, data, nil)); err != nil {
			t.Fatal(err)
		}

		bc.mu.Lock()
		defer bc.mu.Unlock()

		return len(bc.sentNacks[len(bc.sentNacks)-1].GetTips())
	}
	if probe("k", 0) == 0 || probe("k", 1) != 0 {
		t.Fatal("discovery advertised the wrong generation")
	}

	durableSet(t, e, "__swytch:keep", "system")

	if probe("__swytch:keep", 1) == 0 {
		t.Fatal("system graph unavailable across epochs")
	}
}
