package effects

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/swytchdb/engine/internal/graphstore"
)

type policySample []StoragePeerProgress

func (s *policySample) StoragePeerProgress() []StoragePeerProgress { return slices.Clone(*s) }

func samplePolicy(e *Engine, s *policySample) {
	var source storagePeerSource = s
	e.tier.policy.source.Store(&source)
	e.refreshStorageRedundancy()
}

func TestAdaptiveDurability(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	a, b := logicalAddress("shared"), logicalAddress("other")

	for _, k := range []string{"shared", "other"} {
		durableSet(t, e, k, "initial")
	}

	e.addPeerSubscriber(a, 7)
	e.addPeerSubscriber(b, 8)

	peers := policySample{{HistoryProgress: HistoryProgress{Node: 7}, Reachable: true}, {HistoryProgress: HistoryProgress{Node: 8}, Reachable: true}}
	samplePolicy(e, &peers)

	n := 0
	if err := e.tier.store.Inventory(context.Background(), func(string, []Tip) error {
		n++

		return nil
	}); err != nil || n != 0 {
		t.Fatal("healthy publications reached disk", n, err)
	}

	peers[0].Reachable = false
	samplePolicy(e, &peers)

	if !e.tier.policy.requires(a) || e.tier.policy.requires(b) {
		t.Fatal("wrong protected keys")
	}

	if err := e.tier.store.Sync(); err != nil {
		t.Fatal(err)
	}

	if records, _, err := e.tier.store.Read(a); len(records) == 0 || err != nil {
		t.Fatal("missing proactive package", err)
	}

	c := e.NewContext()
	c.BeginTx()

	for _, k := range []string{"shared", "other"} {
		if err := c.Emit(scalarSet(k, "transaction")); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	records, tips, err := e.tier.store.Read(a)
	if len(records) == 0 || err != nil || !slices.Equal(tips, e.index.ContainsInternal(a).Tips()) {
		t.Fatal("missing transaction frontier", tips, err)
	}

	if records, _, err = e.tier.store.Read(b); len(records) != 0 || err != nil {
		t.Fatal("unrelated key reached disk", err)
	}

	peers[0].Reachable = true
	peers[0].Processed = tips[0][1] + 1
	samplePolicy(e, &peers)

	if !e.tier.policy.requires(a) {
		t.Fatal("unrelated processed offset restored redundancy")
	}

	peers[0].Processed = tips[0][1]
	samplePolicy(e, &peers)

	if e.tier.policy.requires(a) {
		t.Fatal("exact frontier did not restore redundancy")
	}

	durableSet(t, e, "shared", "restored")

	_, after, err := e.tier.store.Read(a)
	if err != nil || !slices.Equal(tips, after) {
		t.Fatal("restored writer persisted")
	}
}

func TestAdaptiveFailedDisk(t *testing.T) {
	e, err := OpenEngine(t.Context(), EngineConfig{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	stopMemoryGovernorForTest(e)
	durableSet(t, e, "cold", "existing package")

	if err = e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	if !e.EvictResident("cold") {
		t.Fatal("expected cold key")
	}

	e.reclaimUnreferenced()
	durableSet(t, e, "shared", "initial")
	e.addPeerSubscriber(logicalAddress("shared"), 7)

	failure := errors.New("disk offline")

	if err = e.tier.store.TryUpdate("fault", false, func(string, []Tip, bool) (*graphstore.Update, error) { return nil, failure }); err != nil {
		t.Fatal(err)
	}

	if err = e.tier.store.Sync(); !errors.Is(err, failure) {
		t.Fatal(err)
	}

	cold := logicalAddress("cold")
	tips := e.index.ContainsInternal(cold).Tips()

	nack := e.buildSubscriptionNack(cold, nil, tips)
	if len(nack.GetTips()) != len(tips) {
		t.Fatal("failed writer hid previously covered cold frontier")
	}

	durableSet(t, e, "shared", "healthy")

	sample := policySample{{HistoryProgress: HistoryProgress{Node: 7}}}
	samplePolicy(e, &sample)

	c := e.NewContext()
	if err = c.Emit(scalarSet("shared", "committed")); err != nil {
		t.Fatal(err)
	}

	if err = c.Flush(); !errors.Is(err, ErrLocalDurability) || !errors.Is(err, failure) {
		t.Fatal(err)
	}

	durableSet(t, e, "unrelated", "available")

	if got := durableValue(t, e, "shared"); got != "committed" {
		t.Fatal(got)
	}
}

func TestDegradedStallIsKeyScoped(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)
	durableSet(t, e, "k", "original")
	e.addPeerSubscriber(logicalAddress("k"), 7)

	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)

	original := e.tier.builder
	e.tier.builder = func(key string, base []Tip, full bool) (*graphstore.Update, error) {
		select {
		case <-entered:
		default:
			close(entered)
		}

		<-release

		return original(key, base, full)
	}
	peers := policySample{{HistoryProgress: HistoryProgress{Node: 7}}}
	samplePolicy(e, &peers)
	<-entered

	c := e.NewContext()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	c.SetTraceCtx(ctx)

	if err := c.Emit(scalarSet("k", "published")); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- c.Flush() }()

	deadline := time.Now().Add(time.Second)
	for durableValue(t, e, "k") != "published" {
		if time.Now().After(deadline) {
			t.Fatal("write was not visible during stall")
		}

		time.Sleep(time.Millisecond)
	}

	durableSet(t, e, "unrelated", "ok")

	select {
	case err := <-done:
		t.Fatalf("writer completed while disk stalled: %v", err)
	default:
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, ErrLocalDurability) || !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled writer remained blocked")
	}
}
