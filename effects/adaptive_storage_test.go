package effects

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/swytchdb/engine/internal/graphstore"
)

type policySample []StoragePeerProgress

func (s *policySample) StoragePeerProgress() []StoragePeerProgress { return slices.Clone(*s) }

func samplePolicy(e *Engine, s *policySample) {
	snapshot := slices.Clone(*s)
	var source storagePeerSource = &snapshot
	e.tier.policy.source.Store(&source)
	e.refreshStorageRedundancy()
}

// Tests supply heartbeat samples explicitly, while the real persistence worker drains them.
func manualStorageSamples(t testing.TB, e *Engine) {
	t.Helper()
	stopMemoryGovernorForTest(e)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() { defer close(done); e.protectStoredGraphs(stop) }()
	t.Cleanup(func() { close(stop); <-done })
}

func waitForStorageCondition(t testing.TB, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("storage condition was not reached")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestAdaptiveDurability(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	manualStorageSamples(t, e)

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

	waitForStorageCondition(t, func() bool { return e.index.LoadDataInternal(a).covered.Load() == e.index.ContainsInternal(a) })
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

	manualStorageSamples(t, e)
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
	manualStorageSamples(t, e)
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

func TestProtectionReconsidersRejectedIdleKeys(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	manualStorageSamples(t, e)
	lane := func(key string) byte {
		h := fnv.New32a()
		_, _ = h.Write([]byte(key))
		return byte(h.Sum32())
	}
	wantLane := lane(logicalAddress("k"))
	var keys []string
	for i := 0; len(keys) < 8; i++ {
		k := fmt.Sprintf("quiet-%d", i)
		addr := logicalAddress(k)
		if lane(addr) == wantLane {
			durableSet(t, e, k, "resident")
			e.addPeerSubscriber(addr, 7)
			keys = append(keys, addr)
		}
	}

	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	for i := 0; ; i++ {
		k := fmt.Sprintf("block-%d", i)
		if lane(k) != wantLane {
			continue
		}
		err := e.tier.store.TryUpdate(k, false, func(string, []Tip, bool) (*graphstore.Update, error) {
			<-release
			return nil, nil
		})
		if errors.Is(err, graphstore.ErrBusy) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	covered := func() int {
		count := 0
		for _, key := range keys {
			if e.index.LoadDataInternal(key).covered.Load() == e.index.ContainsInternal(key) {
				count++
			}
		}
		return count
	}
	before := e.StorageStats().Skipped
	peers := policySample{{HistoryProgress: HistoryProgress{Node: 7}}}
	samplePolicy(e, &peers)
	waitForStorageCondition(t, func() bool { return e.StorageStats().Skipped >= before+uint64(len(keys)) })
	if e.StorageStats().ProtectedKeys != int64(len(keys)) || covered() != 0 {
		t.Fatal("expected protected keys without coverage")
	}
	unblock()
	if err := e.tier.store.Sync(); err != nil {
		t.Fatal(err)
	}
	// Identical heartbeat, no further writes or eviction requests.
	samplePolicy(e, &peers)
	waitForStorageCondition(t, func() bool { return covered() == len(keys) })
	for _, k := range keys {
		_, tips, err := e.tier.store.Read(k)
		if err != nil || !slices.Equal(tips, e.index.ContainsInternal(k).Tips()) {
			t.Fatalf("durable frontier for %q: %v, %v", k, tips, err)
		}
	}
}

func TestProtectionRechecksNewHolderAtExecution(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	manualStorageSamples(t, e)
	var keys []string
	for i := range 8 {
		k := fmt.Sprintf("k%d", i)
		durableSet(t, e, k, "resident")
		addr := logicalAddress(k)
		e.addPeerSubscriber(addr, 7)
		keys = append(keys, addr)
	}
	// Keep all physical writers occupied until a different subscriber picks up the admitted key.
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	entered := make(chan struct{}, 16)
	for i := range cap(entered) {
		if err := e.tier.store.TryUpdate(fmt.Sprint("blocked", i), false, func(string, []Tip, bool) (*graphstore.Update, error) {
			entered <- struct{}{}
			<-release
			return nil, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for range cap(entered) {
		<-entered
	}
	peers := policySample{{HistoryProgress: HistoryProgress{Node: 7}}}
	samplePolicy(e, &peers)
	waitForStorageCondition(t, func() bool { return e.StorageStats().Pending > cap(entered) })
	var admitted string
	var batch *graphstore.Completion
	for _, key := range keys {
		if b := e.tier.store.PendingWrite(key); b != nil {
			if admitted != "" {
				t.Fatal("multiple proactive builds admitted during stall")
			}
			admitted, batch = key, b
		}
	}
	if batch == nil {
		t.Fatal("missing proactive build")
	}
	e.addPeerSubscriber(admitted, 8)
	peers = append(peers, StoragePeerProgress{Reachable: true, HistoryProgress: HistoryProgress{Node: 8, Processed: e.index.ContainsInternal(admitted).Tips()[0][1]}})
	var source storagePeerSource = &peers
	e.tier.policy.source.Store(&source) // fresh peer evidence before the next policy sample
	unblock()
	if err := batch.Wait(); err != nil {
		t.Fatal(err)
	}
	records, _, err := e.tier.store.Read(admitted)
	if err != nil || len(records) != 0 {
		t.Fatalf("restored key persisted: records=%d err=%v", len(records), err)
	}
	samplePolicy(e, &peers)
	if e.tier.policy.requires(admitted) {
		t.Fatal("restored key remains protected")
	}
	waitForStorageCondition(t, func() bool {
		for _, key := range keys {
			if key != admitted && e.index.LoadDataInternal(key).covered.Load() != e.index.ContainsInternal(key) {
				return false
			}
		}
		return true
	})
}

func TestProtectedSubscriberHandoff(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	manualStorageSamples(t, e)
	key := logicalAddress("shared")
	durableSet(t, e, "shared", "initial")
	tip := e.index.ContainsInternal(key).Tips()[0]
	e.addPeerSubscriber(key, 7)
	e.addPeerSubscriber(key, 8)
	peers := policySample{
		{HistoryProgress: HistoryProgress{Node: 7}},
		{Reachable: true, HistoryProgress: HistoryProgress{Node: 8, Processed: tip[1]}},
		{Reachable: true, HistoryProgress: HistoryProgress{Node: 9}},
	}
	samplePolicy(e, &peers)
	if e.tier.policy.requires(key) {
		t.Fatal("subscriber 8 already covers the frontier")
	}
	e.removePeerSubscriber(key, 8)
	if !e.tier.policy.requires(key) {
		t.Fatal("losing the covering subscriber did not enable protection")
	}
	e.addPeerSubscriber(key, 9)
	if !e.tier.policy.requires(key) {
		t.Fatal("joining without frontier evidence lifted protection")
	}
	waitForStorageCondition(t, func() bool { return e.index.LoadDataInternal(key).covered.Load() == e.index.ContainsInternal(key) })
	durableSet(t, e, "shared", "during bootstrap")
	_, tips, err := e.tier.store.Read(key)
	if err != nil || !slices.Equal(tips, e.index.ContainsInternal(key).Tips()) {
		t.Fatalf("unprotected write during bootstrap: tips=%v err=%v", tips, err)
	}
	peers[2].Processed = tips[0][1]
	samplePolicy(e, &peers)
	if e.tier.policy.requires(key) {
		t.Fatal("subscriber 9's frontier evidence did not restore redundancy")
	}
	durableSet(t, e, "shared", "restored")
	_, after, err := e.tier.store.Read(key)
	if err != nil || !slices.Equal(after, tips) {
		t.Fatalf("unexpected publication after restoration: tips=%v err=%v", after, err)
	}
}

type progressSourceFunc func() []StoragePeerProgress

func (f progressSourceFunc) StoragePeerProgress() []StoragePeerProgress { return f() }

func TestGovernorEvictsDuringBlockedPolicySample(t *testing.T) {
	e, err := OpenEngine(t.Context(), EngineConfig{DataDir: t.TempDir(), MemoryLimit: 2 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	block := sync.OnceFunc(func() { close(entered); <-release })
	var source storagePeerSource = progressSourceFunc(func() []StoragePeerProgress { block(); return nil })
	e.tier.policy.source.Store(&source)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("policy monitor did not sample peers")
	}
	durableSet(t, e, "unrelated", strings.Repeat("v", 3<<20))
	waitForStorageCondition(t, func() bool { return e.EffectCache().ColdEvictions() > 0 && e.MemoryStats().ResidentBytes <= 2<<20 })
}
