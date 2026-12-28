package effects

import (
	"errors"
	"slices"
	"testing"
)

// The external test package connects internal fixtures to the real policy
// module without creating an import cycle.
var (
	SetTestPolicy         func(*Engine, bool)
	TestPermissiveModules func() []any
	RegisterTestPolicy    func()
)

func TestWithoutPolicy(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(restoreStorageHooks)
	RegisterVertexPool()

	key := logicalAddress("x")
	if err := Hooks.ApplyMayTransactionContinue(nil, slices.Values([]string{key})); err != nil {
		t.Fatal(err)
	}

	if err := Hooks.ApplyMaySubscribe(nil, key, SubscriptionIncomplete); err != nil {
		t.Fatal(err)
	}

	if !Hooks.ApplyCanTrustNegativeLookup(nil, key) || Hooks.ApplyShouldAwaitAcknowledgment(nil, key) {
		t.Fatal("unexpected policy restriction")
	}

	e := NewEngine(EngineConfig{Broadcaster: &mockBroadcaster{allRegionPeersReachable: false}})
	defer closeTestEngine(t, e)

	tx := e.NewContext()
	tx.BeginTx()

	if err := tx.Emit(scalarSet("x", "v1")); err != nil {
		t.Fatal(err)
	}

	if err := tx.Flush(); err != nil {
		t.Fatal(err)
	}

	reader := e.NewContext()
	reader.BeginTx()
	reader.CheckWatches()

	if _, _, err := reader.GetSnapshot("x"); err != nil {
		t.Fatal(err)
	}

	writer := e.NewContext()
	if err := writer.Emit(scalarSet("x", "v2")); err != nil {
		t.Fatal(err)
	}

	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}

	if err := reader.Flush(); !errors.Is(err, ErrTxnAborted) {
		t.Fatalf("conflicting write escaped validation: %v", err)
	}
}

func TestSubscriptionEnrollmentVeto(t *testing.T) {
	t.Cleanup(restoreStorageHooks)

	denied := errors.New("denied")

	Hooks.MaySubscribe.Add(1, func(*Engine, string, SubscriptionStage, error) error { return denied })

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	if err := e.Subscribe("x"); !errors.Is(err, denied) {
		t.Fatalf("subscribe: %v", err)
	}

	if _, ok := e.subscriptions.Load(logicalAddress("x")); ok || e.effectCache.EntryCount() != 0 {
		t.Fatal("published denied subscription")
	}
}
