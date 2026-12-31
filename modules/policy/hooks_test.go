// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package policy

import (
	"errors"
	"slices"
	"testing"

	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/modules/graphstore"
)

func closeTestEngine(t *testing.T, e *effects.Engine) {
	t.Helper()

	if err := e.Close(); err != nil {
		t.Error(err)
	}
}

func TestDecisionsWithoutEngine(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(Hooks.Reset)

	majority, holder := false, false

	Hooks.InMajorityPartition.Add(1, func(*effects.Engine, bool) bool { return majority })
	Hooks.ClusterMaybeHasKey.Add(1, func(*effects.Engine, string, bool) bool { return holder })
	h := effects.Hooks
	app := keytrie.LogicalAddress("app")

	system := keytrie.LogicalAddress(ClusterSafetyKey)
	if err := h.ApplyMayTransactionContinue(nil, slices.Values([]string{system, app})); !errors.Is(err, effects.ErrRegionPartitioned) {
		t.Fatalf("mixed transaction: %v", err)
	}

	if err := h.ApplyMayTransactionContinue(nil, slices.Values([]string{system})); err != nil {
		t.Fatal(err)
	}

	if h.ApplyCanTrustNegativeLookup(nil, app) || !h.ApplyCanTrustNegativeLookup(nil, system) {
		t.Fatal("unexpected minority miss decision")
	}

	if err := h.ApplyMaySubscribe(nil, app, effects.SubscriptionDiscovered); !errors.Is(err, effects.ErrRegionPartitioned) {
		t.Fatalf("minority discovery: %v", err)
	}

	if err := h.ApplyMaySubscribe(nil, system, effects.SubscriptionIncomplete); err != nil {
		t.Fatal(err)
	}

	if !h.ApplyShouldAwaitAcknowledgment(nil, app) {
		t.Fatal("minority cannot rule out a holder")
	}

	majority = true

	if err := h.ApplyMaySubscribe(nil, app, effects.SubscriptionIncomplete); !errors.Is(err, effects.ErrBootstrapIncomplete) {
		t.Fatalf("incomplete discovery: %v", err)
	}

	if err := h.ApplyMaySubscribe(nil, app, effects.SubscriptionDiscovered); err != nil {
		t.Fatal(err)
	}

	if !h.ApplyCanTrustNegativeLookup(nil, app) || h.ApplyShouldAwaitAcknowledgment(nil, app) {
		t.Fatal("authoritative negative should skip waiting")
	}

	holder = true

	if !h.ApplyShouldAwaitAcknowledgment(nil, app) || h.ApplyShouldAwaitAcknowledgment(nil, system) {
		t.Fatal("unexpected acknowledgment decision")
	}
}

func TestGlobalPolicyIndependentConfigurations(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(Hooks.Reset)
	Hooks.InMajorityPartition.Add(1, func(*effects.Engine, bool) bool { return false })

	a := effects.NewEngine(effects.EngineConfig{Modules: []any{Config{DefaultMode: UnsafeMode}}})

	b := effects.NewEngine(effects.EngineConfig{})
	defer closeTestEngine(t, b)

	key := keytrie.LogicalAddress("tenant:1")
	if !effects.Hooks.ApplyCanTrustNegativeLookup(a, key) || effects.Hooks.ApplyCanTrustNegativeLookup(b, key) {
		t.Fatal("configuration crossed engines")
	}

	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	if _, ok := rulesByEngine.Load(a); ok {
		t.Fatal("closed engine retained")
	}

	if effects.Hooks.ApplyCanTrustNegativeLookup(b, key) {
		t.Fatal("closing a removed policy from b")
	}

	UpdateSafetyRules(b, SafeMode, []KeyRangeRule{{Pattern: "tenant:*", Mode: UnsafeMode}})

	if !effects.Hooks.ApplyCanTrustNegativeLookup(b, key) {
		t.Fatal("live override ignored")
	}
}

func TestPolicyPreservesEarlierDecisions(t *testing.T) {
	h := effects.Hooks

	h.Reset()
	defer func() {
		h.Reset()
		graphstore.Register()
		effects.RegisterPeerAcquisition()
		Register()
	}()

	denied := errors.New("denied")

	h.MaySubscribe.Add(1, func(*effects.Engine, string, effects.SubscriptionStage, error) error { return denied })
	h.CanTrustNegativeLookup.Add(1, func(*effects.Engine, string, bool) bool { return false })
	h.ShouldAwaitAcknowledgment.Add(1, func(*effects.Engine, string, bool) bool { return true })
	Register()

	key := keytrie.LogicalAddress(ClusterSafetyKey)
	if h.ApplyMaySubscribe(nil, key, effects.SubscriptionDiscovered) != denied || h.ApplyCanTrustNegativeLookup(nil, key) || !h.ApplyShouldAwaitAcknowledgment(nil, key) {
		t.Fatal("policy overrode an earlier restriction")
	}
}

type unexpectedTransport struct{ effects.Broadcaster }

func (unexpectedTransport) InMajorityPartition() bool { panic("policy bypassed its fact providers") }

func TestFactDefaults(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(Hooks.Reset)

	e := effects.NewEngine(effects.EngineConfig{})
	defer closeTestEngine(t, e)

	e.SetBroadcaster(unexpectedTransport{})
	defer e.SetBroadcaster(nil)
	// A connected peer without a bulk filter makes the engine report a
	// possible holder. Without a provider that fact must remain invisible.
	e.NotePeerConnected(e.NodeID() + 1)

	key := keytrie.LogicalAddress("app")
	if !majority(e) || mayHaveHolder(e, key) {
		t.Fatal("expected standalone defaults")
	}
}

func TestFactFiltersComposeByPriority(t *testing.T) {
	Hooks.Reset()
	t.Cleanup(Hooks.Reset)

	key := keytrie.LogicalAddress("app")

	var majorities, holders []bool

	for _, priority := range []int{20, 10} {
		Hooks.InMajorityPartition.Add(priority, func(_ *effects.Engine, current bool) bool {
			majorities = append(majorities, current)

			return priority == 20
		})
		Hooks.ClusterMaybeHasKey.Add(priority, func(_ *effects.Engine, k string, current bool) bool {
			if k != key {
				t.Fatalf("key = %q", k)
			}

			holders = append(holders, current)

			return priority == 10
		})
	}

	if !majority(nil) || !slices.Equal(majorities, []bool{true, false}) {
		t.Fatalf("majority inputs = %v", majorities)
	}

	if mayHaveHolder(nil, key) || !slices.Equal(holders, []bool{false, true}) {
		t.Fatalf("holder inputs = %v", holders)
	}
}
