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

	if _, ok := e.subscription(logicalAddress("x")); ok || e.VertexCount() != 0 {
		t.Fatal("published denied subscription")
	}
}
