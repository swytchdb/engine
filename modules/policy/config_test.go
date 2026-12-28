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
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

package policy

import (
	"testing"

	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func TestSafetyConfigurationOwnsRules(t *testing.T) {
	rules := []KeyRangeRule{{Pattern: "tenant:*", Mode: SafeMode}}

	e := effects.NewEngine(effects.EngineConfig{Modules: []any{Config{KeyRangeRules: rules}}})
	defer func() { _ = e.Close() }()

	if got := configFor(e).modeForKey(keytrie.LogicalAddress("unmatched")); got != SafeMode {
		t.Fatalf("zero-value default mode = %v, want SafeMode", got)
	}

	rules[0].Mode = UnsafeMode

	if got := configFor(e).modeForKey(keytrie.LogicalAddress("tenant:key")); got != SafeMode {
		t.Fatalf("mutating EngineConfig rules changed running mode to %v", got)
	}

	updated := []KeyRangeRule{{Pattern: "tenant:*", Mode: SafeMode}}
	UpdateSafetyRules(e, SafeMode, updated)
	updated[0].Mode = UnsafeMode

	if got := configFor(e).modeForKey(keytrie.LogicalAddress("tenant:key")); got != SafeMode {
		t.Fatalf("mutating updated rules changed running mode to %v", got)
	}

	UpdateSafetyRules(e, UnsafeMode, nil)

	if got := configFor(e).modeForKey(keytrie.LogicalAddress("tenant:key")); got != UnsafeMode {
		t.Fatalf("explicit UnsafeMode update = %v, want UnsafeMode", got)
	}
}

func TestUpdateSafetyRulesPreservesSystemKeyException(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{})
	defer func() { _ = e.Close() }()

	UpdateSafetyRules(e, SafeMode, []KeyRangeRule{{Pattern: "__swytch:*", Mode: SafeMode}})

	if got := configFor(e).modeForKey(keytrie.LogicalAddress("__swytch:members")); got != UnsafeMode {
		t.Fatalf("system key mode = %v, want UnsafeMode", got)
	}
}

func TestBoundaryAuditSafetyPolicy(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{})
	defer closeTestEngine(t, e)

	UpdateSafetyRules(e, SafeMode, []KeyRangeRule{{Pattern: "main", Mode: UnsafeMode}})

	if configFor(e).modeForKey(keytrie.LogicalAddress("main")) != UnsafeMode {
		t.Fatal("logical policy control failed")
	}

	if got := configFor(e).modeForKey(keytrie.InternalKey("main", "a")); got != SafeMode {
		t.Fatalf("distinct internal key inherited main key policy: %v", got)
	}
}
