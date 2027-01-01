// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import "testing"

func TestInternalAndLogicalGraphRestart(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	// A logical key that looks like an encoded address is still a logical key.
	a := "\x02\x00\x00\x00\x00\x00\x00\x00\x01" + logicalAddress("active")
	durableSet(t, e, a, "opaque")
	durableSet(t, e, "active", "current")
	closeTestEngine(t, e)

	e = durableTestEngine(t, dir)
	if durableValue(t, e, a) != "opaque" || durableValue(t, e, "active") != "current" {
		t.Fatal("keys aliased after restart")
	}
}
