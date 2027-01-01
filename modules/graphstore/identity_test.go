// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package graphstore

import (
	"path/filepath"
	"testing"

	"github.com/swytchdb/engine/effects"
)

func TestIdentityAcrossStarts(t *testing.T) {
	cfg := effects.EngineConfig{DataDir: t.TempDir(), NodeID: 42}

	e := effects.NewEngine(cfg)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	dir := filepath.Join(cfg.DataDir, "graphs")

	first, err := readIdentity(dir)
	if err != nil || first.ID != 42 || first.Reserved != reservationSize {
		t.Fatalf("checkpoint %+v: %v", first, err)
	}

	cfg.NodeID = 0

	reopened := effects.NewEngine(cfg)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	next, err := readIdentity(dir)
	if err != nil || reopened.NodeID() != 42 || next.Reserved != first.Reserved+reservationSize {
		t.Fatalf("checkpoint %+v: %v", next, err)
	}
}
