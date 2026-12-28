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
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func closeTestEngine(t testing.TB, e *Engine) {
	t.Helper()

	if err := e.Close(); err != nil {
		t.Errorf("close engine: %v", err)
	}
}

func durableTestEngine(t testing.TB, dir string) *Engine {
	t.Helper()

	e, err := OpenEngine(context.Background(), EngineConfig{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { closeTestEngine(t, e) })

	return e
}

func durableSet(t testing.TB, e *Engine, key, value string) {
	t.Helper()

	c := e.NewContext()
	if err := c.Emit(scalarSet(key, value)); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
}

func durableValue(t testing.TB, e *Engine, key string) string {
	t.Helper()

	s, _, _, err := e.GetSnapshot(key)
	if err != nil {
		t.Fatal(err)
	}

	return string(s.GetScalar().GetRaw())
}

func TestDurabilityRestoreChainAndTransaction(t *testing.T) {
	dir := t.TempDir()

	e := durableTestEngine(t, dir)
	for i := range 200 {
		durableSet(t, e, "winner", fmt.Sprint(i))
	}

	c := e.NewContext()
	c.BeginTx()

	if _, _, err := c.GetSnapshot("winner"); err != nil {
		t.Fatal(err)
	}

	if err := c.Emit(scalarSet("winner", "alice")); err != nil {
		t.Fatal(err)
	}

	if err := c.Emit(scalarSet("payout:alice", "100")); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	oldID := e.NodeID()
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if e.NodeID() != oldID {
		t.Fatal("restart changed durable identity")
	}

	for key, want := range map[string]string{"winner": "alice", "payout:alice": "100"} {
		if got := durableValue(t, e, key); got != want {
			t.Fatalf("%s=%q, want %q", key, got, want)
		}
	}

	durableSet(t, e, "winner", "bob")

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if got := durableValue(t, e, "winner"); got != "bob" {
		t.Fatal(got)
	}
}

// The archive contains SWYTCH01 buckets captured before removing the writer.
// Each test gets its own directory for the new graph store.
func legacyFixture(t testing.TB, name string) string {
	t.Helper()

	archive, err := zip.OpenReader("testdata/swytch01.zip")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := archive.Close(); err != nil {
			t.Error(err)
		}
	}()

	files, err := fs.Sub(archive, name)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := os.CopyFS(dir, files); err != nil {
		t.Fatal(err)
	}

	return dir
}

func TestDurabilityRecoveryOrderIndependentFrontier(t *testing.T) {
	// The child precedes its parent in the file. The bind covers both
	// branches, including a key different from the canonical envelope key.
	e := durableTestEngine(t, legacyFixture(t, "frontiers"))
	bindID := Tip{5, 2}

	for _, key := range []string{"x", "y"} {
		tips := e.index.Contains(key)
		if tips.Len() != 1 || !tips.Contains(bindID) {
			t.Fatalf("%s frontier=%v", key, tips)
		}
	}

	if e.VertexCount() != 4 {
		t.Fatalf("effects=%d", e.VertexCount())
	}
}

func TestDurabilityExplicitDeletionSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	stopMemoryGovernorForTest(e)
	durableSet(t, e, "evict-me", "value")

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	tips := e.index.Contains("evict-me")
	e.releaseChainRefs(logicalAddress("evict-me"), tips.Tips(), nil)
	e.index.Delete("evict-me", tips)
	e.reclaimUnreferenced()

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if e.index.Contains("evict-me").Len() != 0 {
		t.Fatal("deleted key recovered")
	}
}

func TestDurabilityMigrationPreservesRecordsOnFailure(t *testing.T) {
	dir := legacyFixture(t, "scalar")
	path := filepath.Join(dir, "1", "1.swytch")

	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if err := os.Chmod(path, 0o400); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := os.Chmod(path, 0o600); err != nil {
			t.Error(err)
		}
	})

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if e, err := OpenEngine(ctx, EngineConfig{DataDir: dir}); !errors.Is(err, context.Canceled) {
		if e != nil {
			closeTestEngine(t, e)
		}

		t.Fatalf("cancelled migration: %v", err)
	}

	// A one-byte cache target trips migration's memory check without
	// changing the Go process memory limit.
	if e, err := OpenEngine(t.Context(), EngineConfig{DataDir: dir, MemoryLimit: 1}); !errors.Is(err, errRecoveryMemory) {
		if e != nil {
			closeTestEngine(t, e)
		}

		t.Fatalf("memory-limited migration: %v", err)
	}

	if got := durableValue(t, durableTestEngine(t, dir), "saved"); got != "value" {
		t.Fatalf("retry recovered %q", got)
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(before, after) {
		t.Fatal("migration changed the original file")
	}
}

func TestDurabilityOpenFailureAndClosedEngineWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}

	if e, err := OpenEngine(context.Background(), EngineConfig{DataDir: path}); err == nil {
		_ = e.Close()

		t.Fatal("bad path accepted")
	}

	e := durableTestEngine(t, t.TempDir())
	closeTestEngine(t, e)

	c := e.NewContext()
	if err := c.Emit(scalarSet("x", "lost")); !errors.Is(err, ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}

	if e.index.Contains("x").Len() != 0 {
		t.Fatal("failed write published")
	}
}

func TestDurabilityConflictingWonHistories(t *testing.T) {
	source, _, _ := conflictLottery(t, "alice", "bob")
	dir := legacyFixture(t, "conflicts")

	e := durableTestEngine(t, dir)
	for _, key := range []string{"winner", "payout:alice", "payout:bob"} {
		if got, want := durableValue(t, e, key), durableValue(t, source, key); got != want {
			t.Fatalf("%s: got %q want %q", key, got, want)
		}
	}

	for _, txn := range []string{"alice", "bob"} {
		conflictDocument(t, e, txn)
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	for _, txn := range []string{"alice", "bob"} {
		conflictDocument(t, e, txn)
	}
}

func BenchmarkDurabilityEngineRecovery(b *testing.B) {
	dir := b.TempDir()

	e := durableTestEngine(b, dir)
	for i := range 10000 {
		durableSet(b, e, fmt.Sprintf("key:%d", i%1000), fmt.Sprint(i))
	}

	if err := e.Close(); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()

	for range b.N {
		e, err := OpenEngine(context.Background(), EngineConfig{DataDir: dir})
		if err != nil {
			b.Fatal(err)
		}

		if err := e.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestDurabilityReingestionWinsConcurrentReclaim(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	p := e.effectCache

	for i := range 256 {
		tip := Tip{71, uint64(i) * 64}

		eff := residentScalarSet("race", "value")
		if err := p.PutSizedCache(tip, eff, 10); err != nil {
			t.Fatal(err)
		}

		v, _ := p.m.Load(tip)
		start := make(chan struct{})
		done := make(chan error, 2)

		go func() { <-start; p.claimAndDelete(tip, v); done <- nil }()
		go func() { <-start; done <- p.Put(tip, eff) }()

		close(start)

		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}

		v, ok := p.m.Load(tip)
		if !ok || v.refs.Load() < 1 {
			t.Fatalf("successful re-ingestion lost to reclaim: %v", tip)
		}
	}
}
