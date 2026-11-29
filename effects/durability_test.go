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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"github.com/swytchdb/engine/keytrie"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/durability"
)

func durableTestEngine(t testing.TB, dir string) *Engine {
	t.Helper()

	e, err := OpenEngine(context.Background(), EngineConfig{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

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
	if e.NodeID() == oldID {
		t.Fatal("restart reused incarnation")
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

func TestDurabilityRecoveryOrderIndependentFrontier(t *testing.T) {
	dir := t.TempDir()

	s, err := durability.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Child deliberately stored before parent, with a competing branch and a
	// transaction envelope whose canonical key differs from its second key.
	parent := Tip{3, 64}
	left := Tip{3, 128}
	right := Tip{4, 1}
	bindID := Tip{5, 2}

	records := []struct {
		id  Tip
		eff *pb.Effect
	}{
		{left, &pb.Effect{Key: []byte("x"), Deps: toPbRefs([]Tip{parent})}},
		{bindID, &pb.Effect{Key: []byte("x"), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{
			{Key: []byte("x"), NewTip: toPbRefs([]Tip{left})[0], ConsumedTips: toPbRefs([]Tip{parent})},
			{Key: []byte("y"), NewTip: toPbRefs([]Tip{right})[0]},
		}}}}},
		{right, &pb.Effect{Key: []byte("y")}},
		{parent, &pb.Effect{Key: []byte("x")}},
	}
	for _, r := range records {
		data, err := MarshalEffect(r.eff)
		if err != nil {
			t.Fatal(err)
		}

		if err := s.Put(r.id, data); err != nil {
			t.Fatal(err)
		}
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	e := durableTestEngine(t, dir)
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

func TestDurabilityEvictionRemovesDiskRecord(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	stopMemoryGovernorForTest(e)
	durableSet(t, e, "evict-me", "value")
	tips := e.index.Contains("evict-me")
	e.releaseChainRefs(logicalAddress("evict-me"), tips.Tips(), nil)
	e.index.Delete("evict-me", tips)
	e.reclaimUnreferenced()

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if e.index.Contains("evict-me").Len() != 0 {
		t.Fatal("evicted key recovered")
	}
}

// legacyTestEngine opens the released physical format for its recovery and
// synchronous mirror failure tests.
func legacyTestEngine(t testing.TB, dir string) *Engine {
	t.Helper()

	e := newEngine(EngineConfig{})
	if err := e.openDurability(context.Background(), dir, time.Second); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	return e
}

func TestDurabilityLowMemoryFallback(t *testing.T) {
	previous := debug.SetMemoryLimit(1 << 30)
	defer debug.SetMemoryLimit(previous)

	for _, cancelled := range []bool{true, false} {
		t.Run(fmt.Sprint(cancelled), func(t *testing.T) {
			dir := t.TempDir()
			e := legacyTestEngine(t, dir)
			durableSet(t, e, "saved", "value")

			if err := e.Close(); err != nil {
				t.Fatal(err)
			}

			e = newEngine(EngineConfig{})
			// Tiny target deterministically exercises the governor's recovery
			// cancellation without setting the process-wide GOMEMLIMIT to one byte.
			e.memTarget = 1

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if cancelled {
				time.AfterFunc(20*time.Millisecond, cancel)
			}

			err := e.openDurability(ctx, dir, 100*time.Millisecond)
			if cancelled && !errors.Is(err, context.Canceled) {
				t.Fatalf("err=%v", err)
			}

			if !cancelled && err != nil {
				t.Fatal(err)
			}

			if e.VertexCount() != 0 || e.KeyCount() != 0 {
				t.Fatal("partial recovery retained")
			}

			if err := e.Close(); err != nil {
				t.Fatal(err)
			}

			e = legacyTestEngine(t, dir)
			if cancelled {
				if got := durableValue(t, e, "saved"); got != "value" {
					t.Fatal(got)
				}
			} else if e.KeyCount() != 0 {
				t.Fatal("discarded storage recovered")
			}
		})
	}
}

func TestDurabilityOpenFailureAndWriteFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}

	if e, err := OpenEngine(context.Background(), EngineConfig{DataDir: path}); err == nil {
		_ = e.Close()

		t.Fatal("bad path accepted")
	}

	e := legacyTestEngine(t, t.TempDir())
	if err := e.effectCache.mirror.Close(); err != nil {
		t.Fatal(err)
	}

	c := e.NewContext()
	if err := c.Emit(scalarSet("x", "lost")); !errors.Is(err, durability.ErrClosed) {
		t.Fatalf("storage error hidden: %v", err)
	}

	if e.index.Contains("x").Len() != 0 {
		t.Fatal("failed write published")
	}
}

func TestDurabilityFlushDoesNotResurrect(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	durableSet(t, e, "old", "value")

	if err := e.FlushIndex(); err != nil {
		t.Fatal(err)
	}

	durableSet(t, e, "new", "kept")

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if e.index.Contains("old").Len() != 0 {
		t.Fatal("flushed key recovered")
	}

	if durableValue(t, e, "new") != "kept" {
		t.Fatal("post-flush write lost")
	}
}

func TestDurabilityConflictingWonHistories(t *testing.T) {
	source, _, _ := conflictLottery(t, "alice", "bob")
	dir := t.TempDir()

	s, err := durability.Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	source.effectCache.m.Range(func(id Tip, v *vertex) bool {
		data, err := MarshalEffect(v.eff)
		if err != nil {
			t.Error(err)

			return false
		}

		if err := s.Put(id, data); err != nil {
			t.Error(err)

			return false
		}

		return true
	})

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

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

		eff := scalarSet("race", "value")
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

func (e *Engine) openDurability(ctx context.Context, dir string, grace time.Duration) error {
	recoverCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	r := &recoveryRun{cancel: cancel}
	e.recovery.Store(r)
	e.startMemoryGovernor(e.memTarget)
	// Opening TOCs allocates too. Watch this phase as well as protobuf decoding,
	// without waiting for the normal one-second governor tick.
	watchCtx, stopWatch := context.WithCancel(recoverCtx)

	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)

		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-watchCtx.Done():
				return
			case <-ticker.C:
				r.checkMemory(e.memTarget)
			}
		}
	}()

	defer func() { stopWatch(); <-watchDone }()

	s, err := durability.OpenContext(recoverCtx, dir)

	owned := false
	defer func() {
		if !owned && s != nil {
			if err := s.Close(); err != nil {
				slog.Error("close durability after recovery failure", "error", err)
			}
		}
	}()

	start := time.Now()

	if err == nil {
		err = e.restoreEffects(recoverCtx, s, r)
	}

	stopWatch()
	<-watchDone
	// End the recovery/governor handshake before swapping any in-memory state.
	if e.memGovStop != nil {
		close(e.memGovStop)
		e.memGovWg.Wait()
		e.memGovStop = nil
	}

	if err == nil {
		err = context.Cause(recoverCtx)
	}

	if errors.Is(err, errRecoveryMemory) {
		// Do not use FlushIndex: this discards partial RAM only, preserving the
		// mirror until the grace period expires without cancellation.
		if closeErr := e.index.Close(); closeErr != nil {
			return closeErr
		}

		e.index = keytrie.NewCritbit[leafState]()
		e.effectCache = newVertexPool()
		e.configureIndexKeyOwnership()
		e.evictBudget.Store(0)
		e.ownKeyFilter = CuckooChain{}
		e.ownFilterVer = 0
		e.ownFilterBytes = nil
		e.ownFilterBytesVer = 0

		runtime.GC()
		slog.Error(recoveryMemoryWarning, "data_dir", dir, "memory_limit", e.memTarget)

		timer := time.NewTimer(grace)
		defer timer.Stop()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		if s != nil {
			if err := s.Reset(); err != nil {
				return fmt.Errorf("delete mirror after recovery memory pressure: %w", err)
			}
		} else {
			if err := durability.Discard(dir); err != nil {
				return err
			}

			s, err = durability.Open(dir)
			if err != nil {
				return err
			}
		}

		err = nil
	}

	if err != nil {
		return fmt.Errorf("recover durability: %w", err)
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	e.effectCache.mirror = s
	owned = true

	e.recovery.Store(nil)
	e.startMemoryGovernor(e.memTarget)
	slog.Info("durability recovery complete", "effects", e.VertexCount(), "keys", e.KeyCount(), "elapsed", time.Since(start))

	return nil
}
