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
	"log/slog"
	"runtime"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Run a governor sweep at the point where GetSnapshot has selected its frontier.
type snapshotEvictionHandler struct {
	slog.Handler

	key   string
	sweep func()
}

func (*snapshotEvictionHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *snapshotEvictionHandler) Handle(_ context.Context, record slog.Record) error {
	if record.Message == "GetSnapshot: reconstructing" {
		record.Attrs(func(a slog.Attr) bool {
			if a.Key == "key" && a.Value.String() == h.key {
				h.sweep()

				return false
			}

			return true
		})
	}

	return nil
}

func TestEvictionWaitsForSnapshotReconstruction(t *testing.T) {
	e := newTestEngine(&cutBroadcaster{load: func(Tip) ([]byte, error) { return nil, ErrEffectNotFound }})
	defer func() { _ = e.Close() }()

	e.index.SetEvictHooksInternal(evictableLeaf, e.onLeafEvicted, nil)
	c := e.NewContext()

	tip := pendingTestEmit(t, c, "k")
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	evicted := -1
	previous := slog.Default()

	slog.SetDefault(slog.New(&snapshotEvictionHandler{
		Handler: slog.DiscardHandler,
		key:     logicalAddress("k"),
		sweep: func() {
			evicted = e.index.EvictBatch(1)
		},
	}))
	defer slog.SetDefault(previous)

	got, tips, _, err := e.GetSnapshot("k")
	if evicted != 0 || err != nil || string(got.GetScalar().GetRaw()) != "value" || len(tips) != 1 || tips[0] != tip {
		t.Fatalf("read during sweep: evicted=%d value=%v tips=%v err=%v", evicted, got, tips, err)
	}

	if e.index.EvictBatch(1) != 1 {
		t.Fatal("key remained pinned after the read")
	}

	if _, ok := e.residentEffect(tip); ok {
		t.Fatal("evicted tip survived reclamation")
	}
}

func TestReadmissionAfterEviction(t *testing.T) {
	for _, shape := range []string{"boundary", "shared ancestor", "deep boundary", "disjoint", "two evictions"} {
		t.Run(shape, func(t *testing.T) {
			e := newSnapshotEngine(nil)

			t.Cleanup(func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			})

			e.index.SetEvictHooksInternal(evictableLeaf, e.onLeafEvicted, nil)
			preSubscribe(e, "k")
			retainTestRecords(t, e)

			recv := func(id uint64, deps ...uint64) {
				t.Helper()

				_, err := e.HandleRemote(&pb.OffsetNotify{Origin: toPbRef(Tip{7, id}), EffectData: wireEffect(frontierEffect(id, deps...))})
				if err != nil {
					t.Fatal(err)
				}
			}
			evict := func() {
				t.Helper()

				if e.index.EvictBatch(1) != 1 || e.index.Contains("k").Len() != 0 {
					t.Fatal("failed to evict k")
				}

				preSubscribe(e, "k")
			}
			resident := func(id uint64, want bool) {
				t.Helper()

				v := e.fixtureVertex(Tip{7, id})
				if (v != nil) != want {
					t.Fatalf("vertex %d: resident=%t want=%t", id, v != nil, want)
				}
			}

			recv(1)

			if shape == "deep boundary" || shape == "shared ancestor" {
				recv(2, 1)
			}

			evict()

			var value int64 = 2

			switch shape {
			case "disjoint":
				recv(3)

				value = 1

				resident(1, false)
			case "deep boundary":
				recv(3, 2)
				resident(1, true)
				resident(2, true)

				value = 3
			default:
				recv(3, 1)
				recv(3, 1)
				resident(1, true)
			}

			resident(3, true)

			if shape == "two evictions" {
				evict()
				recv(4, 1)
				resident(1, true)
			}

			if shape == "disjoint" {
				resident(1, false)
			} else {
				resident(1, true)
			}

			if shape == "shared ancestor" {
				resident(2, false)
			}

			if shape == "two evictions" {
				resident(3, false)
				resident(4, true)
			} else {
				resident(3, true)
			}

			got, _, _, err := e.GetSnapshot("k")
			if err != nil || got.GetScalar().GetIntVal() != value {
				t.Fatalf("read after drain = %v, %v; want %d", got, err, value)
			}
		})
	}
}

func TestPublisherStartingDuringDetachUsesCurrentPayload(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	e.index.SetEvictHooksInternal(evictableLeaf, e.onLeafEvicted, nil)
	ctx := e.NewContext()
	pendingTestEmit(t, ctx, "k")

	if err := ctx.Flush(); err != nil {
		t.Fatal(err)
	}

	key := logicalAddress("k")

	old := e.index.DataInternal(key)
	if old == nil {
		t.Fatal("expected a resident payload")
	}

	// Stop after the owner has checked for writers and before the trie
	// drops the payload. A writer arriving here must retry on the new leaf.
	checked, resume := make(chan struct{}), make(chan struct{})

	e.index.SetEvictDetachInternal(func(key string, ls *leafState) bool {
		ok := e.detachEvictedKey(key, ls)

		close(checked)
		<-resume

		return ok
	})

	evicted := make(chan bool, 1)
	go func() { evicted <- e.index.EvictBounded() }()

	select {
	case <-checked:
	case <-evicted:
		t.Fatal("expected the owner to be consulted")
	}

	acquired := make(chan *leafState, 1)
	go func() { acquired <- e.beginPublication(key) }()

	deadline := time.Now().Add(5 * time.Second)
	for old.dag.writers.Load() == 0 && time.Now().Before(deadline) {
		runtime.Gosched()
	}

	if old.dag.writers.Load() == 0 {
		t.Error("publisher did not reach the in-progress detach")
	}

	close(resume)

	ls := <-acquired
	defer e.endPublication(key, ls)

	if !<-evicted || ls == nil || ls == old || e.index.DataInternal(key) != ls || old.dag.writers.Load() != 0 {
		t.Fatal("publisher retained the detached payload")
	}
}

func TestEvictionWaitsForLocalPublication(t *testing.T) {
	e := newTestEngine(nil)
	e.index.SetEvictHooksInternal(evictableLeaf, e.onLeafEvicted, nil)
	c := e.NewContext()

	base := pendingTestEmit(t, c, "k")
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	if !e.index.Contains("k").Contains(base) {
		t.Fatal("missing initial frontier")
	}

	tip := pendingTestEmit(t, c, "k")
	if e.index.EvictBatch(1) != 0 {
		t.Fatal("eviction detached ancestry selected by a pending writer")
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	if !e.index.Contains("k").Contains(tip) {
		t.Fatal("pending tip did not reach index")
	}

	if e.index.EvictBatch(1) != 1 {
		t.Fatal("published key remained pinned")
	}

	if _, ok := e.residentEffect(tip); ok {
		t.Fatal("eviction retained published tip")
	}
}
