package effects

import (
	"context"
	"log/slog"
	"testing"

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
			e.reclaimUnreferenced()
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

	e.reclaimUnreferenced()

	if _, ok := e.effectCache.residentEffect(tip); ok {
		t.Fatal("evicted tip survived reclamation")
	}
}

func TestDeferredReleaseAfterReadmission(t *testing.T) {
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

				v := e.effectCache.vertex(Tip{7, id})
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

				resident(1, true)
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

			e.drainPendingReleases()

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

	e.reclaimUnreferenced()

	if _, ok := e.effectCache.residentEffect(tip); ok {
		t.Fatal("eviction retained published tip")
	}
}
