package effects

import (
	"context"
	"fmt"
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

	if _, ok := e.effectCache.Get(tip); ok {
		t.Fatal("evicted tip survived reclamation")
	}
}

func TestDeferredReleaseAfterReadmission(t *testing.T) {
	for _, cache := range []bool{false, true} {
		for _, shape := range []string{"boundary", "shared ancestor", "deep boundary", "disjoint", "two evictions"} {
			t.Run(fmt.Sprintf("%s/cache=%t", shape, cache), func(t *testing.T) {
				e := newSnapshotEngine(nil)

				t.Cleanup(func() {
					if err := e.Close(); err != nil {
						t.Error(err)
					}
				})

				if cache {
					enableClosureCache(e)
				}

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
				refs := func(id uint64, want int32) {
					t.Helper()

					v := e.effectCache.getVertex(Tip{7, id})
					if want == 0 && v != nil {
						t.Fatalf("vertex %d survived reclamation with %d refs", id, v.refs.Load())
					}

					if v == nil {
						if want != 0 {
							t.Fatalf("vertex %d missing, want %d refs", id, want)
						}

						return
					}

					if got := v.refs.Load(); got != want {
						t.Fatalf("vertex %d has %d refs, want %d", id, got, want)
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

					refs(1, 1)
				case "deep boundary":
					recv(3, 2)
					refs(1, 2)
					refs(2, 2)

					value = 3
				default:
					recv(3, 1)
					recv(3, 1)
					refs(1, 2)
				}

				refs(3, 1)

				if shape == "two evictions" {
					evict()
					recv(4, 1)
					refs(1, 3)
				}

				e.drainPendingReleases()
				e.effectCache.drainReclaim()

				if shape == "disjoint" {
					refs(1, 0)
				} else {
					refs(1, 1)
				}

				if shape == "shared ancestor" {
					refs(2, 0)
				}

				if shape == "two evictions" {
					refs(3, 0)
					refs(4, 1)
				} else {
					refs(3, 1)
				}

				got, _, _, err := e.GetSnapshot("k")
				if err != nil || got.GetScalar().GetIntVal() != value {
					t.Fatalf("read after drain = %v, %v; want %d", got, err, value)
				}
			})
		}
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

	if _, ok := e.effectCache.Get(tip); ok {
		t.Fatal("eviction retained published tip")
	}
}
