// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func (e *Engine) installIngestedTips(key string, arrivals ...Tip) {
	if _, _, err := e.installIngestedTipsWithOwnership(key, false, arrivals...); err != nil {
		slog.Warn("frontier closure incomplete; retaining unresolved tips", "key", key, "error", err)
	}
}

func TestClosureDeepReplay(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer closeTestEngine(t, e)

	preSubscribe(e, "k")

	key := logicalAddress("k")

	const length = 2048
	for i := uint64(1); i <= length; i++ {
		tip := Tip{7, i}

		var deps []Tip
		if i > 1 {
			deps = []Tip{{7, i - 1}}
		}

		if err := e.effectCache.PutSizedCache(tip, residentCutEffect(tip, deps...), 0); err != nil {
			t.Fatal(err)
		}
	}

	last := Tip{7, length}
	e.installIngestedTips(key, last)

	old, sibling := Tip{7, 1}, Tip{8, 1}
	receiveCutEffects(t, e, map[Tip]*pb.Effect{sibling: cutEffect(sibling, Tip{7, length / 2})})

	if n, err := publishCountedClosure(t, e, old, sibling); err != nil || n != 1 {
		t.Fatalf("new sibling expanded %d vertices: %v", n, err)
	}

	requireFrontier(t, e, last, sibling)

	before, misses, _ := e.effectCache.Stats()
	for i := uint64(1); i <= length; i++ {
		if n, err := publishCountedClosure(t, e, Tip{7, i}); err != nil || n != 0 {
			t.Fatalf("replay %d expanded %d vertices: %v", i, n, err)
		}

		requireFrontier(t, e, last, sibling)
	}

	after, missed, _ := e.effectCache.Stats()
	if n := after - before + missed - misses; n > 4*length {
		t.Fatalf("deep replays performed %d pool lookups", n)
	}
}

func TestClosureConcurrentAncestorAndDescendant(t *testing.T) {
	for _, afterCAS := range []bool{false, true} {
		t.Run(fmt.Sprint("afterCAS=", afterCAS), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer closeTestEngine(t, e)

			preSubscribe(e, "k")

			key := logicalAddress("k")
			base, ancestor, descendant := Tip{7, 1}, Tip{7, 2}, Tip{7, 3}
			putCutEffects(t, e, map[Tip]*pb.Effect{base: cutEffect(base)})
			e.installIngestedTips(key, base)

			for _, tip := range []Tip{ancestor, descendant} {
				if err := e.effectCache.PutSizedCache(tip, residentCutEffect(tip, Tip{7, tip[1] - 1}), 0); err != nil {
					t.Fatal(err)
				}
			}

			op := newClosureOperation(e, make(map[Tip]error))
			defer op.release()

			entered := false
			op.cas = func(k string, old, next *keytrie.TipSet) (*keytrie.TipSet, bool) {
				if entered {
					return e.index.InsertInternal(k, old, next)
				}

				entered = true

				if afterCAS {
					// The descendant is visible before ownership transfer completes.
					got, ok := e.index.InsertInternal(k, old, next)
					e.installIngestedTips(k, ancestor)
					requireFrontier(t, e, descendant)

					return got, ok
				}
				// The older publication will lose its CAS to the descendant.
				e.installIngestedTips(k, descendant)

				return e.index.InsertInternal(k, old, next)
			}

			arrival := ancestor
			if afterCAS {
				arrival = descendant
			}

			got, complete, err := op.publish(key, []Tip{arrival}, true)
			if !entered || !complete || err != nil {
				t.Fatalf("entered=%t complete=%t err=%v", entered, complete, err)
			}

			requireCutTips(t, got, []Tip{descendant})
			requireFrontier(t, e, descendant)

			for _, tip := range []Tip{base, ancestor, descendant} {
				if refs := e.effectCache.GetVertex(tip).References(); refs != 1 {
					t.Errorf("%v retained %d references", tip, refs)
				}
			}
		})
	}
}

func TestClosureReplayAfterReadmission(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer closeTestEngine(t, e)

	preSubscribe(e, "k")

	key := logicalAddress("k")
	old, latest := Tip{7, 1}, Tip{7, 2}
	putCutEffects(t, e, map[Tip]*pb.Effect{old: cutEffect(old), latest: cutEffect(latest, old)})
	e.installIngestedTips(key, latest)

	if !e.effectCache.Incref(old) {
		t.Fatal("failed to hold old payload")
	}
	defer e.effectCache.Decref(old)

	op := newClosureOperation(e, make(map[Tip]error))
	defer op.release()

	evicted := false

	op.validateArrival = func() error {
		if !evicted {
			evicted = true

			if !e.index.Delete("k", e.index.Contains("k")) {
				t.Fatal("failed to evict frontier")
			}

			a, ok := e.detachAdmission(key)
			if !ok {
				t.Fatal("admission unexpectedly held")
			}

			e.effectCache.ReleaseAdmission(key, a)
			e.effectCache.DrainReclaim()
			preSubscribe(e, "k")
		}

		return nil
	}
	if _, _, err := op.publish(key, []Tip{old}, true); err != nil {
		t.Fatal(err)
	}

	requireFrontier(t, e, old)

	if !evicted || !e.effectCache.OwnsCreation(key, old) {
		t.Fatal("did not adopt the surviving record in the new admission")
	}
}

// Hold the initial download and fail all fallback lookups until recovery.
type replayPeer struct {
	mockBroadcaster

	source           *Engine
	sent             chan *pb.OffsetNotify
	gate             Tip
	started, release chan struct{}
	first, recovered atomic.Bool
}

func (p *replayPeer) PeerIDs() []pb.NodeID {
	if p.source == nil {
		return nil
	}

	return []pb.NodeID{p.source.NodeID()}
}
func (*replayPeer) InMajorityPartition() bool     { return true }
func (*replayPeer) AllRegionPeersReachable() bool { return true }
func (p *replayPeer) SubscribeAncestry(key string, n *pb.OffsetNotify, _ pb.NodeID, history bool, have func(Tip) bool, receive func(Tip, []byte, bool) error) (*pb.NackNotify, error) {
	// Omit the interrupted dependency from the initial history. Its
	// subsequent acquisition is gated by FetchFromAnyForKey.
	return subscribeTestPeer(p.source, key, n, history, func(tip Tip) bool { return tip == p.gate || have(tip) }, receive)
}

func (p *replayPeer) ReplicateTo(n *pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	return p.source.HandleRemote(n)
}
func (p *replayPeer) BroadcastVerdict(n *pb.OffsetNotify) { p.Broadcast(n) }

func (p *replayPeer) Broadcast(n *pb.OffsetNotify) {
	if p.sent != nil {
		p.sent <- n
	}
}

func (b *replayPeer) FetchMissingAncestry(ctx context.Context, key string, root Tip, _ []pb.NodeID, _ []Tip,
	_ func(Tip) bool, receive func(Tip, []byte, bool) error,
) error {
	return fetchTestRecord(ctx, b, key, root, receive)
}

func (p *replayPeer) FetchFromAnyForKey(_ string, ref *pb.EffectRef, _ FetchHint) ([]byte, error) {
	id := Tip{ref.GetNodeId(), ref.GetOffset()}
	if id == p.gate && !p.recovered.Load() {
		if p.first.CompareAndSwap(false, true) {
			close(p.started)
			<-p.release
		}

		return nil, context.DeadlineExceeded
	}

	eff, ok := p.source.EffectCache().Get(id)
	if !ok {
		return nil, ErrEffectNotFound
	}

	body, err := p.source.EffectCache().MarshalEffect(eff)
	if err != nil {
		return nil, err
	}

	return BuildOffsetNotify(p.source.NodeID(), id, eff, body, nil).GetEffectData(), nil
}

// A failed checked installation owns no projection. While it waits for X,
// ordinary replication may still install Y, or Z which already consumes Y.
func TestReplayDuringFailedAcquisition(t *testing.T) {
	for _, bootstrap := range []bool{false, true} {
		for _, overlap := range []bool{false, true} {
			t.Run(fmt.Sprintf("bootstrap=%t/overlap=%t", bootstrap, overlap), func(t *testing.T) {
				out := &replayPeer{sent: make(chan *pb.OffsetNotify, 8)}

				a := NewEngine(EngineConfig{Modules: TestPermissiveModules(), Broadcaster: out})
				defer closeTestEngine(t, a)

				writer := a.NewContext()
				if _, err := writer.Observe("k"); err != nil {
					t.Fatal(err)
				}

				send := func(value string) *pb.OffsetNotify {
					t.Helper()

					if err := writer.Emit(scalarSet("k", value)); err != nil {
						t.Fatal(err)
					}

					if err := writer.Flush(); err != nil {
						t.Fatal(err)
					}

					select {
					case n := <-out.sent:
						return n
					case <-time.After(3 * time.Second):
						t.Fatal("writer never published")

						return nil
					}
				}
				wire := &replayPeer{source: a, started: make(chan struct{}), release: make(chan struct{})}

				b := NewEngine(EngineConfig{Broadcaster: wire})
				defer closeTestEngine(t, b)
				defer func() {
					select {
					case <-wire.release:
					default:
						close(wire.release)
					}
				}()

				reader := b.NewContext()
				if !bootstrap {
					if _, err := reader.Observe("k"); err != nil {
						t.Fatal(err)
					}
				}

				x, y := send("x"), send("y")
				id := r(y.GetOrigin())
				wire.gate = r(x.GetOrigin())
				done := make(chan error, 1)

				if bootstrap {
					out.source = b

					go func() { _, err := reader.Observe("k"); done <- err }()
				} else {
					eff, ok := a.EffectCache().Get(id)
					if !ok {
						t.Fatal("missing source Y")
					}

					go func() { done <- b.InstallCloudTips("k", []Tip{id}, []CloudEffect{{Tip: id, Eff: eff}}) }()
				}

				select {
				case <-wire.started:
				case err := <-done:
					t.Fatalf("no request for X: %v", err)
				case <-time.After(3 * time.Second):
					t.Fatal("timed out waiting for X")
				}

				checkPrivate := func() {
					t.Helper()

					if b.effectCache.OwnsCreation(logicalAddress("k"), id) || b.index.Contains("k").Contains(id) {
						t.Fatal("interrupted acquisition already owned or published Y")
					}
				}
				checkPrivate()

				deliver := func() {
					t.Helper()

					n := y
					if bootstrap {
						n = send("z")
					}

					if _, err := b.HandleRemote(n); err != nil {
						t.Fatal(err)
					}

					if !b.effectCache.OwnsCreation(logicalAddress("k"), id) {
						t.Fatal("ordinary publication failed to adopt Y")
					}

					if bootstrap {
						requireFrontier(t, b, r(n.GetOrigin()))
					}
				}

				if overlap {
					// Supply X by ordinary replication while its download is blocked.
					// Otherwise Y joins that download and waits for our release.
					if _, err := b.HandleRemote(x); err != nil {
						t.Fatal(err)
					}

					deliver()
				}

				close(wire.release)

				err := <-done

				if !overlap {
					want := context.DeadlineExceeded
					if bootstrap {
						want = ErrBootstrapIncomplete
					}

					if !errors.Is(err, want) {
						t.Fatalf("checked acquisition: got %v, want %v", err, want)
					}

					checkPrivate()
					wire.recovered.Store(true)
					deliver()
				}

				want := "y"
				if bootstrap {
					want = "z"
					deadline := time.Now().Add(3 * time.Second)

					var tips []Tip
					for {
						tips, err = reader.Observe("k")
						if !errors.Is(err, ErrBootstrapIncomplete) || time.Now().After(deadline) {
							break
						}

						time.Sleep(10 * time.Millisecond)
					}

					if err != nil || len(tips) != 1 || slices.Contains(tips, id) {
						t.Fatalf("ready frontier %v, error %v", tips, err)
					}
				}

				value, _, err := reader.GetSnapshot("k")
				if err != nil || string(value.GetScalar().GetRaw()) != want {
					t.Fatalf("read got %v, %v, want %q", value, err, want)
				}
			})
		}
	}
}

func TestReplayAfterDurableEviction(t *testing.T) {
	for _, path := range []string{"notification", "nack", "cloud"} {
		t.Run(path, func(t *testing.T) {
			e := durableTestEngine(t, t.TempDir())
			stopMemoryGovernorForTest(e)

			durableSet(t, e, "k", "first")
			first := e.index.Contains("k").Tips()[0]

			eff, ok := e.EffectCache().Get(first)
			if !ok {
				t.Fatal("first write unavailable")
			}

			body, err := MarshalEffect(eff)
			if err != nil {
				t.Fatal(err)
			}

			notify := BuildOffsetNotify(e.NodeID(), first, eff, body, nil)
			durableSet(t, e, "k", "middle")
			durableSet(t, e, "k", "last")
			last := e.index.Contains("k").Tips()[0]

			coldTestKey(t, e, "k")

			if _, ok := e.EffectCache().Get(last); ok {
				t.Fatal("frontier should be on disk")
			}

			before := e.DiskReads()

			var requests atomic.Int32

			switch path {
			case "notification":
				replies, err := e.HandleRemote(notify)
				if err != nil || len(replies) != 1 || len(replies[0].GetTips()) != 1 || r(replies[0].GetTips()[0]) != last {
					t.Fatalf("replayed write: replies %v, error %v", replies, err)
				}
			case "nack":
				// The peer knows only the old record. Our graph is the
				// only source for its relationship to the current head.
				e.SetBroadcaster(&cutBroadcaster{load: func(id Tip) ([]byte, error) {
					requests.Add(1)

					if id == first {
						return notify.GetEffectData(), nil
					}

					return nil, ErrEffectNotFound
				}})

				if err := e.HandleNack(&pb.NackNotify{
					Key: []byte(logicalAddress("k")), TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(first)}},
				}); err != nil {
					t.Fatal(err)
				}
			case "cloud":
				if err := e.InstallCloudTips("k", []Tip{first}, []CloudEffect{{Tip: first, Eff: eff}}); err != nil {
					t.Fatal(err)
				}
			}

			requireFrontier(t, e, last)

			if reads := e.DiskReads() - before; reads != 1 {
				t.Fatalf("replay read the graph %d times, want one", reads)
			}

			for range 2 {
				if got := durableValue(t, e, "k"); got != "last" {
					t.Fatalf("after replay got %q", got)
				}
			}

			if reads := e.DiskReads() - before; reads != 1 || requests.Load() != 0 {
				t.Fatalf("replay and warm reads used %d disk reads and %d fetches", reads, requests.Load())
			}
		})
	}
}
