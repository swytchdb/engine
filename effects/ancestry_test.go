package effects

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

// A single-record fixture serves just the requested vertex. Further
// dependencies are separate requests so the fixture can fault each one.
func fetchTestRecord(ctx context.Context, b Broadcaster, key string, root Tip, receive func(Tip, []byte, bool) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	data, err := b.FetchFromAnyForKey(key, toPbRef(root), PreferPeers)
	if err != nil {
		return err
	}

	return receive(root, data, false)
}

type ancestryBroadcaster struct {
	mockBroadcaster

	load func(string, Tip, []pb.NodeID, func(Tip) bool, func(Tip, []byte, bool) error) error
}

func (b *ancestryBroadcaster) FetchMissingAncestry(_ context.Context, key string, root Tip, peers []pb.NodeID, _ []Tip, have func(Tip) bool, receive func(Tip, []byte, bool) error) error {
	return b.load(key, root, peers, have, receive)
}

func TestAncestrySameEffectAcrossKeysJoinsActiveDownload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newSnapshotEngine(nil)
		defer func() { _ = e.Close() }()

		preSubscribe(e, "k", "other")

		root, dep := Tip{7, 2}, Tip{7, 1}
		release := make(chan struct{})

		var calls atomic.Int32

		e.broadcaster = &ancestryBroadcaster{load: func(_ string, tip Tip, _ []pb.NodeID, _ func(Tip) bool, receive func(Tip, []byte, bool) error) error {
			calls.Add(1)

			if tip != root {
				t.Errorf("duplicate download for %v", tip)
			}

			<-release

			if err := receive(root, wireEffect(cutEffect(root, dep)), false); err != nil {
				return err
			}

			return receive(dep, wireEffect(cutEffect(dep)), false)
		}}

		var wg sync.WaitGroup

		fetch := func(key string, tip Tip) {
			wg.Go(func() {
				if _, err := e.fetchFrontierAncestry(logicalAddress(key), tip, nil, nil); err != nil {
					t.Error(err)
				}
			})
		}
		fetch("k", root)
		synctest.Wait()

		for range 32 {
			fetch("other", root)
		}

		synctest.Wait()
		close(release)
		wg.Wait()

		// A dependency delivered on the same stream is already resident.
		fetch("k", dep)
		wg.Wait()

		if calls.Load() != 1 {
			t.Fatalf("concurrent requests opened %d downloads", calls.Load())
		}
	})
}

type waitingAncestry struct {
	mockBroadcaster

	calls atomic.Int32
}

func (b *waitingAncestry) FetchMissingAncestry(ctx context.Context, _ string, _ Tip, _ []pb.NodeID, _ []Tip, _ func(Tip) bool, _ func(Tip, []byte, bool) error) error {
	b.calls.Add(1)
	<-ctx.Done()

	return ctx.Err()
}

func TestAncestryIncomingBindAcrossKeys(t *testing.T) {
	_, batch := captureTransactionBatch(t, 2)
	root := r(batch.bind.GetOrigin())

	for _, first := range []string{"batch", "download"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newSnapshotEngine(nil)
				defer func() { _ = e.Close() }()

				preSubscribe(e, "batch:0", "batch:1")

				b := &waitingAncestry{}
				e.broadcaster = b

				var wg sync.WaitGroup

				fetch := func(key string) {
					wg.Go(func() {
						_, err := e.fetchFrontierAncestry(logicalAddress(key), root, nil, nil)
						if err != nil || e.effectCache.getVertex(root) == nil {
							t.Errorf("bind unavailable after acquisition: %v", err)
						}
					})
					synctest.Wait()
				}

				var want int32

				if first == "download" {
					fetch("batch:0")

					want = 1
				}

				_, err := e.HandleTransaction(batch.bind, func(accept func(*pb.FetchResponse) error) error {
					fetch("batch:0")
					fetch("batch:1")

					return batchReceiver(batch.records, nil)(accept)
				})
				if err != nil {
					t.Fatal(err)
				}

				wg.Wait()

				if got := b.calls.Load(); got != want {
					t.Fatalf("downloads = %d, want %d", got, want)
				}
			})
		})
	}
}

func TestAncestryFailedDownloadCanRetry(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")

	root := Tip{7, 1}
	failure := errors.New("transport unavailable")
	calls := 0

	e.broadcaster = &ancestryBroadcaster{load: func(_ string, _ Tip, _ []pb.NodeID, _ func(Tip) bool, receive func(Tip, []byte, bool) error) error {
		calls++
		if calls == 1 {
			return failure
		}

		return receive(root, wireEffect(cutEffect(root)), false)
	}}
	if _, err := e.fetchFrontierAncestry(logicalAddress("k"), root, nil, nil); !errors.Is(err, failure) {
		t.Fatal(err)
	}

	if _, err := e.fetchFrontierAncestry(logicalAddress("k"), root, nil, nil); err != nil {
		t.Fatal(err)
	}

	if calls != 2 {
		t.Fatalf("failed transfer was cached: %d calls", calls)
	}
}

func TestAncestryPeersUseKeyEvidenceAndMembership(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")
	e.index.Insert("k", nil, keytrie.NewTipSet(Tip{1, 1}))

	e.broadcaster = &mockBroadcaster{peerIDs: []pb.NodeID{10, 11, 12, 13, 15}}
	for _, peer := range []pb.NodeID{10, 11, 13, 15} {
		markPeerFiltered(e, peer)
	}

	e.peerFilterAdd(13, logicalAddress("k"))
	e.addPeerSubscriber(logicalAddress("k"), 11)
	e.addPeerSubscriber(logicalAddress("k"), 14) // removed member, stale leaf subscriber

	got := e.ancestryPeers(logicalAddress("k"), Tip{15, 1}, 0)
	if len(got) != 2 || got[0] == got[1] || !slices.Contains([]pb.NodeID{15, 11, 12, 13}, got[0]) || !slices.Contains([]pb.NodeID{15, 11, 12, 13}, got[1]) {
		t.Fatalf("holders = %v", got)
	}
}

func TestAncestryStreamFeedsExistingCutDiscoveryAndBoundaries(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")

	a, b := Tip{7, 4}, Tip{8, 1}
	putCutEffects(t, e, map[Tip]*pb.Effect{a: cutEffect(a, Tip{7, 3}), b: cutEffect(b, Tip{7, 1})})

	requests := []Tip{}
	e.broadcaster = &ancestryBroadcaster{load: func(_ string, root Tip, _ []pb.NodeID, _ func(Tip) bool, receive func(Tip, []byte, bool) error) error {
		requests = append(requests, root)
		for i := root[1]; i > 0; i-- {
			tip := Tip{7, i}

			var deps []Tip
			if i > 1 {
				deps = []Tip{{7, i - 1}}
			} else {
				deps = []Tip{{9, 1}}
			}

			if err := receive(tip, wireEffect(cutEffect(tip, deps...)), false); err != nil {
				return err
			}
		}

		return receive(Tip{9, 1}, nil, false)
	}}
	got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{a, b}, make(map[Tip]error))
	requireCutTips(t, got, []Tip{a, b})

	if err != nil || !complete {
		t.Fatalf("closure complete=%t error=%v", complete, err)
	}

	if len(requests) != 1 || requests[0] != (Tip{7, 3}) {
		t.Fatalf("ancestry requests = %v", requests)
	}
}

func TestAncestryRootEvidenceSuppressesSubsequentFetches(t *testing.T) {
	for _, alreadyResident := range []bool{false, true} {
		t.Run(fmt.Sprintf("resident=%t", alreadyResident), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			preSubscribe(e, "k")

			source := newVertexPool()
			cut, middle, tip := Tip{7, 2}, Tip{7, 3}, Tip{7, 4}
			snapshot := residentCutEffect(cut, Tip{7, 1})

			snapshot.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
			for id, eff := range map[Tip]*pb.Effect{cut: snapshot, middle: residentCutEffect(middle, cut)} {
				if err := source.Put(id, eff); err != nil {
					t.Fatal(err)
				}
			}

			source.getVertex(cut).markRoot()
			putCutEffects(t, e, map[Tip]*pb.Effect{tip: cutEffect(tip, middle)})

			if alreadyResident {
				putCutEffects(t, e, map[Tip]*pb.Effect{cut: snapshot})
			}

			calls, records := 0, 0

			e.broadcaster = &ancestryBroadcaster{load: func(key string, root Tip, _ []pb.NodeID, have func(Tip) bool, receive func(Tip, []byte, bool) error) error {
				calls++

				var err error

				source.VisitAncestryInternal(key, root, func(id Tip, eff *pb.Effect, isRoot bool) bool {
					records++

					var data []byte
					if eff != nil && !have(id) {
						data = wireEffect(eff)
					}

					err = receive(id, data, isRoot)

					return err == nil
				})

				return err
			}}
			for range 2 {
				got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{tip}, make(map[Tip]error))
				requireCutTips(t, got, []Tip{tip})

				if err != nil || !complete {
					t.Fatalf("complete=%t err=%v", complete, err)
				}
			}

			if calls != 1 || records != 3 {
				t.Fatalf("requests=%d records=%d", calls, records)
			}

			if !e.effectCache.getVertex(cut).root() {
				t.Fatal("remote root evidence was lost")
			}

			if e.effectCache.getVertex(tip).root() || e.effectCache.getVertex(middle).root() {
				t.Fatal("marked history above the cut as root")
			}
		})
	}
}

// A reclamation boundary suppresses fetches, not resident causal evidence.
func TestAncestryRootStillProcessesResidentHistory(t *testing.T) {
	for _, rootFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("rootFirst=%t", rootFirst), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			cut, middle, old, missing := Tip{7, 4}, Tip{7, 3}, Tip{7, 2}, Tip{7, 1}
			snapshot := cutEffect(cut, middle)

			snapshot.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
			if rootFirst {
				snapshot.ForkChoiceHash = []byte{0}
			}

			putCutEffects(t, e, map[Tip]*pb.Effect{
				cut: snapshot, middle: cutEffect(middle, old), old: cutEffect(old, missing),
			})
			e.effectCache.getVertex(cut).markRoot()

			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				t.Errorf("fetched below root: %v", tip)

				return nil, ErrEffectNotFound
			}}
			for range 2 {
				got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{cut, old}, make(map[Tip]error))
				requireCutTips(t, got, []Tip{cut})

				if err != nil || !complete {
					t.Fatalf("complete=%t err=%v", complete, err)
				}
			}

			seen := make(map[Tip]bool)

			e.effectCache.VisitAncestryInternal(logicalAddress("k"), cut, func(tip Tip, eff *pb.Effect, _ bool) bool {
				if eff != nil {
					seen[tip] = true
				}

				return true
			})

			if !seen[cut] || !seen[middle] || !seen[old] {
				t.Fatalf("stream omitted resident history: %v", seen)
			}
		})
	}
}
