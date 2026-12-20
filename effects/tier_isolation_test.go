package effects

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"
	"unsafe"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/internal/graphstore"
	"github.com/swytchdb/engine/memsize"
	"google.golang.org/protobuf/proto"
)

func TestTierLeafAllocation(t *testing.T) {
	size := int64(unsafe.Sizeof(leafState{}))
	t.Logf("%s/%s leafState=%d class=%d", runtime.GOOS, runtime.GOARCH, size, memsize.Alloc(size))

	if runtime.GOOS == "linux" && runtime.GOARCH == "amd64" {
		if size != 64 {
			t.Fatal(size)
		}

		var before, after runtime.MemStats

		leaves := make([]*leafState, 8192)

		runtime.ReadMemStats(&before)

		for i := range leaves {
			leaves[i] = new(leafState)
		}

		runtime.ReadMemStats(&after)
		runtime.KeepAlive(leaves)

		for i, class := range after.BySize {
			if class.Size == 64 {
				delta := class.Mallocs - before.BySize[i].Mallocs
				if delta < uint64(len(leaves)) {
					t.Fatal("64-byte allocations", delta)
				}

				t.Logf("64-byte runtime allocations=%d for %d leaves; engine=%d vertex=%d diskTier=%d transition=%d", delta, len(leaves), unsafe.Sizeof(Engine{}), unsafe.Sizeof(vertex{}), unsafe.Sizeof(diskTier{}), unsafe.Sizeof(tierChange{}))

				return
			}
		}

		t.Fatal("missing 64-byte runtime class")
	}
}

func TestTierProtocolIsolation(t *testing.T) {
	for _, divergent := range []bool{false, true} {
		run := func(t *testing.T, mode string) []*pb.NackNotify {
			e, keys, _, notice := replicationClosureFixture(t, 2)
			peer := &mockBroadcaster{peerIDs: []pb.NodeID{7}}
			e.broadcaster = peer

			if divergent {
				id := Tip{7, 11}
				value := scalarSet(keys[0], "competing")
				value.NodeId = id[0]
				value.Hlc = sTs(11)
				value.ForkChoiceHash = ComputeForkChoiceHash(7, value.GetHlc())

				data, err := MarshalEffect(value)
				if err != nil {
					t.Fatal(err)
				}

				if _, err = e.HandleRemote(BuildOffsetNotify(7, id, value, data, nil)); err != nil {
					t.Fatal(err)
				}
			}

			if mode != "memory" {
				if err := e.openGraphTier(context.Background(), t.TempDir(), false); err != nil {
					t.Fatal(err)
				}

				entered, release := make(chan struct{}), make(chan struct{})
				diskError := errors.New("injected storage failure")

				if err := e.tier.store.TryUpdate("blocked", false, func(string, []Tip, bool) (*graphstore.Update, error) {
					close(entered)
					<-release

					if mode == "failed" {
						return nil, diskError
					}

					return nil, nil
				}); err != nil {
					t.Fatal(err)
				}

				<-entered

				if mode == "failed" {
					close(release)

					if err := e.SyncStorage(); !errors.Is(err, diskError) {
						t.Fatal(err)
					}
				} else {
					defer close(release)
					// Fill a single lane while the writer remains stalled. Hold builders
					// outside lane locks, exactly where the store performs payload I/O.
					blocked := make(chan struct{})
					defer close(blocked)

					targetLane := uint32(2166136261)
					for _, c := range []byte(logicalAddress(keys[0])) {
						targetLane = (targetLane ^ uint32(c)) * 16777619
					}

					for i := range 200000 {
						key := fmt.Sprint("load-", i)
						// 256 lanes use the low bits of FNV-1a.
						hash := uint32(2166136261)
						for j := range len(key) {
							hash = (hash ^ uint32(key[j])) * 16777619
						}

						if byte(hash) != byte(targetLane) {
							continue
						}

						err := e.tier.store.TryUpdate(key, false, func(string, []Tip, bool) (*graphstore.Update, error) {
							<-blocked

							return nil, nil
						})
						if errors.Is(err, graphstore.ErrBusy) {
							break
						}

						if err != nil {
							t.Fatal(err)
						}
					}

					if e.StorageStats().Skipped == 0 {
						t.Fatal("admission was not saturated")
					}
				}
			}

			done := make(chan struct{})

			var (
				nacks []*pb.NackNotify
				err   error
			)

			go func() { defer close(done); nacks, err = e.HandleRemote(notice) }()

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("remote bind blocked by storage")
			}

			if err != nil {
				t.Fatal(err)
			}

			return nacks
		}

		want := run(t, "memory")
		for _, mode := range []string{"stalled", "failed"} {
			got := run(t, mode)
			if len(got) != len(want) {
				t.Fatalf("%s divergent=%v nacks=%d want %d", mode, divergent, len(got), len(want))
			}

			for i := range got {
				if !proto.Equal(got[i], want[i]) {
					t.Fatalf("response differs: %v versus %v", got[i], want[i])
				}
			}
		}
	}
}

func TestTierRestartPublishesOnlyReachableEvidence(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	durableSet(t, e, "k", "published")

	c := e.NewContext()
	if err := c.Emit(scalarSet("k", "pending")); err != nil {
		t.Fatal(err)
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if got := durableValue(t, e, "k"); got != "published" {
		t.Fatal(got)
	}

	records, _, err := e.tier.store.Read(logicalAddress("k"))
	if err != nil {
		t.Fatal(err)
	}

	for _, rec := range records {
		eff := new(pb.Effect)
		if err := UnmarshalEffect(rec.Data, eff); err != nil {
			t.Fatal(err)
		}

		if string(eff.GetData().GetRaw()) == "pending" {
			t.Fatal("unpublished context reached disk")
		}
	}
}

func TestTierRestartAboveResidentBudget(t *testing.T) {
	dir := t.TempDir()

	const budget = 3 << 20

	open := func() *Engine {
		e, err := OpenEngine(t.Context(), EngineConfig{DataDir: dir, MemoryLimit: budget})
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
	value := func(i int) []byte {
		raw := make([]byte, 400<<10)
		_, _ = rand.New(rand.NewSource(int64(i))).Read(raw)

		return raw
	}

	e := open()
	for i := range 32 {
		durableSet(t, e, fmt.Sprint(i), string(value(i)))
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	var size int64

	paths, err := filepath.Glob(filepath.Join(dir, "graphs", "*.data"))
	if err != nil {
		t.Fatal(err)
	}

	for _, p := range paths {
		f, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}

		size += f.Size()
	}

	if size < 4*budget {
		t.Fatal("retained history did not exceed budget", size)
	}

	e = open()
	if e.VertexCount() != 0 || e.DiskReads() != 0 {
		t.Fatal("restart decoded history")
	}

	for i := range 32 {
		state, _, _, err := e.GetSnapshot(fmt.Sprint(i))
		if err != nil || !bytes.Equal(state.GetScalar().GetRaw(), value(i)) {
			t.Fatalf("key %d: %v", i, err)
		}
	}

	t.Logf("limit=%d arena=%d package reads=%d", budget, size, e.DiskReads())
}

func TestTierIncompletePublicationLeavesOldPackage(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	durableSet(t, e, "k", "before")

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	key := logicalAddress("k")
	before := e.index.ContainsInternal(key)
	id := Tip{77, 1}
	eff := residentScalarSet("k", "incomplete")

	eff.Deps = toPbRefs([]Tip{{99, 9}})
	if err := e.effectCache.Put(id, eff); err != nil {
		t.Fatal(err)
	}

	e.updateIndex(key, before, id)
	defer e.index.InsertInternal(key, e.index.ContainsInternal(key), before)

	if err := e.SyncStorage(); !errors.Is(err, graphstore.ErrIncomplete) {
		t.Fatal(err)
	}

	records, tips, err := e.tier.store.Read(key)
	if err != nil || !slices.Equal(tips, before.Tips()) || e.StorageStats().Skipped == 0 {
		t.Fatalf("frontier %v stats %+v err %v", tips, e.StorageStats(), err)
	}

	for _, rec := range records {
		if rec.ID == id {
			t.Fatal("incomplete candidate reached durable package")
		}
	}
}
