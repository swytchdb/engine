package effects

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/durability"
	"github.com/swytchdb/engine/internal/graphstore"
)

func TestGraphPublicationGapDiagnostics(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	key := logicalAddress("k")
	missing, snapshot := Tip{7, 11}, Tip{7, 12}
	eff := residentCutEffect(snapshot, missing)
	eff.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
	putCutEffects(t, e, map[Tip]*pb.Effect{snapshot: eff})

	for _, tip := range []Tip{snapshot, missing} {
		err := e.writeGraphRecords(key, []Tip{tip}, []Tip{{7, 8}}, true, false, func(graphstore.Record) error { return nil }, nil)
		if !errors.Is(err, graphstore.ErrIncomplete) {
			t.Fatalf("unexpected error: %v", err)
		}

		want := []string{"missing=[7 11]", "base=[[7 8]]", "replace=true"}
		if tip == snapshot {
			want = append(want, "successor=[7 12]", "kind=*proto.Effect_Snapshot", "state=true", "root=false", "visited=2")
		} else {
			want = append(want, "successor=[0 0]", "visited=1")
		}

		for _, field := range want {
			if !strings.Contains(err.Error(), field) {
				t.Errorf("missing %q in %v", field, err)
			}
		}
	}
}

func TestGraphDurabilityGovernorPressure(t *testing.T) {
	for _, large := range []bool{false, true} {
		t.Run(fmt.Sprint(large), func(t *testing.T) {
			e, err := OpenEngine(context.Background(), EngineConfig{DataDir: t.TempDir(), MemoryLimit: 2 << 20})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			}()

			keys, perKey, value := 32, 128, "v"
			if large {
				keys, perKey, value = 16, 1, strings.Repeat("x", 1<<20)
			}

			for k := range keys {
				for n := range perKey {
					durableSet(t, e, fmt.Sprint("k", k), fmt.Sprint(n)+value)
				}
			}

			if err = e.SyncStorage(); err != nil {
				t.Fatal(err)
			}

			deadline := time.Now().Add(10 * time.Second)
			for e.EffectCache().ColdEvictions() == 0 || e.MemoryStats().ResidentBytes > 2<<20 {
				if time.Now().After(deadline) {
					t.Fatalf("governor did not settle: %+v", e.MemoryStats())
				}

				time.Sleep(10 * time.Millisecond)
			}

			before := e.DiskReads()
			for pass := range 2 {
				reads := e.DiskReads()

				evictions := e.EffectCache().ColdEvictions()
				for k := range keys {
					if got := durableValue(t, e, fmt.Sprint("k", k)); got != fmt.Sprint(perKey-1)+value {
						t.Fatalf("pass %d key %d", pass, k)
					}
				}

				deadline = time.Now().Add(10 * time.Second)
				for e.MemoryStats().ResidentBytes > 2<<20 || e.EffectCache().ColdEvictions() == evictions {
					if time.Now().After(deadline) {
						t.Fatalf("governor did not re-evict after pass %d: %+v", pass, e.MemoryStats())
					}

					time.Sleep(10 * time.Millisecond)
				}

				if e.DiskReads() == reads {
					t.Fatalf("pass %d did not retrieve cold history", pass)
				}
			}

			if e.DiskReads() == before {
				t.Fatal("workload never retrieved cold history")
			}

			if e.KeyCount() != int64(keys) {
				t.Fatal("governor removed durable keys")
			}

			var heap runtime.MemStats
			runtime.ReadMemStats(&heap)

			rss, _ := os.ReadFile("/proc/self/statm")
			t.Logf("target=2097152 large=%v effects=%d keys=%d engine=%d heap=%d process_statm_pages=%s evictions=%d disk_reads=%d", large, keys*perKey, keys, e.MemoryStats().ResidentBytes, heap.HeapAlloc, strings.TrimSpace(string(rss)), e.EffectCache().ColdEvictions(), e.DiskReads())
		})
	}
}

func coldTestKey(t *testing.T, e *Engine, key string) {
	t.Helper()

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	if !e.EvictResident(key) {
		t.Fatalf("could not evict %q: %+v", key, e.StorageStats())
	}

	e.reclaimUnreferenced()
}

func TestGraphPublicationDiskOnlyAncestor(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replace=%t", replace), func(t *testing.T) {
			dir := t.TempDir()
			e := durableTestEngine(t, dir)
			stopMemoryGovernorForTest(e)
			key := logicalAddress("k")
			durableSet(t, e, "k", "before")
			old := e.index.ContainsInternal(key).Tips()[0]
			durableSet(t, e, "k", "after")
			coldTestKey(t, e, "k")
			base := e.index.ContainsInternal(key).Tips()[0]
			if old == base || e.effectCache.getVertex(old) != nil {
				t.Fatal("expected an evicted predecessor below the published tip")
			}

			// A second branch joins the published graph below its frontier.
			id := Tip{77, 1}
			eff := residentScalarSet("k", "")
			eff.Kind = &pb.Effect_Noop{Noop: &pb.NoopEffect{}}
			eff.Deps = toPbRefs([]Tip{old})
			if err := e.effectCache.Put(id, eff); err != nil {
				t.Fatal(err)
			}
			e.updateIndex(key, nil, id)
			if err := e.SyncStorage(); err != nil {
				t.Fatal(err)
			}
			if replace {
				// Rewrite the published frontier with the same partial residency.
				c, err := e.tier.store.UpdateKey(key, true, func(_ string, tips []Tip, full bool) (*graphstore.Update, error) {
					return &graphstore.Update{Tips: tips, Replace: full, WriteRecords: func(emit func(graphstore.Record) error, shared graphstore.SharedEmitter) error {
						return e.writeGraphRecords(key, tips, tips, full, false, emit, shared)
					}}, nil
				})
				if err != nil {
					t.Fatal(err)
				}
				if err = c.Wait(); err != nil {
					t.Fatal(err)
				}
			}
			if e.effectCache.getVertex(old) != nil {
				t.Fatal("publication readmitted the evicted history")
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := durableTestEngine(t, dir)
			tips := reopened.index.ContainsInternal(key).Tips()
			if len(tips) != 2 || !slices.Contains(tips, base) || !slices.Contains(tips, id) {
				t.Fatalf("restored frontier %v, want %v and %v", tips, base, id)
			}
			if got := durableValue(t, reopened, "k"); got != "after" {
				t.Fatalf("restored %q, want after", got)
			}
		})
	}
}

func TestGraphDurabilityLateFrontierNotification(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	const key = "key"

	addr := logicalAddress(key)
	durableSet(t, e, key, "seed")

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	var paused atomic.Bool

	published, resume := make(chan struct{}), make(chan struct{})

	e.index.SetFrontierObserver(func(k string, ls *leafState, deleted bool) {
		if k == addr && paused.CompareAndSwap(false, true) {
			close(published)
			<-resume
		}

		e.observeStorageFrontier(k, ls, deleted)
	})

	c := e.NewContext()
	if err := c.Emit(scalarSet(key, "first")); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})

	var flushErr error

	go func() {
		defer close(done)

		flushErr = c.Flush()
	}()

	release := sync.OnceFunc(func() { close(resume) })
	defer func() { release(); <-done }()

	select {
	case <-published:
	case <-done:
		t.Fatalf("first flush returned before frontier notification: %v", flushErr)
	}

	first := e.index.ContainsInternal(addr)
	durableSet(t, e, key, "second")

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	current := e.index.ContainsInternal(addr)
	if current == first || e.index.LoadDataInternal(addr).covered.Load() != current {
		t.Fatal("second frontier was not published and covered")
	}

	_, tips, err := e.tier.store.Read(addr)
	if err != nil || !slices.Equal(tips, current.Tips()) {
		t.Fatalf("stored tips %v, want %v, read error %v", tips, current.Tips(), err)
	}

	release()
	<-done

	if flushErr != nil {
		t.Fatal(flushErr)
	}

	if !e.EvictResident(key) {
		t.Fatal("first eviction rejected the checkpoint after late frontier notification")
	}

	e.reclaimUnreferenced()

	if got := durableValue(t, e, key); got != "second" {
		t.Fatalf("hydrated %q, want second", got)
	}
}

func TestGraphDurabilityResidency(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	stopMemoryGovernorForTest(e)

	for n := range 4 {
		durableSet(t, e, "key", fmt.Sprint(n))
		before := e.DiskReads()
		coldTestKey(t, e, "key")

		if e.VertexCount() != 0 {
			t.Fatalf("resident effects after eviction: %d", e.VertexCount())
		}

		if _, ok := e.subscription(logicalAddress("key")); !ok {
			t.Fatal("eviction relinquished subscription")
		}

		if got := durableValue(t, e, "key"); got != fmt.Sprint(n) {
			t.Fatal(got)
		}

		if e.DiskReads() != before+1 {
			t.Fatal("read did not retrieve disk graph")
		}
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	stopMemoryGovernorForTest(e)

	if e.VertexCount() != 0 || e.DiskReads() != 0 {
		t.Fatal("startup decoded retained history")
	}

	if got := durableValue(t, e, "key"); got != "3" {
		t.Fatal(got)
	}

	durableSet(t, e, "key", "after recovery")
	coldTestKey(t, e, "key")

	if got := durableValue(t, e, "key"); got != "after recovery" {
		t.Fatal(got)
	}
}

func TestGraphDurabilityEvictionDuringPendingWrite(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)
	durableSet(t, e, "key", "published")

	for _, commit := range []bool{false, true} {
		c := e.NewContext()
		if err := c.Emit(scalarSet("key", "pending")); err != nil {
			t.Fatal(err)
		}

		// The context owns its pending effect. The published chain remains
		// eligible for eviction before either Flush or Abort.
		coldTestKey(t, e, "key")

		before := e.DiskReads()
		if got := durableValue(t, e, "key"); got != "published" || e.DiskReads() != before+1 {
			t.Fatalf("cold read during pending write returned %q (reads %d -> %d)", got, before, e.DiskReads())
		}

		want := "published"

		if commit {
			if err := c.Flush(); err != nil {
				t.Fatal(err)
			}

			want = "pending"
		} else {
			c.Abort()
		}

		coldTestKey(t, e, "key")

		if got := durableValue(t, e, "key"); got != want {
			t.Fatalf("commit=%t: got %q, want %q", commit, got, want)
		}
	}
}

func TestQueuedCheckpointAfterCoveredEviction(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)
	durableSet(t, e, "key", "covered")

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	// Hold an admitted full build until the governor has released resident history.
	resume := make(chan struct{})

	release := sync.OnceFunc(func() { close(resume) })
	defer release()

	batch, err := e.tier.store.UpdateKey(logicalAddress("key"), true, func(key string, base []Tip, full bool) (*graphstore.Update, error) {
		<-resume

		return e.buildGraph(key, base, full)
	})
	if err != nil {
		t.Fatal(err)
	}

	if !e.EvictResident("key") {
		t.Fatal("covered key was not evicted")
	}

	e.reclaimUnreferenced()
	release()

	if err := batch.Wait(); err != nil {
		t.Fatal(err)
	}

	if got := durableValue(t, e, "key"); got != "covered" {
		t.Fatal(got)
	}
}

func TestCheckpointAfterEvictionDuringFirstWrite(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	stopMemoryGovernorForTest(e)

	c := e.NewContext()
	if err := c.Emit(scalarSet("key", "new")); err != nil {
		t.Fatal(err)
	}
	// Emit has published the subscription, but Flush has not published the value.
	coldTestKey(t, e, "key")

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := durableTestEngine(t, dir)
	if got := durableValue(t, reopened, "key"); got != "new" {
		t.Fatal(got)
	}
}

func TestGraphDurabilityTransactions(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	for _, key := range []string{"a", "b"} {
		durableSet(t, e, key, "old")
		coldTestKey(t, e, key)
	}

	c := e.NewContext()
	c.BeginTx()

	for _, key := range []string{"a", "b"} {
		if err := c.Emit(scalarSet(key, "committed")); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{"a", "b"} {
		coldTestKey(t, e, key)

		if got := durableValue(t, e, key); got != "committed" {
			t.Fatal(key, got)
		}
	}

	c.BeginTx()

	for _, key := range []string{"a", "b"} {
		if err := c.Emit(scalarSet(key, "aborted")); err != nil {
			t.Fatal(err)
		}
	}

	c.Abort()

	for _, key := range []string{"a", "b"} {
		coldTestKey(t, e, key)

		if got := durableValue(t, e, key); got != "committed" {
			t.Fatal(key, got)
		}
	}
}

func TestHydratedKeyAcquiresResidentBind(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)
	c := e.NewContext()
	c.BeginTx()

	for _, key := range []string{"a", "b"} {
		if err := c.Emit(scalarSet(key, "shared")); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	coldTestKey(t, e, "b")

	var (
		id   Tip
		bind *pb.Effect
	)

	e.effectCache.m.Range(func(tip Tip, v *vertex) bool {
		if v.eff.GetTxnBind() == nil {
			return true
		}

		id, bind = tip, v.eff

		return false
	})

	key := logicalAddress("b")
	if bind == nil || e.effectCache.ownsCreation(key, id) {
		t.Fatal("expected bind resident on a with b evicted")
	}

	if err := e.loadColdGraph(key); err != nil {
		t.Fatal(err)
	}

	if !e.effectCache.ownsCreation(key, id) {
		t.Fatal("hydrated key did not acquire the bind")
	}

	coldTestKey(t, e, "a")

	if got, _ := e.effectCache.Get(id); got != bind {
		t.Fatal("evicting the first owner lost the hydrated key's bind")
	}

	if value := durableValue(t, e, "b"); value != "shared" {
		t.Fatalf("read %q after evicting the first owner", value)
	}
}

func TestTransactionRereadsEvictedObservedValue(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)
	durableSet(t, e, "key", "committed")
	reader := e.NewContext()

	reader.BeginTx()
	defer reader.Abort()

	read := func() {
		t.Helper()

		value, _, err := reader.GetSnapshot("key")
		if err != nil || string(value.GetScalar().GetRaw()) != "committed" {
			t.Fatalf("read observed value: %v, %v", value, err)
		}
	}
	read() // Leaves a pending observation and a selected historical view.
	coldTestKey(t, e, "key")
	read()
}

func TestGraphDurabilityHistoryMemory(t *testing.T) {
	for _, large := range []bool{false, true} {
		t.Run(fmt.Sprint(large), func(t *testing.T) {
			e := durableTestEngine(t, t.TempDir())
			stopMemoryGovernorForTest(e)

			count, value := 4096, "v"
			if large {
				count = 16
				value = strings.Repeat("v", 1<<20)
			}

			for i := range count {
				durableSet(t, e, "history", fmt.Sprint(i)+value)
			}

			before := e.MemoryStats()

			var hot runtime.MemStats
			runtime.ReadMemStats(&hot)
			coldTestKey(t, e, "history")
			runtime.GC()

			var cold runtime.MemStats
			runtime.ReadMemStats(&cold)

			if e.VertexCount() != 0 {
				t.Fatalf("%d effect-index entries survived", e.VertexCount())
			}

			after := e.MemoryStats()
			rss, _ := os.ReadFile("/proc/self/statm")
			t.Logf("effects=%d large=%v engine hot=%d cold=%d heap hot=%d cold=%d process statm pages=%s", count, large, before.ResidentBytes, after.ResidentBytes, hot.HeapAlloc, cold.HeapAlloc, strings.TrimSpace(string(rss)))

			if got := durableValue(t, e, "history"); got != fmt.Sprint(count-1)+value {
				t.Fatal("history changed")
			}
		})
	}
}

func TestGraphDurabilityIndependentCompaction(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	stopMemoryGovernorForTest(e)
	c := e.NewContext()
	c.BeginTx()

	for _, key := range []string{"a", "b"} {
		if err := c.Emit(scalarSet(key, "shared")); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	var shared Tip

	e.effectCache.m.Range(func(id Tip, v *vertex) bool {
		if v.eff.GetTxnBind() != nil {
			shared = id
		}

		return true
	})

	if shared == (Tip{}) {
		t.Fatal("no bind")
	}

	for i := range 4 {
		durableSet(t, e, "a", fmt.Sprint(i))

		state, tips, _, err := e.GetSnapshot("a")
		if err != nil {
			t.Fatal(err)
		}

		ctx := e.NewContext()
		if err = ctx.emitStateSnapshot(logicalAddress("a"), state, tips); err != nil {
			t.Fatal(err)
		}

		if err = ctx.Flush(); err != nil {
			t.Fatal(err)
		}

		ctx.Abort()

		if _, _, _, err = e.GetSnapshot("a"); err != nil {
			t.Fatal(err)
		}
	}

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	left, _, err := e.tier.store.Read(logicalAddress("a"))
	if err != nil {
		t.Fatal(err)
	}

	right, _, err := e.tier.store.Read(logicalAddress("b"))
	if err != nil {
		t.Fatal(err)
	}

	contains := func(rs []graphstore.Record) bool {
		for _, r := range rs {
			if r.ID == shared {
				return true
			}
		}

		return false
	}
	if contains(left) || !contains(right) {
		t.Fatalf("independent bind retention: a=%v b=%v", contains(left), contains(right))
	}

	for _, key := range []string{"a", "b"} {
		coldTestKey(t, e, key)
	}

	if durableValue(t, e, "a") != "3" || durableValue(t, e, "b") != "shared" {
		t.Fatal("compaction changed data")
	}

	if err = e.Close(); err != nil {
		t.Fatal(err)
	}

	e, err = OpenEngine(context.Background(), EngineConfig{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	}()

	if e.VertexCount() != 0 {
		t.Fatal("eager recovery")
	}

	if durableValue(t, e, "a") != "3" || durableValue(t, e, "b") != "shared" {
		t.Fatal("recovery changed data")
	}
}

func TestGraphDurabilityConcurrentResidency(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	for k := range 4 {
		durableSet(t, e, fmt.Sprint("key", k), "initial")
	}

	var writers, readers sync.WaitGroup

	done := make(chan struct{})

	// Match the governor's single-consumer reclaim discipline. Sampling alone
	// releases ownership but leaves zero-reference vertices in the pool.
	readers.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
				e.index.EvictDataBatch(4, e.evictGraph)
				e.reclaimUnreferenced()
				time.Sleep(time.Millisecond)
			}
		}
	})

	for k := range 4 {
		writers.Go(func() {
			key := fmt.Sprint("key", k)

			for n := range 40 {
				c := e.NewContext()
				if err := c.Emit(scalarSet(key, fmt.Sprint(n))); err != nil {
					t.Error(err)

					return
				}

				if err := c.Flush(); err != nil {
					t.Error(err)

					return
				}

				if n%10 == 0 {
					state, tips, _, err := e.GetSnapshot(key)
					if err != nil {
						t.Error(err)

						return
					}

					c = e.NewContext()
					if err = c.emitStateSnapshot(logicalAddress(key), state, tips); err != nil {
						t.Error(err)

						return
					}

					if err = c.Flush(); err != nil {
						t.Error(err)

						return
					}

					c.Abort()
				}
			}
		})

		readers.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}

				if _, _, _, err := e.GetSnapshot(fmt.Sprint("key", k)); err != nil {
					t.Error(err)

					return
				}

				e.index.EvictDataBatch(4, e.evictGraph)
				time.Sleep(time.Millisecond)
			}
		})
	}

	writers.Wait()
	close(done)
	readers.Wait()

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	for k := range 4 {
		key := fmt.Sprint("key", k)
		if got := durableValue(t, e, key); got != "39" {
			t.Fatalf("%s=%s", key, got)
		}

		coldTestKey(t, e, key)

		if got := durableValue(t, e, key); got != "39" {
			t.Fatalf("reloaded %s=%s", key, got)
		}
	}
}

func TestGraphDurabilityConflictAbort(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	for _, key := range []string{"a", "b"} {
		durableSet(t, e, key, "before")
		coldTestKey(t, e, key)
	}

	tx := e.NewContext()

	tx.BeginTx()
	defer tx.Abort()

	durableSet(t, e, "a", "concurrent")

	for _, key := range []string{"a", "b"} {
		value, _, err := tx.GetSnapshot(key)
		if err != nil || string(value.GetScalar().GetRaw()) != "before" {
			t.Fatalf("frozen %s=%v: %v", key, value, err)
		}

		if err = tx.Emit(scalarSet(key, "must abort")); err != nil {
			t.Fatal(err)
		}
	}

	if err := tx.Flush(); !errors.Is(err, ErrTxnAborted) {
		t.Fatalf("conflicting transaction: %v", err)
	}

	tx.Abort()

	for key, want := range map[string]string{"a": "concurrent", "b": "before"} {
		coldTestKey(t, e, key)

		if got := durableValue(t, e, key); got != want {
			t.Fatalf("%s=%s, want %s", key, got, want)
		}
	}
}

func TestGraphDurabilityMigrationProofOwnership(t *testing.T) {
	dir := t.TempDir()
	source := newVertexPool()

	member, owner := Tip{1, 1}, Tip{1, 2}
	if err := source.Put(member, residentScalarSet("foreign", "proof")); err != nil {
		t.Fatal(err)
	}

	data, err := source.MarshalEffect(evidenceSnapshot("key", member))
	if err != nil {
		t.Fatal(err)
	}

	legacy, err := durability.Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	if err = legacy.Put(owner, data); err != nil {
		t.Fatal(err)
	}

	if err = legacy.Close(); err != nil {
		t.Fatal(err)
	}

	e := durableTestEngine(t, dir)
	if e.index.Contains("foreign") != nil {
		t.Fatal("migration promoted embedded proof into a durable key")
	}

	if err := e.loadColdGraph(logicalAddress("key")); err != nil {
		t.Fatal(err)
	}

	if _, ok := e.effectCache.Get(member); !ok {
		t.Fatal("migration lost embedded proof")
	}
}

func TestTierMigratesReleasedCompactedSnapshots(t *testing.T) {
	dir := t.TempDir()
	old := legacyTestEngine(t, dir)
	stopMemoryGovernorForTest(old)

	for i := range 6 {
		durableSet(t, old, "legacy", fmt.Sprint(i))
		c := old.NewContext()

		state, tips, _, err := old.GetSnapshot("legacy")
		if err != nil {
			t.Fatal(err)
		}

		if err = c.emitStateSnapshot(logicalAddress("legacy"), state, tips); err != nil {
			t.Fatal(err)
		}

		if err = c.Flush(); err != nil {
			t.Fatal(err)
		}

		durableValue(t, old, "legacy")
		old.reclaimUnreferenced()
	}

	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	old = legacyTestEngine(t, dir)
	if got := durableValue(t, old, "legacy"); got != "5" {
		t.Fatal("released replay", got)
	}

	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	current := durableTestEngine(t, dir)
	if got := durableValue(t, current, "legacy"); got != "5" {
		t.Fatal("migration", got)
	}
}

func TestColdCacheReaderWinsRefCounts(t *testing.T) {
	p := newVertexPool()
	e := &Engine{effectCache: p}
	ls := new(leafState)
	ls.cold.Store(true)

	a, b, c := Tip{1, 1}, Tip{1, 2}, Tip{1, 3}
	for _, id := range []Tip{a, b, c} {
		eff := &pb.Effect{IKey: []byte(logicalAddress("k")), Key: []byte("k")}
		if id == b {
			if err := p.Put(id, eff); err != nil {
				t.Fatal(err)
			}
		} else if err := p.PutSizedCache(id, eff, 0); err != nil {
			t.Fatal(err)
		}
	}

	check := func(ar, br, cr int32) {
		t.Helper()

		for id, want := range map[Tip]int32{a: ar, b: br, c: cr} {
			v := p.getVertex(id)
			if v == nil || v.refs.Load() != want {
				t.Fatalf("tip %v expected %d refs, got %+v", id, want, v)
			}
		}
	}
	publish := func(ids ...Tip) { e.publishSubdag(ls, &dag{topoOrder: ids}, ids) }
	publish(a, b)
	check(1, 2, 0)
	// The governor sampled the old cache before the reader replaced it.
	sampled := ls.subdag.Load()

	publish(b, c)

	if e.releaseResidentSubdag(ls, sampled) {
		t.Fatal("stale eviction succeeded")
	}

	check(0, 2, 1)

	if cs := ls.subdag.Load(); cs == nil || e.cachedDagBytes.Load() != cs.bytes {
		t.Fatal("replacement cache charge")
	}

	if !e.releaseResidentSubdag(ls, ls.subdag.Load()) || e.cachedDagBytes.Load() != 0 {
		t.Fatal("replacement not released cleanly")
	}

	check(0, 1, 0)
	p.drainReclaim()

	if p.EntryCount() != 1 || p.getVertex(b) == nil {
		t.Fatal("incorrect survivors")
	}

	p.decrefChainNode(string(p.getVertex(b).eff.GetIKey()), b)
	p.drainReclaim()

	if p.EntryCount() != 0 {
		t.Fatal("vertex leak")
	}
}

func TestDurableEvictionWaitsForStalledSpill(t *testing.T) {
	dir := t.TempDir()

	e, err := OpenEngine(context.Background(), EngineConfig{DataDir: dir, MemoryLimit: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	stopMemoryGovernorForTest(e)
	durableSet(t, e, "k", "v1")

	if err := e.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	durableSet(t, e, "k", "v2")

	started, gate := make(chan struct{}), make(chan struct{})

	release := sync.OnceFunc(func() { close(gate) })
	defer release()

	signal := sync.OnceFunc(func() { close(started) })
	build := e.tier.builder
	e.tier.builder = func(key string, base []Tip, full bool) (*graphstore.Update, error) {
		signal()
		<-gate

		return build(key, base, full)
	}
	e.evictBudget.Store(1)
	e.drainEvictBudget(1)

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("governor did not request a spill")
	}

	time.Sleep(1100 * time.Millisecond) // Exercise a second sweep beyond the former fallback deadline.
	e.drainEvictBudget(1)

	if got := durableValue(t, e, "k"); got != "v2" {
		t.Fatalf("while spill was stalled, read %q", got)
	}

	release()

	if err := e.tier.store.Sync(); err != nil {
		t.Fatal(err)
	}

	if !e.EvictResident("k") {
		t.Fatal("completed spill did not permit resident eviction")
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	if got := durableValue(t, durableTestEngine(t, dir), "k"); got != "v2" {
		t.Fatalf("after reopening, read %q", got)
	}
}

func TestDurableDeletionRequiresCurrentIntent(t *testing.T) {
	for _, recreate := range []bool{false, true} {
		t.Run(fmt.Sprintf("recreate=%t", recreate), func(t *testing.T) {
			e := durableTestEngine(t, t.TempDir())
			stopMemoryGovernorForTest(e)

			const key = "k"

			addr := logicalAddress(key)
			durableSet(t, e, key, "v1")

			if err := e.SyncStorage(); err != nil {
				t.Fatal(err)
			}

			var notify func()

			e.index.SetFrontierObserver(func(k string, ls *leafState, deleted bool) {
				if deleted {
					notify = func() { e.observeStorageFrontier(k, ls, true) }

					return
				}

				e.observeStorageFrontier(k, ls, false)
			})

			if e.index.DeleteAndSnapshot(key, e.index.Contains(key)) == nil {
				t.Fatal("delete did not remove the frontier")
			}
			// Run an ordinary checkpoint after detachment, before the delete notification arrives.
			c, err := e.tier.store.UpdateKey(e.tier.storageAddress(addr), true, e.tier.builder)
			if err != nil {
				t.Fatal(err)
			}

			if err = c.Wait(); !errors.Is(err, graphstore.ErrIncomplete) {
				t.Fatalf("checkpoint returned %v", err)
			}

			read := func() []Tip {
				t.Helper()

				_, tips, err := e.tier.store.Read(e.tier.storageAddress(addr))
				if err != nil {
					t.Fatal(err)
				}

				return tips
			}
			if len(read()) == 0 {
				t.Fatal("ordinary checkpoint removed the durable graph")
			}

			var want []Tip

			if recreate {
				durableSet(t, e, key, "v2")

				if err := e.SyncStorage(); err != nil {
					t.Fatal(err)
				}

				want = e.index.Contains(key).Tips()
			}

			notify()

			if err := e.tier.store.Sync(); err != nil {
				t.Fatal(err)
			}

			if got := read(); !slices.Equal(got, want) {
				t.Fatalf("after delete notification, stored frontier %v, want %v", got, want)
			}
		})
	}
}

func TestStoredEffectAfterEviction(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	stopMemoryGovernorForTest(e)

	const key = "evicted"
	durableSet(t, e, key, "seed")

	_, tips, _, err := e.GetSnapshot(key)
	if err != nil || len(tips) != 1 {
		t.Fatalf("tips %v, err %v", tips, err)
	}

	pool := e.EffectCache()
	for range 2 {
		coldTestKey(t, e, key)

		if _, ok := pool.Get(tips[0]); ok {
			t.Fatal("evicted tip still resident")
		}

		before := e.DiskReads()

		eff, err := pool.GetStoredInternal(logicalAddress(key), tips[0])
		if err != nil || eff == nil || e.DiskReads() != before+1 {
			t.Fatalf("hydrate after eviction: effect %v, err %v, reads %d", eff, err, e.DiskReads()-before)
		}
	}
}
