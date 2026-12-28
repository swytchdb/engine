//go:build linux

package effects

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/swytchdb/engine/modules/graphstore"

	pb "github.com/swytchdb/engine/cluster/proto"
)

type tierWork struct {
	name                string
	size, keys, writers int
	mode                string
}

func BenchmarkTier(b *testing.B) {
	cases := make([]tierWork, 0, 32)
	cases = append(cases,
		tierWork{"small-hot", 48, 1, 1, "write"},
		tierWork{"small-spread", 48, 64, 1, "write"},
		tierWork{"small-disjoint", 48, 64, 8, "write"},
		tierWork{"small-contended", 48, 1, 8, "write"},
		tierWork{"resident-read", 48, 64, 1, "read"},
		tierWork{"cold-read", 48, 64, 1, "cold"},
		tierWork{"active-read", 400 << 10, 16, 4, "active"},
		tierWork{"mixed", 400 << 10, 32, 4, "mixed"},
		tierWork{"compressible", 400 << 10, 16, 4, "compress"},
		tierWork{"reclaim", 400 << 10, 1, 1, "reclaim"},
		tierWork{"paced-reclaim", 400 << 10, 1, 1, "paced"},
		tierWork{"mixed-control", 48, 32, 4, "mixed"},
		tierWork{"resident-400k", 400 << 10, 16, 1, "read"},
		tierWork{"cold-400k", 400 << 10, 16, 1, "cold"},
		tierWork{"cold-16m", 16 << 20, 4, 1, "cold"},
		tierWork{"hydrate-400k", 400 << 10, 16, 1, "hydrate"},
		tierWork{"hydrate-16m", 16 << 20, 4, 1, "hydrate"},
	)

	for _, size := range []int{4 << 10, 64 << 10, 400 << 10, 1 << 20, 16 << 20} {
		for _, shape := range []struct {
			name          string
			keys, workers int
		}{{"hot", 1, 1}, {"spread", 32, 1}, {"parallel", 32, 4}} {
			cases = append(cases, tierWork{fmt.Sprintf("%d-%s", size, shape.name), size, shape.keys, shape.workers, "write"})
		}
	}

	for _, w := range cases {
		for _, mode := range []string{"off", "on"} {
			if (w.mode == "cold" || w.mode == "hydrate") && mode == "off" {
				continue
			}

			b.Run(w.name+"/"+mode, func(b *testing.B) { runTierBench(b, w, mode == "on") })
		}
	}
}

func runTierBench(b *testing.B, w tierWork, on bool) {
	dir := ""
	if on {
		dir = b.TempDir()
	}

	e := durableTestEngine(b, dir)

	cold := w.mode == "cold" || w.mode == "hydrate"
	if cold {
		stopMemoryGovernorForTest(e)
	}

	seed := []byte("seed")
	if (w.mode == "read" || cold) && w.size > 48 {
		seed = make([]byte, w.size)
		_, _ = rand.New(rand.NewSource(19)).Read(seed)
	}

	keys := make([]string, w.keys)
	for i := range keys {
		keys[i] = fmt.Sprint("bench-", i)
		durableSet(b, e, keys[i], string(seed))
		durableValue(b, e, keys[i])
	}

	if err := e.SyncStorage(); err != nil {
		b.Fatal(err)
	}
	// Distinct, seeded incompressible values. Copy into each application effect.
	pool := make([][]byte, min(64, max(8, 64<<20/w.size)))
	random := rand.New(rand.NewSource(2026))

	for i := range pool {
		pool[i] = make([]byte, w.size)
		if w.mode != "compress" {
			_, _ = random.Read(pool[i])
		}
	}

	samples := make([][]time.Duration, w.writers)
	small := make([][]time.Duration, w.writers)

	var (
		unverifiedFences atomic.Int64
		payload          atomic.Int64
		wg               sync.WaitGroup
	)

	reads := e.DiskReads()
	beforeIO := processWrites()

	b.ReportAllocs()
	b.ResetTimer()

	started := time.Now()

	for worker := range w.writers {
		wg.Go(func() {
			for i := worker; i < b.N; i += w.writers {
				key := keys[i%len(keys)]

				if cold {
					b.StopTimer()

					if !e.EvictResident(key) {
						b.Error("cold eviction failed")

						return
					}

					e.reclaimUnreferenced()
					b.StartTimer()
				}

				start := time.Now()
				read := w.mode == "cold" || w.mode == "read" || w.mode == "active" && worker == 0

				tiny := w.mode == "mixed" && worker != 0
				if w.mode == "hydrate" {
					if err := e.loadColdGraph(logicalAddress(key)); err != nil {
						b.Error(err)

						return
					}
				} else if read {
					state, _, _, err := e.GetSnapshot(key)
					if err != nil || !bytes.Equal(state.GetScalar().GetRaw(), seed) {
						b.Error("read", err)

						return
					}
				} else {
					raw := pool[i%len(pool)]
					if tiny {
						raw = raw[:48]
					}

					value := bytes.Clone(raw)
					eff := scalarSet(key, "")
					eff.GetData().Value = &pb.DataEffect_Raw{Raw: value}

					c := e.NewContext()
					if err := c.Emit(eff); err != nil {
						b.Error(err)

						return
					}

					if err := c.Flush(); err != nil {
						b.Error(err)

						return
					}

					if (w.mode == "reclaim" || w.mode == "paced") && i%8 == 7 {
						if w.mode == "paced" && on {
							if err := e.SyncStorage(); err != nil {
								b.Error(err)

								return
							}

							addr := logicalAddress(key)

							ls := e.index.LoadDataInternal(addr)
							if ls == nil || ls.covered.Load() != e.index.ContainsInternal(addr) {
								unverifiedFences.Add(1)
							}
						}

						c = e.NewContext()

						state, tips, _, err := e.GetSnapshot(key)
						if err == nil {
							err = c.emitStateSnapshot(logicalAddress(key), state, tips)
						}

						if err == nil {
							err = c.Flush()
						}

						if err != nil {
							b.Error(err)

							return
						}

						_, _, _, err = e.GetSnapshot(key)
						if err == nil && w.mode == "paced" {
							err = e.SyncStorage()
						}

						if err != nil {
							b.Error(err)

							return
						}
					}

					if on && (w.mode == "mixed" && worker == 0 || w.mode == "active" && !read) {
						if err := e.persistKey(b.Context(), logicalAddress(key)); err != nil {
							b.Error(err)

							return
						}
					}

					payload.Add(int64(len(value)))
				}

				d := time.Since(start)

				samples[worker] = append(samples[worker], d)
				if tiny || w.mode == "active" && read {
					small[worker] = append(small[worker], d)
				}
			}
		})
	}

	wg.Wait()

	foreground := time.Since(started)
	foregroundWrites := processWrites() - beforeIO
	pending := e.StorageStats()
	drain := time.Now()

	if err := e.SyncStorage(); err != nil {
		b.Fatal(err)
	}

	dt := time.Since(drain)

	b.StopTimer()

	if !cold {
		b.ReportMetric(float64(b.N)/foreground.Seconds(), "foreground-ops/s")
	}

	b.ReportMetric(float64(foregroundWrites), "foreground-write-B")
	b.ReportMetric(float64(unverifiedFences.Load()), "unverified-fences")

	writes := processWrites() - beforeIO

	b.ReportMetric(float64(e.DiskReads()-reads), "package-reads")

	if data, err := os.ReadFile("/proc/self/statm"); err == nil {
		fields := strings.Fields(string(data))
		if len(fields) > 1 {
			rss, _ := strconv.ParseInt(fields[1], 10, 64)
			b.ReportMetric(float64(rss*int64(os.Getpagesize())), "rss-B")
		}
	}

	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	b.ReportMetric(float64(mem.HeapAlloc), "heap-B")
	b.ReportMetric(float64(e.MemoryStats().ResidentBytes), "resident-B")
	b.ReportMetric(float64(pending.Pending), "pending")
	b.ReportMetric(float64(pending.PendingBytes), "pending-admission-B")
	b.ReportMetric(float64(dt.Microseconds())/1000, "drain-ms")
	b.ReportMetric(float64(e.StorageStats().Skipped), "skips")
	b.ReportMetric(float64(e.StorageStats().Failed), "failures")
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")

	if n := payload.Load(); n > 0 {
		b.ReportMetric(float64(n)/(1<<20)/b.Elapsed().Seconds(), "MiB/s")
		b.ReportMetric(float64(writes)/float64(n), "proc-write/input")
	}

	for label, groups := range map[string][][]time.Duration{"": samples, "small-": small} {
		var all []time.Duration
		for _, g := range groups {
			all = append(all, g...)
		}

		if len(all) == 0 {
			continue
		}

		slices.Sort(all)

		for _, p := range []int{50, 95, 99} {
			b.ReportMetric(float64(all[(len(all)*p+99)/100-1].Nanoseconds())/1000, fmt.Sprintf("%sp%d-us", label, p))
		}
	}

	if on {
		var space, apparent int64

		err := filepath.Walk(dir, func(_ string, f os.FileInfo, err error) error {
			if err == nil && f.Mode().IsRegular() {
				apparent += f.Size()
				space += f.Sys().(*syscall.Stat_t).Blocks * 512
			}

			return err
		})
		if err != nil {
			b.Fatal(err)
		}

		b.ReportMetric(float64(space), "disk-B")
		b.ReportMetric(float64(apparent), "apparent-B")

		var missing int

		for _, key := range keys {
			addr := logicalAddress(key)
			frontier := e.index.ContainsInternal(addr)

			records, tips, err := e.tier.store.Read(addr)
			if err != nil || len(records) == 0 || !slices.Equal(tips, frontier.Tips()) {
				missing++

				continue
			}
			// Verify coverage from every current frontier through the retained bottom.
			ids := make(map[Tip]bool, len(records))
			for _, r := range records {
				ids[r.ID] = true
			}

			visited := make(map[Tip]bool)
			stack := slices.Clone(tips)
			complete := true

			for len(stack) > 0 {
				id := stack[len(stack)-1]
				stack = stack[:len(stack)-1]

				if visited[id] {
					continue
				}

				visited[id] = true
				if !ids[id] {
					complete = false

					break
				}

				if v := e.effectCache.GetVertex(id); v != nil && !v.Root() {
					for dep := range keyDeps(addr, v.Effect()) {
						stack = append(stack, r(dep))
					}
				}
			}

			if !complete {
				missing++
			}
			// Verify identities and immutable application bytes.
			for _, r := range records {
				if v := e.effectCache.GetVertex(r.ID); v != nil {
					data, err := e.effectCache.MarshalEffect(v.Effect())
					if err != nil || !bytes.Equal(data, r.Data) {
						b.Fatalf("durable effect mismatch %v", r.ID)
					}
				}
			}
		}

		b.ReportMetric(float64(missing), "unverified-keys")
	}
}

func processWrites() int64 {
	b, _ := os.ReadFile("/proc/self/io")
	for line := range strings.SplitSeq(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "write_bytes: "); ok {
			n, _ := strconv.ParseInt(v, 10, 64)

			return n
		}
	}

	return 0
}

func BenchmarkAdaptive(b *testing.B) {
	for _, phase := range []string{"healthy", "degraded", "restored", "failed-healthy", "failed-degraded", "capacity"} {
		b.Run(phase, func(b *testing.B) {
			e, err := OpenEngine(b.Context(), EngineConfig{DataDir: b.TempDir()})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = e.Close() }()

			manualStorageSamples(b, e)

			key := logicalAddress("shared")

			durableSet(b, e, "shared", "seed")
			e.addPeerSubscriber(key, 7)

			peers := policySample{{Node: 7, Reachable: false}}
			if phase == "degraded" || phase == "restored" || phase == "failed-degraded" {
				samplePolicy(e, &peers)

				if err = e.tier.store.Sync(); err != nil {
					b.Fatal(err)
				}
			}

			if phase == "healthy" || phase == "restored" || phase == "failed-healthy" {
				peers[0].Reachable = true
				peers[0].Processed = e.index.ContainsInternal(key).Tips()[0][1]
				samplePolicy(e, &peers)
			}

			if phase == "failed-degraded" || phase == "failed-healthy" {
				if err = e.tier.store.TryUpdate("fault", false, func(string, []Tip, bool) (*graphstore.Update, error) { return nil, errors.New("injected I/O failure") }); err != nil {
					b.Fatal(err)
				}

				if e.tier.store.Sync() == nil {
					b.Fatal("missing injected failure")
				}
			}

			samples := make([]time.Duration, 0, b.N)
			failures := 0
			before := processWrites()

			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				start := time.Now()

				c := e.NewContext()
				if err = c.Emit(scalarSet("shared", "value")); err != nil {
					b.Fatal(err)
				}

				err = c.Flush()
				if phase == "failed-degraded" && errors.Is(err, ErrLocalDurability) {
					failures++
				} else if err != nil {
					b.Fatal(err)
				}

				if phase == "capacity" {
					if err = e.persistKey(b.Context(), key); err != nil {
						b.Fatal(err)
					}

					if !e.EvictResident("shared") {
						b.Fatal("capacity eviction")
					}

					e.reclaimUnreferenced()

					if err = e.loadColdGraph(key); err != nil {
						b.Fatal(err)
					}
				}

				samples = append(samples, time.Since(start))
			}

			stats := e.StorageStats()
			drain := time.Now()

			if err = e.tier.store.Sync(); err != nil && stats.Failed == 0 {
				b.Fatal(err)
			}

			b.StopTimer()
			b.ReportMetric(float64(time.Since(drain).Microseconds())/1000, "drain-ms")
			b.ReportMetric(float64(processWrites()-before), "foreground-write-B")
			b.ReportMetric(float64(failures), "application-errors")
			b.ReportMetric(float64(stats.Failed), "failures")
			b.ReportMetric(float64(stats.Skipped), "skips")
			b.ReportMetric(float64(stats.Pending), "pending")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			slices.Sort(samples)

			for i, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(samples[(len(samples)*p+99)/100-1].Nanoseconds())/1000, []string{"p50-us", "p95-us", "p99-us"}[i])
			}

			if phase == "degraded" || phase == "capacity" {
				_, tips, err := e.tier.store.Read(key)
				if err != nil || !slices.Equal(tips, e.index.ContainsInternal(key).Tips()) {
					b.Fatal("unverified", err)
				}
			}
		})
	}
}

// Keep the background writer active for the entire foreground measurement.
// Fixed equal operation counts let a fast small writer finish before a second
// large synchronous commit, which measures only start-up interference.
func BenchmarkStorageInterference(b *testing.B) {
	for _, size := range []int{48, 400 << 10} {
		for _, action := range []string{"read", "write"} {
			b.Run(fmt.Sprintf("%d/%s", size, action), func(b *testing.B) {
				e := durableTestEngine(b, b.TempDir())
				durableSet(b, e, "foreground", "seed")
				durableSet(b, e, "background", "seed")

				if err := e.SyncStorage(); err != nil {
					b.Fatal(err)
				}

				raw := make([]byte, size)
				_, _ = rand.New(rand.NewSource(67)).Read(raw)
				payload := string(raw)

				var commits atomic.Int64

				ready, stop, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)

				go func() {
					for {
						c := e.NewContext()

						err := c.Emit(scalarSet("background", payload))
						if err == nil {
							err = c.Flush()
						}

						if err == nil {
							err = e.persistKey(b.Context(), logicalAddress("background"))
						}

						if err != nil {
							done <- err

							return
						}

						if commits.Add(1) == 1 {
							close(ready)
						}

						select {
						case <-stop:
							done <- nil

							return
						default:
						}
					}
				}()

				select {
				case err := <-done:
					b.Fatal(err)
				case <-ready:
				}

				samples := make([]time.Duration, b.N)
				b.ReportAllocs()

				base := commits.Load()

				b.ResetTimer()

				for i := range b.N {
					start := time.Now()

					if action == "read" {
						state, _, _, err := e.GetSnapshot("foreground")
						if err != nil || string(state.GetScalar().GetRaw()) != "seed" {
							b.Error("foreground read", err)

							break
						}
					} else {
						c := e.NewContext()
						if err := c.Emit(scalarSet("foreground", "value")); err != nil {
							b.Error(err)

							break
						}

						if err := c.Flush(); err != nil {
							b.Error(err)

							break
						}
					}

					samples[i] = time.Since(start)
				}

				active := commits.Load() - base

				b.StopTimer()
				close(stop)

				if err := <-done; err != nil {
					b.Fatal(err)
				}

				if err := e.SyncStorage(); err != nil {
					b.Fatal(err)
				}

				_, tips, err := e.tier.store.Read(logicalAddress("background"))
				if err != nil || !slices.Equal(tips, e.index.ContainsInternal(logicalAddress("background")).Tips()) {
					b.Fatal("background verification", err)
				}

				stats := e.StorageStats()

				b.ReportMetric(float64(active), "concurrent-commits")
				b.ReportMetric(float64(active*int64(size))/(1<<20)/b.Elapsed().Seconds(), "background-MiB/s")
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
				b.ReportMetric(float64(stats.Skipped), "skips")
				b.ReportMetric(float64(stats.Failed), "failures")
				slices.Sort(samples)

				for i, p := range []int{50, 95, 99} {
					b.ReportMetric(float64(samples[(len(samples)*p+99)/100-1].Nanoseconds())/1000, []string{"p50-us", "p95-us", "p99-us"}[i])
				}
			})
		}
	}
}

// Measure live workspace during eviction separately from throughput: forced
// collections at record boundaries exclude garbage left from previous blocks.
func BenchmarkEvictionLiveHeap(b *testing.B) {
	for _, count := range []int{40, 160, 640, 5243} {
		b.Run(fmt.Sprintf("effects=%d", count), func(b *testing.B) {
			for range b.N {
				e := durableTestEngine(b, b.TempDir())
				stopMemoryGovernorForTest(e)

				data := make([]byte, 400<<10)
				_, _ = rand.New(rand.NewSource(1)).Read(data)

				value := string(data)
				for range count {
					durableSet(b, e, "large", value)
				}

				live := func() int64 {
					runtime.GC()

					var mem runtime.MemStats
					runtime.ReadMemStats(&mem)

					return int64(mem.HeapAlloc)
				}
				baseline := live()
				peak := baseline
				records := 0

				e.tier.builder = func(key string, base []Tip, full bool) (*graphstore.Update, error) {
					u, err := e.buildGraph(key, base, full)
					if err != nil || u == nil {
						return u, err
					}

					write := u.WriteRecords
					u.WriteRecords = func(emit func(graphstore.Record) error, shared graphstore.SharedEmitter) error {
						return write(func(r graphstore.Record) error {
							if len(r.Data) >= len(data) {
								records++
							}

							if records%10 == 0 {
								peak = max(peak, live())
							}

							return emit(r)
						}, shared)
					}

					return u, nil
				}
				if e.EvictResident("large") {
					b.Fatal("unexpected coverage before eviction")
				}

				if err := e.tier.store.Sync(); err != nil {
					b.Fatal(err)
				}

				if records != count || !e.EvictResident("large") {
					b.Fatalf("eviction, processed %d of %d", records, count)
				}

				b.ReportMetric(float64(peak-baseline)/(1<<20), "sampled-live-MiB")
				b.ReportMetric(float64(count*len(data))/(1<<20), "history-MiB")
				e.reclaimUnreferenced()

				if got := durableValue(b, e, "large"); got != value {
					b.Fatal("hydration returned wrong value")
				}

				if err := e.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
