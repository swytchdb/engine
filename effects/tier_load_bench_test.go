//go:build linux

package effects

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// Use 128 independent application writers and at most 128 waiting requests.
// Schedule by wall time even during overload, counting rejected offers.
func BenchmarkProtectedLoad(b *testing.B) {
	for _, keys := range []int{1, 64} {
		for _, rate := range []int{10000, 50000, 100000} {
			b.Run(fmt.Sprintf("keys=%d/rate=%d", keys, rate), func(b *testing.B) {
				e := durableTestEngine(b, b.TempDir())
				stopMemoryGovernorForTest(e)

				names := make([]string, keys)
				for i := range names {
					names[i] = fmt.Sprintf("load-%d", i)
					durableSet(b, e, names[i], "seed")
					e.addPeerSubscriber(logicalAddress(names[i]), 7)
				}

				peers := policySample{{HistoryProgress: HistoryProgress{Node: 7}}}
				samplePolicy(e, &peers)

				if err := e.SyncStorage(); err != nil {
					b.Fatal(err)
				}

				if e.StorageStats().ProtectedKeys != int64(keys) {
					b.Fatal("missing protection")
				}

				type offer struct {
					key       string
					scheduled time.Time
				}

				queue := make(chan offer, 128)

				var wg sync.WaitGroup

				type result struct {
					ok       []time.Duration
					failures int
				}

				workers := make([]result, 128)
				for i := range workers {
					wg.Go(func() {
						for req := range queue {
							c := e.NewContext()

							err := c.Emit(scalarSet(req.key, "value"))
							if err == nil {
								err = c.Flush()
							}

							if err != nil {
								workers[i].failures++

								continue
							}

							workers[i].ok = append(workers[i].ok, time.Since(req.scheduled))
						}
					})
				}

				b.ResetTimer()

				start := time.Now()
				offered := rate * b.N
				rejected := 0

				for i := 0; i < offered; {
					now := time.Now()

					due := min(offered, int(now.Sub(start).Nanoseconds()*int64(rate)/1e9)+1)
					for ; i < due; i++ {
						req := offer{names[i%keys], start.Add(time.Duration(int64(i) * 1e9 / int64(rate)))}
						select {
						case queue <- req:
						default:
							rejected++
						}
					}

					if i < offered {
						time.Sleep(time.Until(start.Add(time.Duration(int64(i) * 1e9 / int64(rate)))))
					}
				}

				close(queue)
				wg.Wait()

				if err := e.tier.store.Sync(); err != nil {
					b.Fatal(err)
				}

				elapsed := time.Since(start)

				b.StopTimer()

				var samples []time.Duration

				failures := 0

				for _, r := range workers {
					samples = append(samples, r.ok...)
					failures += r.failures
				}

				if len(samples)+failures+rejected != offered {
					b.Fatal("unaccounted requests")
				}

				for _, name := range names {
					key := logicalAddress(name)

					_, tips, err := e.tier.store.Read(key)
					if err != nil || !slices.Equal(tips, e.index.ContainsInternal(key).Tips()) {
						b.Fatal("durable frontier", key, err)
					}
				}

				slices.Sort(samples)
				b.ReportMetric(float64(len(samples))/elapsed.Seconds(), "completed/s")
				b.ReportMetric(float64(rejected), "rejected")
				b.ReportMetric(float64(failures), "write-errors")
				b.ReportMetric(float64(e.StorageStats().Skipped), "skips")

				if len(samples) > 0 {
					b.ReportMetric(float64(samples[(len(samples)*99+99)/100-1].Microseconds())/1000, "p99-ms")
				}
			})
		}
	}
}
