package graphstore

import (
	"bytes"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
)

// BenchmarkSQLiteCommit isolates the actual SQLite driver, schema, pragmas and
// filesystem. Pre-encode blocks and omit engine, admission, and compression CPU.
// Each iteration represents a round of logical writes ending in durable commits.
func BenchmarkSQLiteCommit(b *testing.B) {
	for _, c := range []struct{ keys, writes, files int }{
		{1, 1, 64}, {1, 64, 64}, {1, 1024, 64}, {64, 64, 64}, {64, 1024, 64}, {64, 2048, 64}, {64, 1024, 4}, {64, 2048, 4}, {64, 1024, 1},
	} {
		keys, writes := c.keys, c.writes
		b.Run(fmt.Sprintf("keys=%d/writes=%d/containers=%d", keys, writes, c.files), func(b *testing.B) {
			s, err := open(b.TempDir(), c.files)
			if err != nil {
				b.Fatal(err)
			}

			b.Cleanup(func() {
				if err := s.Close(); err != nil {
					b.Error(err)
				}
			})

			type item struct {
				key   []byte
				block []byte
			}

			groups := make(map[*shard][]item)

			for k := range keys {
				key := fmt.Sprintf("bench-%d", k)

				records := make([]Record, writes/keys)
				for n := range records {
					records[n] = Record{ID{1, uint64(n + 1)}, bytes.Repeat([]byte(key), 16)}
				}

				block, err := encode(records)
				if err != nil {
					b.Fatal(err)
				}

				sh := &s.shards[xxhash.Sum64String(key)%uint64(c.files)]
				groups[sh] = append(groups[sh], item{[]byte(key), block})
			}

			frontier := encodeTips([]ID{{1, 1}})
			samples := make([]time.Duration, b.N)
			b.ResetTimer()

			for n := range b.N {
				start := time.Now()

				var wg sync.WaitGroup
				for sh, items := range groups {
					wg.Add(1)
					go func() {
						defer wg.Done()

						tx, err := sh.db.Begin()
						if err != nil {
							b.Error(err)

							return
						}

						for _, it := range items {
							_, err = tx.Exec("INSERT INTO deltas VALUES(?,?,?,?)", it.key, 1, n, it.block)
							if err == nil {
								_, err = tx.Exec("INSERT INTO graphs VALUES(?,?,?,?) ON CONFLICT(key) DO UPDATE SET next=excluded.next,frontier=excluded.frontier", it.key, 1, n+1, frontier)
							}

							if err != nil {
								_ = tx.Rollback()

								b.Error(err)

								return
							}
						}

						if err = tx.Commit(); err != nil {
							b.Error(err)
						}
					}()
				}

				wg.Wait()

				samples[n] = time.Since(start)
			}

			b.StopTimer()
			slices.Sort(samples)
			b.ReportMetric(float64(b.N*writes)/b.Elapsed().Seconds(), "writes/s")
			b.ReportMetric(float64(samples[(len(samples)-1)/2].Microseconds())/1000, "round-p50-ms")
			b.ReportMetric(float64(samples[(len(samples)-1)*99/100].Microseconds())/1000, "round-p99-ms")
			b.ReportMetric(float64(len(groups)), "files/round")

			for sh, items := range groups {
				for _, it := range items {
					m, err := sh.manifest(string(it.key))
					if err != nil || m.next != int64(b.N) {
						b.Fatal(m, err)
					}
				}
			}
		})
	}
}
