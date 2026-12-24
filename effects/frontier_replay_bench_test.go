// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Each growth iteration admits a whole graph. Replay iterations redeliver
// one old record after setup. Count all pool traffic and the change in
// charged vertex and admission bytes, including work outside expansion.
func BenchmarkFrontierPublication(b *testing.B) {
	for _, shape := range []string{"chain", "fork", "replay"} {
		for _, depth := range []int{64, 1024, 4096} {
			b.Run(fmt.Sprintf("%s/%d", shape, depth), func(b *testing.B) {
				key := logicalAddress("k")

				var hits, expansions, arrivals, retained int64

				deliver := func(e *Engine, tip Tip) {
					op := newClosureOperation(e, make(map[Tip]error))
					op.observe = func(_ Tip, ref *pb.EffectRef) {
						if ref == nil {
							expansions++
						}
					}
					_, _, err := op.publish(key, []Tip{tip}, true)
					op.release()

					if err != nil {
						b.Fatal(err)
					}

					arrivals++
				}
				build := func() *Engine {
					e := newSnapshotEngine(nil)
					preSubscribe(e, "k")

					for i := 1; i <= depth; i++ {
						tip := Tip{7, uint64(i)}

						var deps []Tip

						if i > 1 {
							parent := i - 1
							if shape == "fork" && i > 2 {
								parent--
							}

							deps = []Tip{{7, uint64(parent)}}
						}

						if err := e.effectCache.PutSizedCache(tip, residentCutEffect(tip, deps...), 0); err != nil {
							b.Fatal(err)
						}

						deliver(e, tip)
					}

					return e
				}

				b.ReportAllocs()

				if shape == "replay" {
					e := build()
					defer closeTestEngine(b, e)

					before, misses, _ := e.effectCache.Stats()
					start := e.effectCache.vertexBytes.Load()
					// Exclude chain construction from replay measurements.
					arrivals, expansions = 0, 0

					b.ResetTimer()

					for b.Loop() {
						deliver(e, Tip{7, 1})
					}

					after, missed, _ := e.effectCache.Stats()
					hits = int64(after - before + missed - misses)
					retained = e.effectCache.vertexBytes.Load() - start
				} else {
					for b.Loop() {
						e := build()
						count, missed, _ := e.effectCache.Stats()
						hits += int64(count + missed)

						retained += e.effectCache.vertexBytes.Load()
						if err := e.Close(); err != nil {
							b.Fatal(err)
						}
					}
				}

				b.ReportMetric(float64(hits)/float64(arrivals), "lookups/arrival")
				b.ReportMetric(float64(expansions)/float64(arrivals), "expanded/arrival")
				b.ReportMetric(float64(retained)/float64(arrivals), "retained-B/arrival")
			})
		}
	}
}
