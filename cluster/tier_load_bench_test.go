package cluster

import (
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func BenchmarkReplicatedWriters(b *testing.B) {
	for _, mode := range []string{"off", "on"} {
		b.Run(mode, func(b *testing.B) {
			engines, _, _ := replicatedTierPair(b, mode, effects.SafeMode)

			const writers = 64

			keys := make([]string, writers)
			for i := range keys {
				keys[i] = fmt.Sprintf("writer-%d", i)
				for _, e := range engines {
					if err := e.Subscribe(keys[i]); err != nil {
						b.Fatal(err)
					}
				}
			}

			var wg sync.WaitGroup

			samples := make([]time.Duration, b.N)
			b.ResetTimer()

			for i, key := range keys {
				wg.Go(func() {
					for j := i; j < b.N; j += writers {
						start := time.Now()
						c := engines[0].NewContext()

						eff := &pb.Effect{Key: []byte(key), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_SCALAR, Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_Raw{Raw: []byte(strconv.Itoa(j))}}}}
						if err := c.Emit(eff); err != nil {
							b.Error(err)

							return
						}

						if err := c.Flush(); err != nil {
							b.Error(err)

							return
						}

						samples[j] = time.Since(start)
					}
				})
			}

			wg.Wait()
			b.StopTimer()

			for i, key := range keys {
				if i >= b.N {
					break
				}

				want := strconv.Itoa(i + ((b.N-1-i)/writers)*writers)

				state, _, _, err := engines[1].GetSnapshot(key)
				if err != nil || string(state.GetScalar().GetRaw()) != want {
					b.Fatalf("remote key %s: expected %s, got %s (%v)", key, want, state.GetScalar().GetRaw(), err)
				}
			}

			slices.Sort(samples)
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			b.ReportMetric(float64(samples[(b.N*99+99)/100-1].Microseconds())/1000, "p99-ms")
		})
	}
}
