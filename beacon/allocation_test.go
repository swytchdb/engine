package beacon

import (
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// Measure the whole unchanged-projection path, including snapshot reads.
func BenchmarkMembershipRefresh(b *testing.B) {
	for _, count := range []int{1, 32, 256} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			e := effects.NewEngine(effects.EngineConfig{})

			b.Cleanup(func() {
				if err := e.Close(); err != nil {
					b.Error(err)
				}
			})

			beacon := New(Config{NodeID: e.NodeID()}, e, nil)
			for i := range count {
				if err := beacon.publishMember(uint64(i+1), NewMember().SetAddr("127.0.0.1:7380")); err != nil {
					b.Fatal(err)
				}
			}

			var err error

			beacon.members, beacon.memberTips, err = beacon.readMembership()
			if err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				if err := beacon.refreshTopology(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkParseMembership(b *testing.B) {
	roster := NewMembership()
	for i := 1; i <= 256; i++ {
		roster.Members().Set(fmt.Sprint(i), fmt.Sprintf("__swytch:member:%d-1", i))
	}

	snapshot := roster.Snapshot()
	member := NewMember().SetAddr("127.0.0.1:7380").Snapshot()
	read := func(uint64, string) (*pb.ReducedEffect, error) { return member, nil }

	b.ReportAllocs()

	for b.Loop() {
		if _, err := resolveMembership(snapshot, nil, 0, read); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseLiteralAddrs(b *testing.B) {
	for _, input := range []string{"127.0.0.1:7380", "127.0.0.1,127.0.0.2,127.0.0.3"} {
		b.Run(input, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				parseLiteralAddrs(input, 7380)
			}
		})
	}
}
