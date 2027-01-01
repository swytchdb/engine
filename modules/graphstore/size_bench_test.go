// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package graphstore

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
)

// Each sample replaces and syncs one incompressible payload, including
// reclamation. Compare with grouped small writes, which amortize these fences.
func BenchmarkPhysicalReplace(b *testing.B) {
	for _, size := range []int{4096, 65536, 400 << 10, 1 << 20, 16 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			s, err := Open(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer func() {
				if err := s.Close(); err != nil {
					b.Error(err)
				}
			}()

			value := make([]byte, size)
			_, _ = rand.New(rand.NewSource(1)).Read(value)

			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				id := ID{42, uint64(i + 1)}

				if _, err = s.Append("large", []Record{{ID: id, Data: value}}); err != nil {
					b.Fatal(err)
				}

				if _, err = s.Publish("large", []ID{id}); err != nil {
					b.Fatal(err)
				}

				if i != 0 {
					if _, err = s.Compact("large", []ID{{42, uint64(i)}}); err != nil {
						b.Fatal(err)
					}
				}

				if err = s.Sync(); err != nil {
					b.Fatal(err)
				}
			}

			b.StopTimer()

			records, tips, err := s.Read("large")
			if err != nil || len(records) != 1 || len(tips) != 1 || tips[0][1] != uint64(b.N) || !bytes.Equal(records[0].Data, value) {
				b.Fatal("verification", err)
			}
		})
	}
}
