/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

package effects

import (
	"bytes"
	"fmt"
	"runtime"
	"sync"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

func BenchmarkProtoMemoryChurn(b *testing.B) {
	for _, resident := range []int{1024, 65536, 262144} {
		b.Run(fmt.Sprint(resident), func(b *testing.B) {
			p := &Engine{}

			for i := range resident {
				tip := Tip{1, uint64(i + 1)}
				if err := p.putFixture(tip, residentScalarSet("k", "value")); err != nil {
					b.Fatal(err)
				}
			}

			b.ReportAllocs()

			next := uint64(resident) + 1
			for b.Loop() {
				if err := p.putFixture(Tip{1, next}, residentScalarSet("k", "replacement")); err != nil {
					b.Fatal(err)
				}

				p.detach(logicalAddress("k"), Tip{1, next - uint64(resident)})

				next++
			}
		})
	}
}

func TestMemoryProtobufSharedSnapshotBuffer(t *testing.T) {
	p := &Engine{}
	baseline := p.vertexBytes.Load()
	value := make([]byte, 1<<20)
	data := &pb.DataEffect{Value: &pb.DataEffect_Raw{Raw: value}}
	write := &pb.Effect{IKey: []byte(logicalAddress("")), Kind: &pb.Effect_Data{Data: data}}
	snapshot := &pb.Effect{IKey: []byte(logicalAddress("")), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
		State: &pb.ReducedEffect{Scalar: cloneData(data)},
	}}}

	if err := p.putFixture(Tip{1, 1}, write); err != nil {
		t.Fatal(err)
	}

	first := p.vertexBytes.Load()
	if first-baseline < int64(cap(value)) {
		t.Fatal("wire length hid resident buffer capacity")
	}

	if err := p.putFixture(Tip{1, 2}, snapshot); err != nil {
		t.Fatal(err)
	}

	shared := p.vertexBytes.Load()
	if shared-first < int64(cap(value)) {
		t.Fatal("snapshot did not charge the shared value independently")
	}

	p.detach(logicalAddress(""), Tip{1, 1})

	if p.vertexBytes.Load()-baseline < int64(cap(value)) {
		t.Fatal("first release changed the snapshot's charge")
	}

	// Equal content with independent allocations must still be charged twice.
	independent := proto.Clone(snapshot).(*pb.Effect)

	beforeCopy := p.vertexBytes.Load()
	if err := p.putFixture(Tip{1, 3}, independent); err != nil {
		t.Fatal(err)
	}

	if p.vertexBytes.Load()-beforeCopy < int64(cap(value)) {
		t.Fatal("distinct equal buffers were deduplicated")
	}

	p.detach(logicalAddress(""), Tip{1, 2})
	p.detach(logicalAddress(""), Tip{1, 3})

	if p.vertexBytes.Load() != baseline {
		t.Fatalf("last release left a charge: %d", p.vertexBytes.Load()-baseline)
	}

	if !bytes.Equal(snapshot.GetSnapshot().GetState().GetScalar().GetRaw(), value) {
		t.Fatal("reclamation invalidated the reader's snapshot")
	}

	runtime.KeepAlive(snapshot)
}

func TestMemoryProtobufCapacityAndUnknownFields(t *testing.T) {
	p := &Engine{}
	baseline := p.vertexBytes.Load()
	buffer := make([]byte, 1, 1<<20)
	eff := &pb.Effect{IKey: []byte(logicalAddress("")), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Value: &pb.DataEffect_Raw{Raw: buffer}}}}
	eff.ProtoReflect().SetUnknown([]byte{0xa0, 6, 1})

	if err := p.putFixture(Tip{1, 1}, eff); err != nil {
		t.Fatal(err)
	}

	if p.vertexBytes.Load()-baseline < int64(cap(buffer)) {
		t.Fatal("only charged slice length")
	}

	p.detach(logicalAddress(""), Tip{1, 1})

	if p.vertexBytes.Load() != baseline {
		t.Fatal("vertex charge remained after reclamation")
	}
}

func TestMemoryConcurrentDuplicatePut(t *testing.T) {
	p := newEngineBase()
	defer closeTestEngine(t, p)

	baseline := p.vertexBytes.Load()
	eff := residentScalarSet("key", "value")

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 100 {
				if err := p.putFixture(Tip{1, 1}, eff); err != nil {
					t.Error(err)
				}
			}
		})
	}

	wg.Wait()
	p.detach(logicalAddress("key"), Tip{1, 1})

	if p.vertexBytes.Load() != baseline {
		t.Fatalf("duplicate publication leaked accounting: %d", p.vertexBytes.Load()-baseline)
	}
}
