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

package cluster

import (
	"encoding/binary"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"google.golang.org/protobuf/proto"
)

// The proof's ordinary ancestry is deliberately unavailable. Neither peer
// streaming nor cloud transport may try to reconstruct that foreign key.
func TestSnapshotEvidencePeerAndCloudTransport(t *testing.T) {
	source := ancestryTestEngine(t)
	member, owner := effects.Tip{42, 1}, effects.Tip{42, 2}
	ref := func(t effects.Tip) *pb.EffectRef { return &pb.EffectRef{NodeId: t[0], Offset: t[1]} }

	proof := &pb.Effect{Key: []byte("foreign"), IKey: []byte(keytrie.LogicalAddress("foreign")), Deps: []*pb.EffectRef{{NodeId: 99, Offset: 99}}, Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}}

	data, err := effects.MarshalEffect(proof)
	if err != nil {
		t.Fatal(err)
	}

	snapshot := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("k")), Key: []byte("k"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{Evidence: &pb.BindEvidence{Deps: []*pb.EffectRef{ref(member)}}}}}

	snapshot.EvidencePackage = []*pb.EvidenceRecord{{Ref: ref(member), EffectData: data}}
	if err := source.InstallCloudTips("k", []effects.Tip{owner}, []effects.CloudEffect{{Tip: owner, Eff: snapshot}}); err != nil {
		t.Fatal(err)
	}

	verify := func(t *testing.T, data []byte) {
		t.Helper()

		keyLen := int(binary.LittleEndian.Uint32(data))

		wire := &pb.Effect{}
		if err := effects.UnmarshalEffect(data[4+keyLen:], wire); err != nil {
			t.Fatal(err)
		}

		if len(wire.GetEvidencePackage()) != 1 {
			t.Fatal("proof omitted from wire package")
		}

		target := ancestryTestEngine(t)
		if err := target.InstallCloudTips("k", []effects.Tip{owner}, []effects.CloudEffect{{Tip: owner, Eff: wire}}); err != nil {
			t.Fatal(err)
		}

		stored := target.GetEffect(keytrie.LogicalAddress("k"), member)

		ok := stored != nil
		if !ok || !proto.Equal(stored, proof) {
			t.Fatal("proof payload changed in transit")
		}
	}
	reader := NewEngineLogReader(source)

	t.Run("fetch", func(t *testing.T) {
		data, err := reader.ReadEffectForKey(keytrie.LogicalAddress("k"), ref(owner))
		if err != nil {
			t.Fatal(err)
		}

		verify(t, data)
	})
	t.Run("ancestry", func(t *testing.T) {
		count := 0

		err := reader.ReadFrontier(keytrie.LogicalAddress("k"), []effects.Tip{owner}, nil, func(record *pb.AncestryResponse) error {
			count++

			verify(t, record.GetEffectData())

			return nil
		})
		if err != nil || count != 1 {
			t.Fatalf("stream walked proof ancestry: count=%d error=%v", count, err)
		}
	})
}
