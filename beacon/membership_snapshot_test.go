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

package beacon

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/modules/policy"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The only arrival carrying the new member is a snapshot. Checking the
// projection must not read the membership key and accidentally repair it.
func TestMembershipSnapshotUpdatesTopology(t *testing.T) {
	for _, path := range []string{"notify", "backfill"} {
		t.Run(path, func(t *testing.T) {
			testMembershipSnapshotUpdatesTopology(t, path)
		})
	}
}

func testMembershipSnapshotUpdatesTopology(t *testing.T, path string) {
	t.Helper()

	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	port := listener.LocalAddr().(*net.UDPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	address := fmt.Sprintf("127.0.0.1:%d", port)

	rt, err := NewRuntime(t.Context(), RuntimeConfig{
		ClusterPassphrase: t.Name(), ClusterPort: port, AdvertiseAddr: address, JoinAddr: address,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := rt.Stop(); err != nil {
			t.Error(err)
		}
	})

	state, tips, err := rt.Engine.NewReadOnlyContext().GetSnapshot(MembershipKey)
	if err != nil {
		t.Fatal(err)
	}

	const peer = pb.NodeID(42)

	const key = "__swytch:member:42-initial"

	if err := rt.Beacon.publish(key, NewMember().SetAddr("127.0.0.1:1"), nil, false); err != nil {
		t.Fatal(err)
	}

	members, err := MembershipFromSnap(state)
	if err != nil {
		t.Fatal(err)
	}

	members.Members().Set("42", key)

	stamp := timestamppb.Now()

	eff := &pb.Effect{
		Key: []byte(MembershipKey), NodeId: uint64(peer), Hlc: stamp,
		ForkChoiceHash: effects.ComputeForkChoiceHash(peer, stamp),
		Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
			State: members.Snapshot(),
		}},
	}
	for _, tip := range tips {
		eff.Deps = append(eff.Deps, &pb.EffectRef{NodeId: tip[0], Offset: tip[1]})
	}

	wire, err := effects.MarshalEffect(eff)
	if err != nil {
		t.Fatal(err)
	}

	offset := effects.Tip{uint64(peer), 1}
	if path == "backfill" {
		// Model a fetched snapshot already cached before NACK ingestion.
		// Cache presence alone must not update the topology projection.
		effects.Hooks.RunStoreEffects(rt.Engine, keytrie.LogicalAddress(MembershipKey), effects.EffectRecord{Tip: offset, Effect: eff})

		if err := rt.Engine.HandleNack(&pb.NackNotify{
			Key: keytrie.LogicalAddressBytes(eff.GetKey()), TipDetails: []*pb.NackTipDetail{{
				Ref: &pb.EffectRef{NodeId: offset[0], Offset: offset[1]},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	} else {
		if _, err := rt.Engine.HandleRemote(effects.BuildOffsetNotify(peer, offset, eff, wire, context.Background())); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for !slices.Contains(rt.PeerManager.PeerIDs(), peer) {
		if time.Now().After(deadline) {
			t.Fatalf("snapshot arrived but topology stayed stale: members=%v, peers=%v", rt.Beacon.Members(), rt.PeerManager.PeerIDs())
		}

		time.Sleep(time.Millisecond)
	}

	// Membership and policy observers share the index-change hook.
	emitSafetyTest(t, rt.Engine, policy.ClusterSafetyKey, "", "unsafe")
	waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"ordinary": policy.UnsafeMode})
}

func TestMembershipObservationDoesNotCompact(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	const address = "127.0.0.1:7380"

	b := New(Config{NodeID: e.NodeID(), AdvertiseAddr: address}, e, nil)
	for range 20 {
		if err := b.publishMember(uint64(e.NodeID()), NewMember().SetAddr(address)); err != nil {
			t.Fatal(err)
		}
	}

	// The unchanged projection needs no PeerManager. A long uncompacted
	// history still must not make observation emit more membership effects.
	var err error

	b.members, _, err = b.readMembership()
	if err != nil {
		t.Fatal(err)
	}

	var minted atomic.Int32

	e.SetOnLocalEffect(func(_ effects.Tip, _ *pb.Effect) { minted.Add(1) })

	for range 20 {
		if err := b.refreshTopology(); err != nil {
			t.Fatal(err)
		}
	}

	if minted.Load() != 0 {
		t.Fatalf("membership observation emitted %d effects", minted.Load())
	}
}
