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
	"bytes"
	"errors"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func init() {
	effects.Hooks.FilterSubscribers.Add(1, func(engine *effects.Engine, k string, peers []NodeId) []NodeId {
		if k == keytrie.LogicalAddress("test/excluded-targets") {
			return nil
		}

		return peers
	})
}

func TestExcludedTargetsNeverTransmitted(t *testing.T) {
	e := ancestryTestEngine(t)

	ht := NewPeerHealthTable(ClockConfig{})
	transport := notificationTransportFunc(func(peer NodeId, _ []byte) (int, error) {
		t.Errorf("sent to %v", peer)

		return 0, nil
	})
	r := NewReplicator(1, "eu", ht, transport, NewEngineEffectHandler(e), time.Second)
	r.AddPeer(2, "eu")
	r.AddPeer(3, "us")
	ht.GetOrCreate(2).alive.Store(true)
	ht.GetOrCreate(2).symmetric.Store(true)

	n := &pb.OffsetNotify{Key: []byte("test/excluded-targets")}
	if err := r.Replicate(n).Wait(); !errors.Is(err, ErrNoPeers) {
		t.Fatal(err)
	}

	if _, err := r.ReplicateTo(n, 2); !errors.Is(err, effects.ErrAuthorityDropped) {
		t.Fatal(err)
	}
}

func TestExcludedSenderReceivesNotSubscribed(t *testing.T) {
	e := ancestryTestEngine(t)

	var reply []byte

	transport := notificationTransportFunc(func(peer NodeId, packet []byte) (int, error) {
		if peer != 2 {
			t.Fatalf("reply sent to %d", peer)
		}

		reply = packet

		return len(packet), nil
	})
	r := NewReplicator(1, "eu", NewPeerHealthTable(ClockConfig{}), transport, NewEngineEffectHandler(e), time.Second)
	key := keytrie.LogicalAddress("test/excluded-targets")
	origin := &pb.EffectRef{NodeId: 2, Offset: 10}
	r.HandleNotify(2, 7, &pb.OffsetNotify{Key: []byte(keytrie.WireKey(key)), Origin: origin}, nil)

	want := MarshalNotifyNACKPacket(1, 7, []*pb.NackNotify{{Key: []byte(key), Conflicting: origin, NotSubscribed: true}})
	if !bytes.Equal(reply, want) || e.HasSubscriptionInternal(key) {
		t.Fatal("excluded sender did not see an absent key")
	}
}
