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
	"errors"
	"slices"
	"sync"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

type bootstrapReplyBroadcaster struct {
	mockBroadcaster

	started sync.WaitGroup
}

func (b *bootstrapReplyBroadcaster) ReplicateTo(_ *pb.OffsetNotify, _ []byte, peer pb.NodeID) ([]*pb.NackNotify, error) {
	// All requests must start before any completes, exercising independent
	// result slots and ensuring bootstrap still probes peers concurrently.
	b.started.Done()
	b.started.Wait()

	switch peer {
	case 2:
		return nil, nil // ACK without state
	case 3:
		return []*pb.NackNotify{
			{Tips: []*pb.EffectRef{{NodeId: 3, Offset: 10}}},
			{Tips: []*pb.EffectRef{{NodeId: 3, Offset: 11}}},
		}, nil
	default:
		return []*pb.NackNotify{{Tips: []*pb.EffectRef{{NodeId: 4, Offset: 12}}}}, errors.New("unreachable")
	}
}

func TestCollectPeerTipsReportsMissingPeersAndDiscardsFailedReplies(t *testing.T) {
	e := newHorizonTestEngine()
	e.index.Insert("key", nil, keytrie.NewTipSet())

	b := &bootstrapReplyBroadcaster{}
	e.broadcaster = b
	peers := []pb.NodeID{2, 3, 4}

	for range 2 {
		b.started.Add(len(peers))

		tips, missing := e.collectPeerTips(logicalAddress("key"), &pb.OffsetNotify{}, peers, []Tip{{1, 1}})
		if !slices.Equal(missing, []pb.NodeID{4}) || !slices.Equal(tips, []Tip{{1, 1}, {3, 10}, {3, 11}}) {
			t.Fatalf("unexpected replies: missing %v, tips %v", missing, tips)
		}

		if got := e.PeerSubscribers("key"); !slices.Equal(got, []pb.NodeID{3}) {
			t.Fatalf("only successful NACKs establish subscribers: %v", got)
		}
	}
}

// During the WordPress outage the only holder of the sequence was offline.
// The other reachable member cannot speak for that holder.
type sequenceBootstrapPeers struct {
	selectiveBroadcaster

	offline bool
}

func (b *sequenceBootstrapPeers) ReplicateTo(_ *pb.OffsetNotify, _ []byte, peer pb.NodeID) ([]*pb.NackNotify, error) {
	if peer == 7 {
		if b.offline {
			return nil, errors.New("unreachable")
		}

		return []*pb.NackNotify{{Tips: toPbRefs([]Tip{{7, 100}})}}, nil
	}

	if len(b.nackTips) == 0 {
		return nil, nil
	}

	return []*pb.NackNotify{{Tips: b.nackTips}}, nil
}

func TestBootstrapMissingSequenceHolder(t *testing.T) {
	const key = "sequence"

	for _, other := range []string{"empty", "has history"} {
		t.Run(other, func(t *testing.T) {
			tip, data := makeReachableEffect(t, key, 100)
			b := &sequenceBootstrapPeers{offline: true}
			b.peerIDs = []pb.NodeID{7, 8}
			b.allRegionPeersReachable = true
			b.fetchable = map[Tip][]byte{tip: data}

			if other == "has history" {
				older, record := makeReachableEffect(t, key, 90)
				b.fetchable[older] = record
				b.nackTips = toPbRefs([]Tip{older})
			}

			e, err := OpenEngine(t.Context(), EngineConfig{DataDir: t.TempDir(), NodeID: 42, DefaultMode: SafeMode, Broadcaster: b})
			if err != nil {
				t.Fatal(err)
			}

			defer func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			}()

			addr := logicalAddress(key)
			holder := newTestEngine(nil)
			holder.ownFilterAdd(addr)
			filter, version := holder.OwnBloomFilterSnapshot()
			e.CachePeerBloomFilter(7, filter, version)

			if !e.clusterMaybeHasKey(addr) {
				t.Fatal("holder missing from routing information")
			}

			if err := e.ensureSubscribedBlocking(addr); !errors.Is(err, ErrBootstrapIncomplete) {
				t.Fatalf("bootstrap without possible holder: %v", err)
			}

			b.offline = false

			if err := e.ensureSubscribedBlocking(addr); err != nil {
				t.Fatal(err)
			}

			if !slices.Contains(e.index.Contains(key).Tips(), tip) {
				t.Fatal("missing recovered holder's tip")
			}
		})
	}
}
