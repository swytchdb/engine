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

func (b *bootstrapReplyBroadcaster) SubscribeAncestry(key string, _ *pb.OffsetNotify, peer pb.NodeID, _ bool, _ func(Tip) bool, _ func(Tip, []byte, bool) error) (*pb.NackNotify, error) {
	// All requests must start before any completes, exercising independent
	// result slots and ensuring bootstrap still probes peers concurrently.
	b.started.Done()
	b.started.Wait()

	switch peer {
	case 2:
		return &pb.NackNotify{Key: []byte(key), NotSubscribed: true}, nil
	case 3:
		return &pb.NackNotify{Key: []byte(key), Tips: toPbRefs([]Tip{{3, 10}, {3, 11}})}, nil
	default:
		return &pb.NackNotify{Key: []byte(key), Tips: toPbRefs([]Tip{{4, 12}})}, errors.New("unreachable")
	}
}

func TestCollectSubscriptionReportsMissingPeersAndDiscardsFailedReplies(t *testing.T) {
	e := newHorizonTestEngine()
	e.index.Insert("key", nil, keytrie.NewTipSet())

	key := logicalAddress("key")

	for _, tip := range []Tip{{3, 10}, {3, 11}, {4, 12}} {
		if err := e.effectCache.Put(tip, residentScalarSet("key", "value")); err != nil {
			t.Fatal(err)
		}
	}

	b := &bootstrapReplyBroadcaster{}
	e.broadcaster = b
	peers := []pb.NodeID{2, 3, 4}

	for range 2 {
		b.started.Add(len(peers))

		round := subscriptionRound{discovery: &bootstrapCollector{causal: make(chan struct{})}, history: subscriptionHistory{key: key}}
		e.collectSubscription(key, &pb.OffsetNotify{}, peers, &round)
		e.effectCache.ReleaseEvidence(round.history.pins)

		if !slices.Equal(round.missing, []pb.NodeID{4}) || len(round.checked) != 2 || !round.checked[Tip{3, 10}] || !round.checked[Tip{3, 11}] {
			t.Fatalf("unexpected replies: missing %v, checked %v", round.missing, round.checked)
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

func (b *sequenceBootstrapPeers) SubscribeAncestry(key string, _ *pb.OffsetNotify, peer pb.NodeID, _ bool, _ func(Tip) bool, _ func(Tip, []byte, bool) error) (*pb.NackNotify, error) {
	if peer == 7 {
		if b.offline {
			return nil, errors.New("unreachable")
		}

		return &pb.NackNotify{Key: []byte(key), Tips: toPbRefs([]Tip{{7, 100}})}, nil
	}

	return &pb.NackNotify{Key: []byte(key), NotSubscribed: len(b.nackTips) == 0, Tips: b.nackTips}, nil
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

			e, err := OpenEngine(t.Context(), EngineConfig{DataDir: t.TempDir(), NodeID: 42, Broadcaster: b})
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

func TestSubscriptionHistoryAndEnrollment(t *testing.T) {
	key, tip := logicalAddress("k"), Tip{7, 1}
	for _, tc := range []struct {
		name      string
		history   bool
		missing   []pb.NodeID
		wantErr   error
		wantRetry []Tip
	}{
		{"complete", true, nil, nil, nil},
		{"missing enrollment", true, []pb.NodeID{8}, ErrBootstrapIncomplete, nil},
		{"missing history", false, nil, ErrBootstrapIncomplete, []Tip{tip}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(restoreStorageHooks)

			e := newEngineBase()
			preSubscribe(e, "k")

			var requests int

			Hooks.GetEffect.Add(1, func(engine *Engine, address string, id Tip, current *pb.Effect) *pb.Effect {
				if engine != e || address != key || id != tip {
					t.Fatalf("unexpected request %p %q %v", engine, address, id)
				}

				requests++

				if tc.history {
					return residentCutEffect(id)
				}

				return current
			})

			round := subscriptionRound{missing: tc.missing, history: subscriptionHistory{key: key}}
			defer func() { e.effectCache.ReleaseEvidence(round.history.pins) }()

			installed := round.install(e, key, []Tip{tip})

			retry, err := round.finish(e, key)
			if requests != 1 || installed != tc.history || !errors.Is(err, tc.wantErr) || !slices.Equal(retry, tc.wantRetry) {
				t.Fatalf("requests=%d installed=%t retry=%v err=%v", requests, installed, retry, err)
			}
		})
	}
}
