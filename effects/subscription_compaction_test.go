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
	"fmt"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func TestCompactionReclaimsCoveredSubscriptions(t *testing.T) {
	for _, unsubscribe := range []bool{false, true} {
		for _, protection := range []string{"none", "partition", "overlay"} {
			for _, metadataFirst := range []bool{false, true} {
				t.Run(fmt.Sprintf("unsubscribe=%t/protection=%s/metadataFirst=%t", unsubscribe, protection, metadataFirst), func(t *testing.T) {
					b := &historyBroadcaster{progress: []HistoryProgress{{Node: 2, Processed: 3}}}

					b.peerIDs = []pb.NodeID{2}
					if protection == "partition" {
						b.progress = nil // Still a member, with no evidence of progress.
					}

					e := newTestEngine(b)
					defer func() { _ = e.Close() }()

					sub, old, cut, concurrent, latest := Tip{42, 1}, Tip{42, 2}, Tip{42, 3}, Tip{42, 4}, Tip{42, 5}

					nodes := map[Tip]*pb.Effect{
						sub: cutEffect(sub), old: cutEffect(old, sub), cut: cutEffect(cut, old),
						concurrent: cutEffect(concurrent), latest: cutEffect(latest, cut, concurrent),
					}
					for _, tip := range []Tip{sub, concurrent} {
						nodes[tip].Kind = &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 7, Unsubscribe: unsubscribe}}
					}

					for _, tip := range []Tip{cut, latest} {
						nodes[tip].Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{Subscribers: map[uint64]bool{2: true}}}}
					}

					if metadataFirst {
						nodes[concurrent].ForkChoiceHash = []byte{0}
					}

					putCutEffects(t, e, nodes)
					e.index.Insert("k", nil, keytrie.NewTipSet(latest))
					e.addPeerSubscriber(logicalAddress("k"), 2)

					var overlay historyOverlay

					if protection == "overlay" {
						e.nextOff.Store(2)

						e.pinHistory(&overlay)
						defer e.unpinHistory(&overlay)
					}

					if err := e.reclaimHistory(logicalAddress("k")); err != nil {
						t.Fatal(err)
					}

					for _, tip := range []Tip{sub, old} {
						if _, present := e.residentEffect(tip); present != (protection != "none") {
							t.Fatalf("covered ancestor %v resident=%t, protection=%s", tip, present, protection)
						}
					}

					for _, tip := range []Tip{cut, concurrent, latest} {
						if _, present := e.residentEffect(tip); !present {
							t.Fatalf("reclaimed retained snapshot or concurrent subscription %v", tip)
						}
					}

					ls := e.index.LoadData("k")
					e.index.DeleteAndSnapshot("k", e.index.Contains("k"))
					e.dropFixtureDAG(logicalAddress("k"), ls)

					for tip := range nodes {
						if _, present := e.residentEffect(tip); present {
							t.Fatalf("removing key left orphaned effect %v", tip)
						}
					}
				})
			}
		}
	}
}

func TestSubscriberDeparturePrunesResidentKeys(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	for _, key := range []string{"hot", "idle"} {
		e.index.Insert(key, nil, keytrie.NewTipSet())
		e.addPeerSubscriber(logicalAddress(key), 2)
	}

	baseline := e.subscriberBytes.Load()

	for peer := pb.NodeID(100); peer < 300; peer++ {
		for _, key := range []string{"hot", "idle"} {
			e.addPeerSubscriber(logicalAddress(key), peer)
		}

		e.DropPeer(peer)
	}

	for _, key := range []string{"hot", "idle"} {
		if got := e.PeerSubscribers(key); !slices.Equal(got, []pb.NodeID{2}) {
			t.Fatalf("%s retained departed subscribers: %v", key, got)
		}
	}

	if got := e.subscriberBytes.Load(); got > 2*baseline {
		t.Fatalf("subscriber storage grew with churn: got %d, limit %d", got, 2*baseline)
	}

	e.DropPeer(2)

	if got := e.subscriberBytes.Load(); got != 0 {
		t.Fatalf("last departure retained %d bytes", got)
	}
}

func TestSubscriptionSnapshotsBoundChurn(t *testing.T) {
	b := &mockBroadcaster{peerIDs: []pb.NodeID{2}}
	// The remaining member is unreachable, but must remain a subscriber.
	e := newTestEngine(b)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k")
	historicalTestWrite(t, e, map[string]string{"k": "value"}, false)
	e.addPeerSubscriber(logicalAddress("k"), 2)

	subscriptions := make([]Tip, 0, 12)

	for round := range 12 {
		peer := pb.NodeID(100 + round)

		c := e.NewContext()
		if err := c.Emit(&pb.Effect{Key: []byte("k"), Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: uint64(peer)}}}); err != nil {
			t.Fatal(err)
		}

		subscriptions = append(subscriptions, c.keys[logicalAddress("k")].lastOffset)
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}

		c.Abort()
		// Simulate old bootstrap state or a late announcement after departure.
		// Snapshot production must prune it even without another DropPeer call.
		for range 16 {
			historicalTestWrite(t, e, map[string]string{"k": "value"}, false)
		}

		compactor := e.NewContext()
		if _, _, err := compactor.GetSnapshot("k"); err != nil {
			t.Fatal(err)
		}

		ck := compactor.keys[logicalAddress("k")]
		if ck == nil {
			t.Fatal("read did not emit a compaction snapshot")
		}

		eff, ok := ck.pendingEffect()
		if !ok || eff.GetSnapshot().GetState() == nil {
			t.Fatal("missing compaction snapshot")
		}

		if got := eff.GetSnapshot().GetState().GetSubscribers(); len(got) != 1 || !got[2] {
			t.Fatalf("snapshot retained churn or dropped unreachable member: %v", got)
		}

		if got := e.PeerSubscribers("k"); !slices.Equal(got, []pb.NodeID{2}) {
			t.Fatalf("resident subscriber set retained churn: %v", got)
		}

		if err := compactor.Flush(); err != nil {
			t.Fatal(err)
		}

		compactor.Abort()
	}

	// Once the last member departs, the existing progress boundary permits
	// reclamation. Two snapshots are retained; only the latest round's sub
	// can remain above the older boundary.
	b.peerIDs = nil

	e.DropPeer(2)
	historicalTestWrite(t, e, map[string]string{"k": "value"}, false)

	if _, _, _, err := e.GetSnapshot("k"); err != nil {
		t.Fatal(err)
	}

	for _, tip := range subscriptions[:len(subscriptions)-1] {
		if _, ok := e.residentEffect(tip); ok {
			t.Fatalf("long-lived key retained covered subscription %v", tip)
		}
	}
}

// A new holder must recover membership from the retained snapshots after the
// subscribe/unsubscribe effects that established it have actually been freed.
func TestSubscriptionBootstrapAfterCompaction(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	sub, unsub, cut, latest := Tip{42, 1}, Tip{42, 2}, Tip{42, 3}, Tip{42, 4}
	nodes := map[Tip]*pb.Effect{
		sub: cutEffect(sub), unsub: cutEffect(unsub, sub),
		cut: cutEffect(cut, unsub), latest: cutEffect(latest, cut),
	}
	nodes[sub].Kind = &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 7}}

	nodes[unsub].Kind = &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 7, Unsubscribe: true}}
	for _, tip := range []Tip{cut, latest} {
		nodes[tip].Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{Subscribers: map[uint64]bool{2: true}}}}
	}

	putCutEffects(t, e, nodes)
	e.index.Insert("k", nil, keytrie.NewTipSet(latest))

	if err := e.reclaimHistory(logicalAddress("k")); err != nil {
		t.Fatal(err)
	}

	for _, tip := range []Tip{sub, unsub} {
		if _, ok := e.residentEffect(tip); ok {
			t.Fatalf("covered membership effect %v remains resident", tip)
		}
	}

	joiner := newTestEngine(&mockBroadcaster{peerIDs: []pb.NodeID{2}})
	defer func() { _ = joiner.Close() }()

	e.VisitAncestry("k", latest, func(tip Tip, eff *pb.Effect, _ bool) bool {
		if eff != nil {
			if err := joiner.putFixture(tip, eff); err != nil {
				t.Fatal(err)
			}
		}

		return true
	})
	joiner.index.Insert("k", nil, keytrie.NewTipSet(latest))
	joiner.seedSubscribersFromDag(logicalAddress("k"))

	if got := joiner.PeerSubscribers("k"); !slices.Equal(got, []pb.NodeID{2}) {
		t.Fatalf("bootstrap lost the live subscriber or resurrected the unsubscribed peer: %v", got)
	}
}

func TestBootstrapMembershipBalance(t *testing.T) {
	for _, membership := range []string{"absent", "listed", "author"} {
		for _, unsubscribeFirst := range []bool{false, true} {
			for _, events := range []string{"", "-", "+-", "++-"} {
				t.Run(fmt.Sprintf("snapshot=%s/unsubFirst=%t/events=%s", membership, unsubscribeFirst, events), func(t *testing.T) {
					e := newTestEngine(nil)
					defer func() { _ = e.Close() }()

					old, cut := Tip{7, 1}, Tip{42, 2}
					if membership == "author" {
						cut[0] = 7 // Membership is implicit in authorship.
					}

					nodes := map[Tip]*pb.Effect{old: cutEffect(old), cut: cutEffect(cut, old)}
					nodes[old].Kind = &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 7}}
					nodes[cut].Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{Subscribers: map[uint64]bool{7: membership == "listed"}}}}
					tips := []Tip{cut}

					for i, event := range events {
						tip := Tip{7, uint64(i + 3)}
						eff := cutEffect(tip)
						unsub := event == '-'

						eff.Kind = &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 7, Unsubscribe: unsub}}
						if unsub == unsubscribeFirst {
							eff.ForkChoiceHash = []byte{0, byte(i)}
						} else {
							eff.ForkChoiceHash = []byte{255, byte(i)}
						}

						nodes[tip] = eff
						tips = append(tips, tip)
					}

					putCutEffects(t, e, nodes)
					e.index.Insert("k", nil, keytrie.NewTipSet(tips...))
					e.seedSubscribersFromDag(logicalAddress("k"))

					want := membership != "absent"

					switch events {
					case "-":
						want = !want
					case "++-":
						want = true
					}

					if got := slices.Contains(e.PeerSubscribers("k"), pb.NodeID(7)); got != want {
						t.Fatalf("subscriber present=%t, want %t", got, want)
					}
				})
			}
		}
	}
}

// The common snapshot records peer 8. Peer 7 joins above it, then leaves.
// Compacting the leave into the right branch must preserve the recovered set.
func TestBootstrapMembershipSharedSnapshotBase(t *testing.T) {
	base, sub, unsub := Tip{10, 1}, Tip{7, 1}, Tip{7, 2}
	data, left, right := Tip{11, 1}, Tip{11, 2}, Tip{12, 2}

	for _, compacted := range []bool{false, true} {
		t.Run(fmt.Sprintf("compacted=%t", compacted), func(t *testing.T) {
			e := newTestEngine(nil)
			defer func() { _ = e.Close() }()

			nodes := map[Tip]*pb.Effect{
				base: cutEffect(base), sub: cutEffect(sub), unsub: cutEffect(unsub),
				data: cutEffect(data, base, sub), left: cutEffect(left, data),
			}
			nodes[base].Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{Subscribers: map[uint64]bool{8: true}}}}
			nodes[sub].Kind = &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 7}}
			nodes[unsub].Kind = &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 7, Unsubscribe: true}}
			nodes[left].Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{Subscribers: map[uint64]bool{7: true, 8: true}}}}

			// A data write on the right keeps left from dominating the data frontier.
			branch := Tip{12, 1}
			nodes[branch] = cutEffect(branch, data, unsub)

			tips := keytrie.NewTipSet(left, branch)
			if compacted {
				nodes[right] = cutEffect(right, branch)
				nodes[right].Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{Subscribers: map[uint64]bool{8: true}}}}
				tips = keytrie.NewTipSet(left, right)
			}

			putCutEffects(t, e, nodes)
			e.index.Insert("k", nil, tips)
			e.seedSubscribersFromDag(logicalAddress("k"))

			got := e.PeerSubscribers("k")
			slices.Sort(got)

			if !slices.Equal(got, []pb.NodeID{8, 10}) {
				t.Fatalf("got %v, want peer 8 and snapshot author 10", got)
			}
		})
	}
}
