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
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

func TestSubscriptionReceiptRecoversOnlyItsKey(t *testing.T) {
	e, binds, _ := backfillHistory(1, []string{"a", "b"})
	defer func() { _ = e.Close() }()

	bind, missing, observation := binds[0], Tip{98, 1}, Tip{99, 1}
	e.updateIndex(logicalAddress("a"), nil, bind)
	e.updateIndex(logicalAddress("b"), nil, missing)

	local := &pb.Effect{Key: []byte("a"), Deps: toPbRefs([]Tip{bind}), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}}
	transport := errors.New("other key unavailable")
	localLoads, otherLoads := 0, 0
	e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		switch tip {
		case observation:
			localLoads++

			return wireEffect(local), nil
		case missing:
			otherLoads++

			return nil, transport
		default:
			t.Fatalf("unexpected dependency %v", tip)

			return nil, ErrEffectNotFound
		}
	}}

	arrival := Tip{77, 1}
	eff := &pb.Effect{
		Key: []byte("a"), NodeId: arrival[0], Hlc: sTs(77),
		ForkChoiceHash: ComputeForkChoiceHash(pb.NodeID(arrival[0]), sTs(77)),
		Deps:           toPbRefs([]Tip{observation}),
		Kind:           &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: arrival[0]}},
	}

	data, err := MarshalEffect(eff)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := e.HandleRemote(BuildOffsetNotify(pb.NodeID(arrival[0]), arrival, eff, data, nil)); err != nil {
		t.Fatal(err)
	}

	if localLoads != 1 || otherLoads != 0 {
		t.Fatalf("subscription fetches: own key=%d other key=%d", localLoads, otherLoads)
	}

	requireCutTips(t, e.index.Contains("a").Tips(), []Tip{arrival})
	requireCutTips(t, e.index.Contains("b").Tips(), []Tip{missing})

	if len(e.PeerSubscribers("a")) != 1 || e.PeerSubscribers("a")[0] != pb.NodeID(arrival[0]) {
		t.Fatal("subscription receipt lost membership")
	}

	// Bootstrap/read recovery still needs cross-key evidence for this open
	// competition; receipt of membership must not certify that closure.
	_, complete, err := e.closeIngestedFrontier(logicalAddress("a"), []Tip{arrival})
	if complete || !errors.Is(err, ErrEffectNotFound) || otherLoads == 0 {
		t.Fatalf("open bind bypassed recovery: complete=%t err=%v other loads=%d", complete, err, otherLoads)
	}
}

func TestSubscriptionNackDoesNotExpandBind(t *testing.T) {
	for _, width := range []int{16, 1024} {
		for _, discovery := range []bool{false, true} {
			t.Run(fmt.Sprintf("keys=%d/discovery=%t", width, discovery), func(t *testing.T) {
				e, key, owner := completedClosureFixture(t, width)
				snapshot, _ := e.residentEffect(owner)
				bind := r(snapshot.GetDeps()[0])
				e.updateIndex(key, nil, bind)

				bc := &mockBroadcaster{}
				e.broadcaster = bc

				arrival := Tip{77, 1}
				eff := &pb.Effect{
					Key: []byte(wireKey(key)), NodeId: arrival[0], Hlc: sTs(77),
					ForkChoiceHash: ComputeForkChoiceHash(pb.NodeID(arrival[0]), sTs(77)),
					// An independent announcement leaves the bind on the frontier.
					Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{
						SubscriberNodeId: arrival[0], Discovery: discovery,
					}},
				}

				data, err := MarshalEffect(eff)
				if err != nil {
					t.Fatal(err)
				}

				nacks, err := e.HandleRemote(BuildOffsetNotify(pb.NodeID(arrival[0]), arrival, eff, data, nil))
				if err != nil {
					t.Fatal(err)
				}

				if len(nacks) != 1 {
					t.Fatalf("expected one reply, got %d", len(nacks))
				}

				nack := nacks[0]

				want := []Tip{bind}
				if !discovery {
					want = append(want, arrival)
				}

				requireCutTips(t, appendRefs(nil, nack.GetTips()), want)

				var details []Tip
				for _, detail := range nack.GetTipDetails() {
					details = append(details, r(detail.GetRef()))
				}

				requireCutTips(t, details, want)

				// The wire reply needs one key and its frontier references,
				// regardless of the number of keys in the advertised bind.
				if proto.Size(nack) > len(nack.GetKey())+128 {
					t.Fatalf("subscription reply expanded history: %d bytes", proto.Size(nack))
				}
			})
		}
	}
}

func TestSubscriptionNackReferencesRecoverHistory(t *testing.T) {
	source, binds, _ := backfillHistory(2, []string{"wanted", "other"})
	defer func() { _ = source.Close() }()

	latest := binds[len(binds)-1]
	nack := source.buildSubscriptionNack(logicalAddress("wanted"), toPbRef(Tip{77, 1}), []Tip{latest, {99, 99}})

	data, err := proto.Marshal(nack)
	if err != nil {
		t.Fatal(err)
	}

	reply := &pb.NackNotify{}
	if err := proto.Unmarshal(data, reply); err != nil {
		t.Fatal(err)
	}

	if len(reply.GetTips()) != 1 || len(reply.GetTipDetails()) != 1 {
		t.Fatal("reply advertised a nonresident tip")
	}

	loads := 0

	receiver := newTxnTestEngine(&cutBroadcaster{load: func(tip Tip) ([]byte, error) {
		loads++

		eff, ok := source.residentEffect(tip)
		if !ok {
			return nil, ErrEffectNotFound
		}

		data, err := source.MarshalEffect(eff)
		if err != nil {
			return nil, err
		}

		wire := binary.LittleEndian.AppendUint32(nil, uint32(len(eff.GetKey())))
		wire = append(wire, eff.GetKey()...)

		return append(wire, data...), nil
	}})
	defer func() { _ = receiver.Close() }()

	preSubscribe(receiver, "wanted")

	if err := receiver.HandleNack(reply); err != nil {
		t.Fatal(err)
	}

	requireCutTips(t, receiver.index.Contains("wanted").Tips(), []Tip{latest})

	value, _, _, err := receiver.GetSnapshot("wanted")
	if err != nil || string(value.GetScalar().GetRaw()) != "txn-1" || loads == 0 {
		t.Fatalf("reference-only history: value=%v error=%v loads=%d", value, err, loads)
	}
}

func TestMembershipReceiptPreservesTipsWithoutFetchingHistory(t *testing.T) {
	for _, leave := range []bool{false, true} {
		t.Run(fmt.Sprintf("unsubscribe=%t", leave), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			preSubscribe(e, "k")

			if leave {
				e.addPeerSubscriber(logicalAddress("k"), 77)
			}

			data, prior, arrival := Tip{1, 2}, Tip{1, 1}, Tip{77, 1}
			putCutEffects(t, e, map[Tip]*pb.Effect{data: cutEffect(data, prior)})
			e.updateIndex(logicalAddress("k"), nil, data)

			loads := 0
			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				loads++

				return wireEffect(cutEffect(prior)), nil
			}}
			eff := &pb.Effect{
				Key: []byte("k"), NodeId: 77, Hlc: sTs(77), ForkChoiceHash: ComputeForkChoiceHash(77, sTs(77)),
				Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 77, Unsubscribe: leave}},
			}

			payload, err := MarshalEffect(eff)
			if err != nil {
				t.Fatal(err)
			}

			nacks, err := e.HandleRemote(BuildOffsetNotify(77, arrival, eff, payload, nil))
			if err != nil {
				t.Fatal(err)
			}

			if loads != 0 {
				t.Errorf("membership fetched history %d times", loads)
			}

			requireCutTips(t, e.index.Contains("k").Tips(), []Tip{data, arrival})

			if len(nacks) != 1 {
				t.Fatalf("expected one membership reply, got %v", nacks)
			}

			requireCutTips(t, appendRefs(nil, nacks[0].GetTips()), []Tip{data, arrival})

			if peers := e.PeerSubscribers("k"); (!leave && (len(peers) != 1 || peers[0] != 77)) || (leave && len(peers) != 0) {
				t.Fatalf("unexpected peers %v", peers)
			}
		})
	}
}
