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
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

func TestVerdictSubscriberSetWirePresence(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  *pb.SubscriberSet
	}{
		{name: "legacy"},
		{name: "empty", set: &pb.SubscriberSet{}},
		{name: "outstanding", set: &pb.SubscriberSet{NodeIds: []uint64{9, 11}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, original := range []proto.Message{
				&pb.TransactionalBindEffect{Subscribers: tc.set},
				&pb.SnapshotEffect{OutstandingSubscribers: tc.set},
			} {
				data, err := proto.Marshal(original)
				if err != nil {
					t.Fatal(err)
				}

				decoded := original.ProtoReflect().New().Interface()
				if err := proto.Unmarshal(data, decoded); err != nil {
					t.Fatal(err)
				}

				if !proto.Equal(original, decoded) {
					t.Fatalf("subscriber presence changed: %v -> %v", original, decoded)
				}
			}
		})
	}
}

func TestCompletedVerdictSkipsProofValidation(t *testing.T) {
	e := newTestEngine(nil)

	for _, tc := range []struct {
		name    string
		set     *pb.SubscriberSet
		settled bool
	}{
		{name: "legacy"},
		{name: "outstanding", set: &pb.SubscriberSet{NodeIds: []uint64{9}}},
		{name: "complete", set: &pb.SubscriberSet{}, settled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// No owner or proof vertex exists: any validation attempt must fail.
			eff := bindEvidenceSnapshot("k", &pb.BindEvidence{Binds: toPbRefs([]Tip{{9, 1}})})
			eff.GetSnapshot().TxnVerdicts = map[string]pb.Verdict{"won": pb.Verdict_WON, "lost": pb.Verdict_LOST}
			eff.GetSnapshot().OutstandingSubscribers = tc.set

			verdicts, err := e.proofVerdicts(Tip{9, 2}, eff)
			if !tc.settled {
				if !errors.Is(err, ErrEffectNotFound) {
					t.Fatalf("missing evidence was not validated: %v", err)
				}

				return
			}

			if err != nil || !verdicts["won"].settled || !verdicts["lost"].settled ||
				verdicts["won"].verdict != pb.Verdict_WON || verdicts["lost"].verdict != pb.Verdict_LOST {
				t.Fatalf("completed outcomes = %v, error = %v", verdicts, err)
			}
		})
	}
}

func TestCompletedVerdictsSkipCompetitors(t *testing.T) {
	f := newCrossKeyHistory(t, false)

	for _, settled := range []bool{false, true} {
		verdicts := verdictMap{
			"shared":     {verdict: pb.Verdict_WON, proven: true, settled: settled},
			"competitor": {verdict: pb.Verdict_WON, proven: true, settled: settled},
		}

		losers, choiceErr := f.engine.losersOnKey(logicalAddress("el-0"), nil, verdicts)
		if choiceErr != nil {
			t.Fatal(choiceErr)
		}

		if settled && len(losers) != 0 {
			t.Fatalf("completed outcomes reopened competition: %v", losers)
		}

		if !settled {
			if _, lost := losers["competitor"]; !lost {
				t.Fatal("legacy outcomes skipped competition")
			}
		}
	}
}

func TestFlushTxFreezesSubscribersBeforePublication(t *testing.T) {
	bc := &mockBroadcaster{peerIDs: []pb.NodeID{99, 100}, allRegionPeersReachable: true}
	e := newTxnTestEngine(bc)
	preSubscribe(e, "k")

	seed := e.NewContext()
	if err := seed.Emit(scalarSet("k", "initial")); err != nil {
		t.Fatal(err)
	}

	if err := seed.Flush(); err != nil {
		t.Fatal(err)
	}

	e.addPeerSubscriber(logicalAddress("k"), 99)

	var bind *pb.TransactionalBindEffect

	e.OnLocalEffect = func(_ Tip, eff *pb.Effect) {
		if eff.GetTxnBind() != nil {
			bind = eff.GetTxnBind()
			// A later subscriber must not change the already published set.
			e.addPeerSubscriber(logicalAddress("k"), 100)
		}
	}
	c := e.NewContext()
	c.BeginTx()

	if err := c.Emit(scalarSet("k", "value")); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(bind.GetSubscribers().GetNodeIds(), []uint64{99}) || !slices.Equal(bc.replicateToPeers, []pb.NodeID{99}) {
		t.Fatalf("bind subscribers=%v, replicated=%v", bind.GetSubscribers(), bc.replicateToPeers)
	}

	snapshot, err := e.getEffect(logicalAddress("k"), e.index.Contains("k").Tips()[0])
	if err != nil {
		t.Fatal(err)
	}

	if snapshot.GetSnapshot().GetOutstandingSubscribers() == nil || len(snapshot.GetSnapshot().GetOutstandingSubscribers().GetNodeIds()) != 0 {
		t.Fatalf("processed response did not clear outstanding subscribers: %v", snapshot)
	}
}

func TestCompetitionOutstandingIncludesOtherBindParticipants(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)

	refs := make([]*pb.TransactionalBindEffect, 0, 3)
	refs = append(refs, []*pb.TransactionalBindEffect{
		{OriginatorNodeId: 1, Subscribers: &pb.SubscriberSet{NodeIds: []uint64{9}}},
		{OriginatorNodeId: 9, Subscribers: &pb.SubscriberSet{NodeIds: []uint64{1, 11}}},
		{OriginatorNodeId: 12, Subscribers: &pb.SubscriberSet{NodeIds: []uint64{9}}},
	}...)

	got := e.competitionOutstanding(refs, map[uint64]bool{1: true, 9: true})
	if !slices.Equal(got.GetNodeIds(), []uint64{11, 12}) {
		t.Fatalf("uncontacted competitor subscriber and origin = %v, want [11 12]", got)
	}

	got = e.competitionOutstanding(refs, map[uint64]bool{1: true, 9: true, 11: true, 12: true})
	if got == nil || len(got.GetNodeIds()) != 0 {
		t.Fatalf("completed competition = %v, want explicit empty set", got)
	}

	legacy := &pb.TransactionalBindEffect{}

	refs = append(refs, legacy)
	if e.competitionOutstanding(refs, map[uint64]bool{1: true, 9: true, 11: true, 12: true}) != nil {
		t.Fatal("legacy membership became an explicitly empty set")
	}
}

func TestVerdictWithoutGeneratedEvidence(t *testing.T) {
	for _, clustered := range []bool{false, true} {
		t.Run(map[bool]string{false: "standalone", true: "cluster"}[clustered], func(t *testing.T) {
			e := newTxnTestEngine(nil)
			defer func() { _ = e.Close() }()

			if clustered {
				e.broadcaster = &mockBroadcaster{}
			}

			for range 2 {
				c := e.NewContext()
				c.BeginTx()

				txn := c.txnID
				if err := c.Emit(scalarSet("k", "value")); err != nil {
					t.Fatal(err)
				}

				if err := c.Flush(); err != nil {
					t.Fatal(err)
				}

				tip := e.index.Contains("k").Tips()[0]

				eff, err := e.getEffect(logicalAddress("k"), tip)
				if err != nil {
					t.Fatal(err)
				}

				snap := eff.GetSnapshot()
				if snap.GetEvidence() != nil {
					t.Fatal("new verdict generated historical evidence")
				}

				if snap.GetOutstandingSubscribers() == nil || len(snap.GetOutstandingSubscribers().GetNodeIds()) != 0 {
					t.Fatal("omitting evidence lost competition closure")
				}

				wire, err := e.MarshalEffect(eff)
				if err != nil {
					t.Fatal(err)
				}

				decoded := &pb.Effect{}
				if err := UnmarshalEffect(wire, decoded); err != nil {
					t.Fatal(err)
				}

				if len(decoded.GetEvidencePackage()) != 0 {
					t.Fatal("unexpected wire evidence package")
				}

				verdicts := make(verdictMap)
				if err := e.harvestProofVerdicts(tip, decoded, verdicts); err != nil || !verdicts[txn].settled {
					t.Fatalf("verdict cannot be read: %v, %v", verdicts, err)
				}

				value, _, _, err := e.GetSnapshot("k")
				if err != nil || string(value.GetScalar().GetRaw()) != "value" {
					t.Fatalf("value=%v, err=%v", value, err)
				}
			}
		})
	}
}

func TestVerdictOutstandingWithoutPredecessorEvidence(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)

	bind := &pb.TransactionalBindEffect{OriginatorNodeId: 1, Subscribers: &pb.SubscriberSet{NodeIds: []uint64{2}}}
	for _, tc := range []struct {
		name  string
		prior *pb.SubscriberSet
		want  *pb.SubscriberSet
	}{
		{"closed", &pb.SubscriberSet{}, &pb.SubscriberSet{}},
		{"outstanding", &pb.SubscriberSet{NodeIds: []uint64{2, 3}}, &pb.SubscriberSet{NodeIds: []uint64{3}}},
		{"legacy", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := log.putEffect(&pb.Effect{Key: []byte("k"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
				TxnVerdicts: map[string]pb.Verdict{"old": pb.Verdict_LOST}, OutstandingSubscribers: tc.prior,
			}}})

			got := e.verdictOutstanding(bind, nil, map[Tip]*pb.SubscriberSet{source: tc.prior}, map[uint64]bool{1: true, 2: true})
			if (got == nil) != (tc.want == nil) || !slices.Equal(got.GetNodeIds(), tc.want.GetNodeIds()) {
				t.Fatalf("outstanding=%v, want %v", got, tc.want)
			}
		})
	}
}
