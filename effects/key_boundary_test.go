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
	"github.com/swytchdb/engine/keytrie"
)

func auditEngine(t *testing.T) *Engine {
	t.Helper()

	e := NewEngine(EngineConfig{Modules: TestPermissiveModules()})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	return e
}

func auditAddresses() map[string][2]string {
	return map[string][2]string{
		"logical":  {logicalAddress("main/a"), logicalAddress("main/b")},
		"internal": {keytrie.InternalKey("main", "a"), keytrie.InternalKey("main", "b")},
	}
}

func auditWrite(t *testing.T, e *Engine, key, value string) {
	t.Helper()

	c := e.NewContext()
	if err := c.Emit(addressedValue(key, value)); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
}

func TestBoundaryAuditSubscriptionIdentity(t *testing.T) {
	for name, addresses := range auditAddresses() {
		t.Run(name, func(t *testing.T) {
			e := auditEngine(t)
			if err := e.ensureSubscribedBlocking(addresses[0]); err != nil {
				t.Fatal(err)
			}

			if tips := e.index.ContainsInternal(addresses[0]); tips == nil {
				t.Error("subscription was not indexed under the requested address")
			}

			if _, ok := e.subscription(addresses[1]); ok {
				t.Error("subscribing to A also marks unrelated B subscribed")
			}
		})
	}
}

func TestBoundaryAuditIndependentSubscribers(t *testing.T) {
	for name, addresses := range auditAddresses() {
		t.Run(name, func(t *testing.T) {
			e := auditEngine(t)
			for _, address := range addresses {
				if err := e.ensureSubscribedBlocking(address); err != nil {
					t.Fatal(err)
				}
			}

			e.addPeerSubscriber(addresses[0], 2)
			e.addPeerSubscriber(addresses[1], 3)

			if got := e.PeerSubscribersInternal(addresses[0]); !slices.Equal(got, []pb.NodeID{2}) {
				t.Errorf("A subscribers=%v; want [2]", got)
			}

			e.removePeerSubscriber(addresses[0], 2)

			if got := e.PeerSubscribersInternal(addresses[0]); len(got) != 0 {
				t.Errorf("A subscribers after unsubscribe=%v; want []", got)
			}

			if got := e.PeerSubscribersInternal(addresses[1]); !slices.Equal(got, []pb.NodeID{3}) {
				t.Errorf("B subscribers=%v; want [3]", got)
			}
		})
	}
}

func TestBoundaryAuditTransactionParticipants(t *testing.T) {
	for name, addresses := range auditAddresses() {
		t.Run(name, func(t *testing.T) {
			e := auditEngine(t)
			for _, address := range addresses {
				if err := e.ensureSubscribedBlocking(address); err != nil {
					t.Fatal(err)
				}
			}

			e.SetBroadcaster(&mockBroadcaster{peerIDs: []pb.NodeID{2, 3}})
			e.addPeerSubscriber(addresses[0], 2)
			e.addPeerSubscriber(addresses[1], 3)
			c := e.NewContext()

			c.keys = map[string]*contextKey{addresses[0]: {}}
			if got := c.collectSubscribers(); !slices.Equal(got, []pb.NodeID{2}) {
				t.Fatalf("transaction only touching A coordinates with %v; want [2]", got)
			}
		})
	}
}

func TestBoundaryAuditSnapshotSubscribers(t *testing.T) {
	for name, addresses := range auditAddresses() {
		t.Run(name, func(t *testing.T) {
			e := auditEngine(t)
			for _, address := range addresses {
				if err := e.ensureSubscribedBlocking(address); err != nil {
					t.Fatal(err)
				}
			}

			e.addPeerSubscriber(addresses[0], 2)
			e.addPeerSubscriber(addresses[1], 3)

			got := e.snapshotSubscribers(addresses[0])
			if len(got) != 1 || !got[2] {
				t.Fatalf("A snapshot subscriber set=%v; want only peer 2", got)
			}
		})
	}
}

func TestBoundaryAuditEvidenceOwnership(t *testing.T) {
	for name, addresses := range auditAddresses() {
		t.Run(name, func(t *testing.T) {
			e := auditEngine(t)
			if err := e.ensureSubscribedBlocking(addresses[0]); err != nil {
				t.Fatal(err)
			}

			if e.isServed([]byte(addresses[1])) {
				t.Fatal("unsubscribed B is treated as owned state after subscribing only to A")
			}
		})
	}
}

func TestBoundaryAuditOrdinaryPublicationHistory(t *testing.T) {
	for name, addresses := range auditAddresses() {
		t.Run(name, func(t *testing.T) {
			e := auditEngine(t)
			if err := e.ensureSubscribedBlocking(addresses[0]); err != nil {
				t.Fatal(err)
			}

			b := &graphRecorder{peerIDs: []pb.NodeID{2}}
			e.SetBroadcaster(b)
			e.addPeerSubscriber(addresses[0], 2)
			auditWrite(t, e, addresses[0], "value")

			if len(b.broadcasts) != 1 {
				t.Fatalf("expected one ordinary publication, got %d", len(b.broadcasts))
			}

			if len(b.historySent[2]) != 1 {
				t.Fatalf("published ordinary key but recorded history %v", b.historySent)
			}
		})
	}
}

func TestBoundaryAuditOrdinaryNoopRouting(t *testing.T) {
	for name, addresses := range auditAddresses() {
		t.Run(name, func(t *testing.T) {
			e := auditEngine(t)
			auditWrite(t, e, logicalAddress("main"), "ordinary scalar, not GRAPH")
			observed := e.index.ContainsInternal(logicalAddress("main")).Tips()
			c := e.NewContext()
			// Only legacy records have an unaddressed cross-key dependency.
			records := make(Effects)

			for _, t := range observed {
				e.VisitAncestry("main", t, func(id Tip, eff *pb.Effect, _ bool) bool {
					records[id] = eff

					return true
				})
			}

			supplyRecords(t, e, records)

			if err := c.Emit(addressedValue(addresses[0], "child"), observed); err != nil {
				t.Fatal(err)
			}

			if err := c.Flush(); err != nil {
				t.Fatal(err)
			}

			e.SetBroadcaster(&mockBroadcaster{peerIDs: []pb.NodeID{2}})
			e.addPeerSubscriber(addresses[0], 2)

			c = e.NewContext()
			defer c.Abort()

			if err := c.Emit(&pb.Effect{Key: []byte(wireKey(addresses[0])), IKey: []byte(addresses[0]), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}}); err != nil {
				t.Fatal(err)
			}

			if got := c.collectSubscribers(); !slices.Equal(got, []pb.NodeID{2}) {
				t.Errorf("ordinary observation excludes its actual subscriber: %v", got)
			}
		})
	}
}

func TestBoundaryAuditMVCCAndValidation(t *testing.T) {
	for name, addresses := range auditAddresses() {
		t.Run(name, func(t *testing.T) {
			e := auditEngine(t)
			key := addresses[0]
			auditWrite(t, e, key, "old")
			tx := e.NewContext()
			tx.BeginTx()

			state, _, err := tx.GetSnapshotInternal(key)
			if err != nil || string(state.GetScalar().GetRaw()) != "old" {
				t.Fatalf("initial read %v %v", state, err)
			}

			auditWrite(t, e, key, "new")

			state, _, err = tx.GetSnapshotInternal(key)
			if err != nil || string(state.GetScalar().GetRaw()) != "old" {
				t.Fatalf("unstable snapshot %v %v", state, err)
			}

			if err := tx.Emit(addressedValue(key, "stale write")); err != nil {
				t.Fatal(err)
			}

			if err := tx.Flush(); !errors.Is(err, ErrTxnAborted) {
				t.Fatalf("stale write outcome=%v; want aborted", err)
			}
		})
	}
}

func TestBoundaryAuditCompactionValue(t *testing.T) {
	for name, addresses := range auditAddresses() {
		t.Run(name, func(t *testing.T) {
			e := auditEngine(t)

			key := addresses[0]
			for range 20 {
				auditWrite(t, e, key, "value")
			}

			c := e.NewContext()

			state, _, err := c.GetSnapshotInternal(key)
			if err != nil || string(state.GetScalar().GetRaw()) != "value" {
				t.Fatalf("pre-compaction %v %v", state, err)
			}

			if err := c.Flush(); err != nil {
				t.Fatal(err)
			}

			eff, ok := e.residentEffect(e.index.ContainsInternal(key).Tips()[0])
			if !ok || eff.GetSnapshot().GetState() == nil {
				t.Fatal("compaction did not run")
			}

			state, _, _, err = e.GetSnapshotInternal(key)
			if err != nil || string(state.GetScalar().GetRaw()) != "value" {
				t.Fatalf("post-compaction %v %v", state, err)
			}
		})
	}
}

func TestBoundaryAuditNackWireAlias(t *testing.T) {
	e := auditEngine(t)
	internal := keytrie.InternalKey("main", "a")
	application := logicalAddress(internal)
	bind := &pb.Effect{Key: []byte(internal), IKey: []byte(internal), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte(application)}, {Key: []byte(internal)}}}}}

	tip := Tip{uint64(e.nodeID), 123456}
	if err := e.putFixture(tip, bind); err != nil {
		t.Fatal(err)
	}

	reply := e.buildEnrichedNack(application, toPbRef(tip), nil)
	if got := string(reply.GetKey()); got != application {
		t.Fatalf("NACK for application key resolved to different internal key: got=%x want=%x", got, application)
	}
}

func TestBoundaryAuditConflictIndexIdentity(t *testing.T) {
	e := auditEngine(t)
	internal := keytrie.InternalKey("main", "a")

	application := logicalAddress(internal)
	if conflictIndexAddress(internal) == conflictIndexAddress(application) {
		t.Fatal("conflict indexes alias")
	}

	c := e.NewContext()
	for _, address := range []string{internal, application} {
		if err := e.appendConflictValueInternal(c, conflictIndexAddress(address), []byte(address)); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	for _, address := range []string{internal, application} {
		state, _, _, err := e.GetSnapshotInternal(conflictIndexAddress(address))
		if err != nil || len(state.GetOrderedElements()) != 1 || string(state.GetOrderedElements()[0].GetData().GetRaw()) != address {
			t.Fatalf("conflict index mixed keys: %v %v", state, err)
		}
	}
}

func TestBoundaryAuditBinaryApplicationSubscription(t *testing.T) {
	e := auditEngine(t)
	internal := keytrie.InternalKey("main", "a")

	application := logicalAddress(internal)
	for _, address := range []string{internal, application} {
		if err := e.SubscribeInternal(address); err != nil {
			t.Fatal(err)
		}
	}

	if err := e.UnsubscribeBeforeLeave(internal); err != nil {
		t.Fatal(err)
	}

	if _, ok := e.subscription(internal); ok {
		t.Fatal("internal subscription survived teardown")
	}

	if _, ok := e.subscription(application); !ok {
		t.Fatal("internal teardown removed binary application subscription")
	}
}

type replicationAddressProbe struct {
	mockBroadcaster

	keys []string
	tips []Tip
}

func (b *replicationAddressProbe) FetchAncestryForKey(key string, ref *pb.EffectRef, _ ...Tip) (map[Tip][]byte, error) {
	b.keys = append(b.keys, key)
	b.tips = append(b.tips, r(ref))

	return nil, ErrEffectNotFound
}

func TestReplicationNackUsesSentAddressWithoutResidentOrigin(t *testing.T) {
	internal := keytrie.InternalKey("main", "a")
	for _, key := range []string{internal, logicalAddress(internal)} {
		e := auditEngine(t)
		if err := e.SubscribeInternal(key); err != nil {
			t.Fatal(err)
		}

		b := &replicationAddressProbe{}
		e.SetBroadcaster(b)
		// Both graphs have identical wire keys. The sent effect is absent from the pool.
		origin := Tip{uint64(e.nodeID), 123456}
		other := Tip{7, 42}
		eff := addressedValue(key, "value")

		data, err := MarshalEffect(eff)
		if err != nil {
			t.Fatal(err)
		}

		sent := BuildOffsetNotify(e.nodeID, origin, eff, data, nil)

		reply := &pb.NackNotify{
			Key: []byte(key), Conflicting: toPbRef(origin),
			Tips:       toPbRefs([]Tip{origin, other}),
			TipDetails: []*pb.NackTipDetail{{Ref: toPbRef(origin)}, {Ref: toPbRef(other)}},
		}
		if key != internal {
			wrong := &pb.NackNotify{Key: []byte(internal), Conflicting: toPbRef(origin), Tips: reply.GetTips()}
			if err := e.HandleReplicationNacks(sent, []*pb.NackNotify{wrong}); err == nil {
				t.Fatal("accepted a reply for another address")
			}
		}

		if err := e.HandleReplicationNacks(sent, []*pb.NackNotify{reply}); err != nil {
			t.Fatal(err)
		}

		if !slices.Equal(b.keys, []string{key}) || !slices.Equal(b.tips, []Tip{other}) {
			t.Fatalf("requested %q %v, want only %q %v", b.keys, b.tips, key, other)
		}
	}
}
