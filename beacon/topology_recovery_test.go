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
	"encoding/binary"
	"errors"
	"maps"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/swytchdb/engine/cluster"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

var errMembershipFetch = errors.New("temporary membership fetch failure")

func TestMembershipWaitsForReferencedRecord(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	const address = "127.0.0.1:7380"

	pm, err := cluster.NewPeerManager(&cluster.ClusterConfig{
		NodeID: e.NodeID(), Nodes: []cluster.NodeConfig{{ID: e.NodeID(), Address: address}},
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	b := New(Config{NodeID: e.NodeID(), AdvertiseAddr: address}, e, pm)
	if err := b.registerSelf(); err != nil {
		t.Fatal(err)
	}

	if err := b.refreshTopology(); err != nil {
		t.Fatal(err)
	}

	// Deliver the two keys in reverse order. A successful read of the
	// roster alone cannot replace the last complete projection.
	id := strconv.FormatUint(uint64(e.NodeID()), 10)
	key := memberPrefix + id + "-next"
	changes := NewMembership()
	changes.Members().Set(id, key)

	if err := b.publish(MembershipKey, changes, nil, false); err != nil {
		t.Fatal(err)
	}

	if err := b.refreshTopology(); err == nil {
		t.Fatal("accepted a roster without its referenced member")
	}

	if got := b.Members(); len(got) != 1 || got[0].Addr != address || got[0].Key == key {
		t.Fatalf("incomplete update changed topology: %v", got)
	}

	// The roster frontier does not change again. Retrying must read the
	// newly available record instead of treating the failed view as cached.
	if err := b.publish(key, NewMember().SetAddr("127.0.0.1:7381"), nil, false); err != nil {
		t.Fatal(err)
	}

	if err := b.refreshTopology(); err != nil {
		t.Fatal(err)
	}

	if got := b.Members(); len(got) != 1 || got[0].Addr != "127.0.0.1:7381" || got[0].Key != key {
		t.Fatalf("retry failed to project the new record: %v", got)
	}
}

func TestPredecessorEvictionFailureReturnsErrorAfterProjection(t *testing.T) {
	e, err := effects.OpenEngine(t.Context(), effects.EngineConfig{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	const address = "127.0.0.1:7380"

	nodes := []cluster.NodeConfig{{ID: e.NodeID(), Address: address}, {ID: 2, Address: address}, {ID: 3, Address: address}}

	// Match the existing roster so projection needs no live peer connections.
	pm, err := cluster.NewPeerManager(&cluster.ClusterConfig{NodeID: e.NodeID(), Nodes: nodes}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	b := New(Config{NodeID: e.NodeID(), AdvertiseAddr: address}, e, pm)
	for _, node := range nodes {
		if err := b.publishMember(uint64(node.ID), NewMember().SetAddr(node.Address)); err != nil {
			t.Fatal(err)
		}
	}

	before := testRoster(t, e)

	// The closed engine rejects writes while cached membership remains readable.
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	if err := b.refreshTopology(); !errors.Is(err, effects.ErrClosed) {
		t.Fatalf("predecessor eviction error was swallowed: %v", err)
	}

	if len(b.members) != len(nodes) {
		t.Fatalf("failed eviction did not project readable membership: %v", b.members)
	}

	for _, node := range nodes {
		if member := b.members[uint64(node.ID)]; member.Addr != node.Address {
			t.Fatalf("expected node %v, got %v", node, member)
		}
	}

	if got := testRoster(t, e); !maps.Equal(got, before) {
		t.Fatalf("failed removals changed membership: %v", got)
	}
}

type membershipFetchFault struct {
	effects.Broadcaster

	available atomic.Bool
	failed    chan struct{}
	wire      []byte
}

func (p *membershipFetchFault) FetchAncestryForKey(_ string, ref *pb.EffectRef, acquired ...effects.Tip) (map[effects.Tip][]byte, error) {
	if !p.available.Load() {
		signal(p.failed)

		return nil, errMembershipFetch
	}

	return map[effects.Tip][]byte{{ref.GetNodeId(), ref.GetOffset()}: p.wire}, nil
}

// A membership tip arrives before its dependency can be fetched, as happens
// when a joining node replaces its temporary connection. No sockets or timing
// race are needed to exercise the failed read and the topology observer.
func membershipWithMissingDependency(t *testing.T) (*Beacon, *membershipFetchFault) {
	t.Helper()

	e := effects.NewEngine(effects.EngineConfig{})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	const address = "127.0.0.1:7380"

	pm, err := cluster.NewPeerManager(&cluster.ClusterConfig{
		NodeID: e.NodeID(), Nodes: []cluster.NodeConfig{{ID: e.NodeID(), Address: address}},
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	b := New(Config{NodeID: e.NodeID(), AdvertiseAddr: address}, e, pm)
	if err := b.registerSelf(); err != nil {
		t.Fatal(err)
	}

	if err := b.refreshTopology(); err != nil {
		t.Fatal(err)
	}

	if len(b.Members()) != 1 {
		t.Fatal("initial self membership missing")
	}

	_, tips, err := e.NewReadOnlyContext().GetSnapshot(MembershipKey)
	if err != nil || len(tips) != 1 {
		t.Fatalf("initial tips=%v error=%v", tips, err)
	}

	// The new record is already available. Deliver the roster update from
	// another engine while withholding its own subscription dependency.
	id := strconv.FormatUint(uint64(e.NodeID()), 10)
	key := memberPrefix + id + "-updated"

	if err := b.publish(key, NewMember().SetAddr("127.0.0.1:7381"), nil, false); err != nil {
		t.Fatal(err)
	}

	sender := effects.NewEngine(effects.EngineConfig{})

	t.Cleanup(func() {
		if err := sender.Close(); err != nil {
			t.Error(err)
		}
	})

	var (
		missing, remote *pb.Effect
		offset          effects.Tip
	)

	sender.SetOnLocalEffect(func(tip effects.Tip, eff *pb.Effect) {
		if eff.GetSubscription() != nil {
			missing = eff
		} else {
			remote, offset = eff, tip
		}
	})

	// The sender has observed the prior roster. Only the receiver lacks
	// the new subscription dependency.
	e.VisitAncestry(MembershipKey, tips[0], func(id effects.Tip, eff *pb.Effect, _ bool) bool {
		effects.Hooks.RunStoreEffects(sender, string(eff.GetIKey()), effects.EffectRecord{Tip: id, Effect: eff})

		return true
	})

	changes := NewMembership()
	changes.Members().Set(id, key)

	if err := New(Config{}, sender, nil).publish(MembershipKey, changes, tips, false); err != nil {
		t.Fatal(err)
	}

	wire, err := effects.MarshalEffect(remote)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := e.HandleRemote(effects.BuildOffsetNotify(sender.NodeID(), offset, remote, wire, t.Context())); err != nil {
		t.Fatal(err)
	}

	missingWire, err := effects.MarshalEffect(missing)
	if err != nil {
		t.Fatal(err)
	}

	fetchWire := binary.LittleEndian.AppendUint32(nil, uint32(len(MembershipKey)))
	fetchWire = append(fetchWire, MembershipKey...)
	fetchWire = append(fetchWire, missingWire...)
	probe := &membershipFetchFault{Broadcaster: pm, failed: make(chan struct{}, 1), wire: fetchWire}
	e.SetBroadcaster(probe)

	// Only topologyLoop's initial read should drive recovery, not a leftover
	// notification from setup or a later test-triggered membership change.
	for len(b.topoRefresh) > 0 {
		<-b.topoRefresh
	}

	return b, probe
}

func TestMembershipIncompleteReadPreservesTopology(t *testing.T) {
	b, probe := membershipWithMissingDependency(t)

	_, _, err := b.engine.NewReadOnlyContext().GetSnapshot(MembershipKey)
	if err == nil || errors.Is(err, errMembershipFetch) || len(probe.failed) == 0 {
		t.Errorf("expected missing membership history, got %v", err)
	}

	if err := b.refreshTopology(); err == nil || errors.Is(err, errMembershipFetch) {
		t.Errorf("expected incomplete membership projection, got %v", err)
	}

	if members := b.Members(); len(members) != 1 || members[0].Addr != b.cfg.AdvertiseAddr {
		t.Fatalf("incomplete read replaced the last valid topology: %v", members)
	}

	probe.available.Store(true)

	if err := b.refreshTopology(); err != nil {
		t.Fatal(err)
	}

	if members := b.Members(); len(members) != 1 || members[0].Addr != "127.0.0.1:7381" {
		t.Fatalf("restored fetch did not recover membership: %v", members)
	}

	// An actual empty roster must still clear topology. Skipping every nil
	// snapshot would hide failures but also ignore legitimate departures.
	if err := b.unregisterSelf(false); err != nil {
		t.Fatal(err)
	}

	if err := b.refreshTopology(); err != nil {
		t.Fatal(err)
	}

	if members := b.Members(); len(members) != 0 {
		t.Fatalf("authoritative empty membership was ignored: %v", members)
	}
}

func TestMembershipProjectionRetriesWithoutAnotherNotification(t *testing.T) {
	b, probe := membershipWithMissingDependency(t)
	b.ctx, b.cancel = context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		b.topologyLoop()
	}()

	t.Cleanup(func() {
		b.cancel()
		<-done
	})

	select {
	case <-probe.failed:
	case <-time.After(time.Second):
		t.Fatal("initial membership read did not attempt the missing dependency")
	}

	probe.available.Store(true)

	deadline := time.Now().Add(2 * time.Second)

	for {
		members := b.Members()
		if len(members) == 1 && members[0].Addr == "127.0.0.1:7381" {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("membership never retried after fetch recovery: %v", members)
		}

		time.Sleep(time.Millisecond)
	}
}

func TestMembershipProjectionCancelsDuringFailure(t *testing.T) {
	b, probe := membershipWithMissingDependency(t)

	b.ctx, b.cancel = context.WithCancel(t.Context())
	defer b.cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)

		b.topologyLoop()
	}()

	select {
	case <-probe.failed:
	case <-time.After(time.Second):
		t.Fatal("initial membership read did not fail")
	}

	b.cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("membership retry did not stop on cancellation")
	}
}
