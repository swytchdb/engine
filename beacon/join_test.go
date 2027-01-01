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
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/swytchdb/engine/cluster"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func TestStartWaitsForMembershipReadRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, probe := membershipWithMissingDependency(t)
		defer b.Stop()

		done := make(chan error, 1)
		go func() { done <- b.Start(t.Context()) }()

		<-probe.failed
		synctest.Wait()

		select {
		case err := <-done:
			t.Fatalf("Start returned before membership recovered: %v", err)
		default:
		}

		probe.available.Store(true)

		if err := <-done; err != nil {
			t.Fatal(err)
		}

		if members := b.Members(); len(members) != 1 || members[0].Addr != "127.0.0.1:7381" {
			t.Fatalf("Start returned without projecting recovered membership: %v", members)
		}
	})
}

func TestStartMembershipReadRetryExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, probe := membershipWithMissingDependency(t)
		defer b.Stop()

		start := time.Now()

		err := b.Start(t.Context())
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errMembershipFetch) || len(probe.failed) == 0 {
			t.Fatalf("expected retry deadline after missing membership history, got %v", err)
		}

		if elapsed := time.Since(start); elapsed != 30*time.Second {
			t.Fatalf("retry budget elapsed after %v, want 30s", elapsed)
		}

		if b.selfRegistered || b.ctx.Err() == nil {
			t.Fatal("failed Start did not roll back registration and cancel background work")
		}
	})
}

func TestStartMembershipReadRetryCancels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, probe := membershipWithMissingDependency(t)
		defer b.Stop()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		done := make(chan error, 1)
		go func() { done <- b.Start(ctx) }()

		<-probe.failed
		synctest.Wait()
		cancel()

		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation, got %v", err)
		}

		if b.selfRegistered {
			t.Fatal("cancelled Start did not roll back registration")
		}
	})
}

type delayedMembershipFetch struct {
	effects.Broadcaster
}

func (p delayedMembershipFetch) FetchAncestryForKey(key string, ref *pb.EffectRef, acquired ...effects.Tip) (map[effects.Tip][]byte, error) {
	time.Sleep(31 * time.Second)

	return p.Broadcaster.FetchAncestryForKey(key, ref, acquired...)
}

func TestStartRejectsMembershipReadAfterDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, probe := membershipWithMissingDependency(t)
		defer b.Stop()

		probe.available.Store(true)
		b.engine.SetBroadcaster(delayedMembershipFetch{Broadcaster: probe})

		if err := b.Start(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected deadline despite successful late fetch, got %v", err)
		}

		if members := b.Members(); len(members) != 1 || members[0].Addr != b.cfg.AdvertiseAddr {
			t.Fatalf("late read changed topology after deadline: %v", members)
		}

		if b.selfRegistered {
			t.Fatal("timed out Start did not roll back registration")
		}
	})
}

func TestJoinExchangesCachedMembershipAndAttemptsDiscoveredPeers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	start := func(dataDir string) (*effects.Engine, *cluster.PeerManager) {
		t.Helper()

		e, err := effects.OpenEngine(ctx, effects.EngineConfig{DataDir: dataDir})
		if err != nil {
			t.Fatal(err)
		}

		t.Cleanup(func() {
			if err := e.Close(); err != nil {
				t.Error(err)
			}
		})

		pm, err := cluster.NewPeerManager(&cluster.ClusterConfig{
			NodeID: e.NodeID(), TLSPassphrase: t.Name(),
			Nodes: []cluster.NodeConfig{{ID: e.NodeID(), Address: "127.0.0.1:0"}},
		}, cluster.NewEngineEffectHandler(e), cluster.NewEngineLogReader(e))
		if err != nil {
			t.Fatal(err)
		}

		t.Cleanup(pm.Stop)

		e.SetBroadcaster(pm)

		if err := pm.Start(ctx); err != nil {
			t.Fatal(err)
		}

		if err := e.Subscribe(MembershipKey); err != nil {
			t.Fatal(err)
		}

		return e, pm
	}

	// The joiner disconnects first. The durable seed must retain enough
	// history to close without fetching dependencies from the departed node.
	seed, seedPeers := start(t.TempDir())
	reader, readerPeers := start("")

	// Give the reader an old roster containing the seed. This is already
	// enough to satisfy the old count-based gate, but says nothing about
	// whether a fresh exchange has been attempted.
	seed.SetOnLocalEffect(func(tip effects.Tip, eff *pb.Effect) {
		wire, err := effects.MarshalEffect(eff)
		if err != nil {
			t.Fatal(err)
		}

		if _, err := reader.HandleRemote(effects.BuildOffsetNotify(seed.NodeID(), tip, eff, wire, ctx)); err != nil {
			t.Fatal(err)
		}
	})

	seedBeacon := New(Config{NodeID: seed.NodeID(), AdvertiseAddr: seedPeers.ListenAddr()}, seed, seedPeers)
	if err := seedBeacon.registerSelf(); err != nil {
		t.Fatal(err)
	}

	seed.SetOnLocalEffect(nil)

	// The seed learns a member after that cached view. Its address fails
	// dialing immediately; join must attempt it, not require it to be online.
	if err := seedBeacon.publishMember(300, NewMember().SetAddr("invalid-address")); err != nil {
		t.Fatal(err)
	}

	b := New(Config{NodeID: reader.NodeID(), AdvertiseAddr: readerPeers.ListenAddr(), Passphrase: t.Name()}, reader, readerPeers)

	b.expectedPeers = 1
	if err := b.registerSelf(); err != nil {
		t.Fatal(err)
	}

	readerPeers.UpdateTopology(&cluster.ClusterConfig{
		NodeID: reader.NodeID(), TLSPassphrase: t.Name(),
		Nodes: []cluster.NodeConfig{
			{ID: reader.NodeID(), Address: readerPeers.ListenAddr()},
			{ID: seed.NodeID(), Address: seedPeers.ListenAddr()},
		},
	})

	if err := b.joinMembership(ctx); err != nil {
		t.Fatal(err)
	}

	if len(b.Members()) != 3 || !slices.Contains(readerPeers.PeerIDs(), pb.NodeID(300)) {
		t.Fatalf("join used stale cached membership: members=%v peers=%v", b.Members(), readerPeers.PeerIDs())
	}

	// The exchange is bidirectional: the seed must receive our registration
	// before join returns, even though registration's normal broadcast is async.
	if roster := testRoster(t, seed); len(roster) != 3 {
		t.Fatalf("seed did not learn joining member: %v", roster)
	}

	// The seed still has only the joiner's inbound connection. It needs the
	// member record to learn the address at which it can dial back.
	members, _, err := seedBeacon.readMembership()
	if err != nil {
		t.Fatal(err)
	}

	if got := members[uint64(reader.NodeID())].Addr; got != readerPeers.ListenAddr() {
		t.Fatalf("seed learned joiner address %q, want %q", got, readerPeers.ListenAddr())
	}
}
