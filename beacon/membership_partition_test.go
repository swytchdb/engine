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
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/swytchdb/engine/cluster"
	"github.com/swytchdb/engine/effects"
)

// Only change where the transport dials. Both sides retain the identities,
// subscriptions and member records they learned through normal replication.
type partitionLinks struct {
	*cluster.PeerManager

	cut    *atomic.Bool
	side   map[string]bool
	routes atomic.Pointer[cluster.ClusterConfig]
}

func (p *partitionLinks) UpdateTopology(cfg *cluster.ClusterConfig) {
	p.routes.Store(cfg)
	p.route(cfg)
}

func (p *partitionLinks) route(cfg *cluster.ClusterConfig) {
	if !p.cut.Load() {
		p.PeerManager.UpdateTopology(cfg)

		return
	}

	local := p.side[cfg.Self().Address]
	blocked := *cfg
	blocked.Nodes = slices.Clone(cfg.Nodes)

	for i, peer := range blocked.Nodes {
		if p.side[peer.Address] != local {
			blocked.Nodes[i].Address = "unreachable"
		}
	}

	p.PeerManager.UpdateTopology(&blocked)
}

func TestMembershipJoinDuringPartition(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	var cut atomic.Bool

	side := make(map[string]bool)
	nodes := make([]*Beacon, 4)
	links := make([]*partitionLinks, len(nodes))

	for i := range nodes {
		e, pm := startDiscoveryPeer(t, ctx, effects.NewEngine(effects.EngineConfig{}))
		addr := pm.ListenAddr()
		side[addr] = i == 1 || i == 2
		links[i] = &partitionLinks{PeerManager: pm, cut: &cut, side: side}
		nodes[i] = New(Config{
			NodeID: e.NodeID(), AdvertiseAddr: addr, JoinAddr: links[0].ListenAddr(), Passphrase: t.Name(),
		}, e, links[i])
		// Leave while all peer transports are still serving requests.
		defer func(b *Beacon) {
			if err := b.stop(false); err != nil {
				t.Error(err)
			}
		}(nodes[i])
	}

	a, b, c, z := nodes[0], nodes[1], nodes[2], nodes[3]
	for _, node := range nodes[:3] {
		if err := node.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Members and PeerIDs expose applied routing state. Never read a graph
	// here: the assertion itself must not supply the missing acquisition.
	wait := func(phase string, ready func() bool) {
		t.Helper()

		deadline := time.After(8 * time.Second)

		for !ready() {
			select {
			case <-deadline:
				for _, node := range nodes {
					t.Logf("%d members=%v peers=%v alive=%v", node.cfg.NodeID, node.Members(), node.pm.PeerIDs(), node.pm.HealthTable().AlivePeerIDs())
				}

				t.Fatalf("timed out waiting for %s", phase)
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	converged := func(group []*Beacon) bool {
		for _, node := range group {
			if len(node.Members()) != len(group) || len(node.pm.PeerIDs()) != len(group)-1 || len(node.pm.HealthTable().AlivePeerIDs()) != len(group)-1 {
				return false
			}
		}

		return true
	}

	wait("A,B,C", func() bool { return converged(nodes[:3]) })

	cut.Store(true)

	for _, link := range links[:3] {
		link.route(link.routes.Load())
	}

	wait("A | B,C", func() bool {
		return a.pm.HealthTable().DeclaredDead(b.cfg.NodeID) && a.pm.HealthTable().DeclaredDead(c.cfg.NodeID) &&
			b.pm.HealthTable().DeclaredDead(a.cfg.NodeID) && c.pm.HealthTable().DeclaredDead(a.cfg.NodeID)
	})

	if err := z.Start(ctx); err != nil {
		t.Fatal(err)
	}

	wait("Z,A | B,C", func() bool {
		return len(a.Members()) == 4 && len(z.Members()) == 4 && len(b.Members()) == 3 && len(c.Members()) == 3
	})

	cut.Store(false)

	for _, link := range links {
		link.route(link.routes.Load())
	}

	wait("A,B,C,Z", func() bool { return converged(nodes) })

	for _, node := range nodes {
		for _, peer := range nodes {
			if !slices.ContainsFunc(node.Members(), func(m MemberInfo) bool {
				return m.NodeID == uint64(peer.cfg.NodeID) && m.Addr == peer.cfg.AdvertiseAddr
			}) {
				t.Fatalf("%d missing %d from %v", node.cfg.NodeID, peer.cfg.NodeID, node.Members())
			}
		}
	}
}
