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
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/swytchdb/engine/cluster"
	"github.com/swytchdb/engine/effects"
)

// MemberInfo is the local, materialized view of an immutable Member at Key.
type MemberInfo struct {
	NodeID       uint64
	Key          string
	Addr         string
	Capabilities []string
	Location     []string
}

// Members returns a copy of the last complete projection without doing I/O.
func (b *Beacon) Members() []MemberInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()

	out := make([]MemberInfo, 0, len(b.members))
	for _, member := range b.members {
		member.Capabilities = slices.Clone(member.Capabilities)
		member.Location = slices.Clone(member.Location)
		out = append(out, member)
	}

	return out
}

// topologyLoop projects membership at startup and after index changes.
// Reads run outside the synchronous engine callback to avoid reentering the
// index. Missing self-membership must not cause re-registration: writing back
// to compensate for a stale read can create a re-registration storm.
func (b *Beacon) topologyLoop() {
	// Initial projection: don't wait for the first signal, or the topology
	// stays pinned to the DNS-synthetic view until something writes the key.
	backoff := 100 * time.Millisecond

	for b.ctx.Err() == nil {
		if err := b.refreshTopology(); err != nil {
			// A transport handover can briefly make membership ancestry
			// unavailable. Retain the last topology and retry even if no new
			// tip arrives: duplicate notifications don't change the index.
			slog.Debug("beacon: membership projection failed; retrying", "error", err, "backoff", backoff)
			timer := time.NewTimer(backoff)

			select {
			case <-b.ctx.Done():
				timer.Stop()

				return
			case <-b.topoRefresh:
				timer.Stop()
			case <-timer.C:
			}

			backoff = min(2*backoff, 3*time.Second)

			continue
		}

		backoff = 100 * time.Millisecond

		select {
		case <-b.ctx.Done():
			return
		case <-b.topoRefresh:
		}
	}
}

// NotifyMembershipChanged signals that the membership key changed. Non-blocking
// and coalescing: a pending signal already means "re-read on the next
// iteration", so extras collapse into it. Safe to call from inside an engine
// callback — it never reenters the engine.
func (b *Beacon) NotifyMembershipChanged() {
	signal(b.topoRefresh)
}

// signal coalesces work without blocking synchronous engine or cloud callbacks.
func signal(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// readMembership resolves one observed roster without ever holding the
// projection lock during a member read. Observation must not compact the
// roster, which would retrigger this observer on every subscribed peer.
func (b *Beacon) readMembership() (map[uint64]MemberInfo, []effects.Tip, error) {
	b.mu.RLock()
	previous, previousTips := b.members, b.memberTips
	b.mu.RUnlock()

	ctx := b.engine.NewReadOnlyContext()
	// Member records are immutable. If the roster has the same frontier
	// as the last complete projection, its references still resolve identically.
	if previous != nil {
		current, err := ctx.Observe(MembershipKey)
		if err != nil {
			return nil, nil, err
		}

		if slices.Equal(previousTips, current) {
			return previous, previousTips, nil
		}
	}

	snapshot, tips, err := ctx.GetSnapshot(MembershipKey)
	if err != nil {
		return nil, nil, err
	}

	members, err := resolveMembership(snapshot, previous, 0, b.readMember)

	return members, tips, err
}

// refreshTopology projects membership and removes predecessors at our address.
// A different ID at our bound host:port belongs to a dead incarnation. Check
// on every change because bootstrap or backfill may reveal it after startup.
func (b *Beacon) refreshTopology() error {
	members, tips, err := b.readMembership()
	if err != nil {
		return err
	}

	var removals *Membership

	for id, member := range members {
		if member.Addr != b.cfg.AdvertiseAddr || id == uint64(b.cfg.NodeID) {
			continue
		}

		slog.Info("beacon: evicting dead predecessor at our address", "old_node_id", id, "addr", b.cfg.AdvertiseAddr)

		if removals == nil {
			removals = NewMembership()
		}

		removals.Members().Remove(strconv.FormatUint(id, 10))
	}

	if removals != nil {
		if err = b.publish(MembershipKey, removals, tips, false); err != nil {
			slog.Error("beacon: predecessor eviction failed", "error", err)
		}
	}

	b.syncMembership(members, tips)

	return err
}

// syncMembership publishes complete projections. A change to the roster's
// history alone does not require updating any connections.
func (b *Beacon) syncMembership(members map[uint64]MemberInfo, tips []effects.Tip) {
	b.mu.Lock()
	if b.members != nil && slices.Equal(b.memberTips, tips) {
		b.mu.Unlock()

		return
	}

	// Copy-on-write makes the record key sufficient to compare all fields.
	unchanged := maps.EqualFunc(b.members, members, func(a, b MemberInfo) bool {
		return a.Key == b.Key
	})
	b.members, b.memberTips = members, tips
	b.mu.Unlock()

	if unchanged {
		return
	}

	nodes := make([]cluster.NodeConfig, 0, len(members))
	for id, member := range members {
		if id == uint64(b.cfg.NodeID) {
			// A durable restart can observe its previous declaration before
			// it has published the new one. Keep the startup settings locally.
			nodes = append(nodes, b.localNode())

			continue
		}

		nodes = append(nodes, cluster.NodeConfig{
			ID:           cluster.NodeId(id),
			Address:      member.Addr,
			Capabilities: member.Capabilities,
			Location:     member.Location,
		})
	}

	b.updateTopology(nodes)

	slog.Info("beacon: topology updated", "members", len(members))
}

func (b *Beacon) localNode() cluster.NodeConfig {
	return cluster.NodeConfig{
		ID:           b.cfg.NodeID,
		Address:      b.cfg.AdvertiseAddr,
		Capabilities: b.cfg.Capabilities,
		Location:     b.cfg.Location,
	}
}

// updateTopology applies either discovered candidates or authoritative members.
func (b *Beacon) updateTopology(nodes []cluster.NodeConfig) {
	b.pm.UpdateTopology(&cluster.ClusterConfig{
		NodeID:        b.cfg.NodeID,
		Nodes:         nodes,
		TLSPassphrase: b.cfg.Passphrase,
	})
}
