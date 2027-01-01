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
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/swytchdb/engine/cluster"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// Config holds beacon configuration parsed from CLI flags.
type Config struct {
	JoinAddr      string    // DNS name to resolve for peer discovery (empty = solo)
	ClusterPort   int       // QUIC listen port for cluster traffic
	AdvertiseAddr string    // host:port this node advertises (empty = auto-detect)
	NodeID        pb.NodeID // stable for a durable data directory
	Passphrase    string    // shared mTLS passphrase

	// Nil fields inherit the local engine's startup declaration.
	Capabilities []string // free-form frontend names
	Location     []string // ordered from region to the most specific domain

	// Cloud, when set, replaces DNS peer discovery: candidate addresses come
	// from the cloud's membership roster instead of resolving JoinAddr.
	Cloud *cluster.CloudSync
}

type membershipPeers interface {
	HealthTable() *cluster.PeerHealthTable
	PeerIDs() []cluster.NodeId
	WaitForAnyPeer(context.Context) error
	WaitForInitialConnections(context.Context) error
	ReplicateTo(*pb.OffsetNotify, cluster.NodeId) ([]*pb.NackNotify, error)
	UpdateTopology(*cluster.ClusterConfig)
}

// Beacon manages cluster discovery and dynamic membership via effects.
type Beacon struct {
	participant *participant
	cfg         Config
	engine      *effects.Engine
	pm          membershipPeers

	projection    []Participant         // last facts published by the topology observer
	members       map[uint64]MemberInfo // last complete routing table
	expectedPeers int                   // DNS-discovered non-self candidate count, set during bootstrap
	mu            sync.RWMutex

	// topoRefresh coalesces "membership key changed" signals. Capacity 1: a
	// pending signal already means "re-read on the next loop iteration", so
	// additional signals during that window collapse into it.
	topoRefresh chan struct{}

	// removeQ accumulates cloud-pushed member removals for memberRemoveLoop.
	// A dashboard cleanup can push thousands in one burst, so they are applied
	// in batches — whatever accumulated while the previous batch flushed drains
	// as one flush — rather than one flush per command. removeSignal coalesces
	// like topoRefresh.
	removeQ      []uint64
	removeMu     sync.Mutex
	removeSignal chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	selfRegistered bool
	stopOnce       sync.Once
	stopErr        error
}

// New creates a beacon. Call Start to begin discovery and membership.
func New(cfg Config, engine *effects.Engine, pm membershipPeers) *Beacon {
	if cfg.Capabilities == nil {
		cfg.Capabilities = engine.Capabilities()
	} else {
		cfg.Capabilities = slices.Clone(cfg.Capabilities)
	}

	if cfg.Location == nil {
		cfg.Location = engine.Location()
	} else {
		cfg.Location = slices.Clone(cfg.Location)
	}

	b := &Beacon{
		cfg:          cfg,
		engine:       engine,
		pm:           pm,
		topoRefresh:  make(chan struct{}, 1),
		removeSignal: make(chan struct{}, 1),
	}
	// Observe index changes, including snapshots and backfill.
	// Callbacks only signal: reconstruction here would reenter the engine.
	engine.SetOnKeyChanged(func(key string) {
		if key == MembershipKey {
			b.NotifyMembershipChanged()
		}
	})

	// A cloud-pushed "delete this server" command applies through the same
	// membership REMOVE_OP path the local sweeps use.
	if cfg.Cloud != nil {
		cfg.Cloud.SetMemberRemoveHandler(b.removeMember)
	}

	return b
}

// Start discovers peers, subscribes to membership, registers this
// node, and begins the background heartbeat + membership watch. Blocks
// until initial join completes or ctx is cancelled. The caller is
// expected to gate transport listeners (SQL/redis) on Start returning
// nil — a node that starts serving client traffic before bootstrap
// completes will route writes against a synthetic topology and miss
// remote effects that arrive before its first subscription.
func (b *Beacon) Start(ctx context.Context) (err error) {
	b.ctx, b.cancel = context.WithCancel(ctx)
	// A failed Start owns the same one-shot cleanup as normal shutdown. This
	// rolls back a completed self-registration before returning the error and
	// prevents a later Runtime.Stop from removing it twice.
	defer func() {
		if err != nil {
			b.Stop()
		}
	}()

	// Phase 1: peer discovery (DNS or cloud) + temporary topology + peer
	// reachability. Does not read authoritative membership — that would
	// deadlock when every node waits for the others before registering itself.
	if b.cfg.JoinAddr != "" || b.cfg.Cloud != nil {
		if err := b.bootstrap(b.ctx); err != nil {
			return err
		}
	}

	if b.expectedPeers > 0 {
		// Phase 1.5: Wait for at least one peer to become alive+symmetric
		// via heartbeat exchange. With immediate heartbeats sent on
		// connection (PeerManager wiring), this completes in <100ms.
		// Required so registerSelf's SafeMode replication has valid targets.
		symCtx, symCancel := context.WithTimeout(b.ctx, 10*time.Second)
		err := b.waitForSymmetricPeers(symCtx)

		symCancel()

		if err != nil {
			slog.Warn("beacon: no symmetric peers available, skipping prime subscription", "error", err)
		} else {
			// Phase 1.75: Subscribe to the membership key before registering
			// self. NACKs from peers carry their existing membership tips so
			// the local engine has peer data before registerSelf runs.
			ctx := b.engine.NewContext()
			if _, _, err := ctx.GetSnapshot(MembershipKey); err != nil {
				slog.Debug("beacon: prime subscription incomplete (will retry)", "error", err)
			}

			if err := ctx.Flush(); err != nil {
				slog.Warn("beacon: prime subscription flush failed", "error", err)
			}
		}
	}

	// A returning member must observe an explicit removal instead of
	// overwriting it with a new registration before the roster exchange.
	resume := b.participant != nil && b.participant.Registered
	if !resume {
		if err := b.registerSelf(); err != nil {
			return err
		}
	}

	// Phase 3: Exchange membership and attempt each discovered peer before
	// opening the transport. Unreachable members need not converge first.
	if err := b.joinMembership(b.ctx); err != nil {
		return err
	}

	if resume {
		b.mu.RLock()
		self, ok := b.members[uint64(b.cfg.NodeID)]
		b.mu.RUnlock()

		if !ok {
			return fmt.Errorf("durable member %d absent from exchanged membership", b.cfg.NodeID)
		}

		if self.Addr != b.cfg.AdvertiseAddr || !slices.Equal(self.Capabilities, b.cfg.Capabilities) ||
			!slices.Equal(self.Location, b.cfg.Location) {
			if err := b.registerSelf(); err != nil {
				return err
			}

			// The join projected the previous record. Expose the replacement
			// to Members callers before a blocking startup returns.
			if err := b.projectJoinMembership(b.ctx); err != nil {
				return err
			}
		}

		b.selfRegistered = true
	}

	if b.participant != nil {
		b.participant.Registered = true
	}

	// Replacing temporary peer IDs during join can reconnect the transport.
	if b.expectedPeers > 0 {
		waitCtx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
		err := b.pm.WaitForAnyPeer(waitCtx)

		cancel()

		if err != nil {
			return fmt.Errorf("wait for post-bootstrap peer: %w", err)
		}

		b.publishReachability()
	}

	// Phase 4: Maintain the connection table from ordinary membership reads.
	// An absent local entry must never cause automatic re-registration.
	b.wg.Go(b.topologyLoop)

	// Draining only after convergence leaves bootstrap the sole membership
	// writer, so a removal burst can't branch alongside registerSelf. Nothing
	// is missed meanwhile: New wires the handler, and removeQ holds the burst.
	if b.cfg.Cloud != nil {
		b.wg.Go(b.memberRemoveLoop)
	}

	completeBootstrap(b.engine)

	if err := context.Cause(b.ctx); err != nil {
		return err
	}

	slog.Info("beacon started",
		"node_id", b.cfg.NodeID,
		"advertise", b.cfg.AdvertiseAddr,
		"join", b.cfg.JoinAddr,
		"cloud", b.cfg.Cloud != nil,
	)

	return nil
}

// Stop disconnects a durable member. Ephemeral membership ends with the process.
func (b *Beacon) Stop() {
	if err := b.stop(false); err != nil {
		slog.Error("beacon departure failed", "error", err)
	}
}

func (b *Beacon) stop(leave bool) error {
	b.stopOnce.Do(func() {
		if leave || b.participant == nil || !b.participant.Registered {
			b.stopErr = b.unregisterSelf(leave && b.participant == nil)
			if leave && b.stopErr == nil && b.participant != nil {
				b.stopErr = b.participant.retire()
			}
		}

		if b.cancel != nil {
			b.cancel()
		}

		b.wg.Wait()

		slog.Info("beacon stopped", "node_id", b.cfg.NodeID)
	})

	return b.stopErr
}

// waitForSymmetricPeers blocks until at least one peer is alive+symmetric
// in the health table, or ctx is cancelled.
func (b *Beacon) waitForSymmetricPeers(ctx context.Context) error {
	ht := b.pm.HealthTable()
	if ht == nil {
		return nil
	}

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		if len(ht.AlivePeerIDs()) > 0 {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// registerSelf publishes this node's membership entry. Dead predecessors at
// our address are not handled here: refreshTopology's collision sweep
// evaluates that predicate on every membership change, so it fires whenever
// the stale entry becomes visible — a one-shot sweep at registration would
// silently miss an entry that hasn't bootstrapped in yet.
func (b *Beacon) registerSelf() error {
	if b.selfRegistered {
		return nil
	}

	member := NewMember()
	member.Capabilities().Append(b.cfg.Capabilities...)
	member.Location().Append(b.cfg.Location...)
	member.SetAddr(b.cfg.AdvertiseAddr)

	if err := b.publishMember(uint64(b.cfg.NodeID), member); err != nil {
		return err
	}

	b.selfRegistered = true

	return nil
}

// unregisterSelf removes this node's membership entry after a successful
// registration. Stop's sync.Once makes this shared normal-shutdown and
// failed-start rollback path one-shot.
func (b *Beacon) unregisterSelf(wait bool) error {
	if !b.selfRegistered {
		return nil
	}

	// A failure here means peers keep our entry and redial us until an operator
	// intervenes, so it must be loud.
	changes := NewMembership()
	changes.Members().Remove(strconv.FormatUint(uint64(b.cfg.NodeID), 10))

	if err := b.publish(MembershipKey, changes, nil, wait); err != nil {
		return err
	}

	b.selfRegistered = false

	return nil
}
