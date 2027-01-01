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

package cluster

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/quic-go/quic-go"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// KeyFilterProvider is the engine-side surface for cluster key filters: the
// local filter advertised to peers at connection establishment, and the cache
// of peers' filters. A peer with no cached filter is presumed to hold every
// key, so delivery here is what activates free read-misses — never what
// gates correctness.
type KeyFilterProvider interface {
	// NotePeerConnected marks a peer as connected-but-unfiltered until its
	// bulk filter arrives.
	NotePeerConnected(peer pb.NodeID)
	// CachePeerBloomFilter replaces a peer's filter only with a newer snapshot.
	CachePeerBloomFilter(peer pb.NodeID, data []byte, version uint64)
	// OwnBloomFilterSnapshot returns the serialized local BloomChain and its
	// version.
	OwnBloomFilterSnapshot() ([]byte, uint64)
	// DropPeer forgets a departed peer's filter; on reconnect the peer
	// re-enters as presumed-everything.
	DropPeer(peer pb.NodeID)
}

// PeerManager manages all peer connections and the local QUIC listener.
type PeerManager struct {
	config *ClusterConfig
	// selfID is pm.config.NodeID captured at construction time. UpdateTopology
	// swaps pm.config under pm.mu; callers that only need THIS node's ID
	// (which never changes for a given PeerManager) read selfID instead
	// to avoid the lock.
	selfID    NodeId
	peers     map[NodeId]*PeerConn
	listener  *quic.Listener
	handler   EffectHandler
	logReader LogReader
	lisAddr   net.Addr // actual listening address after binding
	serverTLS *tls.Config
	clientTLS *tls.Config

	// Own the QUIC transport and its socket so Stop can release the port
	// synchronously; closing a ListenAddr listener alone does not wait for it.
	serverTransport *quic.Transport

	// QUIC notification transport (replaces UDP + Noise + chunking + pacing)
	healthTable   *PeerHealthTable
	heartbeat     *HeartbeatManager
	quicTransport *QUICNotifyTransport
	replicator    *Replicator

	onPeerAdded   func(NodeId)
	onPeerRemoved func(NodeId)

	// keyFilter, when set, receives peer filter lifecycle events and provides
	// the local filter to advertise. Written once during wiring (before
	// Start); nil in tests that don't exercise filters.
	keyFilter KeyFilterProvider

	// inboundConns tracks QUIC connections that peers dialed TO us. The
	// key is the peer's authoritative NodeID (learned from the 8-byte
	// sender prefix on the first uni-stream they open). We keep these
	// around because outbound entries in `peers` are keyed by the ID we
	// DIALED under — synthetic IDs during DNS bootstrap, or the real ID
	// once membership converges. When a peer sends us a subscription
	// (tagged with OUR real NodeID) and we need to ACK/NACK back to
	// THEIR real NodeID, the outbound `peers` map often has no entry
	// for that real ID; the dialer registered under a synthetic one.
	// Falling back to `inboundConns` uses the connection the peer
	// already established with us.
	inboundMu    sync.RWMutex
	inboundConns map[NodeId]*quic.Conn

	mu     xsync.RBMutex
	ctx    context.Context
	cancel context.CancelFunc
}

// NewPeerManager creates a new PeerManager from the cluster configuration.
func NewPeerManager(config *ClusterConfig, handler EffectHandler, logReader LogReader) (*PeerManager, error) {
	serverTLS, err := config.BuildTLSConfig()
	if err != nil {
		return nil, err
	}

	clientTLS, err := config.BuildClientTLSConfig()
	if err != nil {
		return nil, err
	}

	return &PeerManager{
		config:       config.snapshot(),
		selfID:       config.NodeID,
		peers:        make(map[NodeId]*PeerConn),
		handler:      handler,
		logReader:    logReader,
		serverTLS:    serverTLS,
		clientTLS:    clientTLS,
		inboundConns: make(map[NodeId]*quic.Conn),
	}, nil
}

// registerInboundConn records that a peer has dialed us, so outbound
// packets addressed to that peer's real NodeID can use the same
// connection rather than failing with ErrPeerUnavailable. Called from
// the notify transport's first-stream handler, which extracts the
// sender NodeID from the 8-byte wire header.
//
// Registrations for this node's own NodeID are ignored — a node never
// legitimately dials itself.
func (pm *PeerManager) registerInboundConn(peerID NodeId, conn *quic.Conn) (newPeer bool) {
	if peerID == pm.selfID {
		return false
	}

	pm.inboundMu.Lock()

	existing := pm.inboundConns[peerID]
	if existing == conn {
		pm.inboundMu.Unlock()

		return false
	}

	pm.inboundConns[peerID] = conn
	pm.inboundMu.Unlock()
	slog.Debug("inbound connection registered",
		"peer", peerID, "local_node_id", pm.selfID)

	return true
}

// forgetInboundConn removes inbound-map entries that reference the
// given connection. Called when the connection closes so stale
// entries don't shadow a fresh dial.
func (pm *PeerManager) forgetInboundConn(conn *quic.Conn) {
	pm.inboundMu.Lock()
	defer pm.inboundMu.Unlock()

	for id, c := range pm.inboundConns {
		if c == conn {
			delete(pm.inboundConns, id)
		}
	}
}

// inboundConnFor returns the inbound QUIC connection a peer has open
// to us, or nil if none is registered.
func (pm *PeerManager) inboundConnFor(peerID NodeId) *quic.Conn {
	pm.inboundMu.RLock()
	defer pm.inboundMu.RUnlock()

	return pm.inboundConns[peerID]
}

// Start launches the QUIC transport, heartbeat manager, QUIC listener, and dials all peers.
func (pm *PeerManager) Start(ctx context.Context) error {
	pm.ctx, pm.cancel = context.WithCancel(ctx)

	self := pm.config.Self()

	selfRegion := ""
	if self != nil {
		selfRegion = self.Region
	}

	if self != nil {
		pm.healthTable = NewPeerHealthTable(pm.config.Clock)

		// Create QUIC notification transport. Connection lookup tries
		// the outbound map first (the one we dialed) and falls back to
		// the inbound map (one the peer dialed to us). The fallback is
		// what lets a node ACK/NACK back to a peer whose real NodeID
		// isn't (yet) in our outbound topology — see registerInboundConn
		// for the rationale.
		pm.quicTransport = NewQUICNotifyTransport(
			pm.config.NodeID,
			pm,
			func(peerID NodeId) *quic.Conn {
				token := pm.mu.RLock()
				pc := pm.peers[peerID]
				pm.mu.RUnlock(token)

				if pc != nil {
					if c := pc.GetQuicConn(); c != nil {
						return c
					}
				}

				return pm.inboundConnFor(peerID)
			},
			func(peerID NodeId, conn *quic.Conn) {
				if !pm.registerInboundConn(peerID, conn) {
					return
				}

				if pm.heartbeat != nil {
					pm.heartbeat.connected(peerID, peerPaths{inbound: conn.Context().Done()})
					pm.heartbeat.SendTickTo(peerID)
				}

				pm.sendKeyFilterTo(peerID)
			},
		)

		// Start heartbeat manager
		pm.heartbeat = NewHeartbeatManager(pm.config.NodeID, pm.healthTable, pm.config.Clock)
		if handler, ok := pm.handler.(interface {
			ConstrainHistoryProgress(NodeId, uint64, uint64, effects.HistoryTick) (uint64, uint64, effects.HistoryTick)
		}); ok {
			pm.heartbeat.constrainProgress = handler.ConstrainHistoryProgress
		}

		pm.heartbeat.Start(func(peerID NodeId, data []byte) error {
			return pm.quicTransport.SendDirect(peerID, data)
		})

		// Start replicator
		pm.replicator = NewReplicator(pm.config.NodeID, selfRegion, pm.healthTable, pm.quicTransport, pm.handler, pm.config.ReplicationTimeout)
		pm.replicator.Start()
	}

	// Start QUIC listener
	if err := pm.startServer(); err != nil {
		return err
	}

	// Connect to all peers. registerPeer fires lifecycle hooks that
	// may re-enter PeerManager via the QUIC connFunc (which RLocks
	// pm.mu), so it runs outside the critical section.
	peers := pm.config.Peers()
	pm.mu.Lock()
	for _, peer := range peers {
		pc := pm.newPeerConnection(peer)
		pm.peers[peer.ID] = pc
		pc.Start(pm.ctx)
	}
	pm.mu.Unlock()

	for _, peer := range peers {
		pm.registerPeer(peer)
	}

	slog.Info("peer manager started", "node_id", pm.config.NodeID, "peers", len(pm.config.Peers()))

	return nil
}

// WaitForAnyPeer blocks until at least one peer connection is ready for
// streaming, or the context is cancelled. Must be called after Start.
func (pm *PeerManager) WaitForAnyPeer(ctx context.Context) error {
	token := pm.mu.RLock()
	noPeers := len(pm.peers) == 0
	pm.mu.RUnlock(token)

	if noPeers {
		return nil
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		token := pm.mu.RLock()
		for _, pc := range pm.peers {
			if pc.streamReady.Load() {
				pm.mu.RUnlock(token)

				return nil
			}
		}

		pm.mu.RUnlock(token)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// registerPeer adds a peer to the heartbeat manager and replicator.
func (pm *PeerManager) registerPeer(peer NodeConfig) {
	if pm.heartbeat != nil {
		pm.heartbeat.AddPeer(peer.ID)
	}

	if pm.replicator != nil {
		pm.replicator.AddPeer(peer.ID, peer.Region)
	}

	if pm.keyFilter != nil {
		pm.keyFilter.NotePeerConnected(peer.ID)
	}

	if pm.onPeerAdded != nil {
		pm.onPeerAdded(peer.ID)
	}
}

// unregisterPeer removes a peer from the heartbeat manager and replicator.
func (pm *PeerManager) unregisterPeer(peerID NodeId) {
	if pm.heartbeat != nil {
		pm.heartbeat.RemovePeer(peerID)
	}

	if pm.replicator != nil {
		pm.replicator.RemovePeer(peerID)
	}

	if pm.keyFilter != nil {
		pm.keyFilter.DropPeer(peerID)
	}

	if pm.onPeerRemoved != nil {
		pm.onPeerRemoved(peerID)
	}
}

// SetKeyFilterProvider wires the engine's key filter surface. Must be called
// before Start.
func (pm *PeerManager) SetKeyFilterProvider(p KeyFilterProvider) {
	pm.keyFilter = p
}

// Until this snapshot arrives the peer conservatively asks us about every key.
func (pm *PeerManager) sendKeyFilterTo(peerID NodeId) {
	if pm.keyFilter == nil || pm.quicTransport == nil {
		return
	}

	if b, ver := pm.keyFilter.OwnBloomFilterSnapshot(); b != nil {
		if err := pm.quicTransport.SendDirect(peerID, MarshalBloomFilterPacket(ver, b)); err != nil {
			slog.Debug("failed to send bloom key filter", "peer", peerID, "error", err)
		}
	}
}

// SetPeerLifecycleHooks registers callbacks fired when a peer is
// added or removed from the live peer set. Either may be nil. The
// pub/sub router uses these to re-announce subscriptions to new
// peers and to purge entries when peers leave.
func (pm *PeerManager) SetPeerLifecycleHooks(onAdded, onRemoved func(NodeId)) {
	pm.onPeerAdded = onAdded
	pm.onPeerRemoved = onRemoved
}

// Stop shuts down all components.
func (pm *PeerManager) Stop() {
	if pm.cancel != nil {
		pm.cancel()
	}

	if pm.replicator != nil {
		pm.replicator.Stop()
	}

	if pm.heartbeat != nil {
		pm.heartbeat.Stop()
	}

	if pm.quicTransport != nil {
		pm.quicTransport.Stop()
	}

	// Detach under the lock; run pc.Stop() (QUIC close) and fire
	// onPeerRemoved hooks outside it — both can block / re-enter
	// PeerManager via pm.mu.RLock.
	pm.mu.Lock()
	conns := pm.peers
	pm.peers = make(map[NodeId]*PeerConn)
	pm.mu.Unlock()

	for _, pc := range conns {
		pc.Stop()
	}

	if pm.onPeerRemoved != nil {
		for id := range conns {
			pm.onPeerRemoved(id)
		}
	}

	// Notify peers that dialed us before closing their shared UDP socket.
	// Otherwise their outbound connection can shadow a restarted member's
	// new inbound connection until the old connection times out.
	pm.inboundMu.RLock()
	inbound := maps.Clone(pm.inboundConns)
	pm.inboundMu.RUnlock()

	for id, conn := range inbound {
		if err := conn.CloseWithError(0, "shutdown"); err != nil {
			slog.Warn("failed to close inbound peer connection", "peer", id, "error", err)
		}
	}

	if pm.serverTransport != nil {
		if err := pm.serverTransport.Close(); err != nil {
			slog.Error("failed to close QUIC server transport", "error", err)
		}

		if err := pm.serverTransport.Conn.Close(); err != nil {
			slog.Error("failed to close QUIC server socket", "error", err)
		}
	}

	slog.Info("peer manager stopped", "node_id", pm.config.NodeID)
}

// HealthTable returns the peer health table, or nil before cluster startup.
func (pm *PeerManager) HealthTable() *PeerHealthTable {
	return pm.healthTable
}

// SendOneWayTo dispatches a single OffsetNotify to one peer without
// retransmits or ACK tracking. Used by the pub/sub router for fire-
// and-forget ephemeral effects.
func (pm *PeerManager) SendOneWayTo(notify *pb.OffsetNotify, targetNodeID NodeId) error {
	if pm.replicator == nil {
		return fmt.Errorf("replicator not initialized")
	}

	return pm.replicator.SendOneWay(notify, targetNodeID)
}

// Broadcast sends an OffsetNotify to all connected peers. Fire-and-forget.
func (pm *PeerManager) Broadcast(notify *pb.OffsetNotify) {
	if pm.replicator != nil {
		pm.replicator.Replicate(notify)

		return
	}

	slog.Warn("Broadcast called without replicator — notifications not sent")
}

// BroadcastVerdict sends the verdict in the background after local publication.
func (pm *PeerManager) BroadcastVerdict(notify *pb.OffsetNotify) {
	r := pm.replicator
	if r == nil {
		return
	}

	r.startWorker(func() { r.Replicate(notify) })
}

// ReplicateAsync starts first-ACK replication and returns a
// function that waits for its result. The notify is admitted to the peers'
// send queues before ReplicateAsync returns, so successive calls keep their
// send order while their acknowledgement waits overlap.
func (pm *PeerManager) ReplicateAsync(notify *pb.OffsetNotify) func() error {
	remoteCtx := tracing.ExtractFromBytes(notify.GetTraceContext())

	_, waitSpan := tracing.Tracer().Start(remoteCtx, "replication.wait_ack",
		trace.WithAttributes(attribute.String("effect.key", tracing.Key(string(notify.GetKey())))))

	future := pm.replicator.Replicate(notify)

	return func() error {
		defer waitSpan.End()

		return future.Wait()
	}
}

// AllRegionPeersReachable returns true if every same-region peer is alive
// and has a verified symmetric path. Returns true in standalone mode.
func (pm *PeerManager) AllRegionPeersReachable() bool {
	if pm.replicator != nil {
		return pm.replicator.AllRegionPeersReachable()
	}

	return true
}

// InMajorityPartition returns true if this node can reach a strict majority
// of same-region nodes. Returns true in standalone mode.
func (pm *PeerManager) InMajorityPartition() bool {
	if pm.replicator != nil {
		return pm.replicator.InMajorityPartition()
	}

	return true
}

// PeerIDs returns the IDs of all configured peers.
func (pm *PeerManager) PeerIDs() []NodeId {
	token := pm.mu.RLock()
	defer pm.mu.RUnlock(token)

	ids := make([]NodeId, 0, len(pm.peers))
	for id := range pm.peers {
		ids = append(ids, id)
	}

	return ids
}

func (pm *PeerManager) HistoryProgress() []effects.HistoryProgress {
	peers := pm.PeerIDs()

	result := make([]effects.HistoryProgress, 0, len(peers))
	for _, peer := range peers {
		p := effects.HistoryProgress{Node: uint64(peer)}
		if ph := pm.healthTable.Get(peer); ph != nil {
			p.Minted, p.Processed = ph.peerSent.Load(), ph.peerProcessed.Load()
			p.Received = ph.processed.Load()
			ph.clock.mu.Lock()
			p.Heartbeat = ph.clock.historyThrough
			p.Observed = ph.clock.observed
			ph.clock.mu.Unlock()
		}

		result = append(result, p)
	}

	return result
}

func (pm *PeerManager) RecordHistorySent(peer NodeId, counter uint64) {
	if ph := pm.healthTable.Get(peer); ph != nil {
		advanceEffectCounter(&ph.sent, counter)
	}
}

func (pm *PeerManager) RecordHistoryProcessed(peer NodeId, counter uint64) {
	if ph := pm.healthTable.Get(peer); ph != nil {
		advanceEffectCounter(&ph.processed, counter)
	}
}

// FetchFromAnyForKey requests one effect from connected peers.
func (pm *PeerManager) FetchFromAnyForKey(key string, offset *pb.EffectRef) ([]byte, error) {
	ctx, cancel := context.WithTimeout(pm.ctx, 10*time.Second)
	defer cancel()

	return pm.fetchFromConns(ctx, &pb.FetchRequest{Ref: offset, Key: []byte(key)}, pm.fetchConnsFor(key))
}

// Fetch once per peer. A peer can have both an inbound and an outbound
// connection. Streaming the same history down both duplicates the whole DAG.
func (pm *PeerManager) fetchConnsFor(key string) []*quic.Conn {
	token := pm.mu.RLock()

	connected := make(map[NodeId]*quic.Conn, len(pm.peers))
	for id, pc := range pm.peers {
		if c := pc.GetQuicConn(); c != nil && c.Context().Err() == nil {
			connected[id] = c
		}
	}

	pm.mu.RUnlock(token)

	pm.inboundMu.RLock()

	for id, c := range pm.inboundConns {
		if c != nil && connected[id] == nil {
			connected[id] = c
		}
	}

	pm.inboundMu.RUnlock()

	conns := make([]*quic.Conn, 0, len(connected))
	for _, id := range filterSubscribers(pm.handler, key, slices.Collect(maps.Keys(connected))) {
		conns = append(conns, connected[id])
	}

	return conns
}

// fetchFromConns fetches the offset over every connection in parallel,
// returning the first successful result and cancelling the rest.
func (pm *PeerManager) fetchFromConns(ctx context.Context, req *pb.FetchRequest, conns []*quic.Conn) ([]byte, error) {
	return firstPeerReply(ctx, conns, func(ctx context.Context, c *quic.Conn) ([]byte, error) {
		data, err := fetchOverConn(ctx, c, req)
		if err == nil && len(data) == 0 {
			err = errFetchNotFound
		}

		return data, err
	})
}

func firstPeerReply[T any](ctx context.Context, conns []*quic.Conn, fetch func(context.Context, *quic.Conn) (T, error)) (T, error) {
	var zero T
	if len(conns) == 0 {
		return zero, ErrPeerUnavailable
	}

	// The usual two-node cluster needs no fan-out goroutine or result channel.
	if len(conns) == 1 {
		return fetch(ctx, conns[0])
	}

	type result struct {
		data T
		err  error
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := make(chan result, len(conns))
	for _, c := range conns {
		go func(c *quic.Conn) {
			data, err := fetch(ctx, c)

			ch <- result{data, err}
		}(c)
	}

	var lastErr error

	for range conns {
		r := <-ch
		if r.err != nil {
			// Absence is definitive only when every responding connection was
			// missing. Never let a later empty reply mask a transport failure.
			if lastErr == nil || errors.Is(lastErr, errFetchNotFound) || !errors.Is(r.err, errFetchNotFound) {
				lastErr = r.err
			}

			continue
		}

		return r.data, nil
	}

	if lastErr != nil {
		return zero, lastErr
	}

	return zero, ErrPeerUnavailable
}

// UpdateTopology refreshes remote declarations. The local capabilities and
// location are fixed at startup, even if a rejoining node reads an old roster.
func (pm *PeerManager) UpdateTopology(newCfg *ClusterConfig) {
	if newCfg == nil {
		return
	}

	newCfg = newCfg.snapshot()

	// pm.mu only protects pm.peers and pm.config. Detach departing
	// PeerConns under the lock; Stop() them (which closes QUIC
	// connections and can block) after Unlock. register/unregister
	// also run after Unlock — they fire lifecycle hooks that re-enter
	// PeerManager via the QUIC connFunc (which RLocks pm.mu).
	pm.mu.Lock()

	if local, self := pm.config.Self(), newCfg.Self(); local != nil && self != nil {
		self.Region = local.Region
		self.Location = local.Location
		self.Capabilities = local.Capabilities
	}

	diff := DiffTopology(pm.config, newCfg)
	stops := make([]*PeerConn, 0, len(diff.Removed)+len(diff.Changed))

	for _, removed := range diff.Removed {
		if pc, ok := pm.peers[removed.ID]; ok {
			slog.Info("disconnecting removed peer", "peer", removed.ID, "address", removed.Address)

			stops = append(stops, pc)

			delete(pm.peers, removed.ID)
		}
	}

	for _, added := range diff.Added {
		slog.Info("connecting to new peer", "peer", added.ID, "address", added.Address, "region", added.Region)
		pc := pm.newPeerConnection(added)
		pm.peers[added.ID] = pc
		pc.Start(pm.ctx)
	}

	for _, changed := range diff.Changed {
		// Learning the region must not interrupt in-flight history reads.
		if pc := pm.peers[changed.ID]; pc != nil && pc.addr == changed.Address {
			continue
		}

		if pc, ok := pm.peers[changed.ID]; ok {
			slog.Info("reconnecting peer with new config", "peer", changed.ID, "old_address", pc.addr, "new_address", changed.Address)
			stops = append(stops, pc)

			delete(pm.peers, changed.ID)
		}

		pc := pm.newPeerConnection(changed)
		pm.peers[changed.ID] = pc
		pc.Start(pm.ctx)
	}

	pm.config = newCfg

	if pm.healthTable != nil {
		known := make(map[NodeId]struct{}, len(newCfg.Nodes))
		for _, n := range newCfg.Nodes {
			known[n.ID] = struct{}{}
		}

		pm.healthTable.PruneUnknownPeers(known)
	}

	pm.mu.Unlock()

	for _, pc := range stops {
		pc.Stop()
	}

	for _, removed := range diff.Removed {
		pm.unregisterPeer(removed.ID)
	}

	for _, added := range diff.Added {
		pm.registerPeer(added)
	}

	// A restarted member can change its region or address while retaining
	// its identity and subscriptions. Only removal above may call DropPeer.
	if pm.replicator != nil {
		for _, changed := range diff.Changed {
			pm.replicator.AddPeer(changed.ID, changed.Region)
		}
	}
}

// WaitForInitialConnections waits for one connection attempt to each currently
// configured peer. A failed attempt counts; reconnects continue in the background.
// Peers added later are covered by a subsequent call, not an unbounded barrier.
func (pm *PeerManager) WaitForInitialConnections(ctx context.Context) error {
	token := pm.mu.RLock()

	attempts := make([]<-chan struct{}, 0, len(pm.peers))
	for _, pc := range pm.peers {
		attempts = append(attempts, pc.firstAttempt)
	}

	pm.mu.RUnlock(token)

	for _, done := range attempts {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
		}
	}

	return ctx.Err()
}

// WaitForPeer blocks until the given peer's stream is ready or context is cancelled.
func (pm *PeerManager) WaitForPeer(ctx context.Context, nodeID NodeId) bool {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		token := pm.mu.RLock()
		pc := pm.peers[nodeID]
		pm.mu.RUnlock(token)

		if pc != nil && pc.IsStreamReady() {
			return true
		}

		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

// ListenAddr returns the actual address the QUIC listener is bound to.
// Useful when binding to port 0 in tests.
func (pm *PeerManager) ListenAddr() string {
	if pm.lisAddr != nil {
		return pm.lisAddr.String()
	}

	return ""
}

// --- PacketHandler implementation (bridges QUIC events to heartbeat + replicator) ---

// HandleClockTick routes inbound clock ticks to the heartbeat manager.
func (pm *PeerManager) HandleClockTick(peerID NodeId, tick *ClockTick) {
	if pm.heartbeat != nil {
		pm.heartbeat.ProcessInboundTick(peerID, tick)
	}
}

// HandleNotify routes inbound notifications to the replicator.
func (pm *PeerManager) HandleNotify(peerID NodeId, requestID uint64, notify *pb.OffsetNotify, done func()) {
	if pm.replicator != nil {
		pm.replicator.HandleNotify(peerID, requestID, notify, done)
	} else if done != nil {
		done()
	}
}

// HandleNotifyACK routes inbound ACKs to the replicator.
func (pm *PeerManager) HandleNotifyACK(peerID NodeId, requestID uint64, status byte) {
	if pm.replicator != nil {
		pm.replicator.HandleNotifyACK(peerID, requestID, status)
	}
}

func (pm *PeerManager) HandleNotifyACKWithData(peerID NodeId, requestID uint64, status byte, fullPacket []byte) {
	if pm.replicator != nil {
		pm.replicator.HandleNotifyACKWithData(peerID, requestID, status, fullPacket)
	}
}

// HandleBloomFilter routes the peer's bulk BloomChain to the engine.
func (pm *PeerManager) HandleBloomFilter(peerID NodeId, version uint64, filter []byte) {
	if pm.keyFilter != nil {
		pm.keyFilter.CachePeerBloomFilter(peerID, filter, version)
	}
}

// ReplicateTo sends a notification to a specific peer and waits for ACK or NACK.
// Returns NackNotify slice on conflict, nil on ACK.
func (pm *PeerManager) ReplicateTo(notify *pb.OffsetNotify, targetNodeID NodeId) ([]*pb.NackNotify, error) {
	if pm.replicator != nil {
		return pm.replicator.ReplicateTo(notify, targetNodeID)
	}

	return nil, nil
}

// startServer creates and starts the QUIC listener on the local node's cluster address.
func (pm *PeerManager) startServer() error {
	self := pm.config.Self()
	if self == nil {
		slog.Warn("no self entry in cluster config, skipping QUIC listener")

		return nil
	}

	tlsCfg := pm.serverTLS
	if tlsCfg == nil {
		return fmt.Errorf("TLS configuration is required for cluster mode")
	}
	// QUIC requires ALPN
	tlsCfg = tlsCfg.Clone()
	tlsCfg.NextProtos = []string{clusterALPN}

	conn, err := net.ListenPacket("udp", self.Address)
	if err != nil {
		return err
	}

	transport := &quic.Transport{Conn: conn}

	listener, err := transport.Listen(tlsCfg, clusterQUICConfig())
	if err != nil {
		return errors.Join(err, transport.Close(), conn.Close())
	}

	pm.serverTransport = transport
	pm.listener = listener
	pm.lisAddr = listener.Addr()

	go pm.acceptLoop()

	slog.Info("QUIC listener started", "address", pm.lisAddr.String())

	return nil
}

// acceptLoop accepts incoming QUIC connections and dispatches their streams.
func (pm *PeerManager) acceptLoop() {
	for {
		conn, err := pm.listener.Accept(pm.ctx)
		if err != nil {
			if pm.ctx.Err() != nil {
				return // shutting down
			}

			slog.Error("failed to accept QUIC connection", "error", err)

			continue
		}

		pm.dispatchConnStreams(conn, 0)
		// Clean up the inbound-connection map when this conn closes so a
		// later reconnect from the same peer isn't shadowed by a stale
		// entry pointing at a defunct *quic.Conn.
		go func(c *quic.Conn) {
			<-c.Context().Done()
			pm.forgetInboundConn(c)
		}(conn)
	}
}

// dispatchConnStreams spawns the two stream-acceptor goroutines on a
// QUIC connection — bidirectional streams (fetch, ancestry) and
// unidirectional streams (notify, heartbeat, ACK/NACK). Called for
// every connection we participate in, regardless of who dialed: QUIC
// is symmetric so return traffic can arrive on either side's conn,
// and silently dropping streams on our outbound conns is what
// originally hung the session-init path (peer B's NACK to node A
// addressed to A's real NodeID routed onto B's inbound-from-A conn,
// which is A's outbound-to-B from A's POV — and nobody on A was
// calling AcceptUniStream on it).
func (pm *PeerManager) dispatchConnStreams(conn *quic.Conn, peer NodeId) {
	go pm.acceptStreams(conn, peer)

	if pm.quicTransport != nil {
		go pm.quicTransport.AcceptUniStreams(conn)
	}
}

// newPeerConnection wires the same connection lifecycle for initial peers
// and topology updates. Callbacks run after dialing, outside pm.mu.
func (pm *PeerManager) newPeerConnection(peer NodeConfig) *PeerConn {
	return newPeerConn(peer.ID, peer.Address, pm.replicator, pm.clientTLS, func(conn *quic.Conn) {
		pm.dispatchConnStreams(conn, peer.ID)

		if pm.heartbeat != nil {
			pm.heartbeat.connected(peer.ID, peerPaths{dialed: conn.Context().Done()})
			pm.heartbeat.SendTickTo(peer.ID)
		}

		pm.sendKeyFilterTo(peer.ID)
	})
}
