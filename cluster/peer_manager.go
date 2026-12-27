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

// CDNFetcher can fetch effect data from a CDN / object storage endpoint.
type CDNFetcher interface {
	FetchFromCDN(ctx context.Context, offset *pb.EffectRef) ([]byte, error)
}

// KeyFilterProvider is the engine-side surface for cluster key filters: the
// local filter advertised to peers at connection establishment, and the cache
// of peers' filters. A peer with no cached filter is presumed to hold every
// key, so delivery here is what activates free read-misses — never what
// gates correctness.
type KeyFilterProvider interface {
	// NotePeerConnected marks a peer as connected-but-unfiltered until its
	// bulk filter arrives.
	NotePeerConnected(peer pb.NodeID)
	// CachePeerFilter applies a peer's CuckooChain bulk filter
	// (replace-if-newer).
	CachePeerFilter(peer pb.NodeID, data []byte, version uint64)
	// CachePeerBloomFilter applies a peer's BloomChain bulk filter
	// (replace-if-newer, and over a CuckooChain of the same version).
	CachePeerBloomFilter(peer pb.NodeID, data []byte, version uint64)
	// OwnKeyFilterSnapshot returns the serialized local CuckooChain and its
	// version, or nil and 0 once every member reads BloomChains.
	OwnKeyFilterSnapshot() ([]byte, uint64)
	// OwnBloomFilterSnapshot returns the serialized local BloomChain and its
	// version.
	OwnBloomFilterSnapshot() ([]byte, uint64)
	// ClusterVersionsChanged reports that a member announced its version.
	ClusterVersionsChanged()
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
	selfID       NodeId
	localVersion string            // immutable after construction, including topology updates
	versions     map[NodeId]string // announced versions, protected by mu
	peers        map[NodeId]*PeerConn
	listener     *quic.Listener
	handler      EffectHandler
	logReader    LogReader
	lisAddr      net.Addr // actual listening address after binding
	serverTLS    *tls.Config
	clientTLS    *tls.Config

	// Own the QUIC transport and its socket so Stop can release the port
	// synchronously; closing a ListenAddr listener alone does not wait for it.
	serverTransport *quic.Transport

	// QUIC notification transport (replaces UDP + Noise + chunking + pacing)
	healthTable   *PeerHealthTable
	heartbeat     *HeartbeatManager
	quicTransport *QUICNotifyTransport
	replicator    *Replicator

	// CDN fetch for racing against peer fetch
	cdnFetcher CDNFetcher

	// Forward handler for adaptive serialization (§5)
	forwardHandler ForwardHandler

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
	localVersion := config.Version
	if localVersion == "" {
		localVersion = Version
	}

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
		localVersion: localVersion,
		versions:     make(map[NodeId]string),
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
					pm.heartbeat.SendTickTo(peerID)
				}

				pm.sendKeyFilterTo(peerID)
				pm.sendVersionTo(peerID)
			},
		)

		pm.quicTransport.supportsNotifyStreams = pm.supportsNotifyStreams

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
		pm.heartbeat.AddPeer(peer.ID, peer.Region)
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

// sendKeyFilterTo ships our own key filter to a peer whose connection just
// came up: the BloomChain, which older peers drop, then the CuckooChain while
// some member is older. Fire-and-forget: on loss the peer keeps treating us
// as holding everything, which is safe (needless subscribes, never wrong
// misses).
func (pm *PeerManager) sendKeyFilterTo(peerID NodeId) {
	if pm.keyFilter == nil || pm.quicTransport == nil {
		return
	}

	if b, ver := pm.keyFilter.OwnBloomFilterSnapshot(); b != nil {
		if err := pm.quicTransport.SendDirect(peerID, MarshalBloomFilterPacket(ver, b)); err != nil {
			slog.Debug("failed to send bloom key filter", "peer", peerID, "error", err)
		}
	}

	b, ver := pm.keyFilter.OwnKeyFilterSnapshot()
	if b == nil && ver == 0 {
		// Every member reads BloomChains, or the marshal failed: an older
		// peer keeps the presumed-everything default.
		return
	}

	if err := pm.quicTransport.SendDirect(peerID, MarshalKeyFilterPacket(ver, b)); err != nil {
		slog.Debug("failed to send key filter", "peer", peerID, "error", err)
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
func (pm *PeerManager) SendOneWayTo(notify *pb.OffsetNotify, wireData []byte, targetNodeID NodeId) error {
	if pm.replicator == nil {
		return fmt.Errorf("replicator not initialized")
	}

	return pm.replicator.SendOneWay(notify, wireData, targetNodeID)
}

// Broadcast sends an OffsetNotify to all connected peers. Fire-and-forget.
func (pm *PeerManager) Broadcast(notify *pb.OffsetNotify) {
	pm.BroadcastWithData(notify, nil)
}

// BroadcastWithData sends an OffsetNotify to all connected peers.
// Routes through the replicator when available.
func (pm *PeerManager) BroadcastWithData(notify *pb.OffsetNotify, effectData []byte) {
	if pm.replicator != nil {
		pm.replicator.Replicate(notify, effectData)

		return
	}

	slog.Warn("BroadcastWithData called without replicator — notifications not sent")
}

// BroadcastVerdict sends the verdict in the background after local publication.
func (pm *PeerManager) BroadcastVerdict(notify *pb.OffsetNotify, effectData []byte) {
	r := pm.replicator
	if r == nil {
		return
	}

	r.startWorker(func() { r.Replicate(notify, effectData) })
}

// Replicate sends the notification using first-ACK semantics for same-region peers.
// Blocks until at least one same-region peer ACKs or all tracked peers give up.
// Requires a started replicator. Returns nil on success or a replication error.
func (pm *PeerManager) Replicate(notify *pb.OffsetNotify, wireData []byte) error {
	return pm.ReplicateAsync(notify, wireData)()
}

// ReplicateAsync starts Replicate's first-ACK replication and returns a
// function that waits for its result. The notify is admitted to the peers'
// send queues before ReplicateAsync returns, so successive calls keep their
// send order while their acknowledgement waits overlap.
func (pm *PeerManager) ReplicateAsync(notify *pb.OffsetNotify, wireData []byte) func() error {
	remoteCtx := tracing.ExtractFromBytes(notify.GetTraceContext())

	_, waitSpan := tracing.Tracer().Start(remoteCtx, "replication.wait_ack",
		trace.WithAttributes(attribute.String("effect.key", tracing.Key(string(notify.GetKey())))))

	future := pm.replicator.Replicate(notify, wireData)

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

func (pm *PeerManager) StoragePeerProgress() []effects.StoragePeerProgress {
	peers := pm.PeerIDs()

	result := make([]effects.StoragePeerProgress, 0, len(peers))
	for _, id := range peers {
		p := effects.StoragePeerProgress{Node: uint64(id)}
		if pm.healthTable != nil {
			if ph := pm.healthTable.Get(id); ph != nil {
				p.Reachable = ph.IsReplicationTarget()
				p.Processed = ph.peerProcessed.Load()
				p.Minted = ph.peerSent.Load()
			}
		}

		result = append(result, p)
	}

	return result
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

// SetForwardHandler sets the handler for forwarded transactions (adaptive serialization).
// Must be called before any forwarded transactions are received.
func (pm *PeerManager) SetForwardHandler(h ForwardHandler) {
	pm.forwardHandler = h
}

// ForwardTransaction sends a transaction to a specific peer for execution.
// Used by adaptive serialization to route operations through the leader.
func (pm *PeerManager) ForwardTransaction(ctx context.Context, targetNodeID NodeId, tx *pb.ForwardedTransaction) (*pb.ForwardedResponse, error) {
	token := pm.mu.RLock()
	pc := pm.peers[targetNodeID]
	pm.mu.RUnlock(token)

	if pc == nil {
		return nil, ErrPeerUnavailable
	}

	return pc.ForwardTransaction(ctx, tx)
}

// SetCDNFetcher sets the CDN fetcher for racing CDN against peer fetch.
func (pm *PeerManager) SetCDNFetcher(f CDNFetcher) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	pm.cdnFetcher = f
}

// FetchFromAny fetches effect bytes from peers or the CDN, in the order the
// hint names. The unpreferred source is a fallback tried only after the
// preferred one actually failed — never raced: racing turned every cold-key
// hydration into a per-effect CDN GET storm from one address, which the
// edge's per-IP protection blocks (accept-TLS-then-reset), stalling reads
// cluster-wide. The peer leg runs under a 10s timeout — every conn answers
// not-found in ~1 RTT, so slow there means dead. The CDN leg gets the
// generous cloud backstop instead: slow is not down for the cloud (a cold
// origin legitimately takes seconds), and connection death is keepalive's
// job to surface.
func (pm *PeerManager) FetchFromAny(offset *pb.EffectRef, hint effects.FetchHint) ([]byte, error) {
	return pm.FetchFromAnyForKey("", offset, hint)
}

// FetchFromAnyForKey supplies the full trie address only to peers. CDN
// lookups remain content-addressed by the original effect reference.
func (pm *PeerManager) FetchFromAnyForKey(key string, offset *pb.EffectRef, hint effects.FetchHint) ([]byte, error) {
	token := pm.mu.RLock()
	cdnFetcher := pm.cdnFetcher
	pm.mu.RUnlock(token)

	fetchPeers := func() ([]byte, error) {
		ctx, cancel := context.WithTimeout(pm.ctx, 10*time.Second)
		defer cancel()

		return pm.fetchFromConns(ctx, &pb.FetchRequest{Ref: offset, Key: []byte(key)}, pm.fetchConns())
	}

	if cdnFetcher == nil {
		return fetchPeers()
	}

	fetchCDN := func() ([]byte, error) {
		ctx, cancel := context.WithTimeout(pm.ctx, cloudBackstopTimeout)
		defer cancel()

		return cdnFetcher.FetchFromCDN(ctx, offset)
	}

	first, second := fetchPeers, fetchCDN
	if hint == effects.PreferCDN {
		first, second = fetchCDN, fetchPeers
	}

	data, err := first()
	if err == nil && len(data) > 0 {
		return data, nil
	}
	// A 404 is cloud answering, not cloud failing, and PreferCDN means every
	// peer's filter already disclaimed this key — the fallback would spend its
	// full 10s re-asking nodes that said no.
	if hint == effects.PreferCDN && errors.Is(err, effects.ErrCDNBlobMissing) {
		return nil, err
	}

	fallbackData, fallbackErr := second()
	if fallbackErr == nil && len(fallbackData) > 0 {
		return fallbackData, nil
	}
	// Under PreferPeers, second is the CDN: a 404 there is a durable answer —
	// the blob provably does not exist — and must not be masked by the peer
	// leg's failure, since callers key their pending-vs-install behavior on
	// errors.Is(_, ErrCDNBlobMissing). Carry the peer error's text too, so
	// neither signal is lost.
	if errors.Is(fallbackErr, effects.ErrCDNBlobMissing) {
		if err != nil {
			return nil, fmt.Errorf("%w (peer fetch also failed: %v)", fallbackErr, err)
		}

		return nil, fallbackErr
	}

	if err != nil {
		return nil, err
	}

	if fallbackErr != nil {
		return nil, fallbackErr
	}

	return nil, ErrPeerUnavailable
}

// fetchConns returns every distinct QUIC connection we can fetch over: the
// outbound connections we dialed (pm.peers) plus the inbound connections peers
// dialed to us (pm.inboundConns). Deduped by connection pointer so a peer we
// hold both ways is tried once. Including inbound connections is what lets us
// pull an effect from a node we never dialed — e.g. a freshly-arrived transient
// holding a dep no one else has yet. Without it, fetch is blind to exactly the
// peers the send path already reaches via the transport's inbound fallback.
func (pm *PeerManager) fetchConns() []*quic.Conn {
	token := pm.mu.RLock()

	seen := make(map[*quic.Conn]struct{}, len(pm.peers))
	for _, pc := range pm.peers {
		if c := pc.GetQuicConn(); c != nil {
			seen[c] = struct{}{}
		}
	}

	pm.mu.RUnlock(token)

	pm.inboundMu.RLock()

	for _, c := range pm.inboundConns {
		if c != nil {
			seen[c] = struct{}{}
		}
	}

	pm.inboundMu.RUnlock()

	conns := make([]*quic.Conn, 0, len(seen))
	for conn := range seen {
		conns = append(conns, conn)
	}

	return conns
}

// fetchFromConns fetches the offset over every connection in parallel,
// returning the first successful result and cancelling the rest.
func (pm *PeerManager) fetchFromConns(ctx context.Context, req *pb.FetchRequest, conns []*quic.Conn) ([]byte, error) {
	if len(conns) == 0 {
		return nil, ErrPeerUnavailable
	}

	// The usual two-node cluster needs no fan-out goroutine or result channel.
	if len(conns) == 1 {
		data, err := fetchOverConn(ctx, conns[0], req)
		if err == nil && len(data) == 0 {
			err = errFetchNotFound
		}

		return data, err
	}

	type result struct {
		data []byte
		err  error
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := make(chan result, len(conns))
	for _, c := range conns {
		go func(c *quic.Conn) {
			data, err := fetchOverConn(ctx, c, req)
			if err == nil && len(data) == 0 {
				err = errFetchNotFound
			}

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
		return nil, lastErr
	}

	return nil, ErrPeerUnavailable
}

// Fetch retrieves effect bytes from a specific peer by slot and offset.
func (pm *PeerManager) Fetch(ref *pb.EffectRef) ([]byte, error) {
	nodeID := NodeId(ref.GetNodeId())
	token := pm.mu.RLock()
	pc := pm.peers[nodeID]
	pm.mu.RUnlock(token)

	if pc == nil {
		return nil, ErrPeerUnavailable
	}

	data, err := pc.Fetch(pm.ctx, ref)
	if err != nil {
		return nil, err
	}

	if len(data) == 0 {
		return nil, errFetchNotFound
	}

	return data, nil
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
		delete(pm.versions, removed.ID)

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

		delete(pm.versions, changed.ID)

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
func (pm *PeerManager) HandleNotify(peerID NodeId, requestID uint64, notify *pb.OffsetNotify) {
	pm.handleNotify(peerID, requestID, notify, nil)
}

func (pm *PeerManager) handleNotify(peerID NodeId, requestID uint64, notify *pb.OffsetNotify, done func()) {
	if pm.replicator != nil {
		pm.replicator.handleNotify(peerID, requestID, notify, done)
	} else if done != nil {
		done()
	}
}

// HandleNotifyACK routes inbound ACKs to the replicator.
func (pm *PeerManager) HandleNotifyACK(peerID NodeId, requestID uint64, status byte, credits uint32) {
	if pm.replicator != nil {
		pm.replicator.HandleNotifyACK(peerID, requestID, status, credits)
	}
}

func (pm *PeerManager) HandleNotifyACKWithData(peerID NodeId, requestID uint64, status byte, credits uint32, fullPacket []byte) {
	if pm.replicator != nil {
		pm.replicator.HandleNotifyACKWithData(peerID, requestID, status, credits, fullPacket)
	}
}

// HandleNackNotify routes inbound NACKs to the effect handler.
func (pm *PeerManager) HandleNackNotify(peerID NodeId, nack *pb.NackNotify) {
	handlePeerNack(pm.handler, peerID, nack)
}

func handlePeerNack(h EffectHandler, peerID NodeId, nack *pb.NackNotify) {
	if h != nil {
		var err error
		if handler, ok := h.(interface {
			HandlePeerNack(NodeId, *pb.NackNotify) error
		}); ok {
			err = handler.HandlePeerNack(peerID, nack)
		} else {
			err = h.HandleNack(nack)
		}

		if err != nil {
			slog.Debug("failed to handle NACK", "peer", peerID, "error", err)
		}
	}
}

// HandleKeyFilter routes an inbound bulk key filter to the engine's cache.
func (pm *PeerManager) HandleKeyFilter(peerID NodeId, version uint64, filter []byte) {
	if pm.keyFilter != nil {
		pm.keyFilter.CachePeerFilter(peerID, filter, version)
	}
}

// HandleBloomFilter is an optional PacketHandler extension routing an inbound
// BloomChain bulk key filter to the engine's cache.
func (pm *PeerManager) HandleBloomFilter(peerID NodeId, version uint64, filter []byte) {
	if pm.keyFilter != nil {
		pm.keyFilter.CachePeerBloomFilter(peerID, filter, version)
	}
}

// ReplicateTo sends a notification to a specific peer and waits for ACK or NACK.
// Returns NackNotify slice on conflict, nil on ACK.
func (pm *PeerManager) ReplicateTo(notify *pb.OffsetNotify, wireData []byte, targetNodeID NodeId) ([]*pb.NackNotify, error) {
	if pm.replicator != nil {
		return pm.replicator.ReplicateTo(notify, wireData, targetNodeID)
	}

	return nil, nil
}

// ReplicateMarshalled sends a pre-marshalled notify body to a peer (see
// Replicator.ReplicateMarshalled). Used by the bind fan-out so the body is
// marshalled once for all subscribers.
func (pm *PeerManager) ReplicateMarshalled(notify *pb.OffsetNotify, notifyBody []byte, targetNodeID NodeId) ([]*pb.NackNotify, error) {
	if pm.replicator != nil {
		return pm.replicator.ReplicateMarshalled(notify, notifyBody, targetNodeID)
	}

	return nil, nil
}

// SendNack sends an enriched NACK to a specific peer.
func (pm *PeerManager) SendNack(nack *pb.NackNotify, targetNodeID NodeId) {
	if pm.replicator != nil {
		pm.replicator.SendNack(nack, targetNodeID)
	}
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
	tlsCfg.NextProtos = []string{"swytch-cluster"}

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

		pm.dispatchConnStreams(conn)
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
// QUIC connection — bidirectional streams (fetch, forward) and
// unidirectional streams (notify, heartbeat, ACK/NACK). Called for
// every connection we participate in, regardless of who dialed: QUIC
// is symmetric so return traffic can arrive on either side's conn,
// and silently dropping streams on our outbound conns is what
// originally hung the session-init path (peer B's NACK to node A
// addressed to A's real NodeID routed onto B's inbound-from-A conn,
// which is A's outbound-to-B from A's POV — and nobody on A was
// calling AcceptUniStream on it).
func (pm *PeerManager) dispatchConnStreams(conn *quic.Conn) {
	go acceptStreams(conn, pm.logReader, pm.handler, pm.forwardHandler)

	if pm.quicTransport != nil {
		go pm.quicTransport.AcceptUniStreams(conn)
	}
}

// newPeerConnection wires the same connection lifecycle for initial peers
// and topology updates. Callbacks run after dialing, outside pm.mu.
func (pm *PeerManager) newPeerConnection(peer NodeConfig) *PeerConn {
	return newPeerConn(peer.ID, peer.Address, pm.replicator, pm.clientTLS, func(conn *quic.Conn) {
		pm.dispatchConnStreams(conn)

		if pm.heartbeat != nil {
			pm.heartbeat.SendTickTo(peer.ID)
		}

		pm.sendKeyFilterTo(peer.ID)
		pm.sendVersionTo(peer.ID)
	})
}
