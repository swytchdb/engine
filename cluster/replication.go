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
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Sentinel errors for replication failures.
var (
	ErrNoPeers               = errors.New("no alive symmetric peers available for replication")
	ErrReplicationTimeout    = errors.New("replication timed out waiting for ACK")
	ErrAllPeersNotSubscribed = errors.New("every tracked peer reported they are not subscribed to the key")
)

// Retransmission constants.
const (
	sweepInterval      = 250 * time.Millisecond // deadline and peer-liveness checks
	retransmitInterval = 500 * time.Millisecond
)

// Replicator manages replication with first-ACK semantics for same-region
// and fire-and-forget for cross-region peers.
//
// Delivery policy lives here; connection management and wire delivery belong
// to the transport.
type Replicator struct {
	nodeID             NodeId
	localRegion        string
	replicationTimeout time.Duration

	healthTable *PeerHealthTable
	transport   NotificationTransport
	tracker     requestTracker

	mu sync.Mutex // serializes membership updates and worker admission against shutdown
	// Published maps are immutable. Membership changes replace the map so
	// replication can keep a snapshot without copying it or holding a lock.
	peerRegions atomic.Pointer[map[NodeId]string]

	handler EffectHandler // for handling inbound notifications

	reconcileSlots chan struct{}
	stopCh         chan struct{}
	wg             sync.WaitGroup
}

// NotificationTransport delivers framed replication and control packets.
// QUICNotifyTransport is the production implementation.
type NotificationTransport interface {
	Send(peerID NodeId, plaintext []byte) (int, error)
	SendTransaction(peerID NodeId, packet []byte, records []*pb.OffsetNotify) error
	// EnqueueNotify takes an immutable packet and reports one write result.
	EnqueueNotify(peer NodeId, packet []byte, written func(int, error))
}

func recordTrackedSend(_ int, err error) {
	if err != nil {
		slog.Debug("send failed, holding for retransmit", "error", err)

		return
	}

	RecordNotificationSent()
}

// NewReplicator creates a new Replicator.
func NewReplicator(
	nodeID NodeId,
	localRegion string,
	healthTable *PeerHealthTable,
	transport NotificationTransport,
	handler EffectHandler,
	replicationTimeout time.Duration,
) *Replicator {
	if replicationTimeout <= 0 {
		replicationTimeout = 30 * time.Second
	}

	return &Replicator{
		nodeID:             nodeID,
		localRegion:        localRegion,
		replicationTimeout: replicationTimeout,
		healthTable:        healthTable,
		transport:          transport,
		handler:            handler,
		tracker:            requestTracker{pending: xsync.NewMap[uint64, *trackedRequest]()},
		stopCh:             make(chan struct{}),
		reconcileSlots:     make(chan struct{}, 64),
	}
}

// Start begins the timeout sweep loop.
func (r *Replicator) Start() {
	r.wg.Add(1)
	go r.sweepLoop()
}

// Stop shuts down the replicator.
func (r *Replicator) Stop() {
	r.mu.Lock()
	close(r.stopCh)
	r.mu.Unlock()
	r.wg.Wait()
}

// AddPeer registers a peer for replication.
func (r *Replicator) AddPeer(nodeID NodeId, region string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	current := r.regionsSnapshot()
	if existing, ok := current[nodeID]; ok && existing == region {
		return
	}

	regions := make(map[NodeId]string, len(current)+1)
	maps.Copy(regions, current)
	regions[nodeID] = region
	r.peerRegions.Store(&regions)
}

// RemovePeer unregisters a peer.
func (r *Replicator) RemovePeer(nodeID NodeId) {
	r.mu.Lock()
	defer r.mu.Unlock()

	current := r.regionsSnapshot()
	if _, ok := current[nodeID]; !ok {
		return
	}

	// Rebuild at the remaining size; deleting from a long-lived map retains
	// its peak allocation after membership shrinks.
	regions := make(map[NodeId]string, len(current)-1)
	for id, region := range current {
		if id != nodeID {
			regions[id] = region
		}
	}

	r.peerRegions.Store(&regions)
}

func (r *Replicator) regionsSnapshot() map[NodeId]string {
	if regions := r.peerRegions.Load(); regions != nil {
		return *regions
	}

	return nil
}

// AllRegionPeersReachable returns true if every same-region peer is alive
// and has a verified symmetric path.
func (r *Replicator) AllRegionPeersReachable() bool {
	return r.healthTable.AllRegionPeersReachable(r.localRegion, r.regionsSnapshot())
}

// InMajorityPartition returns true if this node can reach a strict majority
// of same-region nodes (including itself).
func (r *Replicator) InMajorityPartition() bool {
	return r.healthTable.InMajorityPartition(r.localRegion, r.regionsSnapshot())
}

// Notification keys are wire keys. Internal graph addresses retain their
// namespace, while ordinary keys need their logical trie prefix.
func notificationKey(notify *pb.OffsetNotify) string {
	key := string(notify.GetKey())
	if _, _, internal := keytrie.SplitInternalKey(key); internal {
		return key
	}

	return keytrie.LogicalAddress(key)
}

// Replicate sends a notification to all peers with first-ACK semantics for same-region.
// Returns a future that resolves when the first same-region ACK arrives, or rejects
// with ErrNoPeers if there are no alive+symmetric same-region peers.
// Cross-region peers receive the notification fire-and-forget.
func (r *Replicator) Replicate(notify *pb.OffsetNotify) *ReplicationFuture {
	var sendSpan trace.Span

	if tracing.Enabled() {
		remoteCtx := tracing.ExtractFromBytes(notify.GetTraceContext())

		_, sendSpan = tracing.Tracer().Start(remoteCtx, "replication.send",
			trace.WithAttributes(attribute.String("effect.key", tracing.Key(string(notify.GetKey())))))
		defer sendSpan.End()
	}

	regions := r.regionsSnapshot()

	// Filter the whole candidate list once, then retain the existing
	// same-region ACK and cross-region fire-and-forget behavior.
	peers := r.healthTable.AliveSymmetricPeers(r.localRegion, regions)
	for id, region := range regions {
		if region != r.localRegion {
			peers = append(peers, id)
		}
	}

	peers = filterSubscribers(r.handler, notificationKey(notify), peers)
	targets := peers[:0]

	var crossRegion []NodeId

	for _, id := range peers {
		if regions[id] == r.localRegion {
			targets = append(targets, id)
		} else {
			crossRegion = append(crossRegion, id)
		}
	}

	if len(peers) == 0 {
		return rejectedFuture(ErrNoPeers)
	}

	// Marshal directly into the first peer's packet. Registration writes
	// only its request ID. Other peers copy only the immutable body.
	first, err := MarshalNotifyPacket(0, notify)
	if err != nil {
		return rejectedFuture(fmt.Errorf("marshal notify packet: %w", err))
	}

	body := first[notifyHeaderSize:]

	// Share the serialized body across both regions. Avoid starting a
	// goroutine at all when there are no cross-region recipients.
	if len(crossRegion) > 0 {
		go r.sendCrossRegion(body, crossRegion)
	}

	if len(targets) == 0 {
		return rejectedFuture(ErrNoPeers)
	}

	// One tracked request per peer; future resolves on FIRST ACK (first-ACK semantics).
	future := &ReplicationFuture{done: make(chan struct{})}

	// Each peer admits frames independently. A full stream queue on one peer
	// must leave the others free to send. Wait for registration and admission
	// before finalizing the number of expected responses.
	var wg sync.WaitGroup
	wg.Add(len(targets))

	for i, targetID := range targets {
		go func(targetID NodeId) {
			defer wg.Done()

			// Store tracked request BEFORE sending so the NACK handler can
			// find it. On fast networks (localhost) the peer's response can
			// arrive before Send() returns.
			tr := &trackedRequest{
				future:       future,
				peerID:       targetID,
				retransmit:   true,
				reconcile:    true,
				traceContext: notify.GetTraceContext(),
			}

			packet := first
			if i != 0 {
				packet = AssembleNotifyPacket(0, body)
			}

			r.tracker.register(tr, packet)

			// A send failure here is almost always "the peer's connection
			// isn't up yet" (startup race, mid-reconnect). The request stays
			// tracked; Replicator.sweep retransmits it once a connection is
			// available and only gives up if the peer leaves the
			// alive+symmetric set. We must NOT drop it: an un-replicated tip
			// that a later effect depends on becomes an unrecoverable orphan.
			r.transport.EnqueueNotify(targetID, tr.packetData, recordTrackedSend)
		}(targetID)
	}

	wg.Wait()

	// Finalize expected so NotSubscribed responses and sweep give-ups can
	// resolve the future. Re-check here covers the race where every tracked
	// peer responded before we set setupDone.
	future.setupDone.Store(true)

	if future.dropped.Load() == future.expected.Load() {
		future.reject(ErrAllPeersNotSubscribed)
	}

	return future
}

// sendCrossRegion sends the notification to all cross-region peers.
// Fire-and-forget — callers don't block on cross-region ACKs.
func (r *Replicator) sendCrossRegion(body []byte, peers []NodeId) {
	deadlineNano := time.Now().Add(r.replicationTimeout).UnixNano()
	nullFuture := &ReplicationFuture{done: make(chan struct{})}
	nullFuture.resolve()

	for _, peerID := range peers {
		tr := &trackedRequest{
			future:    nullFuture,
			reconcile: true,
			deadline:  deadlineNano,
			peerID:    peerID,
		}
		requestID := r.tracker.register(tr, AssembleNotifyPacket(0, body))

		r.transport.EnqueueNotify(peerID, tr.packetData, func(_ int, err error) {
			if err != nil {
				r.tracker.pending.Delete(requestID)
				slog.Error("cross-region send failed, notification dropped", "peer", peerID, "error", err)

				return
			}

			RecordNotificationSent()
		})
	}
}

// HandleNotify processes an inbound notification from a peer.
// It applies the effect and sends an ACK or NACK response back via QUIC.
func (r *Replicator) HandleNotify(peerID NodeId, requestID uint64, notify *pb.OffsetNotify, done func()) {
	var recvSpan trace.Span

	if tracing.Enabled() {
		remoteCtx := tracing.ExtractFromBytes(notify.GetTraceContext())

		_, recvSpan = tracing.Tracer().Start(remoteCtx, "replication.receive",
			trace.WithAttributes(
				attribute.Int("peer.id", int(peerID)),
				attribute.Int64("request.id", int64(requestID)),
			))
		defer recvSpan.End()
	}

	debug := slog.Default().Enabled(context.Background(), slog.LevelDebug)
	if debug {
		slog.Debug("HandleNotify: received",
			"peer", peerID, "requestID", requestID,
			"key", string(notify.GetKey()),
			"offset", notify.GetOrigin().GetOffset())
	}

	RecordNotificationReceived()

	var nacks []*pb.NackNotify

	if r.handler != nil && notify != nil {
		key := notificationKey(notify)
		if len(filterSubscribers(r.handler, key, []NodeId{peerID})) == 0 {
			r.respondToNotify(peerID, requestID, []*pb.NackNotify{{
				Key: []byte(key), Conflicting: notify.GetOrigin(), NotSubscribed: true,
			}}, done)

			return
		}

		var err error

		nacks, err = r.handler.HandleOffsetNotify(notify)
		if err != nil {
			if debug {
				slog.Debug("HandleNotify: handler error",
					"peer", peerID, "requestID", requestID, "error", err)
			}
			// An ingestion failure is not a conflict response or an ACK.
			// Leave the request unresolved so existing peers retain their
			// retry/ambiguous-outcome behavior.
			if done != nil {
				done()
			}

			return
		}
	}

	r.respondToNotify(peerID, requestID, nacks, done)
}

func (r *Replicator) respondToNotify(peerID NodeId, requestID uint64, nacks []*pb.NackNotify, done func()) {
	count := len(nacks)

	var packet []byte

	if count > 0 {
		packet = MarshalNotifyNACKPacket(r.nodeID, requestID, nacks)
	} else {
		packet = MarshalNotifyACKPacket(r.nodeID, requestID, 0x00)
	}

	r.transport.EnqueueNotify(peerID, packet, func(_ int, err error) {
		if done != nil {
			done()
		}

		if !slog.Default().Enabled(context.Background(), slog.LevelDebug) {
			return
		}

		status := "ACK"
		if count > 0 {
			status = "NACK"
		}

		if err != nil {
			slog.Debug("HandleNotify: failed to send response",
				"peer", peerID, "requestID", requestID, "status", status, "error", err)
		} else {
			slog.Debug("HandleNotify: sent response",
				"peer", peerID, "requestID", requestID, "status", status, "nacks", count)
		}
	})
}

// HandleNotifyACK processes an inbound ACK from a peer.
func (r *Replicator) HandleNotifyACK(peerID NodeId, requestID uint64, status byte) {
	tr, ok := r.tracker.pending.LoadAndDelete(requestID)
	if !ok {
		if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
			slog.Debug("HandleNotifyACK: late ACK (already timed out or resolved)",
				"peer", peerID, "requestID", requestID)
		}

		return
	}

	tr.future.resolve()

	now := time.Now()
	latencyMs := float64(now.UnixNano()-tr.createdAt) / 1e6

	if tracing.Enabled() {
		traceCtx := tracing.ExtractFromBytes(tr.traceContext)
		_, ackSpan := tracing.Tracer().Start(traceCtx, "replication.ack_received",
			trace.WithAttributes(
				attribute.Int("peer.id", int(peerID)),
				attribute.Int64("request.id", int64(requestID)),
				attribute.Float64("rtt_ms", latencyMs),
			))
		ackSpan.End()
	}

	RecordUDPNotifyACKLatency(latencyMs)

	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		slog.Debug("HandleNotifyACK: received ACK",
			"peer", peerID, "requestID", requestID,
			"rtt_ms", latencyMs)
	}
}

// HandleNotifyACKWithData processes the full ACK/NACK packet including payload.
// Called from dispatch when status=0x01 to extract embedded NACKs.
func (r *Replicator) HandleNotifyACKWithData(peerID NodeId, requestID uint64, status byte, fullPacket []byte) {
	tr, ok := r.tracker.pending.LoadAndDelete(requestID)
	if !ok {
		if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
			slog.Debug("HandleNotifyACKWithData: late NACK (already timed out or resolved)",
				"peer", peerID, "requestID", requestID)
		}

		return
	}

	now := time.Now()
	latencyMs := float64(now.UnixNano()-tr.createdAt) / 1e6
	RecordUDPNotifyACKLatency(latencyMs)

	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		slog.Debug("HandleNotifyACKWithData: received NACK",
			"peer", peerID, "requestID", requestID,
			"rtt_ms", latencyMs)
	}

	if status != 0x01 || len(fullPacket) <= notifyACKHeaderSize {
		tr.future.reject(fmt.Errorf("missing NACK payload"))

		return
	}

	nacks, err := parseNotifyNACKPayload(fullPacket[notifyACKHeaderSize:])
	if err != nil {
		slog.Debug("failed to parse NACK payload", "peer", peerID, "error", err)
		tr.future.reject(err)

		return
	}

	// Only targeted requests have a caller collecting the full response.
	refused := func(n *pb.NackNotify) bool { return n.GetNotSubscribed() }
	allRefused := false

	if len(nacks) > 0 {
		if tr.reconcile {
			nacks = slices.DeleteFunc(nacks, refused)
			allRefused = len(nacks) == 0
		} else {
			tr.future.nacks.Store(&nacks)
			allRefused = !slices.ContainsFunc(nacks, func(n *pb.NackNotify) bool { return !n.GetNotSubscribed() })
		}
	}

	// A NotSubscribed NACK means "this peer discarded the write."
	// It must not satisfy first-ACK semantics — wait for a real
	// accepting peer. When every tracked peer reports NotSubscribed
	// the future rejects fast instead of waiting for the deadline.
	if allRefused {
		tr.future.drop(ErrAllPeersNotSubscribed)

		return
	}

	tr.future.resolve()

	if tr.reconcile && len(nacks) > 0 && r.handler != nil {
		r.reconcileReply(tr, nacks)
	}
}

// Backpressure the reply reader before spawning work. Completion of this
// peer's request never waits for ancestry acquisition or another peer.
func (r *Replicator) reconcileReply(tr *trackedRequest, nacks []*pb.NackNotify) {
	select {
	case r.reconcileSlots <- struct{}{}:
	case <-r.stopCh:
		return
	}

	if !r.startWorker(func() {
		defer func() { <-r.reconcileSlots }()

		// The tracked packet owns the exact effect sent even after the
		// caller and vertex are gone.
		_, sent, err := parseNotifyPacket(tr.packetData)
		if err == nil {
			err = r.handler.HandleReplicationNacks(sent, nacks)
		}

		if err != nil {
			slog.Warn("replication reconciliation failed", "peer", tr.peerID, "error", err)
		}
	}) {
		<-r.reconcileSlots
	}
}

// Register before Stop can start waiting. No work runs under the lock.
func (r *Replicator) startWorker(work func()) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	select {
	case <-r.stopCh:
		return false
	default:
		r.wg.Go(work)

		return true
	}
}

// ReplicateTo sends a notification to a specific peer and waits for ACK or NACK.
func (r *Replicator) ReplicateTo(notify *pb.OffsetNotify, targetPeerID NodeId) ([]*pb.NackNotify, error) {
	if len(filterSubscribers(r.handler, notificationKey(notify), []NodeId{targetPeerID})) == 0 {
		return nil, effects.ErrAuthorityDropped
	}

	packet, err := MarshalNotifyPacket(0, notify)
	if err != nil {
		return nil, fmt.Errorf("marshal notify packet: %w", err)
	}

	return r.replicatePacketWith(packet, targetPeerID, func(packet []byte, written func(int, error)) {
		r.transport.EnqueueNotify(targetPeerID, packet, written)
	})
}

func (r *Replicator) replicatePacketWith(packet []byte, targetPeerID NodeId, send func([]byte, func(int, error))) ([]*pb.NackNotify, error) {
	// Populate every field — deadline and retransmit included — BEFORE storing,
	// so the sweep can never observe a deadline=0 entry and expire it in the
	// window before initialization. Stored before Send because a fast peer's
	// ACK/NACK can land before Send() returns. retransmit stays false: this is
	// a targeted request with a deadline.
	now := time.Now().UnixNano()
	future := &ReplicationFuture{done: make(chan struct{})}
	future.setupDone.Store(true)
	tr := &trackedRequest{
		future:   future,
		deadline: now + int64(r.replicationTimeout),
		peerID:   targetPeerID,
	}
	requestID := r.tracker.register(tr, packet)

	send(tr.packetData, func(_ int, err error) {
		if err != nil {
			if _, claimed := r.tracker.pending.LoadAndDelete(requestID); claimed {
				future.reject(fmt.Errorf("send to peer %d: %w", targetPeerID, err))
			}

			return
		}

		RecordNotificationSent()
	})

	// Shutdown may finish its final sweep before this request is registered
	// (e.g. an engine anti-entropy probe racing PeerManager.Stop). Such a
	// waiter must not depend on the stopped sweep to expire its deadline.
	select {
	case <-r.stopCh:
		// A response that already claimed the request owns its completion.
		if _, removed := r.tracker.pending.LoadAndDelete(requestID); removed {
			future.reject(ErrReplicationTimeout)
		}
	case <-future.Done():
	}

	if err := future.Wait(); err != nil {
		return nil, err
	}

	return future.Nacks(), nil
}

// SendOneWay sends a notify packet to a single peer without registering
// a tracked request. Used for ephemeral pub/sub effects that are fire-
// and-forget: no retransmits (which would violate at-most-once), no
// future to wait on, the ACK that comes back is silently discarded by
// HandleNotifyACK's missing-entry path.
func (r *Replicator) SendOneWay(notify *pb.OffsetNotify, targetPeerID NodeId) error {
	notifyPkt, err := MarshalNotifyPacket(0, notify)
	if err != nil {
		return fmt.Errorf("marshal notify packet: %w", err)
	}

	if _, err := r.transport.Send(targetPeerID, notifyPkt); err != nil {
		return fmt.Errorf("send to peer %d: %w", targetPeerID, err)
	}

	RecordNotificationSent()

	return nil
}

// sweepLoop periodically retransmits held same-region requests and expires
// deadline-mode ones.
func (r *Replicator) sweepLoop() {
	defer r.wg.Done()

	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			r.tracker.pending.Range(func(key uint64, tr *trackedRequest) bool {
				if _, removed := r.tracker.pending.LoadAndDelete(key); removed {
					tr.future.reject(ErrReplicationTimeout)
				}

				return true
			})

			return
		case <-ticker.C:
			r.sweep()
		}
	}
}

// sweep advances every pending request once per tick. Deadline-mode requests
// (cross-region and targeted requests) expire on their clock. Same-region
// first-ACK requests (retransmit=true) are driven to durability: a request
// whose target has left the alive+symmetric set is given up — the peer is
// declared dead, so we stop holding the write open and let the originator
// fall back to local commit (it is now the last node standing on this key);
// otherwise an unacked request is retransmitted at retransmitInterval. Pending
// requests may already be processing on the receiver; lack of an ACK does not
// imply that the original notification never arrived.
func (r *Replicator) sweep() {
	now := time.Now().UnixNano()

	r.tracker.pending.Range(func(key uint64, tr *trackedRequest) bool {
		if !tr.retransmit {
			if now > tr.deadline {
				if _, removed := r.tracker.pending.LoadAndDelete(key); removed {
					tr.future.reject(ErrReplicationTimeout)
					RecordRetransmissionGiveUp(tr.peerID)
				}
			}

			return true
		}

		// Give up only when the peer is no longer a replication target: no
		// heartbeat within the liveness timeout. While it IS alive, connFunc
		// always resolves a live connection (outbound, or inbound fallback) we
		// can send over, so retransmission will land — no wall-clock needed.
		if ph := r.healthTable.Get(tr.peerID); ph == nil || !ph.IsReplicationTarget() {
			if _, removed := r.tracker.pending.LoadAndDelete(key); !removed {
				return true
			}

			RecordRetransmissionGiveUp(tr.peerID)
			// Mirror the NotSubscribed accounting: this peer can no longer
			// positively resolve the future. When the last live target drops,
			// reject so the caller (a blocking SafeMode flush) unblocks and
			// commits locally.
			tr.future.drop(ErrNoPeers)

			return true
		}

		if now-tr.lastSentAt.Load() < int64(retransmitInterval) {
			return true
		}

		tr.lastSentAt.Store(now)

		r.transport.EnqueueNotify(tr.peerID, tr.packetData, recordTrackedSend)

		return true
	})
}
