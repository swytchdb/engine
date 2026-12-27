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
	"context"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Broadcaster sends effect notifications to cluster peers.
// Nil means standalone mode.
type Broadcaster interface {
	Broadcast(notify *pb.OffsetNotify)
	BroadcastWithData(notify *pb.OffsetNotify, effectData []byte)
	Replicate(notify *pb.OffsetNotify, wireData []byte) error
	// ReplicateTo sends to a specific peer and waits for ACK/NACK.
	// Returns NackNotify slice on conflict, nil on ACK.
	ReplicateTo(notify *pb.OffsetNotify, wireData []byte, targetNodeID pb.NodeID) ([]*pb.NackNotify, error)
	// ReplicateMarshalled is ReplicateTo with a pre-marshalled notify body, so
	// a fan-out (the bind to every subscriber) marshals the body once instead
	// of once per peer. notify is passed for inspection; the body is the wire
	// payload.
	ReplicateMarshalled(notify *pb.OffsetNotify, notifyBody []byte, targetNodeID pb.NodeID) ([]*pb.NackNotify, error)
	// SendNack sends an enriched NACK to the originator.
	SendNack(nack *pb.NackNotify, targetNodeID pb.NodeID)
	// FetchFromAny fetches effect bytes from peers or the cloud CDN. hint
	// orders the two sources; the second is a fallback tried only after the
	// first actually failed — never raced.
	FetchFromAny(ref *pb.EffectRef, hint FetchHint) ([]byte, error)
	Fetch(ref *pb.EffectRef) ([]byte, error)
	PeerIDs() []pb.NodeID
	// AllRegionPeersReachable returns true if every same-region peer is
	// alive and has a verified symmetric path. Used by SafeMode to gate
	// writes: a key must not be written unless all region peers are reachable.
	AllRegionPeersReachable() bool
	// InMajorityPartition returns true if this node can reach a strict
	// majority of same-region nodes (including itself). Used by SafeMode
	// to block transactions when in a minority partition.
	InMajorityPartition() bool
	// ForwardTransaction sends a transaction to a specific peer for execution
	// (adaptive serialization §5). Returns the leader's response.
	ForwardTransaction(ctx context.Context, targetNodeID pb.NodeID, tx *pb.ForwardedTransaction) (*pb.ForwardedResponse, error)
}

// A keyed fetch can recover an evicted effect on a peer. Callers with no
// graph context and older broadcasters retain the ID-only path.
type keyedFetcher interface {
	FetchFromAnyForKey(key string, ref *pb.EffectRef, hint FetchHint) ([]byte, error)
}

func (e *Engine) fetchEffect(key string, ref *pb.EffectRef, hint FetchHint) ([]byte, error) {
	if f, ok := e.broadcaster.(keyedFetcher); ok && key != "" {
		return f.FetchFromAnyForKey(key, ref, hint)
	}

	return e.broadcaster.FetchFromAny(ref, hint)
}

// AsyncReplicator is implemented by broadcasters that can start a SafeMode
// replication without waiting for its acknowledgement. ReplicateAsync admits
// the notify for sending exactly as Replicate does and returns a wait function
// with Replicate's result. A flush starts every key's replication before
// waiting on any, so its keys' acknowledgements overlap instead of costing one
// round trip each.
type AsyncReplicator interface {
	ReplicateAsync(notify *pb.OffsetNotify, wireData []byte) (wait func() error)
}

// VerdictBroadcaster schedules delivery of an already-published verdict
// without waiting for the peer sends.
type VerdictBroadcaster interface {
	BroadcastVerdict(notify *pb.OffsetNotify, effectData []byte)
}

// TransactionBroadcaster delivers a bind and its tentative effects as one
// ingestion operation. A successful response requires complete delivery.
// Version negotiation must enable this optional path before individual effect
// notifications can be omitted.
type TransactionBroadcaster interface {
	ReplicateTransaction(notify *pb.OffsetNotify, body []byte, records []*pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error)
}

// TransactionReceiver streams transaction records into temporary pool pins.
// It must return an error on truncation, cancellation, or an incomplete transfer.
type TransactionReceiver func(func(*pb.FetchResponse) error) error

// FetchHint orders the two effect-byte sources for FetchFromAny. The engine
// derives it from knowledge it already holds: the per-peer key filters claim
// the key → PreferPeers; otherwise the cluster provably lacks it →
// PreferCDN. The unpreferred source is a failure fallback, never raced.
type FetchHint uint8

const (
	// PreferPeers tries connected peers first, cloud CDN on total peer
	// failure. The default for peer-origin fetches (NACK ingest, backfill)
	// and any fetch without key context.
	PreferPeers FetchHint = iota
	// PreferCDN tries the cloud CDN first, peers on failure. Chosen when no
	// peer's key filter claims the key — a cloud rehydrate of state the
	// cluster no longer holds.
	PreferCDN
)

// CloudEffect is one closure effect delivered inline by a GetTips response:
// the decoded inner effect with normalized internal addresses, plus its
// marshaled proto length.
type CloudEffect struct {
	Tip      Tip
	Eff      *pb.Effect
	ProtoLen int
}

// CloudReader is the tiered-storage backstop: it reports the tip frontier that
// durable Cloud storage holds for a key. A key evicted from every live peer
// (e.g. its writer departed) may still live on Cloud, so a read that finds
// nothing cluster-wide asks Cloud for the frontier, installs it, and lets the
// cluster take over. Nil (unset) means no Cloud is configured and the read
// free-misses as before.
type CloudReader interface {
	// MayHold reports whether Cloud may hold key, answered from the pushed
	// key-name filter — free, no RPC. False is the filter's definite no and
	// lets a read free-miss without subscribing or consulting; true routes
	// the read through the subscribe + consult path, whose per-leaf
	// cloudConsulted marker caps the WAN round-trips.
	MayHold(key string) bool
	// CloudTips returns the marker candidates and inline effects held by Cloud.
	// The engine supplies these to its ingestion closure walk; the sidecar may
	// be partial and missing describes Cloud's storage, not the peers' history.
	// Neither field chooses a reconstruction boundary or filters the frontier.
	CloudTips(ctx context.Context, key string) (tips []Tip, sidecar []CloudEffect, missing []Tip, err error)
	// MarkPending schedules another Cloud consult after an incomplete response,
	// such as serving an outbox frontier while GetTips is unavailable.
	MarkPending(key string)
}

// PeerRTTProvider supplies heartbeat evidence for acquisition and routing.
type PeerRTTProvider interface {
	// GetRTT returns the estimated round-trip time to the given peer.
	// Returns 0 if the peer is unknown or RTT has not been measured.
	GetRTT(nodeID pb.NodeID) time.Duration
	// RecoveryVersion advances whenever a previously unreachable peer returns.
	RecoveryVersion() uint64
	// RecoveredSince reports currently available peers that returned since version.
	RecoveredSince(version uint64) []pb.NodeID
	// DeclaredDead requires a heartbeat expiry. Unknown peers do not qualify.
	DeclaredDead(nodeID pb.NodeID) bool
}
