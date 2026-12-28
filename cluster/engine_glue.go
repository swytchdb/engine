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
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// EngineEffectHandler adapts an *effects.Engine to the EffectHandler
// interface used by PeerManager. It forwards OffsetNotify / Nack
// frames straight to the engine; there's no front-end-specific logic.
// Previously duplicated in the redis package; shared here so every
// transport (redis, sql, future ones) builds a PeerManager the same
// way.
type EngineEffectHandler struct {
	// A notification admitted before shutdown can still publish after its key
	// has been checkpointed. Drain admitted handlers together, leaving fetch
	// streams independent so this participant can still serve history.
	ingress sync.RWMutex
	stopped bool
	engine  *effects.Engine
}

// NewEngineEffectHandler wraps the given engine so it satisfies the
// EffectHandler interface.
func NewEngineEffectHandler(engine *effects.Engine) *EngineEffectHandler {
	return &EngineEffectHandler{engine: engine}
}

// Quiesce stops new replication obligations and drains admitted handlers.
func (h *EngineEffectHandler) Quiesce() {
	h.ingress.Lock()
	h.stopped = true
	h.ingress.Unlock()
}

// Only Quiesce takes the write side. Reject new work as soon as the
// drain starts, without queueing notification handlers behind shutdown.
func (h *EngineEffectHandler) accept() bool {
	if !h.ingress.TryRLock() {
		return false
	}

	if h.stopped {
		h.ingress.RUnlock()

		return false
	}

	return true
}

var errQuiesced = errors.New("replication quiesced")

func (h *EngineEffectHandler) ConstrainHistoryProgress(peer NodeId, my, your uint64, echo effects.HistoryTick) (uint64, uint64, effects.HistoryTick) {
	if h.engine == nil {
		return 0, 0, effects.HistoryTick{}
	}

	return h.engine.ConstrainHistoryProgress(peer, my, your, echo)
}

// HandleOffsetNotify delegates to the engine's HandleRemote. The
// engine handles log storage, keytrie update, cache invalidation, NACK
// generation, and notification callbacks.
func (h *EngineEffectHandler) HandleOffsetNotify(notify *pb.OffsetNotify) ([]*pb.NackNotify, error) {
	if !h.accept() {
		return nil, errQuiesced
	}
	defer h.ingress.RUnlock()

	if h.engine == nil {
		return nil, nil
	}

	nacks, err := h.engine.HandleRemote(notify)
	if err != nil {
		slog.Warn("engine HandleRemote failed",
			"key", notify.GetKey(),
			"offset", notify.GetOrigin().GetOffset(),
			"error", err)

		return nil, err
	}

	return nacks, nil
}

// HandleSubscriptionInternal participates in the same shutdown drain as
// notifications. The caller streams the reply outside the ingress lock.
func (h *EngineEffectHandler) HandleSubscriptionInternal(key string, notify *pb.OffsetNotify) (*pb.NackNotify, error) {
	if !h.accept() {
		return nil, errQuiesced
	}
	defer h.ingress.RUnlock()

	if h.engine == nil {
		return nil, fmt.Errorf("subscription engine unavailable")
	}

	return h.engine.HandleSubscriptionInternal(key, notify)
}

// HandleReplicationNacks retains the originating request for fan-out replies.
func (h *EngineEffectHandler) HandleReplicationNacks(sent *pb.OffsetNotify, nacks []*pb.NackNotify) error {
	if !h.accept() {
		return errQuiesced
	}
	defer h.ingress.RUnlock()

	if h.engine == nil {
		return nil
	}

	return h.engine.HandleReplicationNacks(sent, nacks)
}

func (h *EngineEffectHandler) HandlePeerNack(peer NodeId, nack *pb.NackNotify) error {
	if !h.accept() {
		return errQuiesced
	}
	defer h.ingress.RUnlock()

	if h.engine != nil {
		return h.engine.HandlePeerNack(peer, nack)
	}

	return nil
}

// HandleNack forwards NACKs to the engine.
func (h *EngineEffectHandler) HandleNack(nack *pb.NackNotify) error {
	if !h.accept() {
		return errQuiesced
	}
	defer h.ingress.RUnlock()

	if h.engine != nil {
		return h.engine.HandleNack(nack)
	}

	return nil
}

// EngineLogReader adapts the engine's effect cache to the LogReader
// interface. Previously lived in the redis package; shared here.
//
// Wire format produced by ReadEffect:
//
//	[4 bytes LE keyLen][keyLen bytes of key][proto-marshalled effect]
//
// The receiver reconstructs the full log entry including the key,
// which is stored separately from the effect data in the log.
type EngineLogReader struct {
	effectCache *effects.VertexPool
}

// NewEngineLogReader wraps an effect pool.
func NewEngineLogReader(pool *effects.VertexPool) *EngineLogReader {
	return &EngineLogReader{effectCache: pool}
}

// ReadEffect looks the effect up in the cache and returns it in wire
// format.
func (r *EngineLogReader) ReadEffect(ref *pb.EffectRef) ([]byte, error) {
	return r.ReadEffectForKey("", ref)
}

// ReadEffectForKey permits one local graph load, never another peer fetch.
func (r *EngineLogReader) ReadEffectForKey(address string, ref *pb.EffectRef) ([]byte, error) {
	if r.effectCache == nil {
		return nil, fmt.Errorf("effect cache not initialized")
	}

	key := effects.Tip{ref.GetNodeId(), ref.GetOffset()}

	eff, err := r.effectCache.GetStoredInternal(address, key)
	if err != nil {
		return nil, err
	}

	if eff == nil {
		return nil, fmt.Errorf("%w at %v", effects.ErrEffectNotFound, ref)
	}

	return MarshalEffectWire(eff, r.effectCache)
}

// MarshalEffectWire serializes an Effect to the peer-fetch wire format:
// [4 bytes LE keyLen][key][proto-marshalled effect]. Exported so external
// durability layers (the cloud dataplane's internal store) can produce blobs
// the engine's fetch path parses directly.
func MarshalEffectWire(eff *pb.Effect, pools ...*effects.VertexPool) ([]byte, error) {
	var pool *effects.VertexPool
	if len(pools) != 0 {
		pool = pools[0]
	}

	protoData, err := pool.MarshalEffect(eff)
	if err != nil {
		return nil, err
	}

	key := eff.GetKey()
	keyLen := uint32(len(key))
	buf := make([]byte, 4+len(key)+len(protoData))
	binary.LittleEndian.PutUint32(buf[:4], keyLen)
	copy(buf[4:4+keyLen], key)
	copy(buf[4+keyLen:], protoData)

	return buf, nil
}
