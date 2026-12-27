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
	"cmp"
	"encoding/binary"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// Packet type prefixes for the UDP fast-path protocol.
// 0x01 (heartbeat) and 0x02 (heartbeat ACK) were the legacy fixed-size
// liveness packets, replaced by PacketTypeClockTick; reserved to avoid reuse.
const (
	PacketTypeNotify      byte = 0x03
	PacketTypeNotifyACK   byte = 0x04
	PacketTypeNack        byte = 0x05
	PacketTypeClockTick   byte = 0x06
	PacketTypeKeyFilter   byte = 0x07
	PacketTypeNodeVersion byte = 0x08
	// PacketTypeBloomFilter carries a node's BloomChain key filter. Nodes
	// older than the BloomChain drop it as an unknown packet type.
	PacketTypeBloomFilter byte = 0x09
)

// Clock tick protocol constants.
const (
	// Liveness check cadence tracks the current tick interval within these
	// bounds, so detection latency follows adaptive tuning instead of being
	// floored by a fixed sweep rate.
	livenessCheckFloor = 10 * time.Millisecond
	livenessCheckCeil  = 500 * time.Millisecond

	clockTickVersion byte = 3

	counterTickHeaderSize = 52
	legacyTickHeaderSize  = 36

	// tickHeaderSize = type(1) + version(1) + nodeID(8) + seq(8) +
	// wallClock(8) + jumpNs(8) + count(2) + effect counters(16) + history echo(16).
	// (Noise AEAD tag is added externally by the transport layer.)
	tickHeaderSize = 68

	// observedTickSize = node(8) + seq(8) + observedAt(8) = 24 bytes.
	observedTickSize = 24

	// jumpDetectFactor: a wall-vs-monotonic discrepancy larger than this
	// many tick intervals marks the tick as a wall-clock jump.
	jumpDetectFactor = 10

	// Adaptive interval bounds (see ClockConfig.DisableAdaptiveInterval).
	// The floor prevents the measure-RTT→tune-interval feedback loop from
	// running away; the ceiling bounds failure-detection latency.
	intervalFloor       = 10 * time.Millisecond
	intervalCeil        = 5 * time.Second
	intervalAdjustEvery = 16 // ticks between interval adjustments
)

type NodeId = pb.NodeID

// ObservedTick records that this node observed a peer's tick: the peer, the
// tick's sequence number, and our wall-clock time at observation. Echoed in
// our next outgoing tick, it is both a clock-DAG edge and the raw material
// for the peer's outbound-direction offset measurement.
type ObservedTick struct {
	NodeID     NodeId
	Seq        uint64
	ObservedAt int64 // observer's wall clock, ns since epoch
}

// ClockTick is one clock-DAG entry: a node's heartbeat promoted to a causal
// event. The implicit edge to the node's previous tick is Seq−1; the
// cross-node edges are the Observed entries. See docs/design/clock.md.
type ClockTick struct {
	// Received wire version, used to select a compatible reply format.
	// Zero denotes a locally constructed tick using the current version.
	version byte

	NodeID    NodeId
	Seq       uint64
	WallClock int64 // sender's wall clock, ns since epoch

	// JumpNs is the wall-vs-monotonic discrepancy the sender detected at
	// emission (0 = none). Receivers reset their offset windows for this
	// origin: its wall clock stepped, so accumulated skew samples are stale.
	JumpNs int64

	// Effect counters are per recipient and independent of clock measurements.
	// MyCount includes relevant local publications while the peer was away.
	// YourCount names an effect from the recipient whose ancestry we processed;
	// it is a witness, not a promise of delivery on unrelated keys below it.
	MyCount, YourCount uint64
	History            effects.HistoryTick // recipient tick seen before the oldest open transaction

	Observed []ObservedTick
}

// HeartbeatManager emits and ingests clock ticks for all registered peers,
// driving liveness, path symmetry, and the per-peer clock measurements
// (RTT_min, skew, inter-arrival statistics) in PeerHealthTable.
type HeartbeatManager struct {
	nodeID      NodeId
	healthTable *PeerHealthTable
	cfg         ClockConfig

	mu sync.Mutex
	// Membership is replaced on change; senders retain an immutable snapshot.
	peers []NodeId

	// Tick emission state, guarded by mu.
	seq           uint64
	ownTicks      tickRing       // our recent ticks, for matching peers' echoes
	pendingObs    []ObservedTick // latest observation per peer, sorted by NodeID
	lastTickWall  int64
	lastTickTime  time.Time // carries a monotonic reading
	interval      time.Duration
	ticksToAdjust int

	// sendFunc transmits a tick packet to a peer via the QUIC transport.
	sendFunc func(peerID NodeId, data []byte) error
	// Installed before Start. The engine applies transaction overlays without
	// changing the authoritative counters held by peer health.
	constrainProgress func(NodeId, uint64, uint64, effects.HistoryTick) (uint64, uint64, effects.HistoryTick)

	cancel chan struct{}
	wg     sync.WaitGroup
}

// NewHeartbeatManager creates a new HeartbeatManager.
func NewHeartbeatManager(nodeID NodeId, healthTable *PeerHealthTable, cfg ClockConfig) *HeartbeatManager {
	cfg = cfg.withDefaults()

	return &HeartbeatManager{
		nodeID:      nodeID,
		healthTable: healthTable,
		cfg:         cfg,
		ownTicks:    newTickRing(cfg.WindowSize),
		interval:    cfg.Interval,
		cancel:      make(chan struct{}),
	}
}

// AddPeer registers a peer for clock tick exchange and liveness monitoring.
func (hm *HeartbeatManager) AddPeer(nodeID NodeId, _ string) {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	if !slices.Contains(hm.peers, nodeID) {
		hm.peers = append(slices.Clone(hm.peers), nodeID)
	}

	hm.healthTable.GetOrCreate(nodeID)
}

// RemovePeer unregisters a peer.
func (hm *HeartbeatManager) RemovePeer(nodeID NodeId) {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	if i := slices.Index(hm.peers, nodeID); i >= 0 {
		peers := make([]NodeId, len(hm.peers)-1)
		copy(peers, hm.peers[:i])
		copy(peers[i:], hm.peers[i+1:])
		hm.peers = peers
	}

	if i, found := slices.BinarySearchFunc(hm.pendingObs, nodeID, compareObservedNode); found {
		hm.pendingObs = shrink(slices.Delete(hm.pendingObs, i, i+1))
	}

	hm.healthTable.Remove(nodeID)
}

func compareObservedNode(obs ObservedTick, nodeID NodeId) int {
	return cmp.Compare(obs.NodeID, nodeID)
}

// Start begins the tick send loop and liveness checker.
func (hm *HeartbeatManager) Start(sendFunc func(peerID NodeId, data []byte) error) {
	hm.sendFunc = sendFunc

	hm.wg.Add(2)
	go hm.sendLoop()
	go hm.livenessLoop()
}

// SendTickTo sends a single tick to a specific peer immediately, bypassing
// the ticker. Used to accelerate symmetry establishment on new connections.
// Carries no observations; the regular tick fan-out handles those.
func (hm *HeartbeatManager) SendTickTo(peerID NodeId) {
	if hm.sendFunc == nil {
		return
	}

	hm.mu.Lock()
	hm.seq++
	sent := time.Now()
	tick := &ClockTick{NodeID: hm.nodeID, Seq: hm.seq, WallClock: sent.UnixNano()}
	hm.ownTicks.put(tick.Seq, sent)
	hm.mu.Unlock()

	if ph := hm.healthTable.Get(peerID); ph != nil {
		tick.MyCount, tick.YourCount, tick.History = hm.progress(peerID, ph)
		tick.version = byte(ph.tickVersion.Load())
	}

	if err := hm.sendFunc(peerID, MarshalClockTick(tick)); err != nil {
		slog.Debug("immediate clock tick send failed", "peer", peerID, "error", err)
	}
}

func (hm *HeartbeatManager) progress(peer NodeId, ph *PeerHealth) (uint64, uint64, effects.HistoryTick) {
	my, your := ph.sent.Load(), ph.processed.Load()
	ph.clock.mu.Lock()
	echo := ph.clock.observed
	ph.clock.mu.Unlock()

	if hm.constrainProgress != nil {
		return hm.constrainProgress(peer, my, your, echo)
	}

	return my, your, echo
}

// Stop stops the heartbeat manager.
func (hm *HeartbeatManager) Stop() {
	close(hm.cancel)
	hm.wg.Wait()
}

// ProcessInboundTick handles a received clock tick (already decrypted by
// Noise and validated against the sender's connection identity).
//
// Ticks from our own NodeID are dropped — the mirror of registerInboundConn's
// self-check. A loopback connection (e.g. dialing a dead predecessor's
// membership entry at our own address) must never let a node mark itself an
// alive replication target: writes would then wait on an ACK from self that
// the replicator can never deliver.
func (hm *HeartbeatManager) ProcessInboundTick(peerID NodeId, tick *ClockTick) {
	if peerID == hm.nodeID {
		return
	}

	now := time.Now()

	ph := hm.healthTable.GetOrCreate(peerID)
	for old := ph.tickVersion.Load(); uint32(tick.version) > old; old = ph.tickVersion.Load() {
		if ph.tickVersion.CompareAndSwap(old, uint32(tick.version)) {
			break
		}
	}

	advanceEffectCounter(&ph.peerSent, tick.MyCount)
	advanceEffectCounter(&ph.peerProcessed, tick.YourCount)
	RecordClockTickReceived(peerID)

	if tick.JumpNs != 0 {
		slog.Warn("peer reported wall-clock jump, resetting offset windows",
			"peer", peerID, "jump", time.Duration(tick.JumpNs))
		RecordPeerClockJump(peerID)
	}

	ph.clock.observeTick(tick, now)
	// An ordinary echo proves liveness only. Delayed or expired history
	// echoes cannot advance the boundary without a matching local send.
	if tick.History.Seq != 0 {
		hm.mu.Lock()
		sent, ok := hm.ownTicks.get(tick.History.Seq)
		hm.mu.Unlock()

		if ok && sent.UnixNano() == tick.History.Wall {
			ph.clock.mu.Lock()
			if sent.After(ph.clock.historyThrough) {
				ph.clock.historyThrough = sent
			}
			ph.clock.mu.Unlock()
		}
	}

	// Match echoes of our own ticks: the peer's observation time minus our
	// send time is the outbound-direction offset sample.
	for _, obs := range tick.Observed {
		if obs.NodeID != hm.nodeID {
			continue
		}

		hm.mu.Lock()
		sent, ok := hm.ownTicks.get(obs.Seq)
		hm.mu.Unlock()

		if ok {
			ph.clock.observeEcho(sent, obs.ObservedAt-sent.UnixNano())
		}
	}

	// Queue our observation of this tick for the next outgoing tick. Only
	// the latest observation per peer is kept: superseded ticks add nothing
	// to the peer's min-filter at steady state, and this bounds the packet
	// at O(peers) without cap/drop bookkeeping.
	hm.mu.Lock()

	// Publish the returning peer before its version and before announcing
	// reachability. Otherwise a reader could cover two simultaneous returns
	// while only one of the peers is identifiable. First contact has no gap.
	if !ph.alive.Load() {
		if ph.symmetric.Load() {
			next := hm.healthTable.returns.Load() + 1
			ph.returned.Store(next)
			hm.healthTable.returns.Store(next)
		}

		// A tick that found the peer alive must not overwrite an expiry
		// racing this observation without also recording the interruption.
		ph.alive.Store(true)
		ph.symmetric.Store(true)
	}

	obs := ObservedTick{NodeID: peerID, Seq: tick.Seq, ObservedAt: now.UnixNano()}
	if i, found := slices.BinarySearchFunc(hm.pendingObs, peerID, compareObservedNode); found {
		hm.pendingObs[i] = obs
	} else {
		hm.pendingObs = slices.Insert(hm.pendingObs, i, obs)
	}
	hm.mu.Unlock()

	RecordPeerAlive(peerID, true)
	RecordPeerSymmetric(peerID, true)

	st := ph.clock.snapshot()
	if st.Primed {
		RecordPeerRTT(peerID, int64(st.RTTMin))
		RecordPeerClockSkew(peerID, int64(st.SkewEst))
	}

	if st.TickInterval > 0 {
		RecordPeerTickInterval(peerID, int64(st.TickInterval))
	}

	slog.Debug("clock tick received", "from_peer", peerID, "seq", tick.Seq)
}

// sendLoop sends ticks to all peers every interval. Unless disabled, the
// interval retunes toward the closest peer's RTT_min — ticks faster than
// the path round-trip arrive superseded and carry no extra information.
func (hm *HeartbeatManager) sendLoop() {
	defer hm.wg.Done()

	hm.mu.Lock()
	interval := hm.interval
	hm.mu.Unlock()
	RecordClockTickInterval(int64(interval))

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-hm.cancel:
			return
		case <-ticker.C:
			hm.sendTick()

			if !hm.cfg.DisableAdaptiveInterval {
				if next, changed := hm.adjustInterval(); changed {
					ticker.Reset(next)
				}
			}
		}
	}
}

// livenessLoop periodically checks peer liveness, re-deriving its cadence
// from the current tick interval so adaptive tuning shortens detection
// latency rather than stalling at a fixed sweep rate.
func (hm *HeartbeatManager) livenessLoop() {
	defer hm.wg.Done()

	cadence := hm.livenessCadence()

	ticker := time.NewTicker(cadence)
	defer ticker.Stop()

	for {
		select {
		case <-hm.cancel:
			return
		case <-ticker.C:
			hm.healthTable.CheckLiveness()

			if next := hm.livenessCadence(); next != cadence {
				cadence = next
				ticker.Reset(next)
			}
		}
	}
}

// livenessCadence clamps the current tick interval into the liveness sweep
// bounds: checking roughly once per tick keeps the cadence from dominating
// the adaptive timeout (M·δ + margin) while bounding the sweep rate.
func (hm *HeartbeatManager) livenessCadence() time.Duration {
	hm.mu.Lock()
	interval := hm.interval
	hm.mu.Unlock()

	return clampDuration(interval, livenessCheckFloor, livenessCheckCeil)
}

// sendTick emits the next clock tick to every registered peer: one sequence
// number, one wall-clock reading, the drained observation set, marshaled
// once, then extended with each recipient's effect counters. Every peer sees
// the same clock-DAG entry, but its own replication evidence.
func (hm *HeartbeatManager) sendTick() {
	now := time.Now()
	wall := now.UnixNano()

	hm.mu.Lock()

	peerIDs := hm.peers

	// Wall-vs-monotonic divergence since the previous tick reveals clock
	// steps (NTP step, VM resume, manual set). Monotonic is ground truth
	// for elapsed time; the wall clock only reports what it believes.
	var jump time.Duration
	if !hm.lastTickTime.IsZero() {
		jump = computeWallJump(hm.lastTickWall, wall, now.Sub(hm.lastTickTime))
		if jump.Abs() <= jumpDetectFactor*hm.interval {
			jump = 0
		}
	}

	hm.lastTickWall = wall
	hm.lastTickTime = now

	hm.seq++

	tick := &ClockTick{
		NodeID:    hm.nodeID,
		Seq:       hm.seq,
		WallClock: wall,
		JumpNs:    int64(jump),
		Observed:  hm.pendingObs,
	}

	// Encode before releasing mu so the next inbound tick can reuse the
	// observation buffer. Only the resulting packet escapes to the transport.
	packet := MarshalClockTick(tick)
	hm.pendingObs = shrink(hm.pendingObs)[:0]
	hm.ownTicks.put(tick.Seq, now)
	hm.mu.Unlock()

	if jump != 0 {
		slog.Warn("local wall-clock jump detected, flagging tick", "jump", jump)
	}

	for _, peerID := range peerIDs {
		peerPacket := slices.Clone(packet)

		if ph := hm.healthTable.Get(peerID); ph != nil {
			my, your, echo := hm.progress(peerID, ph)
			putProgress(peerPacket, my, your, echo)
			peerPacket = tickForVersion(peerPacket, byte(ph.tickVersion.Load()))
		}

		if err := hm.sendFunc(peerID, peerPacket); err != nil {
			slog.Debug("clock tick send failed", "peer", peerID, "error", err)

			continue
		}
	}
}

// computeWallJump returns how far wall-clock progress diverged from
// monotonic progress over the same span. Zero for a healthy clock; positive
// when the wall clock stepped forward, negative when it stepped back (or
// was slewed backward).
func computeWallJump(prevWall, wall int64, monoElapsed time.Duration) time.Duration {
	return time.Duration(wall-prevWall) - monoElapsed
}

// adjustInterval retunes the tick interval toward the closest peer's
// RTT_min once per adjustment window, moving at most 2× per step and
// clamped to [intervalFloor, intervalCeil] for feedback stability.
func (hm *HeartbeatManager) adjustInterval() (time.Duration, bool) {
	hm.mu.Lock()

	hm.ticksToAdjust++
	if hm.ticksToAdjust < intervalAdjustEvery {
		hm.mu.Unlock()

		return 0, false
	}

	hm.ticksToAdjust = 0

	peerIDs := hm.peers

	current := hm.interval
	hm.mu.Unlock()

	var minRTT time.Duration

	for _, peerID := range peerIDs {
		rtt := hm.healthTable.GetRTT(peerID)
		if rtt == 0 {
			continue
		}

		if minRTT == 0 || rtt < minRTT {
			minRTT = rtt
		}
	}

	if minRTT == 0 {
		return 0, false
	}

	target := clampDuration(minRTT, intervalFloor, intervalCeil)

	next := clampDuration(target, current/2, current*2)
	if next == current {
		return 0, false
	}

	hm.mu.Lock()
	hm.interval = next
	hm.mu.Unlock()
	RecordClockTickInterval(int64(next))
	slog.Info("clock tick interval adjusted", "from", current, "to", next, "target", target)

	return next, true
}

// tickRing remembers the wall-clock send time of our recent ticks, indexed
// by sequence number, so peers' echoed observations can be matched to the
// tick they observed. Slots are reused modulo the window; an echo older
// than the window simply misses.
type tickRing struct {
	entries []tickRecord
}

type tickRecord struct {
	seq  uint64
	sent time.Time
}

func newTickRing(size int) tickRing {
	return tickRing{entries: make([]tickRecord, size)}
}

func (r *tickRing) put(seq uint64, sent time.Time) {
	r.entries[seq%uint64(len(r.entries))] = tickRecord{seq: seq, sent: sent}
}

// get returns the wall-clock send time for seq. Sequences start at 1, so
// zero-valued slots never match.
func (r *tickRing) get(seq uint64) (time.Time, bool) {
	if seq == 0 {
		return time.Time{}, false
	}

	rec := r.entries[seq%uint64(len(r.entries))]
	if rec.seq != seq {
		return time.Time{}, false
	}

	return rec.sent, true
}

// MarshalClockTick builds a clock tick plaintext body:
// [1:type][1:version][8:nodeID LE][8:seq LE][8:wallClock LE][8:jumpNs LE]
// [2:count LE][8:myCount LE][8:yourCount LE][8:historySeq LE][8:historyWall LE] + count × [8:node LE][8:seq LE][8:observedAt LE]
// Encryption (Noise AEAD) is applied by the transport layer.
func MarshalClockTick(tick *ClockTick) []byte {
	buf := make([]byte, tickHeaderSize+len(tick.Observed)*observedTickSize)
	buf[0] = PacketTypeClockTick
	buf[1] = clockTickVersion
	binary.LittleEndian.PutUint64(buf[2:10], uint64(tick.NodeID))
	binary.LittleEndian.PutUint64(buf[10:18], tick.Seq)
	binary.LittleEndian.PutUint64(buf[18:26], uint64(tick.WallClock))
	binary.LittleEndian.PutUint64(buf[26:34], uint64(tick.JumpNs))
	binary.LittleEndian.PutUint16(buf[34:36], uint16(len(tick.Observed)))
	putProgress(buf, tick.MyCount, tick.YourCount, tick.History)

	off := tickHeaderSize
	for _, obs := range tick.Observed {
		binary.LittleEndian.PutUint64(buf[off:off+8], uint64(obs.NodeID))
		binary.LittleEndian.PutUint64(buf[off+8:off+16], obs.Seq)
		binary.LittleEndian.PutUint64(buf[off+16:off+24], uint64(obs.ObservedAt))
		off += observedTickSize
	}

	return tickForVersion(buf, tick.version)
}

func putProgress(buf []byte, my, your uint64, echo effects.HistoryTick) {
	binary.LittleEndian.PutUint64(buf[36:44], my)
	binary.LittleEndian.PutUint64(buf[44:52], your)
	binary.LittleEndian.PutUint64(buf[52:60], echo.Seq)
	binary.LittleEndian.PutUint64(buf[60:68], uint64(echo.Wall))
}

// Older peers retain their original packet layout. They supply no safe
// temporal echo, so they cannot advance reclamation until upgraded.
func tickForVersion(packet []byte, version byte) []byte {
	size := counterTickHeaderSize

	switch version {
	case 1:
		size = legacyTickHeaderSize
	case 2:
	default:
		return packet
	}

	packet[1] = version
	copy(packet[size:], packet[tickHeaderSize:])

	return packet[:len(packet)-(tickHeaderSize-size)]
}

// ParseClockTick parses a clock tick plaintext body (already Noise-decrypted).
func ParseClockTick(body []byte) (*ClockTick, error) {
	if len(body) < legacyTickHeaderSize {
		return nil, fmt.Errorf("clock tick too short: %d < %d", len(body), legacyTickHeaderSize)
	}

	if body[1] > clockTickVersion || body[1] == 0 {
		return nil, fmt.Errorf("unsupported clock tick version: %d", body[1])
	}

	headerSize := tickHeaderSize

	switch body[1] {
	case 1:
		headerSize = legacyTickHeaderSize
	case 2:
		headerSize = counterTickHeaderSize
	}

	count := int(binary.LittleEndian.Uint16(body[34:36]))
	if want := headerSize + count*observedTickSize; len(body) != want {
		return nil, fmt.Errorf("clock tick length %d does not match %d observations (want %d)",
			len(body), count, want)
	}

	tick := &ClockTick{
		version:   body[1],
		NodeID:    NodeId(binary.LittleEndian.Uint64(body[2:10])),
		Seq:       binary.LittleEndian.Uint64(body[10:18]),
		WallClock: int64(binary.LittleEndian.Uint64(body[18:26])),
		JumpNs:    int64(binary.LittleEndian.Uint64(body[26:34])),
	}
	if body[1] >= 3 {
		tick.History.Seq = binary.LittleEndian.Uint64(body[52:60])
		tick.History.Wall = int64(binary.LittleEndian.Uint64(body[60:68]))
	}

	if body[1] >= 2 {
		tick.MyCount = binary.LittleEndian.Uint64(body[36:44])
		tick.YourCount = binary.LittleEndian.Uint64(body[44:52])
	}

	if count > 0 {
		tick.Observed = make([]ObservedTick, count)

		off := headerSize
		for i := range tick.Observed {
			tick.Observed[i] = ObservedTick{
				NodeID:     NodeId(binary.LittleEndian.Uint64(body[off : off+8])),
				Seq:        binary.LittleEndian.Uint64(body[off+8 : off+16]),
				ObservedAt: int64(binary.LittleEndian.Uint64(body[off+16 : off+24])),
			}
			off += observedTickSize
		}
	}

	return tick, nil
}
