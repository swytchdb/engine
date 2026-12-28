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
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/modules/policy"
	"google.golang.org/protobuf/proto"
)

// gatedPairedBus is a two-node in-process replication shim that wires two
// effects.Engine instances together without QUIC. It satisfies
// effects.Broadcaster on a per-engine basis (gatedBroadcaster below).
//
// The bus offers two timing controls relevant to the in-txn-read /
// HorizonSet race:
//
//  1. holdSnapshotsTo(nodeID, true) — buffers verdict-carrying snapshot
//     effects destined for `nodeID` in a holding pen. Without the
//     verdict snapshot, the destination's HorizonSet keeps the
//     originator's bind invisible (the 5s fallback timer is the only
//     other promotion signal — well outside the test window).
//
//  2. releaseHeldSnapshots(nodeID) — flushes the buffered snapshots
//     through to the destination's HandleRemote, which triggers
//     applySnapshotVerdicts → HorizonSet.MakeVisible.
//
// The bus does NOT model fetch/peer-disconnect/anti-entropy. The bug we
// reproduce is on the in-bind reconstruct path; fancier transport
// modelling isn't load-bearing.
type gatedPairedBus struct {
	mu       sync.Mutex
	engines  map[pb.NodeID]*effects.Engine
	hold     map[pb.NodeID]bool               // hold snapshot deliveries to this peer
	heldSnap map[pb.NodeID][]*pb.OffsetNotify // buffered notifications per target
	t        *testing.T
}

func newGatedPairedBus(t *testing.T) *gatedPairedBus {
	t.Helper()

	return &gatedPairedBus{
		engines:  make(map[pb.NodeID]*effects.Engine),
		hold:     make(map[pb.NodeID]bool),
		heldSnap: make(map[pb.NodeID][]*pb.OffsetNotify),
		t:        t,
	}
}

func (b *gatedPairedBus) registerEngine(e *effects.Engine) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.engines[e.NodeID()] = e
}

func (b *gatedPairedBus) holdSnapshotsTo(target pb.NodeID, hold bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.hold[target] = hold
}

// releaseHeldSnapshots drains any buffered snapshot notifies to target
// (in arrival order) and stops holding new ones.
func (b *gatedPairedBus) releaseHeldSnapshots(target pb.NodeID) {
	b.mu.Lock()
	held := b.heldSnap[target]
	b.heldSnap[target] = nil
	b.hold[target] = false
	dest := b.engines[target]
	b.mu.Unlock()

	if dest == nil {
		return
	}

	for _, h := range held {
		if _, err := dest.HandleRemote(h); err != nil {
			slog.Warn("gatedPairedBus: HandleRemote on released snapshot failed",
				"target", target, "error", err)
		}
	}
}

// deliver routes a notify to `target`. Snapshot effects with a non-empty
// TxnVerdicts map are subject to the hold gate; everything else goes
// straight through.
func (b *gatedPairedBus) deliver(target pb.NodeID, notify *pb.OffsetNotify) ([]*pb.NackNotify, error) {
	b.mu.Lock()

	dest, ok := b.engines[target]
	if !ok {
		b.mu.Unlock()

		return nil, fmt.Errorf("gatedPairedBus: unknown target %v", target)
	}

	// Parse the effect to decide whether it's a held snapshot. We have to
	// peek into the wire payload — notify.EffectData carries the
	// [4-byte LE keyLen][key][protoData] tuple BuildOffsetNotify produced.
	if shouldHold(notify, b.hold[target]) {
		b.heldSnap[target] = append(b.heldSnap[target], notify)
		slog.Debug("gatedPairedBus: holding snapshot delivery",
			"target", target, "origin", notify.GetOrigin())
		b.mu.Unlock()

		return nil, nil
	}
	b.mu.Unlock()

	return dest.HandleRemote(notify)
}

// shouldHold decides whether a notify is a verdict-carrying snapshot
// the bus is configured to hold for this target. Bus mu must be held.
func shouldHold(notify *pb.OffsetNotify, holding bool) bool {
	if !holding {
		return false
	}

	if notify.EffectData == nil {
		return false
	}
	// Parse wire format.
	if len(notify.GetEffectData()) < 4 {
		return false
	}

	keyLen := int(notify.GetEffectData()[0]) |
		int(notify.GetEffectData()[1])<<8 |
		int(notify.GetEffectData()[2])<<16 |
		int(notify.GetEffectData()[3])<<24
	if keyLen < 0 || 4+keyLen > len(notify.GetEffectData()) {
		return false
	}

	protoData := notify.GetEffectData()[4+keyLen:]

	eff := &pb.Effect{}
	if err := effects.UnmarshalEffect(protoData, eff); err != nil {
		return false
	}

	snap := eff.GetSnapshot()
	if snap == nil {
		return false
	}

	return len(snap.GetTxnVerdicts()) > 0
}

// gatedBroadcaster is the per-engine view of the bus that satisfies the
// effects.Broadcaster interface.
type gatedBroadcaster struct {
	bus   *gatedPairedBus
	self  pb.NodeID
	peer  pb.NodeID
	peers []pb.NodeID
}

func newGatedBroadcaster(bus *gatedPairedBus, self, peer pb.NodeID) *gatedBroadcaster {
	return &gatedBroadcaster{
		bus:   bus,
		self:  self,
		peer:  peer,
		peers: []pb.NodeID{peer},
	}
}

func (g *gatedBroadcaster) Broadcast(notify *pb.OffsetNotify) {
	_, _ = g.bus.deliver(g.peer, notify)
}

func (g *gatedBroadcaster) BroadcastVerdict(notify *pb.OffsetNotify) {
	g.Broadcast(notify)
}

func (g *gatedBroadcaster) ReplicateAsync(notify *pb.OffsetNotify) func() error {
	_, err := g.bus.deliver(g.peer, notify)

	return func() error { return err }
}

func (g *gatedBroadcaster) ReplicateTo(notify *pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error) {
	return g.bus.deliver(target, notify)
}

func (g *gatedBroadcaster) destination(id pb.NodeID) *effects.Engine {
	g.bus.mu.Lock()
	defer g.bus.mu.Unlock()

	return g.bus.engines[id]
}

func (g *gatedBroadcaster) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error) {
	n := new(pb.OffsetNotify)
	if err := proto.Unmarshal(body, n); err != nil {
		return nil, err
	}

	return g.destination(target).HandleTransaction(n, func(accept func(*pb.FetchResponse) error) error {
		for _, record := range records {
			if err := accept(&pb.FetchResponse{Ref: record.GetOrigin(), EffectData: record.GetEffectData()}); err != nil {
				return err
			}
		}

		return nil
	})
}

func (g *gatedBroadcaster) FetchFromAnyForKey(key string, ref *pb.EffectRef, _ effects.FetchHint) ([]byte, error) {
	return NewEngineLogReader(g.destination(g.peer).EffectCache()).ReadEffectForKey(key, ref)
}

func (g *gatedBroadcaster) SubscribeAncestry(key string, n *pb.OffsetNotify, peer NodeId, history bool, have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error) (*pb.NackNotify, error) {
	dest := g.destination(peer)

	var reply *pb.NackNotify

	req := &pb.AncestryRequest{Key: []byte(key), Subscription: n, IncludeHistory: history}
	err := serveAncestry(req, NewEngineLogReader(dest.EffectCache()), NewEngineEffectHandler(dest), func(r *pb.AncestryResponse) error {
		if r.GetSubscription() != nil {
			reply = r.GetSubscription()

			return nil
		}

		tip := effects.Tip{r.GetRef().GetNodeId(), r.GetRef().GetOffset()}
		if have(tip) && !r.GetIsRoot() {
			return nil
		}

		return receive(tip, r.GetEffectData(), r.GetIsRoot())
	})

	return reply, err
}

func (g *gatedBroadcaster) FetchMissingAncestry(ctx context.Context, key string, root effects.Tip, _ []NodeId, acquired []effects.Tip, have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error) error {
	return NewEngineLogReader(g.destination(g.peer).EffectCache()).ReadFrontier(key, []effects.Tip{root}, acquired, func(r *pb.AncestryResponse) error {
		if err := ctx.Err(); err != nil {
			return err
		}

		tip := effects.Tip{r.GetRef().GetNodeId(), r.GetRef().GetOffset()}
		if have(tip) && !r.GetIsRoot() {
			return nil
		}

		return receive(tip, r.GetEffectData(), r.GetIsRoot())
	})
}

func (g *gatedBroadcaster) PeerIDs() []pb.NodeID          { return g.peers }
func (g *gatedBroadcaster) AllRegionPeersReachable() bool { return true }
func (g *gatedBroadcaster) InMajorityPartition() bool     { return true }

// ---------- the test ----------

// extractOrderedIDs returns the element IDs of an ordered ReducedEffect in
// reduction order. A nil reduced or non-ordered result yields nil.
func extractOrderedIDs(r *pb.ReducedEffect) []string {
	if r == nil {
		return nil
	}

	if r.GetCollection() != pb.CollectionKind_ORDERED {
		return nil
	}

	ids := make([]string, 0, len(r.GetOrderedElements()))
	for _, el := range r.GetOrderedElements() {
		if el == nil || el.GetData() == nil {
			continue
		}

		ids = append(ids, string(el.GetData().GetId()))
	}

	return ids
}

func orderedTailInsert(id string, value []byte) *pb.DataEffect {
	return &pb.DataEffect{
		Op:         pb.EffectOp_INSERT_OP,
		Merge:      pb.MergeRule_LAST_WRITE_WINS,
		Collection: pb.CollectionKind_ORDERED,
		Placement:  pb.Placement_PLACE_TAIL,
		Id:         []byte(id),
		Value:      &pb.DataEffect_Raw{Raw: value},
	}
}

// Replay the held verdict from Jepsen run 26373595271. A commits before
// B starts. Only the ordered case delivers A's verdict before B reads.
func TestInTxnReadObservesInconsistentSnapshotAcrossHorizon(t *testing.T) {
	if testing.Verbose() {
		previous := slog.SetLogLoggerLevel(slog.LevelDebug)

		t.Cleanup(func() { slog.SetLogLoggerLevel(previous) })
	}

	for _, mode := range []string{"read-read", "write-read", "read-write", "disjoint", "ordered", "original"} {
		t.Run(mode, func(t *testing.T) { replayHorizon(t, mode) })
	}
}

func replayHorizon(t *testing.T, mode string) {
	const (
		key    = "el-0"
		idBase = "base"
		idA    = "XA"
		idB    = "XB"
	)

	bus := newGatedPairedBus(t)

	// Both engines get a real broadcaster, which auto-inits horizon.
	engA := effects.NewEngine(effects.EngineConfig{
		NodeID: 1001, Modules: []any{policy.Config{DefaultMode: policy.UnsafeMode}}, // skip majority-partition gating
	})
	engB := effects.NewEngine(effects.EngineConfig{
		NodeID: 1002, Modules: []any{policy.Config{DefaultMode: policy.UnsafeMode}},
	})

	// Hook SetBroadcaster so the engines learn about each other via the
	// shim. Order matters slightly: registerEngine before SetBroadcaster
	// so any racy bootstrap path can resolve immediately.
	bus.registerEngine(engA)
	bus.registerEngine(engB)
	engA.SetBroadcaster(newGatedBroadcaster(bus, engA.NodeID(), engB.NodeID()))
	engB.SetBroadcaster(newGatedBroadcaster(bus, engB.NodeID(), engA.NodeID()))

	defer func() {
		_ = engA.Close()
		_ = engB.Close()
	}()

	// Step 1: baseline append of "base" via A, committed cluster-wide.
	// This guarantees both engines see a non-empty tip set on K via the
	// normal bootstrap + broadcast paths.
	ctxA := engA.NewContext()
	if err := ctxA.Emit(&pb.Effect{
		Key:  []byte(key),
		Kind: &pb.Effect_Data{Data: orderedTailInsert(idBase, []byte("v_base"))},
	}); err != nil {
		t.Fatalf("baseline emit on A: %v", err)
	}

	if err := ctxA.Flush(); err != nil {
		t.Fatalf("baseline flush on A: %v", err)
	}

	// Wait briefly for the baseline broadcast to settle on B (B was the
	// peer in A's broadcaster but A's flush is non-transactional, so the
	// data effect went through Broadcast which is synchronous in
	// our bus).
	var baseIDs []string

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r, tips, _, err := engB.GetSnapshot(key)
		if err == nil && len(tips) > 0 {
			baseIDs = extractOrderedIDs(r)
			if len(baseIDs) > 0 {
				break
			}
		}

		time.Sleep(20 * time.Millisecond)
	}

	t.Logf("B baseline read of %s: %v", key, baseIDs)

	if len(baseIDs) == 0 {
		t.Fatalf("setup: B should see at least the baseline element after A's broadcast")
	}

	// Step 2: arm the snapshot-hold gate so A's eventual verdict
	// snapshot doesn't promote A's bind out of horizon on B.
	bus.holdSnapshotsTo(engB.NodeID(), true)

	// A starts a txn that appends idA. A's flushTx will replicate the
	// bind to B (via the bus, synchronous), B's HandleRemote installs
	// the bind in HorizonSet (invisible) and returns NACK/ACK. A then
	// commits and broadcasts the verdict snapshot — held by the bus.
	ctxA2 := engA.NewContext()
	ctxA2.BeginTx()

	predicateWrite := func(c *effects.Context, row int64) {
		t.Helper()

		value := &pb.TypedValue{Kind: pb.TypedValue_INT, IntVal: row}
		if err := c.Emit(&pb.Effect{Key: []byte(key), Kind: &pb.Effect_Observation{Observation: &pb.ObservationEffect{
			Predicate: &pb.Predicate{Kind: pb.Predicate_CMP, Col: 0, Op: pb.PredicateCmpOp_CMP_EQ, Literal: value},
		}}}); err != nil {
			t.Fatal(err)
		}

		if err := c.Emit(&pb.Effect{Key: []byte(key), Kind: &pb.Effect_RowWrite{RowWrite: &pb.RowWriteEffect{
			Kind: pb.RowWriteEffect_INSERT, Columns: []*pb.TypedValue{value},
		}}}); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{idBase}

	switch mode {
	case "read-read", "read-write":
		if _, _, err := ctxA2.GetSnapshot(key); err != nil {
			t.Fatal(err)
		}
	case "disjoint":
		predicateWrite(ctxA2, 1)
	default:
		if err := ctxA2.Emit(&pb.Effect{
			Key: []byte(key), Kind: &pb.Effect_Data{Data: orderedTailInsert(idA, []byte("v_XA"))},
		}); err != nil {
			t.Fatal(err)
		}

		want = append(want, idA)
	}

	if err := ctxA2.Flush(); err != nil {
		t.Fatalf("A txn flush: %v", err)
	}

	// At this point: A committed locally; the verdict snapshot is held
	// in the bus's heldSnap for B. A's bind is in B's HorizonSet,
	// invisible. The 5s horizon-fallback timer hasn't fired yet.

	bus.mu.Lock()
	held := len(bus.heldSnap[engB.NodeID()])
	bus.mu.Unlock()

	if held == 0 {
		t.Fatal("expected A's verdict to be held")
	}

	ctxB := engB.NewContext()

	ctxB.BeginTx()
	defer ctxB.Abort()

	if mode == "disjoint" {
		predicateWrite(ctxB, 2)
	} else {
		observed := []string{idBase}

		if mode == "ordered" {
			bus.releaseHeldSnapshots(engB.NodeID())

			observed = want
		}

		before, tips, err := ctxB.GetSnapshot(key)
		if err != nil {
			t.Fatal(err)
		}

		if got := extractOrderedIDs(before); !slices.Equal(got, observed) {
			t.Fatalf("B read %v, want %v", got, observed)
		}

		t.Logf("B observed %v at %v", extractOrderedIDs(before), tips)

		if mode == "original" || mode == "read-write" || mode == "ordered" {
			if err := ctxB.Emit(&pb.Effect{
				Key: []byte(key), Kind: &pb.Effect_Data{Data: orderedTailInsert(idB, []byte("v_XB"))},
			}, tips); err != nil {
				t.Fatal(err)
			}

			pending, _, err := ctxB.GetSnapshot(key)
			if err != nil {
				t.Fatal(err)
			}

			if got := extractOrderedIDs(pending); !slices.Equal(got, append(observed, idB)) {
				t.Fatalf("B read after append = %v", got)
			}

			if mode == "ordered" {
				want = append(want, idB)
			}
		}
	}

	// B already responded to A. An incompatible bind must never be
	// published, even if a later NACK would make B abort.
	published := false

	engB.SetOnLocalEffect(func(_ effects.Tip, eff *pb.Effect) {
		if eff.GetTxnBind() != nil {
			published = true
		}
	})

	err := ctxB.Flush()

	engB.SetOnLocalEffect(nil)
	t.Logf("B published bind: %t", published)
	t.Logf("B flush result: %v", err)
	bus.releaseHeldSnapshots(engB.NodeID())

	if mode == "original" || mode == "write-read" || mode == "read-write" {
		if published {
			t.Error("B published a competing bind after responding to A")
		}

		if !errors.Is(err, effects.ErrTxnAborted) {
			t.Fatalf("expected B to abort, got %v", err)
		}
	} else if err != nil {
		t.Fatalf("expected B to commit, got %v", err)
	}

	for _, peer := range []*effects.Engine{engA, engB} {
		result, _, _, readErr := peer.GetSnapshot(key)
		if readErr != nil {
			t.Fatal(readErr)
		}

		if got := extractOrderedIDs(result); !slices.Equal(got, want) {
			t.Errorf("node %d final list %v, want %v given B's read and flush result %v", peer.NodeID(), got, want, err)
		}
	}
}
