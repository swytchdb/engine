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

package cloud

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	dp "github.com/swytchdb/engine/cluster/proto/dataplane"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"google.golang.org/grpc"
)

type staticTipsClient struct {
	dp.DataPlaneClient

	response *dp.GetTipsResponse
}

func (c *staticTipsClient) GetTips(context.Context, *dp.GetTipsRequest, ...grpc.CallOption) (*dp.GetTipsResponse, error) {
	return c.response, nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// TestStopWaitsForInflightEnqueue pins the shutdown boundary: Stop must not
// observe an empty outbox and cancel the sender while a synchronous local-mint
// callback is already in flight but has not enqueued its effect yet.
func TestStopWaitsForInflightEnqueue(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs := &CloudSync{
		engine:      engine,
		keyNameKey:  DeriveKeyNameKey("shutdown-test-secret"),
		pending:     make(map[effects.Tip]pendingUpload),
		pendingKeys: make(map[string]*pendingKeyEntry),
		wake:        make(chan struct{}, 1),
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	enqueued := make(chan effects.Tip, 1)

	engine.SetOnLocalEffect(func(tip effects.Tip, eff *pb.Effect) {
		close(entered)
		<-release
		cs.handleLocalEffect(tip, eff)

		enqueued <- tip
	})

	emitDone := make(chan error, 1)

	go func() {
		ctx := engine.NewContext()
		if err := ctx.Emit(&pb.Effect{
			Key: []byte("shutdown-key"),
			Kind: &pb.Effect_Data{Data: &pb.DataEffect{
				Op:    pb.EffectOp_INSERT_OP,
				Value: &pb.DataEffect_Raw{Raw: []byte("value")},
			}},
		}); err != nil {
			emitDone <- err

			return
		}

		emitDone <- ctx.Flush()
	}()

	<-entered

	stopped := make(chan struct{})

	go func() {
		cs.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
		t.Fatal("Stop returned while a local-effect callback was still in flight")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)

	tip := <-enqueued
	cs.retire(tip) // stand in for the cloud ack so the drain can complete

	if err := <-emitDone; err != nil {
		t.Fatalf("emit: %v", err)
	}

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not finish after the in-flight enqueue drained")
	}
}

// filterFrame builds the bloom wire bytes a KeyFilter frame carries over the
// given PRF names.
func filterFrame(t *testing.T, names ...[]byte) []byte {
	t.Helper()

	b := effects.NewBloom(effects.BloomMinBytes)
	for _, n := range names {
		b.Set(n)
	}

	return b.Frame()
}

// TestCloudMayHoldGate covers the read-miss filter gate: open with no filter,
// closed for names absent from both chains, open for cloud-held names, and
// open for our own uploads even when the cloud's push doesn't reflect them yet.
func TestCloudMayHoldGate(t *testing.T) {
	keyNameKey := DeriveKeyNameKey("gate-test-secret")
	held := CloudKeyName(keyNameKey, []byte("held"))
	absent := CloudKeyName(keyNameKey, []byte("absent"))
	ours := CloudKeyName(keyNameKey, []byte("ours"))

	cs := &CloudSync{keyNameKey: keyNameKey}

	// No filter received yet: every name consults.
	if !cs.cloudMayHold(absent) {
		t.Fatal("gate must stay open before any filter frame arrives")
	}

	cs.handleFilter(&dp.KeyFilter{Filter: filterFrame(t, held)})

	if !cs.cloudMayHold(held) {
		t.Fatal("cloud-held name must pass the gate")
	}

	if cs.cloudMayHold(absent) {
		t.Fatal("name absent from the filter must free-miss")
	}

	// Our own upload stays consultable before the cloud's push reflects it.
	cs.filterMu.Lock()
	cs.filterOwn.add(ours)
	cs.filterMu.Unlock()

	if !cs.cloudMayHold(ours) {
		t.Fatal("own-uploaded name must pass the gate")
	}

	// A replacement frame wins wholesale, but own uploads remain visible.
	cs.handleFilter(&dp.KeyFilter{Filter: filterFrame(t, absent)})

	if !cs.cloudMayHold(absent) || cs.cloudMayHold(held) {
		t.Fatal("a new frame must replace the previous filter wholesale")
	}

	if !cs.cloudMayHold(ours) {
		t.Fatal("own uploads must survive a bulk replacement")
	}
}

// TestHandleFilterUndecodableKeepsPrevious: a garbage frame is dropped and the
// prior filter's verdicts stand.
func TestHandleFilterUndecodableKeepsPrevious(t *testing.T) {
	keyNameKey := DeriveKeyNameKey("gate-test-secret")
	held := CloudKeyName(keyNameKey, []byte("held"))

	cs := &CloudSync{keyNameKey: keyNameKey}
	cs.handleFilter(&dp.KeyFilter{Filter: filterFrame(t, held)})
	cs.handleFilter(&dp.KeyFilter{Filter: []byte{0xff, 0x00, 0xba, 0xad}})

	if !cs.cloudMayHold(held) {
		t.Fatal("undecodable frame must not replace the previous filter")
	}

	if cs.cloudMayHold(CloudKeyName(keyNameKey, []byte("absent"))) {
		t.Fatal("undecodable frame must not open the gate")
	}
}

// TestHandleMemberRemoveRoutesToHandler confirms a cloud-pushed MemberRemove
// response is applied through the wired handler rather than silently dropped.
func TestHandleMemberRemoveRoutesToHandler(t *testing.T) {
	cs := &CloudSync{}

	// No handler wired yet: the command is a no-op, not a panic.
	cs.handleMemberRemove(&dp.MemberRemove{NodeId: 7})

	// A nil callback stores a nil pointer and stays a no-op rather than
	// dereferencing a pointer to a nil func.
	cs.SetMemberRemoveHandler(nil)
	cs.handleMemberRemove(&dp.MemberRemove{NodeId: 8})

	var got uint64

	cs.SetMemberRemoveHandler(func(nodeID uint64) { got = nodeID })
	cs.handleMemberRemove(&dp.MemberRemove{NodeId: 42})

	if got != 42 {
		t.Fatalf("member remove not routed to handler: got node_id %d, want 42", got)
	}
}

// TestOwnFilterGrowth: the own-uploads filter doubles as it fills and never
// loses a name across doublings — a false negative would free-miss a key
// whose upload the cloud frame doesn't cover yet.
func TestOwnFilterGrowth(t *testing.T) {
	var f ownFilter

	const n = 10_000 // enough to force several doublings from the 4KB floor

	names := make([][]byte, n)
	for i := range n {
		names[i] = []byte{byte(i), byte(i >> 8), 'o', 'w', 'n'}
		f.add(names[i])
	}

	if len(f.blooms) < 2 {
		t.Fatalf("expected the filter to grow, still %d bloom(s)", len(f.blooms))
	}

	for i, name := range names {
		if !f.has(effects.BloomHash(name)) {
			t.Fatalf("false negative for name %d after growth", i)
		}
	}
}

// TestPendingTipsIndex covers the outbox's per-key tip index: enqueue makes a
// key's un-acked tips visible to the read-miss path, retire removes them, and
// the last retire clears the key entirely.
func TestPendingTipsIndex(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs := &CloudSync{
		engine:      engine,
		keyNameKey:  DeriveKeyNameKey("outbox-test-secret"),
		pending:     make(map[effects.Tip]pendingUpload),
		pendingKeys: make(map[string]*pendingKeyEntry),
		wake:        make(chan struct{}, 1),
	}

	effA := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("k")), Key: []byte("k")}
	effB := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("k")), Key: []byte("k")}
	tipA := effects.Tip{1, 10}
	tipB := effects.Tip{1, 11}

	if err := engine.EffectCache().PutSized(tipA, effA, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	if err := engine.EffectCache().PutSized(tipB, effB, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	cs.handleLocalEffect(tipA, effA)
	cs.handleLocalEffect(tipB, effB)

	if got := cs.pendingTipsFor(keytrie.LogicalAddress("k")); len(got) != 2 {
		t.Fatalf("expected both un-acked tips on k, got %v", got)
	}

	cs.retire(tipA)

	if got := cs.pendingTipsFor(keytrie.LogicalAddress("k")); len(got) != 1 || got[0] != tipB {
		t.Fatalf("expected only %v after retiring %v, got %v", tipB, tipA, got)
	}

	cs.retire(tipB)

	if got := cs.pendingTipsFor(keytrie.LogicalAddress("k")); got != nil {
		t.Fatalf("expected no pending tips after full retire, got %v", got)
	}

	if len(cs.pendingKeys) != 0 {
		t.Fatal("pendingKeys entry should be removed with its last tip")
	}

	if cs.pending != nil || cs.pendingKeys != nil || cs.sendQ != nil {
		t.Fatal("drained outbox retained its backlog storage")
	}

	// A drained outbox must accept new work, including the key frontier,
	// after releasing its maps and any stale queued retries.
	cs.handleLocalEffect(tipA, effA)

	if got := cs.pendingTipsFor(keytrie.LogicalAddress("k")); len(got) != 1 || got[0] != tipA {
		t.Fatalf("expected re-enqueued tip after drain, got %v", got)
	}

	cs.retire(tipA)
}

// TestOutboxPinsKeyUntilDrained: the outbox holds a do-not-evict pin on a key
// from its first un-acked upload to its last ack — evicting mid-flight would
// unsubscribe and drop the tips while this node holds the only copy, hiding
// committed data from every reader in the cluster.
func TestOutboxPinsKeyUntilDrained(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs := &CloudSync{
		engine:      engine,
		keyNameKey:  DeriveKeyNameKey("pin-test-secret"),
		pending:     make(map[effects.Tip]pendingUpload),
		pendingKeys: make(map[string]*pendingKeyEntry),
		wake:        make(chan struct{}, 1),
	}

	// A real emit creates the key's index leaf, as it has always done by the
	// time handleLocalEffect fires in production.
	const key = "pinned-key"

	ectx := engine.NewContext()
	if err := ectx.Emit(&pb.Effect{
		Key: []byte(key),
		Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op:    pb.EffectOp_INSERT_OP,
			Value: &pb.DataEffect_Raw{Raw: []byte("v")},
		}},
	}); err != nil {
		t.Fatalf("emit: %v", err)
	}

	if err := ectx.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	effA := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte(key)), Key: []byte(key)}
	effB := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte(key)), Key: []byte(key)}
	tipA := effects.Tip{1, 1000}
	tipB := effects.Tip{1, 1001}

	if err := engine.EffectCache().PutSized(tipA, effA, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	if err := engine.EffectCache().PutSized(tipB, effB, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	cs.handleLocalEffect(tipA, effA)

	if !cs.pendingKeys[keytrie.LogicalAddress(key)].pinned {
		t.Fatal("first enqueue on a live key must take the eviction pin")
	}

	cs.handleLocalEffect(tipB, effB)

	cs.retire(tipA)

	if _, held := cs.pendingKeys[keytrie.LogicalAddress(key)]; !held {
		t.Fatal("key entry must survive while a tip is still un-acked")
	}
	// The last retire must UnpinKey exactly once — a second release would
	// underflow the leaf's pin count and panic.
	cs.retire(tipB)

	// Balanced count check: a fresh pin/unpin cycle on the drained key panics
	// if the drain under- or over-released.
	if !engine.PinKey(key) {
		t.Fatal("key leaf disappeared after drain")
	}

	engine.UnpinKey(key)

	// A key with no live leaf (the eviction path's own unsubscribe mint):
	// enqueue takes no pin, drain releases none.
	ghost := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("never-indexed")), Key: []byte("never-indexed")}

	ghostTip := effects.Tip{1, 1002}
	if err := engine.EffectCache().PutSized(ghostTip, ghost, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	cs.handleLocalEffect(ghostTip, ghost)

	if cs.pendingKeys[keytrie.LogicalAddress("never-indexed")].pinned {
		t.Fatal("enqueue on a leafless key must not claim a pin")
	}

	cs.retire(ghostTip)
}

// TestSubscriptionMintDoesNotOpenGate: ensureSubscribed mints a
// SubscriptionEffect on every read of an absent key, moments before that read
// reaches the cloudMayHold gate. The mint must upload (the DAG needs the blob
// for dep-references) but must NOT enter filterOwn — otherwise every
// first-touch read opens its own gate and consults the cloud for a stateless
// chain.
func TestSubscriptionMintDoesNotOpenGate(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	keyNameKey := DeriveKeyNameKey("sub-gate-test-secret")
	cs := &CloudSync{
		engine:      engine,
		keyNameKey:  keyNameKey,
		pending:     make(map[effects.Tip]pendingUpload),
		pendingKeys: make(map[string]*pendingKeyEntry),
		wake:        make(chan struct{}, 1),
	}
	// The cloud has pushed an (empty) filter — the gate is armed.
	cs.handleFilter(&dp.KeyFilter{Filter: filterFrame(t)})

	sub := &pb.Effect{
		Key: []byte("k"), IKey: keytrie.LogicalAddressBytes([]byte("k")),
		Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 1}},
	}

	tip := effects.Tip{1, 10}
	if err := engine.EffectCache().PutSized(tip, sub, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	cs.handleLocalEffect(tip, sub)

	if cs.cloudMayHold(CloudKeyName(keyNameKey, []byte("k"))) {
		t.Fatal("a subscription mint must not open the read-miss gate for its key")
	}

	if got := cs.pendingTipsFor(keytrie.LogicalAddress("k")); len(got) != 1 || got[0] != tip {
		t.Fatalf("the subscription must still upload, got outbox tips %v", got)
	}

	data := &pb.Effect{
		Key: []byte("k"), IKey: keytrie.LogicalAddressBytes([]byte("k")),
		Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op:    pb.EffectOp_INSERT_OP,
			Value: &pb.DataEffect_Raw{Raw: []byte("v")},
		}},
	}

	dataTip := effects.Tip{1, 11}
	if err := engine.EffectCache().PutSized(dataTip, data, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	cs.handleLocalEffect(dataTip, data)

	if !cs.cloudMayHold(CloudKeyName(keyNameKey, []byte("k"))) {
		t.Fatal("a data mint must open the gate for its key")
	}
}

func TestDiscoverySkipsOnlyDependencyLessSubscriptions(t *testing.T) {
	plainSub := &pb.Effect{
		Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{}},
	}
	unsub := &pb.Effect{
		Deps: []*pb.EffectRef{{NodeId: 7, Offset: 3}},
		Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{
			Unsubscribe: true,
		}},
	}
	data := &pb.Effect{Kind: &pb.Effect_Data{Data: &pb.DataEffect{}}}

	if !discoverySkipsTip(plainSub) {
		t.Fatal("dependency-less subscription must not keep the LCA queue open")
	}

	if discoverySkipsTip(unsub) {
		t.Fatal("unsubscribe dependencies must remain reachable from the cloud frontier")
	}

	if discoverySkipsTip(data) {
		t.Fatal("data tip was mistaken for subscription metadata")
	}
}

// TestDiscoverMembersNormalizesCandidateMarkersBeforeMissingVerdict pins the
// Cloud tips contract: returned refs are marker candidates, not authoritative
// logical tips. A stale marker whose blob is gone must not poison discovery
// when a readable state snapshot candidate dep-references and supersedes it.
func TestDiscoverMembersNormalizesCandidateMarkersBeforeMissingVerdict(t *testing.T) {
	enc, err := effects.NewEncryptorFromIKM([]byte("candidate-frontier-test-ikm"))
	if err != nil {
		t.Fatalf("encryptor: %v", err)
	}

	stale := effects.Tip{77, 1}
	realTip := effects.Tip{88, 2}
	wantState := &pb.ReducedEffect{
		Collection: pb.CollectionKind_SCALAR,
		Scalar: &pb.DataEffect{
			Collection: pb.CollectionKind_SCALAR,
			Value:      &pb.DataEffect_Raw{Raw: []byte("membership-state")},
		},
	}
	realEff := &pb.Effect{
		Key:  []byte("__swytch:members"),
		Deps: []*pb.EffectRef{{NodeId: stale[0], Offset: stale[1]}},
		Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: wantState}},
	}
	cs := &CloudSync{
		enc:        enc,
		keyNameKey: DeriveKeyNameKey("candidate-frontier-test-secret"),
		folder:     "test-folder",
	}

	realEnv, err := cs.buildEnvelope(realTip, realEff)
	if err != nil {
		t.Fatalf("build envelope: %v", err)
	}

	cs.client = &staticTipsClient{response: &dp.GetTipsResponse{Keys: []*dp.KeyTips{{
		Tips: []*dp.EffectRef{
			{NodeId: stale[0], Offset: stale[1]},
			{NodeId: realTip[0], Offset: realTip[1]},
		},
		Closure: []*dp.Effect{realEnv},
	}}}}
	missingFetches := 0
	cs.httpClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		missingFetches++

		return &http.Response{
			StatusCode: http.StatusNotFound,
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     make(http.Header),
		}, nil
	})}

	got, err := cs.DiscoverMembers(context.Background(), "__swytch:members")
	if err != nil {
		t.Fatalf("discover members: %v", err)
	}

	if got == nil || got.GetScalar() == nil || string(got.GetScalar().GetRaw()) != "membership-state" {
		t.Fatalf("discovered state = %v, want snapshot scalar %q", got, "membership-state")
	}

	if missingFetches != 1 {
		t.Fatalf("missing stale marker fetched %d times, want one normalization probe", missingFetches)
	}
}

// TestDiscoverMembersUnreadableBranchErrorsInsteadOfForkChoice: two sibling
// candidates each dep-reference the same hole, so both readable alone but
// jointly unreadable. Cloud is storage, not a source of truth, so there is no
// client-side fork choice over its markers — DiscoverMembers must fail loudly
// on the hole instead of picking a winner, leaving healing to Cloud's own
// billing sweep.
func TestDiscoverMembersUnreadableBranchErrorsInsteadOfForkChoice(t *testing.T) {
	enc, err := effects.NewEncryptorFromIKM([]byte("candidate-fork-test-ikm"))
	if err != nil {
		t.Fatalf("encryptor: %v", err)
	}

	hole := effects.Tip{99, 1}
	first := effects.Tip{100, 2}
	second := effects.Tip{101, 2}
	snapshot := func(value string, forkHash []byte) *pb.Effect {
		return &pb.Effect{
			Key:            []byte("__swytch:members"),
			ForkChoiceHash: forkHash,
			Deps:           []*pb.EffectRef{{NodeId: hole[0], Offset: hole[1]}},
			Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{
				Collection: pb.CollectionKind_SCALAR,
				Scalar: &pb.DataEffect{
					Collection: pb.CollectionKind_SCALAR,
					Value:      &pb.DataEffect_Raw{Raw: []byte(value)},
				},
			}}},
		}
	}
	firstEff := snapshot("first", make([]byte, 32))
	secondEff := snapshot("second", bytes.Repeat([]byte{0xff}, 32))
	cs := &CloudSync{
		enc:        enc,
		keyNameKey: DeriveKeyNameKey("candidate-fork-test-secret"),
		folder:     "test-folder",
	}

	firstEnv, err := cs.buildEnvelope(first, firstEff)
	if err != nil {
		t.Fatalf("build first envelope: %v", err)
	}

	secondEnv, err := cs.buildEnvelope(second, secondEff)
	if err != nil {
		t.Fatalf("build second envelope: %v", err)
	}

	cs.client = &staticTipsClient{response: &dp.GetTipsResponse{Keys: []*dp.KeyTips{{
		Tips: []*dp.EffectRef{
			{NodeId: first[0], Offset: first[1]},
			{NodeId: second[0], Offset: second[1]},
		},
		Closure: []*dp.Effect{firstEnv, secondEnv},
	}}}}
	cs.httpClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     make(http.Header),
		}, nil
	})}

	_, err = cs.DiscoverMembers(context.Background(), "__swytch:members")
	if !errors.Is(err, effects.ErrCDNBlobMissing) {
		t.Fatalf("discover members over a jointly unreadable frontier: got err=%v, want an ErrCDNBlobMissing-wrapped error", err)
	}
}

// TestCloudTipsGatedSkipsRPC: a filter-negative CloudTips returns nil without
// touching the network — the nil client proves it, since any RPC attempt
// would panic.
func TestCloudTipsGatedSkipsRPC(t *testing.T) {
	keyNameKey := DeriveKeyNameKey("gate-test-secret")
	cs := &CloudSync{keyNameKey: keyNameKey}
	cs.handleFilter(&dp.KeyFilter{Filter: filterFrame(t, CloudKeyName(keyNameKey, []byte("held")))})

	tips, sidecar, missing, err := cs.CloudTips(context.Background(), "absent")
	if err != nil {
		t.Fatalf("gated CloudTips errored: %v", err)
	}

	if tips != nil || sidecar != nil || missing != nil {
		t.Fatalf("gated CloudTips returned tips: %v (sidecar %v, missing %v)", tips, sidecar, missing)
	}
}

// TestCloudTipsSurfacesMissing: GetTips' own missing report must pass through
// CloudTips unchanged, so the engine's classify step can skip a redundant CDN
// round-trip for a tip Cloud has already told us it does not hold.
func TestCloudTipsSurfacesMissing(t *testing.T) {
	keyNameKey := DeriveKeyNameKey("missing-report-secret")
	name := CloudKeyName(keyNameKey, []byte("k"))
	readable := &dp.EffectRef{NodeId: 7, Offset: 1}
	holed := &dp.EffectRef{NodeId: 9, Offset: 4}

	cs := &CloudSync{
		keyNameKey: keyNameKey,
		client: &staticTipsClient{response: &dp.GetTipsResponse{Keys: []*dp.KeyTips{{
			Key:     name,
			Tips:    []*dp.EffectRef{readable, holed},
			Missing: []*dp.EffectRef{holed},
		}}}},
	}
	cs.handleFilter(&dp.KeyFilter{Filter: filterFrame(t, name)})

	tips, _, missing, err := cs.CloudTips(context.Background(), "k")
	if err != nil {
		t.Fatalf("CloudTips: %v", err)
	}

	wantTips := []effects.Tip{{readable.GetNodeId(), readable.GetOffset()}, {holed.GetNodeId(), holed.GetOffset()}}
	if !slices.Equal(tips, wantTips) {
		t.Fatalf("tips = %v, want %v", tips, wantTips)
	}

	wantMissing := []effects.Tip{{holed.GetNodeId(), holed.GetOffset()}}
	if !slices.Equal(missing, wantMissing) {
		t.Fatalf("missing = %v, want %v", missing, wantMissing)
	}
}

// sequencedTipsClient serves a scripted sequence of GetTips responses, one
// per call, holding on the last entry once exhausted.
type sequencedTipsClient struct {
	dp.DataPlaneClient

	responses []*dp.GetTipsResponse
	err       error
	call      int
}

func (c *sequencedTipsClient) GetTips(context.Context, *dp.GetTipsRequest, ...grpc.CallOption) (*dp.GetTipsResponse, error) {
	if c.err != nil {
		return nil, c.err
	}

	resp := c.responses[c.call]
	if c.call < len(c.responses)-1 {
		c.call++
	}

	return resp, nil
}

// With no fetch source, closure cannot establish availability. Keep the key
// scheduled until GetTips supplies a complete response that requires no fetch.
func TestReconcileRetriesUnavailableClosure(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	keyNameKey := DeriveKeyNameKey("reconcile-test-secret")
	name := CloudKeyName(keyNameKey, []byte("k"))
	holedRef := &dp.EffectRef{NodeId: 9, Offset: 4}

	client := &sequencedTipsClient{responses: []*dp.GetTipsResponse{
		{Keys: []*dp.KeyTips{{Key: name, Tips: []*dp.EffectRef{holedRef}, Missing: []*dp.EffectRef{holedRef}}}},
		{Keys: []*dp.KeyTips{{Key: name}}},
	}}
	cs := &CloudSync{
		engine:     engine,
		keyNameKey: keyNameKey,
		client:     client,
		reconcile:  map[string]struct{}{keytrie.LogicalAddress("k"): {}},
		ctx:        context.Background(),
	}

	cs.reconcileBatch([]string{keytrie.LogicalAddress("k")})

	if got := cs.reconcileKeys(); !slices.Equal(got, []string{keytrie.LogicalAddress("k")}) {
		t.Fatalf("reconcile set after an unavailable closure = %v, want [k]", got)
	}

	cs.reconcileBatch([]string{keytrie.LogicalAddress("k")})

	if got := cs.reconcileKeys(); got != nil {
		t.Fatalf("reconcile set after a complete empty response = %v, want empty", got)
	}
}

// TestFetchEffectServesOutbox pins the outbox-before-CDN order in fetchEffect:
// an un-acked mint's bytes come from cs.pending, with no HTTP attempt — the
// CDN cannot hold an effect that hasn't been uploaded, and a read that lands
// here (evicted key whose frontier is an outbox tip) must not fail on a 404
// the process can answer itself.
func TestFetchEffectServesOutbox(t *testing.T) {
	tip := effects.Tip{7, 42}
	want := &pb.Effect{Key: []byte("k")}
	cs := &CloudSync{
		pending: map[effects.Tip]pendingUpload{tip: {effect: want}},
		// No httpClient: reaching for the CDN would nil-panic, which is the
		// test's proof that the outbox short-circuits the fetch.
	}

	got, err := cs.fetchEffect(context.Background(), tip)
	if err != nil {
		t.Fatalf("fetchEffect: %v", err)
	}

	if got != want {
		t.Fatalf("fetchEffect returned %v, want the outbox effect", got)
	}
}

// TestBuildEnvelopeDeclaresRawSize pins raw_size to the pre-seal marshal
// length. The cloud bills this field, and it must not move with compression
// or seal overhead — the payload here is highly compressible precisely so the
// sealed length diverges from the raw one.
func TestBuildEnvelopeDeclaresRawSize(t *testing.T) {
	enc, err := effects.NewEncryptorFromIKM([]byte("raw-size-test-ikm"))
	if err != nil {
		t.Fatalf("encryptor: %v", err)
	}

	cs := &CloudSync{keyNameKey: DeriveKeyNameKey("raw-size-secret"), enc: enc}

	eff := &pb.Effect{
		Key: []byte("k"),
		Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op:    pb.EffectOp_INSERT_OP,
			Value: &pb.DataEffect_Raw{Raw: make([]byte, 4096)},
		}},
	}

	raw, err := effects.MarshalEffect(eff)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	env, err := cs.buildEnvelope(effects.Tip{1, 2}, eff)
	if err != nil {
		t.Fatalf("buildEnvelope: %v", err)
	}

	if env.GetRawSize() != uint64(len(raw)) {
		t.Fatalf("raw_size = %d, want pre-seal length %d", env.GetRawSize(), len(raw))
	}

	if uint64(len(env.GetRawEffect())) == env.GetRawSize() {
		t.Fatal("sealed length equals raw_size; the test payload no longer exercises the divergence")
	}
}

// ancestrySync builds a CloudSync over a locally-authored chain root <- mid <-
// ours, where only the newest mint reaches OnLocalEffect.
func ancestrySync(t *testing.T, engine *effects.Engine) (*CloudSync, effects.Tip, effects.Tip, effects.Tip, *pb.Effect) {
	t.Helper()

	enc, err := effects.NewEncryptorFromIKM([]byte("ancestry-test-ikm"))
	if err != nil {
		t.Fatalf("encryptor: %v", err)
	}

	cs := &CloudSync{
		engine:      engine,
		enc:         enc,
		keyNameKey:  DeriveKeyNameKey("ancestry-secret"),
		pending:     make(map[effects.Tip]pendingUpload),
		pendingKeys: make(map[string]*pendingKeyEntry),
		wake:        make(chan struct{}, 1),
	}

	localNode := uint64(engine.NodeID())
	root, mid, ours := effects.Tip{localNode, 1}, effects.Tip{localNode, 2}, effects.Tip{localNode, 3}
	rootEff := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("k")), Key: []byte("k")}
	midEff := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("k")), Key: []byte("k"), Deps: []*pb.EffectRef{{NodeId: root[0], Offset: root[1]}}}
	oursEff := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("k")), Key: []byte("k"), Deps: []*pb.EffectRef{{NodeId: mid[0], Offset: mid[1]}}}

	if err := engine.EffectCache().PutSized(root, rootEff, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	if err := engine.EffectCache().PutSized(mid, midEff, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	if err := engine.EffectCache().PutSized(ours, oursEff, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	return cs, root, mid, ours, oursEff
}

// TestUnsentAncestryUploads verifies that a local mint carries the locally-
// authored history Cloud may not have seen yet.
func TestUnsentAncestryUploads(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs, root, mid, ours, oursEff := ancestrySync(t, engine)

	cs.handleLocalEffect(ours, oursEff)

	// The emit path walks one dep level; chasing the rest of the closure there
	// would put an unbounded walk inside every write.
	if _, queued := cs.pending[mid]; !queued {
		t.Fatal("the mint's own dep must be enqueued on the emit path")
	}

	if _, queued := cs.pending[root]; queued {
		t.Fatal("the deeper ancestor must wait for the send-path walk")
	}

	for range 8 {
		if _, ok := cs.nextEnvelope(); !ok {
			break
		}
	}

	if _, queued := cs.pending[root]; !queued {
		t.Fatal("draining the outbox must complete the ancestry closure")
	}

	// Ancestors are interior nodes of someone else's chain, not this node's
	// frontier: answering a read-miss with them would name an effect and its
	// own ancestor as the key's tips.
	got := cs.pendingTipsFor(keytrie.LogicalAddress("k"))
	if len(got) != 1 || got[0] != ours {
		t.Fatalf("outbox frontier on k = %v, want only the local mint %v", got, ours)
	}
}

func TestForeignDependenciesRequireExplicitCloudFetch(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs, _, _, ours, oursEff := ancestrySync(t, engine)
	foreignNode := uint64(engine.NodeID()) ^ 1
	foreignRoot := effects.Tip{foreignNode, 1}
	foreignDep := effects.Tip{foreignNode, 2}
	rootEff := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("k")), Key: []byte("k")}

	depEff := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("k")), Key: []byte("k"), Deps: []*pb.EffectRef{{NodeId: foreignRoot[0], Offset: foreignRoot[1]}}}
	if err := engine.EffectCache().PutSized(foreignRoot, rootEff, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	if err := engine.EffectCache().PutSized(foreignDep, depEff, 64); err != nil {
		t.Fatalf("PutSized: %v", err)
	}

	oursEff.Deps = []*pb.EffectRef{{NodeId: foreignDep[0], Offset: foreignDep[1]}}

	cs.handleLocalEffect(ours, oursEff)

	if _, queued := cs.pending[foreignDep]; queued {
		t.Fatal("foreign dependency entered the outbox without a Cloud fetch")
	}

	if _, queued := cs.pending[foreignRoot]; queued {
		t.Fatal("foreign ancestry entered the outbox without a Cloud fetch")
	}

	if env, ok := cs.nextEnvelope(); !ok {
		t.Fatal("local mint was not queued")
	} else if got := (effects.Tip{env.GetId().GetNodeId(), env.GetId().GetOffset()}); got != ours {
		t.Fatalf("first upload = %v, want local mint %v", got, ours)
	}

	cs.handleFetch(&dp.FetchRequest{Ref: &dp.EffectRef{NodeId: foreignDep[0], Offset: foreignDep[1]}})

	if _, queued := cs.pending[foreignDep]; !queued {
		t.Fatal("explicitly requested foreign dependency did not enter the outbox")
	}

	env, ok := cs.nextEnvelope()
	if !ok {
		t.Fatal("explicitly requested foreign dependency was not sent")
	}

	if got := (effects.Tip{env.GetId().GetNodeId(), env.GetId().GetOffset()}); got != foreignDep {
		t.Fatalf("fetch reply = %v, want exactly %v", got, foreignDep)
	}

	if _, queued := cs.pending[foreignRoot]; queued {
		t.Fatal("fetch reply recursively queued a dependency Cloud did not request")
	}
}

// TestUnsentAncestryUploadsOldestFirst covers the shutdown-sensitive ordering:
// the cloud must see root and mid before it sees the new head that names them.
// Sending head-first lets the cloud advertise a dangling frontier if this node
// exits as the last holder before the ancestry backfill completes.
func TestUnsentAncestryUploadsOldestFirst(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs, root, mid, ours, oursEff := ancestrySync(t, engine)

	cs.handleLocalEffect(ours, oursEff)

	got := make([]effects.Tip, 0, 3)

	for range 3 {
		env, ok := cs.nextEnvelope()
		if !ok {
			t.Fatalf("outbox ended after %d envelopes", len(got))
		}

		got = append(got, effects.Tip{env.GetId().GetNodeId(), env.GetId().GetOffset()})
		cs.handleAck(&dp.WriteAck{Id: env.GetId(), Ok: true})
	}

	want := []effects.Tip{root, mid, ours}
	if !slices.Equal(got, want) {
		t.Fatalf("upload order = %v, want oldest-first %v", got, want)
	}
}

// TestUnsentAncestryWaitsForParentAck covers the distinction between send
// order and Cloud commit order. Cloud pipelines one stream through a shared
// worker pool, so merely putting root before child on the wire still lets the
// child's dependency check win the race. The child must remain queued until
// the parent is durably ACKed.
func TestUnsentAncestryWaitsForParentAck(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs, root, mid, ours, oursEff := ancestrySync(t, engine)

	cs.handleLocalEffect(ours, oursEff)

	assertNext := func(want effects.Tip) *dp.Effect {
		t.Helper()

		env, ok := cs.nextEnvelope()
		if !ok {
			t.Fatalf("outbox ended before %v", want)
		}

		got := effects.Tip{env.GetId().GetNodeId(), env.GetId().GetOffset()}
		if got != want {
			t.Fatalf("next upload = %v, want %v", got, want)
		}

		return env
	}

	rootEnv := assertNext(root)
	if env, ok := cs.nextEnvelope(); ok {
		t.Fatalf("uploaded %v before parent %v was ACKed", env.GetId(), root)
	}

	cs.handleAck(&dp.WriteAck{Id: rootEnv.GetId(), Ok: true})

	midEnv := assertNext(mid)
	if env, ok := cs.nextEnvelope(); ok {
		t.Fatalf("uploaded %v before parent %v was ACKed", env.GetId(), mid)
	}

	cs.handleAck(&dp.WriteAck{Id: midEnv.GetId(), Ok: true})
	assertNext(ours)
}

// TestUnsentAncestryReconnectOrderDoesNotStrand covers runStream rebuilding
// sendQ from a map in arbitrary order. If the last item inspected discovers a
// deeper ancestor, that newly queued work must remain in the current scan;
// there is no ACK yet to wake another one.
func TestUnsentAncestryReconnectOrderDoesNotStrand(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs, root, mid, ours, oursEff := ancestrySync(t, engine)

	cs.handleLocalEffect(ours, oursEff)
	cs.mu.Lock()
	cs.sendQ = []effects.Tip{ours, mid}
	cs.mu.Unlock()

	env, ok := cs.nextEnvelope()
	if !ok {
		t.Fatal("adverse reconnect order stranded newly discovered ancestry")
	}

	if got := (effects.Tip{env.GetId().GetNodeId(), env.GetId().GetOffset()}); got != root {
		t.Fatalf("first upload after reconnect = %v, want root %v", got, root)
	}
}

// TestFetchReplyUsesAckGatedOutbox ensures a Cloud-requested effect takes the
// pinned, retryable path but does not recursively queue refs Cloud did not ask
// for. The dataplane lands the requested repair and asks for deeper holes itself.
func TestFetchReplyUsesAckGatedOutbox(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs, root, mid, ours, _ := ancestrySync(t, engine)

	cs.handleFetch(&dp.FetchRequest{Ref: &dp.EffectRef{NodeId: ours[0], Offset: ours[1]}})

	assertNext := func(want effects.Tip) *dp.Effect {
		t.Helper()

		env, ok := cs.nextEnvelope()
		if !ok {
			t.Fatalf("fetch outbox ended before %v", want)
		}

		got := effects.Tip{env.GetId().GetNodeId(), env.GetId().GetOffset()}
		if got != want {
			t.Fatalf("next fetch upload = %v, want %v", got, want)
		}

		return env
	}

	oursEnv := assertNext(ours)

	if _, queued := cs.pending[mid]; queued {
		t.Fatal("fetch reply recursively queued its direct dependency")
	}

	if _, queued := cs.pending[root]; queued {
		t.Fatal("fetch reply recursively queued deeper ancestry")
	}

	cs.handleAck(&dp.WriteAck{Id: oursEnv.GetId(), Ok: true})
	cs.mu.Lock()
	pending := len(cs.pending)
	cs.mu.Unlock()

	if pending != 0 {
		t.Fatalf("fetch outbox retained %d effects after ACKs", pending)
	}
}

// TestCloudHeldAncestryStops: the cloud served the rehydrated part of this
// chain in the first place, so re-uploading it on every local write to the key
// is pure waste. Acks and cloud-served effects are the walk's stop rule.
func TestCloudHeldAncestryStops(t *testing.T) {
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	cs, root, mid, ours, oursEff := ancestrySync(t, engine)

	cs.markCloudHolds(mid)
	cs.handleLocalEffect(ours, oursEff)

	for range 8 {
		if _, ok := cs.nextEnvelope(); !ok {
			break
		}
	}

	if _, queued := cs.pending[mid]; queued {
		t.Fatal("an effect the cloud already holds must not be re-uploaded")
	}

	if _, queued := cs.pending[root]; queued {
		t.Fatal("the walk must stop at the first cloud-held ancestor, not walk past it")
	}
}

// TestTipGenSetRotation: the known-in-cloud set is bounded, and overflowing it
// may only cost a re-upload the cloud re-acks — never a skipped ancestor,
// which would leave exactly the hole the walk exists to close.
func TestTipGenSetRotation(t *testing.T) {
	var s tipGenSet
	for i := range cloudHasGenSize*2 + 1 {
		s.add(effects.Tip{1, uint64(i)})
	}

	if newest := (effects.Tip{1, cloudHasGenSize * 2}); !s.has(newest) {
		t.Fatalf("most recent add %v missing after rotation", newest)
	}

	if s.has(effects.Tip{1, 0}) {
		t.Fatal("the oldest generation should have been dropped")
	}

	if total := len(s.cur) + len(s.prev); total > 2*cloudHasGenSize {
		t.Fatalf("set holds %d tips, above the %d bound", total, 2*cloudHasGenSize)
	}
}

func TestCloudOutboxPublishesOnlyBoundProjections(t *testing.T) {
	effects.Hooks.Reset()
	t.Cleanup(effects.Hooks.Reset)
	engine := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	}()

	for _, k := range []string{"a", "b"} {
		if err := engine.Subscribe(k); err != nil {
			t.Fatal(err)
		}
	}

	cs := &CloudSync{engine: engine, keyNameKey: DeriveKeyNameKey("bind-outbox"), wake: make(chan struct{}, 1)}

	Module{engine: cs}.Register()

	for _, commit := range []bool{false, true} {
		tx := engine.NewContext()
		tx.BeginTx()

		if _, _, err := tx.GetSnapshot("a"); err != nil {
			t.Fatal(err)
		}

		if err := tx.Emit(&pb.Effect{Key: []byte("b"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_SCALAR,
			Value: &pb.DataEffect_Raw{Raw: []byte("new")},
		}}}); err != nil {
			t.Fatal(err)
		}

		if len(cs.pending) != 0 {
			t.Fatal("outbox retained private records")
		}

		if !commit {
			tx.Abort()

			continue
		}

		if err := tx.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	var bind effects.Tip

	for tip, upload := range cs.pending {
		if b := upload.effect.GetTxnBind(); b != nil {
			bind = tip

			for _, kb := range b.GetKeys() {
				id := effects.Tip{kb.GetNewTip().GetNodeId(), kb.GetNewTip().GetOffset()}
				if _, ok := cs.pending[id]; !ok {
					t.Errorf("missing bind ancestry %v", id)
				}
			}
		}
	}

	for _, k := range []string{"a", "b"} {
		found := false

		for _, tip := range cs.pendingTipsFor(keytrie.LogicalAddress(k)) {
			eff := cs.pending[tip].effect
			if eff.GetTxnId() != "" && eff.GetTxnBind() == nil {
				t.Errorf("outbox advertised standalone transaction record %v", tip)
			}

			found = found || tip == bind
		}

		if !found {
			t.Fatalf("outbox lost bind on %s", k)
		}
	}

	for tip := range cs.pending {
		if !cs.retire(tip) {
			t.Fatalf("failed to retire %v", tip)
		}
	}

	if len(cs.pendingKeys) != 0 {
		t.Fatal("outbox retained projection pins")
	}
}

func cloudTestWrite(key, value string) *pb.Effect {
	return &pb.Effect{Key: []byte(key), Kind: &pb.Effect_Data{Data: &pb.DataEffect{
		Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_LAST_WRITE_WINS, Collection: pb.CollectionKind_SCALAR,
		Value: &pb.DataEffect_Raw{Raw: []byte(value)},
	}}}
}

func TestCloudCannotReadPrivateWrites(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	}()

	cs := &CloudSync{
		engine: e, client: &staticTipsClient{response: &dp.GetTipsResponse{}},
		keyNameKey: DeriveKeyNameKey("local-test"), wake: make(chan struct{}, 1),
	}
	e.SetCloudReader(cs)

	e.SetOnLocalEffect(cs.handleLocalEffect)
	defer func() {
		e.SetOnLocalEffect(nil)

		for tip := range cs.pending {
			cs.retire(tip)
		}
	}()

	for _, key := range []string{"before-abort", "after-abort", "transaction"} {
		c := e.NewContext()
		if key == "transaction" {
			c.BeginTx()
		}

		if err := c.Emit(cloudTestWrite(key, "private")); err != nil {
			t.Fatal(err)
		}

		if key == "after-abort" {
			c.Abort()
		}

		if value, _, err := e.NewContext().GetSnapshot(key); err != nil || value != nil {
			t.Fatalf("reader of %s saw %v, %v", key, value, err)
		}

		c.Abort()

		for _, upload := range cs.pending {
			if upload.effect.GetData() != nil {
				t.Fatalf("outbox retained private write to %s", key)
			}
		}
	}
}

func TestCloudOutboxAncestryBeforePublicationCallback(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{NodeID: 1})
	defer func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	}()

	if err := e.Subscribe("k"); err != nil {
		t.Fatal(err)
	}

	cs := &CloudSync{engine: e, keyNameKey: DeriveKeyNameKey("reordering"), wake: make(chan struct{}, 1)}

	var first effects.Tip

	var delayed *pb.Effect
	// Deliver the second callback first. Both writes use the engine's
	// actual index so the second one has already consumed the first.
	e.SetOnLocalEffect(func(tip effects.Tip, eff *pb.Effect) {
		if delayed == nil {
			first, delayed = tip, eff

			return
		}

		cs.handleLocalEffect(tip, eff)
	})
	defer e.SetOnLocalEffect(nil)

	for _, value := range []string{"one", "two"} {
		c := e.NewContext()
		if err := c.Emit(cloudTestWrite("k", value)); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	key := keytrie.LogicalAddress("k")
	if _, ok := cs.pending[first]; !ok || slices.Contains(cs.pendingTipsFor(key), first) {
		t.Fatal("first write should be queued as ancestry")
	}

	cs.handleLocalEffect(first, delayed)

	if !slices.Contains(cs.pendingTipsFor(key), first) || len(cs.sendQ) != len(cs.pending) {
		t.Fatalf("promotion lost a publication or duplicated an upload: %v, %v", cs.pendingTipsFor(key), cs.sendQ)
	}

	for tip := range cs.pending {
		if !cs.retire(tip) {
			t.Fatalf("failed to retire %v", tip)
		}
	}

	if len(cs.pendingKeys) != 0 {
		t.Fatal("retained a key after all acknowledgements")
	}
}
