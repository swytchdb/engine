package cluster

import (
	"bytes"
	"context"
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

// Only the bind is sent eagerly. Both data branches must arrive through the
// real fetch/ancestry transport before the receiver can reconstruct the values.
func TestInternalAddressTransactionFetch(t *testing.T) {
	source, target := ancestryTestEngine(t), ancestryTestEngine(t)

	address := keytrie.InternalKey("animals", "root")
	if err := target.SubscribeInternal(address); err != nil {
		t.Fatal(err)
	}

	if err := target.Subscribe("animals"); err != nil {
		t.Fatal(err)
	}

	if err := target.Subscribe("counter"); err != nil {
		t.Fatal(err)
	}

	_, descriptorTips, _, err := target.GetSnapshot("animals")
	if err != nil {
		t.Fatal(err)
	}

	pms := startConfiguredNNodeCluster(t,
		[]EffectHandler{NewEngineEffectHandler(source), NewEngineEffectHandler(target)},
		[]LogReader{NewEngineLogReader(source.EffectCache()), NewEngineLogReader(target.EffectCache())},
		func(i int, pm *PeerManager) {
			if i == 1 {
				target.SetBroadcaster(pm)
			}
		}, source.NodeID(), target.NodeID())

	last, envelope := writeInternalTransaction(t, source, address)

	wire, err := effects.MarshalEffect(envelope)
	if err != nil {
		t.Fatal(err)
	}

	decoded := &pb.Effect{}
	if err := effects.UnmarshalEffect(wire, decoded); err != nil {
		t.Fatal(err)
	}

	// Logical addresses sort before graph addresses, regardless of emit order.
	canonical := keytrie.LogicalAddress("counter")
	if string(decoded.GetKey()) != "counter" || string(decoded.GetIKey()) != canonical {
		t.Fatalf("mixed bind key = %q, address = %q", decoded.GetKey(), decoded.GetIKey())
	}

	keys := decoded.GetTxnBind().GetKeys()
	if len(keys) != 2 || string(keys[0].GetKey()) != canonical || string(keys[1].GetKey()) != address {
		t.Fatalf("unexpected bind projections: %v", keys)
	}

	visited := make(map[effects.Tip]bool)

	if err := pms[1].FetchMissingAncestry(t.Context(), address, last, []pb.NodeID{source.NodeID()}, nil, func(effects.Tip) bool { return false }, func(tip effects.Tip, _ []byte, _ bool) error {
		visited[tip] = true

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if len(visited) < 2 {
		t.Fatal("graph ancestry omitted its data branch")
	}

	notify := effects.BuildOffsetNotify(source.NodeID(), last, envelope, wire, nil)
	if _, err := pms[0].ReplicateTo(notify, target.NodeID()); err != nil {
		t.Fatal(err)
	}

	// Receipt must acquire both branches even while the bind is invisible.
	for _, projection := range envelope.GetTxnBind().GetKeys() {
		ref := projection.GetNewTip()
		if _, ok := target.EffectCache().Get(effects.Tip{ref.GetNodeId(), ref.GetOffset()}); !ok {
			t.Fatalf("bind did not acquire %q", projection.GetKey())
		}
	}

	// Deliver the origin's decision without sending either value. A bare
	// bind does not tell a remote reader whether the transaction won.
	tips, err := source.NewContext().ObserveInternal(address)
	if err != nil || len(tips) != 1 {
		t.Fatalf("source graph tips = %v, error = %v", tips, err)
	}

	verdict, ok := source.EffectCache().Get(tips[0])

	snap := verdict.GetSnapshot()
	if !ok || snap.GetState() != nil || snap.GetTxnVerdicts()[envelope.GetTxnId()] != pb.Verdict_WON {
		t.Fatalf("expected a decision without materialized state, got %v", verdict)
	}

	data, err := effects.MarshalEffect(verdict)
	if err != nil {
		t.Fatal(err)
	}

	decision := effects.BuildOffsetNotify(source.NodeID(), tips[0], verdict, data, nil)
	if _, err := pms[0].ReplicateTo(decision, target.NodeID()); err != nil {
		t.Fatal(err)
	}

	state, _, _, err := target.GetSnapshotInternal(address)
	if err != nil || string(state.GetScalar().GetRaw()) != "otter" {
		t.Fatalf("graph value = %v, error = %v", state, err)
	}

	state, _, _, err = target.GetSnapshot("counter")
	if err != nil || string(state.GetScalar().GetRaw()) != "one" {
		t.Fatalf("application value = %v, error = %v", state, err)
	}

	_, after, _, err := target.GetSnapshot("animals")
	if err != nil || len(after) != len(descriptorTips) {
		t.Fatalf("descriptor changed: %v, %v", after, err)
	}

	for i := range after {
		if after[i] != descriptorTips[i] {
			t.Fatal("graph receipt advanced descriptor")
		}
	}

	for _, key := range target.MatchKeys("*") {
		if key == address {
			t.Fatal("application scan exposed graph node")
		}
	}
}

func writeInternalTransaction(t *testing.T, source *effects.Engine, address string) (effects.Tip, *pb.Effect) {
	t.Helper()

	var last effects.Tip

	var envelope *pb.Effect

	source.OnLocalEffect = func(tip effects.Tip, eff *pb.Effect) {
		if eff.GetTxnBind() != nil {
			last, envelope = tip, eff
		}
	}
	tx := source.NewContext()
	tx.BeginTx()

	for _, entry := range []struct{ key, internal, value string }{
		{address, address, "otter"}, {"counter", "", "one"},
	} {
		if err := tx.Emit(&pb.Effect{Key: []byte(entry.key), IKey: []byte(entry.internal), Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_SCALAR, Merge: pb.MergeRule_LAST_WRITE_WINS,
			Value: &pb.DataEffect_Raw{Raw: []byte(entry.value)},
		}}}); err != nil {
			t.Fatal(err)
		}
	}

	if err := tx.Flush(); err != nil {
		t.Fatal(err)
	}

	if envelope.GetTxnBind() == nil {
		t.Fatal("expected transaction bind")
	}

	return last, envelope
}

func TestFetchColdTransactionEffect(t *testing.T) {
	cfg := effects.EngineConfig{DataDir: t.TempDir()}
	open := func() *effects.Engine {
		e, err := effects.OpenEngine(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}

		return e
	}
	source := open()
	address := keytrie.InternalKey("animals", "root")
	_, bind := writeInternalTransaction(t, source, address)

	var ref *pb.EffectRef

	for _, kb := range bind.GetTxnBind().GetKeys() {
		if string(kb.GetKey()) == address {
			ref = kb.GetNewTip()
		}
	}

	if ref == nil {
		t.Fatal("missing data tip")
	}

	want, err := NewEngineLogReader(source.EffectCache()).ReadEffectForKey(address, ref)
	if err != nil {
		t.Fatal(err)
	}

	if err := source.Close(); err != nil {
		t.Fatal(err)
	}

	peer := open()

	t.Cleanup(func() {
		if err := peer.Close(); err != nil {
			t.Error(err)
		}
	})
	pm := startNNodeCluster(t, []EffectHandler{&recordingHandler{}, &recordingHandler{}},
		[]LogReader{newStaticLogReader(), NewEngineLogReader(peer.EffectCache())})[0]
	before := peer.DiskReads()

	if _, err := pm.FetchFromAnyForKey("", ref, effects.PreferPeers); !errors.Is(err, effects.ErrEffectNotFound) {
		t.Fatalf("cold ID-only fetch: %v", err)
	}

	if _, err := pm.FetchFromAnyForKey(keytrie.LogicalAddress(address), ref, effects.PreferPeers); !errors.Is(err, effects.ErrEffectNotFound) {
		t.Fatalf("wrong namespace: %v", err)
	}

	if peer.DiskReads() != before {
		t.Fatal("unrelated fetch read the graph")
	}

	for _, key := range []string{address, address, ""} {
		got, err := pm.FetchFromAnyForKey(key, ref, effects.PreferPeers)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("fetch %q: got %d bytes, want %d, err=%v", key, len(got), len(want), err)
		}
	}

	if n := peer.DiskReads() - before; n != 1 {
		t.Fatalf("graph reads = %d, want 1", n)
	}

	missing := &pb.EffectRef{NodeId: ref.GetNodeId(), Offset: ref.GetOffset() + 100}
	if _, err := pm.FetchFromAnyForKey(address, missing, effects.PreferPeers); !errors.Is(err, effects.ErrEffectNotFound) {
		t.Fatalf("unknown ID: %v", err)
	}
}
