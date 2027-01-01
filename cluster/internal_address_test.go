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
	"bytes"
	"context"
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	_ "github.com/swytchdb/engine/modules/graphstore"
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
		[]LogReader{NewEngineLogReader(source), NewEngineLogReader(target)},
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

	if err := ancestryOverConn(t.Context(), pms[1].ancestryConn(source.NodeID()), address, last, func(effects.Tip) bool { return false }, func(tip effects.Tip, _ []byte, _ bool) error {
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
		if !target.HasProjection(string(projection.GetKey()), effects.Tip{ref.GetNodeId(), ref.GetOffset()}) {
			t.Fatalf("bind did not acquire %q", projection.GetKey())
		}
	}

	// Deliver the origin's decision without sending either value. A bare
	// bind does not tell a remote reader whether the transaction won.
	tips, err := source.NewContext().ObserveInternal(address)
	if err != nil || len(tips) != 1 {
		t.Fatalf("source graph tips = %v, error = %v", tips, err)
	}

	verdict := source.GetEffect(address, tips[0])
	ok := verdict != nil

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

func TestFetchRecoveredTransactionEffect(t *testing.T) {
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

	want, err := NewEngineLogReader(source).ReadEffectForKey(address, ref)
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
		[]LogReader{newStaticLogReader(), NewEngineLogReader(peer)})[0]

	for range 2 {
		key := address

		got, err := pm.FetchFromAnyForKey(key, ref)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("fetch %q: got %d bytes, want %d, err=%v", key, len(got), len(want), err)
		}
	}

	missing := &pb.EffectRef{NodeId: ref.GetNodeId(), Offset: ref.GetOffset() + 100}
	if _, err := pm.FetchFromAnyForKey(address, missing); !errors.Is(err, effects.ErrEffectNotFound) {
		t.Fatalf("unknown ID: %v", err)
	}
}
