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

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/swytchdb/engine/beacon"
	"github.com/swytchdb/engine/cluster"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
	"google.golang.org/protobuf/encoding/protojson"
)

func localConfig(t *testing.T) beacon.RuntimeConfig {
	t.Helper()

	l, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	a := l.LocalAddr().(*net.UDPAddr)
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}

	return beacon.RuntimeConfig{ClusterPassphrase: t.Name(), ClusterPort: a.Port, AdvertiseAddr: a.String(), JoinAddr: a.String()}
}

func TestRepair(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	cfg := localConfig(t)
	cfg.DataDir = t.TempDir()

	seed, err := beacon.NewRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := seed.Stop(); err != nil {
			t.Error(err)
		}
	}()

	key := keytrie.InternalKey("table", "seq")
	e := seed.Engine
	c := e.NewContext()

	initial := &pb.DataEffect{
		Collection: pb.CollectionKind_SCALAR, Op: pb.EffectOp_INSERT_OP,
		Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_IntVal{IntVal: 3},
	}
	if err = c.Emit(&pb.Effect{
		Key: []byte(keytrie.WireKey(key)), IKey: []byte(key),
		Kind: &pb.Effect_Data{Data: initial},
	}); err != nil {
		t.Fatal(err)
	}

	if err = c.Flush(); err != nil {
		t.Fatal(err)
	}

	invoke := func(v *pb.Effect) report {
		t.Helper()
		peer := localConfig(t)
		peer.JoinAddr = cfg.JoinAddr
		out, err := run(ctx, peer, key, v)
		// The seed disconnects a removed member and can race the final
		// ACK. Only the seed can verify departure in that case.
		if err != nil && !out.Left && out.Unsubscribed && out.Completed && errors.Is(err, cluster.ErrReplicationTimeout) {
			t.Log(err)
		} else if err != nil {
			t.Fatal(err)
		}

		for len(seed.Beacon.Members()) != 1 || len(e.PeerSubscribersInternal(key)) != 0 {
			select {
			case <-ctx.Done():
				t.Fatalf("left members %v subscribers %v", seed.Beacon.Members(), e.PeerSubscribersInternal(key))
			case <-time.After(20 * time.Millisecond):
			}
		}

		return out
	}
	before := invoke(nil)

	var repair pb.Effect
	if err = protojson.Unmarshal([]byte(`{"snapshot":{"state":{"scalar":{"op":"INSERT_OP","intVal":"159","collection":"SCALAR","merge":"LAST_WRITE_WINS"}}}}`), &repair); err != nil {
		t.Fatal(err)
	}

	found := false

	for _, row := range before.Records {
		var v pb.Effect
		if err = protojson.Unmarshal(row.Effect, &v); err != nil {
			t.Fatal(err)
		}

		if v.GetData().GetIntVal() == 3 {
			found = true
		}
	}

	if !found {
		t.Fatal("prior value missing from dump")
	}

	after := invoke(&repair)
	if len(after.Records) != 1 || after.Records[0].ID == "" || after.Records[0].ID == "0:0" {
		t.Fatal("no publication receipt")
	}

	for _, tip := range after.Frontier {
		found := false

		for _, dep := range repair.GetDeps() {
			if tip == fmt.Sprintf("%d:%d", dep.GetNodeId(), dep.GetOffset()) {
				found = true
			}
		}

		if !found {
			t.Fatalf("missing dependency %s", tip)
		}
	}

	result, _, _, err := e.GetSnapshotInternal(key)
	if err != nil || result.GetScalar().GetIntVal() != 159 {
		t.Fatalf("after departure got %v, %v", result, err)
	}

	t.Logf("injected %s", after.Records[0].ID)
}

func TestRepairReportsNoPeers(t *testing.T) {
	key := keytrie.LogicalAddress("missing")

	for _, tc := range []struct {
		action string
		value  *pb.Effect
	}{{"dump", nil}, {"inject", &pb.Effect{}}} {
		t.Run(tc.action, func(t *testing.T) {
			out, err := run(t.Context(), localConfig(t), key, tc.value)
			if err == nil || err.Error() != "no cluster peer found" {
				t.Fatalf("expected no peers, got %v", err)
			}

			if out.Action != tc.action || out.Node == 0 || out.Address != fmt.Sprintf("%x", key) ||
				out.Completed || out.Unsubscribed || !out.Left {
				t.Fatalf("unexpected report: %+v", out)
			}
		})
	}
}
