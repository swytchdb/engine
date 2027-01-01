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
	"context"
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	dp "github.com/swytchdb/engine/cluster/proto/dataplane"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func TestInternalAddressCloudReconcileAndPin(t *testing.T) {
	resetHooks(t)

	e := cloudTestEngine(t)
	if err := e.Subscribe("animals"); err != nil {
		t.Fatal(err)
	}

	address := keytrie.InternalKey("animals", "root")
	tip := effects.Tip{42, 1000}

	eff := &pb.Effect{Key: []byte(address), IKey: []byte(address), Kind: &pb.Effect_Data{Data: &pb.DataEffect{
		Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_SCALAR,
		Value: &pb.DataEffect_Raw{Raw: []byte("otter")},
	}}}

	effects.Hooks.GetEffects.Add(0, func(engine *effects.Engine, k string, _ bool, current effects.Effects, tips ...effects.Tip) effects.Effects {
		for _, id := range tips {
			if engine == e && k == address && id == tip {
				current[id] = eff
			}
		}

		return current
	})

	keyNameKey := DeriveKeyNameKey("graph-cloud-test")
	client := &sequencedTipsClient{responses: []*dp.GetTipsResponse{{Keys: []*dp.KeyTips{{
		Key: CloudKeyName(keyNameKey, eff.GetKey()), Tips: []*dp.EffectRef{{NodeId: tip[0], Offset: tip[1]}},
	}}}}}
	cs := &CloudSync{engine: e, keyNameKey: keyNameKey, client: client, ctx: context.Background(), wake: make(chan struct{}, 1)}
	cs.markPendingInternal(address)
	cs.reconcileBatch(cs.reconcileKeys())

	if len(cs.reconcileKeys()) != 0 {
		t.Fatal("graph reconciliation did not complete")
	}

	state, _, _, err := e.GetSnapshotInternal(address)
	if err != nil || string(state.GetScalar().GetRaw()) != "otter" {
		t.Fatalf("cloud graph = %v, error = %v", state, err)
	}

	if e.PinKey(address) {
		t.Fatal("cloud installed graph into application namespace")
	}

	cs.handleLocalEffect(tip, eff)

	if !cs.pendingKeys[address].pinned {
		t.Fatal("outbox failed to pin graph leaf")
	}
	// A failed cloud consult must retain the full address in the existing
	// reconciliation set, while looking up the same wire key in the outbox.
	cs.client = &sequencedTipsClient{err: errors.New("offline")}

	tips, _, _, err := cs.CloudTipsInternal(context.Background(), address)
	if err != nil || len(tips) != 1 || tips[0] != tip {
		t.Fatalf("outbox read: %v, %v", tips, err)
	}

	if got := cs.reconcileKeys(); len(got) != 1 || got[0] != address {
		t.Fatalf("lost reconcile address: %q", got)
	}

	if !cs.retire(tip) {
		t.Fatal("outbox did not retire")
	}

	if !e.PinKeyInternal(address) {
		t.Fatal("lost graph leaf")
	}

	e.UnpinKeyInternal(address)
}
