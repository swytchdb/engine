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
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func TestBoundaryAuditCloudOutboxIdentity(t *testing.T) {
	e := cloudTestEngine(t)
	internal := keytrie.InternalKey("main", "a")
	application := keytrie.LogicalAddress(internal)
	keyNameKey := DeriveKeyNameKey("boundary-audit")
	cs := &CloudSync{engine: e, keyNameKey: keyNameKey, wake: make(chan struct{}, 1)}

	var (
		values []*pb.Effect
		tips   []effects.Tip
	)

	e.SetOnLocalMint(func(tip effects.Tip, eff *pb.Effect) {
		if eff.GetData() != nil {
			values = append(values, eff)
			tips = append(tips, tip)
		}
	})

	c := e.NewContext()
	for _, address := range []string{application, internal} {
		if err := c.Emit(&pb.Effect{Key: []byte(keytrie.WireKey(address)), IKey: []byte(address), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_SCALAR, Value: &pb.DataEffect_Raw{Raw: []byte(address)}}}}); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	for i, eff := range values {
		if !cs.enqueueUpload(tips[i], eff, true, false) {
			t.Fatal("failed to enqueue")
		}
	}

	if len(cs.pendingKeys) != 2 {
		t.Errorf("two distinct indexed keys share %d outbox entries", len(cs.pendingKeys))
	}

	for _, tip := range tips {
		if !cs.retire(tip) {
			t.Fatal("outbox retirement failed")
		}
	}

	if len(cs.pendingKeys) != 0 {
		t.Fatal("outbox retained retired keys")
	}

	for _, address := range []string{application, internal} {
		if !e.PinKeyInternal(address) {
			t.Fatal("retiring distinct outbox entries lost a key")
		}

		e.UnpinKeyInternal(address)
	}
}
