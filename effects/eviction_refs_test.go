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
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestPublishedBindOwnsOnlySubscribedKeys(t *testing.T) {
	for _, key := range []string{"a", "b"} {
		t.Run(key, func(t *testing.T) {
			e := newTestEngine(&mockBroadcaster{})
			tip := Tip{1, 10}
			eff := &pb.Effect{Key: []byte("a"), IKey: []byte(logicalAddress("a")), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
				Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte(logicalAddress("a"))}, {Key: []byte(logicalAddress("b"))}},
			}}}

			preSubscribe(e, key)
			addr := logicalAddress(key)

			records := make(vertices)
			if err := e.putIngested(tip, eff, records); err != nil {
				t.Fatal(err)
			}

			if e.HasProjection(addr, tip) || records[tip] == nil {
				t.Fatal("receipt should only pin the bind")
			}

			if err := e.installBindFrontiers(ingestedFrontiers{addr: {tip: {}}}, records); err != nil {
				t.Fatal(err)
			}

			if !e.index.ContainsInternal(addr).Contains(tip) || !e.HasProjection(addr, tip) {
				t.Fatal("published projection lacks ownership")
			}

			if _, ok := e.residentEffect(tip); !ok {
				t.Fatal("bind on subscribed noncanonical key was reclaimed")
			}

			e.dropFixtureDAG(logicalAddress(key), nil)

			if e.VertexCount() != 0 {
				t.Fatal("bind retained ownership for an unsubscribed key")
			}
		})
	}
}
