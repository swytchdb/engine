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
	"fmt"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func TestDiscoverySubscriptionObservationSnapshotBoundary(t *testing.T) {
	for _, initialSubscription := range []bool{false, true} {
		for _, reverseDeps := range []bool{false, true} {
			for _, unsubscribe := range []bool{false, true} {
				t.Run(fmt.Sprintf("initial-%t/reverse-%t/unsubscribe-%t", initialSubscription, reverseDeps, unsubscribe), func(t *testing.T) {
					u, s, d, pruned := effects.Tip{7, 1}, effects.Tip{7, 2}, effects.Tip{7, 3}, effects.Tip{7, 99}
					ref := func(tip effects.Tip) *pb.EffectRef { return &pb.EffectRef{NodeId: tip[0], Offset: tip[1]} }
					data := func(n int64) *pb.DataEffect {
						return &pb.DataEffect{
							Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_ADDITIVE_INT,
							Collection: pb.CollectionKind_SCALAR, Value: &pb.DataEffect_IntVal{IntVal: n},
						}
					}

					sub := &pb.Effect{Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 7, Unsubscribe: unsubscribe}}}
					if unsubscribe {
						sub.Deps = []*pb.EffectRef{ref(s)}
					}

					child := &pb.Effect{Deps: []*pb.EffectRef{ref(s), ref(u)}, Kind: &pb.Effect_Data{Data: data(1)}}
					if unsubscribe {
						child.Deps = []*pb.EffectRef{ref(u)}
					}

					if reverseDeps {
						slices.Reverse(child.GetDeps())
					}

					graph := map[effects.Tip]*pb.Effect{
						u: sub,
						s: {Deps: []*pb.EffectRef{ref(pruned)}, Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{
							Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_ADDITIVE_INT,
							Collection: pb.CollectionKind_SCALAR, Commutative: true, Scalar: data(10),
						}}}},
						d: child,
					}

					tips := []effects.Tip{d}
					if initialSubscription {
						tips = append(tips, u)
					}

					got, err := reduceDiscoveredTips(tips, func(tip effects.Tip) (*pb.Effect, error) {
						if eff, ok := graph[tip]; ok {
							return eff, nil
						}

						t.Errorf("requested discarded history %v", tip)

						return nil, fmt.Errorf("history %v no longer exists", tip)
					})
					if err != nil || got.GetScalar().GetIntVal() != 11 {
						t.Fatalf("state = %v, error = %v; want 11, nil", got, err)
					}
				})
			}
		}
	}
}
