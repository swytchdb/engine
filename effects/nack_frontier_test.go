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
	"fmt"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// These fixtures describe history independently of any walker's bookkeeping.
// Edges point backwards in time. Snapshot values include their full ancestry.
type nackFrontierNode struct {
	name, kind string
	deps       []string
	value      int64
}

type nackFrontierCase struct {
	name      string
	nodes     []nackFrontierNode
	tips      []string
	lca       string
	value     int64
	missing   bool
	required  []string // refs needed even when another branch cannot be resolved
	skipped   []string // references outside this key's dependency graph
	exhausted []string // absent ancestry below the reconstruction boundary
}

type frontierBroadcaster struct {
	selectiveBroadcaster

	fetched map[Tip]bool
}

func (b *frontierBroadcaster) FetchFromAny(ref *pb.EffectRef, _ FetchHint) ([]byte, error) {
	b.fetched[r(ref)] = true

	if data := b.fetchable[r(ref)]; data != nil {
		return data, nil
	}

	return nil, ErrEffectNotFound
}

// Replay answers what state is visible; collection advertises fetchable ancestry;
// ingestion makes that ancestry locally available. Their outputs differ, but
// collection must cover replay, and ingestion must recover every available ref
// collection advertises. Neither may mistake an exhausted branch for convergence.
func TestNackWalkersDependencyFrontier(t *testing.T) {
	cases := []nackFrontierCase{
		{
			name: "plain",
			nodes: []nackFrontierNode{
				{"a", "data", nil, 1},
				{"b", "data", []string{"a"}, 1},
				{"l", "data", []string{"a"}, 1},
				{"r", "data", []string{"b"}, 1},
			},
			tips: []string{"l", "r"}, value: 4,
		},
		{
			name: "snapshot-bypassed",
			nodes: []nackFrontierNode{
				{"a", "data", nil, 1},
				{"b", "data", []string{"a"}, 1},
				{"s", "snapshot", []string{"b"}, 2},
				{"l", "data", []string{"a"}, 1},
				{"r", "data", []string{"s"}, 1},
			},
			tips: []string{"l", "r"}, value: 4, required: []string{"b"},
		},
		{
			name: "nested-snapshots-bypassed",
			nodes: []nackFrontierNode{
				{"a", "data", nil, 1},
				{"b", "data", []string{"a"}, 1},
				{"s", "snapshot", []string{"b"}, 2},
				{"s2", "snapshot", []string{"s"}, 2},
				{"l", "data", []string{"a"}, 1},
				{"r", "data", []string{"s2"}, 1},
			},
			tips: []string{"l", "r"}, value: 4, required: []string{"b"},
		},
		{
			name: "disconnected-root",
			nodes: []nackFrontierNode{
				{"a", "data", nil, 1},
				{"b", "data", nil, 2},
				{"s", "snapshot", []string{"b"}, 2},
			},
			tips: []string{"a", "s"}, value: 3, required: []string{"b"},
		},
		{
			name: "missing-branch",
			nodes: []nackFrontierNode{
				{"b", "data", nil, 2}, {"s", "snapshot", []string{"b"}, 2},
			},
			tips: []string{"missing", "s"}, missing: true, required: []string{"missing", "b"},
		},
		{
			name: "missing-dependency",
			nodes: []nackFrontierNode{
				{"a", "data", []string{"missing"}, 1},
				{"b", "data", nil, 2},
				{"s", "snapshot", []string{"b"}, 2},
				{"r", "data", []string{"s"}, 1},
			},
			tips: []string{"a", "r"}, missing: true, required: []string{"missing", "b"},
		},
		{
			name: "common-snapshot-with-pruned-history",
			nodes: []nackFrontierNode{
				{"s", "snapshot", []string{"pruned"}, 10},
				{"l", "data", []string{"s"}, 1},
				{"r", "data", []string{"s"}, 1},
				{"m", "data", []string{"l", "r"}, 1},
			},
			tips: []string{"s", "m"}, lca: "s", value: 13, exhausted: []string{"pruned"},
		},
		{
			name: "verdict-only-snapshot",
			nodes: []nackFrontierNode{
				{"b", "data", nil, 2}, {"s", "verdict", []string{"b"}, 0},
			},
			tips: []string{"s"}, value: 2, required: []string{"b"},
		},
		{
			name: "common-root-snapshot-reached-late",
			nodes: []nackFrontierNode{
				{"s", "snapshot", nil, 10},
				{"a", "data", []string{"s"}, 1},
				{"s2", "snapshot", []string{"a"}, 11},
				{"l", "data", []string{"s"}, 1},
				{"r", "data", []string{"s2"}, 1},
			},
			tips: []string{"l", "r"}, lca: "s", value: 13, required: []string{"a"},
		},
		{
			name: "standalone-subscription",
			nodes: []nackFrontierNode{
				{"sub", "subscription", nil, 0}, {"s", "snapshot", []string{"pruned"}, 10},
			},
			tips: []string{"sub", "s"}, lca: "s", value: 10, exhausted: []string{"pruned"},
		},
		{
			name: "referenced-subscription",
			nodes: []nackFrontierNode{
				{"sub", "subscription", nil, 0},
				{"a", "data", []string{"sub"}, 1},
				{"b", "data", nil, 2},
				{"s", "snapshot", []string{"b"}, 2},
			},
			tips: []string{"sub", "a", "s"}, value: 3, required: []string{"b"},
		},
		{
			name: "per-key-bind",
			nodes: []nackFrontierNode{
				{"a", "tx-data", nil, 1}, {"b", "bind", []string{"a", "other-key"}, 0},
			},
			tips: []string{"b"}, value: 1, required: []string{"a"}, skipped: []string{"other-key"},
		},
	}
	for _, tc := range cases {
		for _, reverseTips := range []bool{false, true} {
			for _, reverseDeps := range []bool{false, true} {
				for _, duplicates := range []bool{false, true} {
					name := fmt.Sprintf("%s/tips-%t/deps-%t/duplicates-%t", tc.name, reverseTips, reverseDeps, duplicates)
					t.Run(name, func(t *testing.T) {
						checkNackFrontier(t, tc, reverseTips, reverseDeps, duplicates)
					})
				}
			}
		}
	}
}

func checkNackFrontier(t *testing.T, tc nackFrontierCase, reverseTips, reverseDeps, duplicates bool) {
	t.Helper()

	refs := make(map[string]Tip)
	ref := func(name string) Tip {
		if name == "" {
			return Tip{}
		}

		if tip, ok := refs[name]; ok {
			return tip
		}

		tip := Tip{7, uint64(len(refs) + 1)}
		refs[name] = tip

		return tip
	}
	local := newSnapshotEngine(nil)
	remote := newSnapshotEngine(nil)

	preSubscribe(local, "k")
	preSubscribe(remote, "k")

	bc := &frontierBroadcaster{
		fetchable: make(map[Tip][]byte),
		fetched:   make(map[Tip]bool),
	}
	remote.broadcaster = bc

	for _, node := range tc.nodes {
		tip := ref(node.name)
		eff := &pb.Effect{IKey: []byte(logicalAddress("k")), Key: []byte("k"), NodeId: 7, Hlc: sTs(int64(tip[1]))}

		for _, dep := range node.deps {
			eff.Deps = append(eff.Deps, toPbRef(ref(dep)))
		}

		switch node.kind {
		case "data", "tx-data":
			eff.Kind = &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, node.value)}
			if node.kind == "tx-data" {
				eff.TxnId = "txn"
			}
		case "snapshot", "verdict":
			snap := &pb.SnapshotEffect{Collection: pb.CollectionKind_SCALAR}
			if node.kind == "snapshot" {
				snap.State = &pb.ReducedEffect{
					Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_ADDITIVE_INT,
					Collection: pb.CollectionKind_SCALAR, Commutative: true,
					Scalar: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, node.value),
				}
			}

			eff.Kind = &pb.Effect_Snapshot{Snapshot: snap}
		case "subscription":
			eff.Kind = &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 7}}
		case "bind":
			eff.TxnId = "txn"
			eff.Kind = &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
				TxnHlc: eff.GetHlc(), OriginatorNodeId: 7,
				Keys: []*pb.TransactionalBindEffect_KeyBind{
					{Key: []byte(logicalAddress("k")), NewTip: toPbRef(ref(node.deps[0]))},
					{Key: []byte(logicalAddress("other")), NewTip: toPbRef(ref(node.deps[1]))},
				},
			}}
		default:
			t.Fatalf("unknown fixture kind %q", node.kind)
		}

		if reverseDeps {
			slices.Reverse(eff.GetDeps())
		}

		if duplicates {
			eff.Deps = append(eff.GetDeps(), eff.GetDeps()...)
		}

		eff.ForkChoiceHash = ComputeForkChoiceHash(7, eff.GetHlc())
		if err := local.effectCache.Put(tip, eff); err != nil {
			t.Fatal(err)
		}

		bc.fetchable[tip] = wireEffect(eff)
	}

	var tips []Tip
	for _, name := range tc.tips {
		tips = append(tips, ref(name))
	}

	if reverseTips {
		slices.Reverse(tips)
	}

	if duplicates {
		tips = append(tips, tips...)
	}

	chain := local.collectCausalChain(logicalAddress("k"), tips)
	advertised := make(map[Tip]bool)

	for _, entry := range chain {
		if advertised[r(entry)] {
			t.Errorf("duplicate advertised ref: %v", r(entry))
		}

		advertised[r(entry)] = true
	}

	nack := &pb.NackNotify{Key: []byte("k")}
	for _, tip := range tips {
		nack.TipDetails = append(nack.TipDetails, &pb.NackTipDetail{Ref: toPbRef(tip)})
	}
	// No prefetch list: require the synchronous walk to discover ancestry.
	_ = remote.ingestNackTips(nack)

	for tip := range advertised {
		if !bc.fetched[tip] {
			t.Errorf("ingestion never attempted advertised ref %v", tip)
		}

		if _, available := bc.fetchable[tip]; available {
			if _, cached := remote.effectCache.Get(tip); !cached {
				t.Errorf("ingestion omitted available advertised ref %v", tip)
			}
		}
	}

	for _, name := range tc.required {
		if !advertised[ref(name)] || !bc.fetched[ref(name)] {
			t.Errorf("required ancestry %s: advertised=%t fetched=%t", name, advertised[ref(name)], bc.fetched[ref(name)])
		}
	}

	for _, name := range tc.skipped {
		if advertised[ref(name)] || bc.fetched[ref(name)] {
			t.Errorf("unneeded ancestry %s: advertised=%t fetched=%t", name, advertised[ref(name)], bc.fetched[ref(name)])
		}
	}

	for _, name := range tc.exhausted {
		tip := ref(name)
		if advertised[tip] || !bc.fetched[tip] {
			t.Errorf("closure boundary %s: advertised=%t fetched=%t", name, advertised[tip], bc.fetched[tip])
		}

		if _, resident := remote.effectCache.Get(tip); resident {
			t.Errorf("absent boundary %s unexpectedly became resident", name)
		}
	}

	// Disable fetching so reconstruction cannot silently repair ingestion or
	// depend on history below the common snapshot. Closure has exhausted those
	// boundaries; their payloads deliberately remain unavailable.
	remote.broadcaster = nil
	for _, engine := range []*Engine{local, remote} {
		d := newDag(engine, logicalAddress("k"), "")
		err := d.prepare(tips)

		if tc.missing {
			if err == nil {
				t.Error("replay accepted an unresolved dependency")
			}

			continue
		}

		if err != nil {
			t.Fatal(err)
		}

		if d.lcaTip != ref(tc.lca) {
			t.Errorf("LCA = %v, want %v", d.lcaTip, ref(tc.lca))
		}

		for tip := range d.nodes {
			if !advertised[tip] {
				t.Errorf("replay requires unadvertised ref %v", tip)
			}
		}

		got, _, err := engine.reconstruct(logicalAddress("k"), tips, "", false)
		if err != nil {
			t.Fatal(err)
		}

		if got.GetScalar().GetIntVal() != tc.value {
			t.Errorf("replay value = %d, want %d", got.GetScalar().GetIntVal(), tc.value)
		}
	}
}
