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
	"bytes"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

func TestLexicalReduction(t *testing.T) {
	lexical := func(op pb.EffectOp, id string, value string) *pb.Effect {
		return &pb.Effect{Virtual: []byte("entries"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Collection: pb.CollectionKind_ORDERED, Merge: pb.MergeRule_LEXICAL, Op: op, Id: []byte(id), Value: &pb.DataEffect_Raw{Raw: []byte(value)}}}}
	}
	insert := pb.EffectOp_INSERT_OP
	seed := ReduceBranch([]*pb.Effect{lexical(insert, "cherry", "0")})
	changes := []*pb.Effect{lexical(insert, "berry", "1"), lexical(insert, "banana", "2"), lexical(insert, "", "3"), lexical(insert, "\xff", "4")}

	var permutations func(int)

	permutations = func(i int) {
		if i < len(changes) {
			for j := i; j < len(changes); j++ {
				changes[i], changes[j] = changes[j], changes[i]
				permutations(i + 1)
				changes[i], changes[j] = changes[j], changes[i]
			}

			return
		}

		state := seed
		for _, e := range changes {
			state = ReduceChain(state, []*pb.Effect{e})
		}

		es := state.GetPartitions()["entries"].GetOrderedElements()

		var got []string
		for _, e := range es {
			got = append(got, string(e.GetData().GetId()))
		}

		if !slices.Equal(got, []string{"", "banana", "berry", "cherry", "\xff"}) {
			t.Fatal(got)
		}

		state = ReduceChain(state, []*pb.Effect{lexical(pb.EffectOp_REMOVE_OP, "berry", ""), lexical(insert, "banana", "updated")})

		es = state.GetPartitions()["entries"].GetOrderedElements()
		if len(es) != 4 || !bytes.Equal(es[1].GetData().Decompress(), []byte("updated")) {
			t.Fatal(es)
		}
	}
	permutations(0)

	if n := len(seed.GetPartitions()["entries"].GetOrderedElements()); n != 1 {
		t.Fatalf("mutated seed: %d", n)
	}
}

func TestLexicalPartitionBinaryTombstoneRoundTrip(t *testing.T) {
	id := []byte{0xff, 0}
	state := ReduceBranch([]*pb.Effect{{Virtual: []byte("entries"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Collection: pb.CollectionKind_ORDERED, Merge: pb.MergeRule_LEXICAL, Op: pb.EffectOp_REMOVE_OP, Id: id}}}})

	payload, err := MarshalEffect(&pb.Effect{Key: []byte("test"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: state}}})
	if err != nil {
		t.Fatal(err)
	}

	var decoded pb.Effect
	if err := UnmarshalEffect(payload, &decoded); err != nil {
		t.Fatal(err)
	}

	if !decoded.GetSnapshot().GetState().GetPartitions()["entries"].GetNetRemoves()[string(id)] {
		t.Fatal("missing binary tombstone")
	}
}

func TestLexicalForkReconstruction(t *testing.T) {
	for _, kind := range []pb.CollectionKind{pb.CollectionKind_ORDERED, pb.CollectionKind_KEYED} {
		t.Run(kind.String(), func(t *testing.T) { testLexicalForkReconstruction(t, kind) })
	}
}

func testLexicalForkReconstruction(t *testing.T, kind pb.CollectionKind) {
	for _, order := range [][]string{{"berry", "banana"}, {"banana", "berry"}} {
		log := newSnapshotLog()
		e := newSnapshotEngine(log)
		put := func(id string, node uint64, deps ...Tip) Tip {
			return log.putEffect(&pb.Effect{
				Key: []byte("fruit"), NodeId: node, Hlc: sTs(10 + int64(node)), Deps: toPbRefs(deps),
				Kind: &pb.Effect_Data{Data: &pb.DataEffect{Collection: kind, Merge: pb.MergeRule_LEXICAL, Op: pb.EffectOp_INSERT_OP, Id: []byte(id)}},
			})
		}
		root := put("cherry", 1)

		tips := make([]Tip, 0, len(order))

		for _, key := range order {
			node := uint64(2)
			if key == "berry" {
				node = 3
			}

			tips = append(tips, put(key, node, root))
		}

		e.index.Insert("fruit", nil, keytrie.NewTipSet(tips...))

		state, _, _, err := e.GetSnapshot("fruit")
		if err != nil {
			t.Fatal(err)
		}

		ids := make([]string, 0, len(state.GetOrderedElements()))
		for _, el := range state.GetOrderedElements() {
			ids = append(ids, string(el.GetData().GetId()))
		}

		if !slices.Equal(ids, []string{"banana", "berry", "cherry"}) {
			t.Fatalf("arrival %v produced %v", order, ids)
		}
	}
}

func TestLexicalKeyedExpiry(t *testing.T) {
	put := func(id string) *pb.Effect {
		return &pb.Effect{Kind: &pb.Effect_Data{Data: &pb.DataEffect{Collection: pb.CollectionKind_KEYED, Merge: pb.MergeRule_LEXICAL, Op: pb.EffectOp_INSERT_OP, Id: []byte(id)}}}
	}
	expiry := sTs(100)
	state := ReduceBranch([]*pb.Effect{put("b"), put("a"), {Kind: &pb.Effect_Meta{Meta: &pb.MetaEffect{ElementId: []byte("a"), ExpiresAt: expiry}}}, put("a")})
	before := filterSnapshotAt(state, sTs(99).AsTime())

	after := filterSnapshotAt(state, sTs(101).AsTime())
	if len(before.GetOrderedElements()) != 2 || len(after.GetOrderedElements()) != 1 || string(after.GetOrderedElements()[0].GetData().GetId()) != "b" {
		t.Fatalf("filtered states: before=%v after=%v", before, after)
	}
}
