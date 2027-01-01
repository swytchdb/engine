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

func TestBindEvidenceUsesReconstructionBoundary(t *testing.T) {
	e := newTestEngine(nil)
	missing := Tip{1, 1}
	foreign := Tip{1, 2}
	boundary := Tip{1, 3}
	current := Tip{1, 4}

	for tip, eff := range map[Tip]*pb.Effect{
		foreign: {
			Key: []byte("descriptor"), Deps: []*pb.EffectRef{toPbRef(missing)},
			Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}},
		},
		boundary: {
			Key:  []byte("node"),
			Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}},
		},
		current: {
			Key: []byte("node"), Deps: []*pb.EffectRef{toPbRef(boundary), toPbRef(foreign)},
			Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("value"))},
		},
	} {
		eff.IKey = []byte(logicalAddress(string(eff.GetKey())))
		if err := e.putFixture(tip, eff); err != nil {
			t.Fatal(err)
		}
	}

	supplyRecords(t, e, Effects{foreign: e.vertex(logicalAddress("descriptor"), foreign).Effect()})

	visited := make(map[Tip]bool)

	_, err := e.walkBindEvidenceAt(logicalAddress("node"), []Tip{current}, func(tip Tip, _ *pb.Effect) {
		visited[tip] = true
	})
	if err != nil {
		t.Fatalf("evidence discovery reopened foreign snapshot ancestry: %v", err)
	}

	if len(visited) != 2 || !visited[current] || !visited[boundary] {
		t.Fatalf("evidence discovery left the reconstruction graph: %v", visited)
	}
}
