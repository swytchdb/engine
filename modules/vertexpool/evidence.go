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

package vertexpool

import (
	"fmt"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func UniqueEvidence(eff *pb.Effect) []Tip {
	proof := eff.GetSnapshot().GetEvidence()

	refs := slices.Concat(proof.GetBinds(), proof.GetDeps())
	if len(refs) == 0 {
		return nil
	}

	seen := make(map[Tip]bool, len(refs))

	tips := make([]Tip, 0, len(refs))
	for _, ref := range refs {
		tip := Tip{ref.GetNodeId(), ref.GetOffset()}
		if !seen[tip] {
			seen[tip] = true
			tips = append(tips, tip)
		}
	}

	return tips
}

func (p *Pool) ReleaseEvidence(tips []Tip) {
	for _, tip := range tips {
		p.Decref(tip)
	}
}

func (p *Pool) pinEvidence(owner Tip, eff *pb.Effect) ([]Tip, error) {
	tips := UniqueEvidence(eff)
	for i, tip := range tips {
		if tip == (Tip{}) || tip == owner || !p.Incref(tip) {
			p.ReleaseEvidence(tips[:i])

			return nil, fmt.Errorf("snapshot %v: evidence %v is not resident or is self-referential", owner, tip)
		}
	}

	return tips, nil
}
