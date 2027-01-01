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
	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

type keyNacks struct {
	key     string
	details []*pb.NackTipDetail
}

// groupNacks combines the complete response set before any key is walked.
// Identity is (internal key, effect ref): the same bind can conflict differently
// on different keys. Preserve richer duplicate details without mutating replies.
func groupNacks(nacks []*pb.NackNotify) []keyNacks {
	var groups []keyNacks

	keys := make(map[string]int)
	details := make(map[string]map[Tip]int)

	for _, nack := range nacks {
		if nack == nil {
			continue
		}

		key := string(nack.GetKey())

		idx, ok := keys[key]
		if !ok {
			idx = len(groups)
			keys[key] = idx
			groups = append(groups, keyNacks{key: key})
			details[key] = make(map[Tip]int)
		}

		group := &groups[idx]

		for _, detail := range nack.GetTipDetails() {
			if detail == nil {
				continue
			}

			tip := r(detail.GetRef())
			if previous, exists := details[key][tip]; exists && tip != (Tip{}) {
				if !proto.Equal(group.details[previous], detail) {
					merged := proto.Clone(group.details[previous]).(*pb.NackTipDetail)
					proto.Merge(merged, detail)
					group.details[previous] = merged
				}

				continue
			}

			details[key][tip] = len(group.details)
			group.details = append(group.details, detail)
		}
	}

	return groups
}

func advertisedFrontiers(groups []keyNacks) ingestedFrontiers {
	if len(groups) == 0 {
		return nil
	}

	frontiers := make(ingestedFrontiers, len(groups))
	for _, group := range groups {
		for _, detail := range group.details {
			if tip := r(detail.GetRef()); tip != (Tip{}) {
				frontiers.add(group.key, tip)
			}
		}
	}

	return frontiers
}
