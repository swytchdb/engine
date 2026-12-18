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
func (e *Engine) groupNacks(nacks []*pb.NackNotify) []keyNacks {
	var groups []keyNacks

	keys := make(map[string]int)
	details := make(map[string]map[Tip]int)

	for _, nack := range nacks {
		if nack == nil {
			continue
		}

		key := e.nackKey(nack)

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
