package effects

import (
	"fmt"
	pb "github.com/swytchdb/engine/cluster/proto"
	"testing"
)

// A reclamation boundary suppresses fetches, not resident causal evidence.
func TestAncestryRootStillProcessesResidentHistory(t *testing.T) {
	for _, rootFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("rootFirst=%t", rootFirst), func(t *testing.T) {
			e := newSnapshotEngine(nil)
			defer func() { _ = e.Close() }()

			cut, middle, old, missing := Tip{7, 4}, Tip{7, 3}, Tip{7, 2}, Tip{7, 1}
			snapshot := cutEffect(cut, middle)

			snapshot.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
			if rootFirst {
				snapshot.ForkChoiceHash = []byte{0}
			}

			putCutEffects(t, e, map[Tip]*pb.Effect{
				cut: snapshot, middle: cutEffect(middle, old), old: cutEffect(old, missing),
			})
			e.effectCache.vertex(cut).MarkRoot()

			e.broadcaster = &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				t.Errorf("fetched below root: %v", tip)

				return nil, ErrEffectNotFound
			}}
			for range 2 {
				got, complete, err := e.closeIngestedFrontier(logicalAddress("k"), []Tip{cut, old})
				requireCutTips(t, got, []Tip{cut})

				if err != nil || !complete {
					t.Fatalf("complete=%t err=%v", complete, err)
				}
			}

			seen := make(map[Tip]bool)

			e.effectCache.VisitAncestryInternal(logicalAddress("k"), cut, func(tip Tip, eff *pb.Effect, _ bool) bool {
				if eff != nil {
					seen[tip] = true
				}

				return true
			})

			if !seen[cut] || !seen[middle] || !seen[old] {
				t.Fatalf("stream omitted resident history: %v", seen)
			}
		})
	}
}
