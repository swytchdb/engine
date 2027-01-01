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

type streamPeer struct {
	mockBroadcaster

	source *Engine
	calls  int
}

func (b *streamPeer) FetchAncestryForKey(key string, root *pb.EffectRef, _ ...Tip) (map[Tip][]byte, error) {
	b.calls++
	frames := make(map[Tip][]byte)

	b.source.ServeFrontierInternal(key, []Tip{r(root)}, nil, func(id Tip, eff *pb.Effect, _ bool) bool {
		if eff != nil {
			frames[id] = wireEffect(eff)
		}

		if id == r(root) {
			b.source.index.EvictBatch(1)
		}

		return true
	})

	return frames, nil
}

func TestPeerAcquisitionStagesStreamedParents(t *testing.T) {
	Hooks.Reset()

	defer restoreStorageHooks()

	RegisterPeerAcquisition()

	source := NewEngine(EngineConfig{})
	defer closeTestEngine(t, source)

	peer := &streamPeer{source: source}

	dest := NewEngine(EngineConfig{})
	defer closeTestEngine(t, dest)

	dest.broadcaster = peer
	key := logicalAddress("alice")
	parent, child := Tip{7, 3}, Tip{7, 4}
	before, after := residentScalarSet("alice", "before"), residentScalarSet("alice", "after")

	after.Deps = toPbRefs([]Tip{parent})
	if err := source.InstallCloudTipsInternal(key, []Tip{child}, []CloudEffect{{Tip: parent, Eff: before}, {Tip: child, Eff: after}}); err != nil {
		t.Fatal(err)
	}

	source.index.SetEvictHooksInternal(evictableLeaf, source.onLeafEvicted, nil)

	Hooks.GetFrontier.Add(1, func(e *Engine, k string, local bool, current []Tip) []Tip {
		if e == dest && k == key && !local {
			return []Tip{child}
		}

		return current
	})
	dest.InstallStubInternal(key)

	if _, err := dest.frontier(key, false); err != nil {
		t.Fatal(err)
	}

	if peer.calls != 1 || source.HasProjection(key, parent) || !dest.HasProjection(key, parent) {
		t.Fatalf("fetches %d, sender retains parent %t, receiver has parent %t", peer.calls, source.HasProjection(key, parent), dest.HasProjection(key, parent))
	}

	value, _, err := dest.reconstruct(key, []Tip{child}, "")
	if err != nil || string(value.GetScalar().GetRaw()) != "after" {
		t.Fatalf("reconstruct %v: %v", value, err)
	}
}

func TestAncestryStreamKeepsDAGAcrossEviction(t *testing.T) {
	t.Run("detach", func(t *testing.T) { streamAcrossEviction(t, true) })
	t.Run("retain subscription", func(t *testing.T) { streamAcrossEviction(t, false) })
}

func streamAcrossEviction(t *testing.T, unsubscribe bool) {
	Hooks.Reset()

	defer restoreStorageHooks()

	Hooks.ShouldUnsubscribe.Add(1, func(*Engine, string, bool) bool { return unsubscribe })

	e := NewEngine(EngineConfig{})
	defer closeTestEngine(t, e)

	key := logicalAddress("alice")
	parent, child := Tip{7, 3}, Tip{7, 4}
	before, after := residentScalarSet("alice", "before"), residentScalarSet("alice", "after")

	after.Deps = toPbRefs([]Tip{parent})
	if err := e.InstallCloudTipsInternal(key, []Tip{child}, []CloudEffect{{Tip: parent, Eff: before}, {Tip: child, Eff: after}}); err != nil {
		t.Fatal(err)
	}

	e.index.SetEvictHooksInternal(evictableLeaf, e.onLeafEvicted, nil)

	var seen []Tip

	e.ServeFrontierInternal(key, []Tip{child}, nil, func(id Tip, eff *pb.Effect, _ bool) bool {
		if eff == nil {
			t.Fatalf("lost %v during stream", id)
		}

		seen = append(seen, id)
		if id == child {
			e.evictToTarget(e.residentMemory().ResidentBytes - 1)

			if e.ColdEvictions() != 1 || (e.index.ContainsInternal(key) == nil) != unsubscribe {
				t.Fatal("stream prevented the expected eviction")
			}
		}

		return true
	})

	if !slices.Equal(seen, []Tip{child, parent}) || e.HasProjection(key, parent) {
		t.Fatalf("stream %v, live parent %t", seen, e.HasProjection(key, parent))
	}
}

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
			e.vertex(logicalAddress("k"), cut).MarkRoot()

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

			e.VisitAncestryInternal(logicalAddress("k"), cut, func(tip Tip, eff *pb.Effect, _ bool) bool {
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
