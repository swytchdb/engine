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
	"errors"
	"fmt"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestWalkKeyHistoryRetainsLoadErrors(t *testing.T) {
	transportErr := errors.New("dependency fetch timed out")

	for _, dependencies := range []bool{false, true} {
		for _, missingFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("dependencies=%t/missing-first=%t", dependencies, missingFirst), func(t *testing.T) {
				tips := []Tip{{7, 1}, {7, 2}}
				if !missingFirst {
					tips[0], tips[1] = tips[1], tips[0]
				}

				root := &pb.Effect{Deps: toPbRefs(tips)}
				if dependencies {
					tips = []Tip{{7, 3}}
				}

				_, err := walkKeyHistory(logicalAddress("k"), tips, func(tip Tip) (*vertex, error) {
					switch tip {
					case (Tip{7, 1}):
						return nil, fmt.Errorf("fetch %v: %w", tip, errTestProviderMiss)
					case (Tip{7, 2}):
						return nil, fmt.Errorf("fetch %v: %w", tip, transportErr)
					default:
						return newVertex(root), nil
					}
				})
				if !errors.Is(err, transportErr) || !errors.Is(err, errTestProviderMiss) {
					t.Fatalf("walk lost a load failure: %v", err)
				}
			})
		}
	}
}

type mixedFailureBroadcaster struct {
	mockBroadcaster

	transportErr error
}

func (b *mixedFailureBroadcaster) FetchAncestryForKey(_ string, ref *pb.EffectRef, _ ...Tip) (map[Tip][]byte, error) {
	switch r(ref) {
	case (Tip{7, 4}):
		return map[Tip][]byte{r(ref): wireEffect(frontierEffect(4, 2, 3))}, nil
	case (Tip{7, 2}):
		return nil, errTestProviderMiss
	default:
		return nil, b.transportErr
	}
}

func TestCloudReadMixedWalkFailuresDoesNotServeSubset(t *testing.T) {
	transportErr := errors.New("dependency fetch connection reset")
	bc := &mixedFailureBroadcaster{transportErr: transportErr}
	bc.allRegionPeersReachable = true
	bc.peerIDs = []pb.NodeID{7}

	e := newTestEngine(bc)
	defer func() { _ = e.Close() }()

	readable, mixed := Tip{7, 1}, Tip{7, 5}
	fake := &fakeCloudReader{
		tips: map[string][]Tip{"k": {readable, mixed}},
		sidecar: map[string][]CloudEffect{"k": {
			cloudEffect(t, readable, wireEffect(frontierEffect(1))),
			cloudEffect(t, mixed, wireEffect(frontierEffect(5, 4))),
		}},
		// Cloud lacks this intermediate effect, but a peer still has it.
		// Resolving it during DAG validation exposes both a hole and an
		// unavailable dependency beneath the same frontier tip.
		missing: map[string][]Tip{"k": {{7, 4}}},
	}
	e.SetCloudReader(fake)

	result, _, err := e.NewReadOnlyContext().GetSnapshot("k")
	if !errors.Is(err, ErrCloudUnavailable) || !errors.Is(err, ErrEffectNotFound) || errors.Is(err, transportErr) || result != nil {
		t.Fatalf("required history must be unavailable, got result=%v err=%v", result, err)
	}

	if len(fake.pending) != 0 {
		t.Fatalf("transport failure was classified as a pending hole: %v", fake.pending)
	}
}
