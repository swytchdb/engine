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
	"github.com/swytchdb/engine/keytrie"
)

// putFixture builds an already-published projection for traversal tests
// that supply their own frontier. Production uses the publisher.
func (e *Engine) putFixture(t Tip, eff *pb.Effect) error {
	if e.index == nil {
		e.index = keytrie.NewCritbit[leafState]()
	}
	// Legacy snapshots carry the foreign evidence inline on the wire.
	if eff.GetSnapshot().GetEvidence() != nil && len(eff.GetEvidencePackage()) == 0 {
		for _, id := range uniqueEvidence(eff) {
			if member := e.fixtureVertex(id); member != nil {
				data, err := MarshalEffect(member.Effect())
				if err != nil {
					return err
				}

				eff.EvidencePackage = append(eff.EvidencePackage, &pb.EvidenceRecord{Ref: toPbRef(id), EffectData: data})
			}
		}
	}

	v, err := e.makeVertex(t, eff)
	if err != nil {
		return err
	}

	if len(v.bindKeys) == 0 {
		e.attach(e.index.EnsureDataInternal(string(eff.GetIKey())), t, v)
	} else {
		for key := range v.bindKeys {
			e.attach(e.index.EnsureDataInternal(key), t, v)
		}
	}

	return nil
}

func (e *Engine) detach(key string, t Tip) {
	if d := e.dagFor(key); d != nil {
		d.mu.Lock()
		removed := d.detachLocked(e, t)
		d.mu.Unlock()

		if removed {
			Hooks.RunReclaimEffects(e, key, t)
		}
	}
}

func (e *Engine) dropFixtureDAG(key string, ls *leafState) {
	if ls == nil {
		ls = e.index.DataInternal(key)
	}

	if e.detachEvictedKey(key, ls) {
		if tips := e.index.ContainsInternal(key); tips != nil {
			e.index.DeleteInternal(key, tips)
		} else if ls != nil {
			e.index.DiscardDataInternal(key, ls)
		}

		e.releaseLeafState(ls)
	}
}

func (ck *contextKey) pendingEffect() (*pb.Effect, bool) {
	eff := ck.pendingNodes()[ck.lastOffset].Effect()

	return eff, eff != nil
}

// Some tests ask whether any projection remains after a cut.
func (e *Engine) fixtureVertex(t Tip) *vertex {
	var result *vertex

	if e.index != nil {
		e.index.RangeDataInternal(func(k string) bool {
			result = e.dagFor(k).vertex(t)

			return result == nil
		})
	}

	return result
}

func (e *Engine) residentEffect(t Tip) (*pb.Effect, bool) {
	v := e.fixtureVertex(t)

	return v.Effect(), v != nil
}

func (e *Engine) installIngestedFrontiers(t testing.TB, f ingestedFrontiers) {
	t.Helper()

	op := newClosureOperation(e)
	defer op.release()

	if err := op.publishBatch(f, nil); err != nil {
		t.Fatal(err)
	}
}

func supplyRecords(t testing.TB, e *Engine, records Effects) {
	t.Helper()
	t.Cleanup(restoreStorageHooks)
	provideTestEffects(0, func(engine *Engine, key string, id Tip, current *pb.Effect) *pb.Effect {
		if engine == e && current == nil {
			return records[id]
		}

		return current
	})
}
