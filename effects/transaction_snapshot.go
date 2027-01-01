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
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/stn"
)

// transactionSnapshot captures a temporal boundary and selects historical tips
// lazily for accessed keys. Reconstruction owns value ancestry, shared binds,
// and snapshot stopping. Numerical Unknown is an inclusion choice, not an
// inferred time inequality; later evidence cannot reverse that choice.
// Nothing in this type decides whether a transaction is admissible to commit.
type transactionSnapshot struct {
	checkpoints    map[string]*pendingSnapshot // latest materialization of each pending write chain
	history        *historyOverlay
	engine         *Engine
	at             stn.Sample
	expiryAt       time.Time // Redis TTLs are wall dates, separate from elapsed-clock coordinates
	clocks         *stn.Clocks
	views          map[string]*snapshotReadView
	writeFrontiers map[string][]Tip
	decided        map[Tip]bool
	invisible      map[string]bool
	ambiguous      int
}

func (e *Engine) newTransactionSnapshot() *transactionSnapshot {
	return &transactionSnapshot{
		engine:   e,
		at:       stn.Sample{Domain: uint64(e.nodeID), Epoch: e.clockEpoch(), Tick: e.clock.Now().UnixNano()},
		expiryAt: time.Now(),
		clocks:   e.clockEvidence(),
	}
}

func (s *transactionSnapshot) tips(ctx context.Context, key string) (*keytrie.TipSet, error) {
	if err := s.prepare(ctx, []string{key}); err != nil {
		return nil, err
	}

	return s.views[key].frontiers[key].index, nil
}

// writeTips records the raw frontier consumed by a blind write. A subsequent
// read prepares visibility using this same cut, including an empty selection.
func (s *transactionSnapshot) writeTips(ctx context.Context, key string) ([]Tip, error) {
	if view := s.views[key]; view != nil {
		return view.frontiers[key].index.Tips(), nil
	}

	if tips, ok := s.writeFrontiers[key]; ok {
		return tips, nil
	}
	// Emit has already subscribed. Only a potential Cloud miss needs the
	// read backstop when there is no local data frontier.
	current := s.engine.index.ContainsInternal(key).Tips()
	if s.engine.cloudReader != nil && (s.engine.subscriptionOnlyTips(key, current) || len(current) == 0) {
		if _, _, _, err := s.engine.GetSnapshotInternal(key); err != nil {
			return nil, err
		}

		current = s.engine.index.ContainsInternal(key).Tips()
	}

	s.clocks = s.engine.clockEvidence()

	tips, err := s.selectFrontier(ctx, key, current)
	if err != nil {
		return nil, err
	}

	if s.writeFrontiers == nil {
		s.writeFrontiers = make(map[string][]Tip)
	}

	s.writeFrontiers[key] = tips
	s.engine.retainReadTips(s.history, key, tips)

	return tips, nil
}

func (s *transactionSnapshot) selectFrontier(ctx context.Context, key string, tips []Tip) ([]Tip, error) {
	if s.decided == nil {
		s.decided = make(map[Tip]bool)
	}

	return s.engine.historicalFrontier(ctx, key, tips, func(t Tip, eff *pb.Effect) (bool, error) {
		return s.member(ctx, t, eff)
	})
}

// member selects a frontier effect at the transaction's temporal boundary.
// Historical selection walks backwards only when a candidate is excluded;
// value ancestry and state-snapshot boundaries belong to reconstruction.
func (s *transactionSnapshot) member(ctx context.Context, tip Tip, eff *pb.Effect) (bool, error) {
	if chosen, ok := s.decided[tip]; ok {
		return chosen, nil
	}

	if err := ctx.Err(); err != nil {
		return false, err
	}

	choose := func(include bool, why string) bool {
		s.decided[tip] = include
		temporalDebug(ctx, s.at, tip, why)

		return include
	}

	lower, upper, err := s.clocks.Difference(s.at, effectSample(tip, eff))
	if err != nil {
		return false, fmt.Errorf("mvcc: clock interval for %v: %w", tip, err)
	}

	if lower > 0 {
		return choose(false, "numerically after boundary"), nil
	}

	if upper <= 0 {
		return choose(true, "numerically before boundary"), nil
	}

	s.ambiguous++

	return choose(true, "ambiguous; fixed causal inclusion"), nil
}

func (s *transactionSnapshot) prepare(ctx context.Context, requested []string) error {
	var keys []string

	for _, key := range requested {
		if s.views[key] == nil {
			keys = append(keys, key)
		}
	}

	if len(keys) == 0 {
		return nil
	}

	if s.views == nil {
		s.views = make(map[string]*snapshotReadView)
	}
	// Cloud still needs a read to distinguish an evicted key from a miss.
	if s.engine.cloudReader != nil {
		for _, key := range keys {
			if _, _, _, err := s.engine.GetSnapshotInternal(key); err != nil {
				return err
			}
		}
	}

	s.clocks = s.engine.clockEvidence()
	view := newSnapshotReadView(s.engine, ctx)
	view.subscription = subscriptionBlocking

	if s.invisible == nil {
		s.invisible = make(map[string]bool)
		if h := s.engine.horizon; h != nil && !h.Empty() {
			h.mu.Lock()
			for _, group := range h.groups {
				for _, entry := range group.entries {
					s.invisible[entry.txnID] = true
				}
			}
			h.mu.Unlock()
		}
	}

	view.invisible = s.invisible

	var frozen map[string]snapshotFrontier

	err := view.discover(keys, func(key string) ([]Tip, error) {
		_, captured := view.frontiers[key]

		live, err := view.capture(key)
		if err != nil || captured {
			return live, err
		}

		// A sibling may already have been read or written. Include its
		// selected history alongside live competition for fork choice only.
		var selected []Tip
		if old := s.views[key]; old != nil {
			selected = old.frontiers[key].resolved
		} else if written, ok := s.writeFrontiers[key]; ok {
			selected = written
		} else {
			f := view.frontiers[key]

			tips, err := s.selectFrontier(ctx, key, f.index.Tips())
			if err != nil {
				return nil, err
			}

			if tipsEqual(tips, f.index.Tips()) {
				return live, nil
			}

			selected = tips

			if frozen == nil {
				frozen = make(map[string]snapshotFrontier)
			}

			frozen[key] = snapshotFrontier{index: keytrie.NewTipSet(tips...), resolved: selected}
		}

		if !tipsEqual(selected, live) {
			f := view.frontiers[key]
			f.resolved = compactTips(slices.Concat(selected, live))
			view.frontiers[key] = f

			return f.resolved, nil
		}

		return live, nil
	})
	if err != nil {
		return err
	}

	// Discovery needs live competition, but value reads consume only the
	// frontier selected at the transaction boundary.
	maps.Copy(view.frontiers, frozen)

	for key, anchors := range view.anchors {
		if s.views[key] != nil {
			continue
		}

		f := view.frontiers[key]
		if written, ok := s.writeFrontiers[key]; ok {
			f.index = keytrie.NewTipSet(written...)
			f.resolved = written
			view.frontiers[key] = f
		}
		// An unresolved bind from another projection can supply the value
		// only if selected by this view. Keep the live competition result.
		if len(anchors) != 0 {
			selected, err := s.selectFrontier(ctx, key, slices.Concat(f.resolved, anchors))
			if err != nil {
				return err
			}

			f.resolved = selected
			view.frontiers[key] = f
			view.anchors[key] = nil
		}
		// Admission consumes the raw index tips. Reduction uses their
		// effective dependencies, frozen at discovery.
		s.engine.retainReadTips(s.history, key, f.index.Tips(), f.resolved)
		s.views[key] = view
	}

	return nil
}
