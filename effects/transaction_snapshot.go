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
	history        *historyOverlay
	engine         *Engine
	at             stn.Sample
	expiryAt       time.Time // Redis TTLs are wall dates, separate from elapsed-clock coordinates
	clocks         *stn.Clocks
	views          map[string]*snapshotReadView
	writeFrontiers map[string][]Tip
	decided        map[Tip]bool
	ambiguous      int
}

func (e *Engine) newTransactionSnapshot() *transactionSnapshot {
	return &transactionSnapshot{
		engine:   e,
		at:       stn.Sample{Domain: uint64(e.nodeID), Tick: e.clock.Now().UnixNano()},
		expiryAt: time.Now(),
		clocks:   e.clockEvidence(),
	}
}

func (s *transactionSnapshot) tips(ctx context.Context, key string) (*keytrie.TipSet, error) {
	if err := s.prepare(ctx, []string{key}); err != nil {
		return nil, err
	}

	v := s.views[key]

	tips := v.frontiers[key].resolved
	if len(tips) == 0 {
		return nil, nil
	}

	return keytrie.NewTipSet(tips...), nil
}

// writeTips records the raw frontier consumed by a blind write. A subsequent
// read prepares visibility using this same cut, including an empty selection.
func (s *transactionSnapshot) writeTips(ctx context.Context, key string) ([]Tip, error) {
	if view := s.views[key]; view != nil {
		return view.frontiers[key].resolved, nil
	}

	if tips, ok := s.writeFrontiers[key]; ok {
		return tips, nil
	}
	// Emit has already subscribed. Only a potential Cloud miss needs the
	// read backstop: reconstructLocal returns empty tips if all are tentative.
	current := s.engine.index.ContainsInternal(key).Tips()
	if s.engine.cloudReader != nil && (s.engine.subscriptionOnlyTips(current) || len(s.engine.resolveTipDeps(current)) == 0) {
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
	s.engine.retainReadTips(s.history, key, tips, s.engine.resolveTipDeps(tips))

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

	lower, upper, err := s.clocks.Difference(s.at, effectSample(eff))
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
	// Bootstrap the history without materializing a discarded live value.
	// Cloud's read-miss backstop currently needs a reconstruction to distinguish
	// authoritative nil from an evicted key; retain that path when configured.
	// Ordinary reads reconstruct only the selected historical view below.
	for _, key := range keys {
		if s.engine.cloudReader != nil {
			if _, _, _, err := s.engine.GetSnapshotInternal(key); err != nil {
				return err
			}
		} else if !s.engine.freeMissEligible(key) {
			if err := s.engine.ensureSubscribed(key); err != nil {
				return err
			}
		}
	}

	live := newSnapshotReadView(s.engine, ctx)
	if err := live.discover(keys, live.capture); err != nil {
		return err
	}

	for key := range live.anchors {
		tips := slices.Concat(live.frontiers[key].resolved, live.anchors[key])

		d := newDag(s.engine, key, "")
		if err := d.prepare(tips); err != nil {
			return err
		}

		for _, tip := range d.topoOrder {
			eff := d.nodes[tip]
			if eff.GetTxnBind() != nil && s.engine.horizon != nil && s.engine.horizon.IsInvisible(eff.GetTxnId()) {
				s.engine.horizon.WaitForClear(eff.GetTxnId())
				// Completion can reveal verdicts and competitors. Recollect
				// the closure before publishing any value from this read.
				return s.prepare(ctx, keys)
			}
		}

		s.engine.observeTemporalDag(d)
	}
	// Collect all currently available DAG evidence before membership, not an
	// early read-admission gate. Existing inclusion/exclusion decisions win
	// over subsequent numerical tightening.
	s.clocks = s.engine.clockEvidence()

	view, err := s.engine.historicalReadView(ctx, keys, func(key string) ([]Tip, error) {
		if old := s.views[key]; old != nil {
			return old.frontiers[key].resolved, nil
		}

		if tips, ok := s.writeFrontiers[key]; ok {
			return tips, nil
		}

		_, err := live.capture(key)
		if err != nil {
			return nil, err
		}
		// Keep the actual selected frontier for Context.Emit's consumed
		// tips. resolveTipDeps is a reconstruction operation: substituting
		// pending WATCH/transaction tips here would turn valid consumed
		// tips into stale ancestors before the existing commit protocol.
		tips := live.frontiers[key].index.Tips()

		return s.selectFrontier(ctx, key, tips)
	}, live)
	if err != nil {
		return err
	}

	for key, anchors := range view.anchors {
		selected := view.frontiers[key].resolved
		s.engine.retainReadTips(s.history, key, selected, s.engine.resolveTipDeps(selected), anchors)

		if s.views[key] == nil {
			s.views[key] = view
		}
	}

	for _, key := range keys {
		if s.views[key] == nil {
			s.views[key] = view
		}
	}

	return nil
}
