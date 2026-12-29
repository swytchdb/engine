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
	"log/slog"
	"sync/atomic"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/stn"
)

// The elapsed-clock contract permits up to 0.1% rate error. Clock origins
// need not agree. NewHLC projects monotonic elapsed time into wire timestamps;
// durable offset ranges delimit restarts within a stable node ID. This bound is not an RTT estimate.
const elapsedClockRatePPM = 1000

type temporalEvidence struct {
	current    atomic.Pointer[stn.Clocks]
	firstEpoch uint64
}

type temporalObservation struct {
	before, after stn.Sample
}

const (
	temporalDepsObserved uint32 = 1 << iota
	temporalReceiptObserved
)

// merge publishes immutable evidence without serializing readers or writers.
// A failed CAS means another writer strengthened the graph: replay against that
// version so neither writer's constraints are overwritten. Samples are fixed by
// the caller; retrying must not change the time of an observation.
func (t *temporalEvidence) merge(base *stn.Clocks, observations []temporalObservation) {
	for {
		next := base
		for _, observation := range observations {
			updated, err := next.Before(observation.before, observation.after)
			if err != nil {
				// A violated clock assumption supplies no numerical evidence.
				// DAG reconstruction and fork choice are unaffected.
				slog.Debug("mvcc: rejected numerical clock observation", "before", observation.before, "after", observation.after, "error", err)

				continue
			}

			next = updated
		}

		if next == base || t.current.CompareAndSwap(base, next) {
			return
		}

		base = t.current.Load()
	}
}

// Existing effects encode their clock domain in the high bits of the
// zero-based sequence. Crossing a domain is valid within a running engine.
func sampleEpoch(seq uint64) uint64 { return (max(seq, 1) - 1) >> 46 }

func (e *Engine) clockEpoch() uint64 {
	// Before the first mint, nextOff can still name the previous lifetime.
	return max(e.temporal.firstEpoch, sampleEpoch(e.nextOff.Load()))
}

func effectSample(t Tip, eff *pb.Effect) stn.Sample {
	// Offsets start at one. Pending transaction tips can still have offset zero.
	return stn.Sample{Domain: eff.GetNodeId(), Epoch: sampleEpoch(t[1]), Tick: eff.GetHlc().AsTime().UnixNano()}
}

func (e *Engine) clockEvidence() *stn.Clocks {
	if c := e.temporal.current.Load(); c != nil {
		return c
	}

	c, err := stn.NewClocks(elapsedClockRatePPM)
	if err != nil {
		panic(err) // fixed, validated implementation constant
	}

	if e.temporal.current.CompareAndSwap(nil, c) {
		return c
	}

	return e.temporal.current.Load()
}

// observeInGraph accumulates inequalities from resident DAG dependencies.
// It never fetches history, gates a read, or chooses a transaction winner.
// Only ingestion samples a receipt. A prepared DAG retries dependency evidence
// until all parents have been observed; completed resident vertices are skipped.
// A publisher already holds the projection for the effect's own address.
// Each key in a bind has a separate projection.
func (e *Engine) observeInGraph(tip Tip, v *vertex, receipt bool, nodes vertices, projection *keyDAG) {
	eff := v.Effect()
	if eff.GetHlc() == nil {
		return
	}

	observed := v.Temporal()

	receipt = receipt && eff.GetNodeId() != uint64(e.nodeID) && observed&temporalReceiptObserved == 0
	if observed&temporalDepsObserved != 0 && !receipt {
		return
	}

	child := effectSample(tip, eff)

	// Most effects have only a few dependencies. Keep that common case on
	// the stack, while allowing transaction envelopes with larger frontiers.
	var local [8]temporalObservation

	observations := local[:0]

	var completed uint32
	if observed&temporalDepsObserved == 0 {
		completed |= temporalDepsObserved

		observeParent := func(key string, ref *pb.EffectRef, dag *keyDAG) {
			parent := nodes[r(ref)].Effect()
			if parent == nil {
				if dag == nil {
					dag = e.dagFor(key)
				}

				parent = e.lookupVertex(dag, r(ref)).Effect()
			}

			if parent == nil {
				completed &^= temporalDepsObserved

				return
			}
			// Immutable effects with no timestamp cannot supply numerical
			// evidence; unlike an absent parent, retrying cannot fix them.
			if parent.GetHlc() != nil {
				observations = append(observations, temporalObservation{effectSample(r(ref), parent), child})
			}
		}
		for _, ref := range eff.GetDeps() {
			observeParent(string(eff.GetIKey()), ref, projection)
		}

		for _, kb := range eff.GetTxnBind().GetKeys() {
			observeParent(bindKeyString(kb), kb.GetNewTip(), nil)
		}
	}

	if receipt {
		// Actual local receipt is a causal observation, not a claim of
		// symmetric delay. DAG timestamp differences remain the primary
		// information source; this also bounds old, sparsely written keys.
		received := stn.Sample{Domain: uint64(e.nodeID), Epoch: e.clockEpoch(), Tick: e.clock.Now().UnixNano()}
		observations = append(observations, temporalObservation{child, received})
		completed |= temporalReceiptObserved
	}

	if len(observations) != 0 {
		e.temporal.merge(e.clockEvidence(), observations)
	}

	if completed != 0 {
		// Publish completion after merging. Concurrent observers may repeat
		// work, but never skip evidence that is still waiting to publish.
		v.MarkTemporal(completed)
	}
}

func temporalDebug(ctx context.Context, at stn.Sample, tip Tip, decision string) {
	if slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.DebugContext(ctx, "mvcc: historical membership", "boundary_node", at.Domain, "boundary_ns", at.Tick, "tip", tip, "decision", decision)
	}
}
