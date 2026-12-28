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
	"sync/atomic"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
	"google.golang.org/protobuf/proto"
)

// ErrTxnAborted is returned by Flush when a transaction loses FWW or
// encounters a real conflict that cannot be resolved.
var ErrTxnAborted = errors.New("transaction aborted")

// TxnAbortError preserves the decision for diagnostics without exposing
// transaction details in the client error. Evidence identifies the effect
// that triggered the decision, when known.
type TxnAbortError struct {
	Stage, Reason       string
	TxnID, CompetingTxn string
	Evidence            Tip
}

func (*TxnAbortError) Error() string { return ErrTxnAborted.Error() }
func (*TxnAbortError) Unwrap() error { return ErrTxnAborted }

// ErrTxnAmbiguous is returned when a published bind could not be confirmed by
// every subscriber. Its effects may become visible; callers must not treat
// this as a definite abort or automatically retry the transaction.
var ErrTxnAmbiguous = errors.New("transaction outcome unknown; commit may have occurred")

// ErrRegionPartitioned is returned by Flush in SafeMode when not all
// same-region peers are reachable.
var ErrRegionPartitioned = errors.New("region partitioned: not all same-region peers are reachable")

// ErrBootstrapIncomplete is returned by ensureSubscribed when the bootstrap
// could not fetch the full causal chain because some peers are unreachable.
// A background retry continues until the chain is complete.
var ErrBootstrapIncomplete = errors.New("bootstrap incomplete: some peers unreachable")

// ErrAuthorityDropped signals that HandleRemote rejected the inbound
// effect because this node has no authority over the key. The
// transport layer interprets this as "do not respond" — neither ACK
// nor NACK is sent — so the sender's tracked replication times out
// rather than counting us as a successful first-ACK replica. The
// sender's other peers (those with authority) still get the chance
// to accept the write.
var ErrAuthorityDropped = errors.New("authority dropped: not subscribed to this key")

// DefaultSerializationThreshold is the number of consecutive aborts on a
// key before escalating to serialized coordination.
const DefaultSerializationThreshold = 3

// txnState constants for pendingTxn.state.
const (
	txnStatePending   uint32 = 0
	txnStateCommitted uint32 = 1
	txnStateAborted   uint32 = 2
	txnStateAmbiguous uint32 = 3
)

// pendingTxn tracks a transaction awaiting NACK resolution.
type pendingTxn struct {
	txnID          string // transaction ID (matches TxnId on emitted effects)
	txnHLC         time.Time
	originNode     pb.NodeID
	forkChoiceHash []byte           // precomputed ForkChoiceHash(originNode, txnHLC)
	bindOffset     Tip              // offset of the TransactionalBindEffect
	keys           []pendingTxnKey  // read-only after creation
	state          atomic.Uint32    // txnState*
	done           chan struct{}    // closed on decision
	resolved       chan struct{}    // closed after evaluation and evidence publication
	responses      []*pb.NackNotify // immutable once resolved closes
	proofSources   []Tip            // predecessor snapshots actually used in resolution
}

type pendingTxnKey struct {
	key          string
	consumedTips []Tip
	newTip       Tip
	readOnly     bool              // only NoopEffect on this key (phantom write detection)
	collection   pb.CollectionKind // collection kind
	elementIDs   [][]byte          // element IDs our tx touches on this key
}

// hasWritesSince validates an observation against the current key history.
// NOOPs and snapshots can replace the observed tips without changing the value.
// Tentative effects do not write a value until their bind arrives. Follow these
// wrappers to find actual writes, stopping at the observed causal boundary.
func (e *Engine) hasWritesSince(key string, observed []Tip, txnID string) bool {
	return e.newWriteObservation(key, observed, txnID).changed()
}

// observationCheck validates writes and, for admission, bound observations.
// It reuses only successfully checked immutable history. Each call reads the
// current frontier anew; unseen tips are always checked, and a
// failed or incomplete walk is never recorded as safe.
type observationCheck struct {
	engine       *Engine
	key          string
	txnID        string
	observed     []Tip
	frontier     *keytrie.TipSet
	validated    map[Tip]bool
	load         func(Tip) (*pb.Effect, error)
	newTip       Tip // nonzero enables bind admission in addition to write validation
	competingTxn string
	abort        *TxnAbortError
}

func (e *Engine) newWriteObservation(key string, observed []Tip, txnID string) *observationCheck {
	w := &observationCheck{
		engine: e, key: key, txnID: txnID, observed: observed,
		validated: make(map[Tip]bool, len(observed)),
		load:      func(t Tip) (*pb.Effect, error) { return e.getEffect(key, t) },
	}
	for _, tip := range observed {
		w.validated[tip] = true
	}

	return w
}

// Admission also honors binds that only read this key. Observing their NOOP
// does not order their later bind, even though no value has changed. WATCH
// continues to use write-only validation through newWriteObservation.
func (e *Engine) newAdmissionCheck(key string, observed []Tip, txnID string, newTip Tip) *observationCheck {
	w := e.newWriteObservation(key, observed, txnID)
	w.newTip = newTip
	// Admission may decline a stale observation, but it must never hydrate
	// history or wait on peers to establish that a candidate is safe.
	w.load = func(t Tip) (*pb.Effect, error) {
		if eff, ok := e.effectCache.Get(t); ok {
			return eff, nil
		}

		return nil, ErrEffectNotFound
	}

	return w
}

func (w *observationCheck) changed() bool {
	w.competingTxn = ""
	w.abort = nil

	e, key, txnID := w.engine, w.key, w.txnID
	w.frontier = e.index.ContainsInternal(key)

	current := w.frontier.Tips()
	if len(current) == 0 && len(w.observed) != 0 {
		w.abort = &TxnAbortError{Reason: "frontier_disappeared"}

		return true
	}

	// A repeated check usually sees the same tips or just our own effects.
	var stack []Tip

	for _, tip := range current {
		if !w.validated[tip] {
			stack = append(stack, tip)
		}
	}

	if len(stack) == 0 {
		return false
	}

	seen := make(map[Tip]bool)
	ancestry := newAncestrySearch(key, w.observed, w.load)

	var losses recordedLosses

	for len(stack) > 0 {
		tip := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if seen[tip] || w.validated[tip] {
			continue
		}

		seen[tip] = true

		eff, err := w.load(tip)
		if err != nil {
			if ancestry.contains(tip) {
				continue
			}

			w.abort = &TxnAbortError{Reason: "ancestry_unavailable", Evidence: tip}

			return true
		}

		if !effectHasAddress(eff, key) {
			continue
		}

		losses.observe(eff)

		if losses.rejected(eff) {
			for ref := range losses.deps(key, eff) {
				stack = append(stack, r(ref))
			}

			continue
		}

		if eff.GetTxnId() != txnID || txnID == "" {
			writes := eff.GetTxnId() == "" && (eff.GetData() != nil || eff.GetMeta() != nil)
			if eff.GetTxnBind() != nil {
				// The bind, not its pre-bind effects, must be in our past.
				if ancestry.contains(tip) {
					continue
				}

				effects, err := collectBindEffects(eff, key, w.load)
				if err != nil {
					w.abort = &TxnAbortError{Reason: "bind_effects_unavailable", Evidence: tip, CompetingTxn: eff.GetTxnId()}

					return true
				}

				for _, bound := range effects {
					writes = writes || bound.GetData() != nil || bound.GetMeta() != nil || bound.GetRowWrite() != nil
				}

				if w.newTip != (Tip{}) {
					if reason := w.bindConflict(effects); reason != "" {
						w.abort = &TxnAbortError{Reason: reason, CompetingTxn: eff.GetTxnId(), Evidence: tip}
						if !writes {
							w.competingTxn = eff.GetTxnId()
						}

						return true
					}

					writes = false
				}
				// Continue through a disjoint bind. An older unseen write on
				// this path can still invalidate the observation.
			}

			if writes {
				if !ancestry.contains(tip) {
					w.abort = &TxnAbortError{Reason: "unobserved_write", CompetingTxn: eff.GetTxnId(), Evidence: tip}

					return true
				}

				continue
			}
		}

		for dep := range keyDeps(key, eff) {
			stack = append(stack, r(dep))
		}
	}

	for tip := range seen {
		w.validated[tip] = true
	}

	return false
}

// bindConflict checks admission against the already verified per-key bind
// chain. Missing evidence retains the conservative shared-key conflict.
func (w *observationCheck) bindConflict(bound []*pb.Effect) string {
	var theirs predicateEvidence
	for _, eff := range bound {
		theirs.add(eff)
	}

	complete := true
	ours := collectTxnEffects(w.txnID, w.key, func(t Tip) (*pb.Effect, error) {
		eff, err := w.load(t)
		if err != nil {
			complete = false
		}

		return eff, err
	}, w.newTip)
	conflict, evidence := predicateEvidenceConflict(ours, theirs)

	switch {
	case !complete:
		return "local_effects_unavailable"
	case !evidence:
		return "shared_key_fallback"
	case conflict:
		return "predicate_conflict"
	default:
		return ""
	}
}

func (e *Engine) nackCandidatesWithVerdicts(order *nackOrder, ptxn *pendingTxn, key string, details []*pb.NackTipDetail, verdicts verdictMap) ([]*pb.NackTipDetail, error) {
	queue := append([]*pb.NackTipDetail(nil), details...)
	visited := make(map[Tip]bool)

	var candidates []*pb.NackTipDetail

	for len(queue) > 0 {
		cur := queue[len(queue)-1]
		queue = queue[:len(queue)-1]

		tip := r(cur.GetRef())
		if visited[tip] {
			continue
		}

		visited[tip] = true

		if cur.GetIsData() || cur.GetIsBind() {
			candidates = append(candidates, cur)

			continue
		}

		eff := order.nodes[tip]
		if eff == nil {
			// The selected graph terminates at the common snapshot.
			if len(cur.GetDeps()) != 0 && order.err != nil && findPendingKey(ptxn, key) != nil {
				return nil, ErrTxnAmbiguous
			}

			continue
		}

		if eff.GetSnapshot() != nil {
			if err := e.harvestResponseVerdicts(tip, eff, verdicts); err != nil {
				return nil, err
			}
		}

		if order.contains(tip) {
			continue
		}

		for ref := range keyDeps(key, eff) {
			dt := r(ref)
			if visited[dt] || order.contains(dt) {
				continue
			}

			eff := order.nodes[dt]
			if eff == nil {
				if order.err != nil && findPendingKey(ptxn, key) != nil {
					return nil, ErrTxnAmbiguous
				}

				continue
			}

			queue = append(queue, nackCandidateDetail(dt, eff))
		}
	}

	return candidates, nil
}

func (e *Engine) evaluateNacksWithVerdicts(ptxn *pendingTxn, groups []keyNacks, verdicts verdictMap) (map[string]Tip, error) {
	ptxn.proofSources = nil
	if verdicts[ptxn.txnID].verdict == pb.Verdict_LOST {
		return nil, &TxnAbortError{Stage: "certification", Reason: "recorded_loss", TxnID: ptxn.txnID, Evidence: verdicts[ptxn.txnID].snapshotTip}
	}

	type candidate struct {
		order    *nackOrder
		key      string
		detail   *pb.NackTipDetail
		txn      string
		conflict bool
		defeated string
	}

	var candidates []candidate

	for _, group := range groups {
		key := group.key

		order := e.nackOrder(ptxn, key, group.details...)

		tips, err := e.nackCandidatesWithVerdicts(order, ptxn, key, group.details, verdicts)
		if err != nil {
			return nil, err
		}

		if findPendingKey(ptxn, key) == nil {
			continue
		}

		for _, tip := range tips {
			candidates = append(candidates, candidate{order: order, key: key, detail: tip})
		}
	}

	if verdicts[ptxn.txnID].verdict == pb.Verdict_LOST {
		return nil, &TxnAbortError{Stage: "certification", Reason: "recorded_loss", TxnID: ptxn.txnID, Evidence: verdicts[ptxn.txnID].snapshotTip}
	}

	// A conflicting decision is sufficient to lose, even if another
	// contender is still undecided. Check all verdicts before waiting on
	// priority. Predicate-disjoint binds can coexist with either outcome.
	for i := range candidates {
		c := &candidates[i]
		if c.detail.GetIsBind() {
			eff := c.order.nodes[r(c.detail.GetRef())]
			if eff.GetTxnBind() == nil {
				return nil, ErrTxnAmbiguous
			}

			c.txn = eff.GetTxnId()
		}

		// Ordering and predicate checks are shared by priority gating and
		// the final decision rather than walking the same candidate twice.
		var err error

		c.conflict, c.defeated, err = e.classifyNackWithOrder(c.order, ptxn, c.key, c.detail, verdicts)
		if err != nil {
			return nil, err
		}

		if c.conflict && verdicts[c.txn].verdict == pb.Verdict_WON {
			reason := "recorded_winner"
			if verdicts[c.txn].settledWin() {
				reason = "settled_winner"
			}

			return nil, &TxnAbortError{Stage: "certification", Reason: reason, TxnID: ptxn.txnID, CompetingTxn: c.txn, Evidence: r(c.detail.GetRef())}
		}
	}

	defeated := make(map[string]Tip)
	proofSources := make(map[Tip]bool)

	for _, c := range candidates {
		if c.conflict {
			return nil, ErrTxnAmbiguous
		}

		if verdicts.adjudicated(c.txn) {
			source := verdicts[c.txn].snapshotTip
			if !proofSources[source] {
				proofSources[source] = true
				ptxn.proofSources = append(ptxn.proofSources, source)
			}

			continue
		}

		if c.defeated != "" {
			defeated[c.defeated] = r(c.detail.GetRef())
		}
	}

	return defeated, nil
}

// Capture local contenders at the response boundary. Their keys and priority
// are immutable. Even if one finishes immediately its evidence remains usable.
func (e *Engine) priorityCandidates() []*pendingTxn {
	var prior []*pendingTxn

	e.pendingTxns.Range(func(_ Tip, txn *pendingTxn) bool {
		if txn.resolved != nil {
			prior = append(prior, txn)
		}

		return true
	})

	return prior
}

// Compare the binds outside nodeMu using the same evidence as commit.
func (e *Engine) priorityPredecessors(prior []*pendingTxn, ref Tip, eff *pb.Effect) []*pendingTxn {
	if len(prior) == 0 {
		return nil
	}

	detail := nackCandidateDetail(ref, eff)

	out := prior[:0]
	for _, txn := range prior {
		if !ForkChoiceLess(txn.forkChoiceHash, detail.GetBindForkChoiceHash()) {
			continue
		}

		for _, kb := range eff.GetTxnBind().GetKeys() {
			key := bindKeyString(kb)
			if findPendingKey(txn, key) == nil {
				continue
			}

			order := e.nackOrder(txn, key, detail)
			if order.ordered(txn, detail) {
				continue
			}
			// As in certification, only proven disjointness rules out
			// competition. Another shared key may still require a wait.
			if order.err == nil && order.bindPredicatesDisjoint(txn, key, eff.GetTxnId(), ref) {
				continue
			}

			out = append(out, txn)

			break
		}
	}

	return out
}

// finishPriorityResponse waits without nodeMu, then forwards the evidence the
// predecessor used, including keys the requester need not subscribe to. A
// bounded wait without evidence leaves the original unresolved NACK intact;
// evaluateNacks will return an ambiguous result, never infer an abort.
func (e *Engine) finishPriorityResponse(ref *pb.EffectRef, nacks []*pb.NackNotify, prior []*pendingTxn) []*pb.NackNotify {
	if len(prior) == 0 {
		return nacks
	}

	timer := time.NewTimer(horizonFallbackWait)
	defer timer.Stop()

	for _, txn := range prior {
		select {
		case <-txn.resolved:
		case <-timer.C:
			return nacks
		}

		for _, response := range txn.responses {
			forwarded := proto.Clone(response).(*pb.NackNotify)
			forwarded.Conflicting = ref
			nacks = append(nacks, forwarded)
		}

		for _, pk := range txn.keys {
			nacks = append(nacks, e.buildEnrichedNack(pk.key, ref, e.index.ContainsInternal(pk.key).Tips()))
		}
	}

	return nacks
}

// A NACK is evidence of divergence, not of competition. Use the same
// key projection, common snapshot and reachability as reconstruction.
type nackOrder struct {
	ours     Tip
	nodes    evidenceGraph
	ancestry *causalIndex
	err      error
}

func (e *Engine) nackOrder(txn *pendingTxn, key string, details ...*pb.NackTipDetail) *nackOrder {
	var ours Tip
	if k := findPendingKey(txn, key); k != nil {
		ours = k.newTip
	} else if e.effectCache != nil {
		if _, ok := e.effectCache.Get(txn.bindOffset); ok {
			ours = txn.bindOffset
		}
	}

	tips := make([]Tip, 0, 1+len(details))
	if ours != (Tip{}) {
		tips = append(tips, ours)
	}

	for _, detail := range details {
		if tip := r(detail.GetRef()); tip != (Tip{}) {
			tips = append(tips, tip)
		}
	}

	d := newDag(e, key, "")
	nodes, err := d.bindEvidence(tips)
	ancestry := nodes.ancestry(key)
	ancestry.losses = d.lost

	return &nackOrder{ours: ours, nodes: nodes, ancestry: ancestry, err: err}
}

func (order *nackOrder) contains(target Tip) bool {
	return order.ours != (Tip{}) && order.ancestry.reaches(order.ours, target)
}

func (order *nackOrder) ordered(ptxn *pendingTxn, detail *pb.NackTipDetail) bool {
	rival := r(detail.GetRef())

	return order.contains(rival) || order.ancestry.reaches(rival, ptxn.bindOffset)
}

// classifyNackWithOrder decides both sides of fork choice in one pass. Ordered or
// predicate-disjoint effects coexist; a settled winner takes precedence over hash order.
// The returned transaction ID identifies a defeated competitor, when known.
func (e *Engine) classifyNackWithOrder(order *nackOrder, ptxn *pendingTxn, key string, detail *pb.NackTipDetail, verdicts verdictMap) (conflict bool, defeated string, err error) {
	// Commutative effects: never conflict
	if !detail.GetIsData() && !detail.GetIsBind() {
		// MetaEffect, SubscriptionEffect, SerializationEffect, NoopEffect
		return false, "", nil
	}

	if order.ordered(ptxn, detail) {
		return false, "", nil
	}

	if detail.GetIsBind() {
		theirBindOffset := r(detail.GetRef())

		theirTxnID := order.nodes[theirBindOffset].GetTxnId()
		if theirTxnID != "" && theirTxnID == ptxn.txnID {
			return false, "", nil // our own bind
		}

		if verdicts[theirTxnID].verdict == pb.Verdict_LOST {
			return false, "", nil
		}

		if order.err != nil {
			return false, "", ErrTxnAmbiguous
		}

		if order.bindPredicatesDisjoint(ptxn, key, theirTxnID, theirBindOffset) {
			return false, "", nil // disjoint predicates — can coexist
		}

		// We are deciding our first outcome. Even an open win has passed
		// its horizon. Only an independently decided branch can challenge it.
		if verdicts[theirTxnID].verdict == pb.Verdict_WON {
			return true, "", nil
		}

		if ForkChoiceLess(detail.GetBindForkChoiceHash(), ptxn.forkChoiceHash) {
			// Their hash is lower → they win, we lose, abort.
			return true, "", nil
		}

		if detail.GetRef() != nil && ForkChoiceLess(ptxn.forkChoiceHash, detail.GetBindForkChoiceHash()) {
			return false, theirTxnID, nil
		}

		return false, "", nil
	}

	// Transactional effect without a bind: in-progress, not yet competing
	if detail.GetIsTransactional() {
		return false, "", nil
	}

	// Mixing transactional and non-transactional operations has no isolation
	// guarantee. An unordered ordinary write does not defeat a published bind:
	// reconstruction cannot derive that transaction loss from competing binds.
	// Writes observed before publication are still checked by hasWritesSince.
	return false, "", nil
}

// Evaluate predicates on the same selected projections as fork choice.
func (order *nackOrder) bindPredicatesDisjoint(ptxn *pendingTxn, key, theirTxnID string, theirBindOffset Tip) bool {
	if ptxn.txnID == "" || theirTxnID == "" {
		return false
	}

	conflict, known := order.hasPredicateConflict(ptxn.txnID, theirTxnID, key, theirBindOffset)

	return known && !conflict
}

// findPendingKey finds the pendingTxnKey for a given key name.
func findPendingKey(ptxn *pendingTxn, key string) *pendingTxnKey {
	for i := range ptxn.keys {
		if ptxn.keys[i].key == key {
			return &ptxn.keys[i]
		}
	}

	return nil
}

// finish publishes one terminal decision and wakes waiters exactly once.
// Ambiguous ends the local wait without claiming commit or abort; an already
// recorded decision always takes priority over a later attempt.
func (ptxn *pendingTxn) finish(state uint32) bool {
	if ptxn.state.CompareAndSwap(txnStatePending, state) {
		close(ptxn.done)

		return true
	}

	return false
}
