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
	"github.com/swytchdb/engine/keytrie"
)

// A snapshot changes how history is represented, not whether our transaction
// conflicts with that history. Exercise the same forks and causal chains with
// zero, one, and two snapshot wrappers, with and without reduced state.
func TestIsRealConflictSnapshotPlacement(t *testing.T) {
	for _, relation := range []string{"concurrent", "ancestor", "descendant", "merged-with-ours", "missing"} {
		for _, ourWins := range []bool{false, true} {
			for depth := 0; depth <= 2; depth++ {
				for _, stateful := range []bool{false, true} {
					for _, reverse := range []bool{false, true} {
						name := fmt.Sprintf("%s/win-%t/depth-%d/state-%t/reverse-%t", relation, ourWins, depth, stateful, reverse)
						t.Run(name, func(t *testing.T) {
							testSnapshotConflict(t, relation, ourWins, depth, stateful, reverse)
						})
					}
				}
			}
		}
	}
}

func testSnapshotConflict(t *testing.T, relation string, ourWins bool, depth int, stateful, reverse bool) {
	t.Helper()

	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	rivalHLC, ourHLC := sTs(100), sTs(200)
	rivalHash := ComputeForkChoiceHash(2, rivalHLC)
	ourNode := pb.NodeID(3)

	for ForkChoiceLess(ComputeForkChoiceHash(ourNode, ourHLC), rivalHash) != ourWins {
		ourNode++
	}

	base := log.putEffect(&pb.Effect{
		Key: []byte("k"), NodeId: 1, Hlc: sTs(1),
		Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}},
	})
	wrap := func(tip Tip, extra ...Tip) Tip {
		for range depth {
			deps := append([]Tip{tip}, extra...)
			if reverse {
				slices.Reverse(deps)
			}

			snap := &pb.SnapshotEffect{}
			if stateful {
				snap.State = &pb.ReducedEffect{Collection: pb.CollectionKind_SCALAR}
			}

			tip = log.putEffect(&pb.Effect{
				Key: []byte("k"), NodeId: 1, Hlc: sTs(int64(log.nextOff)), Deps: toPbRefs(deps),
				Kind: &pb.Effect_Snapshot{Snapshot: snap},
			})
		}

		return tip
	}
	bind := func(txn string, parent Tip) (Tip, Tip) {
		node, hlc := pb.NodeID(2), rivalHLC
		if txn == "ours" {
			node, hlc = ourNode, ourHLC
		}

		log.nodeID = uint64(node)
		write := scalarSet("k", txn)
		write.NodeId, write.Hlc, write.TxnId = uint64(node), hlc, txn
		write.Deps = toPbRefs([]Tip{parent})
		data := log.putEffect(write)
		anchor := log.putEffect(&pb.Effect{
			Key: []byte("k"), NodeId: uint64(node), Hlc: hlc, TxnId: txn, Deps: toPbRefs([]Tip{data}),
			Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
				TxnHlc: hlc, OriginatorNodeId: uint64(node),
				Keys: []*pb.TransactionalBindEffect_KeyBind{{
					Key: []byte("k"), NewTip: toPbRef(data), ConsumedTips: toPbRefs([]Tip{parent}),
				}},
			}},
		})
		log.nodeID = 1

		return anchor, data
	}

	var ours, ourData, rival, peer Tip

	switch relation {
	case "ancestor":
		rival, _ = bind("rival", base)
		ours, ourData = bind("ours", wrap(rival))
		peer = rival
	case "descendant":
		ours, ourData = bind("ours", base)
		rival, _ = bind("rival", wrap(ours))
		peer = rival
	default:
		ours, ourData = bind("ours", base)
		rival, _ = bind("rival", base)
		peer = rival

		if relation == "missing" && depth > 0 {
			peer = Tip{99, 123}
		}

		if relation == "merged-with-ours" {
			peer = wrap(peer, ours)
		} else {
			peer = wrap(peer)
		}
	}

	ptxn := &pendingTxn{
		txnID: "ours", bindOffset: ours, forkChoiceHash: ComputeForkChoiceHash(ourNode, ourHLC),
		keys: []pendingTxnKey{{key: logicalAddress("k"), newTip: ourData}},
	}
	nack := e.buildEnrichedNack(logicalAddress("k"), toPbRef(ours), []Tip{peer})

	if len(nack.GetTipDetails()) != 1 {
		t.Fatal("fixture did not advertise its frontier")
	}

	want := !ourWins && relation != "ancestor" && relation != "descendant"
	// Replay's fork choice over the underlying binds is the reference answer;
	// advertising those same binds through wrappers must preserve the decision.
	losers, _, choiceErr := e.losersOnKeyAt(logicalAddress("k"), []Tip{ours, rival}, nil, nil, nil, false)
	if choiceErr != nil {
		t.Fatal(choiceErr)
	}

	_, replayLoses := losers["ours"]

	if replayLoses != want {
		t.Errorf("reference replay loses=%t, want %t", replayLoses, want)
	}

	if relation == "missing" && depth > 0 {
		want = true // incomplete evidence cannot authorize a commit
	}

	if got := e.isRealConflict(ptxn, logicalAddress("k"), nack.GetTipDetails()[0]); got != want {
		t.Errorf("conflict = %t, want %t", got, want)
	}

	conflict, defeated := e.checkNackConflict(ptxn, logicalAddress("k"), nack.GetTipDetails()[0])
	if conflict != want {
		t.Errorf("commit-path conflict = %t, want %t", conflict, want)
	}

	wantDefeated := ourWins && !want && relation != "ancestor" && relation != "descendant"
	if wantDefeated {
		if len(defeated) != 1 || defeated["rival"] != rival {
			t.Errorf("defeated = %v, want underlying rival bind %v", defeated, rival)
		}
	} else if len(defeated) != 0 {
		t.Errorf("unexpected defeated binds: %v", defeated)
	}
}

// A common snapshot really is a safe boundary, even if its folded history is
// no longer fetchable. A snapshot merely at the peer's frontier is not.
func TestIsRealConflictCommonSnapshotBoundary(t *testing.T) {
	log := newSnapshotLog()
	e := newSnapshotEngine(log)
	missing := Tip{99, 123}
	common := log.putEffect(&pb.Effect{
		Key: []byte("k"), NodeId: 1, Hlc: sTs(1), Deps: toPbRefs([]Tip{missing}),
		Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}},
	})
	ours := log.putEffect(&pb.Effect{Key: []byte("k"), Deps: toPbRefs([]Tip{common})})
	bc := &frontierBroadcaster{fetched: make(map[Tip]bool)}
	e.broadcaster = bc
	ptxn := &pendingTxn{bindOffset: ours}
	nack := e.buildEnrichedNack(logicalAddress("k"), toPbRef(ours), []Tip{common})

	if e.isRealConflict(ptxn, logicalAddress("k"), nack.GetTipDetails()[0]) {
		t.Fatal("common ancestry is not a conflict")
	}

	if bc.fetched[missing] {
		t.Fatal("conflict walk fetched below proven common snapshot")
	}
}

func TestNackConflictFetchesWrappedCompetitors(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse-%t", reverse), func(t *testing.T) {
			log := newSnapshotLog()
			peer := newSnapshotEngine(log)
			bc := &frontierBroadcaster{
				fetchable: make(map[Tip][]byte),
				fetched:   make(map[Tip]bool),
			}
			binds := make(map[string]Tip)

			deps := make([]Tip, 0, 2)

			for _, txn := range []string{"a", "b"} {
				data := scalarSet("k", txn)
				data.TxnId = txn
				data.NodeId = log.nodeID
				data.Hlc = sTs(int64(log.nextOff))
				dataTip := log.putEffect(data)
				hlc := sTs(int64(log.nextOff))
				eff := &pb.Effect{Key: []byte("k"), NodeId: log.nodeID, Hlc: hlc, TxnId: txn, Deps: toPbRefs([]Tip{dataTip}), Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{TxnHlc: hlc, OriginatorNodeId: log.nodeID, Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte("k"), NewTip: toPbRef(dataTip)}}}}}
				tip := log.putEffect(eff)
				bc.fetchable[dataTip] = wireEffect(data)
				binds[txn] = tip
				deps = append(deps, tip)
				bc.fetchable[tip] = wireEffect(eff)
			}

			if reverse {
				slices.Reverse(deps)
			}

			snap := &pb.Effect{
				Key: []byte("k"), NodeId: 1, Hlc: sTs(int64(log.nextOff)), Deps: toPbRefs(deps),
				Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}},
			}
			tip := log.putEffect(snap)
			bc.fetchable[tip] = wireEffect(snap)
			// A second data branch keeps the wrapper above the common boundary.
			base := log.putEffect(scalarSet("k", "other"))
			baseEff, _ := peer.effectCache.residentEffect(base)
			bc.fetchable[base] = wireEffect(baseEff)

			nack := peer.buildEnrichedNack(logicalAddress("k"), nil, []Tip{tip, base})
			if len(nack.GetTipDetails()) != 2 {
				t.Fatalf("expected just the two advertised tips, got %v", nack.GetTipDetails())
			}

			local := newTxnTestEngine(bc)
			preSubscribe(local, "k")

			if err := local.HandleNack(nack); err != nil {
				t.Fatal(err)
			}

			// Ingestion supplies the competitor records. Certification consumes only
			// the resident graph and must not reopen the remote history.
			for _, anchor := range binds {
				if !bc.fetched[anchor] {
					t.Fatal("ingestion skipped competitor", anchor)
				}
			}

			clear(bc.fetched)

			ptxn := &pendingTxn{forkChoiceHash: []byte{0}, bindOffset: Tip{42, 1}, keys: []pendingTxnKey{{key: logicalAddress("k"), newTip: base}}}

			defeated, err := local.evaluateNacks(ptxn, []*pb.NackNotify{nack})
			if err != nil || len(bc.fetched) != 0 {
				t.Fatalf("err=%v fetched=%v", err, bc.fetched)
			}

			if len(defeated) != len(binds) {
				t.Fatalf("defeated=%v, want both underlying binds", defeated)
			}

			for txn, anchor := range binds {
				if defeated[txn] != anchor {
					t.Errorf("%s: defeated=%v fetched=%t, want %v", txn, defeated[txn], bc.fetched[anchor], anchor)
				}
			}
		})
	}
}

func TestReachesFromTxBindNewTips(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing-%t", missing), func(t *testing.T) {
			log := newSnapshotLog()
			e := newSnapshotEngine(log)
			target := Tip{8, 1}
			intermediate := Tip{8, 2}

			if !missing {
				intermediate = log.putEffect(&pb.Effect{Key: []byte("other"), Deps: toPbRefs([]Tip{target})})
			}

			bind := log.putEffect(&pb.Effect{
				Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
					Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte("other"), NewTip: toPbRef(intermediate)}},
				}},
			})
			if got := e.reachesFromTxOnKey(&pendingTxn{bindOffset: bind}, logicalAddress("other"), target); got == missing {
				t.Errorf("reaches target = %t, want %t", got, !missing)
			}
		})
	}
}

func TestIsRealConflictWrappedData(t *testing.T) {
	for _, tc := range []struct {
		name, element, txn string
		want               bool
	}{
		{"same-element", "a", "", false},
		{"disjoint-element", "b", "", false},
		{"in-progress", "a", "pending", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := newSnapshotLog()
			e := newSnapshotEngine(log)
			tip := log.putEffect(&pb.Effect{
				Key: []byte("k"), NodeId: 1, Hlc: sTs(1), TxnId: tc.txn,
				Kind: &pb.Effect_Data{Data: &pb.DataEffect{Collection: pb.CollectionKind_KEYED, Id: []byte(tc.element)}},
			})
			ptxn := newTestPendingTxn(pendingTxnKey{key: logicalAddress("k")})

			for depth := range 3 {
				nack := e.buildEnrichedNack(logicalAddress("k"), nil, []Tip{tip})
				if got := e.isRealConflict(ptxn, logicalAddress("k"), nack.GetTipDetails()[0]); got != tc.want {
					t.Errorf("depth %d: conflict=%t, want %t", depth, got, tc.want)
				}

				tip = log.putEffect(&pb.Effect{
					Key: []byte("k"), NodeId: 1, Hlc: sTs(int64(log.nextOff)), Deps: toPbRefs([]Tip{tip}),
					Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}},
				})
			}
		})
	}
}

func TestNackConflictOtherKeyAncestry(t *testing.T) {
	for _, tc := range []struct {
		key        string
		descendant bool
	}{{"k", false}, {"k", true}, {"", false}, {"", true}} {
		t.Run(fmt.Sprintf("key-%q/descendant-%t", tc.key, tc.descendant), func(t *testing.T) {
			key := tc.key
			log := newSnapshotLog()
			e := newSnapshotEngine(log)
			base := log.putEffect(&pb.Effect{Key: []byte(key), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}})
			makeBind := func(txn string, otherParent Tip) (Tip, Tip, Tip) {
				data := log.putEffect(&pb.Effect{Key: []byte(key), TxnId: txn, Deps: toPbRefs([]Tip{base})})
				other := log.putEffect(&pb.Effect{Key: []byte("other"), TxnId: txn, Deps: toPbRefs([]Tip{otherParent})})
				hlc := sTs(int64(log.nextOff))
				bind := log.putEffect(&pb.Effect{
					Key: []byte(key), TxnId: txn, NodeId: 1, Hlc: hlc, Deps: toPbRefs([]Tip{data, other}),
					Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
						TxnHlc: hlc, OriginatorNodeId: 1,
						Keys: []*pb.TransactionalBindEffect_KeyBind{
							{Key: []byte(key), NewTip: toPbRef(data)},
							{Key: []byte("other"), NewTip: toPbRef(other)},
						},
					}},
				})

				return bind, data, other
			}

			var ours, data, other, rival Tip
			if tc.descendant {
				ours, data, other = makeBind("ours", base)
				rival, _, _ = makeBind("rival", ours)
			} else {
				rival, _, _ = makeBind("rival", base)
				ours, data, other = makeBind("ours", rival)
			}

			ptxn := &pendingTxn{
				txnID: "ours", bindOffset: ours, forkChoiceHash: []byte{0xff},
				keys: []pendingTxnKey{{key: logicalAddress(key), newTip: data}, {key: logicalAddress("other"), newTip: other}},
			}
			nack := e.buildEnrichedNack(logicalAddress(key), nil, []Tip{rival})

			if !e.isRealConflict(ptxn, logicalAddress(key), nack.GetTipDetails()[0]) {
				t.Fatal("ordering through another key cannot excuse a concurrent fork on k")
			}

			// The same pair really is ordered on the other key.
			if !tc.descendant && !e.reachesFromTxOnKey(ptxn, logicalAddress("other"), rival) {
				t.Fatal("other-key ancestry proof was lost")
			}
		})
	}
}

func TestNackForkStopsAtCommonState(t *testing.T) {
	for _, localDepth := range []int{0, 2} {
		for _, peerDepth := range []int{0, 2} {
			for _, wrapped := range []bool{false, true} {
				for _, resident := range []bool{false, true} {
					t.Run(fmt.Sprintf("local-%d/peer-%d/wrapped-%t/resident-%t", localDepth, peerDepth, wrapped, resident), func(t *testing.T) {
						log := newSnapshotLog()
						e := newSnapshotEngine(log)
						key := logicalAddress("k")

						retired := Tip{99, 1}
						if resident {
							retired = log.putEffect(scalarSet("k", "folded"))
						}

						state := func(parent Tip) Tip {
							return log.putEffect(&pb.Effect{Key: []byte("k"), Deps: toPbRefs([]Tip{parent}), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}})
						}
						common := state(retired)
						branch := func(depth int, txn string) Tip {
							parent := common
							for range depth {
								parent = state(log.putEffect(&pb.Effect{Key: []byte("k"), Deps: toPbRefs([]Tip{parent}), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}}))
							}

							return closureBind(log, txn, 2, []string{"k"}, map[string]Tip{"k": parent})
						}
						ours, rival := branch(localDepth, "ours"), branch(peerDepth, "rival")
						ourEff, _ := e.effectCache.residentEffect(ours)
						p := &pendingTxn{txnID: "ours", bindOffset: ours, forkChoiceHash: []byte{0}, keys: []pendingTxnKey{{key: key, newTip: r(ourEff.GetTxnBind().GetKeys()[0].GetNewTip())}}}

						peer := rival
						if wrapped {
							peer = state(peer)
						}

						eff, _ := e.effectCache.residentEffect(peer)
						detail := nackCandidateDetail(peer, eff)
						bc := &frontierBroadcaster{fetched: make(map[Tip]bool)}
						e.broadcaster = bc
						preSubscribe(e, "k")
						e.index.InsertInternal(key, nil, keytrie.NewTipSet(ours))
						groups := []keyNacks{{key: key, details: []*pb.NackTipDetail{detail}}}

						verdicts, err := e.receiveFrontiers(advertisedFrontiers(groups))
						if err != nil {
							t.Fatal(err)
						}

						if resident && bc.fetched[retired] {
							t.Error("closure refetched a resident effect")
						}

						clear(bc.fetched)

						if e.nackOrder(p, key, detail).contains(retired) || len(bc.fetched) != 0 {
							t.Fatal("ordering crossed the common state snapshot")
						}

						clear(bc.fetched)

						defeated, err := e.evaluateNacksWithVerdicts(p, groups, verdicts)
						if err != nil || defeated["rival"].Tip != rival {
							t.Fatalf("defeated=%v err=%v", defeated, err)
						}

						if len(bc.fetched) > 0 {
							t.Errorf("commit fetched folded history: %v", bc.fetched)
						}

						clear(bc.fetched)

						rivalEff, _ := e.effectCache.residentEffect(rival)
						if got := e.priorityPredecessors([]*pendingTxn{p}, rival, rivalEff); len(got) != 1 {
							t.Fatal("concurrent predecessor ignored")
						}

						if len(bc.fetched) > 0 {
							t.Errorf("priority fetched folded history: %v", bc.fetched)
						}
					})
				}
			}
		}
	}
}

func (e *Engine) reachesFromTxOnKey(p *pendingTxn, key string, target Tip) bool {
	return e.nackOrder(p, key).contains(target)
}

// Certification-only fixtures provide snapshot evidence without running replication.
func (e *Engine) responseVerdicts(groups []keyNacks) (verdictMap, error) {
	verdicts := make(verdictMap)
	seen := make(map[Tip]bool)

	for _, group := range groups {
		for _, detail := range group.details {
			tip := r(detail.GetRef())
			if seen[tip] || detail.GetIsBind() || detail.GetIsData() {
				continue
			}

			seen[tip] = true

			eff, err := e.getEffect(group.key, tip)
			if err != nil || eff.GetSnapshot() == nil {
				continue
			}

			if err := e.harvestResponseVerdicts(tip, eff, verdicts); err != nil {
				return nil, err
			}
		}
	}

	return verdicts, nil
}

func (e *Engine) defeatedNackTxn(t *testing.T, p *pendingTxn, key string, d *pb.NackTipDetail) string {
	t.Helper()

	_, defeated, err := e.classifyNackWithOrder(e.nackOrder(p, key, d), p, key, d, nil)
	if err != nil {
		t.Fatal(err)
	}

	return defeated
}

// isRealConflict determines whether a NACK Tip represents a real conflict
// with our pending transaction on the given key.
//
// NACK itself only says "peer's tips diverged from your bind's
// ConsumedTips". Whether that divergence is a real conflict is a
// deterministic function of (our effects, their effects, predicate
// rules) — the same predicate and ancestry rules used on every
// node. All call sites must reach the same answer so the client's
// abort/commit signal matches the cluster's view of the bind.
func (e *Engine) isRealConflict(ptxn *pendingTxn, key string, detail *pb.NackTipDetail) bool {
	conflict, _ := e.checkNackConflict(ptxn, key, detail)

	return conflict
}

// checkNackConflict unwraps snapshots and other non-data markers before applying
// fork choice. A snapshot at the peer's frontier is not a cutoff: only ancestry
// already shared with our transaction can be skipped. Missing competing history
// cannot authorize a commit. Keep the defeated bind anchors from the same pass
// so flushTx publishes the same decisions for wrapped and unwrapped competitors.
func (e *Engine) checkNackConflict(ptxn *pendingTxn, key string, detail *pb.NackTipDetail) (bool, map[string]Tip) {
	groups := []keyNacks{{key: key, details: []*pb.NackTipDetail{detail}}}

	verdicts, err := e.responseVerdicts(groups)
	if err != nil || verdicts[ptxn.txnID].verdict == pb.Verdict_LOST {
		return true, nil
	}

	order := e.nackOrder(ptxn, key, detail)

	candidates, err := e.nackCandidatesWithVerdicts(order, ptxn, key, groups[0].details, verdicts)
	if err != nil || verdicts[ptxn.txnID].verdict == pb.Verdict_LOST {
		return true, nil
	}

	var defeated map[string]Tip

	for _, cur := range candidates {
		conflict, txn, err := e.classifyNackWithOrder(order, ptxn, key, cur, verdicts)
		if conflict || err != nil {
			return true, nil
		}

		if txn != "" {
			if defeated == nil {
				defeated = make(map[string]Tip)
			}

			defeated[txn] = r(cur.GetRef())
		}
	}

	return false, defeated
}

// nackCandidates discovers competing envelopes and cached fork-choice evidence.
// Discovery does not decide winners. Unrelated keys can supply evidence without
// subscribing to them or treating their effects as conflicts with our transaction.
func (e *Engine) nackCandidates(ptxn *pendingTxn, key string, details []*pb.NackTipDetail) ([]*pb.NackTipDetail, verdictMap, error) {
	verdicts, err := e.responseVerdicts([]keyNacks{{key: key, details: details}})
	if err != nil {
		return nil, nil, err
	}

	candidates, err := e.nackCandidatesWithVerdicts(e.nackOrder(ptxn, key, details...), ptxn, key, details, verdicts)

	return candidates, verdicts, err
}

// evaluateNacks runs only after every subscriber has responded. First collect
// ALL evidence: a later response can resolve a bind named by an earlier NACK.
// A better hash grants priority, not victory. Without its resolution the
// published transaction remains ambiguous, rather than reporting a false abort.
func (e *Engine) evaluateNacks(ptxn *pendingTxn, nacks []*pb.NackNotify) (map[string]Tip, error) {
	groups := groupNacks(nacks)

	verdicts, err := e.responseVerdicts(groups)
	if err != nil {
		return nil, err
	}

	defeated, err := e.evaluateNacksWithVerdicts(ptxn, groups, verdicts)
	refs := make(map[string]Tip, len(defeated))
	for txn, r := range defeated {
		refs[txn] = r.Tip
	}
	return refs, err
}
