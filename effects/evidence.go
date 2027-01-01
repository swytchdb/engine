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
	"iter"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

// Snapshots supplied before wire normalization may only have a logical key.
func snapshotAddress(eff *pb.Effect) string {
	if key := eff.GetIKey(); len(key) > 0 {
		return string(key)
	}

	return logicalAddress(string(eff.GetKey()))
}

// proofRecords reads explicit ownership edges only. Value ancestry is neither
// fetched nor interpreted here; the snapshot already owns these vertices.
func (p *Engine) proofRecords(owner Tip, eff *pb.Effect) (map[Tip]*pb.Effect, error) {
	if len(eff.GetEvidencePackage()) != 0 {
		// A response can be evaluated before publication. Its private proof
		// travels with the snapshot and needs no prior DAG membership.
		v := newVertex(eff)
		if err := p.resolveProof(owner, v); err != nil {
			return nil, err
		}

		return v.proof, nil
	}

	records := make(map[Tip]*pb.Effect)

	key := snapshotAddress(eff)

	queue := uniqueEvidence(eff)
	for len(queue) != 0 {
		tip := queue[len(queue)-1]
		queue = queue[:len(queue)-1]

		if records[tip] != nil {
			continue
		}

		proof := Hooks.ApplyGetEffects(p, key, false, tip)[tip]
		if proof == nil {
			return nil, fmt.Errorf("snapshot evidence %v: %w", tip, ErrEffectNotFound)
		}

		records[tip] = proof
		queue = append(queue, uniqueEvidence(proof)...)
	}

	return records, nil
}

func settledSnapshotVerdicts(owner Tip, snap *pb.SnapshotEffect) iter.Seq2[string, verdictEntry] {
	return func(yield func(string, verdictEntry) bool) {
		if snap.GetOutstandingSubscribers() == nil || len(snap.GetOutstandingSubscribers().GetNodeIds()) != 0 {
			return
		}

		for txn, outcome := range snap.GetTxnVerdicts() {
			if outcome == pb.Verdict_WON || outcome == pb.Verdict_LOST {
				if !yield(txn, verdictEntry{verdict: outcome, snapshotTip: owner, outstanding: snap.GetOutstandingSubscribers(), proven: true, settled: true}) {
					return
				}
			}
		}
	}
}

// adjudicated binds need no further competition discovery. An open win can
// still lose to another participant; a recorded loss cannot defeat anyone.
func (v verdictMap) adjudicated(txn string) bool {
	entry := v[txn]

	return entry.verdict == pb.Verdict_LOST || entry.settled && entry.verdict == pb.Verdict_WON
}

// mergeResponseVerdicts preserves disagreement as an ambiguous response rather
// than letting response order choose a transaction outcome.
func mergeResponseVerdicts(dst, src verdictMap) error {
	for txn, entry := range src {
		if prior, ok := dst[txn]; ok && prior.verdict != entry.verdict {
			return ErrTxnAmbiguous
		}

		dst.retain(txn, entry)
	}

	return nil
}

// Keep response disagreement visible even when retain would prefer a settled
// entry. Different snapshots must not silently select different outcomes.
func (e *Engine) harvestResponseVerdicts(tip Tip, eff *pb.Effect, verdicts verdictMap) error {
	// Ingestion and candidate discovery share this map. Do not validate the
	// same immutable proof again when the metadata pass already accepted it.
	known := len(eff.GetSnapshot().GetTxnVerdicts()) != 0
	for txn := range eff.GetSnapshot().GetTxnVerdicts() {
		if entry, ok := verdicts[txn]; !ok || entry.snapshotTip != tip {
			known = false

			break
		}
	}

	if known {
		return nil
	}

	incoming := make(verdictMap)
	if err := e.harvestProofVerdicts(tip, eff, incoming); err != nil {
		return err
	}

	return mergeResponseVerdicts(verdicts, incoming)
}

// proofVerdicts trusts outcomes with explicitly completed subscriber responses.
// Other outcomes use the ordinary bind evaluator against the packaged graph.
func (e *Engine) proofVerdicts(owner Tip, eff *pb.Effect) (verdictMap, error) {
	snap := eff.GetSnapshot()

	verdicts := make(verdictMap)
	for txn, entry := range settledSnapshotVerdicts(owner, snap) {
		verdicts.retain(txn, entry)
	}

	if len(verdicts) > 0 && len(verdicts) == len(snap.GetTxnVerdicts()) {
		return verdicts, nil
	}

	records, err := e.proofRecords(owner, eff)
	if err != nil {
		return nil, err
	}

	binds := make(map[Tip]*pb.Effect)

	for _, ref := range eff.GetSnapshot().GetEvidence().GetBinds() {
		tip := r(ref)

		bind := records[tip]
		if bind.GetTxnBind() == nil || bind.GetTxnId() == "" {
			return nil, fmt.Errorf("invalid proof bind %v", tip)
		}

		binds[tip] = bind
	}

	keys := make(map[string][]Tip)

	for tip, record := range binds {
		for _, kb := range record.GetTxnBind().GetKeys() {
			key := bindKeyString(kb)
			keys[key] = append(keys[key], tip)
		}
	}

	lost, _, err := e.losersOnKeysAt(keys, func(string) []Tip { return nil }, nil, nil, false, nil, nil, records)
	if err != nil {
		return nil, err
	}

	for _, record := range binds {
		verdict := pb.Verdict_WON
		if _, loses := lost[record.GetTxnId()]; loses {
			verdict = pb.Verdict_LOST
		}

		verdicts[record.GetTxnId()] = verdictEntry{verdict: verdict, snapshotTip: owner, outstanding: snap.GetOutstandingSubscribers(), proven: true}
	}

	return verdicts, nil
}

func (e *Engine) harvestProofVerdicts(tip Tip, eff *pb.Effect, verdicts verdictMap) error {
	if eff.GetSnapshot().GetEvidence() == nil {
		verdicts.harvest(tip, eff.GetSnapshot())

		for txn, entry := range settledSnapshotVerdicts(tip, eff.GetSnapshot()) {
			verdicts.retain(txn, entry)
		}

		return nil
	}

	derived, err := e.proofVerdicts(tip, eff)
	if err != nil {
		return err
	}

	for txn, entry := range derived {
		verdicts.retain(txn, entry)
	}

	return nil
}

func uniqueEvidence(eff *pb.Effect) []Tip {
	proof := eff.GetSnapshot().GetEvidence()

	refs := slices.Concat(proof.GetBinds(), proof.GetDeps())
	if len(refs) == 0 {
		return nil
	}

	seen := make(map[Tip]bool, len(refs))

	tips := make([]Tip, 0, len(refs))
	for _, ref := range refs {
		tip := Tip{ref.GetNodeId(), ref.GetOffset()}
		if !seen[tip] {
			seen[tip] = true
			tips = append(tips, tip)
		}
	}

	return tips
}

// MarshalEffect preserves proof references on recovered snapshots. New verdicts
// never generate proof graphs. Each recovered record precedes its owner and
// shared nested proofs appear once.
func (p *Engine) MarshalEffect(eff *pb.Effect) ([]byte, error) {
	if eff.GetSnapshot().GetEvidence() == nil || len(eff.GetEvidencePackage()) != 0 {
		return MarshalEffect(eff)
	}

	if p == nil {
		return nil, fmt.Errorf("cannot package snapshot evidence without history")
	}

	key := snapshotAddress(eff)
	seen := make(map[Tip]uint8)

	var (
		records []*pb.EvidenceRecord
		visit   func(Tip) error
	)

	visit = func(tip Tip) error {
		if seen[tip] == 2 {
			return nil
		}

		if seen[tip] == 1 {
			return fmt.Errorf("cyclic snapshot evidence at %v", tip)
		}

		proof := Hooks.ApplyGetEffects(p, key, true, tip)[tip]
		if proof == nil {
			return fmt.Errorf("snapshot evidence %v: %w", tip, ErrEffectNotFound)
		}

		seen[tip] = 1

		for _, dep := range uniqueEvidence(proof) {
			if err := visit(dep); err != nil {
				return err
			}
		}

		data, err := MarshalEffect(proof)
		if err != nil {
			return err
		}

		records = append(records, &pb.EvidenceRecord{Ref: toPbRef(tip), EffectData: data})
		seen[tip] = 2

		return nil
	}
	for _, tip := range uniqueEvidence(eff) {
		if err := visit(tip); err != nil {
			return nil, err
		}
	}

	wire := proto.Clone(eff).(*pb.Effect)
	wire.EvidencePackage = records

	return MarshalEffect(wire)
}

// Decode into the owner's private graph. No partially validated package
// becomes visible to a concurrent importer, even on a failed transfer.
func (p *Engine) resolveProof(owner Tip, v *vertex) error {
	records := make(map[Tip]*pb.Effect)

	for _, record := range v.eff.GetEvidencePackage() {
		id := r(record.GetRef())
		if id == (Tip{}) || id == owner || records[id] != nil {
			return fmt.Errorf("invalid evidence identity %v for %v", id, owner)
		}

		member := new(pb.Effect)
		if err := UnmarshalEffect(record.GetEffectData(), member); err != nil {
			return err
		}

		if len(member.GetEvidencePackage()) > 0 {
			return fmt.Errorf("nested evidence packages must be flattened")
		}

		records[id] = member
	}

	// Retain the immutable wire package with the owner. An asynchronous
	// observer can serialize it after the active projection has gone away.
	visiting := make(map[Tip]bool)
	v.proof = make(map[Tip]*pb.Effect)

	var visit func(Tip) error

	visit = func(id Tip) error {
		if id == owner || id == (Tip{}) || visiting[id] {
			return fmt.Errorf("invalid snapshot evidence %v for %v", id, owner)
		}

		if v.proof[id] != nil {
			return nil
		}

		member := records[id]
		if member == nil {
			// Validate the proof against this package or an existing DAG
			// member. Acquiring history here would re-enter the provider
			// that is still installing this very package.
			member = p.seed(snapshotAddress(v.eff), id)
		}

		if member == nil {
			return fmt.Errorf("snapshot %v: evidence %v is missing", owner, id)
		}

		visiting[id] = true

		for _, dep := range uniqueEvidence(member) {
			if err := visit(dep); err != nil {
				return err
			}
		}

		delete(visiting, id)
		v.proof[id] = member
		v.size += member.EstimatedResidentBytes()

		return nil
	}
	for _, id := range uniqueEvidence(v.eff) {
		if err := visit(id); err != nil {
			return err
		}
	}

	return nil
}
