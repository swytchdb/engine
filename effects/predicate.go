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
	"bytes"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Engine-side predicate evaluator — mirrors sql/predicate.go but
// operates directly on the proto types (*pb.Predicate,
// *pb.RowWriteEffect) so fork-choice in effects/ can run predicate
// conflict checks without importing sql/.
//
// Per-key effects shared by admission, certification and reconstruction.
type predicateEvidence struct {
	obs              []*pb.ObservationEffect
	rw               []*pb.RowWriteEffect
	wholeRead, write bool
	member           *pb.DataEffect // only a single explicitly scoped keyed write
}

func (p *predicateEvidence) add(eff *pb.Effect) {
	switch {
	case eff.GetNoop() != nil:
		p.wholeRead = true
	case eff.GetObservation() != nil:
		p.obs = append(p.obs, eff.GetObservation())
	case eff.GetRowWrite() != nil:
		p.rw = append(p.rw, eff.GetRowWrite())
		p.write = true
	case eff.GetData() != nil || eff.GetMeta() != nil:
		d := eff.GetData()
		if !p.write && eff.GetMemberScoped() && d.GetCollection() == pb.CollectionKind_KEYED {
			p.member = d
		} else {
			p.member = nil
		}

		p.write = true
	}
}

func (p predicateEvidence) reader() bool {
	return !p.write && (p.wholeRead || len(p.obs) != 0)
}

// collectTxnEffects reads transaction-local effects using the caller's
// selected history. A different transaction ID ends that branch.
func collectTxnEffects(txnID, key string, load func(Tip) (*pb.Effect, error), startTips ...Tip) (result predicateEvidence) {
	var zero Tip

	complete := true

	visited := make(map[Tip]bool, 16)

	stack := make([]Tip, 0, len(startTips))
	for _, t := range startTips {
		if t != zero {
			stack = append(stack, t)
		}
	}

	for len(stack) > 0 {
		off := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if visited[off] {
			continue
		}

		visited[off] = true

		eff, err := load(off)
		if err != nil {
			complete = false

			continue
		}
		// A different TxnId terminates this branch — we've crossed
		// into somebody else's history.
		if eff.GetTxnId() != txnID {
			continue
		}

		if string(eff.GetIKey()) == key {
			result.add(eff)
		}
		// Use allDeps so that starting from a bind walks its
		// per-key NewTips, not just its top-level Deps.
		for dep := range allDeps(eff) {
			d := r(dep)
			if !visited[d] {
				stack = append(stack, d)
			}
		}
	}

	if !complete {
		// Missing effects could include a whole-key observation.
		result.member = nil
	}

	return
}

func (order *nackOrder) hasPredicateConflict(ourTxnID, theirTxnID, key string, theirBindOffset Tip) (conflict bool, bothSidesHadEvidence bool) {
	ours := collectTxnEffects(ourTxnID, key, order.nodes.load, order.ours)
	theirs := collectTxnEffects(theirTxnID, key, order.nodes.load, theirBindOffset)

	return predicateEvidenceConflict(ours, theirs)
}

func predicateEvidenceConflict(ours, theirs predicateEvidence) (conflict bool, known bool) {
	// NOOP records a whole-key read. A transaction can also write that
	// same key, so classify the complete projection, not just its tip.
	if ours.reader() && theirs.reader() {
		return false, true
	}
	// Only point operations can use the keyed ID as their full predicate.
	// Never narrow a whole-key observation or a mixed projection.
	if ours.member != nil && theirs.member != nil && !ours.wholeRead && !theirs.wholeRead &&
		len(ours.obs)+len(theirs.obs)+len(ours.rw)+len(theirs.rw) == 0 {
		return bytes.Equal(ours.member.GetId(), theirs.member.GetId()), true
	}
	// Keep predicate refinement for explicit row observations and writes.
	// An unqualified reader facing a writer falls back to key conflict.
	if len(ours.obs)+len(ours.rw) == 0 || len(theirs.obs)+len(theirs.rw) == 0 {
		return false, false
	}

	for _, o := range ours.obs {
		if o.GetPredicate() == nil {
			continue
		}

		for _, w := range theirs.rw {
			if predicateMatches(o.GetPredicate(), w) {
				return true, true
			}
		}
	}

	for _, o := range theirs.obs {
		if o.GetPredicate() == nil {
			continue
		}

		for _, w := range ours.rw {
			if predicateMatches(o.GetPredicate(), w) {
				return true, true
			}
		}
	}

	return false, true
}

// Three-valued logic: NULL comparisons evaluate to UNKNOWN, which
// reduces to "not a match" at the top level. This conservatively
// widens the set of commits — a write that would have evaluated
// UNKNOWN never triggers a fork conflict, so it's treated as if the
// observation didn't see it. That's the correct conservative stance:
// at worst we allow an extra commit; we never falsely abort.

type predTri uint8

const (
	predFalse predTri = iota
	predTrue
	predUnknown
)

// predicateMatches reports whether the given row satisfies the
// predicate. NULL / UNKNOWN degrades to false.
func predicateMatches(p *pb.Predicate, rw *pb.RowWriteEffect) bool {
	if p == nil || rw == nil {
		return false
	}

	return predEval(p, rw) == predTrue
}

func predEval(p *pb.Predicate, rw *pb.RowWriteEffect) predTri {
	switch p.GetKind() {
	case pb.Predicate_BOOL:
		if p.GetBoolVal() {
			return predTrue
		}

		return predFalse

	case pb.Predicate_AND:
		acc := predTrue

		for _, child := range p.GetChildren() {
			r := predEval(child, rw)
			if r == predFalse {
				return predFalse
			}

			if r == predUnknown {
				acc = predUnknown
			}
		}

		return acc

	case pb.Predicate_OR:
		acc := predFalse

		for _, child := range p.GetChildren() {
			r := predEval(child, rw)
			if r == predTrue {
				return predTrue
			}

			if r == predUnknown {
				acc = predUnknown
			}
		}

		return acc

	case pb.Predicate_NOT:
		r := predEval(p.GetChild(), rw)
		switch r {
		case predTrue:
			return predFalse
		case predFalse:
			return predTrue
		case predUnknown:
			return predUnknown
		}

		return predUnknown

	case pb.Predicate_CMP:
		return predCmp(int(p.GetCol()), p.GetOp(), p.GetLiteral(), rw)

	case pb.Predicate_COL_CMP:
		return predColCmp(int(p.GetCol()), p.GetOp(), int(p.GetCol2()), rw)

	case pb.Predicate_IS_NULL:
		col := int(p.GetCol())
		if col < 0 || col >= len(rw.GetColumns()) {
			return predUnknown
		}

		if rw.GetColumns()[col].GetKind() == pb.TypedValue_NULL_VALUE {
			return predTrue
		}

		return predFalse
	}

	return predUnknown
}

func predCmp(col int, op pb.PredicateCmpOp, lit *pb.TypedValue, rw *pb.RowWriteEffect) predTri {
	if col < 0 || col >= len(rw.GetColumns()) {
		return predUnknown
	}

	if lit == nil {
		return predUnknown
	}

	left := rw.GetColumns()[col]
	if left.GetKind() == pb.TypedValue_NULL_VALUE || lit.GetKind() == pb.TypedValue_NULL_VALUE {
		return predUnknown
	}

	return compareTypedValues(left, op, lit)
}

func predColCmp(leftCol int, op pb.PredicateCmpOp, rightCol int, rw *pb.RowWriteEffect) predTri {
	if leftCol < 0 || leftCol >= len(rw.GetColumns()) {
		return predUnknown
	}

	if rightCol < 0 || rightCol >= len(rw.GetColumns()) {
		return predUnknown
	}

	l := rw.GetColumns()[leftCol]

	r := rw.GetColumns()[rightCol]
	if l.GetKind() == pb.TypedValue_NULL_VALUE || r.GetKind() == pb.TypedValue_NULL_VALUE {
		return predUnknown
	}

	return compareTypedValues(l, op, r)
}

func compareTypedValues(a *pb.TypedValue, op pb.PredicateCmpOp, b *pb.TypedValue) predTri {
	if a.GetKind() == b.GetKind() {
		switch a.GetKind() {
		case pb.TypedValue_NULL_VALUE:
			return predUnknown
		case pb.TypedValue_INT:
			return predCmpFromInt(cmp3Int(a.GetIntVal(), b.GetIntVal()), op)
		case pb.TypedValue_FLOAT:
			return predCmpFromInt(cmp3Float(a.GetFloatVal(), b.GetFloatVal()), op)
		case pb.TypedValue_TEXT:
			return predCmpFromInt(cmp3Str(a.GetTextVal(), b.GetTextVal()), op)
		case pb.TypedValue_BLOB:
			return predCmpFromInt(bytes.Compare(a.GetBlobVal(), b.GetBlobVal()), op)
		}

		return predUnknown
	}
	// Cross-type numeric promotion.
	if isNumericKind(a.GetKind()) && isNumericKind(b.GetKind()) {
		af := numericKindAsFloat(a)
		bf := numericKindAsFloat(b)

		return predCmpFromInt(cmp3Float(af, bf), op)
	}

	return predUnknown
}

func isNumericKind(k pb.TypedValue_Kind) bool {
	return k == pb.TypedValue_INT || k == pb.TypedValue_FLOAT
}

func numericKindAsFloat(v *pb.TypedValue) float64 {
	if v.GetKind() == pb.TypedValue_FLOAT {
		return v.GetFloatVal()
	}

	return float64(v.GetIntVal())
}

func cmp3Int(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}

	return 0
}

func cmp3Float(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}

	return 0
}

func cmp3Str(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}

	return 0
}

func predCmpFromInt(c int, op pb.PredicateCmpOp) predTri {
	var yes bool

	switch op {
	case pb.PredicateCmpOp_CMP_EQ:
		yes = c == 0
	case pb.PredicateCmpOp_CMP_LT:
		yes = c < 0
	case pb.PredicateCmpOp_CMP_LE:
		yes = c <= 0
	case pb.PredicateCmpOp_CMP_GT:
		yes = c > 0
	case pb.PredicateCmpOp_CMP_GE:
		yes = c >= 0
	default:
		return predUnknown
	}

	if yes {
		return predTrue
	}

	return predFalse
}
