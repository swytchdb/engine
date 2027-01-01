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

	"github.com/swytchdb/engine/keytrie"
)

// A partial recovery batch still shares all fetches and per-key closure work.
// Keep the roots of the associated walks so a timeout can be attributed using
// the vertices already inspected, including a projection covered by a precheck.
type batchEvidence struct {
	keys        map[string]*batchEvidenceKey
	projections map[Tip]*bindEvidenceKeys
}

type bindEvidenceKeys struct {
	txn  string
	keys []string
}

type batchEvidenceKey struct {
	indexed *keytrie.TipSet
	binds   map[Tip]bool // true when encountered in this key's primary walk
	// Keep the emitted dependency edges compact on successful batches.
	// Index them only if a failed batch needs attribution on this key.
	edges [][2]Tip
	deps  map[Tip][]Tip
}

func (k *batchEvidenceKey) dependencies(tip Tip) []Tip {
	if len(k.edges) > 0 {
		if k.deps == nil {
			k.deps = make(map[Tip][]Tip)
		}

		for _, edge := range k.edges {
			k.deps[edge[0]] = append(k.deps[edge[0]], edge[1])
		}

		k.edges = k.edges[:0]
	}

	return k.deps[tip]
}

func (b *batchEvidence) recordIndex(key string, indexed *keytrie.TipSet) {
	if b.keys[key] == nil {
		b.keys[key] = new(batchEvidenceKey)
	}

	b.keys[key].indexed = indexed
}

type projection struct {
	key string
	tip Tip
}

func (op *closureOperation) closureFailure(key string, strict bool) error {
	scoped := !strict && op.batchEvidence != nil && len(op.admitted) > 1

	var (
		err    error
		failed map[projection]error
	)

	for _, worker := range []*closureOperation{op, op.evidence} {
		if worker == nil {
			continue
		}

		for k, w := range worker.work {
			for i, failure := range w.failures {
				if !scoped || worker == op && k == key {
					err = errors.Join(err, failure)
				} else {
					if failed == nil {
						failed = make(map[projection]error)
					}

					failed[projection{k, w.visits[i].tip}] = failure
				}
			}
		}
	}

	if len(failed) == 0 || len(op.batchEvidence.keys[key].binds) == 0 {
		return err
	}
	// The key's own walk is accounted for above. Only an open bind can
	// make another projection's failure part of this key's result.
	scope := op.batchEvidence
	seenBinds := make(map[Tip]bool)

	var stack []projection

	enqueueBind := func(tip Tip) {
		b := scope.projections[tip]
		if b == nil || seenBinds[tip] || op.resolved(b.txn) {
			return
		}

		seenBinds[tip] = true
		for _, other := range b.keys {
			stack = append(stack, projection{other, tip})
			if k := scope.keys[other]; k != nil {
				for _, root := range k.indexed.Tips() {
					stack = append(stack, projection{other, root})
				}
			}
		}
	}
	for tip, primary := range scope.keys[key].binds {
		if primary {
			enqueueBind(tip)
		}
	}

	seen := make(map[projection]bool)

	for len(stack) != 0 {
		p := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if seen[p] {
			continue
		}

		seen[p] = true
		if failure := failed[p]; failure != nil {
			err = errors.Join(err, failure)
		}

		if k := scope.keys[p.key]; k != nil {
			if _, observed := k.binds[p.tip]; observed {
				enqueueBind(p.tip)
			}

			for _, dep := range k.dependencies(p.tip) {
				stack = append(stack, projection{p.key, dep})
			}
		}
	}

	return err
}
