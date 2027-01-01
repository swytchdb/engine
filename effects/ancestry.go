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
	pb "github.com/swytchdb/engine/cluster/proto"
)

// SubscriptionFetcher enrolls a subscriber before capturing a peer's
// frontier. Only one peer is asked for history. A nil error certifies receipt
// of the complete response, including an explicit refusal by a non-holder.
type SubscriptionFetcher interface {
	SubscribeAncestry(key string, notify *pb.OffsetNotify, peer pb.NodeID, history bool,
		have func(Tip) bool, receive func(Tip, []byte, bool) error) (*pb.NackNotify, error)
}

// VisitAncestry walks a logical key through the registered providers.
func (p *Engine) VisitAncestry(key string, root Tip, visit func(Tip, *pb.Effect, bool) bool) {
	p.VisitAncestryInternal(logicalAddress(key), root, visit)
}

// VisitAncestryInternal accepts a complete trie address.
func (p *Engine) VisitAncestryInternal(key string, root Tip, visit func(Tip, *pb.Effect, bool) bool) {
	p.visitFrontier(key, []Tip{root}, nil, visit, false)
}

// ServeFrontierInternal answers an incoming peer request. A single-record
// request stops the visitor after the first result.
func (p *Engine) ServeFrontierInternal(key string, roots, acquired []Tip, visit func(Tip, *pb.Effect, bool) bool) {
	p.visitFrontier(key, roots, acquired, visit, true)
}

func (p *Engine) visitFrontier(key string, stack, acquired []Tip, visit func(Tip, *pb.Effect, bool) bool, isLocalOnly bool) {
	// Either the leaf or just its resident vertices can be evicted between
	// frames. Keep the stream's original references through the last frame.
	d := p.dagFor(key)

	var members dagMembers

	if d != nil {
		d.mu.Lock()
		members = d.dagMembers
		d.mu.Unlock()
	}

	// Process requested branches first. Below a known root we only
	// enumerate remaining DAG members, without reopening reclaimed history.
	var below []Tip

	seen := make(map[Tip]struct{}, len(acquired))
	for _, tip := range acquired {
		seen[tip] = struct{}{}
	}

	for len(stack) > 0 || len(below) > 0 {
		optional := len(stack) == 0

		var tip Tip
		if optional {
			tip, below = below[len(below)-1], below[:len(below)-1]
		} else {
			tip, stack = stack[len(stack)-1], stack[:len(stack)-1]
		}

		if _, ok := seen[tip]; ok {
			continue
		}

		seen[tip] = struct{}{}

		var (
			v          *vertex
			eff, local *pb.Effect
		)

		if d != nil {
			d.mu.Lock()
			v = members.vertexLocked(tip)
			local = members.seedLocked(tip)
			d.mu.Unlock()
		}

		if !optional || v != nil {
			current := make(Effects, 1)
			current.seed(p, tip, local)
			eff = Hooks.getEffects(p, key, isLocalOnly, current, tip)[tip]
		}

		root := v != nil && v.Effect() == eff && v.Root()
		if !visit(tip, eff, root) {
			return
		}

		if eff != nil {
			for ref := range keyDeps(key, eff) {
				if dep := r(ref); dep != (Tip{}) {
					if optional || root {
						below = append(below, dep)
					} else {
						stack = append(stack, dep)
					}
				}
			}
		}
	}
}

// receiveAncestry makes an acquired record available to closure. Only a
// provider's actual history boundary can mark a vertex as a root.
func (e *Engine) receiveAncestry(key string, tip Tip, data []byte, isRoot bool, staged vertices) error {
	if len(data) > 0 {
		if err := e.storeWireData(key, tip, data, staged); err != nil {
			return err
		}
	}

	if isRoot {
		v := staged[tip]
		if v == nil {
			v = e.vertex(key, tip)
		}

		if v != nil {
			v.MarkRoot()
		}
	}

	return nil
}
