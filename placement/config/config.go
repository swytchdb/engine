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

// Package config resolves Graph policy records from a caller-supplied configuration.
package config

//go:generate go run ../../cmd/effectgen -schema policy.effects -package config -out policy_gen.go

import (
	"errors"
	"fmt"
	"math"

	"github.com/swytchdb/engine/graph"
	"github.com/swytchdb/engine/placement"
)

const (
	Draft uint8 = iota
	Pending
	Deploying
	Active
)

var ErrInsufficientDomainDepth = errors.New("positive D requires a fault level greater than the relative boundary level")

// ResolvePolicy selects an exact key, longest byte prefix, or fallback in
// the supplied rules. The caller chooses the rules independently of state.
func (rules *Rules) ResolvePolicy(key string) (*Policy, error) {
	if rules == nil {
		return nil, fmt.Errorf("rules unavailable")
	}

	p := rules.Fallback()
	if key != "" && rules.Exact().Names().Contains(key) {
		p = rules.Exact().record(key)
	} else {
		prefixes := rules.Prefixes()

		names := prefixes.Names()
		for n := len(key); n > 0; n-- {
			if names.Contains(key[:n]) {
				p = prefixes.record(key[:n])

				break
			}
		}
	}

	if err := p.Validate(); err != nil {
		return nil, err
	}

	return p, nil
}

// Assign returns the unique editable record for a nonempty prefix or exact
// key. Use Rules.Fallback for the default. Graph escapes child names.
func (s *Selectors) Assign(name string) *Policy {
	if name == "" {
		panic("empty selector")
	}

	s.Names().Add(name)

	return s.record(name)
}

func (s *Selectors) record(name string) *Policy {
	records := s.Child("records")

	return graph.Bind(&records, name, PolicyType)
}

func (d *Domains) record(name string) *graph.ListField[string] {
	records := d.Child("records")

	return graph.Bind(&records, name, graph.ListType(graph.StringCodec))
}

// SetPath stores a path as individual labels under a caller-chosen record name.
func (d *Domains) SetPath(name string, path placement.Path) error {
	if name == "" || len(path) == 0 {
		return fmt.Errorf("domain requires a name and a nonempty path")
	}

	d.record(name).Replace(path...)
	d.Names().Add(name)

	return nil
}

func (d *Domains) paths() []placement.Path {
	names := d.Names().Values()
	if len(names) == 0 {
		return nil
	}

	paths := make([]placement.Path, 0, len(names))
	for _, name := range names {
		paths = append(paths, d.record(name).Values())
	}

	return paths
}

func (p *Policy) Permitted() []placement.Path  { return p.Allow().paths() }
func (p *Policy) Prohibited() []placement.Path { return p.Deny().paths() }

func (p *Policy) Validate() error {
	if p.Relative() && p.D() > 0 && p.Level() <= p.RelativeLevel() {
		return ErrInsufficientDomainDepth
	}

	if 2*uint64(p.D())+1 > math.MaxInt/(2*uint64(p.F())+1) {
		return fmt.Errorf("placement target overflows int")
	}

	for _, domains := range []*Domains{p.Allow(), p.Deny()} {
		for _, name := range domains.Names().Values() {
			if name == "" || len(domains.record(name).Values()) == 0 {
				return fmt.Errorf("missing domain path for %q", name)
			}
		}
	}

	return nil
}
