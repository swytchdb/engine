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

package config

import (
	"math"
	"testing"

	"github.com/swytchdb/engine/placement"
)

func TestResolveSnapshot(t *testing.T) {
	c := NewConfiguration()
	c.Current().Fallback().SetF(1)
	rules := c.Proposed()
	rules.Fallback().SetF(2)
	rules.Prefixes().Assign("seat/").SetF(3)

	key := "seat/~/12A"
	rules.Prefixes().Assign(key).SetF(4)

	p := rules.Exact().Assign(key).SetF(5).SetLevel(2).SetRelative(true).SetRelativeLevel(1)
	if err := p.Allow().SetPath("one/a", placement.Path{"earth", "eu"}); err != nil {
		t.Fatal(err)
	}

	if err := p.Deny().SetPath("one~a", placement.Path{"earth", "eu", "fi/dc"}); err != nil {
		t.Fatal(err)
	}

	for _, state := range []uint8{Draft, Pending, Deploying, Active} {
		c.SetState(state)

		loaded, err := ConfigurationFromSnap(c.Snapshot())
		if err != nil {
			t.Fatal(err)
		}

		if loaded.State() != state {
			t.Fatal("lost deployment state")
		}

		for _, rules := range []*Rules{loaded.Current(), loaded.Proposed()} {
			for k, want := range map[string]uint32{"other": 2, "seat/1": 3, key + "/a": 4, key: 5} {
				if rules == loaded.Current() {
					want = 1
				}

				got, err := rules.ResolvePolicy(k)
				if err != nil {
					t.Fatal(err)
				}

				if got.F() != want {
					t.Fatalf("state %d key %q got %d want %d", state, k, got.F(), want)
				}

				if want == 5 {
					ok := placement.Eligibility(got, placement.Path{"earth", "eu", "nl"})
					if !got.Relative() || got.RelativeLevel() != 1 || !ok(placement.Path{"earth", "eu", "fi", "dc"}) || ok(placement.Path{"earth", "eu", "fi/dc"}) || len(got.Permitted()) != 1 {
						t.Fatal("lost restrictions on reload")
					}
				}
			}
		}
	}
}

func TestInvalidConfiguration(t *testing.T) {
	var missing *Rules
	if _, err := missing.ResolvePolicy("key"); err == nil {
		t.Fatal("missing rules")
	}

	rules := NewRules()

	p := rules.Fallback()
	if err := p.SetD(math.MaxUint32).SetF(math.MaxUint32).Validate(); err == nil {
		t.Fatal("overflow")
	}

	if err := p.Allow().SetPath("empty", nil); err == nil {
		t.Fatal("empty domain")
	}

	p.SetD(0).SetF(0).Deny().Names().Add("missing")

	if _, err := rules.ResolvePolicy("key"); err == nil {
		t.Fatal("missing prohibited path")
	}
}

func TestRelativeBoundary(t *testing.T) {
	rules := NewRules()
	p := rules.Fallback().SetRelative(true).SetRelativeLevel(1).SetF(1)

	for _, d := range []uint32{0, 1} {
		for _, level := range []uint32{0, 1, 2} {
			p.SetD(d).SetLevel(level)

			_, err := rules.ResolvePolicy("key")
			if d == 1 && level <= 1 {
				if err != ErrInsufficientDomainDepth {
					t.Fatalf("level %d: %v", level, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		}
	}

	if err := p.SetRelative(false).SetLevel(0).Validate(); err != nil {
		t.Fatal(err)
	}
}
