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

import "testing"

func TestBindExplorationEndsWithResidency(t *testing.T) {
	p := &Engine{}

	tip := Tip{7, 1}
	if err := p.putFixture(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	v := p.vertex(logicalAddress("k"), tip)
	v.MarkExplored()
	p.detach(logicalAddress("k"), tip)

	if p.vertexBytes.Load() != 0 || p.VertexCount() != 0 {
		t.Fatal("reclamation retained vertex memory")
	}

	if err := p.putFixture(tip, residentCutEffect(tip)); err != nil {
		t.Fatal(err)
	}

	if p.vertex(logicalAddress("k"), tip).Explored() {
		t.Fatal("new residency inherited exploration")
	}
}

func (p *Engine) lookupHits() uint64 {
	hits, _, _ := p.DAGStats()

	return hits
}
