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

package hooks

import (
	"slices"
	"testing"
)

func TestReset(t *testing.T) {
	var filter Filter[string]
	filter.Add(20, "c")
	filter.Add(10, "a")
	filter.Add(10, "b")

	var order []string

	filter.Run(func(s string) { order = append(order, s) })

	if !slices.Equal(order, []string{"a", "b", "c"}) {
		t.Fatal(order)
	}

	apply := func() string {
		return filter.Apply("initial", func(s, current string) string { return current + s })
	}
	if got := apply(); got != "initialabc" {
		t.Fatal(got)
	}

	filter.Reset()
	filter.Run(func(string) { t.Fatal("invoked a cleared handler") })

	if got := apply(); got != "initial" {
		t.Fatal(got)
	}

	filter.Add(5, "d")

	if got := apply(); got != "initiald" {
		t.Fatal(got)
	}
}
