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

// Package v2 implements B+ trees with predicate-validated lexical graph pages.
// Operations participate in the supplied context's transaction.
package v2

import (
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph/bplus"
)

const (
	Algorithm   = bplus.AlgorithmV2
	RootRegion  = bplus.RootRegion
	RegionLabel = bplus.RegionLabel
)

var (
	ErrExists        = bplus.ErrExists
	ErrNotFound      = bplus.ErrNotFound
	ErrCorrupt       = bplus.ErrCorrupt
	ErrUninitialized = bplus.ErrUninitialized
)

type (
	Tree    = bplus.Tree
	Options = bplus.Options
	Entry   = bplus.Entry
)

func Open(key string) *Tree { return bplus.OpenV2(key) }
func Create(c *effects.Context, key string, opts Options) (*Tree, error) {
	return bplus.CreateV2(c, key, opts)
}
