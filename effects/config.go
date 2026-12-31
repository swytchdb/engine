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

import pb "github.com/swytchdb/engine/cluster/proto"

// StoredLocation is a persistence provider's startup observation when the
// configured location changed. Visit supplies retained trie addresses.
type StoredLocation struct {
	Location []string
	Visit    func(func(string) error) error
}

// EngineConfig holds configuration for creating an Engine.
type EngineConfig struct {
	// Modules holds module-specific configuration values for ModInit.
	// The engine does not retain them after startup.
	Modules []any

	// DataDir is available to registered modules during startup.
	DataDir string
	// NodeID defaults to a fresh identity. Startup filters may replace it.
	NodeID pb.NodeID
	// Capabilities are opaque names supplied by the frontend.
	Capabilities []string
	// Location is the startup path from region to the most specific domain.
	// A nil path defaults to ["earth"].
	Location    []string
	Broadcaster Broadcaster // nil for standalone
	// MemoryLimit is the owned resident cache budget (0 = unbounded). It does
	// not change GOMEMLIMIT; configure that separately with headroom for runtime
	// memory and transient allocations outside the owned cache.
	MemoryLimit int64
	// MemoryLimitPercent, when non-zero, expresses the cache budget as a
	// fraction (0,1] of the memory available to this process. Takes
	// precedence over MemoryLimit. Available memory is resolved at startup.
	MemoryLimitPercent float64
	// CompressValues makes this node store data values zstd-compressed inside
	// the effects it emits, trading decompression on read for more resident
	// DAG per byte. Write-side only: the per-effect compression flag drives
	// reading, so nodes with different settings share one DAG.
	CompressValues bool
}
