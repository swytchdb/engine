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
	"github.com/swytchdb/engine/keytrie"
)

// SafetyMode determines write behavior during network partitions.
type SafetyMode int

const (
	SafeMode   SafetyMode = iota // blocks writes when quorum is unreachable
	UnsafeMode                   // allows writes during partitions, forming branches
)

// KeyRangeRule maps a key pattern to a safety mode.
type KeyRangeRule struct {
	Pattern string
	Mode    SafetyMode
}

// EngineConfig holds configuration for creating an Engine.
type EngineConfig struct {
	// BuildVersion identifies the application in standalone mode. Empty means
	// unknown and retains compatibility evidence. Clustered engines use their
	// broadcaster's MinimumVersion, including its local node.
	BuildVersion string
	// DataDir enables a disk tier for retained per-key history. Empty keeps memory-only behavior.
	DataDir string
	// ForceStart skips only the clean shutdown check for an existing participant.
	ForceStart bool
	NodeID     pb.NodeID
	// Capabilities are opaque names supplied by the frontend.
	Capabilities []string
	// Location is the startup path from region to the most specific domain.
	// A nil path defaults to ["earth"].
	Location      []string
	Broadcaster   Broadcaster     // nil for standalone
	RTTProvider   PeerRTTProvider // nil disables RTT-based leader selection
	DefaultMode   SafetyMode
	KeyRangeRules []KeyRangeRule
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

// ModeForKey returns the safety mode for a key. First matching rule wins.
func (c *EngineConfig) ModeForKey(key string) SafetyMode {
	for _, rule := range c.KeyRangeRules {
		if keytrie.MatchGlob(key, rule.Pattern) {
			return rule.Mode
		}
	}

	return c.DefaultMode
}
