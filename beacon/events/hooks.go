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

// Package events exposes Beacon's actions to modules without importing its
// runtime, which assembles those same modules.
package events

import (
	"context"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/hooks"
)

// Startup is supplied to modules by a Beacon runtime through EngineConfig.Modules.
// A standalone engine with static configuration has no Beacon startup phase.
type Startup struct {
	Context context.Context
	Abort   context.CancelCauseFunc
	Pending []effects.Subscription
}

type Participant struct {
	NodeID    pb.NodeID
	Location  []string
	Connected bool
}

const (
	ClusterSafety = "cluster-safety"
	KeySafety     = "key-safety"
	Placement     = "placement"

	ClusterSafetyKey = "__swytch::dc"
	KeySafetyKey     = "__swytch::kc"
	PlacementKey     = "__swytch::placement"
)

// A full projection replaces all prior members. Disconnected members remain
// present. Locations and the supplied slices are borrowed, read-only values.
type Actions struct {
	ProvideFullTopology      hooks.Filter[func(*effects.Engine, []Participant)]
	UpsertTopology           hooks.Filter[func(*effects.Engine, Participant)]
	PolicyKeyAvailable       hooks.Filter[func(*effects.Engine, string, string)]
	ClusterBootstrapComplete hooks.Filter[func(*effects.Engine)]
}

var Hooks = &Actions{}
