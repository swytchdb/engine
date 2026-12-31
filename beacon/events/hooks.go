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
