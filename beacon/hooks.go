package beacon

import (
	"github.com/swytchdb/engine/beacon/events"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

var Hooks = events.Hooks

type Participant = events.Participant

// Publish the bindings before running startup handlers synchronously.
// Each module owns its work and failure handling.
func completeBootstrap(e *effects.Engine) {
	for _, binding := range []struct{ kind, key string }{
		{events.ClusterSafety, events.ClusterSafetyKey},
		{events.KeySafety, events.KeySafetyKey},
		{events.Placement, events.PlacementKey},
	} {
		Hooks.PolicyKeyAvailable.Run(func(f func(*effects.Engine, string, string)) {
			f(e, binding.kind, binding.key)
		})
	}

	Hooks.ClusterBootstrapComplete.Run(func(f func(*effects.Engine)) { f(e) })
}

func (b *Beacon) connected(id pb.NodeID) bool {
	if id == b.cfg.NodeID {
		return true
	}

	if b.pm != nil {
		if health := b.pm.HealthTable(); health != nil {
			if p := health.Get(id); p != nil {
				return p.IsReplicationTarget()
			}
		}
	}

	return false
}

// Only the membership observer publishes these events. Temporary discovery
// candidates never enter the projection.
func (b *Beacon) publishTopology(members map[uint64]MemberInfo) {
	b.projection = make([]Participant, 0, len(members))
	for id, m := range members {
		loc := m.Location
		if id == uint64(b.cfg.NodeID) {
			loc = b.cfg.Location
		}

		b.projection = append(b.projection, Participant{NodeID: pb.NodeID(id), Location: loc, Connected: b.connected(pb.NodeID(id))})
	}

	Hooks.ProvideFullTopology.Run(func(f func(*effects.Engine, []Participant)) { f(b.engine, b.projection) })
}

func (b *Beacon) publishReachability() {
	for i, p := range b.projection {
		if connected := b.connected(p.NodeID); connected != p.Connected {
			p.Connected = connected
			b.projection[i] = p

			Hooks.UpsertTopology.Run(func(f func(*effects.Engine, Participant)) { f(b.engine, p) })
		}
	}
}
