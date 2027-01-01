// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package policy

import (
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/swytchdb/engine/beacon/events"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/placement"
)

type (
	topology map[pb.NodeID]events.Participant
	bindings struct{ cluster, keys, placement string }
)

type runtimeState struct {
	bindings

	id         pb.NodeID
	location   placement.Path
	moved      *effects.StoredLocation
	startup    *events.Startup
	watcher    atomic.Pointer[configurationWatcher]
	topology   atomic.Pointer[topology]
	deployment atomic.Pointer[pb.ReducedEffect]
	ready      atomic.Bool
}

var runtimes sync.Map // *effects.Engine -> *runtimeState

func runtimeFor(e *effects.Engine) *runtimeState {
	v, _ := runtimes.Load(e)
	s, _ := v.(*runtimeState)

	return s
}

func registerRuntime() {
	effects.Hooks.ModInit.Add(10, func(e *effects.Engine, cfg effects.EngineConfig) (effects.EngineConfig, error) {
		s := &runtimeState{id: cfg.NodeID, location: slices.Clone(cfg.Location)}
		if s.location == nil {
			s.location = placement.Path{"earth"}
		}

		var static *pb.ReducedEffect

		for _, module := range cfg.Modules {
			switch c := module.(type) {
			case Config:
				UpdateSafetyRules(e, c.DefaultMode, c.KeyRangeRules)

				if c.Placement != nil {
					static = c.Placement.Snapshot()
				}
			case *events.Startup:
				s.startup = c
			case effects.StoredLocation:
				s.moved = &c
			}
		}

		if s.startup == nil {
			if static == nil {
				return cfg, nil
			}

			if err := s.publish(static); err != nil {
				return cfg, err
			}

			s.ready.Store(true)
		}

		runtimes.Store(e, s)

		return cfg, nil
	})
	effects.Hooks.ModStart.Add(10, func(e *effects.Engine) error {
		if s := runtimeFor(e); s != nil {
			// Persistent identity is resolved between ModInit and ModStart.
			s.id = e.NodeID()
			s.location = e.Location()
		}

		return nil
	})
	effects.Hooks.OnKeyChanged.Add(10, func(e *effects.Engine, key string) {
		if s := runtimeFor(e); s != nil {
			if w := s.watcher.Load(); w != nil {
				w.notify(key)
			}
		}
	})
	effects.Hooks.Drain.Add(10, func(e *effects.Engine) {
		if s := runtimeFor(e); s != nil {
			if w := s.watcher.Load(); w != nil {
				w.stop()
			}

			runtimes.Delete(e)
		}

		rulesByEngine.Delete(e)
	})
	effects.Hooks.FilterSubscribers.Add(10, filterSubscribers)
	effects.Hooks.CanTrustNegativeLookup.Add(9, func(e *effects.Engine, key string, current bool) bool {
		s := runtimeFor(e)

		return current && (s == nil || s.ready.Load() || keytrie.IsSystemAddress(key))
	})
	effects.Hooks.MaySubscribe.Add(9, func(e *effects.Engine, key string, stage effects.SubscriptionStage, current error) error {
		if current != nil || stage != effects.SubscriptionEnrollment || keytrie.IsSystemAddress(key) {
			return current
		}

		s := runtimeFor(e)
		if s == nil {
			return nil
		}

		if !s.ready.Load() {
			return effects.ErrBootstrapIncomplete
		}

		holders := establishedSubscribers(e, key, nil)

		p, err := s.resolve(key, holders, s.topology.Load())
		if err != nil {
			return err
		}

		if p != nil && !placement.Eligibility(p, s.location)(s.location) {
			return ErrIneligible
		}

		return nil
	})
}

// Beacon publishes membership changes in order. Readers borrow an immutable
// projection, including disconnected members, for one calculation.
func registerBeacon() {
	events.Hooks.ProvideFullTopology.Add(10, func(e *effects.Engine, all []events.Participant) {
		if s := runtimeFor(e); s != nil {
			view := make(topology, len(all))
			for _, p := range all {
				p.Location = slices.Clone(p.Location)
				view[p.NodeID] = p
			}

			s.topology.Store(&view)
		}
	})
	events.Hooks.UpsertTopology.Add(10, func(e *effects.Engine, p events.Participant) {
		if s := runtimeFor(e); s != nil {
			view := topology{}
			if old := s.topology.Load(); old != nil {
				view = maps.Clone(*old)
			}

			p.Location = slices.Clone(p.Location)
			view[p.NodeID] = p
			s.topology.Store(&view)
		}
	})
	events.Hooks.PolicyKeyAvailable.Add(10, func(e *effects.Engine, kind, key string) {
		s := runtimeFor(e)
		if s == nil || s.startup == nil {
			return
		}

		switch kind {
		case events.ClusterSafety:
			s.cluster = key
		case events.KeySafety:
			s.keys = key
		case events.Placement:
			s.placement = key
		}
	})
	events.Hooks.ClusterBootstrapComplete.Add(10, func(e *effects.Engine) {
		s := runtimeFor(e)
		if s == nil || s.startup == nil {
			return
		}

		w := &configurationWatcher{engine: e, state: s, bindings: s.bindings, changed: make(chan struct{}, 1)}
		s.watcher.Store(w)

		if err := w.start(s.startup.Context); err != nil {
			s.startup.Abort(err)
		}
	})
}
