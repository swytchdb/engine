// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package policy

import (
	"errors"
	"fmt"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/placement"
	pc "github.com/swytchdb/engine/placement/config"
)

var ErrIneligible = errors.New("outside replication domain")

// Validate retained data against the policy acquired at startup, before
// graphstore publishes application subscriptions or records the new location.
func (s *runtimeState) publish(snapshot *pb.ReducedEffect) error {
	if s.moved != nil && snapshot != nil {
		cfg, err := pc.ConfigurationFromSnap(snapshot)
		if err != nil {
			return err
		}

		rules := cfg.Current()
		if cfg.State() == pc.Active {
			rules = cfg.Proposed()
		}

		err = s.moved.Visit(func(key string) error {
			if keytrie.IsSystemAddress(key) {
				return nil
			}

			p, err := rules.ResolvePolicy(key)
			if err != nil {
				return err
			}

			if !placement.Eligibility(p, s.moved.Location)(s.location) {
				return fmt.Errorf("%w: retained key %q cannot move from %v to %v", ErrIneligible, key, s.moved.Location, s.location)
			}

			return nil
		})
		if err != nil {
			return err
		}
	}

	s.moved = nil
	s.deployment.Store(snapshot)

	return nil
}

func location(view *topology, id pb.NodeID) placement.Path {
	if view == nil {
		return nil
	}

	return (*view)[id].Location
}

func restricted(p *pc.Policy) bool {
	return p.Relative() || len(p.Permitted()) != 0 || len(p.Prohibited()) != 0
}

// Routing candidates can include nonsubscribers, and enrollment can retry
// with existing peers. Both decisions use the same subscription index.
func establishedSubscribers(e *effects.Engine, key string, supplied []pb.NodeID) []pb.NodeID {
	if e == nil {
		return supplied
	}

	return e.PeerSubscribersInternal(key)
}

// Graph bindings are lazy. Each calculation gets its own bindings over the
// immutable published snapshot. Only eligible subscribers establish an
// existing key in this replication domain.
func (s *runtimeState) resolve(key string, subscribers []pb.NodeID, view *topology) (*pc.Policy, error) {
	snap := s.deployment.Load()
	if snap == nil {
		return nil, nil
	}

	cfg, err := pc.ConfigurationFromSnap(snap)
	if err != nil {
		return nil, err
	}

	switch cfg.State() {
	case pc.Active:
		return cfg.Proposed().ResolvePolicy(key)
	case pc.Pending, pc.Deploying:
		current, err := cfg.Current().ResolvePolicy(key)
		if err != nil {
			return nil, err
		}

		eligible := placement.Eligibility(current, s.location)
		if len(subscribers) > 0 && (!restricted(current) || eligible(s.location) && slices.ContainsFunc(subscribers, func(id pb.NodeID) bool {
			return eligible(location(view, id))
		})) {
			return current, nil
		}

		return cfg.Proposed().ResolvePolicy(key)
	default:
		return cfg.Current().ResolvePolicy(key)
	}
}

func filterSubscribers(e *effects.Engine, key string, peers []pb.NodeID) []pb.NodeID {
	if keytrie.IsSystemAddress(key) {
		return peers
	}

	s := runtimeFor(e)
	if s == nil {
		return peers
	}

	if !s.ready.Load() {
		return nil
	}

	if s.deployment.Load() == nil {
		return peers
	}

	holders := establishedSubscribers(e, key, peers)
	view := s.topology.Load()

	p, err := s.resolve(key, holders, view)
	if err != nil {
		return nil
	}

	if p == nil {
		return peers
	}

	if restricted(p) {
		eligible := placement.Eligibility(p, s.location)
		if !eligible(s.location) {
			return nil
		}

		peers = slices.DeleteFunc(peers, func(id pb.NodeID) bool { return !eligible(location(view, id)) })
	}

	if view != nil && (p.D() != 0 || p.F() != 0) && (e == nil || e.HasSubscriptionInternal(key)) {
		members := make(placement.Population, len(*view))
		for id, peer := range *view {
			members[uint64(id)] = placement.Member{Location: peer.Location, Available: peer.Connected, Holder: slices.Contains(holders, id)}
		}

		members[uint64(s.id)] = placement.Member{Location: s.location, Available: true, Holder: true}

		report := placement.EvaluatePlacement(p, s.location, members)
		for _, id := range report.Candidates {
			effects.Hooks.RunRecruit(e, key, pb.NodeID(id))
		}
	}

	return peers
}
