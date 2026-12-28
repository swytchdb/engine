// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"iter"
	"log/slog"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// The engine owns the disk tier and imports graphstore, so it installs the
// adapters here. The physical store has no dependency on the engine.
func init() {
	RegisterVertexPool()
	RegisterGraphstore()
	RegisterPeerAcquisition()
}

const (
	residentPriority = 0
	peerPriority     = 10
)

// RegisterVertexPool restores the resident provider and hydration consumer
// after a registry reset.
func RegisterVertexPool() {
	Hooks.GetEffect.Add(residentPriority, func(e *Engine, _ string, tip Tip, current *pb.Effect) *pb.Effect {
		if current != nil || e == nil || e.effectCache == nil {
			return current
		}

		eff, _ := e.effectCache.Get(tip)

		return eff
	})
	Hooks.HydrateEffect.Add(residentPriority, func(e *Engine, tip Tip, eff *pb.Effect, root bool, keys ...string) {
		owns := func(k []byte) bool { return slices.Contains(keys, string(k)) }
		if err := e.effectCache.put(tip, eff, true, owns); err != nil {
			slog.Warn("vertex pool could not cache recovered effect", "tip", tip, "keys", keys, "error", err)

			return
		}

		if root {
			if v := e.effectCache.GetVertex(tip); v != nil {
				v.MarkHydratedRoots(keys)
			}
		}
	})
	Hooks.onGraphHydrated.Add(residentPriority, func(e *Engine, ls *leafState, ids iter.Seq[Tip]) {
		// A partial cache must remain eligible for another local read.
		defer e.wakeMemoryGovernor()

		for id := range ids {
			if v, ok := e.effectCache.Lookup(id); !ok || v.References() < 0 {
				return
			}
		}

		ls.cold.Store(false)
	})
}

// RegisterGraphstore restores disk acquisition after a registry reset.
func RegisterGraphstore() {
	Hooks.GetEffect.Add(5, func(e *Engine, key string, tip Tip, current *pb.Effect) *pb.Effect {
		if current != nil || e == nil || e.tier == nil || key == "" {
			return current
		}

		records, err := e.recoverGraph(key, e.broadcaster != nil)
		if err != nil {
			return nil
		}

		return records[tip]
	})
}

// RegisterPeerAcquisition restores single-record peer lookup after a hook reset.
func RegisterPeerAcquisition() {
	Hooks.GetEffect.Add(peerPriority, func(e *Engine, key string, tip Tip, current *pb.Effect) *pb.Effect {
		if current != nil || e == nil || e.broadcaster == nil {
			return current
		}

		data, err := e.broadcaster.FetchFromAnyForKey(key, toPbRef(tip), e.fetchHint(key))
		if err != nil {
			return current
		}

		eff, err := parseWireEffect(data)
		if err != nil {
			return current
		}

		return eff
	})
}
