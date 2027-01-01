// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import "fmt"

func init() { RegisterPeerAcquisition() }

// Only an unrestricted lookup can exhaust the provider chain. Either
// kind of miss still reports ErrEffectNotFound to callers.
var errProvidersExhausted = fmt.Errorf("%w after querying all providers", ErrEffectNotFound)

func (op *closureOperation) acquire(key string, tips ...Tip) {
	batch := Hooks.ApplyGetEffects(op.engine, key, op.noReentry, tips...)

	err := op.engine.retainBatch(key, batch, op.staged)
	for _, tip := range tips {
		result := err

		if batch[tip] == nil {
			miss := errProvidersExhausted
			if op.noReentry {
				miss = ErrEffectNotFound
			}

			result = fmt.Errorf("effect %v: %w", tip, miss)
		}

		op.attempted[projection{key, tip}] = result
	}
}

const peerPriority = 10

// MaxAcquiredTips bounds the existing ancestry request's skip list.
const MaxAcquiredTips = 64

func (d *keyDAG) acquiredTips() []Tip {
	if d == nil {
		return nil
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	ids := make([]Tip, 0, min(len(d.more)+1, MaxAcquiredTips))
	if d.node != nil {
		ids = append(ids, d.first)
	}

	for id := range d.more {
		ids = append(ids, id)
		if len(ids) == MaxAcquiredTips {
			break
		}
	}

	return ids
}

// RegisterPeerAcquisition restores peer lookup after a hook reset.
// Inbound requests still run the entire filter chain. Only the peer
// provider declines to forward the request back to the cluster.
func RegisterPeerAcquisition() {
	Hooks.GetEffects.Add(peerPriority, func(e *Engine, key string, noReentry bool, current Effects, tips ...Tip) Effects {
		if noReentry || e == nil || e.broadcaster == nil {
			return current
		}

		for _, tip := range tips {
			if current[tip] != nil {
				continue
			}

			frames, err := e.broadcaster.FetchAncestryForKey(key, toPbRef(tip), e.dagFor(key).acquiredTips()...)
			if err != nil {
				continue
			}

			for id, data := range frames {
				if current[id] != nil {
					continue
				}

				if eff, err := parseWireEffect(data); err == nil {
					current[id] = eff
				}
			}
		}

		return current
	})
}
