// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

func init() { RegisterPeerAcquisition() }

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
	Hooks.GetEffects.Add(peerPriority, func(e *Engine, key string, isLocalOnly bool, current Effects, tips ...Tip) Effects {
		if isLocalOnly || e == nil || e.broadcaster == nil {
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
