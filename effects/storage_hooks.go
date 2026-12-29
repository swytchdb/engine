// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

func init() { RegisterPeerAcquisition() }

const peerPriority = 10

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
			data, err := e.broadcaster.FetchFromAnyForKey(key, toPbRef(tip))
			if err == nil {
				if eff, err := parseWireEffect(data); err == nil {
					current[tip] = eff
				}
			}
		}
		return current
	})
}
