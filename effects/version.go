package effects

import "github.com/swytchdb/engine/internal/compatversion"

// MinimumVersion is the application's cluster compatibility floor. A
// broadcaster without version negotiation keeps the floor unknown.
func (e *Engine) MinimumVersion() string {
	if e.broadcaster == nil {
		return compatversion.Normalize(e.buildVersion)
	}

	if provider, ok := e.broadcaster.(interface{ MinimumVersion() string }); ok {
		return compatversion.Normalize(provider.MinimumVersion())
	}

	return ""
}

// EffectMode returns the effect protocol version supported by all known members.
func (e *Engine) EffectMode() int {
	if compatversion.AtLeast(e.MinimumVersion(), "1.8.0") {
		return 2
	}

	return 1
}

func (e *Engine) transactionBroadcaster() TransactionBroadcaster {
	if e.EffectMode() == 1 {
		return nil
	}

	b, _ := e.broadcaster.(TransactionBroadcaster)

	return b
}
