// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.

// Package policy installs the default partition and replication policy.
// Import it before opening engines. Beacon supplies live rule updates.
package policy

import (
	"iter"
	"sync"

	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/hooks"
	"github.com/swytchdb/engine/keytrie"
)

// Config can be supplied in effects.EngineConfig.Modules. The first matching
// logical pattern wins. Internal trie addresses use the default mode.
type Config struct {
	DefaultMode   SafetyMode
	KeyRangeRules []KeyRangeRule
}

// Each provider receives the result of the preceding provider.
type PolicyHooks struct {
	InMajorityPartition hooks.Filter[func(*effects.Engine, bool) bool]
	ClusterMaybeHasKey  hooks.Filter[func(*effects.Engine, string, bool) bool]
}

var Hooks = &PolicyHooks{}

func (h *PolicyHooks) Reset() { *h = PolicyHooks{} }

func majority(e *effects.Engine) bool {
	return Hooks.InMajorityPartition.Apply(true, func(cb func(*effects.Engine, bool) bool, current bool) bool {
		return cb(e, current)
	})
}

func mayHaveHolder(e *effects.Engine, key string) bool {
	return Hooks.ClusterMaybeHasKey.Apply(false, func(cb func(*effects.Engine, string, bool) bool, current bool) bool {
		return cb(e, key, current)
	})
}

// Each replacement publishes the default and all overrides together.
var rulesByEngine sync.Map // *effects.Engine -> *Config

func compile(mode SafetyMode, rules []KeyRangeRule) *Config {
	// Protocol metadata must remain writable while joining a partition.
	out := make([]KeyRangeRule, 0, len(rules)+1)

	out = append(out, KeyRangeRule{Pattern: keytrie.LogicalAddress("__swytch:*"), Mode: UnsafeMode})
	for _, rule := range rules {
		rule.Pattern = keytrie.LogicalAddress(rule.Pattern)
		out = append(out, rule)
	}

	return &Config{DefaultMode: mode, KeyRangeRules: out}
}

var defaults = compile(SafeMode, nil)

// UpdateSafetyRules replaces the complete projection for one running engine.
// The caller retains ownership of the input slice.
func UpdateSafetyRules(e *effects.Engine, mode SafetyMode, rules []KeyRangeRule) {
	rulesByEngine.Store(e, compile(mode, rules))
}

func configFor(e *effects.Engine) *Config {
	if v, ok := rulesByEngine.Load(e); ok {
		return v.(*Config)
	}

	return defaults
}

func (cfg *Config) modeForKey(key string) SafetyMode {
	for _, rule := range cfg.KeyRangeRules {
		if keytrie.MatchGlob(key, rule.Pattern) {
			return rule.Mode
		}
	}

	return cfg.DefaultMode
}

// SafetyModeForKey reports the active mode for a logical application key.
func SafetyModeForKey(e *effects.Engine, key string) SafetyMode {
	return configFor(e).modeForKey(keytrie.LogicalAddress(key))
}

func init() { Register() }

// Register restores global filters after effects.Hooks.Reset.
func Register() {
	effects.Hooks.ModInit.Add(10, func(e *effects.Engine, cfg effects.EngineConfig) (effects.EngineConfig, error) {
		for _, opt := range cfg.Modules {
			if c, ok := opt.(Config); ok {
				UpdateSafetyRules(e, c.DefaultMode, c.KeyRangeRules)
			}
		}

		return cfg, nil
	})
	effects.Hooks.Drain.Add(10, func(e *effects.Engine) { rulesByEngine.Delete(e) })
	effects.Hooks.MayTransactionContinue.Add(10, transaction)
	effects.Hooks.CanTrustNegativeLookup.Add(10, trustMiss)
	effects.Hooks.MaySubscribe.Add(10, subscribe)
	effects.Hooks.ShouldAwaitAcknowledgment.Add(10, awaitAck)
}

func transaction(e *effects.Engine, keys iter.Seq[string], current error) error {
	if current != nil {
		return current
	}

	cfg := configFor(e)
	for key := range keys {
		if cfg.modeForKey(key) == SafeMode {
			if !majority(e) {
				return effects.ErrRegionPartitioned
			}

			break
		}
	}

	return nil
}

func trustMiss(e *effects.Engine, key string, current bool) bool {
	return current && (majority(e) || configFor(e).modeForKey(key) == UnsafeMode)
}

func subscribe(e *effects.Engine, key string, stage effects.SubscriptionStage, current error) error {
	if current != nil || stage == effects.SubscriptionEnrollment || configFor(e).modeForKey(key) == UnsafeMode {
		return current
	}

	if stage == effects.SubscriptionIncomplete {
		return effects.ErrBootstrapIncomplete
	}

	if !majority(e) {
		return effects.ErrRegionPartitioned
	}

	return nil
}

func awaitAck(e *effects.Engine, key string, current bool) bool {
	// Only an authoritative negative rules out every acknowledgment target.
	return current || (configFor(e).modeForKey(key) == SafeMode && (!majority(e) || mayHaveHolder(e, key)))
}
