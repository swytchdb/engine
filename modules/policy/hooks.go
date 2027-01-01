// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.

// Package policy installs the default partition and replication policy.
// Import it before opening engines. Beacon supplies topology and policy key bindings.
package policy

import (
	"iter"
	"slices"
	"strings"
	"sync"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/hooks"
	"github.com/swytchdb/engine/keytrie"
	pc "github.com/swytchdb/engine/placement/config"
)

// Config can be supplied in effects.EngineConfig.Modules. The first matching
// logical pattern wins. Internal trie addresses use the default mode.
type Config struct {
	DefaultMode   SafetyMode
	KeyRangeRules []KeyRangeRule
	Placement     *pc.Configuration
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

// Static rules are already ordered. A cluster read borrows the hash for
// one decision, including all keys of a transaction.
type safetyView struct {
	mode      SafetyMode
	rules     []KeyRangeRule
	overrides *pb.ReducedEffect
}

var (
	rulesByEngine sync.Map // *effects.Engine -> *safetyView
	defaults      = &safetyView{mode: SafeMode}
)

// UpdateSafetyRules replaces the complete projection for one running engine.
// The caller retains ownership of the input slice.
func UpdateSafetyRules(e *effects.Engine, mode SafetyMode, rules []KeyRangeRule) {
	rulesByEngine.Store(e, &safetyView{mode: mode, rules: slices.Clone(rules)})
}

func configFor(e *effects.Engine) *safetyView {
	if s := runtimeFor(e); s != nil && s.startup != nil && s.ready.Load() {
		cfg, _ := s.safety(e.NewReadOnlyContext())

		return cfg
	}

	if v, ok := rulesByEngine.Load(e); ok {
		return v.(*safetyView)
	}

	return defaults
}

func (cfg *safetyView) modeForKey(address string) SafetyMode {
	if keytrie.IsSystemAddress(address) {
		return UnsafeMode
	}

	key, logical := strings.CutPrefix(address, keytrie.LogicalKeyPrefix)
	if !logical {
		return cfg.mode
	}

	for _, rule := range cfg.rules {
		if keytrie.MatchGlob(key, rule.Pattern) {
			return rule.Mode
		}
	}

	// Select the first matching pattern under SafetyRules' total order.
	// Iteration order of the replicated hash cannot affect the result.
	mode := cfg.mode

	var best string

	found := false

	err := visitSafetyModes(cfg.overrides, func(pattern string, candidate SafetyMode) {
		if keytrie.MatchGlob(key, pattern) && (!found || compareSafetyPatterns(pattern, best) < 0) {
			best, mode, found = pattern, candidate, true
		}
	})
	if err != nil {
		return SafeMode
	}

	return mode
}

// SafetyModeForKey reports the active mode for a logical application key.
func SafetyModeForKey(e *effects.Engine, key string) SafetyMode {
	return modeForAddress(e, keytrie.LogicalAddress(key))
}

// Reading configuration can itself enter the acquisition filters.
func modeForAddress(e *effects.Engine, key string) SafetyMode {
	if keytrie.IsSystemAddress(key) {
		return UnsafeMode
	}

	return configFor(e).modeForKey(key)
}

func init() {
	Hooks.InMajorityPartition.Add(100, (*effects.Engine).MajorityFact)
	Hooks.ClusterMaybeHasKey.Add(100, (*effects.Engine).KeyHolderFact)
	registerBeacon()
	Register()
}

// Register restores global filters after effects.Hooks.Reset.
func Register() {
	registerRuntime()
	effects.Hooks.MayTransactionContinue.Add(10, transaction)
	effects.Hooks.CanTrustNegativeLookup.Add(10, trustMiss)
	effects.Hooks.MaySubscribe.Add(10, subscribe)
	effects.Hooks.ShouldAwaitAcknowledgment.Add(10, awaitAck)
}

func transaction(e *effects.Engine, keys iter.Seq[string], current error) error {
	if current != nil {
		return current
	}

	var cfg *safetyView

	for key := range keys {
		if keytrie.IsSystemAddress(key) {
			continue
		}

		if cfg == nil {
			cfg = configFor(e)
		}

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
	return current && (majority(e) || modeForAddress(e, key) == UnsafeMode)
}

func subscribe(e *effects.Engine, key string, stage effects.SubscriptionStage, current error) error {
	if current != nil || stage == effects.SubscriptionEnrollment || modeForAddress(e, key) == UnsafeMode {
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
	return current || (modeForAddress(e, key) == SafeMode && (!majority(e) || mayHaveHolder(e, key)))
}
