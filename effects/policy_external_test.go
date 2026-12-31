package effects_test

import (
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/modules/graphstore"
	"github.com/swytchdb/engine/modules/policy"
)

func init() {
	effects.RegisterTestGraphstore = graphstore.Register

	effects.RegisterTestPolicy = policy.Register
	effects.TestPermissiveModules = func() []any { return []any{policy.Config{DefaultMode: policy.UnsafeMode}} }
	effects.SetTestPolicy = func(e *effects.Engine, safe bool) {
		mode := policy.UnsafeMode
		if safe {
			mode = policy.SafeMode
		}

		policy.UpdateSafetyRules(e, mode, nil)
	}
}
