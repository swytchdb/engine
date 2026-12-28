package effects

import (
	"iter"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/hooks"
)

// EffectFilter receives the requested key and tip and the previous provider's
// result. A provider with no answer returns current unchanged.
type EffectFilter func(engine *Engine, key string, tip Tip, current *pb.Effect) *pb.Effect

// HydrateAction announces retained history for the given trie addresses.
// Each consumer handles its own failures. Hydration never publishes a new effect.
type HydrateAction func(engine *Engine, tip Tip, effect *pb.Effect, isRoot bool, keys ...string)

// EngineHooks are shared by all engines. Register handlers before starting
// engines. Each handler receives the engine executing the hook.
type EngineHooks struct {
	// ModInit filters configuration before the engine applies it. ModStart
	// runs after durable identity recovery. Drain follows final publication,
	// before transport and storage close. It also cleans up failed opens.
	ModInit  hooks.Filter[func(*Engine, EngineConfig) (EngineConfig, error)]
	ModStart hooks.Filter[func(*Engine) error]
	Drain    hooks.Filter[func(*Engine)]

	// The engine's residency consumer follows the original leaf, even if
	// the same key is deleted and recreated during delivery.
	onGraphHydrated hooks.Filter[func(*Engine, *leafState, iter.Seq[Tip])]

	GetEffect            hooks.Filter[EffectFilter]
	HydrateEffect        hooks.Filter[HydrateAction]
	OnStorageFrontier    hooks.Filter[func(engine *Engine, key string, deleted bool)]
	OnKeyAdded           hooks.Filter[func(engine *Engine, key string)]
	OnKeyDeleted         hooks.Filter[func(engine *Engine, key string)]
	OnKeyChanged         hooks.Filter[func(engine *Engine, key string)]
	OnLocalEffect        hooks.Filter[func(engine *Engine, offset Tip, eff *pb.Effect)]
	OnLocalMint          hooks.Filter[func(engine *Engine, offset Tip, eff *pb.Effect)]
	OnPubSub             hooks.Filter[func(engine *Engine, channel, payload []byte)]
	OnEphemeralSubscribe hooks.Filter[func(engine *Engine, subscriberNodeID uint64, routingKey []byte, unsubscribe bool)]
}

var Hooks = &EngineHooks{}

// Reset clears the shared registry for tests. Call only while no engines
// are dispatching hooks and before registering the modules under test.
func (h *EngineHooks) Reset() {
	*h = EngineHooks{}
}

// ApplyGetEffect asks the registered providers for a missing effect.
func (h *EngineHooks) ApplyGetEffect(engine *Engine, key string, tip Tip) *pb.Effect {
	return h.GetEffect.Apply(nil, func(filter EffectFilter, current *pb.Effect) *pb.Effect {
		return filter(engine, key, tip, current)
	})
}

// RunHydrateEffect announces an existing record without minting or publishing.
func (h *EngineHooks) RunHydrateEffect(e *Engine, tip Tip, eff *pb.Effect, isRoot bool, keys ...string) {
	h.HydrateEffect.Run(func(notify HydrateAction) {
		notify(e, tip, eff, isRoot, keys...)
	})
}
