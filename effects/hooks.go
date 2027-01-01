/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

package effects

import (
	"iter"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/hooks"
)

// Effects maps requested identities to immutable records. Missing entries are misses.
type Effects map[Tip]*pb.Effect

// All providers see the canonical key and the preceding result. When
// noReentry is set, providers that need to reenter the engine or forward
// the request must pass the preceding result through unchanged.
type EffectFilter func(engine *Engine, key string, noReentry bool, current Effects, tips ...Tip) Effects

// A frontier is a complete set of published tips for one canonical key.
// A provider with no answer passes the preceding result through unchanged.
type (
	FrontierFilter func(engine *Engine, key string, noReentry bool, current []Tip) []Tip
	FrontierAction func(engine *Engine, key string, deleted bool, tips ...Tip)
)

type EffectRecord struct {
	Tip    Tip
	Effect *pb.Effect
}

type (
	NodeIDFilter func(*Engine, EngineConfig, pb.NodeID) (pb.NodeID, error)
	OffsetFilter func(*Engine, EngineConfig, uint64) (uint64, error)
)

type (
	StoreAction   func(*Engine, string, ...EffectRecord)
	ReclaimAction func(*Engine, string, ...Tip)
)

// SubscriptionStage identifies the point at which admission is evaluated.
type SubscriptionStage uint8

const (
	SubscriptionEnrollment SubscriptionStage = iota // before creating local membership
	SubscriptionDiscovered                          // discovery has supplied usable history or a complete answer
	SubscriptionIncomplete                          // possible holders or advertised tips are outstanding
)

// Policy filters receive canonical trie addresses and the preceding decision.
// A nil error permits the operation.
type (
	TransactionFilter  func(*Engine, iter.Seq[string], error) error
	SubscriptionFilter func(engine *Engine, key string, stage SubscriptionStage, current error) error
	KeyDecisionFilter  func(engine *Engine, key string, current bool) bool
	SubscriberFilter   func(*Engine, string, []pb.NodeID) []pb.NodeID
)

// EngineHooks are shared by all engines. Register handlers before starting
// engines. Each handler receives the engine executing the hook.
type EngineHooks struct {
	ModInit hooks.Filter[func(*Engine, EngineConfig) (EngineConfig, error)]
	// StartupNodeID runs before StartupOffset. The first new effect uses
	// the final offset plus one.
	StartupNodeID hooks.Filter[NodeIDFilter]
	StartupOffset hooks.Filter[OffsetFilter]
	ModStart      hooks.Filter[func(*Engine) error]
	Drain         hooks.Filter[func(*Engine)]

	// FilterSubscribers narrows an operation's candidate peers. The stored
	// subscription set is unchanged. Recruit requests an ordinary subscription.
	FilterSubscribers hooks.Filter[SubscriberFilter]
	Recruit           hooks.Filter[func(*Engine, string, pb.NodeID)]

	MayTransactionContinue hooks.Filter[TransactionFilter]
	CanTrustNegativeLookup hooks.Filter[KeyDecisionFilter]
	MaySubscribe           hooks.Filter[SubscriptionFilter]
	// ShouldUnsubscribe decides whether memory pressure can give up a key.
	// False retains the subscription while dropping resident tips and data.
	ShouldUnsubscribe         hooks.Filter[KeyDecisionFilter]
	ShouldAwaitAcknowledgment hooks.Filter[KeyDecisionFilter]

	GetEffects     hooks.Filter[EffectFilter]
	StoreEffects   hooks.Filter[StoreAction]
	ReclaimEffects hooks.Filter[ReclaimAction]
	GetFrontier    hooks.Filter[FrontierFilter]
	// Tip identities belong to this transition. Treat the slice as immutable.
	PublishFrontier      hooks.Filter[FrontierAction]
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

func (h *EngineHooks) ApplyGetFrontier(e *Engine, key string, noReentry bool) []Tip {
	return h.GetFrontier.Apply([]Tip(nil), func(f FrontierFilter, prior []Tip) []Tip {
		return f(e, key, noReentry, prior)
	})
}

func (h *EngineHooks) ApplyGetEffects(e *Engine, key string, noReentry bool, tips ...Tip) Effects {
	return h.applyGetEffects(e, key, noReentry, make(Effects, len(tips)), tips...)
}

func (h *EngineHooks) applyGetEffects(e *Engine, key string, noReentry bool, current Effects, tips ...Tip) Effects {
	d := e.dagFor(key)
	for _, t := range tips {
		current.seed(e, t, d.seed(t))
	}

	return h.getEffects(e, key, noReentry, current, tips...)
}

func (current Effects) seed(e *Engine, t Tip, eff *pb.Effect) {
	if eff != nil {
		current[t] = eff

		if e != nil {
			e.hits.Add(1)
		}
	} else if e != nil {
		e.misses.Add(1)
	}
}

func (h *EngineHooks) getEffects(e *Engine, key string, noReentry bool, current Effects, tips ...Tip) Effects {
	return h.GetEffects.Apply(current, func(f EffectFilter, prior Effects) Effects {
		return f(e, key, noReentry, prior, tips...)
	})
}

func (h *EngineHooks) RunStoreEffects(e *Engine, key string, records ...EffectRecord) {
	h.StoreEffects.Run(func(store StoreAction) { store(e, key, records...) })
}

func (h *EngineHooks) RunReclaimEffects(e *Engine, key string, tips ...Tip) {
	h.ReclaimEffects.Run(func(reclaim ReclaimAction) { reclaim(e, key, tips...) })
}

func (h *EngineHooks) ApplyFilterSubscribers(e *Engine, key string, peers []pb.NodeID) []pb.NodeID {
	return h.FilterSubscribers.Apply(peers, func(f SubscriberFilter, current []pb.NodeID) []pb.NodeID {
		return f(e, key, current)
	})
}

func (h *EngineHooks) RunRecruit(e *Engine, key string, peer pb.NodeID) {
	h.Recruit.Run(func(f func(*Engine, string, pb.NodeID)) { f(e, key, peer) })
}

func (h *EngineHooks) ApplyMayTransactionContinue(e *Engine, keys iter.Seq[string]) error {
	return h.MayTransactionContinue.Apply(error(nil), func(f TransactionFilter, current error) error { return f(e, keys, current) })
}

func (h *EngineHooks) ApplyCanTrustNegativeLookup(e *Engine, key string) bool {
	return h.CanTrustNegativeLookup.Apply(true, func(f KeyDecisionFilter, current bool) bool { return f(e, key, current) })
}

func (h *EngineHooks) ApplyMaySubscribe(e *Engine, key string, stage SubscriptionStage) error {
	return h.MaySubscribe.Apply(error(nil), func(f SubscriptionFilter, current error) error { return f(e, key, stage, current) })
}

func (h *EngineHooks) ApplyShouldUnsubscribe(e *Engine, key string) bool {
	return h.ShouldUnsubscribe.Apply(true, func(f KeyDecisionFilter, current bool) bool { return f(e, key, current) })
}

func (h *EngineHooks) ApplyShouldAwaitAcknowledgment(e *Engine, key string) bool {
	return h.ShouldAwaitAcknowledgment.Apply(false, func(f KeyDecisionFilter, current bool) bool { return f(e, key, current) })
}
