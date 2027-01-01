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

// Package cloxcache registers an in-memory effect cache for each open engine.
// Import it for its side effects before opening engines.
package cloxcache

import (
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/swytchdb/engine/cache"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func init() { Register() }

// Register restores the module after effects.Hooks.Reset.
func Register() {
	// Tip identities are local to an engine's cluster. Keep each engine's
	// entries separate and drop them when it drains.
	caches := xsync.NewMap[*effects.Engine, *cache.CloxCache[effects.Tip, *pb.Effect]]()

	effects.Hooks.ModInit.Add(0, func(e *effects.Engine, cfg effects.EngineConfig) (effects.EngineConfig, error) {
		caches.Store(e, cache.NewCloxCache[effects.Tip, *pb.Effect](cache.Config{
			NumShards: 16, SlotsPerShard: 256, DisableGhosts: true,
		}))

		return cfg, nil
	})
	effects.Hooks.Drain.Add(0, func(e *effects.Engine) { caches.Delete(e) })
	effects.Hooks.GetEffects.Add(0, func(e *effects.Engine, _ string, _ bool, current effects.Effects, tips ...effects.Tip) effects.Effects {
		if c, ok := caches.Load(e); ok {
			for _, t := range tips {
				if current[t] == nil {
					if v, ok := c.Get(t, 0); ok {
						current[t] = v
					}
				}
			}
		}

		return current
	})
	effects.Hooks.StoreEffects.Add(0, func(e *effects.Engine, _ string, records ...effects.EffectRecord) {
		if c, ok := caches.Load(e); ok {
			for _, rec := range records {
				c.Put(rec.Tip, rec.Effect)
			}
		}
	})
	effects.Hooks.ReclaimEffects.Add(0, func(e *effects.Engine, _ string, tips ...effects.Tip) {
		if c, ok := caches.Load(e); ok {
			for _, t := range tips {
				c.Evict(t)
			}
		}
	})
}
