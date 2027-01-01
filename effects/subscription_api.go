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

// Subscribe announces interest even in a currently absent key, and collects
// existing peer tips before returning. Ordinary read misses may skip this.
func (e *Engine) Subscribe(key string) error {
	return e.SubscribeInternal(logicalAddress(key))
}

// SubscribeInternal discovers a complete canonical address without projecting it.
func (e *Engine) SubscribeInternal(key string) error { return e.ensureSubscribedBlocking(key) }

// SetOnKeyChanged installs an index-change observer. It includes metadata,
// snapshots and backfill, unlike the data-insertion wakeup callback. The hook
// must only signal work: it runs synchronously and must not reenter the engine.
func (e *Engine) SetOnKeyChanged(hook func(string)) {
	if hook == nil {
		e.keyChanged.Store(nil)

		return
	}

	e.keyChanged.Store(&hook)
}

func (e *Engine) notifyKeyChanged(key string) {
	Hooks.OnKeyChanged.Run(func(cb func(*Engine, string)) {
		cb(e, wireKey(key))
	})

	if hook := e.keyChanged.Load(); hook != nil {
		(*hook)(wireKey(key))
	}
}
