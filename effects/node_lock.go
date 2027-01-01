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

import "sync"

// takeNodeLock orders local bind publication against remote response decisions.
// If a local commit wins, the responder sees all of its projections and its
// pending record. Otherwise the commit must validate the remote frontier.
// Installation must finish before the response, so unpublished arrivals
// require no separate history of promises.
//
// This is one lock per Engine, not per key or per process. Keep the protocol
// boundary behind these helpers so its implementation can change without
// changing that ordering guarantee.
//
// The lock is not reentrant. Hooks called while holding it (including local
// effect and key-change hooks) must not enter a path that takes it, directly or
// by waiting for another goroutine. Discovery, ancestry classification and
// replication waits all run outside this boundary.
func (e *Engine) takeNodeLock() *nodeLockGuard {
	e.nodeMu.Lock()

	return &nodeLockGuard{mu: &e.nodeMu}
}

func (c *Context) takeNodeLock() *nodeLockGuard {
	return c.engine.takeNodeLock()
}

// A guard belongs to its acquiring goroutine. release is nil-safe and
// idempotent so an explicit release before networking can coexist with deferred
// release on every error path. Do not copy or share guards between goroutines.
type nodeLockGuard struct {
	mu *sync.Mutex
}

func (g *nodeLockGuard) release() {
	if g != nil && g.mu != nil {
		g.mu.Unlock()
		g.mu = nil
	}
}
