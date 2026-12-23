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
