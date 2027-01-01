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
	"maps"
	"runtime"
	"slices"
	"sync/atomic"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

// contextChange records one pending key mutation. Previous states share slice
// prefixes: forward emission only appends, and restoration clips capacities
// before a saved state can be extended again.
type contextChange struct {
	observation   *pb.Effect // only for a transactional predicate
	prev          *contextChange
	depth         uint64
	key           string
	before, after *contextKey
	tip           Tip // zero for metadata changes
	publisher     *Engine
	node          *vertex
	support       vertices
	readTxn       string         // transaction that observed this first-read marker
	read          *contextChange // history entry sharing a transaction-owned read marker
	published     bool
	refs          atomic.Int32 // context head, successor link, and saved positions
}

// ContextSavepoint retains a position in the pending history. It does not
// snapshot committed state or undo values already observed by a transaction.
// A savepoint can be restored repeatedly, including after Flush or Abort.
type ContextSavepoint struct {
	state *savedContextState
}

// Keep cleanup on the shared state so copying the public savepoint value does
// not release its history when the original handle becomes unreachable.
type savedContextState struct {
	position *contextChange
	readErr  error
	txnID    string
}

// TakeSavepoint captures pending state in constant time, without cloning keys
// or queued effects. Unreachable savepoints release their retained history.
func (c *Context) TakeSavepoint() *ContextSavepoint {
	state := &savedContextState{position: c.pending, readErr: c.readErr}
	if state.position != nil {
		if c.inTx {
			state.txnID = c.txnID
		}

		state.position.refs.Add(1)
		runtime.AddCleanup(state, releaseContextHistory, state.position)
	}

	return &ContextSavepoint{state: state}
}

// RestoreSavepoint undoes/replays only the changes between the current and saved
// positions, keeping transactional reads for commit validation.
// Discarded, unpublished effects become eligible for reclamation
// when neither the context nor a retained savepoint needs them.
func (c *Context) RestoreSavepoint(sp *ContextSavepoint) {
	if sp == nil || c.restoreFailed {
		return
	}

	if state := sp.state; state != nil && state.txnID != "" && state.txnID != c.txnID {
		// An ended transaction's identity can already name a published
		// bind. Never flush its saved records as ordinary effects or issue
		// a second bind under that identity.
		c.RestoreSavepoint(&ContextSavepoint{})

		if !c.restoreFailed {
			c.restoreTransaction(state)
		}

		runtime.KeepAlive(sp)

		return
	}

	var target *contextChange

	c.readErr = nil

	if sp.state != nil {
		target = sp.state.position
		c.readErr = sp.state.readErr
	}

	if target != nil {
		target.refs.Add(1)
	}

	runtime.KeepAlive(sp) // cleanup must not release target before we retain it

	current, saved := c.pending, target

	var replay []*contextChange

	var (
		removedReads []string
		predicates   []*pb.Effect
	)

	for current != saved {
		if current != nil && (saved == nil || current.depth >= saved.depth) {
			if obs := current.observation; c.inTx && obs != nil && obs.GetTxnId() == c.txnID {
				predicates = append(predicates, obs)
			}

			if c.inTx && current.readTxn == c.txnID && current.readTxn != "" {
				c.retainReadMarker(current)
			}

			if current.before == nil && c.reads[current.key] != nil {
				removedReads = append(removedReads, current.key)
			}

			c.restoreKey(current.key, current.before)
			current = current.prev
		} else {
			replay = append(replay, saved)
			saved = saved.prev
		}
	}

	for _, r := range slices.Backward(replay) {
		c.restoreKey(r.key, r.after)
	}

	previous := c.pending
	c.pending = target

	// Restored writes already participate in admission for their key. If
	// rollback removed the key entirely, keep its original observed frontier
	// and notification in the bind, including observations of absent keys.
	for _, key := range removedReads {
		if c.keys[key] == nil {
			c.appendReadMarker(c.reads[key])
		}
	}

	// A later predicate on the same page can protect a different row or
	// gap. Reattach it to the restored chain, without any rolled-back writes.
	// Emit skips predicates already covered by the restored read markers.
	for _, obs := range slices.Backward(predicates) {
		if err := c.Emit(&pb.Effect{IKey: obs.GetIKey(), Key: obs.GetKey(), Kind: obs.GetKind()}); err != nil {
			c.readErr = err
			c.restoreFailed = true

			break
		}
	}

	releaseContextHistory(previous)
}

// Re-stage a detached transaction under a fresh identity. Preserve its original
// observations (including empty ones) for admission. Same-transaction rollback
// above continues to share the original records.
func (c *Context) restoreTransaction(state *savedContextState) {
	c.BeginTx()

	if state.readErr != nil {
		c.readErr = state.readErr

		return
	}

	var history []*contextChange
	for change := state.position; change != nil; change = change.prev {
		history = append(history, change)
	}

	for _, change := range slices.Backward(history) {
		if change.read != nil {
			change = change.read
		}

		if change.tip == (Tip{}) {
			continue
		}

		// Appending to a pending key would replace the saved transaction's
		// original read version with the active transaction's version.
		if change.before == nil {
			if active := c.keys[change.key]; active != nil && !tipsEqual(active.consumed.Tips(), change.after.consumed.Tips()) {
				c.readErr = ErrTxnAborted
				c.restoreFailed = true

				return
			}
		}

		eff := change.node.Effect()

		deps := eff.GetDeps()
		if change.before != nil && len(deps) != 0 {
			deps = deps[1:] // Emit chains to the newly staged predecessor.
		}

		err := c.emit(proto.Clone(eff).(*pb.Effect), change.after.watched, appendRefs([]Tip{}, deps))
		if err != nil {
			c.readErr = err
			c.restoreFailed = true

			return
		}

		if change.before == nil && eff.GetNoop() != nil {
			c.pending.readTxn = c.txnID
		}
	}
}

func (c *Context) restoreKey(key string, state *contextKey) {
	if c.txSnapshot != nil {
		delete(c.txSnapshot.checkpoints, key)
	}

	if state == nil {
		delete(c.keys, key)

		return
	}

	copyState := *state
	copyState.notifies = slices.Clip(state.notifies)
	copyState.subOps = slices.Clip(state.subOps)

	if c.keys == nil {
		c.keys = make(map[string]*contextKey)
	}

	c.keys[key] = &copyState
}

func (c *Context) recordChange(key string, before, after *contextKey, tip Tip) {
	change := &contextChange{
		key: key, before: before, after: after,
		tip: tip, publisher: c.engine,
	}
	c.pushChange(change)

	if after == nil {
		delete(c.keys, key)
	} else {
		after.change = change

		if c.keys == nil {
			c.keys = make(map[string]*contextKey)
		}

		c.keys[key] = after
	}
}

func (c *Context) pushChange(change *contextChange) {
	change.refs.Store(1)
	change.depth = 1
	// Transfer the context's previous head reference to the successor link.
	change.prev = c.pending
	if c.pending != nil {
		change.depth += c.pending.depth
	}

	c.pending = change
}

// Split ownership only when a rollback crosses a read. The transaction and
// any saved positions then share the original read marker without pinning unrelated
// writes earlier in history or allocating another effect.
func (c *Context) retainReadMarker(change *contextChange) {
	if c.reads[change.key] != nil {
		return
	}

	state := *change.after
	read := &contextChange{
		key: change.key, after: &state, tip: change.tip,
		publisher: change.publisher, support: change.support, node: change.node, published: change.published, observation: change.observation,
	}
	state.change = read
	read.refs.Store(2) // the original history entry and the transaction
	change.read = read
	change.tip = Tip{}

	if c.reads == nil {
		c.reads = make(map[string]*contextChange)
	}

	c.reads[change.key] = read
}

func (c *Context) appendReadMarker(read *contextChange) {
	read.refs.Add(1)
	c.pushChange(&contextChange{key: read.key, after: read.after, read: read})
	c.restoreKey(read.key, read.after)
}

func (c *Context) releaseReadMarkers() {
	for _, read := range c.reads {
		releaseContextHistory(read)
	}

	c.reads = nil
}

// Pending records are visible to their own reader and admission check.
func (state *contextKey) pendingNodes() vertices {
	nodes := make(vertices)

	for state != nil && state.change != nil {
		change := state.change
		if change.read != nil {
			change = change.read
		}

		if change.tip != (Tip{}) {
			nodes[change.tip] = change.node
			maps.Copy(nodes, change.support)
		}

		state = change.before
	}

	return nodes
}

// Install the selected support before the index exposes its new tips.
// Storage observes the completed publication outside the node lock.
func (c *Context) publishPending(state *contextKey, records ...EffectRecord) (*pb.Effect, []EffectRecord) {
	var head *pb.Effect

	last := state.lastOffset
	for state != nil && state.change != nil {
		change := state.change
		if change.read != nil {
			change = change.read
		}

		if change.tip != (Tip{}) {
			if change.support != nil {
				d := &state.leaf.dag
				d.mu.Lock()
				records = d.attachProjectionLocked(c.engine, change.support, records)
				d.mu.Unlock()
			}

			if c.engine.attach(state.leaf, change.tip, change.node) {
				records = append(records, EffectRecord{change.tip, change.node.Effect()})
			}

			eff := change.node.Effect()
			if change.tip == last && !change.published {
				head = eff
			}

			change.published = true
		}

		state = change.before
	}

	return head, records
}

func (c *Context) releasePending() {
	previous := c.pending
	c.pending = nil

	releaseContextHistory(previous)
}

// A retained prefix can share an array with discarded appends. Go scans the
// entire backing array, even beyond len/cap of that prefix; clear our appended
// slots so they cannot keep reclaimed payloads alive after release.
// No live successor can use these slots once the record's last owner is gone.
func clearContextAppends(previous, after *contextKey) {
	if after == nil {
		return
	}

	var before contextKey
	if previous != nil {
		before = *previous
	}

	clear(after.notifies[len(before.notifies):])
	clear(after.subOps[len(before.subOps):])
}

// Only the last owner touches a released record. Atomic ownership allows Go's
// savepoint cleanup to run concurrently with emission, rollback, and Flush.
func releaseContextHistory(change *contextChange) {
	for change != nil && change.refs.Add(-1) == 0 {
		if change.tip != (Tip{}) && change.before == nil {
			change.publisher.endPublication(change.key, change.after.leaf)
		}

		if change.read != nil {
			releaseContextHistory(change.read)
			change.read = nil
		} else {
			clearContextAppends(change.before, change.after)
		}

		previous := change.prev
		change.prev, change.before, change.after, change.publisher = nil, nil, nil, nil
		change = previous
	}
}
