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
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	pb "github.com/swytchdb/engine/cluster/proto"
)

// horizonEntry tracks a single Bind that is in its horizon wait period.
type horizonEntry struct {
	group *horizonGroup
	txnID string
	bind  *pb.TransactionalBindEffect // immutable; owns keys and new tips
}

// horizonGroup tracks a group of competing Binds that share at least one
// consumed Tip on an overlapping key. Visibility is driven externally:
// flushTx calls MakeVisible / Abort on the originator side; handleRemoteBind
// schedules MakeVisible via ScheduleMakeVisible on the remote-arrival side
// (crash-fallback timer).
type horizonGroup struct {
	entries []*horizonEntry
	// Keep immutable bases until the whole group resolves, including aborted
	// members: later arrivals must still join the same overlapping group.
	bases []*pb.TransactionalBindEffect
	timer *horizonTimer // scheduled MakeVisible (remote-arrival path)
}

// horizonTimer follows its group's entries when they merge into another group.
// Its group and timer ownership are protected by HorizonSet.mu.
type horizonTimer struct {
	*time.Timer

	group  *horizonGroup
	finish sync.Once
}

// HorizonSet tracks Binds in their horizon wait period. Effects from
// invisible Binds are excluded from reconstruction until the horizon
// completes.
type HorizonSet struct {
	entries *xsync.Map[string, *horizonEntry] // txnID → entry (fast lookup)
	mu      sync.Mutex                        // owns groups, entry.group, and all lifecycle mutations
	groups  []*horizonGroup                   // all active groups
	engine  *Engine
	closed  bool
	timers  sync.WaitGroup // callbacks that may still use the engine
}

func newHorizonSet(engine *Engine) *HorizonSet {
	return &HorizonSet{
		entries: xsync.NewMap[string, *horizonEntry](),
		engine:  engine,
	}
}

// horizonFallbackWait is the crash-fallback duration used when the
// originator's verdict-snapshot never arrives (e.g., originator died
// between bind broadcast and snapshot emit). The primary signal is the
// snapshot itself via applySnapshotVerdicts; this timer only fires when
// that signal is lost. Generous on purpose — racing the snapshot risks
// premature visibility, holding longer just delays the rare crash case.
const horizonFallbackWait = 5 * time.Second

// Add registers a Bind in the invisible set. The bind stays invisible
// until MakeVisible, Abort, or a timer scheduled via ScheduleMakeVisible
// fires. If the bind's keys overlap with an existing group's consumed tips,
// it joins that group; otherwise a new group is created.
func (h *HorizonSet) Add(txnID string, bindOffset Tip, bind *pb.TransactionalBindEffect) {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Redelivery must not add another group member for the same transaction.
	if _, exists := h.entries.Load(txnID); exists {
		return
	}

	var target *horizonGroup

	for _, group := range h.groups {
		overlaps := false

		for _, base := range group.bases {
			if bindsShareBase(base, bind) {
				overlaps = true

				break
			}
		}

		if !overlaps {
			continue
		}

		if target == nil {
			target = group

			continue
		}

		for _, entry := range group.entries {
			entry.group = target
		}

		target.entries = append(target.entries, group.entries...)
		target.bases = append(target.bases, group.bases...)

		if target.timer == nil && group.timer != nil {
			target.timer = group.timer
			target.timer.group = target
			group.timer = nil
		}

		group.entries = nil
	}

	if target == nil {
		target = &horizonGroup{}
		h.groups = append(h.groups, target)
	} else {
		h.pruneGroups()
	}

	entry := &horizonEntry{group: target, txnID: txnID, bind: bind}
	target.entries = append(target.entries, entry)

	target.bases = append(target.bases, bind)

	h.entries.Store(txnID, entry)

	slog.Debug("HorizonSet.Add", "txnID", txnID, "bindOffset", bindOffset,
		"group_size", len(target.entries))
}

// ScheduleMakeVisible schedules visibility for txnID's group after `wait`.
// Used by handleRemoteBind as a crash-fallback for the remote-arrival
// wait — the primary signal is the originator's verdict-snapshot
// arriving via applySnapshotVerdicts, which short-circuits this timer.
// The timer only fires when the originator died between broadcasting
// the bind and broadcasting the verdict; we keep it generous (~5s) to
// avoid racing the snapshot under normal conditions. Resets any
// existing timer on the group; a later-joining bind extends the wait.
func (h *HorizonSet) ScheduleMakeVisible(txnID string, wait time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}

	entry, ok := h.entries.Load(txnID)
	if !ok {
		return
	}

	group := entry.group
	if group.timer != nil {
		h.stopTimer(group.timer)
	}

	timer := &horizonTimer{group: group}
	group.timer = timer
	h.timers.Add(1)

	timer.Timer = time.AfterFunc(wait, func() {
		defer timer.finish.Do(h.timers.Done)
		h.mu.Lock()

		// Stop may race with a callback already waiting for the lock.
		if h.closed || timer.group.timer != timer {
			h.mu.Unlock()

			return
		}

		h.makeGroupVisible(timer.group, txnID)
	})
}

// MakeVisible promotes an entire group: removes all txnIDs from the invisible
// set and fires OnKeyDataAdded callbacks.
func (h *HorizonSet) MakeVisible(txnID string) {
	h.mu.Lock()

	entry, ok := h.entries.Load(txnID)
	if !ok {
		h.mu.Unlock()

		return
	}

	h.makeGroupVisible(entry.group, txnID)
}

// makeGroupVisible promotes group with h.mu held, then unlocks before callbacks.
func (h *HorizonSet) makeGroupVisible(group *horizonGroup, txnID string) {
	count := len(group.entries)

	var keys []string

	for _, member := range group.entries {
		for _, kb := range member.bind.GetKeys() {
			keys = append(keys, bindKeyString(kb))
		}

		h.entries.Delete(member.txnID)
	}

	group.entries = nil

	h.pruneGroups()
	h.mu.Unlock()

	// User callbacks run outside the lifecycle lock and once per live key.
	slices.Sort(keys)

	keys = slices.Compact(keys)
	for _, k := range keys {
		h.engine.ownFilterAdd(k)

		h.engine.notifyKeyAdded(k)
	}

	slog.Debug("HorizonSet.MakeVisible", "txnID", txnID,
		"promoted_count", count, "keys", len(keys))
}

// Abort removes a single entry from the horizon set without promoting it.
// Used by flushTx when the originator decides to abort after NACK
// processing. The bind remains in the DAG. Reconstruction uses the
// recorded loss or the competing binds to exclude it from reads.
//
// Other entries in the same group are unaffected — they continue waiting
// on their own visibility trigger (timer or explicit MakeVisible).
func (h *HorizonSet) Abort(txnID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	entry, ok := h.entries.Load(txnID)
	if !ok {
		return
	}

	group := entry.group
	i := slices.Index(group.entries, entry)
	group.entries = shrinkSlice(slices.Delete(group.entries, i, i+1))

	h.entries.Delete(entry.txnID)
	h.pruneGroups()

	slog.Debug("HorizonSet.Abort", "txnID", txnID)
}

// IsInvisible returns true if the given txnID is in the invisible set.
func (h *HorizonSet) IsInvisible(txnID string) bool {
	_, ok := h.entries.Load(txnID)

	return ok
}

// Empty reports whether no txn is currently held invisible. When true,
// reconstruct can skip its per-read invisibility precompute: any bind
// reachable from a read's captured tips had its horizon entry added during
// ingest (before the index update that made it visible to the read), so an
// empty horizon at reconstruct setup proves no walked bind is invisible.
func (h *HorizonSet) Empty() bool {
	return h.entries.Size() == 0
}

// pruneGroups releases completed/merged groups and their timer and key storage.
// Caller holds h.mu.
func (h *HorizonSet) pruneGroups() {
	h.groups = slices.DeleteFunc(h.groups, func(group *horizonGroup) bool {
		if len(group.entries) != 0 {
			return false
		}

		if group.timer != nil {
			h.stopTimer(group.timer)
			group.timer = nil
		}

		group.bases = nil

		return true
	})
	h.groups = shrinkSlice(h.groups)
}

// stopTimer is called with h.mu held. A stopped callback cannot call Done,
// while one already running will do so after its key notifications complete.
func (h *HorizonSet) stopTimer(timer *horizonTimer) {
	if timer.Stop() {
		timer.finish.Do(h.timers.Done)
	}
}

// close stops pending fallbacks and waits for callbacks that already started.
// The engine calls it before draining modules that receive key notifications.
func (h *HorizonSet) close() {
	h.mu.Lock()
	h.closed = true
	for _, group := range h.groups {
		if group.timer != nil {
			h.stopTimer(group.timer)
			group.timer = nil
		}
	}
	h.mu.Unlock()
	h.timers.Wait()
}
