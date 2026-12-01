// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/durability"
	"github.com/swytchdb/engine/internal/graphstore"
	"github.com/swytchdb/engine/keytrie"
)

type diskTier struct {
	epochWake       chan struct{}
	store           *graphstore.Store
	builder         graphstore.Builder
	mu              sync.Mutex
	active          map[*leafState]*tierChange
	lock            *os.File
	unavailable     atomic.Uint64
	readFailures    atomic.Uint64
	policy          redundancyPolicy
	noEvictionSince time.Time // accessed only by the governor
}

func (t *diskTier) close() error {
	var err error
	if t.store != nil {
		err = t.store.Close()
	}

	return errors.Join(err, t.lock.Close())
}

func (e *Engine) openGraphTier(ctx context.Context, dir string) error {
	lock, err := graphstore.LockEngineDirectory(dir)
	if err != nil {
		return err
	}

	t := &diskTier{epochWake: make(chan struct{}, 1), lock: lock, builder: e.buildGraph, active: make(map[*leafState]*tierChange)}
	e.tier = t

	path := filepath.Join(dir, "graphs")
	if _, err = os.Stat(path); errors.Is(err, os.ErrNotExist) {
		if err = e.migrateGraphs(ctx, dir, path); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}

	t.store, err = graphstore.Open(path)
	if err != nil {
		return err
	}

	// Resolve only the system counter before importing any user frontiers.
	tips, err := t.store.Frontier(epochAddress)
	if err != nil {
		return err
	}

	if len(tips) > 0 {
		if e.index.ContainsInternal(epochAddress) == nil {
			e.index.InsertInternal(epochAddress, nil, keytrie.NewTipSet(tips...))
			e.ownFilterAdd(epochAddress)

			ls, _ := e.index.LoadOrStoreDataInternal(epochAddress, &leafState{})
			if err = e.readGraph(epochAddress, ls); err != nil {
				return err
			}
		}

		epoch, err := e.resolvedEpoch()
		if err != nil {
			return err
		}

		e.flushGeneration.Store(epoch)
	}

	err = t.store.Inventory(ctx, func(address string, tips []Tip) error {
		key, epoch := unpackStorageAddress(address)
		if epoch != e.storageEpoch(key) {
			e.tier.wakeEpochCleanup()

			return nil
		}

		frontier := e.index.ContainsInternal(key)

		migrated := frontier != nil
		if !migrated {
			frontier = keytrie.NewTipSet(tips...)
			e.index.InsertInternal(key, nil, frontier)
			e.ownFilterAdd(key)
		}

		ls, _ := e.index.LoadOrStoreDataInternal(key, &leafState{})
		ls.cold.Store(!migrated)
		ls.covered.Store(frontier)

		return nil
	})
	if err != nil {
		return err
	}

	e.effectCache.loadGraph = e.loadColdGraph
	e.index.SetFrontierObserver(e.observeStorageFrontier)
	e.setStoragePeerSource(e.broadcaster)
	e.startMemoryGovernor(e.memTarget)

	return nil
}

func (e *Engine) observeStorageFrontier(key string, ls *leafState, deleted bool) {
	if ls != nil {
		// Notifications can arrive after a newer frontier has been checkpointed.
		if covered := ls.covered.Load(); covered != nil && covered != e.index.ContainsInternal(key) {
			ls.covered.CompareAndSwap(covered, nil)
		}
	}

	if deleted {
		e.tier.policy.forget(key)
	}

	if deleted || e.tier.policy.requires(key) {
		e.scheduleGraph(key, false)
	}
}

func (e *Engine) migrateGraphs(ctx context.Context, dir, path string) (err error) {
	old, err := durability.OpenMigrationReader(ctx, dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, old.Close()) }()

	recovery, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	if err = e.restoreEffects(recovery, old, &recoveryRun{cancel: cancel}); err != nil {
		return err
	}

	if e.index.ContainsInternal(epochAddress) != nil {
		epoch, err := e.resolvedEpoch()
		if err != nil {
			return err
		}

		e.flushGeneration.Store(epoch)
	}

	stage := filepath.Join(dir, ".graphs-migrating")

	err = os.RemoveAll(stage) // discard an interrupted migration under the directory lock
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()

	s, err := graphstore.Open(stage)
	if err != nil {
		return err
	}

	for _, key := range e.index.KeysInternal() {
		if err = ctx.Err(); err != nil {
			break
		}

		// Wait for this key's publication, including errors from its traversal.
		var batch *graphstore.Completion

		batch, err = s.UpdateKey(e.storageAddress(key), true, func(address string, base []Tip, full bool) (*graphstore.Update, error) {
			key, epoch := unpackStorageAddress(address)

			return e.collectGraph(key, base, full, true, epoch)
		})
		if err == nil {
			err = batch.Wait()
		}

		if err != nil {
			break
		}
	}

	if err = errors.Join(err, s.Close()); err != nil {
		return err
	}

	if err = os.Rename(stage, path); err != nil {
		return err
	}

	return graphstore.SyncDirectory(dir)
}

func (e *Engine) scheduleGraph(key string, full bool) {
	// TryUpdate accounts for every rejected admission. A protocol caller
	// neither consumes its error nor synchronously writes a diagnostic.
	_ = e.tier.store.TryUpdate(e.storageAddress(key), full, e.tier.builder)
}

// Inspect only the resident region newer than the physical frontier. A cut
// selected by engine compaction starts a replacement generation. Missing
// required input abandons this particular opportunity to store the graph.
func (e *Engine) buildGraph(address string, base []Tip, full bool) (*graphstore.Update, error) {
	key, epoch := unpackStorageAddress(address)
	if e.storageEpoch(key) != epoch {
		return &graphstore.Update{Tips: base}, nil
	}
	// Without the counter checkpoint, a crash could leave a future package
	// which accidentally becomes visible after a later, unrelated flush.
	// Physical publication can wait for that evidence; ingestion never waits.
	if epoch != 0 && !e.epochCheckpointed() {
		e.scheduleGraph(epochAddress, true)
		e.tier.unavailable.Add(1)

		return nil, graphstore.ErrIncomplete
	}

	return e.collectGraph(key, base, full, false, epoch)
}

func (e *Engine) collectGraph(key string, base []Tip, full, legacy bool, epoch uint64) (*graphstore.Update, error) {
	frontier := e.index.ContainsInternal(key)
	if frontier == nil {
		return &graphstore.Update{Delete: true}, nil
	}

	ls, _ := e.index.LoadOrStoreDataInternal(key, &leafState{})
	if ls == nil {
		return nil, nil
	}

	// Another batch can cover this frontier between admission and execution.
	if ls.covered.Load() == frontier && slices.Equal(base, frontier.Tips()) {
		return &graphstore.Update{Tips: base}, nil
	}

	// A pending write may publish after its predecessors have been evicted.
	// Append from the manifest frontier; the walk checks it reached every base tip.
	if ls.cold.Load() && len(base) != 0 {
		full = false
	}

	update := &graphstore.Update{Tips: frontier.Tips(), Replace: full, Committed: func() {
		// A writer can recreate a leaf while the resident flush walks the trie.
		// Its old-namespace completion cannot cover the newly visible generation.
		if e.storageEpoch(key) == epoch && e.index.ContainsInternal(key) == frontier {
			ls.covered.Store(frontier)

			if e.memPressure.Load() != nil {
				e.wakeMemoryGovernor()
			}

			if e.index.ContainsInternal(key) != frontier {
				ls.covered.CompareAndSwap(frontier, nil)
			}
		}
	}}
	update.WriteRecords = func(emit func(graphstore.Record) error) error {
		return e.writeGraphRecords(key, frontier.Tips(), base, full, legacy, emit)
	}

	return update, nil
}

func (e *Engine) writeGraphRecords(key string, tips, base []Tip, full, legacy bool, emit func(graphstore.Record) error) error {
	seen := make(map[Tip]struct{})

	stack := slices.Clone(tips)
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if _, ok := seen[id]; ok {
			continue
		}

		seen[id] = struct{}{}
		if !full && slices.Contains(base, id) {
			continue
		}

		v := e.effectCache.getVertex(id)
		if v == nil {
			e.tier.unavailable.Add(1)

			return graphstore.ErrIncomplete
		}

		data, err := e.effectCache.MarshalEffect(v.eff)
		if err != nil {
			return err
		}

		if err := emit(graphstore.Record{ID: id, Data: data}); err != nil {
			return err
		}
		// A root permits a missing predecessor. Keep other retained branches
		// when their creation reference for this key still exists. In the released
		// format state snapshots supply the boundary after physical reclamation.
		boundary := v.root() || legacy && v.eff.GetSnapshot().GetState() != nil
		for ref := range keyDeps(key, v.eff) {
			child := r(ref)
			if child == (Tip{}) {
				continue
			}

			if boundary {
				next := e.effectCache.getVertex(child)
				if next == nil {
					continue
				}

				next.creationMu.Lock()
				_, owned := slices.BinarySearch(next.creationKeys, key)
				next.creationMu.Unlock()

				if !owned {
					continue
				}
			}

			stack = append(stack, child)
		}
	}

	if !full {
		for _, id := range base {
			if _, ok := seen[id]; !ok {
				return graphstore.ErrBaseChanged
			}
		}
	}

	return nil
}

// Only an active transition has a completion. An eviction never waits for a
// loader, and a resident lookup never takes the transition mutex.
type tierChange struct {
	done    chan struct{}
	loading bool
	err     error
}

func (t *diskTier) finish(ls *leafState, change *tierChange, err error) {
	t.mu.Lock()
	change.err = err

	delete(t.active, ls)
	close(change.done)
	t.mu.Unlock()
}

func (e *Engine) tryHydrate(key string) {
	if e.tier != nil {
		_ = e.hydrate(key, e.broadcaster != nil)
	}
}

func (e *Engine) loadColdGraph(key string) error { return e.hydrate(key, false) }

func (e *Engine) hydrate(key string, peers bool) error {
	t := e.tier

	ls := e.index.LoadDataInternal(key)
	for ls != nil && ls.cold.Load() {
		t.mu.Lock()
		if !ls.cold.Load() {
			t.mu.Unlock()

			return nil
		}

		change := t.active[ls]

		owner := change == nil
		if owner {
			if peers && len(t.active) >= 16 {
				t.mu.Unlock()

				return graphstore.ErrBusy
			}

			change = &tierChange{done: make(chan struct{}), loading: true}
			t.active[ls] = change
		}
		t.mu.Unlock()

		if owner {
			read := func() {
				err := e.readGraph(key, ls)
				if err != nil && t.readFailures.Add(1) == 1 {
					slog.Warn("disk history unavailable", "key", key, "error", err)
				}

				t.finish(ls, change, err)
			}
			if !peers {
				read()

				return change.err
			}

			go read()
		}

		if peers {
			// Existing peer recovery can proceed if the local device is slow.
			timer := time.NewTimer(20 * time.Millisecond)
			select {
			case <-change.done:
				timer.Stop()
			case <-timer.C:
				return graphstore.ErrBusy
			}
		} else {
			<-change.done
		}

		if change.loading {
			return change.err
		}
	}

	return nil
}

func (e *Engine) readGraph(key string, ls *leafState) error {
	records, _, err := e.tier.store.Read(e.storageAddress(key))
	if err != nil {
		return err
	}

	if e.index.LoadDataInternal(key) != ls {
		return errors.New("key removed during disk read")
	}

	if len(records) == 0 {
		return fmt.Errorf("disk history unavailable for %q", key)
	}
	// The package's identities identify dependencies outside the retained
	// bottom, even when another key still owns a shared dependency in the pool.
	ids := make(map[Tip]struct{}, len(records))
	for _, rec := range records {
		ids[rec.ID] = struct{}{}
	}

	owns := func(k []byte) bool { return string(k) == key }

	for _, rec := range records {
		eff := new(pb.Effect)
		if err := UnmarshalEffect(rec.Data, eff); err != nil {
			return err
		}

		if err := e.effectCache.put(rec.ID, eff, true, owns); err != nil {
			return err
		}

		for ref := range keyDeps(key, eff) {
			if _, ok := ids[r(ref)]; !ok {
				if v := e.effectCache.getVertex(rec.ID); v != nil {
					v.markRoot()
				}

				break
			}
		}
	}

	ls.cold.Store(false)
	e.wakeMemoryGovernor()

	return nil
}

func (e *Engine) evictGraph(key string, ls *leafState) bool {
	t := e.tier
	if ls == nil {
		ls, _ = e.index.LoadOrStoreDataInternal(key, &leafState{})
	}

	if ls == nil || t.store.Err() != nil {
		return false
	}

	current := ls.covered.Load()
	if !e.index.UnpinnedInternal(key, ls) {
		return false
	}

	if ls.cold.Load() {
		return e.releaseResidentSubdag(ls, ls.subdag.Load())
	}

	if current == nil || current != e.index.ContainsInternal(key) {
		e.scheduleGraph(key, true)

		return false
	}

	t.mu.Lock()
	if t.active[ls] != nil || ls.cold.Load() || ls.covered.Load() != current {
		t.mu.Unlock()

		return false
	}

	change := &tierChange{done: make(chan struct{})}
	t.active[ls] = change
	ls.cold.Store(true)
	t.mu.Unlock()

	e.releaseResidentSubdag(ls, ls.subdag.Load())
	e.releaseChainRefs(key, current.Tips(), nil)
	e.effectCache.recordColdEviction()
	t.finish(ls, change, nil)

	return true
}

// A reader may publish a cache after the leaf gives up creation ownership.
func (e *Engine) releaseResidentSubdag(ls *leafState, cs *cachedDag) bool {
	if cs == nil || cs == evictedSubdag || !ls.subdag.CompareAndSwap(cs, nil) {
		return false
	}

	e.cachedDagBytes.Add(-cs.bytes)

	for _, id := range cs.topoOrder {
		e.effectCache.decref(id)
	}

	return true
}

func (e *Engine) EvictResident(key string) bool {
	if e.tier == nil {
		return false
	}

	key = logicalAddress(key)

	return e.evictGraph(key, e.index.LoadDataInternal(key))
}

func (e *Engine) SyncStorage() error {
	if e.tier == nil {
		return nil
	}

	if err := e.tier.store.Sync(); err != nil {
		return err
	}

	if err := e.persistKey(context.Background(), epochAddress, true); err != nil {
		return err
	}

	var result error

	for _, key := range e.index.KeysInternal() {
		err := e.persistKey(context.Background(), key, true)
		if err != nil {
			result = errors.Join(result, err)

			if e.tier.store.Err() != nil {
				break
			}
		}
	}

	return result
}

func (e *Engine) DiskReads() uint64 {
	if e.tier == nil {
		return 0
	}

	return e.tier.store.Reads()
}

type StorageStats struct {
	ProtectedKeys                 int64
	Pending                       int
	PendingBytes                  int64
	Skipped, Failed, ReadFailures uint64
	LastError                     error
}

func (e *Engine) StorageStats() StorageStats {
	if e.tier == nil {
		return StorageStats{}
	}

	t := e.tier
	n, b := t.store.Outstanding()

	return StorageStats{ProtectedKeys: t.policy.count.Load(), Pending: n, PendingBytes: b, Skipped: t.store.Skipped() + t.unavailable.Load(), Failed: t.store.Failed(), ReadFailures: t.readFailures.Load(), LastError: t.store.Err()}
}

// EvictResidentBatch samples up to limit disk-backed keys using the existing
// memory governor's CLOCK cursor. Resident eviction keeps the key subscribed.
func (e *Engine) EvictResidentBatch(limit int) int {
	if e.tier == nil {
		return 0
	}

	return e.index.EvictDataBatch(limit, e.evictGraph)
}

func (e *Engine) epochCheckpointed() bool {
	frontier := e.index.ContainsInternal(epochAddress)
	ls := e.index.LoadDataInternal(epochAddress)

	return frontier != nil && ls != nil && ls.covered.Load() == frontier
}

// persistKey waits only for this key's physical batch. The caller holds no protocol locks.
func (e *Engine) persistKey(ctx context.Context, key string, full bool) error {
	if err := e.tier.store.Err(); err != nil {
		return err
	}

	ls := e.index.LoadDataInternal(key)

	frontier := e.index.ContainsInternal(key)
	if frontier == nil || ls != nil && ls.covered.Load() == frontier {
		return nil
	}

	address := e.storageAddress(key)

	_, epoch := unpackStorageAddress(address)
	if epoch != 0 && !e.epochCheckpointed() {
		if err := e.persistKey(ctx, epochAddress, true); err != nil {
			return err
		}
	}

	batch, err := e.tier.store.UpdateKey(address, full, e.tier.builder)
	if err != nil {
		return err
	}

	return batch.WaitContext(ctx)
}
