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
	checkpointDir   string
	offsetLimit     uint64
	subs            *sqliteSubscriptions
	legacyNamespace string // immutable physical prefix for upgraded stores
	store           *graphstore.Store
	builder         graphstore.Builder
	mu              sync.Mutex
	active          map[*leafState]*tierChange
	lock            *os.File
	unavailable     atomic.Uint64
	readFailures    atomic.Uint64
	policy          redundancyPolicy
}

func (t *diskTier) close() error {
	var err error

	if t.store != nil {
		started := time.Now()
		err = t.store.Close()
		slog.Info("graph store closed", "elapsed", time.Since(started), "error", err)
	}

	if t.subs != nil {
		started := time.Now()
		subErr := t.subs.db.Close()
		slog.Info("subscription store closed", "elapsed", time.Since(started), "error", subErr)
		err = errors.Join(err, subErr)
	}

	return errors.Join(err, t.lock.Close())
}

func (e *Engine) openGraphTier(ctx context.Context, dir string) error {
	lock, err := graphstore.LockEngineDirectory(dir)
	if err != nil {
		return err
	}

	t := &diskTier{lock: lock, builder: e.buildGraph, active: make(map[*leafState]*tierChange)}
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

	if err := e.loadStorageNamespace(path); err != nil {
		return err
	}

	graphs := 0

	err = t.store.Inventory(ctx, func(address string, tips []Tip) error {
		key := unpackStorageAddress(address)
		if address != t.storageAddress(key) {
			return nil
		}

		graphs++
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

	if err := e.restoreParticipant(path); err != nil {
		return err
	}

	var (
		local, peers int
		registered   bool
	)
	if err := t.subs.db.QueryRowContext(ctx, "SELECT registered, (SELECT count(*) FROM local), (SELECT count(*) FROM peers) FROM member").Scan(&registered, &local, &peers); err != nil {
		slog.Warn("subscription inventory unavailable", "node_id", e.nodeID, "graphs", graphs, "error", err)
	} else {
		slog.Info("durable inventory restored", "node_id", e.nodeID, "registered", registered, "graphs", graphs, "local_subscriptions", local, "peer_subscriptions", peers)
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
		if e.index.ContainsInternal(key) == nil {
			e.tier.policy.forget(key)
		}
		// The trie releases its lock before notifying us. A new incarnation
		// can already have published by the time this deletion reaches storage.
		_, _ = e.tier.store.DeleteIf(e.tier.storageAddress(key), func() bool {
			return e.index.ContainsInternal(key) == nil
		})

		return
	}

	if e.tier.policy.requires(key) {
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

		batch, err = s.UpdateKey(key, true, func(key string, base []Tip, full bool) (*graphstore.Update, error) {
			return e.collectGraph(key, base, full, true)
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

	if err = writeStorageNamespace(stage, make([]byte, 8)); err != nil {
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
	_ = e.tier.store.TryUpdate(e.tier.storageAddress(key), full, e.tier.builder)
}

// Inspect only the resident region newer than the physical frontier. A cut
// selected by engine compaction starts a replacement generation. Missing
// required input abandons this particular opportunity to store the graph.
func (e *Engine) buildGraph(address string, base []Tip, full bool) (*graphstore.Update, error) {
	return e.collectGraph(unpackStorageAddress(address), base, full, false)
}

func (e *Engine) collectGraph(key string, base []Tip, full, legacy bool) (*graphstore.Update, error) {
	frontier := e.index.ContainsInternal(key)
	if frontier == nil {
		return nil, nil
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
		if e.index.ContainsInternal(key) == frontier {
			ls.covered.Store(frontier)

			if e.memPressure.Load() != nil {
				e.wakeMemoryGovernor()
			}

			if e.index.ContainsInternal(key) != frontier {
				ls.covered.CompareAndSwap(frontier, nil)
			}
		}
	}}
	update.WriteRecords = func(emit func(graphstore.Record) error, shared graphstore.SharedEmitter) error {
		return e.writeGraphRecords(key, frontier.Tips(), base, full, legacy, emit, shared)
	}

	return update, nil
}

func (e *Engine) writeGraphRecords(key string, tips, base []Tip, full, legacy bool, emit func(graphstore.Record) error, shared graphstore.SharedEmitter) error {
	seen := make(map[Tip]struct{})

	// Carry the edge that queued each dependency so a failed publication
	// can identify the exact gap without another traversal or a peer fetch.
	type edge struct {
		id, successor Tip
		source        *pb.Effect
		root          bool
	}

	stack := make([]edge, len(tips))
	for i, t := range tips {
		stack[i].id = t
	}

	for len(stack) > 0 {
		step := stack[len(stack)-1]
		id := step.id
		stack[len(stack)-1] = edge{}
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

			return fmt.Errorf("%w: key=%q tips=%v base=%v replace=%t missing=%v successor=%v kind=%T state=%t root=%t visited=%d",
				graphstore.ErrIncomplete, key, tips, base, full, id, step.successor, step.source.GetKind(),
				step.source.GetSnapshot().GetState() != nil, step.root, len(seen))
		}

		var err error
		if len(v.eff.GetTxnBind().GetKeys()) > 1 {
			err = shared(id, func() ([]byte, error) { return e.effectCache.MarshalEffect(v.eff) })
		} else {
			var data []byte

			data, err = e.effectCache.MarshalEffect(v.eff)
			if err == nil {
				err = emit(graphstore.Record{ID: id, Data: data})
			}
		}

		if err != nil {
			return err
		}
		// A root permits a missing predecessor. Keep other retained branches
		// when their creation reference for this key still exists. In the released
		// format state snapshots supply the boundary after physical reclamation.
		root := v.root()

		boundary := root || legacy && snapshotStateFor(v.eff, "") != nil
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

				if !e.effectCache.ownsCreation(key, child) {
					continue
				}
			}

			stack = append(stack, edge{id: child, successor: id, source: v.eff, root: root})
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
	// Keep the immutable object returned by the pool until ordinary admission
	// associates it with this key, even if its previous owner is evicted.
	ids := make(map[Tip]*pb.Effect)

	records, _, err := e.tier.store.ReadWithResident(e.tier.storageAddress(key), func(id Tip) bool {
		eff, ok := e.effectCache.Get(id)
		if ok {
			ids[id] = eff
		}

		return ok
	})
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
	for _, rec := range records {
		if _, ok := ids[rec.ID]; !ok {
			ids[rec.ID] = nil
		}
	}

	owns := func(k []byte) bool { return string(k) == key }

	for _, rec := range records {
		eff := ids[rec.ID]
		if eff == nil {
			eff = new(pb.Effect)
			if err := UnmarshalEffect(rec.Data, eff); err != nil {
				return err
			}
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

	started := time.Now()
	pending, bytes := e.tier.store.Outstanding()
	slog.Info("draining graph writes", "node_id", e.nodeID, "pending", pending, "bytes", bytes)
	err := e.tier.store.Sync()
	slog.Info("graph drain finished", "node_id", e.nodeID, "elapsed", time.Since(started), "error", err)

	if err != nil {
		return err
	}

	started = time.Now()

	var (
		result                             error
		published, covered, absent, failed int
	)

	keys := e.index.KeysInternal()
	for _, key := range keys {
		status, err := e.persistKeyStatus(context.Background(), key, true)
		if err != nil {
			failed++

			slog.Error("graph sync failed", "node_id", e.nodeID, "key", key, "error", err)
			result = errors.Join(result, err)

			if e.tier.store.Err() != nil {
				break
			}
		} else {
			switch status {
			case graphCovered:
				covered++
			case graphAbsent:
				absent++
			case graphPublished:
				published++
			}
		}
	}

	slog.Info("graph sync finished", "node_id", e.nodeID, "keys", len(keys), "published", published,
		"covered", covered, "absent", absent, "failed", failed, "elapsed", time.Since(started))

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

// persistKey waits only for this key's physical batch. The caller holds no protocol locks.
func (e *Engine) persistKey(ctx context.Context, key string) error {
	_, err := e.persistKeyStatus(ctx, key, false)

	return err
}

type graphStatus uint8

const (
	graphAbsent graphStatus = iota
	graphCovered
	graphPublished
)

func (e *Engine) persistKeyStatus(ctx context.Context, key string, full bool) (graphStatus, error) {
	if err := e.tier.store.Err(); err != nil {
		return 0, err
	}

	ls := e.index.LoadDataInternal(key)

	frontier := e.index.ContainsInternal(key)
	if frontier == nil {
		return graphAbsent, nil
	}

	if ls != nil && ls.covered.Load() == frontier {
		return graphCovered, nil
	}

	address := e.tier.storageAddress(key)

	batch, err := e.tier.store.UpdateKey(address, full, e.tier.builder)
	if err != nil {
		return 0, err
	}

	return graphPublished, batch.WaitContext(ctx)
}
