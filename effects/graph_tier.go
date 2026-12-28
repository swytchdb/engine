// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/modules/graphstore"
)

type diskTier struct {
	checkpointDir   string
	offsetLimit     uint64
	registered      atomic.Bool
	retired         atomic.Bool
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

func (t *diskTier) close(err error) error {
	if t.store != nil {
		started := time.Now()
		closeErr := t.store.Close()
		slog.Info("graph store closed", "elapsed", time.Since(started), "error", closeErr)
		err = errors.Join(err, closeErr)
	}

	// Only a fully opened engine can certify a successful shutdown. In
	// particular, cleanup after refused recovery must leave the marker intact.
	if err == nil && t.checkpointDir != "" {
		dir := filepath.Dir(t.checkpointDir)
		if err = os.Remove(filepath.Join(dir, "participant.running")); err == nil {
			err = graphstore.SyncDirectory(dir)
		}
	}

	return errors.Join(err, t.lock.Close())
}

func (e *Engine) openGraphTier(ctx context.Context, dir string, forceStart bool) error {
	lock, err := graphstore.LockEngineDirectory(dir)
	if err != nil {
		return err
	}

	t := &diskTier{lock: lock, builder: e.buildGraph, active: make(map[*leafState]*tierChange)}
	e.tier = t

	// A crash can leave a valid but stale graph and an older inventory.
	// Check before migration can create a replacement directory or identity.
	if marker, err := os.Lstat(filepath.Join(dir, "participant.running")); err == nil {
		if !marker.Mode().IsRegular() {
			return fmt.Errorf("%w: invalid shutdown marker", errIncompleteParticipant)
		}

		if !forceStart {
			return fmt.Errorf("%w: previous shutdown did not complete (use -force-start to attempt recovery)", errIncompleteParticipant)
		}

		slog.Warn("FORCE START: clean shutdown verification overridden, checkpoint may be stale", "data_dir", dir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	path := filepath.Join(dir, "graphs")
	fresh := false

	if _, err = os.Stat(path); errors.Is(err, os.ErrNotExist) {
		if forceStart {
			return fmt.Errorf("%w: force-start requires an existing graph store", errIncompleteParticipant)
		}

		fresh = true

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

	if err := e.restoreParticipant(path, fresh); err != nil {
		return err
	}

	slog.Info("durable inventory restored", "node_id", e.nodeID, "registered", e.Registered(), "graphs", graphs, "local_subscriptions", e.subscriptions.Size())

	e.effectCache.loadGraph = e.loadColdGraph
	e.index.SetFrontierObserver(func(key string, ls *leafState, deleted bool) {
		Hooks.OnStorageFrontier.Run(func(cb func(*Engine, string, bool)) { cb(e, key, deleted) })
		e.observeStorageFrontier(key, ls, deleted)
	})
	e.setStoragePeerSource(e.broadcaster)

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
	if err = e.restoreEffects(ctx, dir); err != nil {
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

// Inspect the region newer than the physical frontier. A cut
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

// graphGap identifies a required input after the physical writer exhausts
// resident records and this key's on-disk generation.
type graphGap struct {
	missing Tip
	cause   error
}

func (g *graphGap) Error() string { return g.cause.Error() }
func (g *graphGap) Unwrap() error { return g.cause }

func (e *Engine) writeGraphRecords(key string, tips, base []Tip, full, legacy bool, emit func(graphstore.Record) error, shared graphstore.SharedEmitter) error {
	seen := make(map[Tip]struct{})

	var (
		stored map[Tip][]byte
		losses recordedLosses
	)

	// Carry the edge that queued each dependency so a failed publication
	// can identify the exact gap without another traversal or a peer fetch.
	type edge struct {
		id, successor Tip
		source        *pb.Effect
		root          bool
		foreign       bool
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

		v := e.effectCache.GetVertex(id)
		if v == nil && stored == nil && !legacy {
			// A resident bind can lead into a nonresident projection. Read
			// only this key's published generation, once, without re-admission.
			records, err := e.tier.store.ReadForUpdate(e.tier.storageAddress(key))
			if err != nil {
				return err
			}

			stored = make(map[Tip][]byte, len(records))
			for _, rec := range records {
				stored[rec.ID] = rec.Data
			}
		}

		var (
			eff  *pb.Effect
			root bool
		)
		if v != nil {
			eff, root = v.Effect(), v.RootFor(key)
		} else if data, ok := stored[id]; ok {
			if !full {
				// Appending retains the published records in place.
				continue
			}

			eff = new(pb.Effect)
			if err := UnmarshalEffect(data, eff); err != nil {
				return err
			}
		} else if step.foreign && (!e.effectCache.OwnsCreation(key, step.successor) || stored[step.successor] != nil) {
			delete(seen, id) // a separate path can still require this record
			// A locally published decision on an unowned projection only
			// attests to the outcome. It does not claim the previous value.
			continue
		} else {
			e.tier.unavailable.Add(1)

			return &graphGap{missing: id, cause: fmt.Errorf("%w: key=%q tips=%v base=%v replace=%t missing=%v successor=%v kind=%T state=%t root=%t visited=%d",
				graphstore.ErrIncomplete, key, tips, base, full, id, step.successor, step.source.GetKind(),
				step.source.GetSnapshot().GetState() != nil, step.root, len(seen))}
		}

		encode := func() ([]byte, error) {
			if v == nil {
				return stored[id], nil
			}

			return e.effectCache.MarshalEffect(eff)
		}

		var err error
		if len(eff.GetTxnBind().GetKeys()) > 1 {
			err = shared(id, encode)
		} else {
			var data []byte

			data, err = encode()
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
		boundary := root || legacy && snapshotStateFor(eff, "") != nil
		losses.observe(eff)

		foreign := v != nil && losses.rejected(eff) && len(v.Bind(key).GetConsumedTips()) > 0 &&
			!e.isServed([]byte(key))
		for ref := range losses.deps(key, eff) {
			child := r(ref)
			if child == (Tip{}) {
				continue
			}

			// As in readGraph, the package defines the retained bottom of a
			// disk-only vertex, even if a sibling owns older history in RAM.
			if v == nil {
				if _, ok := stored[child]; !ok {
					continue
				}
			} else if boundary {
				if e.effectCache.GetVertex(child) == nil || !e.effectCache.OwnsCreation(key, child) {
					// Migrated graphs stay resident and skip readGraph. Preserve
					// the same retained boundary for their next publication.
					if legacy && !root {
						v.MarkRoot()
					}

					continue
				}
			}

			stack = append(stack, edge{id: child, successor: id, source: eff, root: root, foreign: foreign})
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
	records map[Tip]*pb.Effect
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
	_, err := e.recoverGraph(key, peers)

	return err
}

func (e *Engine) recoverGraph(key string, peers bool) (map[Tip]*pb.Effect, error) {
	t := e.tier

	ls := e.index.LoadDataInternal(key)
	for ls != nil && ls.cold.Load() {
		t.mu.Lock()
		if !ls.cold.Load() {
			t.mu.Unlock()

			return nil, nil
		}

		change := t.active[ls]

		owner := change == nil
		if owner {
			if peers && len(t.active) >= 16 {
				t.mu.Unlock()

				return nil, graphstore.ErrBusy
			}

			change = &tierChange{done: make(chan struct{}), loading: true}
			t.active[ls] = change
		}
		t.mu.Unlock()

		if owner {
			read := func() {
				records, err := e.readGraph(key, ls)
				change.records = records

				if err == nil {
					Hooks.onGraphHydrated.Run(func(notify func(*Engine, *leafState, iter.Seq[Tip])) {
						notify(e, ls, maps.Keys(records))
					})
				} else if t.readFailures.Add(1) == 1 {
					slog.Warn("disk history unavailable", "key", key, "error", err)
				}

				t.finish(ls, change, err)
			}
			if !peers {
				read()

				return change.records, change.err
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
				return nil, graphstore.ErrBusy
			}
		} else {
			<-change.done
		}

		if change.loading {
			return change.records, change.err
		}
	}

	return nil, nil
}

func (e *Engine) readGraph(key string, ls *leafState) (map[Tip]*pb.Effect, error) {
	// Retain answers from earlier providers for the duration of this read.
	ids := make(map[Tip]*pb.Effect)

	records, _, err := e.tier.store.ReadWithResident(e.tier.storageAddress(key), func(id Tip) bool {
		eff := Hooks.getBefore(e, key, id, graphPriority)
		if eff != nil {
			ids[id] = eff
		}

		return eff != nil
	})
	if err != nil {
		return nil, err
	}

	if e.index.LoadDataInternal(key) != ls {
		return nil, errors.New("key removed during disk read")
	}

	if len(records) == 0 {
		return nil, fmt.Errorf("disk history unavailable for %q", key)
	}
	// The package's identities identify dependencies outside the retained
	// bottom, even when another key still owns a shared dependency in the pool.
	var losses recordedLosses

	for _, rec := range records {
		eff := ids[rec.ID]
		if eff == nil {
			eff = new(pb.Effect)
			if err := UnmarshalEffect(rec.Data, eff); err != nil {
				return nil, err
			}

			ids[rec.ID] = eff
		}

		losses.observe(eff)
	}

	for _, rec := range records {
		eff := ids[rec.ID]
		root := retainedRoot(key, eff, ids, losses)
		Hooks.RunHydrateEffect(e, rec.ID, eff, root, key)
	}

	return ids, nil
}

// A rejected proposal is not a physical reclamation boundary.
func retainedRoot(key string, eff *pb.Effect, ids map[Tip]*pb.Effect, losses recordedLosses) bool {
	if losses.rejected(eff) {
		for _, kb := range eff.GetTxnBind().GetKeys() {
			if bindKeyString(kb) == key && len(kb.GetConsumedTips()) > 0 {
				return false
			}
		}
	}

	for ref := range keyDeps(key, eff) {
		if _, ok := ids[r(ref)]; !ok {
			return true
		}
	}

	return false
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
	e.effectCache.RecordColdEviction()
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
		e.effectCache.Decref(id)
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
		status, err := e.syncKey(key)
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

// syncKey runs outside the graph writer. A failed publication releases its
// writer before we acquire a missing effect. Keep acquired records pinned
// across retries, even when a subsequent gap is on the same path.
func (e *Engine) syncKey(key string) (graphStatus, error) {
	var pins []Tip
	defer func() {
		for _, id := range pins {
			e.effectCache.Decref(id)
		}
	}()

	for {
		status, err := e.persistKeyStatus(context.Background(), key, true)

		var gap *graphGap
		if err == nil || !errors.As(err, &gap) || slices.Contains(pins, gap.missing) {
			return status, err
		}

		if _, fetchErr := e.getEffectWithPins(key, gap.missing, &pins); fetchErr != nil {
			return status, errors.Join(err, fetchErr)
		}
	}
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
