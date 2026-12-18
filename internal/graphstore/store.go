// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
// Package graphstore stores retained DAG packages, never globally addressed effects.
package graphstore

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
)

const (
	Shards          = 4
	admissionLanes  = 256
	maxLaneRequests = 4096
	maxLaneBytes    = 512 << 10
	metadataBatch   = 32
)

var ErrClosed = errors.New("graph store closed")

// Completion follows payload synchronization and atomic durable publication.
// Admission, engine visibility, and durable completion are separate events.
type Completion struct {
	done chan struct{}
	err  error
}

func (c *Completion) WaitContext(ctx context.Context) error {
	select {
	case <-c.done:
		return c.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Completion) Done() <-chan struct{} { return c.done }

func (c *Completion) Ready() bool {
	if c == nil {
		return true
	}

	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *Completion) Wait() error {
	if c == nil {
		return nil
	}

	<-c.done

	return c.err
}

type request struct {
	key          string
	records      []Record
	remove       []ID
	tips         []ID
	shouldDelete func() bool
	build        Builder
	full         bool
	kind         byte
	published    bool
	idleOnly     bool
	bytes        int64
}
type shard struct {
	dispatch     batchDispatch
	db           *sql.DB // mutation preparation and manifest commits
	readers      *sql.DB // foreground graph reads and inventory
	reservations *sql.DB
	data         *os.File
	// Optional fault-injection observer used by crash/concurrency tests.
	stage func(key, phase string)
	// Share WAL commits for small delta blocks and bounded allocator steps.
	// Arena writes, package encoding and decoding occur outside those commits.
	group   commitGroup
	payload commitGroup
}

func (sh *shard) checkpoint(key, phase string) {
	if sh.stage != nil {
		sh.stage(key, phase)
	}
}

type keyWork struct {
	window        *dispatchWindow
	extentReaders sync.RWMutex
	queue         []request
	completion    *Completion
	requests      int
	charged       int64
	running       bool
	readers       int
}
type Store struct {
	lock         *os.File
	shards       []shard
	gate         sync.RWMutex // explicit shutdown/fences versus admission
	closed       bool
	lanes        [admissionLanes]lane
	pending      sync.WaitGroup
	failure      atomic.Pointer[storeError]
	queued       atomic.Int64
	reads        atomic.Uint64
	skipped      atomic.Uint64
	failed       atomic.Uint64
	prepareSlots chan struct{}
}

// lane owns only active keys. Its bounded admission budget includes in-flight I/O.
type lane struct {
	sync.Mutex

	space *sync.Cond
	work  map[string]*keyWork
	count int
	bytes int64
}

func laneIndex(key string) uint32 {
	hash := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		hash = (hash ^ uint32(key[i])) * 16777619
	}

	return hash & (admissionLanes - 1)
}

func (s *Store) lane(key string) *lane { return &s.lanes[laneIndex(key)] }

type storeError struct{ err error }

// sqliteFileURI takes an absolute native path. A Windows drive belongs in
// the URI path (/C:/...), leaving the authority empty as it is on Unix.
func sqliteFileURI(path string) string {
	path = filepath.ToSlash(path)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	return (&url.URL{Scheme: "file", Path: path}).String()
}

func Open(dir string) (*Store, error) { return open(dir, Shards) }
func open(dir string, containers int) (*Store, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}

	dir = abs
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}

	lock, err := lockDirectory(dir)
	if err != nil {
		return nil, err
	}

	s := &Store{prepareSlots: make(chan struct{}, 16), lock: lock, shards: make([]shard, containers)}
	for i := range s.lanes {
		l := &s.lanes[i]
		l.space = sync.NewCond(l)
		l.work = make(map[string]*keyWork)
	}

	for i := range s.shards {
		sh := &s.shards[i]
		path := filepath.Join(dir, fmt.Sprintf("lane-%02x.sqlite", i))

		dsn := sqliteFileURI(path) + "?_pragma=busy_timeout(30000)&_pragma=journal_mode(WAL)&_pragma=cache_size(-128)&_pragma=mmap_size(0)&_pragma=journal_size_limit(1048576)"

		sh.db, err = sql.Open("sqlite", dsn+"&_pragma=synchronous(FULL)&_pragma=wal_autocheckpoint(256)")
		if err == nil {
			sh.db.SetMaxOpenConns(2)
			sh.db.SetMaxIdleConns(2)

			var version int

			err = sh.db.QueryRow("PRAGMA user_version").Scan(&version)
			if err == nil && (version < 0 || version > 2) {
				err = fmt.Errorf("unsupported graph store version %d", version)
			}

			if err == nil {
				_, err = sh.db.Exec(`BEGIN;
CREATE TABLE IF NOT EXISTS graphs (key BLOB PRIMARY KEY, epoch INTEGER NOT NULL, next INTEGER NOT NULL, frontier BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS blocks (key BLOB NOT NULL, epoch INTEGER NOT NULL, seq INTEGER NOT NULL, offset INTEGER NOT NULL, size INTEGER NOT NULL, capacity INTEGER NOT NULL, PRIMARY KEY(key,epoch,seq)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pending (key BLOB PRIMARY KEY, epoch INTEGER NOT NULL, start INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS free (offset INTEGER PRIMARY KEY, capacity INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS free_size ON free(capacity,offset);
CREATE TABLE IF NOT EXISTS allocator (id INTEGER PRIMARY KEY CHECK(id=1), next INTEGER NOT NULL);
INSERT OR IGNORE INTO allocator VALUES(1,0);
CREATE TABLE IF NOT EXISTS deltas (key BLOB NOT NULL, epoch INTEGER NOT NULL, seq INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY(key,epoch,seq)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS shared_effects (id BLOB PRIMARY KEY, data BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS shared_refs (key BLOB NOT NULL, epoch INTEGER NOT NULL, seq INTEGER NOT NULL, id BLOB NOT NULL, PRIMARY KEY(key,epoch,seq)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS refs_by_effect ON shared_refs(id);
CREATE TRIGGER IF NOT EXISTS release_shared AFTER DELETE ON shared_refs BEGIN
 DELETE FROM shared_effects WHERE id=OLD.id AND NOT EXISTS (SELECT 1 FROM shared_refs WHERE id=OLD.id);
END;
PRAGMA user_version=2;
COMMIT;`)
			}
		}

		if err == nil {
			// Unpublished extent reservations can roll back together after a crash.
			// The FULL manifest commit fences all preceding WAL frames for this shard.
			sh.reservations, err = sql.Open("sqlite", dsn+"&_pragma=synchronous(NORMAL)&_pragma=wal_autocheckpoint(0)")
			if err == nil {
				sh.reservations.SetMaxOpenConns(1)
			}
		}

		if err == nil {
			// Reader connections share the WAL but have independent admission.
			sh.readers, err = sql.Open("sqlite", sqliteFileURI(path)+"?mode=ro&_pragma=busy_timeout(30000)&_pragma=cache_size(-128)&_pragma=mmap_size(0)")
			if err == nil {
				sh.readers.SetMaxOpenConns(2)
				sh.readers.SetMaxIdleConns(2)
			}
		}

		if err == nil {
			sh.data, err = os.OpenFile(filepath.Join(dir, fmt.Sprintf("lane-%02x.data", i)), os.O_CREATE|os.O_RDWR, 0o600)
		}

		if err != nil {
			return nil, errors.Join(err, s.Close())
		}
		// Recover only interrupted allocator intents, not the retained histories.
		rows, e := sh.db.Query("SELECT key FROM pending")
		if e != nil {
			return nil, errors.Join(e, s.Close())
		}

		var interrupted []string

		for rows.Next() {
			var key []byte
			if e = rows.Scan(&key); e != nil {
				break
			}

			interrupted = append(interrupted, string(key))
		}

		err = errors.Join(e, rows.Err(), rows.Close())
		if err != nil {
			return nil, errors.Join(err, s.Close())
		}

		for _, key := range interrupted {
			if err = sh.cleanup(key); err != nil {
				return nil, errors.Join(err, s.Close())
			}
		}
	}

	if err = SyncDirectory(dir); err != nil {
		return nil, errors.Join(err, s.Close())
	}

	return s, nil
}

func (s *Store) shard(key string) *shard {
	return &s.shards[int(laneIndex(key))%len(s.shards)]
}

func (s *Store) Err() error {
	if f := s.failure.Load(); f != nil {
		return f.err
	}

	return nil
}

// Outstanding samples admitted requests and their memory charges, including
// in-flight commits. Each lane is sampled independently.
func (s *Store) Outstanding() (requests int, bytes int64) {
	for i := range s.lanes {
		l := &s.lanes[i]
		l.Lock()
		requests += l.count
		bytes += l.bytes
		l.Unlock()
	}

	return requests, bytes
}

// PendingWrite returns the newest queued or in-flight batch for key.
// Batches for a key complete in admission order. An idle key returns nil.
func (s *Store) PendingWrite(key string) *Completion {
	l := s.lane(key)
	l.Lock()
	defer l.Unlock()

	if w := l.work[key]; w != nil {
		return w.completion
	}

	return nil
}

func (s *Store) QueuedBytes() int64 { return s.queued.Load() }
func (s *Store) Reads() uint64      { return s.reads.Load() }
func (s *Store) submit(r request) (*Completion, error) {
	if r.build != nil {
		if !s.gate.TryRLock() {
			return nil, ErrBusy
		}
	} else {
		s.gate.RLock()
	}

	defer s.gate.RUnlock()

	if s.closed {
		return nil, ErrClosed
	}

	if err := s.Err(); err != nil {
		return nil, err
	}

	l := s.lane(r.key)
	l.Lock()
	defer l.Unlock()

	if r.build != nil {
		w := l.work[r.key]
		if r.idleOnly && w != nil && w.running {
			return nil, nil
		}

		if w != nil && len(w.queue) > 0 {
			prev := &w.queue[len(w.queue)-1]
			if prev.build != nil {
				if prev.idleOnly {
					// The new caller requires publication even if protection ends.
					prev.build = r.build
					prev.idleOnly = false
					prev.full = r.full
				} else {
					prev.full = prev.full || r.full
				}

				if BoundedBatchingEnabled && w.window != nil {
					s.shard(r.key).dispatch.add(w.window, r.bytes)
				}

				return w.completion, nil
			}
		}

		if l.count >= 64 || l.bytes+r.bytes > maxLaneBytes {
			return nil, ErrBusy
		}
	}

	for l.count >= maxLaneRequests || l.count > 0 && l.bytes+r.bytes > maxLaneBytes {
		l.space.Wait()
	}

	if err := s.Err(); err != nil {
		return nil, err
	}

	l.count++
	l.bytes += r.bytes
	s.queued.Add(r.bytes)

	w := l.work[r.key]
	if w == nil {
		r.key = strings.Clone(r.key) // admission outlives callers with borrowed key storage
		w = &keyWork{}
		l.work[r.key] = w
	}

	if len(w.queue) == 0 {
		w.completion = &Completion{done: make(chan struct{})}
		if BoundedBatchingEnabled {
			w.window = s.shard(r.key).dispatch.begin(r.bytes)
		}
	} else if BoundedBatchingEnabled && w.window != nil {
		s.shard(r.key).dispatch.add(w.window, r.bytes)
	}
	// Fold consecutive appends and frontier publications while they are still
	// pending. Compaction and deletion are ordering boundaries.
	n := len(w.queue)
	if n > 0 && (r.kind == 'p' || r.kind == 'a') && w.queue[n-1].kind == 'a' {
		prev := &w.queue[n-1]
		if r.kind == 'a' {
			prev.records = append(prev.records, r.records...)
		} else {
			prev.tips = r.tips
			prev.published = true
		}
	} else {
		r.records = r.records[:len(r.records):len(r.records)]
		w.queue = append(w.queue, r)
	}

	w.requests++

	w.charged += r.bytes
	if !w.running {
		w.running = true

		s.pending.Add(1)

		key := r.key
		s.schedule(l, key, w)
	}

	return w.completion, nil
}

func (s *Store) Append(key string, records []Record) (*Completion, error) {
	n := int64(len(key) + len(records)*40)
	for _, r := range records {
		n += int64(len(r.Data))
	}

	return s.submit(request{key: key, records: records, kind: 'a', bytes: n})
}

func (s *Store) Compact(key string, removed []ID) (*Completion, error) {
	return s.submit(request{key: key, remove: removed, kind: 'c', bytes: int64(len(key) + len(removed)*16)})
}

func (s *Store) Publish(key string, tips []ID) (*Completion, error) {
	return s.submit(request{key: key, tips: append([]ID(nil), tips...), kind: 'p', bytes: int64(len(key) + 16*len(tips))})
}

func (s *Store) Delete(key string) (*Completion, error) {
	return s.DeleteIf(key, nil)
}

// DeleteIf checks the predicate when the deletion reaches its turn in the
// key's publication order. A nil predicate requests unconditional deletion.
func (s *Store) DeleteIf(key string, shouldDelete func() bool) (*Completion, error) {
	return s.submit(request{key: key, kind: 'd', shouldDelete: shouldDelete, bytes: int64(len(key))})
}

func (s *Store) Sync() error {
	// Capture the latest ordered batch per active key. New submissions and
	// cold reads can continue while the fence waits for pre-existing work.
	s.gate.RLock()

	if s.closed {
		s.gate.RUnlock()

		return ErrClosed
	}

	var batches []*Completion

	for i := range s.lanes {
		l := &s.lanes[i]
		l.Lock()
		for _, w := range l.work {
			if w.running {
				batches = append(batches, w.completion)
			}
		}
		l.Unlock()
	}

	s.gate.RUnlock()

	for _, batch := range batches {
		<-batch.done
	} // run publishes any failure before closing done.

	return s.Err()
}

// Frontier reads just the published manifest during startup.
func (s *Store) Frontier(key string) ([]ID, error) {
	m, err := readManifest(s.shard(key).readers, key)
	if err != nil {
		return nil, err
	}

	return decodeTips(m.frontier)
}

func (s *Store) Keys(ctx context.Context, visit func(string) error) error {
	return s.Inventory(ctx, func(key string, _ []ID) error { return visit(key) })
}

func (s *Store) Inventory(ctx context.Context, visit func(string, []ID) error) error {
	for i := range s.shards {
		rows, err := s.shards[i].readers.QueryContext(ctx, "SELECT key,frontier FROM graphs")
		if err != nil {
			return err
		}

		for rows.Next() {
			var key, b []byte
			if err = rows.Scan(&key, &b); err == nil {
				var tips []ID

				tips, err = decodeTips(b)
				if err == nil {
					err = visit(string(key), tips)
				}
			}

			if err != nil {
				return errors.Join(err, rows.Close())
			}
		}

		if err = errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) Read(key string) ([]Record, []ID, error) {
	return s.ReadWithResident(key, nil)
}

// ReadWithResident returns the full ordered graph. When resident accepts a
// shared effect ID, its record contains only the ID and no payload is fetched.
func (s *Store) ReadWithResident(key string, resident func(ID) bool) ([]Record, []ID, error) {
	s.gate.RLock()
	defer s.gate.RUnlock()

	if s.closed {
		return nil, nil, ErrClosed
	}

	l := s.lane(key)
	l.Lock()

	w := l.work[key]
	if w == nil {
		w = &keyWork{}
		l.work[key] = w
	}

	w.readers++

	l.Unlock()
	defer func() {
		l.Lock()

		w.readers--
		if w.readers == 0 && !w.running {
			delete(l.work, key)
		}
		l.Unlock()
	}()

	w.extentReaders.RLock()
	defer w.extentReaders.RUnlock()

	s.reads.Add(1)

	sh := s.shard(key)

	return sh.read(sh.readers, key, nil, resident)
}

func (s *Store) schedule(l *lane, key string, w *keyWork) {
	s.shard(key).dispatch.schedule(func() { s.run(l, key, w) })
}

func (s *Store) run(l *lane, key string, w *keyWork) {
	l.Lock()
	if BoundedBatchingEnabled && w.window != nil {
		window := w.window
		l.Unlock()
		<-window.ready
		l.Lock()
		w.window = nil
	}

	batch, completion := w.queue, w.completion
	size, count := w.charged, w.requests
	w.charged = 0
	w.requests = 0
	w.queue = nil
	l.Unlock()

	op := mutation{shard: s.shard(key), slots: s.prepareSlots, extentReaders: &w.extentReaders}

	err := s.Err()
	if err == nil {
		err = op.mutate(key, batch)
	}

	op.releasePreparation()

	if err != nil && !errors.Is(err, ErrIncomplete) {
		s.failed.Add(1)

		if s.failure.CompareAndSwap(nil, &storeError{err}) {
			slog.Error("disk tier publication failed", "key", key, "error", err)
		}
	}

	s.queued.Add(-size)
	l.Lock()
	l.count -= count
	l.bytes -= size

	if BoundedBatchingEnabled {
		s.shard(key).dispatch.finish()
	}

	completion.err = err
	close(completion.done)

	finished := len(w.queue) == 0
	if finished {
		w.completion = nil

		w.running = false
		if w.readers == 0 {
			delete(l.work, key)
		}
	}

	l.space.Broadcast()
	l.Unlock()

	if finished {
		s.pending.Done()
	} else {
		// Offer the next ordered batch behind other keys already waiting.
		s.schedule(l, key, w)
	}
}

func (s *Store) Close() error {
	s.gate.Lock()
	defer s.gate.Unlock()

	if s.closed {
		return s.Err()
	}

	s.closed = true
	s.pending.Wait()

	err := s.Err()
	for i := range s.shards {
		sh := &s.shards[i]
		if sh.reservations != nil {
			err = errors.Join(err, sh.reservations.Close())
		}

		if sh.readers != nil {
			err = errors.Join(err, sh.readers.Close())
		}

		if sh.db != nil {
			err = errors.Join(err, sh.db.Close())
		}

		if sh.data != nil {
			err = errors.Join(err, sh.data.Close())
		}
	}

	if s.lock != nil {
		err = errors.Join(err, s.lock.Close())
	}

	return err
}

func encodeTips(tips []ID) []byte {
	b := make([]byte, 0, len(tips)*16)
	for _, id := range tips {
		b = binary.LittleEndian.AppendUint64(b, id[0])
		b = binary.LittleEndian.AppendUint64(b, id[1])
	}

	return b
}

func decodeTips(b []byte) ([]ID, error) {
	if len(b)%16 != 0 {
		return nil, errors.New("invalid graph frontier")
	}

	tips := make([]ID, len(b)/16)
	for i := range tips {
		tips[i] = ID{binary.LittleEndian.Uint64(b[i*16:]), binary.LittleEndian.Uint64(b[i*16+8:])}
	}

	return tips, nil
}

// Builder runs on the physical writer. Its base is the last atomically published
// frontier. A nil update abandons this attempt and leaves the package intact.
type (
	// SharedEmitter records an immutable multi-key effect by identity. The
	// loader is called only when this shard needs its first physical copy.
	SharedEmitter func(ID, func() ([]byte, error)) error
	Builder       func(key string, base []ID, full bool) (*Update, error)
	Update        struct {
		// WriteRecords emits envelopes on the physical writer during the DAG walk.
		WriteRecords func(emit func(Record) error, shared SharedEmitter) error
		Committed    func()
		Tips         []ID
		Replace      bool
	}
)

var ErrBaseChanged = errors.New("physical base outside retained history")

var ErrIncomplete = errors.New("retained history unavailable for publication")

var ErrBusy = errors.New("graph store admission unavailable")

// UpdateKeyIfIdle offers a proactive checkpoint. An active key returns nil
// without consuming admission capacity or joining the existing batch.
func (s *Store) UpdateKeyIfIdle(key string, build Builder) (*Completion, error) {
	return s.updateKey(key, true, true, build)
}

func (s *Store) UpdateKey(key string, full bool, build Builder) (*Completion, error) {
	return s.updateKey(key, full, false, build)
}

func (s *Store) updateKey(key string, full, idleOnly bool, build Builder) (*Completion, error) {
	c, err := s.submit(request{key: key, idleOnly: idleOnly, kind: 'u', build: build, full: full, bytes: int64(len(key) + 96)})
	if err != nil {
		s.skipped.Add(1)
	}

	return c, err
}

func (s *Store) TryUpdate(key string, full bool, build Builder) error {
	_, err := s.UpdateKey(key, full, build)

	return err
}
func (s *Store) Skipped() uint64 { return s.skipped.Load() }
func (s *Store) Failed() uint64  { return s.failed.Load() }

// OpenSubscriptions keeps membership independent of graph checkpoint success.
// Only initial migration may create the file.
func OpenSubscriptions(dir string, existing bool) (*sql.DB, error) {
	path, err := filepath.Abs(filepath.Join(dir, "subscriptions.sqlite"))
	if err != nil {
		return nil, err
	}

	mode := "rwc"
	if existing {
		mode = "rw"
	}

	db, err := sql.Open("sqlite", sqliteFileURI(path)+"?mode="+mode+"&_pragma=busy_timeout(30000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=cache_size(-128)")
	if err != nil {
		return nil, err
	}
	// Subscription reads arrive in bursts. Reuse connections instead of
	// reopening SQLite and applying the pragmas for each burst. Bound idle
	// retention independently of the number of concurrent readers.
	db.SetMaxIdleConns(128)
	db.SetConnMaxIdleTime(time.Minute)

	return db, nil
}
