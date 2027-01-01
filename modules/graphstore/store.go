// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
// Package graphstore stores retained DAG packages by key. Import it for its
// side effects before opening engines configured with a data directory.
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
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/swytchdb/engine/storage"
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

type request struct {
	key       string
	records   []Record
	remove    []ID
	tips      []ID
	kind      byte
	published bool
	bytes     int64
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
	writing       []request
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

	lock, err := storage.LockEngineDirectory(dir)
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

	if err = storage.SyncDirectory(dir); err != nil {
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

// Capture the pending bytes before reading the manifest. Otherwise a write
// completing between two tips could be absent from both views of the batch.
// In-flight and queued records remain readable until the manifest commit.
func (s *Store) pendingRecords(key string) map[ID][]byte {
	l := s.lane(key)
	l.Lock()
	defer l.Unlock()

	w := l.work[key]
	if w == nil || !w.running {
		return nil
	}

	var data map[ID][]byte

	for _, batch := range [2][]request{w.writing, w.queue} {
		for _, req := range batch {
			if data == nil && len(req.records) != 0 {
				data = make(map[ID][]byte, len(req.records))
			}

			for _, r := range req.records {
				data[r.ID] = r.Data
			}
		}
	}

	return data
}

func (s *Store) QueuedBytes() int64 { return s.queued.Load() }
func (s *Store) Reads() uint64      { return s.reads.Load() }
func (s *Store) submit(r request) (*Completion, error) {
	s.gate.RLock()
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
		w.completion = NewCompletion()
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
	return s.submit(request{key: key, kind: 'd', bytes: int64(len(key))})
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
		<-batch.Done()
	} // run publishes any failure before closing done.

	return s.Err()
}

// A newer announcement can be queued while the previous one is writing.
// The writer retains that batch until the manifest commit is visible.
func (s *Store) Frontier(key string) ([]ID, error) {
	l := s.lane(key)
	l.Lock()
	if w := l.work[key]; w != nil {
		for _, batch := range [2][]request{w.queue, w.writing} {
			for _, r := range slices.Backward(batch) {
				if r.kind == 'd' || r.kind == 'p' || r.published {
					l.Unlock()

					return r.tips, nil
				}
			}
		}
	}
	l.Unlock()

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
	return s.inventory(ctx, false, visit)
}

func (s *Store) inventory(ctx context.Context, bootstrap bool, visit func(string, []ID) error) error {
	query := "SELECT key,frontier FROM graphs"

	var args []any

	if bootstrap {
		// Skip application key ranges. Internal addresses have a length-prefixed
		// owner, so the visitor still checks their logical key.
		query += " WHERE (key>=? AND key<?) OR (key>=? AND key<?)"
		args = []any{[]byte("\x00__swytch:"), []byte("\x00__swytch;"), []byte{1}, []byte{2}}
	}

	for i := range s.shards {
		rows, err := s.shards[i].readers.QueryContext(ctx, query, args...)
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

	return sh.read(sh.readers, key, nil)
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
	w.writing = batch
	w.queue = nil
	l.Unlock()

	op := mutation{shard: s.shard(key), slots: s.prepareSlots, extentReaders: &w.extentReaders}

	err := s.Err()
	if err == nil {
		err = op.mutate(key, batch)
	}

	op.releasePreparation()

	if err != nil {
		if s.failure.CompareAndSwap(nil, &storeError{err}) {
			slog.Error("disk tier publication failed", "key", key, "error", err)
		}
	}

	s.queued.Add(-size)
	l.Lock()
	w.writing = nil
	l.count -= count
	l.bytes -= size

	if BoundedBatchingEnabled {
		s.shard(key).dispatch.finish()
	}

	completion.Finish(err)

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
