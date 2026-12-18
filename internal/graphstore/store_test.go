package graphstore

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func openTest(t testing.TB, dir string) *Store {
	t.Helper()

	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})

	return s
}

func putTest(t *testing.T, s *Store, key string, id uint64, data []byte) {
	t.Helper()

	if _, err := s.Append(key, []Record{{ID: ID{1, id}, Data: data}}); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Publish(key, []ID{{1, id}}); err != nil {
		t.Fatal(err)
	}
}

func TestPublishedGraphReadableWithMutationPoolOccupied(t *testing.T) {
	s := openTest(t, t.TempDir())

	const key = "hot"
	putTest(t, s, key, 1, []byte("value"))

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	db := s.shard(key).db
	for range db.Stats().MaxOpenConnections {
		conn, err := db.Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := conn.Close(); err != nil {
				t.Errorf("release mutation connection: %v", err)
			}
		}()
	}

	read := make(chan error, 1)

	go func() {
		records, tips, err := s.Read(key)
		if err == nil && (len(records) != 1 || string(records[0].Data) != "value" || !slices.Equal(tips, []ID{{1, 1}})) {
			err = fmt.Errorf("unexpected published graph: %v, %v", records, tips)
		}

		read <- err
	}()

	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("graph read blocked behind occupied mutation connections")
	}
}

func TestDeltaRoundTripAndCorruption(t *testing.T) {
	records := make([]Record, 0, 1000)
	for i := range 1000 {
		records = append(records, Record{ID{55, uint64(i)}, []byte(fmt.Sprintf("common-key-and-fields-%d", i))})
	}

	b, err := encode(records)
	if err != nil {
		t.Fatal(err)
	}

	r, err := decode(b)
	if err != nil {
		t.Fatal(err)
	}

	for i := range records {
		if r[i].ID != records[i].ID || !bytes.Equal(r[i].Data, records[i].Data) {
			t.Fatal(i)
		}
	}

	if len(b) > 10000 {
		t.Fatalf("delta package too large: %d", len(b))
	}

	t.Logf("1000 small effects: %d bytes in one checksummed block", len(b))

	b[len(b)/2] ^= 0x80
	if _, err = decode(b); err == nil {
		t.Fatal("corruption accepted")
	}
}

func TestGraphStoreScalingAndReuse(t *testing.T) {
	dir := t.TempDir()

	s := openTest(t, dir)
	for i := range 2048 {
		putTest(t, s, fmt.Sprint("key-", i), 1, []byte("small-effect"))
	}

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}

	if len(files) > 4*Shards+1 {
		t.Fatalf("files scale per key: %d", len(files))
	}

	count := 0

	if err = s.Keys(context.Background(), func(string) error {
		count++

		return nil
	}); err != nil || count != 2048 {
		t.Fatal(count, err)
	}

	key := "bounded"
	putTest(t, s, key, 0, []byte("base"))

	if err = s.Sync(); err != nil {
		t.Fatal(err)
	}

	var first, last int64

	for i := uint64(1); i <= 300; i++ {
		putTest(t, s, key, i, bytes.Repeat([]byte{byte(i)}, 128))

		c, err := s.Compact(key, []ID{{1, i - 1}})
		if err != nil {
			t.Fatal(err)
		}

		if err = c.Wait(); err != nil {
			t.Fatal(err)
		}

		if i == 100 || i == 300 {
			var pages, free int64
			if err = s.shard(key).db.QueryRow("PRAGMA page_count").Scan(&pages); err != nil {
				t.Fatal(err)
			}

			if err = s.shard(key).db.QueryRow("PRAGMA freelist_count").Scan(&free); err != nil {
				t.Fatal(err)
			}

			t.Logf("updates=%d allocated database pages=%d reusable=%d", i, pages, free)

			if i == 100 {
				first = pages
			} else {
				last = pages
			}
		}
	}

	if last > first+4 {
		t.Fatalf("unbounded growth: %d -> %d pages", first, last)
	}

	recs, frontier, err := s.Read(key)
	if err != nil || len(recs) != 1 || len(frontier) != 1 || recs[0].ID != (ID{1, 300}) {
		t.Fatal(len(recs), frontier, err)
	}

	for range 5 {
		if _, _, err = s.Read(key); err != nil {
			t.Fatal(err)
		}
	}

	var end int64

	_ = s.shard(key).db.QueryRow("PRAGMA page_count").Scan(&end)
	if end != last {
		t.Fatal("reads amplified storage")
	}

	t.Logf("2049 keys: %d physical files; bounded key remains one effect", len(files))
}

func TestGraphStoreCrashHelper(t *testing.T) {
	dir := os.Getenv("SWYTCH_GRAPH_CRASH_DIR")
	if dir == "" {
		return
	}

	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	phase := os.Getenv("SWYTCH_GRAPH_CRASH_PHASE")
	writes := 0
	s.shard("key").stage = func(key, at string) {
		if at == "written" {
			writes++
		}

		if key == "key" && (at == phase || phase == "second-write" && writes == 2) {
			os.Exit(23)
		}
	}

	batch := []request{{kind: 'a', records: []Record{{ID{1, 2}, []byte("replacement")}}}, {kind: 'p', tips: []ID{{1, 2}}}}
	if os.Getenv("SWYTCH_GRAPH_CRASH_MODE") == "append" {
		batch[0].records[0].Data = bytes.Repeat([]byte("large"), 20000)
	}

	if os.Getenv("SWYTCH_GRAPH_CRASH_MODE") == "compact" {
		batch = append(batch, request{kind: 'c', remove: []ID{{1, 1}}})
	}

	if os.Getenv("SWYTCH_GRAPH_CRASH_MODE") == "stream" {
		data := make([]byte, 1<<20)
		_, _ = rand.New(rand.NewSource(3)).Read(data)
		batch = []request{{build: func(string, []ID, bool) (*Update, error) {
			return &Update{Replace: true, Tips: []ID{{2, 12}}, WriteRecords: func(emit func(Record) error, _ SharedEmitter) error {
				for i := range 12 {
					if err := emit(Record{ID{2, uint64(i + 1)}, data}); err != nil {
						return err
					}
				}

				return nil
			}}, nil
		}}}
	}

	op := mutation{shard: s.shard("key")}
	if err = op.mutate("key", batch); err != nil {
		t.Fatal(err)
	}

	t.Fatal("crash phase not reached")
}

func TestGraphStoreInterruptedUpdates(t *testing.T) {
	for _, mode := range []string{"append", "compact", "inline", "stream"} {
		phases := []string{"intent", "reserved", "written", "synced", "published"}
		if mode == "stream" {
			phases = []string{"second-write"}
		}

		if mode == "inline" {
			phases = []string{"encoded", "staged", "published"}
		}

		for _, phase := range phases {
			t.Run(mode+"/"+phase, func(t *testing.T) {
				dir := t.TempDir()
				s := openTest(t, dir)
				putTest(t, s, "key", 1, []byte("original"))

				if err := s.Close(); err != nil {
					t.Fatal(err)
				}

				cmd := exec.Command(os.Args[0], "-test.run=^TestGraphStoreCrashHelper$")

				cmd.Env = append(os.Environ(), "SWYTCH_GRAPH_CRASH_DIR="+dir, "SWYTCH_GRAPH_CRASH_PHASE="+phase, "SWYTCH_GRAPH_CRASH_MODE="+mode)
				if output, err := cmd.CombinedOutput(); err == nil || cmd.ProcessState.ExitCode() != 23 {
					t.Fatalf("crash helper: %v %s", err, output)
				}

				s = openTest(t, dir)

				records, tips, err := s.Read("key")
				if err != nil || len(tips) != 1 {
					t.Fatal(records, tips, err)
				}

				want, count := uint64(1), 1
				if phase == "published" {
					want = 2

					if mode != "compact" {
						count = 2
					}
				}

				if len(records) != count || records[len(records)-1].ID[1] != want || tips[0][1] != want {
					t.Fatal("torn graph update", records, tips)
				}

				var pending int
				if err = s.shard("key").db.QueryRow("SELECT count(*) FROM pending").Scan(&pending); err != nil || pending != 0 {
					t.Fatal("unreclaimed crash intent", pending, err)
				}

				putTest(t, s, "key", 3, []byte("continued"))

				if err = s.Sync(); err != nil {
					t.Fatal(err)
				}

				records, tips, err = s.Read("key")
				if err != nil || tips[0][1] != 3 {
					t.Fatal(records, tips, err)
				}
			})
		}
	}
}

// Even keys sharing an allocator must make progress while a graph is being
// compacted. The pause is after reserving its replacement and outside metadata
// transactions, at an actual durable replacement stage.
func TestGraphStoreIndependentKeys(t *testing.T) {
	s := openTest(t, t.TempDir())

	a, b := "first", ""
	for i := 0; b == ""; i++ {
		k := fmt.Sprint("other-", i)
		if s.shard(k) == s.shard(a) {
			b = k
		}
	}

	putTest(t, s, a, 1, []byte("old"))
	putTest(t, s, a, 2, []byte("retained"))

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	entered, release := make(chan struct{}), make(chan struct{})
	s.shard(a).stage = func(key, phase string) {
		if key == a && phase == "reserved" {
			close(entered)
			<-release
		}
	}

	defer close(release)

	c, err := s.Compact(a, []ID{{1, 1}})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("compaction did not reach staging")
	}

	putTest(t, s, b, 1, []byte("independent"))

	done, err := s.Publish(b, []ID{{1, 1}})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-done.done:
		if err = done.Wait(); err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("unrelated key blocked by compaction")
	}

	records, _, err := s.Read(b)
	if err != nil || len(records) != 1 {
		t.Fatal(records, err)
	}

	if c.Ready() {
		t.Fatal("paused compaction unexpectedly finished")
	}
}

func TestGraphStoreLockAndCorruption(t *testing.T) {
	dir := t.TempDir()

	s := openTest(t, dir)
	if other, err := Open(dir); err == nil {
		_ = other.Close()

		t.Fatal("double open accepted")
	}

	putTest(t, s, "key", 1, bytes.Repeat([]byte("saved"), 20000))

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	var off int64
	if err := s.shard("key").db.QueryRow("SELECT offset FROM blocks WHERE key=? LIMIT 1", []byte("key")).Scan(&off); err != nil {
		t.Fatal(err)
	}

	if _, err := s.shard("key").data.WriteAt([]byte{0, 1}, off); err != nil {
		t.Fatal(err)
	}

	if _, _, err := s.Read("key"); err == nil {
		t.Fatal("corrupt graph accepted")
	}
}

func TestStreamedPublication(t *testing.T) {
	s := openTest(t, t.TempDir())

	const key = "stream"

	old := ID{1, 1}
	putTest(t, s, key, old[1], []byte("original"))

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	sh := s.shard(key)
	value := make([]byte, 400<<10)
	_, _ = rand.New(rand.NewSource(42)).Read(value)

	var written, synced int

	sh.stage = func(_ string, phase string) {
		switch phase {
		case "written":
			written++
		case "synced":
			synced++
		}
	}
	next := ID{2, 32}
	attempt := func(stop error) Builder {
		return func(_ string, _ []ID, full bool) (*Update, error) {
			return &Update{Replace: full, Tips: []ID{next}, WriteRecords: func(emit func(Record) error, _ SharedEmitter) error {
				before := written

				for i := range 32 {
					if err := emit(Record{ID{2, uint64(i + 1)}, value}); err != nil {
						return err
					}
				}

				if written-before < 2 || synced != 0 {
					return fmt.Errorf("before end of traversal: wrote %d batches, synced %d", written-before, synced)
				}

				if !full {
					return stop
				}

				return nil
			}}, nil
		}
	}

	run := func(stop error) error {
		c, err := s.UpdateKey(key, false, attempt(stop))
		if err != nil {
			return err
		}

		return c.Wait()
	}
	if err := run(ErrIncomplete); err != ErrIncomplete {
		t.Fatal(err)
	}

	records, tips, err := s.Read(key)
	if err != nil || len(records) != 1 || !slices.Equal(tips, []ID{old}) {
		t.Fatalf("abandoned tail visible: records=%d tips=%v err=%v", len(records), tips, err)
	}

	var pending int
	if err := sh.db.QueryRow("SELECT count(*) FROM pending").Scan(&pending); err != nil || pending != 0 {
		t.Fatal(pending, err)
	}

	before := written

	if err := run(ErrBaseChanged); err != nil {
		t.Fatal(err)
	}

	if written-before < 4 || synced != 1 {
		t.Fatalf("retry: writes=%d syncs=%d", written-before, synced)
	}

	records, tips, err = s.Read(key)
	if err != nil || len(records) != 32 || !slices.Equal(tips, []ID{next}) {
		t.Fatalf("replacement: records=%d tips=%v err=%v", len(records), tips, err)
	}

	for i, rec := range records {
		if rec.ID != (ID{2, uint64(i + 1)}) || !bytes.Equal(rec.Data, value) {
			t.Fatalf("wrong record %d", i)
		}
	}
}

func TestSQLiteFileURI(t *testing.T) {
	for _, tc := range []struct{ path, want string }{
		{"C:/tier/lane-00.sqlite", "file:///C:/tier/lane-00.sqlite"},
		{"C:/tier #1/100%/lane-00.sqlite", "file:///C:/tier%20%231/100%25/lane-00.sqlite"},
		{"/var/lib/tier/lane-00.sqlite", "file:///var/lib/tier/lane-00.sqlite"},
		{"/data/a?b#c%20/lane.sqlite", "file:///data/a%3Fb%23c%2520/lane.sqlite"},
	} {
		if got := sqliteFileURI(filepath.FromSlash(tc.path)); got != tc.want {
			t.Errorf("path %q: got %q, want %q", tc.path, got, tc.want)
		}
	}
}

func TestOpenEscapedSQLitePath(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "tier #100%")

	s, err := open(dir, 1)
	if err != nil {
		t.Fatal(err)
	}

	if err = s.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err = os.Stat(filepath.Join(dir, "lane-00.sqlite")); err != nil {
		t.Fatal(err)
	}
}

func TestSharedEffectLifetime(t *testing.T) {
	dir := t.TempDir()
	s := openTest(t, dir)
	key := "first"

	second := "second"
	for s.shard(second) != s.shard(key) {
		second += "x"
	}

	id := ID{17, 2}
	value := bytes.Repeat([]byte("bind"), 1024)
	loads := 0

	for i, k := range []string{key, second} {
		completion, err := s.UpdateKey(k, i == 0, func(string, []ID, bool) (*Update, error) {
			return &Update{Replace: i == 0, Tips: []ID{id}, WriteRecords: func(emit func(Record) error, shared SharedEmitter) error {
				if err := emit(Record{ID{17, 1}, []byte("before")}); err != nil {
					return err
				}

				if err := shared(id, func() ([]byte, error) {
					loads++

					return value, nil
				}); err != nil {
					return err
				}

				return emit(Record{ID{17, 3}, []byte("after")})
			}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}

		if err = completion.Wait(); err != nil {
			t.Fatal(err)
		}
	}

	if loads != 1 {
		t.Fatalf("marshaled one shared effect %d times", loads)
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openTest(t, dir)
	// Make any access to the payload table fail. Resolving a resident
	// identity still returns the complete package in manifest order.
	db := s.shard(key).db
	if _, err := db.Exec("ALTER TABLE shared_effects RENAME TO unavailable"); err != nil {
		t.Fatal(err)
	}

	records, tips, err := s.ReadWithResident(second, func(candidate ID) bool { return candidate == id })
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 3 || string(records[0].Data) != "before" || records[1].ID != id ||
		records[1].Data != nil || string(records[2].Data) != "after" || !slices.Equal(tips, []ID{id}) {
		t.Fatalf("unexpected resident read: records=%v tips=%v", records, tips)
	}

	if _, _, err = s.ReadWithResident(second, func(ID) bool { return false }); err == nil {
		t.Fatal("expected unavailable shared payload to fail a cache miss")
	}

	if _, err = db.Exec("ALTER TABLE unavailable RENAME TO shared_effects"); err != nil {
		t.Fatal(err)
	}

	records, _, err = s.ReadWithResident(second, func(ID) bool { return false })
	if err != nil || len(records) != 3 || !bytes.Equal(records[1].Data, value) {
		t.Fatalf("missing shared effect was not loaded: err=%v", err)
	}

	for _, k := range []string{key, second} {
		records, _, err := s.Read(k)
		if err != nil || len(records) != 3 || records[1].ID != id || !bytes.Equal(records[1].Data, value) {
			t.Fatalf("reopened %q: records=%d err=%v", k, len(records), err)
		}

		completion, err := s.Compact(k, []ID{id})
		if err != nil {
			t.Fatal(err)
		}

		if err = completion.Wait(); err != nil {
			t.Fatal(err)
		}
	}

	var count int
	if err := s.shard(key).db.QueryRow("SELECT count(*) FROM shared_effects").Scan(&count); err != nil || count != 0 {
		t.Fatalf("after last reference: count=%d err=%v", count, err)
	}
}

func TestRetiredExtentReaderFinishesAfterManifestReplacement(t *testing.T) {
	s := openTest(t, t.TempDir())
	key := "replace"
	old := bytes.Repeat([]byte("previous generation"), 8192)
	putTest(t, s, key, 1, old)

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	readStarted, published, resume := make(chan struct{}), make(chan struct{}), make(chan struct{})

	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()

	sh := s.shard(key)
	sh.stage = func(_ string, phase string) {
		switch phase {
		case "read-manifest":
			select {
			case <-readStarted:
			default:
				close(readStarted)
				<-resume
			}
		case "published":
			close(published)
		}
	}
	got := make(chan error, 1)

	go func() {
		rs, _, err := s.Read(key)
		if err == nil && (len(rs) != 1 || !bytes.Equal(rs[0].Data, old)) {
			err = fmt.Errorf("retired generation read %d records with wrong contents", len(rs))
		}

		got <- err
	}()

	select {
	case <-readStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("reader never selected the old manifest")
	}

	c, err := s.UpdateKey(key, true, func(string, []ID, bool) (*Update, error) {
		return &Update{Replace: true, Tips: []ID{{1, 2}}, WriteRecords: func(emit func(Record) error, _ SharedEmitter) error {
			return emit(Record{ID{1, 2}, []byte("new generation")})
		}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-published:
	case <-time.After(5 * time.Second):
		t.Fatal("old reader blocked manifest publication")
	}

	select {
	case <-c.Done():
		t.Fatal("replacement finished reclaiming while a reader still holds its old manifest")
	case <-time.After(50 * time.Millisecond):
	}

	var blocks int
	if err := sh.db.QueryRow("SELECT count(*) FROM blocks WHERE key=? AND epoch=1", []byte(key)).Scan(&blocks); err != nil || blocks == 0 {
		t.Fatalf("retired extents while old reader active: count=%d err=%v", blocks, err)
	}

	close(resume)

	if err := <-got; err != nil {
		t.Fatal(err)
	}

	if err := c.Wait(); err != nil {
		t.Fatal(err)
	}

	if err := sh.db.QueryRow("SELECT count(*) FROM blocks WHERE key=? AND epoch=1", []byte(key)).Scan(&blocks); err != nil || blocks != 0 {
		t.Fatalf("retired extents after reader release: count=%d err=%v", blocks, err)
	}

	records, _, err := s.Read(key)
	if err != nil || len(records) != 1 || string(records[0].Data) != "new generation" {
		t.Fatalf("read replacement: %v %v", records, err)
	}
}

func TestQueuedDeleteAfterAbandonedCheckpoint(t *testing.T) {
	s := openTest(t, t.TempDir())
	putTest(t, s, "key", 1, []byte("old"))

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	// Hold the active publication while the checkpoint and deletion are admitted
	// to the same subsequent batch through the production scheduler.
	gate, started := make(chan struct{}), make(chan struct{})

	defer func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	}()

	_, err := s.UpdateKey("key", false, func(_ string, base []ID, _ bool) (*Update, error) {
		close(started)
		<-gate

		return &Update{Tips: base}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	<-started

	if _, err := s.UpdateKey("key", false, func(string, []ID, bool) (*Update, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Delete("key"); err != nil {
		t.Fatal(err)
	}

	close(gate)

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	rec, tips, err := s.Read("key")
	if err != nil || len(rec) != 0 || len(tips) != 0 {
		t.Fatalf("after deletion read %d records, tips %v, error %v", len(rec), tips, err)
	}
}

func TestSubscriptionConnectionsReused(t *testing.T) {
	db, err := OpenSubscriptions(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Hold several checkout handles, then return them between batches of reads.
	// The default two idle slots forced fresh SQLite opens every time.
	for range 2 {
		func() {
			for range 8 {
				c, err := db.Conn(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := c.Close(); err != nil {
						t.Error(err)
					}
				}()

				var synchronous int
				if err := c.QueryRowContext(t.Context(), "PRAGMA synchronous").Scan(&synchronous); err != nil || synchronous != 2 {
					t.Fatalf("synchronous=%d, err=%v", synchronous, err)
				}
			}
		}()
	}

	if stats := db.Stats(); stats.MaxIdleClosed != 0 || stats.InUse != 0 {
		t.Fatalf("idle closures=%d, in use=%d", stats.MaxIdleClosed, stats.InUse)
	}
}
