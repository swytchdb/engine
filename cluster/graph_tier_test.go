package cluster

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph/bplus"
)

func TestDurableColdSubscriber(t *testing.T) {
	engines := make([]*effects.Engine, 2)
	handlers := make([]EffectHandler, 2)
	readers := make([]LogReader, 2)
	ids := make([]NodeId, 2)

	dirs := []string{t.TempDir(), t.TempDir()}
	for i := range engines {
		e := effects.NewEngine(effects.EngineConfig{DataDir: dirs[i], DefaultMode: effects.SafeMode})
		engines[i] = e
		ids[i] = e.NodeID()
		handlers[i] = NewEngineEffectHandler(e)
		readers[i] = NewEngineLogReader(e.EffectCache())

		t.Cleanup(func() {
			if err := e.Close(); err != nil {
				t.Error(err)
			}
		})
	}

	peers := startNNodeCluster(t, handlers, readers, ids...)
	for i, e := range engines {
		e.SetBroadcaster(peers[i])
	}

	write := func(value string) {
		t.Helper()

		c := engines[0].NewContext()
		defer c.Abort()

		if err := c.Emit(&pb.Effect{Key: []byte("cold"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_SCALAR, Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_Raw{Raw: []byte(value)}}}}); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	for _, e := range engines {
		if err := e.Subscribe("cold"); err != nil {
			t.Fatal(err)
		}
	}

	write("before")

	cold := engines[1]
	deadline := time.Now().Add(5 * time.Second)

	for {
		v, _, _, err := cold.GetSnapshot("cold")
		if err != nil {
			t.Fatal(err)
		}

		if string(v.GetScalar().GetRaw()) == "before" {
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("initial replication failed")
		}

		time.Sleep(time.Millisecond)
	}

	if err := cold.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	if !cold.EvictResident("cold") {
		t.Fatal("did not evict")
	}

	deadline = time.Now().Add(5 * time.Second)
	for cold.VertexCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("eviction did not reclaim the resident graph", cold.VertexCount())
		}

		time.Sleep(time.Millisecond)
	}

	before := cold.DiskReads()

	write("after")

	deadline = time.Now().Add(5 * time.Second)
	for cold.DiskReads() == before {
		if time.Now().After(deadline) {
			t.Fatal("notification did not load cold subscriber")
		}

		time.Sleep(time.Millisecond)
	}

	if !slices.Contains(engines[0].PeerSubscribers("cold"), cold.NodeID()) {
		t.Fatal("subscription lost")
	}

	if err := cold.SyncStorage(); err != nil {
		t.Fatal(err)
	}

	deadline = time.Now().Add(5 * time.Second)
	for !cold.EvictResident("cold") {
		if time.Now().After(deadline) {
			t.Fatal("notification did not release residency")
		}

		time.Sleep(time.Millisecond)
	}

	v, _, _, err := cold.GetSnapshot("cold")
	if err != nil || string(v.GetScalar().GetRaw()) != "after" {
		t.Fatal(v, err)
	}

	if cold.DiskReads() < before+2 {
		t.Fatal("second reload did not retrieve disk graph")
	}

	// Hold a real write transaction on every container. A durable publication
	// cannot complete until rollback. The receiver must still ACK a bind.
	paths, err := filepath.Glob(filepath.Join(dirs[1], "graphs", "*.sqlite"))
	if err != nil || len(paths) == 0 {
		t.Fatal(paths, err)
	}

	dbs := make([]*sql.DB, 0, len(paths))

	locks := make([]*sql.Tx, 0, len(paths))
	defer func() {
		for _, tx := range locks {
			_ = tx.Rollback()
		}

		for _, db := range dbs {
			_ = db.Close()
		}
	}()

	for _, path := range paths {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}

		dbs = append(dbs, db)

		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}

		locks = append(locks, tx)
		if _, err = tx.Exec("UPDATE allocator SET next=next WHERE id=1"); err != nil {
			t.Fatal(err)
		}
	}

	// Exercise explicit persistence while the receiver's writers are locked.
	write("before stalled transaction")

	fence := make(chan error, 1)
	go func() { fence <- cold.SyncStorage() }()

	deadline = time.Now().Add(5 * time.Second)
	for cold.StorageStats().Pending == 0 {
		if time.Now().After(deadline) {
			t.Fatal("explicit persistence did not enter storage")
		}

		time.Sleep(time.Millisecond)
	}

	done := make(chan error, 1)

	go func() {
		c := engines[0].NewContext()

		c.BeginTx()
		defer c.Abort()

		eff := &pb.Effect{Key: []byte("cold"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_SCALAR, Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_Raw{Raw: []byte("while stalled")}}}}

		err := c.Emit(eff)
		if err == nil {
			err = c.Flush()
		}

		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("transaction blocked by receiver storage")
	}

	v, _, _, err = cold.GetSnapshot("cold")
	if err != nil || string(v.GetScalar().GetRaw()) != "while stalled" || cold.StorageStats().Pending == 0 {
		t.Fatalf("stalled receiver: %v %v %+v", v, err, cold.StorageStats())
	}

	for _, tx := range locks {
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}

	locks = nil

	if err := <-fence; err != nil {
		t.Fatal(err)
	}

	if err = cold.SyncStorage(); err != nil {
		t.Fatal(err)
	}
	// Make the local package unreadable while its publisher remains reachable.
	if !cold.EvictResident("cold") {
		t.Fatal("eviction before failed read")
	}

	deadline = time.Now().Add(5 * time.Second)
	for cold.VertexCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("resident history survived eviction", cold.VertexCount())
		}

		time.Sleep(10 * time.Millisecond)
	}

	for _, db := range dbs {
		if _, err = db.Exec("ALTER TABLE deltas RENAME TO unreadable_deltas"); err != nil {
			t.Fatal(err)
		}
	}

	v, _, _, err = cold.GetSnapshot("cold")
	if err != nil || string(v.GetScalar().GetRaw()) != "while stalled" || cold.StorageStats().ReadFailures == 0 {
		t.Fatalf("peer recovery after unreadable disk: %v %v %+v", v, err, cold.StorageStats())
	}
	// Restore the fixture schema before closing the test engine.
	for _, db := range dbs {
		if _, err = db.Exec("ALTER TABLE unreadable_deltas RENAME TO deltas"); err != nil {
			t.Fatal(err)
		}
	}

	// Abort the receiver's next manifest transaction, then commit another
	// transaction over the same live connection after the failure is visible.
	for _, db := range dbs {
		if _, err = db.Exec("CREATE TRIGGER fail_publication BEFORE INSERT ON graphs BEGIN SELECT RAISE(ABORT,'injected disk failure'); END"); err != nil {
			t.Fatal(err)
		}
	}

	write("trigger failure")

	if err := cold.SyncStorage(); err == nil {
		t.Fatal("injected publication succeeded")
	}

	deadline = time.Now().Add(5 * time.Second)
	for cold.StorageStats().Failed == 0 {
		if time.Now().After(deadline) {
			t.Fatal("storage failure was not observed")
		}

		time.Sleep(time.Millisecond)
	}

	if err := cold.SyncStorage(); err == nil {
		t.Fatal("explicit fence hid failed publication")
	}

	c := engines[0].NewContext()
	c.BeginTx()

	if err := c.Emit(&pb.Effect{Key: []byte("cold"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_SCALAR, Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_Raw{Raw: []byte("after failure")}}}}); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	v, _, _, err = cold.GetSnapshot("cold")
	if err != nil || string(v.GetScalar().GetRaw()) != "after failure" {
		t.Fatal("connected failed-tier receiver", v, err)
	}

	if err = cold.Close(); err == nil {
		t.Fatal("close hid failed publication")
	}
}

func TestBPlusDurableResidency(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{DataDir: t.TempDir()})
	defer func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	}()

	var tree *bplus.Tree

	work := func(fn func(*effects.Context) error) {
		t.Helper()

		c := e.NewContext()
		defer c.Abort()

		if err := fn(c); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	work(func(c *effects.Context) (err error) {
		tree, err = bplus.Create(c, "durable-index", bplus.Options{MaxKeys: 3})

		return err
	})
	work(func(c *effects.Context) error {
		if err := tree.Initialize(c); err != nil {
			return err
		}

		for i := range 24 {
			if err := tree.Put(c, []byte(fmt.Sprintf("%02d", i)), []byte(fmt.Sprintf("v%02d", i))); err != nil {
				return err
			}
		}

		return nil
	})

	evict := func() {
		t.Helper()

		if err := e.SyncStorage(); err != nil {
			t.Fatal(err)
		}

		if n := e.EvictResidentBatch(10000); n == 0 {
			t.Fatal("no index DAGs evicted")
		}
	}
	evict()

	before := e.DiskReads()

	work(func(c *effects.Context) error {
		v, ok, err := tree.Get(c, []byte("09"))
		if err != nil {
			return err
		}

		if !ok || string(v) != "v09" {
			return fmt.Errorf("point lookup: %q %v", v, ok)
		}

		entries, err := tree.Scan(c, []byte("07"), []byte("13"), 3)
		if err != nil {
			return err
		}

		if len(entries) != 3 || string(entries[0].Key) != "07" || string(entries[2].Key) != "09" {
			return fmt.Errorf("bounded scan: %v", entries)
		}

		return nil
	})

	if e.DiskReads() == before {
		t.Fatal("index did not read disk")
	}

	evict()
	work(func(c *effects.Context) error {
		if err := tree.Put(c, []byte("09"), []byte("replacement")); err != nil {
			return err
		}

		if err := tree.Put(c, []byte("24"), []byte("inserted")); err != nil {
			return err
		}

		ok, err := tree.Delete(c, []byte("08"))
		if err != nil {
			return err
		}

		if !ok {
			return fmt.Errorf("delete missed")
		}

		return nil
	})
	evict()
	work(func(c *effects.Context) error {
		for key, want := range map[string]string{"09": "replacement", "24": "inserted"} {
			v, ok, err := tree.Get(c, []byte(key))
			if err != nil {
				return err
			}

			if !ok || string(v) != want {
				return fmt.Errorf("%s: %q %v", key, v, ok)
			}
		}

		_, ok, err := tree.Get(c, []byte("08"))
		if err != nil {
			return err
		}

		if ok {
			return fmt.Errorf("deleted entry survived")
		}

		return nil
	})
}

func replicatedTierPair(b testing.TB, mode string, writeMode effects.SafetyMode) ([]*effects.Engine, []*PeerManager, func(string)) {
	b.Helper()

	engines := make([]*effects.Engine, 0, 2)
	handlers := make([]EffectHandler, 0, 2)
	readers := make([]LogReader, 0, 2)
	ids := make([]NodeId, 0, 2)

	for range 2 {
		dir := ""
		if mode == "on" {
			dir = b.TempDir()
		}

		e := effects.NewEngine(effects.EngineConfig{DataDir: dir, DefaultMode: writeMode})
		engines = append(engines, e)
		ids = append(ids, e.NodeID())
		handlers = append(handlers, NewEngineEffectHandler(e))
		readers = append(readers, NewEngineLogReader(e.EffectCache()))

		b.Cleanup(func() {
			if err := e.Close(); err != nil {
				b.Error(err)
			}
		})
	}

	peers := startNNodeCluster(b, handlers, readers, ids...)
	for i, e := range engines {
		e.SetBroadcaster(peers[i])

		if err := e.Subscribe("shared"); err != nil {
			b.Fatal(err)
		}
	}

	write := func(v string) {
		c := engines[0].NewContext()

		eff := &pb.Effect{Key: []byte("shared"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_SCALAR, Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_Raw{Raw: []byte(v)}}}}
		if err := c.Emit(eff); err != nil {
			b.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			b.Fatal(err)
		}
	}

	return engines, peers, write
}

func TestTierHeartbeatLossAndRecovery(t *testing.T) {
	engines, peers, write := replicatedTierPair(t, "on", effects.UnsafeMode)
	for _, e := range engines {
		e.StartAntiEntropy(time.Second)
	}

	write("before")

	wait := func(condition func() bool) {
		t.Helper()

		deadline := time.Now().Add(15 * time.Second)
		for !condition() {
			if time.Now().After(deadline) {
				t.Fatalf("health=%+v storage=%+v", peers[0].StoragePeerProgress(), engines[0].StorageStats())
			}

			time.Sleep(10 * time.Millisecond)
		}
	}
	wait(func() bool {
		v, _, _, err := engines[1].GetSnapshot("shared")

		return err == nil && string(v.GetScalar().GetRaw()) == "before"
	})
	// Suppress outgoing heartbeat packets from the replica while preserving
	// membership, subscriptions, QUIC transport, and its accumulated counters.
	hm := peers[1].heartbeat
	hm.mu.Lock()
	members := hm.peers
	hm.peers = nil
	hm.mu.Unlock()
	wait(func() bool { return engines[0].StorageStats().ProtectedKeys > 0 })
	write("during")
	hm.mu.Lock()
	hm.peers = members
	hm.mu.Unlock()
	wait(func() bool { return peers[0].AllRegionPeersReachable() })

	for _, e := range engines {
		e.ReconvergeAllKeys()
	}

	wait(func() bool {
		state, _, _, err := engines[1].GetSnapshot("shared")

		return err == nil && string(state.GetScalar().GetRaw()) == "during" && engines[0].StorageStats().ProtectedKeys == 0
	})
}

func BenchmarkReplicatedResident(b *testing.B) {
	for _, mode := range []string{"off", "on"} {
		b.Run(mode, func(b *testing.B) {
			engines, _, write := replicatedTierPair(b, mode, effects.SafeMode)
			write("seed")

			samples := make([]time.Duration, 0, b.N)
			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				start := time.Now()

				write(fmt.Sprint(i))

				samples = append(samples, time.Since(start))
			}

			b.StopTimer()

			deadline := time.Now().Add(5 * time.Second)

			for {
				state, _, _, err := engines[1].GetSnapshot("shared")
				if err == nil && string(state.GetScalar().GetRaw()) == fmt.Sprint(b.N-1) {
					break
				}

				if time.Now().After(deadline) {
					b.Fatal("remote did not observe final write", err)
				}

				time.Sleep(time.Millisecond)
			}

			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			slices.Sort(samples)

			for i, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(samples[(len(samples)*p+99)/100-1].Nanoseconds())/1000, []string{"p50-us", "p95-us", "p99-us"}[i])
			}
		})
	}
}
