// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestSubscriptionReadDiscardsPartialResults(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()

	db.SetMaxOpenConns(1)
	s := &sqliteSubscriptions{db: db}

	// SQLite yields one valid row before abs overflows on the second.
	if _, err := db.Exec(`CREATE VIEW local(key) AS
		SELECT x'6b' UNION ALL SELECT abs(-9223372036854775808);
		CREATE VIEW peers(key, peer) AS
		SELECT x'6b', 1 UNION ALL SELECT x'6b', abs(-9223372036854775808)
		UNION ALL SELECT x'78', 'invalid peer'`); err != nil {
		t.Fatal(err)
	}

	if keys, err := s.keys(); err == nil || keys != nil {
		t.Fatalf("incomplete key inventory: keys=%v err=%v", keys, err)
	}

	if peers, err := s.peers("k", nil); err == nil || peers != nil {
		t.Fatalf("incomplete peer inventory: peers=%v err=%v", peers, err)
	}

	if peers, err := s.peers("x", nil); err == nil || peers != nil {
		t.Fatalf("invalid peer ID: peers=%v err=%v", peers, err)
	}

	if n := db.Stats().InUse; n != 0 {
		t.Fatalf("%d connections held after scan failure", n)
	}
}

func TestSubscriptionProcessExit(t *testing.T) {
	const name = "owner\x00binary"

	key := logicalAddress(name)

	const peer pb.NodeID = 1<<63 + 77

	if dir := os.Getenv("SWYTCH_TEST_SUBSCRIPTION_EXIT"); dir != "" {
		e, err := OpenEngine(t.Context(), EngineConfig{DataDir: dir})
		if err != nil {
			t.Fatal(err)
		}

		if err = e.MarkRegistered(); err != nil {
			t.Fatal(err)
		}

		if err = e.Subscribe(name); err != nil {
			t.Fatal(err)
		}

		if err = e.changePeer(key, peer, true); err != nil {
			t.Fatal(err)
		}

		if err = e.changePeer(key, 20, true); err != nil {
			t.Fatal(err)
		}

		if err = e.changePeer(key, 20, false); err != nil {
			t.Fatal(err)
		}

		if err = e.Subscribe("temporary"); err != nil {
			t.Fatal(err)
		}

		if err = e.dropSubscription(logicalAddress("temporary")); err != nil {
			t.Fatal(err)
		}

		if e.subscriptions.Size() != 0 || len(e.index.LoadDataInternal(key).subscribers) != 0 {
			t.Fatal("durable subscription retained in memory")
		}

		fmt.Printf("member %d\n", e.NodeID())
		os.Exit(37) // no cleanup, SyncStorage or Close
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSubscriptionProcessExit$")

	cmd.Env = append(os.Environ(), "SWYTCH_TEST_SUBSCRIPTION_EXIT="+dir)
	// The member ID is on stdout. Startup diagnostics go to stderr.
	out, err := cmd.Output()

	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 37 {
		if exit != nil {
			t.Logf("child stderr: %s", exit.Stderr)
		}

		t.Fatalf("child: %v %s", err, out)
	}

	e := durableTestEngine(t, dir)

	var id pb.NodeID
	if _, err := fmt.Sscanf(string(out), "member %d", &id); err != nil {
		t.Fatalf("%v: %s", err, out)
	}

	if e.NodeID() != id || !e.Registered() {
		t.Fatal("lost membership")
	}

	if _, ok := e.subscription(key); !ok {
		t.Fatal("lost local subscription")
	}

	if _, ok := e.subscription(logicalAddress("temporary")); ok {
		t.Fatal("removal lost")
	}

	if ids := e.PeerSubscribers(name); !slices.Equal(ids, []pb.NodeID{peer}) {
		t.Fatalf("peers %v", ids)
	}

	before := e.nextOff.Load()
	if err = e.Subscribe(name); err != nil {
		t.Fatal(err)
	}

	if e.nextOff.Load() != before || e.subscriptions.Size() != 0 {
		t.Fatal("manufactured another subscription")
	}

	e.DropPeer(peer)

	if err = e.Close(); err != nil {
		t.Fatal(err)
	}

	if got := durableTestEngine(t, dir).PeerSubscribers(name); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestSubscriptionLegacyInventory(t *testing.T) {
	dir := t.TempDir()

	graphs := filepath.Join(dir, "graphs")
	if err := os.Mkdir(graphs, 0o700); err != nil {
		t.Fatal(err)
	}

	k := logicalAddress("missing-graph")

	p := participant{ID: 91, Reserved: offsetRange, Registered: true, Keys: []subscriptionRecord{{Key: k, Local: true, Peers: []pb.NodeID{9}}}}
	if err := p.write(graphs); err != nil {
		t.Fatal(err)
	}

	e := durableTestEngine(t, dir)
	if _, ok := e.subscription(k); !ok || !e.Registered() || !slices.Equal(e.PeerSubscribersInternal(k), []pb.NodeID{9}) {
		t.Fatal("inventory lost in migration")
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	if err := os.Rename(filepath.Join(graphs, "subscriptions.sqlite"), filepath.Join(graphs, "saved")); err != nil {
		t.Fatal(err)
	}

	if bad, err := OpenEngine(t.Context(), EngineConfig{DataDir: dir}); err == nil {
		closeTestEngine(t, bad)
		t.Fatal("silently recreated missing inventory")
	}
}

func TestSubscriptionPendingRestart(t *testing.T) {
	dir := t.TempDir()
	e := durableTestEngine(t, dir)
	b := &mockBroadcaster{peerIDs: []pb.NodeID{2}, allRegionPeersReachable: true}
	e.SetBroadcaster(b)

	k := logicalAddress("pending")
	if err := e.ensureSubscribed(k); err != nil {
		t.Fatal(err)
	}

	waitForBroadcast(t, b)

	data, ok, err := e.subscriptionStore().local(k)
	if err != nil || !ok || len(data.pending) == 0 || e.subscriptions.Size() != 0 {
		t.Fatalf("pending announcement %v %v", ok, err)
	}

	if err = e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	g := &gatedBootstrapBroadcaster{peerIDs: []pb.NodeID{2}, allRegionPeersReachable: true, gates: [2]chan struct{}{make(chan struct{}), make(chan struct{})}}
	e.SetBroadcaster(g)
	before := e.nextOff.Load()

	done := make(chan error, 8)
	for range cap(done) {
		go func() { done <- e.ensureSubscribedBlocking(k) }()
	}

	for _, gate := range g.gates {
		close(gate)
	}

	for range cap(done) {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}

	data, ok, err = e.subscriptionStore().local(k)
	if err != nil || !ok || len(data.pending) != 0 || e.subscriptions.Size() != 0 || g.rounds.Load() != 2 || before != e.nextOff.Load() {
		t.Fatalf("discovery incomplete or duplicated: %v rounds=%d", err, g.rounds.Load())
	}
}

func TestSubscriptionCommitBeforePublication(t *testing.T) {
	e := durableTestEngine(t, t.TempDir())
	db := e.tier.subs.db
	run := func(query string) {
		t.Helper()

		if _, err := db.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	run("CREATE TRIGGER reject_local BEFORE INSERT ON local BEGIN SELECT RAISE(ABORT,'local failure'); END")

	published := false

	e.SetOnLocalEffect(func(_ Tip, _ *pb.Effect) { published = true })

	if err := e.Subscribe("key"); err == nil || published || e.subscriptions.Size() != 0 || e.index.Contains("key") != nil {
		t.Fatalf("failed insert became observable: %v", err)
	}

	run("DROP TRIGGER reject_local")

	if err := e.Subscribe("key"); err != nil || !published {
		t.Fatalf("retry: %v", err)
	}

	other := durableTestEngine(t, t.TempDir())

	var n *pb.OffsetNotify

	other.SetOnLocalEffect(func(id Tip, eff *pb.Effect) {
		data, err := MarshalEffect(eff)
		if err != nil {
			t.Fatal(err)
		}

		n = BuildOffsetNotify(other.NodeID(), id, eff, data, nil)
	})

	if err := other.Subscribe("key"); err != nil || n == nil {
		t.Fatalf("sender: %v", err)
	}

	run("CREATE TRIGGER reject_peer BEFORE INSERT ON peers BEGIN SELECT RAISE(ABORT,'peer failure'); END")

	if reply, err := e.HandleRemote(n); err == nil || len(reply) != 0 || len(e.PeerSubscribers("key")) != 0 {
		t.Fatalf("failed peer insert acknowledged: %v %v", reply, err)
	}

	run("DROP TRIGGER reject_peer")

	if reply, err := e.HandleRemote(n); err != nil || len(reply) == 0 || !slices.Equal(e.PeerSubscribers("key"), []pb.NodeID{other.NodeID()}) {
		t.Fatalf("retry: %v %v", reply, err)
	}
}
