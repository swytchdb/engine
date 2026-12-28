// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/internal/graphstore"
)

func participantOnDisk(t *testing.T, dir string) participant {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(dir, "graphs", "participant"))
	if err != nil {
		t.Fatal(err)
	}

	var p participant
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&p); err != nil {
		t.Fatal(err)
	}

	return p
}

func requireRecoveryRefused(t *testing.T, dir string) {
	t.Helper()

	path := filepath.Join(dir, "graphs", "participant")

	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Failed-open cleanup must not make a subsequent attempt succeed.
	for range 2 {
		e, err := OpenEngine(t.Context(), EngineConfig{DataDir: dir})
		if e != nil || !errors.Is(err, errIncompleteParticipant) {
			t.Fatalf("expected recovery refusal, opened=%t err=%v", e != nil, err)
		}

		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("refused recovery changed the checkpoint: %v", err)
		}
	}
}

func TestSubscriptionFailedGraphShutdown(t *testing.T) {
	dir := t.TempDir()

	e := durableTestEngine(t, dir)
	if err := e.MarkRegistered(); err != nil {
		t.Fatal(err)
	}

	id := e.NodeID()
	if err := e.Subscribe("k"); err != nil {
		t.Fatal(err)
	}

	key := logicalAddress("k")
	e.addPeerSubscriber(key, 42)
	// Use the same incomplete graph as TestTierIncompletePublicationLeavesOldPackage.
	before := e.index.ContainsInternal(key)
	eff := residentScalarSet("k", "incomplete")

	eff.Deps = toPbRefs([]Tip{{99, 9}})
	if err := e.effectCache.Put(Tip{77, 1}, eff); err != nil {
		t.Fatal(err)
	}

	e.updateIndex(key, before, Tip{77, 1})

	if err := e.Close(); !errors.Is(err, graphstore.ErrIncomplete) {
		t.Fatalf("expected incomplete graph, got %v", err)
	}

	t.Run("inventory preserved", func(t *testing.T) {
		p := participantOnDisk(t, dir)
		if p.ID != id || !p.Registered || len(p.Keys) != 1 || p.Keys[0].Key != key ||
			!p.Keys[0].Local || !slices.Equal(p.Keys[0].Peers, []pb.NodeID{42}) {
			t.Fatalf("lost subscription inventory: %+v", p)
		}
	})
	t.Run("participation refused", func(t *testing.T) { requireRecoveryRefused(t, dir) })
	t.Run("force cannot restore missing graph", func(t *testing.T) {
		opened, err := OpenEngine(t.Context(), EngineConfig{DataDir: dir, ForceStart: true})
		if opened != nil || !errors.Is(err, errIncompleteParticipant) || !strings.Contains(err.Error(), "missing graph") {
			t.Fatalf("expected missing graph, opened=%t err=%v", opened != nil, err)
		}

		requireRecoveryRefused(t, dir)
	})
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

		fmt.Printf("member %d\n", e.NodeID())

		if os.Getenv("SWYTCH_TEST_CLEAN_EXIT") == "yes" {
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
		}

		os.Exit(37)
	}

	for _, mode := range []string{"abrupt", "clean"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestSubscriptionProcessExit$")

			cmd.Env = append(os.Environ(), "SWYTCH_TEST_SUBSCRIPTION_EXIT="+dir)
			if mode == "clean" {
				cmd.Env = append(cmd.Env, "SWYTCH_TEST_CLEAN_EXIT=yes")
			}
			// The member ID is on stdout. Startup diagnostics go to stderr.
			out, err := cmd.Output()

			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 37 {
				if exit != nil {
					t.Logf("child stderr: %s", exit.Stderr)
				}

				t.Fatalf("child: %v %s", err, out)
			}

			var id pb.NodeID
			if _, err := fmt.Sscanf(string(out), "member %d", &id); err != nil {
				t.Fatalf("%v: %s", err, out)
			}

			if mode == "abrupt" {
				if p := participantOnDisk(t, dir); p.ID != id {
					t.Fatal("lost original identity")
				}

				requireRecoveryRefused(t, dir)

				recovered, err := OpenEngine(t.Context(), EngineConfig{DataDir: dir, ForceStart: true})
				if err != nil {
					t.Fatal(err)
				}

				if recovered.NodeID() != id {
					t.Fatal("force-start replaced the original identity")
				}

				if err := recovered.Close(); err != nil {
					t.Fatal(err)
				}

				if durableTestEngine(t, dir).NodeID() != id {
					t.Fatal("identity changed after clean shutdown")
				}

				return
			}

			e := durableTestEngine(t, dir)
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

			if e.nextOff.Load() != before || e.subscriptions.Size() != 1 {
				t.Fatal("manufactured another subscription")
			}

			e.DropPeer(peer)

			if err = e.Close(); err != nil {
				t.Fatal(err)
			}

			if got := durableTestEngine(t, dir).PeerSubscribers(name); len(got) != 0 {
				t.Fatal(got)
			}
		})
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

	requireRecoveryRefused(t, dir)

	p.SQLite = true

	p.Keys = nil
	if err := p.write(graphs); err != nil {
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
	if err != nil || !ok || data.state.announcement == nil {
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
	if err != nil || !ok || data.state.announcement != nil || g.rounds.Load() != 2 || before != e.nextOff.Load() {
		t.Fatalf("discovery incomplete or duplicated: %v rounds=%d", err, g.rounds.Load())
	}
}
