// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package beacon

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/storage"
	"google.golang.org/protobuf/proto"
)

func participantRuntime(t *testing.T, dir string) *Runtime {
	t.Helper()

	r, err := NewRuntime(t.Context(), RuntimeConfig{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := r.Stop(); err != nil {
			t.Error(err)
		}
	})

	return r
}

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
		e, err := NewRuntime(t.Context(), RuntimeConfig{DataDir: dir})
		if e != nil || !errors.Is(err, errIncompleteParticipant) {
			t.Fatalf("expected recovery refusal, opened=%t err=%v", e != nil, err)
		}

		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("refused recovery changed the checkpoint: %v", err)
		}
	}
}

func TestStartupMissingReservation(t *testing.T) {
	dir := t.TempDir()

	r := participantRuntime(t, dir)
	if err := r.Stop(); err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(filepath.Join(dir, "graphs", "identity")); err != nil {
		t.Fatal(err)
	}

	if reopened, err := NewRuntime(t.Context(), RuntimeConfig{DataDir: dir}); err == nil {
		_ = reopened.Stop()

		t.Fatal("accepted a participant with no offset reservation")
	}
}

func TestSubscriptionPendingRestart(t *testing.T) {
	dir := t.TempDir()

	r := participantRuntime(t, dir)
	if err := r.Engine.Subscribe("pending"); err != nil {
		t.Fatal(err)
	}

	key := keytrie.LogicalAddress("pending")

	want := &pb.OffsetNotify{Origin: &pb.EffectRef{NodeId: 7, Offset: 8}}
	if !r.Engine.InstallSubscription(effects.Subscription{Key: key, Local: true, Announcement: want, Retry: true}) {
		t.Fatal("missing graph")
	}

	if err := r.Stop(); err != nil {
		t.Fatal(err)
	}

	for s := range participantRuntime(t, dir).Engine.Subscriptions() {
		if s.Key == key && s.Local && s.Retry && proto.Equal(s.Announcement, want) {
			return
		}
	}

	t.Fatal("pending announcement lost on restart")
}

func TestSubscriptionInventoryComesFromPublishedLeaves(t *testing.T) {
	dir := t.TempDir()
	r := participantRuntime(t, dir)
	if err := r.Engine.Subscribe("cold"); err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(); err != nil {
		t.Fatal(err)
	}
	key := keytrie.LogicalAddress("cold")
	for _, s := range participantOnDisk(t, dir).Keys {
		if s.Key == key {
			t.Fatal("checkpoint duplicated a plain local subscription")
		}
	}
	recovered := participantRuntime(t, dir)
	for s := range recovered.Engine.Subscriptions() {
		if s.Key == key && s.Local && s.Announcement == nil && len(s.Peers) == 0 {
			return
		}
	}
	t.Fatal("missing local interest after restart")
}

func TestSubscriptionFailedGraphShutdown(t *testing.T) {
	dir := t.TempDir()

	r := participantRuntime(t, dir)
	e := r.Engine
	r.participant.Registered = true

	id := e.NodeID()
	if err := e.Subscribe("k"); err != nil {
		t.Fatal(err)
	}

	key := keytrie.LogicalAddress("k")
	if !e.InstallSubscription(effects.Subscription{Key: key, Peers: []pb.NodeID{42}}) {
		t.Fatal("missing graph")
	}
	// Exercise Beacon's failure path independently of how a provider fails.
	r.safety.stop()

	failure := errors.New("participant shutdown failure")
	err := r.participant.close(e, errors.Join(e.Close(), failure))
	r.Engine = nil

	if !errors.Is(err, failure) {
		t.Fatalf("expected incomplete graph, got %v", err)
	}

	t.Run("inventory preserved", func(t *testing.T) {
		p := participantOnDisk(t, dir)

		i := slices.IndexFunc(p.Keys, func(s subscriptionRecord) bool { return s.Key == key })
		if p.ID != id || !p.Registered || i < 0 ||
			!p.Keys[i].Local || !slices.Equal(p.Keys[i].Peers, []pb.NodeID{42}) {
			t.Fatalf("lost subscription inventory: %+v", p)
		}
	})
	t.Run("participation refused", func(t *testing.T) { requireRecoveryRefused(t, dir) })
	t.Run("force cannot restore missing graph", func(t *testing.T) {
		p := participantOnDisk(t, dir)

		p.Keys = append(p.Keys, subscriptionRecord{Key: keytrie.LogicalAddress("missing"), Local: true})
		if err := p.write(filepath.Join(dir, "graphs")); err != nil {
			t.Fatal(err)
		}

		opened, err := NewRuntime(t.Context(), RuntimeConfig{DataDir: dir, ForceStart: true})
		if opened != nil || !errors.Is(err, errIncompleteParticipant) {
			t.Fatalf("expected missing graph, opened=%t err=%v", opened != nil, err)
		}

		requireRecoveryRefused(t, dir)
	})
}

func TestSubscriptionProcessExit(t *testing.T) {
	const name = "owner\x00binary"

	key := keytrie.LogicalAddress(name)

	const peer pb.NodeID = 1<<63 + 77

	if dir := os.Getenv("SWYTCH_TEST_SUBSCRIPTION_EXIT"); dir != "" {
		r, err := NewRuntime(t.Context(), RuntimeConfig{DataDir: dir})
		if err != nil {
			t.Fatal(err)
		}

		e := r.Engine
		r.participant.Registered = true

		if err = e.Subscribe(name); err != nil {
			t.Fatal(err)
		}

		if !e.InstallSubscription(effects.Subscription{Key: key, Peers: []pb.NodeID{peer, 20}}) {
			t.Fatal("missing graph")
		}

		e.DropPeer(20)

		fmt.Printf("member %d\n", e.NodeID())

		if os.Getenv("SWYTCH_TEST_CLEAN_EXIT") == "yes" {
			if err := r.Stop(); err != nil {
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

				recovered, err := NewRuntime(t.Context(), RuntimeConfig{DataDir: dir, ForceStart: true})
				if err != nil {
					t.Fatal(err)
				}

				if recovered.Engine.NodeID() != id {
					t.Fatal("force-start replaced the original identity")
				}

				if err := recovered.Stop(); err != nil {
					t.Fatal(err)
				}

				if participantRuntime(t, dir).Engine.NodeID() != id {
					t.Fatal("identity changed after clean shutdown")
				}

				return
			}

			r := participantRuntime(t, dir)

			e := r.Engine
			if e.NodeID() != id || !r.participant.Registered {
				t.Fatal("lost membership")
			}

			if !slices.ContainsFunc(slices.Collect(e.Subscriptions()), func(s effects.Subscription) bool { return s.Key == key && s.Local }) {
				t.Fatal("lost local subscription")
			}

			if ids := e.PeerSubscribers(name); !slices.Equal(ids, []pb.NodeID{peer}) {
				t.Fatalf("peers %v", ids)
			}

			minted := false

			e.SetOnLocalEffect(func(_ effects.Tip, _ *pb.Effect) { minted = true })

			if err = e.Subscribe(name); err != nil {
				t.Fatal(err)
			}

			if minted {
				t.Fatal("manufactured another subscription")
			}

			e.DropPeer(peer)

			if err = r.Stop(); err != nil {
				t.Fatal(err)
			}

			if got := participantRuntime(t, dir).Engine.PeerSubscribers(name); len(got) != 0 {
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

	k := keytrie.LogicalAddress("missing-graph")

	p := participant{ID: 91, Registered: true, Keys: []subscriptionRecord{{Key: k, Local: true, Peers: []pb.NodeID{9}}}}

	var legacy bytes.Buffer
	if err := gob.NewEncoder(&legacy).Encode(struct {
		ID         pb.NodeID
		Registered bool
		Keys       []subscriptionRecord
		Reserved   uint64
	}{p.ID, p.Registered, p.Keys, 1 << 46}); err != nil {
		t.Fatal(err)
	}

	if err := storage.WriteFile(graphs, "participant", legacy.Bytes()); err != nil {
		t.Fatal(err)
	}

	requireRecoveryRefused(t, dir)

	p.SQLite = true

	p.Keys = nil
	if err := p.write(graphs); err != nil {
		t.Fatal(err)
	}

	if bad, err := NewRuntime(t.Context(), RuntimeConfig{DataDir: dir}); err == nil {
		_ = bad.Stop()

		t.Fatal("silently recreated missing inventory")
	}
}
