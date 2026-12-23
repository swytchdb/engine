// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package beacon

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func TestDurableRestartMembership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	start := func(cfg RuntimeConfig) *Runtime {
		r, err := NewRuntime(ctx, cfg)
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
	wait := func(why string, f func() bool) {
		t.Helper()

		for !f() {
			select {
			case <-ctx.Done():
				t.Fatal(why)
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	a := durableRuntimeConfig(t)
	first := start(a)
	b := durableRuntimeConfig(t)
	b.JoinAddr = a.AdvertiseAddr
	second := start(b)
	id := second.Engine.NodeID()
	write := func(v string) {
		c := first.Engine.NewContext()
		c.BeginTx()

		if err := c.Emit(&pb.Effect{Key: []byte("restart"), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_LAST_WRITE_WINS, Collection: pb.CollectionKind_SCALAR, Value: &pb.DataEffect_Raw{Raw: []byte(v)}}}}); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	read := func(r *Runtime) string {
		st, _, _, err := r.Engine.GetSnapshot("restart")
		if err != nil {
			return ""
		}

		return string(st.GetScalar().GetRaw())
	}

	wait("initial join", func() bool { return len(first.Beacon.Members()) == 2 && first.PeerManager.AllRegionPeersReachable() })
	write("before")
	wait("initial value", func() bool {
		return read(second) == "before" && slices.Contains(first.Engine.PeerSubscribers("restart"), id)
	})

	if err := second.Stop(); err != nil {
		t.Fatal(err)
	}

	wait("offline", func() bool { return !first.PeerManager.AllRegionPeersReachable() })

	if len(first.Beacon.Members()) != 2 || !slices.Contains(first.Engine.PeerSubscribers("restart"), id) {
		t.Fatal("offline member forgotten")
	}

	second = start(b)
	if second.Engine.NodeID() != id {
		t.Fatal("new identity")
	}

	wait("reconnect", func() bool {
		return first.PeerManager.AllRegionPeersReachable() && second.PeerManager.AllRegionPeersReachable()
	})

	var announced atomic.Bool

	second.Engine.SetOnLocalEffect(func(_ effects.Tip, eff *pb.Effect) {
		if string(eff.GetKey()) == "restart" && eff.GetSubscription() != nil {
			announced.Store(true)
		}
	})
	write("after")
	wait("replication after restart", func() bool { return read(second) == "after" })

	if announced.Load() {
		t.Fatal("returning subscriber minted a subscription")
	}

	firstID := first.Engine.NodeID()
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}

	wait("seed offline", func() bool { return !second.PeerManager.AllRegionPeersReachable() })

	first = start(a)
	if first.Engine.NodeID() != firstID || !slices.Contains(first.Engine.PeerSubscribers("restart"), id) {
		t.Fatal("seed lost subscriber obligations")
	}

	wait("seed reconnect", func() bool {
		return len(first.Beacon.Members()) == 2 && first.PeerManager.AllRegionPeersReachable() && second.PeerManager.AllRegionPeersReachable()
	})
	write("both restarted")
	wait("after both restarts", func() bool { return read(second) == "both restarted" })

	if err := second.Leave(); err != nil {
		t.Fatal(err)
	}

	wait("explicit removal", func() bool {
		return len(first.Beacon.Members()) == 1 && !slices.Contains(first.Engine.PeerSubscribers("restart"), id)
	})

	if r, err := NewRuntime(ctx, b); err == nil {
		_ = r.Stop()

		t.Fatal("retired member restarted")
	}
}

func durableRuntimeConfig(t *testing.T) RuntimeConfig {
	t.Helper()
	l, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	port := l.LocalAddr().(*net.UDPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	addr := fmt.Sprintf("127.0.0.1:%d", port)

	return RuntimeConfig{DataDir: t.TempDir(), ClusterPassphrase: t.Name(), ClusterPort: port, AdvertiseAddr: addr, JoinAddr: addr}
}

// A missing predecessor must still be fetchable after the caller cancels
// its context. Use the actual peer transport, then reopen without peers.
func TestDurableShutdownAcquiresRequiredHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	a, b := durableRuntimeConfig(t), durableRuntimeConfig(t)
	first, err := NewRuntime(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := first.Stop(); err != nil {
			t.Error(err)
		}
	}()
	b.JoinAddr = a.AdvertiseAddr
	client, signal := context.WithCancel(ctx)
	defer signal()
	second, err := NewRuntime(client, b)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := second.Stop(); err != nil {
			t.Error(err)
		}
	}()
	for !second.PeerManager.AllRegionPeersReachable() || len(second.Beacon.Members()) != 2 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	// Supply the predecessor only at its source, outside its published
	// frontier, so ordinary bootstrap cannot fill the gap before close.
	key := []byte("required")
	prior := effects.Tip{uint64(first.Engine.NodeID()), 1 << 45}
	value := &pb.Effect{NodeId: prior[0], Key: key, IKey: keytrie.LogicalAddressBytes(key), Kind: &pb.Effect_Data{Data: &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_LAST_WRITE_WINS, Collection: pb.CollectionKind_SCALAR, Value: &pb.DataEffect_Raw{Raw: []byte("persisted")}}}}
	if err := first.Engine.EffectCache().Put(prior, value); err != nil {
		t.Fatal(err)
	}
	c := second.Engine.NewContext()
	if err := c.Emit(&pb.Effect{Key: key, Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}}, []effects.Tip{prior}); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, ok := second.Engine.EffectCache().Get(prior); ok {
		t.Fatal("predecessor already resident")
	}
	signal()
	if err := second.Stop(); err != nil {
		t.Fatal(err)
	}
	restored, err := effects.OpenEngine(ctx, effects.EngineConfig{DataDir: b.DataDir})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := restored.Close(); err != nil {
			t.Error(err)
		}
	}()
	got, _, _, err := restored.GetSnapshot(string(key))
	if err != nil || string(got.GetScalar().GetRaw()) != "persisted" {
		t.Fatalf("restored %v, %v", got, err)
	}
}
