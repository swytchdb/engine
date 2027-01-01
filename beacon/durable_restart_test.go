// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package beacon

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strconv"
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
	first := startDurableRuntime(t, ctx, a)
	b := durableRuntimeConfig(t)
	b.JoinAddr = a.AdvertiseAddr
	second := startDurableRuntime(t, ctx, b)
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

	second = startDurableRuntime(t, ctx, b)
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

	first = startDurableRuntime(t, ctx, a)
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

func startDurableRuntime(t *testing.T, ctx context.Context, cfg RuntimeConfig) *Runtime {
	t.Helper()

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

func hasMember(b *Beacon, want MemberInfo) bool {
	return slices.ContainsFunc(b.Members(), func(m MemberInfo) bool {
		return m.NodeID == want.NodeID && m.Key == want.Key && m.Addr == want.Addr &&
			slices.Equal(m.Capabilities, want.Capabilities) && slices.Equal(m.Location, want.Location)
	})
}

func waitForMember(t *testing.T, ctx context.Context, b *Beacon, want MemberInfo) {
	t.Helper()

	for !hasMember(b, want) {
		select {
		case <-ctx.Done():
			t.Fatalf("membership %+v never included %+v", b.Members(), want)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestDurableMemberAddressChangePublishesNewVersion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	seedConfig := durableRuntimeConfig(t)
	seed := startDurableRuntime(t, ctx, seedConfig)
	first := durableRuntimeConfig(t)
	first.JoinAddr = seedConfig.AdvertiseAddr
	rt := startDurableRuntime(t, ctx, first)
	nodeID := uint64(rt.Engine.NodeID())
	id := strconv.FormatUint(nodeID, 10)

	checkSeed := func(key, addr string) {
		t.Helper()

		waitForMember(t, ctx, seed.Beacon, MemberInfo{NodeID: nodeID, Key: key, Addr: addr, Location: []string{"earth"}})
	}

	original := testRoster(t, rt.Engine)[id]
	checkSeed(original, first.AdvertiseAddr)

	updated := durableRuntimeConfig(t)
	updated.DataDir, updated.JoinAddr = first.DataDir, first.JoinAddr

	if err := rt.Stop(); err != nil {
		t.Fatal(err)
	}

	restarted := startDurableRuntime(t, ctx, updated)

	current := testRoster(t, restarted.Engine)[id]
	if original == "" || current == "" || current == original {
		t.Fatalf("member %s changed address without replacing its record: %q -> %q", id, original, current)
	}

	checkSeed(current, updated.AdvertiseAddr)

	for key, want := range map[string]string{original: first.AdvertiseAddr, current: updated.AdvertiseAddr} {
		state, _, err := restarted.Engine.NewReadOnlyContext().GetSnapshot(key)
		if err != nil {
			t.Fatal(err)
		}

		member, err := MemberFromSnap(state)
		if err != nil {
			t.Fatal(err)
		}

		if got := member.Addr(); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
}

func TestDurableMemberDeclarationChangesAtSameAddress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	seedConfig := durableRuntimeConfig(t)
	seedConfig.Location = []string{"eu", "nl"}
	seed := startDurableRuntime(t, ctx, seedConfig)
	cfg := durableRuntimeConfig(t)
	cfg.JoinAddr = seedConfig.AdvertiseAddr
	cfg.Capabilities = []string{"fuse", "custom"}
	cfg.Location = []string{"eu", "fin", "DC2", "row12", "rack5"}

	rt := startDurableRuntime(t, ctx, cfg)
	id := rt.Engine.NodeID()
	field := strconv.FormatUint(uint64(id), 10)
	key := testRoster(t, rt.Engine)[field]

	check := func() {
		t.Helper()

		want := MemberInfo{
			NodeID: uint64(id), Key: key, Addr: cfg.AdvertiseAddr,
			Location: cfg.Location, Capabilities: cfg.Capabilities,
		}
		if !hasMember(rt.Beacon, want) {
			t.Fatalf("local membership at startup = %+v, want %+v", rt.Beacon.Members(), want)
		}

		waitForMember(t, ctx, seed.Beacon, want)
	}
	check()

	// This key is idle throughout the restarts. A region change must not
	// cause the seed to retire the member's existing subscription.
	const watched = "durable-member-watch"
	if err := seed.Engine.Subscribe(watched); err != nil {
		t.Fatal(err)
	}

	if err := rt.Engine.Subscribe(watched); err != nil {
		t.Fatal(err)
	}

	if !slices.Contains(seed.Engine.PeerSubscribers(watched), id) {
		t.Fatal("seed did not learn the subscription")
	}

	for _, change := range []string{"unchanged", "capabilities", "rack", "region"} {
		if err := rt.Stop(); err != nil {
			t.Fatal(err)
		}

		switch change {
		case "capabilities":
			cfg.Capabilities = []string{"mysql", "dashboard"}
		case "rack":
			cfg.Location = []string{"eu", "fin", "DC2", "row12", "rack6"}
		case "region":
			cfg.Location = []string{"us", "east"}
		}

		rt = startDurableRuntime(t, ctx, cfg)
		before := key

		key = testRoster(t, rt.Engine)[field]
		if key == "" || (key == before) != (change == "unchanged") {
			t.Fatalf("%s restart changed record %q to %q", change, before, key)
		}

		check()

		if !slices.Contains(seed.Engine.PeerSubscribers(watched), id) {
			t.Fatalf("%s restart dropped the subscription", change)
		}
	}
}

// A caller-supplied predecessor must be acquired by publication. On shutdown
// only the provider's outstanding work remains.
func TestDurablePublicationAcquiresRequiredHistory(t *testing.T) {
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
	effects.Hooks.RunStoreEffects(first.Engine, string(value.GetIKey()), effects.EffectRecord{Tip: prior, Effect: value})

	c := second.Engine.NewContext()
	if err := c.Emit(&pb.Effect{Key: key, Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}}, []effects.Tip{prior}); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	// The predecessor must be available here even if the source disappears
	// and the receiver has already evicted its resident DAG.
	local := effects.Hooks.ApplyGetEffects(second.Engine, string(value.GetIKey()), true, prior)
	if string(local[prior].GetData().GetRaw()) != "persisted" {
		t.Fatal("published without the required predecessor")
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

func TestDurableLeaveAfterCancelledJoin(t *testing.T) {
	cfg := durableRuntimeConfig(t)

	r := startDurableRuntime(t, t.Context(), cfg)
	if err := r.Stop(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg.AsyncJoin = true
	cfg.JoinAddr = durableRuntimeConfig(t).AdvertiseAddr
	r = startDurableRuntime(t, ctx, cfg)

	cancel()
	r.joinWG.Wait()

	if err := r.Leave(); err != nil {
		t.Fatal(err)
	}

	reopened, err := openParticipant(cfg.DataDir, false)
	if err == nil {
		_ = reopened.lock.Close()

		t.Fatal("retired data directory reopened after interrupted join")
	}

	if err.Error() != "durable member explicitly removed" {
		t.Fatalf("unexpected reopen failure: %v", err)
	}
}
