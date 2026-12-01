package beacon

import (
	"context"
	"testing"
	"time"

	"github.com/swytchdb/engine/cluster"
	"github.com/swytchdb/engine/effects"
)

// Reproduce the missed-write recovery path seen during the safety late-join
// test, without depending on a scheduling race: emit while the actual engines
// are disconnected, connect their QUIC transports, and trigger anti-entropy.
func TestDiscoveryRecoversMissedPolicyWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	source, sourcePeers := startDiscoveryPeer(t, ctx, effects.NewEngine(effects.EngineConfig{}))
	reader, readerPeers := startDiscoveryPeer(t, ctx, effects.NewEngine(effects.EngineConfig{}))

	emitSafetyTest(t, source, effects.ClusterSafetyKey, "", "unsafe", false)

	value, _, _, err := reader.GetSnapshot(effects.ClusterSafetyKey)
	if err != nil || value != nil {
		t.Fatalf("disconnected reader: value=%v, err=%v", value, err)
	}

	connectDiscoveryPeers(t, ctx, source, sourcePeers, reader, readerPeers)

	// The reader already subscribed before connecting, so reads cannot trigger
	// subscription bootstrap. No writes are emitted after connection: only the
	// discovery reply and history fetch can make the missing value visible.
	reader.StartAntiEntropy(3 * time.Second)
	reader.ReconvergeAllKeys()

	deadline := time.Now().Add(5 * time.Second)

	for {
		value, _, _, err = reader.GetSnapshot(effects.ClusterSafetyKey)
		if err != nil {
			t.Fatal(err)
		}

		if string(value.GetScalar().GetRaw()) == "unsafe" {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("discovery did not recover missed policy: got %v", value)
		}

		time.Sleep(time.Millisecond)
	}
}

func startDiscoveryPeer(t *testing.T, ctx context.Context, e *effects.Engine) (*effects.Engine, *cluster.PeerManager) {
	t.Helper()

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	pm, err := cluster.NewPeerManager(&cluster.ClusterConfig{
		NodeID: e.NodeID(), TLSPassphrase: t.Name(),
		Nodes: []cluster.NodeConfig{{ID: e.NodeID(), Address: "127.0.0.1:0"}},
	}, cluster.NewEngineEffectHandler(e), cluster.NewEngineLogReader(e.EffectCache()))
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(pm.Stop)

	pm.SetKeyFilterProvider(e)

	e.SetBroadcaster(pm)

	if err := pm.Start(ctx); err != nil {
		t.Fatal(err)
	}

	if err := e.Subscribe(effects.ClusterSafetyKey); err != nil {
		t.Fatal(err)
	}

	return e, pm
}

func connectDiscoveryPeers(t *testing.T, ctx context.Context, source *effects.Engine, sourcePeers *cluster.PeerManager, reader *effects.Engine, readerPeers *cluster.PeerManager) {
	t.Helper()

	nodes := []cluster.NodeConfig{
		{ID: source.NodeID(), Address: sourcePeers.ListenAddr()},
		{ID: reader.NodeID(), Address: readerPeers.ListenAddr()},
	}
	sourcePeers.UpdateTopology(&cluster.ClusterConfig{NodeID: source.NodeID(), Nodes: nodes, TLSPassphrase: t.Name()})
	readerPeers.UpdateTopology(&cluster.ClusterConfig{NodeID: reader.NodeID(), Nodes: nodes, TLSPassphrase: t.Name()})

	if !sourcePeers.WaitForPeer(ctx, reader.NodeID()) || !readerPeers.WaitForPeer(ctx, source.NodeID()) {
		t.Fatal("peer streams did not connect")
	}
}

func TestDiscoveryRecoversEpochAfterOfflineRestart(t *testing.T) {
	t.Skip("Fixture bypasses the Beacon runtime's database epoch subscription. Revisit with runtime startup coverage.")

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	dir := t.TempDir()
	open := func() *effects.Engine {
		e, err := effects.OpenEngine(ctx, effects.EngineConfig{DataDir: dir})
		if err != nil {
			t.Fatal(err)
		}

		return e
	}
	offline := open()
	emitSafetyTest(t, offline, "old", "", "stale", false)
	emitSafetyTest(t, offline, "reused", "", "before", false)

	if err := offline.Close(); err != nil {
		t.Fatal(err)
	}

	source, sp := startDiscoveryPeer(t, ctx, effects.NewEngine(effects.EngineConfig{}))
	if err := source.FlushIndex(); err != nil {
		t.Fatal(err)
	}

	emitSafetyTest(t, source, "reused", "", "after", false)

	reader, rp := startDiscoveryPeer(t, ctx, open())
	if err := reader.Subscribe("reused"); err != nil {
		t.Fatal(err)
	}

	if got, _, _, err := reader.GetSnapshot("old"); err != nil || got == nil {
		t.Fatalf("missing offline checkpoint: %v %v", got, err)
	}

	connectDiscoveryPeers(t, ctx, source, sp, reader, rp)
	reader.StartAntiEntropy(time.Second)
	reader.ReconvergeAllKeys()

	deadline := time.Now().Add(12 * time.Second)

	for {
		present := false

		reader.ScanKeys("", "old", func(string) bool {
			present = true

			return false
		})

		if !present {
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("discovery did not invalidate offline state")
		}

		time.Sleep(10 * time.Millisecond)
	}

	state, _, _, err := reader.GetSnapshot(effects.DatabaseEpochKey)
	if err != nil || state.GetScalar().GetIntVal() != 1 {
		t.Fatalf("recovered epoch %v %v", state, err)
	}

	for time.Now().Before(deadline) {
		state, _, _, err := reader.GetSnapshot("reused")
		if err != nil {
			t.Fatal(err)
		}

		if string(state.GetScalar().GetRaw()) == "after" {
			return
		}

		time.Sleep(20 * time.Millisecond)
	}

	t.Fatal("missed the replacement written while offline")
}
