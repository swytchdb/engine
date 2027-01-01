package graphstore

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/swytchdb/engine/beacon/events"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func TestDeferredApplicationRecovery(t *testing.T) {
	cfg := effects.EngineConfig{DataDir: t.TempDir()}
	app := keytrie.LogicalAddress("app")
	system := []string{keytrie.LogicalAddress("__swytch:members"), keytrie.InternalKey("__swytch::conflicts::1", "entry")}

	e := effects.NewEngine(cfg)
	for _, key := range append(system, app) {
		if err := e.SubscribeInternal(key); err != nil {
			t.Fatal(err)
		}
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	for _, cancelJoin := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		startup := &events.Startup{Context: ctx, Pending: []effects.Subscription{{Key: app, Peers: []pb.NodeID{42}}}}
		cfg.Modules = []any{startup}

		e = effects.NewEngine(cfg)
		if e.HasSubscriptionInternal(app) {
			t.Fatal("application recovered before bootstrap")
		}

		filter := func(key string) []pb.NodeID { return effects.Hooks.ApplyFilterSubscribers(e, key, []pb.NodeID{42}) }
		for _, k := range system {
			if !e.HasSubscriptionInternal(k) || len(filter(k)) != 1 {
				t.Fatalf("system key unavailable during startup %q", k)
			}
		}

		result := make(chan []pb.NodeID, 1)
		go func() { result <- filter(app) }()

		select {
		case <-result:
			t.Fatal("application filter returned before recovery")
		case <-time.After(20 * time.Millisecond):
		}

		if cancelJoin {
			cancel()

			if ids := <-result; len(ids) > 0 {
				t.Fatal("canceled startup released traffic")
			}
		} else {
			events.Hooks.ClusterBootstrapComplete.Run(func(f func(*effects.Engine)) { f(e) })

			if ids := <-result; !slices.Equal(ids, []pb.NodeID{42}) || !slices.Equal(e.PeerSubscribersInternal(app), ids) || startup.Pending != nil {
				t.Fatal("application traffic released without restoring subscriptions")
			}

			cancel()
		}

		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
