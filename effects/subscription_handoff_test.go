package effects

import (
	"errors"
	"slices"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func subscribeTestPeer(peer *Engine, key string, n *pb.OffsetNotify, history bool,
	have func(Tip) bool, receive func(Tip, []byte, bool) error,
) (*pb.NackNotify, error) {
	reply, err := peer.HandleSubscriptionInternal(key, n)
	if err != nil || !history {
		return reply, err
	}

	walkErr := peer.EffectCache().VisitStoredFrontierInternal(key, fromPbRefs(reply.GetTips()), nil, func(tip Tip, eff *pb.Effect, root bool) bool {
		if tip == r(n.GetOrigin()) {
			return true
		}

		if have(tip) {
			if root {
				err = receive(tip, nil, true)
			}
		} else if eff == nil {
			err = receive(tip, nil, root)
		} else {
			var body []byte

			body, err = peer.EffectCache().MarshalEffect(eff)
			if err == nil {
				err = receive(tip, BuildOffsetNotify(peer.NodeID(), tip, eff, body, nil).GetEffectData(), root)
			}
		}

		return err == nil
	})

	return reply, errors.Join(err, walkErr)
}

// A transaction can freeze its subscriber set, be descheduled until C
// finishes enrolling, then publish. Its successful verdict must carry the
// bind to C through ordinary replication even though the bind did not target C.
func TestSubscriptionHandoffAfterBindFreeze(t *testing.T) {
	a, c := NewEngine(EngineConfig{}), NewEngine(EngineConfig{})
	for _, e := range []*Engine{a, c} {
		t.Cleanup(func() {
			if err := e.Close(); err != nil {
				t.Error(err)
			}
		})
	}

	const key = "freeze"

	seed := a.NewContext()
	if err := seed.Emit(scalarSet(key, "before")); err != nil {
		t.Fatal(err)
	}

	if err := seed.Flush(); err != nil {
		t.Fatal(err)
	}

	for e, peer := range map[*Engine]*Engine{a: c, c: a} {
		link := &winnerTestLink{t: t}
		link.peer, link.peerIDs = peer, []pb.NodeID{peer.NodeID()}
		link.allRegionPeersReachable = true
		e.SetBroadcaster(link)
	}

	var bind *pb.TransactionalBindEffect

	a.SetOnLocalEffect(func(_ Tip, eff *pb.Effect) {
		if eff.GetTxnBind() != nil {
			bind = eff.GetTxnBind()
		}
	})

	tx := a.NewContext()
	tx.BeginTx()

	if err := tx.Emit(scalarSet(key, "after")); err != nil {
		t.Fatal(err)
	}

	// Model another bind occupying the publication interval. Assignment of
	// this transaction's bind ID follows the membership sample.
	guard := a.takeNodeLock()
	defer guard.release()

	before := a.nextOff.Load()

	flushed := make(chan error, 1)
	go func() { flushed <- tx.Flush() }()

	deadline := time.Now().Add(5 * time.Second)
	for a.nextOff.Load() == before {
		if time.Now().After(deadline) {
			t.Fatal("writer did not reach publication")
		}

		time.Sleep(time.Millisecond)
	}

	if err := c.Subscribe(key); err != nil {
		t.Fatal(err)
	}

	requireValue := func(want string) {
		t.Helper()

		state, _, _, err := c.GetSnapshot(key)
		if err != nil || string(state.GetScalar().Decompress()) != want {
			t.Fatalf("subscriber value %v, want %q, err=%v", state.GetScalar(), want, err)
		}
	}

	requireValue("before")
	guard.release()

	if err := <-flushed; err != nil {
		t.Fatal(err)
	}

	if bind == nil || slices.Contains(bind.GetSubscribers().GetNodeIds(), uint64(c.NodeID())) {
		t.Fatal("test did not exercise a bind frozen before C joined")
	}

	requireValue("after")
}
