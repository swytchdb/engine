package effects

import (
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

type crossKeyDeliveryLink struct {
	bindPublicationBroadcaster

	minted, processed atomic.Uint64
	progress          HistoryProgress
	t                 *testing.T
	sent              chan struct{}
	deliver           chan struct{}
	verdicts          []*pb.OffsetNotify
}

func (l *crossKeyDeliveryLink) MinimumVersion() string { return "1.8.0" }

func (l *crossKeyDeliveryLink) ReplicateTransaction(n *pb.OffsetNotify, _ []byte, records []*pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	close(l.sent)
	<-l.deliver

	return l.peer.HandleTransaction(n, batchReceiver(records, nil))
}

func (l *crossKeyDeliveryLink) Replicate(n *pb.OffsetNotify, _ []byte) error {
	_, err := l.peer.HandleRemote(n)

	return err
}

func (l *crossKeyDeliveryLink) BroadcastWithData(n *pb.OffsetNotify, _ []byte) {
	if _, err := l.peer.HandleRemote(n); err != nil {
		l.t.Errorf("broadcast: %v", err)
	}
}

// Model independent async per-key deliveries. No verdict is lost.
func (l *crossKeyDeliveryLink) BroadcastVerdict(n *pb.OffsetNotify, _ []byte) {
	l.verdicts = append(l.verdicts, n)
}

// Both transactions write x and a private key. Compacting x must never
// expose an aborted write while its private key's verdict is in flight.
func TestCrossKeyVerdictDelivery(t *testing.T) {
	t.Run("all", func(t *testing.T) { checkCrossKeyDelivery(t, false) })
	t.Run("delayed", func(t *testing.T) { checkCrossKeyDelivery(t, true) })
}

func checkCrossKeyDelivery(t *testing.T, delay bool) {
	synctest.Test(t, func(t *testing.T) {
		es := [2]*Engine{NewEngine(EngineConfig{DefaultMode: SafeMode}), NewEngine(EngineConfig{DefaultMode: SafeMode})}

		var links [2]*crossKeyDeliveryLink

		keys := [2]string{"y", "z"}

		for i, e := range es {
			defer closeTestEngine(t, e)

			preSubscribe(e, "x", "y", "z")

			l := &crossKeyDeliveryLink{}
			l.t = t
			l.peer = es[1-i]
			l.peerIDs = []pb.NodeID{l.peer.NodeID()}
			l.allRegionPeersReachable = true
			e.SetBroadcaster(l)
			links[i] = l
		}

		historicalTestWrite(t, es[0], map[string]string{"y": "base", "z": "base"}, false)
		// Exceed the maximum read compaction threshold without synthetic history.
		for range 16 {
			historicalTestWrite(t, es[0], map[string]string{"x": "base"}, false)
		}

		synctest.Wait()

		var (
			results [2]error
			done    [2]chan struct{}
		)
		// Both binds must be published before either one arrives.
		gate := make(chan struct{})

		for i, e := range es {
			for _, k := range []string{"x", "y", "z"} {
				e.addPeerSubscriber(logicalAddress(k), es[1-i].NodeID())
			}

			links[i].sent = make(chan struct{})
			links[i].deliver = gate
			c := e.NewContext()
			c.BeginTx()

			for _, k := range []string{"x", keys[i]} {
				if err := c.Emit(scalarSet(k, keys[i])); err != nil {
					t.Fatal(err)
				}
			}

			done[i] = make(chan struct{})
			go func() {
				results[i] = c.Flush()
				close(done[i])
			}()
		}

		synctest.Wait()

		for _, l := range links {
			select {
			case <-l.sent:
			default:
				t.Fatalf("missing bind %v", results)
			}
		}

		close(gate)

		for _, finished := range done {
			<-finished
		}

		loser := 0
		if results[1] != nil {
			loser = 1
		}

		if !errors.Is(results[loser], ErrTxnAborted) || results[1-loser] != nil {
			t.Fatalf("expected one commit and one definite abort, got %v", results)
		}

		receiver := es[loser]
		k := keys[loser]

		var (
			delayed *pb.OffsetNotify
			shared  Tip
		)

		for _, n := range links[1-loser].verdicts {
			if string(n.GetKey()) == "x" {
				shared = r(n.GetOrigin())
			}

			if string(n.GetKey()) == k {
				delayed = n

				if delay {
					continue
				}
			}

			if _, err := receiver.HandleRemote(n); err != nil {
				t.Fatal(err)
			}
		}

		if delayed == nil || shared == (Tip{}) {
			t.Fatal("missing private or shared verdict")
		}

		check := func(stage string) {
			v, _, _, err := receiver.GetSnapshot(k)

			got := string(v.GetScalar().GetRaw())
			if err != nil || got != "base" {
				t.Errorf("%s: expected base, got %q err=%v", stage, got, err)
			}

			batch, err := receiver.GetSnapshots(t.Context(), []string{k})
			if err != nil || len(batch) != 1 || string(batch[0].GetScalar().GetRaw()) != "base" {
				t.Errorf("%s: batch expected base, got %v err=%v", stage, batch, err)
			}
		}
		check("before compaction")

		c := receiver.NewContext()
		defer c.Abort()

		v, _, err := c.GetSnapshot("x")
		if err != nil {
			t.Fatal(err)
		}

		if got := string(v.GetScalar().GetRaw()); got != keys[1-loser] {
			t.Fatalf("shared value %q", got)
		}

		if c.keys[logicalAddress("x")] == nil {
			t.Fatal("no compaction")
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}

		synctest.Wait()
		check("after compaction")

		// Give x a second state snapshot and a processed witness on both nodes.
		// The sibling verdict can still be in flight when the governor runs.
		for range 16 {
			historicalTestWrite(t, receiver, map[string]string{"x": "new"}, false)
		}

		read := receiver.NewContext()
		defer read.Abort()

		if _, _, err := read.GetSnapshot("x"); err != nil {
			t.Fatal(err)
		}

		if err := read.Flush(); err != nil {
			t.Fatal(err)
		}

		synctest.Wait()

		for _, e := range es {
			if _, _, _, err := e.GetSnapshot("x"); err != nil {
				t.Fatal(err)
			}
		}

		synctest.Wait()
		time.Sleep(time.Millisecond)

		for i, l := range links {
			other := links[1-i]
			stamp := time.Now()

			m, p, echo := l.peer.ConstrainHistoryProgress(es[i].NodeID(), other.minted.Load(), other.processed.Load(), HistoryTick{Seq: 1, Wall: stamp.UnixNano()})
			if echo.Wall == 0 {
				t.Fatal("heartbeat still constrained")
			}

			l.progress = HistoryProgress{Node: uint64(l.peer.NodeID()), Minted: m, Processed: p, Heartbeat: stamp, Received: l.processed.Load()}
		}

		time.Sleep(time.Millisecond)

		reclaim := func() {
			historicalTestWrite(t, receiver, map[string]string{"x": "new"}, false)
			synctest.Wait()

			for _, e := range es {
				if _, _, _, err := e.GetSnapshot("x"); err != nil {
					t.Fatal(err)
				}
			}

			time.Sleep(time.Second)
			synctest.Wait()
		}
		reclaim()

		if delay && !receiver.effectCache.ownsCreation(logicalAddress("x"), shared) {
			t.Fatal("x released its verdict while the private verdict was in flight")
		}

		check("after reclamation")

		if delay {
			if _, err := receiver.HandleRemote(delayed); err != nil {
				t.Fatal(err)
			}

			check("after delivery")
			reclaim()
			check("after verdict and reclamation")
		}

		if _, ok := receiver.effectCache.Get(shared); ok {
			t.Error("shared verdict still retained after private verdict arrived")
		}
	})
}

// Use the counters recorded by normal publication and ingestion. Processed
// identifies one witnessed effect, not a prefix of delivered messages.
func (l *crossKeyDeliveryLink) HistoryProgress() []HistoryProgress {
	return []HistoryProgress{l.progress}
}

func (l *crossKeyDeliveryLink) RecordHistorySent(peer pb.NodeID, x uint64) {
	if peer == l.peer.NodeID() {
		advanceDeliveryCounter(&l.minted, x)
	}
}

func (l *crossKeyDeliveryLink) RecordHistoryProcessed(peer pb.NodeID, x uint64) {
	if peer == l.peer.NodeID() {
		advanceDeliveryCounter(&l.processed, x)
	}
}

func advanceDeliveryCounter(a *atomic.Uint64, x uint64) {
	for old := a.Load(); old < x; old = a.Load() {
		if a.CompareAndSwap(old, x) {
			return
		}
	}
}
