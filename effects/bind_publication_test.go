/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

package effects

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Queue asynchronous data/verdict broadcasts, but deliver synchronous bind
// requests and dependency fetches. Independent transport streams permit this
// ordering; all queued messages are delivered before the test finishes.
type bindPublicationBroadcaster struct {
	mockBroadcaster

	peer     *Engine
	bindSent chan struct{}
}

func (b *bindPublicationBroadcaster) SubscribeAncestry(key string, n *pb.OffsetNotify, _ pb.NodeID, history bool, have func(Tip) bool, receive func(Tip, []byte, bool) error) (*pb.NackNotify, error) {
	return subscribeTestPeer(b.peer, key, n, history, have, receive)
}

func (b *bindPublicationBroadcaster) ReplicateTo(n *pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	return b.peer.HandleRemote(n)
}

func (b *bindPublicationBroadcaster) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	n, decodeErr := decodeTestBind(body)
	if decodeErr != nil {
		return nil, decodeErr
	}

	b.bindSent <- struct{}{}

	return b.peer.HandleTransaction(n, batchReceiver(records, nil))
}

func (b *bindPublicationBroadcaster) FetchAncestryForKey(_ string, ref *pb.EffectRef, _ ...Tip) (map[Tip][]byte, error) {
	if eff, ok := b.peer.residentEffect(r(ref)); ok {
		return map[Tip][]byte{r(ref): wireEffect(eff)}, nil
	}

	return nil, fmt.Errorf("missing effect %v", ref)
}

// Both transactions pass preflight before either bind is published. The weaker
// bind arrives while the stronger originator is between checking and publishing.
// That receiver must not respond with a view that omits its forthcoming bind,
// then publish that competitor after allowing the weaker transaction to commit.
func TestBindPublicationSerializesIncomingResponse(t *testing.T) {
	var (
		engines [2]*Engine
		links   [2]*bindPublicationBroadcaster
	)
	for i := range engines {
		links[i] = &bindPublicationBroadcaster{bindSent: make(chan struct{}, 1)}
		links[i].peerIDs = []pb.NodeID{pb.NodeID(2 - i)}
		links[i].allRegionPeersReachable = true
		engines[i] = newTxnTestEngine(links[i])
		engines[i].nodeID = pb.NodeID(i + 1)
		SetTestPolicy(engines[i], true)
		engines[i].horizon = newHorizonSet(engines[i])
	}

	links[0].peer, links[1].peer = engines[1], engines[0]

	tx := [2]*Context{engines[0].NewContext(), engines[1].NewContext()}
	for _, c := range tx {
		c.BeginTx()
	}

	for i, key := range []string{"x", "y"} {
		value, _, err := tx[i].GetSnapshot(key)
		if err != nil || value != nil {
			t.Fatalf("absence read: value=%v err=%v", value, err)
		}
	}

	for i, key := range []string{"y", "x"} {
		if err := tx[i].Emit(scalarSet(key, fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}

	var (
		paused      [2]chan *pb.Effect
		release     [2]chan struct{}
		releaseOnce [2]sync.Once
		done        [2]chan error
	)

	resume := func(i int) { releaseOnce[i].Do(func() { close(release[i]) }) }
	for i, e := range engines {
		paused[i] = make(chan *pb.Effect, 1)
		release[i] = make(chan struct{})
		done[i] = make(chan error, 1)

		t.Cleanup(func() { resume(i) })
		e.SetOnLocalMint(func(_ Tip, eff *pb.Effect) {
			if eff.GetTxnBind() != nil {
				paused[i] <- eff

				<-release[i]
			}
		})

		go func() { done[i] <- tx[i].Flush() }()
	}

	var binds [2]*pb.Effect
	for i := range binds {
		select {
		case binds[i] = <-paused[i]:
		case err := <-done[i]:
			t.Fatalf("transaction %d finished before publication pause: %v", i, err)
		case <-time.After(5 * time.Second):
			t.Fatal("bind emission did not reach hook")
		}
	}

	stronger, weaker := 0, 1
	if ForkChoiceLess(binds[1].GetForkChoiceHash(), binds[0].GetForkChoiceHash()) {
		stronger, weaker = 1, 0
	}

	resume(weaker)

	select {
	case <-links[weaker].bindSent:
	case <-time.After(5 * time.Second):
		t.Fatal("weaker bind was not sent")
	}

	var (
		results  [2]error
		finished [2]bool
	)

	select {
	case results[weaker] = <-done[weaker]:
		finished[weaker] = true
		if results[weaker] == nil {
			t.Error("competing transaction committed while the receiver's bind was still unpublished")
		}
	case <-time.After(100 * time.Millisecond):
		// The incoming bind waits for the receiver's publication boundary.
	}

	resume(stronger)

	for i := range done {
		if finished[i] {
			continue
		}

		select {
		case results[i] = <-done[i]:
		case <-time.After(5 * time.Second):
			t.Fatalf("transaction %d did not finish after publication resumed", i)
		}
	}

	if results[stronger] != nil || !errors.Is(results[weaker], ErrTxnAborted) {
		t.Errorf("expected stronger commit and weaker abort; stronger=%v weaker=%v", results[stronger], results[weaker])
	}

	for i, link := range links {
		link.mu.Lock()
		queued := append([]*pb.OffsetNotify(nil), link.broadcasts...)
		link.mu.Unlock()

		for _, n := range queued {
			if _, err := engines[1-i].HandleRemote(n); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Hold the actual ancestry transfer open. The remote node has made no
// promise yet. A local writer may publish and must then appear in the NACK.
func TestIncomingDiscoveryAllowsLocalPublication(t *testing.T) {
	e := newTxnTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "k", "other")

	missing, remote := Tip{7, 1}, Tip{7, 2}
	op := scalarSet("k", "remote")
	op.TxnId = "remote"
	incoming := remoteWriteBind(remote, missing, nil)
	started, release := make(chan struct{}), make(chan struct{})

	resume := sync.OnceFunc(func() { close(release) })
	defer resume()

	defer restoreStorageHooks()

	provideTestEffects(1, func(_ *Engine, key string, tip Tip, current *pb.Effect) *pb.Effect {
		if current != nil {
			return current
		}

		if key != logicalAddress("k") || tip != missing {
			t.Errorf("unexpected request %q %v", key, tip)

			return nil
		}

		close(started)
		<-release

		return op
	})

	done := make(chan error, 1)

	var responses []*pb.NackNotify

	go func() {
		var err error

		responses, err = e.HandleRemote(&pb.OffsetNotify{Key: incoming.GetKey(), Origin: toPbRef(remote), EffectData: wireEffect(incoming)})
		done <- err
	}()

	select {
	case <-started:
	case err := <-done:
		t.Fatalf("response before fetch: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("missing fetch")
	}

	var local Tip

	e.SetOnLocalMint(func(tip Tip, eff *pb.Effect) {
		if eff.GetTxnBind() != nil {
			local = tip
		}
	})

	committed := make(chan error, 1)

	go func() {
		tx := e.NewContext()
		tx.BeginTx()

		for _, key := range []string{"k", "other"} {
			if err := tx.Emit(scalarSet(key, "local")); err != nil {
				committed <- err

				return
			}
		}

		committed <- tx.Flush()
	}()

	select {
	case err := <-committed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("discovery blocked local publication")
	}

	resume()

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	for _, n := range responses {
		// A committed local bind may already be wrapped in a verdict snapshot.
		if refsContain(n.GetTips(), local) {
			return
		}

		for _, detail := range n.GetTipDetails() {
			if refsContain(detail.GetDeps(), local) {
				return
			}
		}
	}

	t.Fatalf("reply omitted competing local bind %v: %v", local, responses)
}

func remoteWriteBind(ref, write Tip, consumed []Tip) *pb.Effect {
	node := pb.NodeID(ref[0])
	clock := sTs(int64(ref[1]))
	bind := &pb.TransactionalBindEffect{
		OriginatorNodeId: ref[0], TxnHlc: clock,
		Keys: []*pb.TransactionalBindEffect_KeyBind{
			{Key: []byte("k"), NewTip: toPbRef(write), ConsumedTips: toPbRefs(consumed)},
		},
	}

	return &pb.Effect{
		Key: []byte("k"), NodeId: ref[0], Hlc: clock, TxnId: "remote",
		ForkChoiceHash: ComputeForkChoiceHash(node, clock), Deps: toPbRefs([]Tip{write}),
		Kind: &pb.Effect_TxnBind{TxnBind: bind},
	}
}
