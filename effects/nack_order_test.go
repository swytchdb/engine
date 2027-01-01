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
	"fmt"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

// Deliver B before A, but hold B's reply until A has evaluated the peer's
// real NACK naming B. Optionally publish C between that NACK and its receipt.
type reorderedBatches struct {
	priorityTestBroadcaster

	first     chan Tip
	started   bool
	delivered chan Tip
	release   chan struct{}
	intervene bool
}

func (b *reorderedBatches) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error) {
	n, decodeErr := decodeTestBind(body)
	if decodeErr != nil {
		return nil, decodeErr
	}

	peer := b.net.engines[target]

	deliver := func() ([]*pb.NackNotify, error) { return peer.HandleTransaction(n, batchReceiver(records, nil)) }
	if b.first == nil {
		return deliver()
	}

	if !b.started {
		b.started = true
		b.first <- r(n.GetOrigin())
	} else {
		replies, err := deliver()

		b.delivered <- r(n.GetOrigin())

		select {
		case <-b.release:
			return replies, err
		case <-time.After(5 * time.Second):
			return nil, fmt.Errorf("waiting for A to finish")
		}
	}

	var second Tip
	select {
	case second = <-b.delivered:
	case <-time.After(5 * time.Second):
		return nil, fmt.Errorf("waiting for B to reach peer")
	}

	replies, err := deliver()
	if err != nil {
		return nil, err
	}

	if len(replies) != 1 || len(replies[0].GetTipDetails()) != 1 || r(replies[0].GetTipDetails()[0].GetRef()) != second {
		return nil, fmt.Errorf("expected a NACK naming B, got %v", replies)
	}

	if b.intervene {
		if err := writeOrderedValue(peer, "C"); err != nil {
			return nil, err
		}
	}

	return replies, nil
}

func writeOrderedValue(e *Engine, value string) error {
	c := e.NewContext()
	c.BeginTx()

	if err := c.Emit(scalarSet("k", value)); err != nil {
		return err
	}

	return c.Flush()
}

func TestNackOrderIndependentOfPriorClosure(t *testing.T) {
	for _, intervene := range []bool{false, true} {
		t.Run(fmt.Sprintf("prior_closure=%v", intervene), func(t *testing.T) {
			const origin pb.NodeID = 3

			net := &priorityTestNetwork{engines: map[pb.NodeID]*Engine{}}
			first := make(chan Tip)
			release := make(chan struct{})

			for _, id := range []pb.NodeID{2, origin} {
				e := newTestEngine(nil)
				e.nodeID = id
				e.horizon = newHorizonSet(e)
				net.engines[id] = e

				t.Cleanup(func() { _ = e.Close() })
				preSubscribe(e, "k")
				e.index.Insert("k", nil, keytrie.NewTipSet())

				b := &reorderedBatches{node: id, net: net}
				if id == origin {
					b.first = first
					b.delivered = make(chan Tip, 1)
					b.release = release
					b.intervene = intervene
				}

				b.peerIDs = []pb.NodeID{origin, 2}
				b.allRegionPeersReachable = true
				e.SetBroadcaster(b)
				e.addPeerSubscriber(logicalAddress("k"), origin+2-id)
			}

			e := net.engines[origin]
			// Choose real bind timestamps for which fork choice would favor A.
			stamp := sTs(100).AsTime()

			e.clock.SetClock(func() time.Time { return stamp })

			var (
				binds    []*pb.Effect
				outcomes []*pb.SnapshotEffect
			)

			e.SetOnLocalEffect(func(_ Tip, v *pb.Effect) {
				if v.GetTxnBind() != nil {
					binds = append(binds, v)
				}

				if s := v.GetSnapshot(); s != nil && len(s.GetTxnVerdicts()) != 0 {
					outcomes = append(outcomes, s)
				}
			})

			a, b := make(chan error, 1), make(chan error, 1)
			go func() { a <- writeOrderedValue(e, "A") }()

			var aTip Tip
			select {
			case aTip = <-first:
			case err := <-a:
				t.Fatalf("A finished before replication: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("A never reached replication")
			}

			stamp = stamp.Add(time.Second)

			go func() { b <- writeOrderedValue(e, "B") }()

			errA := <-a

			close(release)

			errB := <-b
			if errA != nil || errB != nil {
				t.Fatalf("A=%v B=%v", errA, errB)
			}

			if len(binds) != 2 || !ForkChoiceLess(binds[0].GetForkChoiceHash(), binds[1].GetForkChoiceHash()) {
				t.Fatal("expected A to have higher priority")
			}

			data, _ := e.residentEffect(r(binds[1].GetDeps()[0]))
			if !refsContain(data.GetDeps(), aTip) {
				t.Fatal("B did not depend on A")
			}

			if len(outcomes) != 2 {
				t.Fatalf("expected two verdicts, got %v", outcomes)
			}

			for i, s := range outcomes {
				if s.GetOutstandingSubscribers() == nil || len(s.GetOutstandingSubscribers().GetNodeIds()) != 0 || len(s.GetTxnVerdicts()) != 1 || s.GetTxnVerdicts()[binds[i].GetTxnId()] != pb.Verdict_WON {
					t.Errorf("unexpected verdict %d: %v", i, s)
				}
			}
		})
	}
}
