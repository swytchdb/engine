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
	"testing"
	"testing/synctest"

	pb "github.com/swytchdb/engine/cluster/proto"
)

type mixedWriteBroadcaster struct {
	bindPublicationBroadcaster

	beforeBind func(*pb.OffsetNotify) error
	responses  []*pb.NackNotify
}

func (b *mixedWriteBroadcaster) ReplicateAsync(n *pb.OffsetNotify) func() error {
	_, err := b.peer.HandleRemote(n)

	return func() error { return err }
}

func (b *mixedWriteBroadcaster) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	n, decodeErr := decodeTestBind(body)
	if decodeErr != nil {
		return nil, decodeErr
	}

	if b.beforeBind != nil {
		if err := b.beforeBind(n); err != nil {
			return nil, err
		}
	}

	nacks, err := b.peer.HandleTransaction(n, batchReceiver(records, nil))
	b.responses = nacks

	return nacks, err
}

// Control the delivery order between two engines: A reads x and writes y;
// B writes x and reads the old y before receiving A's bind. Mixed operations
// have no isolation guarantee, but the transaction result must match its reads.
func TestNonTransactionalWriteAtBindPublication(t *testing.T) {
	for _, withHorizon := range []bool{false, true} {
		for _, afterPublication := range []bool{false, true} {
			t.Run(fmt.Sprintf("horizon=%t/after-publication=%t", withHorizon, afterPublication), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var (
						engines [2]*Engine
						links   [2]*mixedWriteBroadcaster
					)
					for i := range engines {
						links[i] = &mixedWriteBroadcaster{}
						links[i].peerIDs = []pb.NodeID{pb.NodeID(2 - i)}
						links[i].allRegionPeersReachable = true
						engines[i] = newTxnTestEngine(links[i])
						engines[i].nodeID = pb.NodeID(i + 1)
						SetTestPolicy(engines[i], true)

						if withHorizon {
							engines[i].horizon = newHorizonSet(engines[i])
						}

						for j, key := range []string{"x", "y"} {
							base := Tip{99, uint64(j + 1)}
							if err := engines[i].putFixture(base, residentScalarSet(key, "base")); err != nil {
								t.Fatal(err)
							}

							engines[i].updateIndex(logicalAddress(key), nil, base)
							preSubscribe(engines[i], key)
							engines[i].addPeerSubscriber(logicalAddress(key), pb.NodeID(2-i))
						}
					}

					links[0].peer, links[1].peer = engines[1], engines[0]
					deliverQueued := func(i int) error {
						link := links[i]
						link.mu.Lock()
						queued := link.broadcasts
						link.broadcasts = nil
						link.mu.Unlock()

						for _, n := range queued {
							if _, err := engines[1-i].HandleRemote(n); err != nil {
								return err
							}
						}

						return nil
					}
					tx := engines[0].NewContext()
					tx.BeginTx()

					initial, _, err := tx.GetSnapshot("x")
					if err != nil || string(initial.GetScalar().GetRaw()) != "base" {
						t.Fatalf("initial read: value=%v err=%v", initial, err)
					}

					if err := tx.Emit(scalarSet("y", "committed")); err != nil {
						t.Fatal(err)
					}

					writeOutside := func() error {
						other := engines[1].NewContext()
						if err := other.Emit(scalarSet("x", "outside")); err != nil {
							return err
						}

						if err := other.Flush(); err != nil {
							return err
						}

						if err := deliverQueued(1); err != nil {
							return err
						}

						reader := engines[1].NewContext()

						value, _, err := reader.GetSnapshot("y")
						if err != nil || string(value.GetScalar().GetRaw()) != "base" {
							return fmt.Errorf("read before bind arrival: value=%v err=%v", value, err)
						}

						return nil
					}

					var bindTip Tip

					links[0].beforeBind = func(n *pb.OffsetNotify) error {
						bindTip = r(n.GetOrigin())
						if !afterPublication || !engines[0].index.Contains("y").Contains(bindTip) {
							return errors.New("unexpected bind publication")
						}

						return writeOutside()
					}

					if !afterPublication {
						if err := writeOutside(); err != nil {
							t.Fatal(err)
						}
					}

					err = tx.Flush()
					wantY := "base"

					if afterPublication {
						if err != nil || bindTip == (Tip{}) || len(links[0].responses) == 0 {
							t.Fatalf("published bind must commit despite non-transactional NACK: bind=%v nacks=%v err=%v", bindTip, links[0].responses, err)
						}

						wantY = "committed"
					} else if !errors.Is(err, ErrTxnAborted) || bindTip != (Tip{}) {
						t.Fatalf("pre-publication conflict must abort without a bind: bind=%v err=%v", bindTip, err)
					}

					// Drain asynchronous effects and verdict snapshots before reads.
					for i := range links {
						if err := deliverQueued(i); err != nil {
							t.Fatal(err)
						}
					}

					for i, e := range engines {
						for key, want := range map[string]string{"x": "outside", "y": wantY} {
							reader := e.NewContext()

							value, _, err := reader.GetSnapshot(key)
							if err != nil || string(value.GetScalar().GetRaw()) != want {
								t.Errorf("node%d key=%s: value=%v err=%v, want %q", i, key, value, err, want)
							}
						}
					}
				})
			})
		}
	}
}
