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

package cluster

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestReplicationFutureFirstCompletionWins(t *testing.T) {
	t.Run("ACK before timeout", func(t *testing.T) {
		f := &ReplicationFuture{done: make(chan struct{})}
		f.resolve()
		f.reject(ErrReplicationTimeout)

		if err := f.Wait(); err != nil {
			t.Fatalf("late timeout changed successful ACK: %v", err)
		}
	})
	t.Run("timeout before ACK", func(t *testing.T) {
		f := rejectedFuture(ErrReplicationTimeout)
		f.resolve()
		f.reject(ErrNoPeers)

		if err := f.Wait(); !errors.Is(err, ErrReplicationTimeout) {
			t.Fatalf("first failure changed: %v", err)
		}
	})
}

type notificationTransportFunc func(NodeId, []byte) (int, error)

type deferredNotifyTransport struct {
	notificationTransportFunc

	enqueue func(NodeId, []byte, func(int, error))
}

func (t deferredNotifyTransport) EnqueueNotify(peer NodeId, packet []byte, written func(int, error)) {
	t.enqueue(peer, packet, written)
}

func TestReplicateToDeferredWrite(t *testing.T) {
	for _, outcome := range []string{"flush then ACK", "write failure", "ACK before write failure"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					written func(int, error)
					id      uint64
				)

				tx := deferredNotifyTransport{enqueue: func(_ NodeId, packet []byte, callback func(int, error)) {
					id, _, _ = parseNotifyPacket(packet)
					written = callback
				}}
				r := NewReplicator(1, "local", nil, tx, nil, time.Second)
				done := make(chan error, 1)

				go func() {
					_, err := r.ReplicateTo(&pb.OffsetNotify{}, 2)
					done <- err
				}()

				synctest.Wait()

				if written == nil || id == 0 {
					t.Fatal("request was not admitted")
				}

				var want error

				switch outcome {
				case "flush then ACK":
					written(1, nil)
					synctest.Wait()

					select {
					case err := <-done:
						t.Fatalf("replication completed before peer ACK: %v", err)
					default:
					}

					r.HandleNotifyACK(2, id, 0)
				case "write failure":
					written(0, ErrPeerUnavailable)
					want = ErrPeerUnavailable
				case "ACK before write failure":
					r.HandleNotifyACK(2, id, 0)
					written(0, ErrPeerUnavailable)
				}

				if err := <-done; !errors.Is(err, want) || r.tracker.pending.Size() != 0 {
					t.Fatalf("completion %v, want %v; pending %d", err, want, r.tracker.pending.Size())
				}
			})
		})
	}
}

func (send notificationTransportFunc) Send(peerID NodeId, packet []byte) (int, error) {
	return send(peerID, packet)
}

func (send notificationTransportFunc) EnqueueNotify(peer NodeId, packet []byte, written func(int, error)) {
	written(send(peer, packet))
}

func (notificationTransportFunc) SendTransaction(NodeId, []byte, []*pb.OffsetNotify) error {
	return ErrPeerUnavailable
}

func TestReplicatePreservesSharedNotification(t *testing.T) {
	health := NewPeerHealthTable(ClockConfig{})
	peer := health.GetOrCreate(2)
	peer.alive.Store(true)
	peer.symmetric.Store(true)

	r := NewReplicator(1, "local", health, nil, nil, time.Second)
	r.AddPeer(2, "local")
	r.transport = notificationTransportFunc(func(id NodeId, packet []byte) (int, error) {
		request, message, err := parseNotifyPacket(packet)
		if err != nil {
			t.Error(err)

			return 0, err
		}

		if got := string(message.GetEffectData()); got != "original" {
			t.Errorf("sent payload %q, want original", got)
		}

		r.HandleNotifyACK(id, request, 0)

		return len(packet), nil
	})

	shared := &pb.OffsetNotify{Key: []byte("key"), EffectData: []byte("original")}
	if err := r.Replicate(shared).Wait(); err != nil {
		t.Fatal(err)
	}

	if got := string(shared.GetEffectData()); got != "original" {
		t.Fatalf("replication changed shared payload to %q", got)
	}
}

func TestReplicationFanoutRetainsIndependentPackets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type sent struct {
			peer   NodeId
			packet []byte
		}

		packets := make(chan sent, 3)
		tx := notificationTransportFunc(func(peer NodeId, packet []byte) (int, error) {
			packets <- sent{peer, packet}

			return len(packet), nil
		})
		health := NewPeerHealthTable(ClockConfig{})

		r := NewReplicator(1, "local", health, tx, nil, time.Second)
		for _, id := range []NodeId{2, 3} {
			r.AddPeer(id, "local")
			peer := health.GetOrCreate(id)
			peer.alive.Store(true)
			peer.symmetric.Store(true)
		}

		r.AddPeer(4, "remote")

		notify := &pb.OffsetNotify{Key: []byte("alice"), EffectData: []byte("original")}
		future := r.Replicate(notify)

		synctest.Wait()

		if len(packets) != 3 {
			t.Fatalf("got %d packets, want three peers", len(packets))
		}

		// Each writer finished, but retries still need the exact original
		// bytes, including that peer's request ID.
		for range 3 {
			got := <-packets

			request, msg, err := parseNotifyPacket(got.packet)
			if err != nil || request == 0 || !bytes.Equal(msg.GetEffectData(), notify.GetEffectData()) {
				t.Fatalf("bad packet for peer %d: request %d, err %v", got.peer, request, err)
			}

			tr, ok := r.tracker.pending.Load(request)
			if !ok || tr.peerID != got.peer || !bytes.Equal(tr.packetData, got.packet) {
				t.Fatalf("request %d lost the packet for peer %d", request, got.peer)
			}

			r.HandleNotifyACK(got.peer, request, 0)
		}

		if err := future.Wait(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestReplicationImmediateResponses(t *testing.T) {
	for _, tc := range []struct {
		name    string
		nackAll bool
		want    error
	}{
		{name: "one accepting peer"},
		{name: "all peers not subscribed", nackAll: true, want: ErrAllPeersNotSubscribed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			health := NewPeerHealthTable(ClockConfig{})

			r := NewReplicator(1, "local", health, nil, nil, time.Second)
			for _, id := range []NodeId{2, 3} {
				r.AddPeer(id, "local")
				peer := health.GetOrCreate(id)
				peer.alive.Store(true)
				peer.symmetric.Store(true)
			}

			r.transport = notificationTransportFunc(func(peer NodeId, packet []byte) (int, error) {
				request, _, err := parseNotifyPacket(packet)
				if err != nil {
					t.Error(err)

					return 0, err
				}

				// Respond before Send returns and before fan-out setup completes.
				if peer == 2 || tc.nackAll {
					nack := MarshalNotifyNACKPacket(peer, request, []*pb.NackNotify{{NotSubscribed: true}})
					r.HandleNotifyACKWithData(peer, request, 1, nack)
				} else {
					r.HandleNotifyACK(peer, request, 0)
				}

				return len(packet), nil
			})
			future := r.Replicate(&pb.OffsetNotify{Key: []byte("key")})

			select {
			case <-future.Done():
				if !errors.Is(future.Err(), tc.want) {
					t.Fatalf("error = %v, want %v", future.Err(), tc.want)
				}
			default:
				t.Fatal("immediate responses did not complete the future")
			}

			if r.tracker.pending.Size() != 0 {
				t.Fatal("responded requests remain tracked")
			}
		})
	}
}

func TestReplicateToImmediateNACK(t *testing.T) {
	r := NewReplicator(1, "local", NewPeerHealthTable(ClockConfig{}), nil, nil, time.Second)
	r.transport = notificationTransportFunc(func(peer NodeId, packet []byte) (int, error) {
		request, notify, err := parseNotifyPacket(packet)
		if err != nil {
			return 0, err
		}

		if string(notify.GetEffectData()) != "original" {
			t.Error("wire payload was not attached")
		}

		nack := MarshalNotifyNACKPacket(peer, request, []*pb.NackNotify{{NotSubscribed: true}})
		r.HandleNotifyACKWithData(peer, request, 1, nack)

		return len(packet), nil
	})

	notify := &pb.OffsetNotify{EffectData: []byte("original")}

	_, err := r.ReplicateTo(notify, 2)
	if !errors.Is(err, ErrAllPeersNotSubscribed) {
		t.Fatalf("error = %v", err)
	}

	if string(notify.GetEffectData()) != "original" {
		t.Fatal("shared caller notification was mutated")
	}
}

func TestReplicateToAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewReplicator(1, "local", NewPeerHealthTable(ClockConfig{}), nil, nil, time.Second)
		r.transport = notificationTransportFunc(func(_ NodeId, packet []byte) (int, error) {
			return len(packet), nil
		})
		r.Start()
		r.Stop()

		done := make(chan error, 1)

		go func() {
			_, err := r.ReplicateTo(&pb.OffsetNotify{Key: []byte("key")}, 2)
			done <- err
		}()

		synctest.Wait()

		select {
		case err := <-done:
			if !errors.Is(err, ErrReplicationTimeout) {
				t.Fatalf("expected shutdown rejection, got %v", err)
			}
		default:
			t.Error("request registered after shutdown waits forever without the sweep")
			// Release the broken waiter so the test reports the failure cleanly.
			r.tracker.pending.Range(func(_ uint64, tr *trackedRequest) bool {
				tr.future.reject(ErrReplicationTimeout)

				return true
			})

			if err := <-done; !errors.Is(err, ErrReplicationTimeout) {
				t.Errorf("cleanup returned %v", err)
			}
		}

		if r.tracker.pending.Size() != 0 {
			t.Error("shutdown left the request tracked")
		}
	})
}

func TestReplicateToShutdownPreservesClaimedResponse(t *testing.T) {
	for _, tc := range []struct {
		name  string
		nacks []*pb.NackNotify
		want  error
	}{
		{name: "ACK"},
		{name: "NACK", nacks: []*pb.NackNotify{{Key: []byte("key")}}},
		{name: "not subscribed", nacks: []*pb.NackNotify{{NotSubscribed: true}}, want: ErrAllPeersNotSubscribed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := NewReplicator(1, "local", NewPeerHealthTable(ClockConfig{}), nil, nil, time.Second)
				claimed := make(chan *trackedRequest, 1)
				r.transport = notificationTransportFunc(func(_ NodeId, packet []byte) (int, error) {
					requestID, _, err := parseNotifyPacket(packet)
					if err != nil {
						return 0, err
					}

					// Pause a response after the handler's LoadAndDelete, before
					// it publishes NACK data and completes the future.
					tr, ok := r.tracker.pending.LoadAndDelete(requestID)
					if !ok {
						t.Error("response could not claim pending request")
					}

					claimed <- tr

					return len(packet), nil
				})
				r.Start()

				type result struct {
					nacks []*pb.NackNotify
					err   error
				}

				done := make(chan result, 1)

				go func() {
					nacks, err := r.ReplicateTo(&pb.OffsetNotify{Key: []byte("key")}, 2)
					done <- result{nacks: nacks, err: err}
				}()

				tr := <-claimed

				r.Stop()
				synctest.Wait()

				select {
				case <-tr.future.Done():
					t.Error("shutdown completed a request already claimed by a response")
				default:
				}

				// Resume the handler's publication and completion steps.
				tr.future.nacks.Store(&tc.nacks)

				if tc.want != nil {
					tr.future.drop(tc.want)
				} else {
					tr.future.resolve()
				}

				got := <-done
				if !errors.Is(got.err, tc.want) {
					t.Fatalf("response error = %v, want %v", got.err, tc.want)
				}

				// ReplicateTo returns NACK data only for successful responses.
				if tc.want == nil && !slices.Equal(got.nacks, tc.nacks) {
					t.Fatalf("response NACKs = %v, want %v", got.nacks, tc.nacks)
				}
			})
		})
	}
}

func TestReplicationMembershipSnapshot(t *testing.T) {
	r := NewReplicator(1, "local", NewPeerHealthTable(ClockConfig{}), nil, nil, time.Second)
	r.AddPeer(2, "local")
	r.AddPeer(3, "remote")
	snapshot := r.regionsSnapshot()

	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			r.AddPeer(2, "changed")
			r.RemovePeer(3)
			r.AddPeer(3, "remote")
		}
	})

	for range 100 {
		if !maps.Equal(snapshot, map[NodeId]string{2: "local", 3: "remote"}) {
			t.Error("membership update mutated an in-flight snapshot")
		}
	}

	wg.Wait()
	r.RemovePeer(3)

	if got := r.regionsSnapshot(); !maps.Equal(got, map[NodeId]string{2: "changed"}) {
		t.Fatalf("new readers did not see membership changes: %v", got)
	}
}

func TestReplicationSweepExpiresOnlyDeadlineRequests(t *testing.T) {
	health := NewPeerHealthTable(ClockConfig{})
	peer := health.GetOrCreate(2)
	peer.alive.Store(true)
	peer.symmetric.Store(true)

	r := NewReplicator(1, "local", health, nil, nil, time.Second)
	deadline := &ReplicationFuture{done: make(chan struct{})}
	held := &ReplicationFuture{done: make(chan struct{})}

	r.tracker.pending.Store(1, &trackedRequest{future: deadline, deadline: 1})
	request := &trackedRequest{future: held, peerID: 2, retransmit: true}
	request.lastSentAt.Store(time.Now().Add(time.Hour).UnixNano())
	r.tracker.pending.Store(2, request)
	r.sweep()

	if err := deadline.Wait(); !errors.Is(err, ErrReplicationTimeout) {
		t.Fatalf("expired request: %v", err)
	}

	select {
	case <-held.Done():
		t.Fatal("same-region request expired on a deadline")
	default:
	}

	if _, ok := r.tracker.pending.Load(1); ok {
		t.Fatal("expired request retained")
	}
}
