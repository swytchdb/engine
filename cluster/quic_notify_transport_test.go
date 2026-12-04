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
	"context"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quic-go/quic-go"
	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestNotifyStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tls := generateTestTLSConfig(t)
	tls.NextProtos = []string{"swytch-cluster"}
	listener, err := quic.ListenAddr("127.0.0.1:0", tls, clusterQUICConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	dial := func() (*quic.Conn, *quic.Conn) {
		t.Helper()
		client, err := quic.DialAddr(ctx, listener.Addr().String(), tls, clusterQUICConfig())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.CloseWithError(0, "") })
		server, err := listener.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return client, server
	}
	client, server := dial()
	pm := &PeerManager{versions: make(map[NodeId]string)}
	tx := NewQUICNotifyTransport(1, nil, func(NodeId) *quic.Conn { return client }, nil)
	tx.supportsNotifyStreams = pm.supportsNotifyStreams
	defer tx.Stop()
	send := func(packet []byte) {
		t.Helper()
		if _, err := tx.Send(2, packet); err != nil {
			t.Fatal(err)
		}
	}
	accept := func(flag byte) *quic.ReceiveStream {
		t.Helper()
		s, err := server.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		deadline, _ := ctx.Deadline()
		_ = s.SetReadDeadline(deadline)
		var header [9]byte
		if _, err := io.ReadFull(s, header[:]); err != nil {
			t.Fatal(err)
		}
		if binary.LittleEndian.Uint64(header[:8]) != 1 || header[8] != flag {
			t.Fatalf("unexpected stream header %x, want flag %d", header, flag)
		}
		return s
	}
	request := []byte{PacketTypeNotify, 1}
	for _, version := range []string{"", "1.7.9", "1.8.0-rc.1", "invalid"} {
		pm.HandleNodeVersion(2, version)
		send(request)
		got, err := io.ReadAll(accept(wireRaw))
		if err != nil || !bytes.Equal(got, request) {
			t.Fatalf("legacy %q: %x, %v", version, got, err)
		}
	}
	pm.HandleNodeVersion(2, "1.8.0")
	send(request)
	s := accept(wireNotifyStream)
	read := func(s *quic.ReceiveStream, want []byte) {
		t.Helper()
		got, err := readReplicationFrame(s)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("frame: got %x, err %v, want %x", got, err, want)
		}
	}
	read(s, request)
	pm.HandleNodeVersion(2, "dev")
	const n = 16
	var wg sync.WaitGroup
	want := make(map[string]bool)
	for i := range n {
		packet := append([]byte{PacketTypeNotify}, bytes.Repeat([]byte{byte(i)}, 1024)...)
		want[string(packet)] = true
		wg.Go(func() {
			if _, err := tx.Send(2, packet); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for range n {
		got, err := readReplicationFrame(s)
		if err != nil || !want[string(got)] {
			t.Fatalf("invalid concurrent frame, length %d, err %v", len(got), err)
		}
		delete(want, string(got))
	}
	reply := []byte{PacketTypeNotifyACK, 2}
	send(reply)
	replies := accept(wireNotifyStream)
	read(replies, reply)
	send(reply)
	read(replies, reply)

	s.CancelRead(1)
	pair, _ := tx.streams.Load(client)
	select {
	case <-pair.requests.stream.Context().Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	send(request)
	read(accept(wireNotifyStream), request)
	send(reply)
	read(replies, reply)

	_ = client.CloseWithError(0, "reconnect")
	client, server = dial()
	send(request)
	read(accept(wireNotifyStream), request)
}

type restartNotifyHandler struct {
	recordingHandler

	oldGate chan struct{}
}

func (h *restartNotifyHandler) HandleOffsetNotify(notify *pb.OffsetNotify) ([]*pb.NackNotify, error) {
	h.count.Add(1)

	if string(notify.GetKey()) == "old" {
		<-h.oldGate
	}

	return nil, nil
}

func TestDispatchNotifyRequestAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldID, newID := pb.NewNodeID(), pb.NewNodeID()
		if oldID == newID {
			t.Fatal("restart reused a node incarnation")
		}

		handler := &restartNotifyHandler{oldGate: make(chan struct{})}
		defer close(handler.oldGate)

		receiver := NewReplicator(1, "local", NewPeerHealthTable(ClockConfig{}), nil, handler, time.Second)
		transport := NewQUICNotifyTransport(1, &PeerManager{replicator: receiver}, nil, nil)
		old := NewReplicator(oldID, "local", NewPeerHealthTable(ClockConfig{}), nil, nil, time.Second)

		restarted := NewReplicator(newID, "local", NewPeerHealthTable(ClockConfig{}), nil, nil, time.Second)
		defer restarted.Stop()

		receiver.transport = notificationTransportFunc(func(peer NodeId, packet []byte) (int, error) {
			from, request, status, credits, err := parseNotifyACKPacket(packet)
			if err != nil {
				return 0, err
			}

			if peer == newID {
				restarted.HandleNotifyACK(from, request, status, credits)
			} else {
				old.HandleNotifyACK(from, request, status, credits)
			}

			return len(packet), nil
		})

		var oldPacket, newPacket []byte

		old.transport = notificationTransportFunc(func(_ NodeId, packet []byte) (int, error) {
			oldPacket = packet
			transport.dispatchPlaintext(oldID, packet)

			return len(packet), nil
		})
		oldDone := make(chan error, 1)

		go func() {
			_, err := old.ReplicateTo(&pb.OffsetNotify{Key: []byte("old")}, nil, 1)
			oldDone <- err
		}()

		synctest.Wait()

		// A replacement connection still delivers the same sender incarnation
		// and request header. Its retries must not start another old handler.
		old.transport = notificationTransportFunc(func(_ NodeId, packet []byte) (int, error) {
			transport.dispatchPlaintext(oldID, packet)

			return len(packet), nil
		})
		for range 4 {
			_, _ = old.transport.Send(1, oldPacket)
		}

		synctest.Wait()

		if handler.count.Load() != 1 {
			t.Fatal("reconnect admitted duplicate active requests")
		}

		old.Stop()

		if err := <-oldDone; !errors.Is(err, ErrReplicationTimeout) {
			t.Fatalf("old sender shutdown: %v", err)
		}

		// The new sender's counter restarts at 1 while the old remote handler
		// is still blocked. Only its NodeID distinguishes this new request.
		restarted.transport = notificationTransportFunc(func(_ NodeId, packet []byte) (int, error) {
			newPacket = packet
			transport.dispatchPlaintext(newID, packet)

			return len(packet), nil
		})
		newDone := make(chan error, 1)

		go func() {
			_, err := restarted.ReplicateTo(&pb.OffsetNotify{Key: []byte("new")}, nil, 1)
			newDone <- err
		}()

		synctest.Wait()

		select {
		case err := <-newDone:
			if err != nil {
				t.Errorf("restarted sender did not receive its ACK: %v", err)
			}
		default:
			t.Error("new request was shed behind the previous incarnation")
		}

		oldRequest, _, oldErr := parseNotifyPacket(oldPacket)

		newRequest, _, newErr := parseNotifyPacket(newPacket)
		if oldErr != nil || newErr != nil || oldRequest != 1 || newRequest != oldRequest {
			t.Fatalf("test did not reuse the request ID: old=%d new=%d errors=%v,%v", oldRequest, newRequest, oldErr, newErr)
		}

		if handler.count.Load() != 2 || transport.activeNotifies.Size() != 1 {
			t.Fatalf("handlers=%d active=%d; only the old handler should remain blocked", handler.count.Load(), transport.activeNotifies.Size())
		}
	})
}

// TestDispatchPlaintextEmptyPayload guards the remote-input path: a zstd
// frame can decompress to zero bytes, which must not panic the dispatcher.
func TestDispatchPlaintextEmptyPayload(t *testing.T) {
	transport := NewQUICNotifyTransport(1, nil, func(NodeId) *quic.Conn { return nil }, nil)

	transport.dispatchPlaintext(2, nil)
	transport.dispatchPlaintext(2, []byte{})
}

type gatedNotifyHandler struct {
	recordingHandler

	gate  chan struct{}
	nacks []*pb.NackNotify
}

func (h *gatedNotifyHandler) HandleOffsetNotify(_ *pb.OffsetNotify) ([]*pb.NackNotify, error) {
	h.count.Add(1)
	<-h.gate

	return h.nacks, nil
}

func TestDispatchNotifyShedsActiveRetries(t *testing.T) {
	for _, nack := range []bool{false, true} {
		name := "ACK"
		if nack {
			name = "NACK"
		}

		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				handler := &gatedNotifyHandler{gate: make(chan struct{})}
				want := MarshalNotifyACKPacket(1, 42, 0, 0)

				if nack {
					handler.nacks = []*pb.NackNotify{{Key: []byte("key"), NotSubscribed: true}}
					want = MarshalNotifyNACKPacket(1, 42, handler.nacks, 0)
				}

				responseGate := make(chan struct{})

				var responses atomic.Int32

				r := NewReplicator(1, "local", NewPeerHealthTable(ClockConfig{}), nil, handler, time.Second)
				r.transport = notificationTransportFunc(func(peer NodeId, packet []byte) (int, error) {
					responses.Add(1)

					if peer != 2 || !bytes.Equal(packet, want) {
						t.Error("original ACK/NACK response changed")
					}

					<-responseGate

					return 0, ErrPeerUnavailable // A later retry must be admitted after a lost response.
				})
				transport := NewQUICNotifyTransport(1, &PeerManager{replicator: r}, nil, nil)

				packet, err := MarshalNotifyPacket(42, &pb.OffsetNotify{Key: []byte("key")})
				if err != nil {
					t.Fatal(err)
				}

				dispatchRetries := func() {
					var wg sync.WaitGroup
					for range 32 {
						wg.Go(func() { transport.dispatchPlaintext(2, packet) })
					}

					wg.Wait()
					synctest.Wait()
				}
				dispatchRetries()

				if got := handler.count.Load(); got != 1 {
					t.Errorf("active handler invocations = %d, want 1", got)
				}

				if got := responses.Load(); got != 0 {
					t.Errorf("premature responses = %d, want 0", got)
				}

				close(handler.gate)
				synctest.Wait()
				dispatchRetries()

				if handler.count.Load() != 1 || responses.Load() != 1 {
					t.Errorf("response in flight: handlers=%d responses=%d, want 1 each", handler.count.Load(), responses.Load())
				}

				close(responseGate)
				synctest.Wait()
				transport.dispatchPlaintext(2, packet)
				synctest.Wait()

				if handler.count.Load() != 2 || responses.Load() != 2 {
					t.Errorf("retry after completion: handlers=%d responses=%d, want 2 each", handler.count.Load(), responses.Load())
				}
			})
		})
	}
}

func TestDispatchNotifyIndependentRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := &gatedNotifyHandler{gate: make(chan struct{})}
		r := NewReplicator(1, "local", NewPeerHealthTable(ClockConfig{}), nil, handler, time.Second)
		r.transport = notificationTransportFunc(func(_ NodeId, packet []byte) (int, error) { return len(packet), nil })
		transport := NewQUICNotifyTransport(1, &PeerManager{replicator: r}, nil, nil)
		// Requests are scoped to peers; zero identifies distinct one-way notifications.
		requests := [][2]uint64{{2, 42}, {3, 42}, {2, 43}, {2, 0}, {2, 0}}
		for _, request := range requests {
			packet, err := MarshalNotifyPacket(request[1], &pb.OffsetNotify{Key: []byte("key")})
			if err != nil {
				t.Fatal(err)
			}

			transport.dispatchPlaintext(NodeId(request[0]), packet)
		}

		synctest.Wait()

		if got := handler.count.Load(); got != int32(len(requests)) {
			t.Errorf("independent handlers = %d, want %d", got, len(requests))
		}

		close(handler.gate)
	})
}
