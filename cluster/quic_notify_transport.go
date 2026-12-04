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
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/quic-go/quic-go"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"google.golang.org/protobuf/proto"
)

// compressThreshold is the smallest payload worth zstd-compressing. Below this,
// framing overhead outweighs any savings (heartbeats and ACKs are tiny), so
// they ship raw.
const compressThreshold = 512

// Stream formats, written as the byte following the 8-byte sender header.
const (
	wireRaw          byte = 0
	wireZstd         byte = 1
	wireNotifyStream byte = 3 // 2 is wireTransaction
)

// QUICNotifyTransport sends notifications and replies on separate reusable
// streams when the peer supports framing. Other packets use one stream each.
type QUICNotifyTransport struct {
	nodeID  NodeId
	handler PacketHandler

	// Active notifications, keyed by sender and request ID. Retries are shed
	// until the original handler finishes its ACK/NACK send attempt.
	// The sender NodeID is its startup incarnation, not its address: restarts
	// get a new NodeID, while reconnects preserve it and the request ID.
	activeNotifies *xsync.Map[[2]uint64, struct{}]

	// connFunc returns the QUIC connection for a given peer.
	// Set by PeerManager to look up PeerConn connections.
	connFunc              func(peerID NodeId) *quic.Conn
	supportsNotifyStreams func(NodeId) bool
	streams               *xsync.Map[*quic.Conn, *notifyStreams]

	// onPeerIdentified, when non-nil, is invoked the first time we
	// receive a uni-stream on an accepted connection — the 8-byte
	// sender header tells us the peer's real NodeID, and the owning
	// PeerManager uses it to register the connection as an inbound
	// return path for ACK/NACK traffic. Nil is legal (used by tests
	// that don't exercise the accept side).
	onPeerIdentified func(peerID NodeId, conn *quic.Conn)

	stopCh chan struct{}
}

// NewQUICNotifyTransport creates a new QUIC notification transport.
// onPeerIdentified may be nil when the caller doesn't need inbound
// connection tracking (e.g. unit tests).
func NewQUICNotifyTransport(
	nodeID NodeId,
	handler PacketHandler,
	connFunc func(peerID NodeId) *quic.Conn,
	onPeerIdentified func(peerID NodeId, conn *quic.Conn),
) *QUICNotifyTransport {
	return &QUICNotifyTransport{
		nodeID:           nodeID,
		handler:          handler,
		activeNotifies:   xsync.NewMap[[2]uint64, struct{}](),
		connFunc:         connFunc,
		streams:          xsync.NewMap[*quic.Conn, *notifyStreams](),
		onPeerIdentified: onPeerIdentified,
		stopCh:           make(chan struct{}),
	}
}

// Start is a no-op for the QUIC transport (connections are managed by PeerConn).
func (t *QUICNotifyTransport) Start() {}

// Stop shuts down the transport.
func (t *QUICNotifyTransport) Stop() {
	close(t.stopCh)
	t.streams.Range(func(_ *quic.Conn, pair *notifyStreams) bool {
		pair.requests.close()
		pair.replies.close()
		return true
	})
}

type notifyStreams struct {
	requests, replies notifyStream
}

type notifyStream struct {
	mu     sync.Mutex // holds one complete frame together on the wire
	stream *quic.SendStream
	writer *bufio.Writer
}

func (s *notifyStream) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stream != nil {
		_ = s.stream.Close()
		s.stream = nil
	}
}

func isNotifyFrame(packet []byte) bool {
	return len(packet) > 0 && (packet[0] == PacketTypeNotify || packet[0] == PacketTypeNotifyACK)
}

func (t *QUICNotifyTransport) sendNotifyFrame(conn *quic.Conn, packet []byte) (int, error) {
	pair, loaded := t.streams.Load(conn)
	if !loaded {
		pair, loaded = t.streams.LoadOrStore(conn, new(notifyStreams))
		if !loaded {
			context.AfterFunc(conn.Context(), func() { t.streams.Delete(conn) })
		}
	}
	s := &pair.requests
	if packet[0] == PacketTypeNotifyACK {
		s = &pair.replies
	}
	header, body := replicationFrame(packet)

	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-t.stopCh:
		return 0, ErrPeerUnavailable
	default:
	}

	var prefix []byte
	deadline := time.Now().Add(30 * time.Second)
	if s.stream == nil || s.stream.Context().Err() != nil {
		ctx, cancel := context.WithDeadline(conn.Context(), deadline)
		stream, err := conn.OpenUniStreamSync(ctx)
		cancel()
		if err != nil {
			return 0, err
		}
		s.stream = stream
		s.writer = bufio.NewWriter(stream)
		var prologue [9]byte
		binary.LittleEndian.PutUint64(prologue[:8], uint64(t.nodeID))
		prologue[8] = wireNotifyStream
		prefix = prologue[:]
		RecordQUICStreamOpened()
	}
	_ = s.stream.SetWriteDeadline(deadline)
	// bufio.Writer retains the first error through Flush.
	_, _ = s.writer.Write(prefix)
	_, _ = s.writer.Write(header[:])
	_, _ = s.writer.Write(body)
	if err := s.writer.Flush(); err != nil {
		s.stream.CancelWrite(1)
		s.stream = nil
		return 0, err
	}
	return len(prefix) + len(header) + len(body), nil
}

// Send returns the number of application wire bytes written.
func (t *QUICNotifyTransport) Send(peerID NodeId, plaintext []byte) (wireSize int, err error) {
	conn := t.connFunc(peerID)
	if conn == nil {
		return 0, ErrPeerUnavailable
	}

	if len(plaintext) <= maxFrameSize && isNotifyFrame(plaintext) && t.supportsNotifyStreams != nil && t.supportsNotifyStreams(peerID) {
		return t.sendNotifyFrame(conn, plaintext)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := conn.OpenUniStreamSync(ctx)
	if err != nil {
		return 0, err
	}

	// [8:senderNodeID LE][1:compressionFlag] so the receiver can identify us
	// and know whether the body is compressed.
	body := plaintext

	var header [9]byte
	binary.LittleEndian.PutUint64(header[:8], uint64(t.nodeID))
	header[8] = wireRaw

	if len(plaintext) >= compressThreshold {
		if compressed := effects.Compress(plaintext); len(compressed) < len(plaintext) {
			header[8] = wireZstd
			body = compressed
		}
	}

	if _, err := stream.Write(header[:]); err != nil {
		stream.CancelWrite(1)

		return 0, err
	}

	if _, err := stream.Write(body); err != nil {
		stream.CancelWrite(1)

		return 0, err
	}

	if err := stream.Close(); err != nil { // sends FIN
		return 0, err
	}

	RecordQUICStreamOpened()

	return len(body) + len(header), nil
}

// SendDirect sends a control packet (heartbeat, ACK) via a QUIC uni-stream.
func (t *QUICNotifyTransport) SendDirect(peerID NodeId, plaintext []byte) error {
	_, err := t.Send(peerID, plaintext)

	return err
}

// AcceptUniStreams accepts incoming unidirectional streams on a QUIC connection
// and dispatches them. Called from the accept loop for each accepted connection.
// Goroutine lifetime is tied to the connection, not the transport — it exits
// when the connection closes (conn.Context() cancelled).
func (t *QUICNotifyTransport) AcceptUniStreams(conn *quic.Conn) {
	for {
		stream, err := conn.AcceptUniStream(conn.Context())
		if err != nil {
			return // connection closed
		}

		go t.handleInboundUniStream(conn, stream)
	}
}

// handleInboundUniStream selects the body format from the stream prologue.
func (t *QUICNotifyTransport) handleInboundUniStream(conn *quic.Conn, stream *quic.ReceiveStream) {
	defer stream.CancelRead(0)
	// Read sender nodeID prefix
	var header [8]byte
	if _, err := io.ReadFull(stream, header[:]); err != nil {
		slog.Debug("failed to read uni-stream sender header", "error", err)
		RecordQUICStreamError()

		return
	}

	peerID := NodeId(binary.LittleEndian.Uint64(header[:]))

	// Now that we know the peer's real NodeID, register the inbound
	// connection so outbound ACK/NACK traffic addressed to peerID can
	// route back through it. The callback is a no-op for conns we've
	// already registered.
	if t.onPeerIdentified != nil {
		t.onPeerIdentified(peerID, conn)
	}

	var flag [1]byte
	if _, err := io.ReadFull(stream, flag[:]); err != nil {
		return
	}

	if flag[0] == wireTransaction {
		t.handleTransactionStream(peerID, stream)

		return
	}
	if flag[0] == wireNotifyStream {
		reader := bufio.NewReader(stream)
		for {
			packet, err := readReplicationFrame(reader)
			if err != nil || !isNotifyFrame(packet) {
				if err != io.EOF && conn.Context().Err() == nil {
					RecordQUICStreamError()
				}
				return
			}
			t.dispatchPlaintext(peerID, packet)
		}
	}
	// Read body (compressed body limited to maxFrameSize
	// to prevent abuse; the decoder bounds the decompressed size).
	data, err := io.ReadAll(io.LimitReader(stream, maxFrameSize))
	if err != nil || len(data) < 1 {
		if err != nil {
			slog.Debug("failed to read uni-stream data", "peer", peerID, "error", err)
			RecordQUICStreamError()
		}

		return
	}

	body := data
	if flag[0] == wireZstd {
		body, err = effects.Decompress(body)
		if err != nil {
			slog.Debug("failed to decompress uni-stream data", "peer", peerID, "error", err)
			RecordQUICStreamError()

			return
		}
	}

	t.dispatchPlaintext(peerID, body)
}

// dispatchPlaintext routes decrypted plaintext to the appropriate handler.
func (t *QUICNotifyTransport) dispatchPlaintext(peerID NodeId, plaintext []byte) {
	// Reachable remotely: a zstd frame can decompress to zero bytes.
	if len(plaintext) == 0 {
		slog.Debug("empty uni-stream payload", "peer", peerID)

		return
	}

	switch plaintext[0] {
	case PacketTypeClockTick:
		tick, err := ParseClockTick(plaintext)
		if err != nil {
			slog.Debug("malformed clock tick", "peer", peerID, "error", err)

			return
		}

		if tick.NodeID != peerID {
			slog.Warn("clock tick payload nodeID mismatch", "payload", tick.NodeID, "sender", peerID)

			return
		}

		if t.handler != nil {
			t.handler.HandleClockTick(peerID, tick)
		}

	case PacketTypeNotify:
		requestID, notify, err := parseNotifyPacket(plaintext)
		if err != nil {
			slog.Debug("invalid notify packet", "peer", peerID, "error", err)

			return
		}

		if t.handler != nil {
			// One-way notifications all use zero; they are distinct messages.
			if requestID == 0 {
				go t.handler.HandleNotify(peerID, requestID, notify)

				return
			}

			key := [2]uint64{uint64(peerID), requestID}
			if _, loaded := t.activeNotifies.LoadOrStore(key, struct{}{}); loaded {
				return
			}

			go func() {
				// Keep no completed response cache: a retry after a lost ACK/NACK
				// must be able to execute again.
				defer t.activeNotifies.Delete(key)

				t.handler.HandleNotify(peerID, requestID, notify)
			}()
		}

	case PacketTypeNotifyACK:
		ackPeerID, requestID, status, credits, err := parseNotifyACKPacket(plaintext)
		if err != nil {
			slog.Debug("invalid notify ACK packet", "peer", peerID, "error", err)

			return
		}

		if ackPeerID != peerID {
			slog.Warn("notify ACK payload nodeID mismatch", "payload", ackPeerID, "sender", peerID)

			return
		}

		if t.handler != nil {
			if status == 0x01 {
				t.handler.HandleNotifyACKWithData(peerID, requestID, status, credits, plaintext)
			} else {
				t.handler.HandleNotifyACK(peerID, requestID, status, credits)
			}
		}

	case PacketTypeNack:
		nack := &pb.NackNotify{}
		if err := proto.Unmarshal(plaintext[1:], nack); err != nil {
			slog.Debug("invalid nack packet", "peer", peerID, "error", err)

			return
		}

		if t.handler != nil {
			t.handler.HandleNackNotify(peerID, nack)
		}

	case PacketTypeNodeVersion:
		if handler, ok := t.handler.(interface{ HandleNodeVersion(NodeId, string) }); ok {
			// Version strings are tiny. Invalid or absent values are unknown,
			// never permission to enable a newer protocol behavior.
			version := ""
			if len(plaintext) <= 257 {
				version = string(plaintext[1:])
			}

			handler.HandleNodeVersion(peerID, version)
		}

	case PacketTypeKeyFilter:
		version, filter, err := parseKeyFilterPacket(plaintext)
		if err != nil {
			slog.Debug("invalid key filter packet", "peer", peerID, "error", err)

			return
		}

		if t.handler != nil {
			t.handler.HandleKeyFilter(peerID, version, filter)
		}

	default:
		slog.Debug("unknown packet type on QUIC uni-stream", "type", plaintext[0], "peer", peerID)
	}
}
