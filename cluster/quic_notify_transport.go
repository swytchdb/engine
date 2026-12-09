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
	// until the writer finishes the original ACK/NACK send attempt.
	// The sender NodeID is its startup incarnation, not its address: restarts
	// get a new NodeID, while reconnects preserve it and the request ID.
	activeNotifies *xsync.Map[[2]uint64, struct{}]

	// connFunc returns the QUIC connection for a given peer.
	// Set by PeerManager to look up PeerConn connections.
	connFunc              func(peerID NodeId) *quic.Conn
	supportsNotifyStreams func(NodeId) bool
	streams               *xsync.Map[*quic.Conn, *notifyStreams]
	maxNotifyHandlers     int // per incoming framed stream

	// onPeerIdentified, when non-nil, is invoked the first time we
	// receive a uni-stream on an accepted connection — the 8-byte
	// sender header tells us the peer's real NodeID, and the owning
	// PeerManager uses it to register the connection as an inbound
	// return path for ACK/NACK traffic. Nil is legal (used by tests
	// that don't exercise the accept side).
	onPeerIdentified func(peerID NodeId, conn *quic.Conn)

	ctx  context.Context
	stop context.CancelFunc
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
	ctx, stop := context.WithCancel(context.Background())

	return &QUICNotifyTransport{
		nodeID:            nodeID,
		handler:           handler,
		activeNotifies:    xsync.NewMap[[2]uint64, struct{}](),
		connFunc:          connFunc,
		streams:           xsync.NewMap[*quic.Conn, *notifyStreams](),
		maxNotifyHandlers: 512,
		onPeerIdentified:  onPeerIdentified,
		ctx:               ctx,
		stop:              stop,
	}
}

// Start is a no-op for the QUIC transport (connections are managed by PeerConn).
func (t *QUICNotifyTransport) Start() {}

// Stop shuts down the transport.
func (t *QUICNotifyTransport) Stop() {
	t.stop()
}

// Maximum queued frames and flush batch size per outgoing stream.
const notifyWindow = 64

type notifyStreams struct {
	requests, replies notifyStream
}

type notifyStream struct {
	queue chan notifyFrame
	done  chan struct{}
	// Only the writer goroutine accesses stream and writer.
	stream    *quic.SendStream
	writer    *bufio.Writer
	stopWrite func() bool
}

type notifyFrame struct {
	header  [5]byte
	body    []byte
	written func(int, error)
}

type notifyWriteResult struct {
	size int
	err  error
}

func isNotifyFrame(packet []byte) bool {
	return len(packet) > 0 && (packet[0] == PacketTypeNotify || packet[0] == PacketTypeNotifyACK)
}

// enqueueNotify takes ownership of an immutable replication packet. The writer
// reports the write attempt exactly once, including shutdown before a flush.
func (t *QUICNotifyTransport) enqueueNotify(peer NodeId, packet []byte, written func(int, error)) {
	conn := t.connFunc(peer)
	if conn == nil {
		written(0, ErrPeerUnavailable)

		return
	}

	if !t.useNotifyStream(peer, packet) {
		n, err := t.sendLegacy(conn, packet)
		written(n, err)

		return
	}

	t.enqueueFrame(conn, packet, written)
}

func (t *QUICNotifyTransport) useNotifyStream(peer NodeId, packet []byte) bool {
	return len(packet) <= maxFrameSize && isNotifyFrame(packet) && t.supportsNotifyStreams != nil && t.supportsNotifyStreams(peer)
}

func (t *QUICNotifyTransport) enqueueFrame(conn *quic.Conn, packet []byte, written func(int, error)) {
	pair, loaded := t.streams.Load(conn)
	if !loaded {
		newLane := func() notifyStream {
			return notifyStream{queue: make(chan notifyFrame, notifyWindow), done: make(chan struct{})}
		}

		pair, loaded = t.streams.LoadOrStore(conn, &notifyStreams{requests: newLane(), replies: newLane()})
		if !loaded {
			context.AfterFunc(conn.Context(), func() { t.streams.Delete(conn) })
			go t.writeNotifyStream(conn, &pair.requests)
			go t.writeNotifyStream(conn, &pair.replies)
		}
	}

	s := &pair.requests
	if packet[0] == PacketTypeNotifyACK {
		s = &pair.replies
	}

	header, body := replicationFrame(packet)

	frame := notifyFrame{header, body, written}
	select {
	case <-s.done:
		written(0, ErrPeerUnavailable)

		return
	case s.queue <- frame:
	}
	// If admission raced writer exit, either its final drain or this drain
	// owns the queued frame. Receiving transfers sole ownership.
	select {
	case <-s.done:
		s.failQueued()
	default:
	}
}

func (s *notifyStream) failQueued() {
	for {
		select {
		case frame := <-s.queue:
			frame.written(0, ErrPeerUnavailable)
		default:
			return
		}
	}
}

func (t *QUICNotifyTransport) writeNotifyStream(conn *quic.Conn, s *notifyStream) {
	defer s.failQueued()
	defer close(s.done)
	defer func() {
		if s.stopWrite != nil {
			s.stopWrite()
		}

		if s.stream != nil {
			_ = s.stream.Close()
		}
	}()

	var batch [notifyWindow]notifyFrame

	for t.ctx.Err() == nil && conn.Context().Err() == nil {
		select {
		case <-t.ctx.Done():
			return
		case <-conn.Context().Done():
			return
		case batch[0] = <-s.queue:
		}
		// Drain only ready frames. An isolated request flushes immediately.
		n := 1 + min(len(s.queue), len(batch)-1)
		for i := 1; i < n; i++ {
			batch[i] = <-s.queue
		}

		prefix, err := t.flushNotifyBatch(conn, s, batch[:n])
		for _, frame := range batch[:n] {
			size := 0
			if err == nil {
				size = prefix + len(frame.header) + len(frame.body)
			}

			frame.written(size, err)

			prefix = 0
		}

		clear(batch[:n])
	}
}

func (t *QUICNotifyTransport) flushNotifyBatch(conn *quic.Conn, s *notifyStream, batch []notifyFrame) (int, error) {
	prefix := 0
	deadline := time.Now().Add(30 * time.Second)

	if s.stream == nil || s.stream.Context().Err() != nil {
		if s.stopWrite != nil {
			s.stopWrite()
		}

		ctx, cancel := context.WithDeadline(t.ctx, deadline)
		stream, err := conn.OpenUniStreamSync(ctx)

		cancel()

		if err != nil {
			return 0, err
		}

		s.stream = stream
		s.stopWrite = context.AfterFunc(t.ctx, func() { _ = stream.SetWriteDeadline(time.Now()) })
		s.writer = bufio.NewWriter(stream)

		var prologue [9]byte
		binary.LittleEndian.PutUint64(prologue[:8], uint64(t.nodeID))
		prologue[8] = wireNotifyStream
		_, _ = s.writer.Write(prologue[:])
		prefix = len(prologue)

		RecordQUICStreamOpened()
	}

	_ = s.stream.SetWriteDeadline(deadline)

	if t.ctx.Err() != nil {
		return 0, ErrPeerUnavailable
	}
	// bufio.Writer retains the first error through Flush.
	for i := range batch {
		frame := &batch[i]
		_, _ = s.writer.Write(frame.header[:])
		_, _ = s.writer.Write(frame.body)
	}

	if err := s.writer.Flush(); err != nil {
		s.stream.CancelWrite(1)
		s.stream = nil

		return 0, err
	}

	return prefix, nil
}

// Send returns the number of application wire bytes written.
func (t *QUICNotifyTransport) Send(peerID NodeId, plaintext []byte) (wireSize int, err error) {
	conn := t.connFunc(peerID)
	if conn == nil {
		return 0, ErrPeerUnavailable
	}

	if t.useNotifyStream(peerID, plaintext) {
		result := make(chan notifyWriteResult, 1)

		t.enqueueFrame(conn, plaintext, func(n int, err error) { result <- notifyWriteResult{n, err} })

		r := <-result

		return r.size, r.err
	}

	return t.sendLegacy(conn, plaintext)
}

func (t *QUICNotifyTransport) sendLegacy(conn *quic.Conn, plaintext []byte) (int, error) {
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
		slots := make(chan struct{}, t.maxNotifyHandlers)

		for {
			packet, err := readReplicationFrame(reader)
			if err != nil || !isNotifyFrame(packet) {
				if err != io.EOF && conn.Context().Err() == nil {
					RecordQUICStreamError()
				}

				return
			}

			t.dispatchPacket(conn.Context(), peerID, packet, slots)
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
	// A legacy packet already has its own stream goroutine.
	t.dispatchPacket(t.ctx, peerID, plaintext, nil)
}

func (t *QUICNotifyTransport) dispatchPacket(ctx context.Context, peerID NodeId, plaintext []byte, slots chan struct{}) {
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
			key := [2]uint64{uint64(peerID), requestID}
			if requestID != 0 {
				if _, loaded := t.activeNotifies.LoadOrStore(key, struct{}{}); loaded {
					return
				}
			}

			handle := func() {
				var done func()
				if requestID != 0 {
					done = func() { t.activeNotifies.Delete(key) }
				}

				if h, ok := t.handler.(interface {
					handleNotify(NodeId, uint64, *pb.OffsetNotify, func())
				}); ok {
					h.handleNotify(peerID, requestID, notify, done)

					return
				}

				t.handler.HandleNotify(peerID, requestID, notify)

				if done != nil {
					done()
				}
			}
			if slots == nil {
				handle()

				return
			}

			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				t.activeNotifies.Delete(key)

				return
			case <-t.ctx.Done():
				t.activeNotifies.Delete(key)

				return
			}

			go func() {
				defer func() { <-slots }()

				handle()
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

	case PacketTypeBloomFilter:
		version, filter, err := parseKeyFilterPacket(plaintext)
		if err != nil {
			slog.Debug("invalid bloom filter packet", "peer", peerID, "error", err)

			return
		}

		if handler, ok := t.handler.(interface {
			HandleBloomFilter(NodeId, uint64, []byte)
		}); ok {
			handler.HandleBloomFilter(peerID, version, filter)
		}

	default:
		slog.Debug("unknown packet type on QUIC uni-stream", "type", plaintext[0], "peer", peerID)
	}
}
