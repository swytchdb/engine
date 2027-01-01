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
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/quic-go/quic-go"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"google.golang.org/protobuf/proto"
)

// A transaction uses one notification stream and one existing ACK/NACK. Each
// frame keeps the ordinary size limit; no whole-transaction buffer is required.
const wireTransaction byte = 2

func (pm *PeerManager) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, target pb.NodeID) ([]*pb.NackNotify, error) {
	if pm.replicator == nil {
		return nil, ErrNoPeers
	}

	return pm.replicator.replicatePacketWith(AssembleNotifyPacket(0, body), target, func(packet []byte, written func(int, error)) {
		written(0, pm.replicator.transport.SendTransaction(target, packet, records))
	})
}

func (pm *PeerManager) HandleTransactionNotify(peer NodeId, request uint64, notify *pb.OffsetNotify, receive effects.TransactionReceiver) {
	if pm.replicator == nil {
		return
	}

	handler := pm.replicator.handler
	if handler == nil {
		return
	}

	nacks, err := handler.HandleTransaction(notify, receive)
	if err != nil {
		slog.Warn("transaction batch ingestion failed", "peer", peer, "request", request, "error", err)

		return
	}

	pm.replicator.respondToNotify(peer, request, nacks, nil)
}

func (h *EngineEffectHandler) HandleTransaction(notify *pb.OffsetNotify, receive effects.TransactionReceiver) ([]*pb.NackNotify, error) {
	if !h.accept() {
		return nil, errQuiesced
	}
	defer h.ingress.RUnlock()

	if h.engine == nil {
		return nil, fmt.Errorf("transaction receiver unavailable")
	}

	return h.engine.HandleTransaction(notify, receive)
}

func (t *QUICNotifyTransport) SendTransaction(peer NodeId, packet []byte, records []*pb.OffsetNotify) error {
	conn := t.connFunc(peer)
	if conn == nil {
		return ErrPeerUnavailable
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := conn.OpenUniStreamSync(ctx)
	if err != nil {
		return err
	}

	complete := false
	defer func() {
		if !complete {
			stream.CancelWrite(1)
		}
	}()

	if err := stream.SetWriteDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return err
	}

	var header [9]byte
	binary.LittleEndian.PutUint64(header[:8], uint64(t.nodeID))

	header[8] = wireTransaction
	if _, err := stream.Write(header[:]); err != nil {
		return err
	}

	if err := writeTransactionFrame(stream, packet); err != nil {
		return err
	}

	var count [8]byte
	binary.LittleEndian.PutUint64(count[:], uint64(len(records)))

	if _, err := stream.Write(count[:]); err != nil {
		return err
	}

	for _, record := range records {
		data, err := proto.Marshal(&pb.FetchResponse{Ref: record.GetOrigin(), EffectData: record.GetEffectData()})
		if err != nil {
			return err
		}

		if err := writeTransactionFrame(stream, data); err != nil {
			return err
		}
	}

	if err := stream.Close(); err != nil {
		return err
	}

	complete = true

	RecordQUICStreamOpened()

	return nil
}

// Frames are [4:length][1:compression][payload]. Compression and frame buffers
// have a per-record lifetime, rather than one goroutine per record.
func writeTransactionFrame(w io.Writer, data []byte) error {
	if len(data) > maxFrameSize {
		return fmt.Errorf("transaction frame exceeds limit: %d", len(data))
	}

	header, data := replicationFrame(data)
	if _, err := w.Write(header[:]); err != nil {
		return err
	}

	_, err := w.Write(data)

	return err
}

func replicationFrame(data []byte) ([5]byte, []byte) {
	flag := wireRaw

	if len(data) >= compressThreshold {
		if compressed := effects.Compress(data); len(compressed) < len(data) {
			data, flag = compressed, wireZstd
		}
	}

	var header [5]byte
	binary.LittleEndian.PutUint32(header[:4], uint32(len(data)))

	header[4] = flag

	return header, data
}

func readReplicationFrame(r io.Reader) ([]byte, error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}

	var buffers replicationBuffers

	return buffers.readPayload(r, header)
}

// A frame has one wire payload and, for zstd, separate decoded bytes.
// The returned packet is valid until these buffers are reused.
type replicationBuffers struct {
	wire, decoded []byte
}

func (b *replicationBuffers) readPayload(r io.Reader, header [5]byte) ([]byte, error) {
	size := binary.LittleEndian.Uint32(header[:4])
	if size > maxFrameSize {
		return nil, fmt.Errorf("replication frame exceeds limit: %d", size)
	}

	if cap(b.wire) < int(size) {
		b.wire = make([]byte, size)
	}

	b.wire = b.wire[:size]
	if _, err := io.ReadFull(r, b.wire); err != nil {
		return nil, err
	}

	switch header[4] {
	case wireZstd:
		var err error

		b.decoded, err = effects.DecompressInto(b.decoded, b.wire)
		if err != nil {
			return nil, err
		}

		if len(b.decoded) > maxFrameSize {
			return nil, fmt.Errorf("decoded replication frame exceeds limit: %d", len(b.decoded))
		}

		return b.decoded, nil
	case wireRaw:
		return b.wire, nil
	default:
		return nil, fmt.Errorf("invalid replication frame compression")
	}
}

func receiveTransactionRecords(r io.Reader, accept func(*pb.FetchResponse) error) error {
	var count [8]byte
	if _, err := io.ReadFull(r, count[:]); err != nil {
		return err
	}

	for remaining := binary.LittleEndian.Uint64(count[:]); remaining > 0; remaining-- {
		data, err := readReplicationFrame(r)
		if err != nil {
			return err
		}

		record := &pb.FetchResponse{}
		if err := proto.Unmarshal(data, record); err != nil {
			return err
		}

		if err := accept(record); err != nil {
			return err
		}
	}
	// A clean FIN is part of complete delivery. Reset, truncation, or trailing
	// records must not allow the bind to be processed.
	var extra [1]byte
	if n, err := r.Read(extra[:]); n != 0 || err != io.EOF {
		return fmt.Errorf("transaction stream did not end cleanly: %v", err)
	}

	return nil
}

func (t *QUICNotifyTransport) handleTransactionStream(peer NodeId, stream *quic.ReceiveStream) {
	if err := stream.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return
	}

	packet, err := readReplicationFrame(stream)
	if err != nil || len(packet) == 0 || packet[0] != PacketTypeNotify {
		return
	}

	request, notify, err := parseNotifyPacket(packet)
	if err != nil || request == 0 {
		return
	}

	if t.handler == nil {
		return
	}

	key := [2]uint64{uint64(peer), request}
	if _, loaded := t.activeNotifies.LoadOrStore(key, struct{}{}); loaded {
		return
	}
	defer t.activeNotifies.Delete(key)

	t.handler.HandleTransactionNotify(peer, request, notify, func(accept func(*pb.FetchResponse) error) error {
		return receiveTransactionRecords(stream, accept)
	})
}
