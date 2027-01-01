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
	"errors"
	"io"
	"log/slog"

	"github.com/quic-go/quic-go"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// handleStream dispatches an incoming QUIC bidirectional stream based on its type prefix.
func handleStream(peer NodeId, stream *quic.Stream, logReader LogReader, handler EffectHandler) {
	defer func() {
		if err := stream.Close(); err != nil {
			slog.Debug("failed to close QUIC stream", "error", err)
		}
	}()

	// Read 1-byte stream type
	var typeBuf [1]byte
	if _, err := io.ReadFull(stream, typeBuf[:]); err != nil {
		slog.Debug("failed to read stream type", "error", err)

		return
	}

	switch typeBuf[0] {
	case streamTypeFetch:
		handleFetchStream(peer, stream, logReader, handler)
	case streamTypeAncestry:
		handleAncestryStream(peer, stream, logReader, handler)
	default:
		slog.Warn("unknown stream type", "type", typeBuf[0])
	}
}

// handleFetchStream reads a FetchRequest, serves the effect data, and writes
// the FetchResponse back on the same stream.
func handleFetchStream(peer NodeId, stream *quic.Stream, logReader LogReader, handler EffectHandler) {
	req := &pb.FetchRequest{}
	if err := readMessage(stream, req); err != nil {
		slog.Debug("failed to read fetch request", "error", err)

		return
	}

	if logReader == nil || len(filterSubscribers(handler, string(req.GetKey()), []NodeId{peer})) == 0 {
		resp := &pb.FetchResponse{}
		if err := writeMessage(stream, resp); err != nil {
			slog.Debug("failed to write empty fetch response", "error", err)
		}

		return
	}

	data, err := logReader.ReadEffectForKey(string(req.GetKey()), req.GetRef())
	// An empty response proves absence. A failed disk read cannot.
	if err != nil && !errors.Is(err, effects.ErrEffectNotFound) {
		slog.Warn("could not serve effect", "offset", req.GetRef(), "error", err)

		return
	}

	if err != nil {
		slog.Debug("effect not found for fetch",
			"offset", req.GetRef(),
			"error", err,
		)
		// Write empty response to signal not found
		resp := &pb.FetchResponse{
			Ref: req.GetRef(),
		}
		if err := writeMessage(stream, resp); err != nil {
			slog.Debug("failed to write not-found fetch response", "error", err)
		}

		return
	}

	RecordFetchServed()

	resp := &pb.FetchResponse{
		Ref:        req.GetRef(),
		EffectData: data,
	}
	if err := writeMessage(stream, resp); err != nil {
		slog.Debug("failed to write fetch response",
			"offset", req.GetRef(),
			"error", err,
		)
	}
}

// acceptStreams accepts incoming QUIC bidirectional streams on a connection and dispatches them.
func (pm *PeerManager) acceptStreams(conn *quic.Conn, peer NodeId) {
	for {
		stream, err := conn.AcceptStream(conn.Context())
		if err != nil {
			return // connection closed
		}

		// For accepted connections the first heartbeat identifies the peer.
		if peer == 0 {
			pm.inboundMu.RLock()

			for id, inbound := range pm.inboundConns {
				if inbound == conn {
					peer = id

					break
				}
			}

			pm.inboundMu.RUnlock()
		}
		go handleStream(peer, stream, pm.logReader, pm.handler)
	}
}

// errFetchNotFound is returned when a fetch response contains no effect data.
var errFetchNotFound = effects.ErrEffectNotFound
