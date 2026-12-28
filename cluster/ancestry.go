package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/quic-go/quic-go"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

const streamTypeAncestry byte = 0x05

// Keep requests small even when a provider supplied a large graph.
const maxAcquiredTips = 64

type ancestryReader interface {
	ReadAncestry(string, effects.Tip, func(*pb.AncestryResponse) error) error
}

// ReadAncestry streams resident ancestry through its missing boundaries. No
// network loads or frontier publication happen on the serving node. QUIC
// backpressure bounds buffered bytes; each frame retains the normal size limit.
func (r *EngineLogReader) ReadAncestry(key string, root effects.Tip, send func(*pb.AncestryResponse) error) error {
	return r.readFrontier(key, []effects.Tip{root}, nil, send)
}

func (r *EngineLogReader) readFrontier(key string, roots, acquired []effects.Tip, send func(*pb.AncestryResponse) error) error {
	if r.effectCache == nil {
		return fmt.Errorf("effect cache not initialized")
	}

	var sendErr error

	count, bytes := 0, 0

	loadErr := r.effectCache.VisitStoredFrontierInternal(key, roots, acquired, func(tip effects.Tip, eff *pb.Effect, isRoot bool) bool {
		resp := &pb.AncestryResponse{Ref: &pb.EffectRef{NodeId: tip[0], Offset: tip[1]}, IsRoot: isRoot}
		if eff != nil {
			resp.EffectData, sendErr = MarshalEffectWire(eff, r.effectCache)
			if sendErr != nil {
				return false
			}
		}

		if len(resp.GetEffectData()) > maxFrameSize-128 {
			sendErr = fmt.Errorf("ancestry effect exceeds frame limit")

			return false
		}

		sendErr = send(resp)
		if sendErr == nil && eff != nil {
			RecordFetchServed()
		}

		count++
		bytes += len(resp.GetEffectData())

		return sendErr == nil
	})
	slog.Debug("ancestry: served stream", "key", key, "roots", len(roots), "records", count, "bytes", bytes, "error", sendErr)

	return errors.Join(sendErr, loadErr)
}

type subscriptionHandler interface {
	HandleSubscriptionInternal(string, *pb.OffsetNotify) (*pb.NackNotify, error)
}

type frontierReader interface {
	readFrontier(string, []effects.Tip, []effects.Tip, func(*pb.AncestryResponse) error) error
}

// serveAncestry handles both an ordinary root request and a subscription
// whose roots are determined by the receiver after enrollment.
func serveAncestry(req *pb.AncestryRequest, reader LogReader, handler EffectHandler, send func(*pb.AncestryResponse) error) error {
	key, root, sub := string(req.GetKey()), req.GetRoot(), req.GetSubscription()
	if key == "" || (root == nil) == (sub == nil) {
		return fmt.Errorf("invalid ancestry request")
	}

	if root != nil {
		source, ok := reader.(ancestryReader)
		if !ok {
			return fmt.Errorf("resident ancestry reader unavailable")
		}

		tip := effects.Tip{root.GetNodeId(), root.GetOffset()}

		if incremental, ok := reader.(frontierReader); ok && len(req.GetAcquired()) != 0 {
			known := req.GetAcquired()[:min(maxAcquiredTips, len(req.GetAcquired()))]

			acquired := make([]effects.Tip, 0, len(known))
			for _, ref := range known {
				id := effects.Tip{ref.GetNodeId(), ref.GetOffset()}
				if id != tip {
					acquired = append(acquired, id)
				}
			}

			return incremental.readFrontier(key, []effects.Tip{tip}, acquired, send)
		}

		return source.ReadAncestry(key, tip, send)
	}

	h, ok := handler.(subscriptionHandler)
	if !ok {
		return fmt.Errorf("subscription handoff unavailable")
	}

	reply, err := h.HandleSubscriptionInternal(key, sub)
	if err != nil {
		return err
	}

	if err := send(&pb.AncestryResponse{Subscription: reply}); err != nil {
		return err
	}

	if !req.GetIncludeHistory() || len(reply.GetTips()) == 0 {
		return nil
	}

	source, ok := reader.(frontierReader)
	if !ok {
		return fmt.Errorf("subscription ancestry reader unavailable")
	}

	roots := make([]effects.Tip, 0, len(reply.GetTips()))
	for _, ref := range reply.GetTips() {
		// The subscriber already holds its own announcement.
		if ref.GetNodeId() != sub.GetOrigin().GetNodeId() || ref.GetOffset() != sub.GetOrigin().GetOffset() {
			roots = append(roots, effects.Tip{ref.GetNodeId(), ref.GetOffset()})
		}
	}

	return source.readFrontier(key, roots, nil, send)
}

func handleAncestryStream(stream *quic.Stream, reader LogReader, handler EffectHandler) {
	defer stream.CancelRead(0)
	// Bound a stalled reader without holding any node/publication locks.
	if err := stream.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return
	}

	req := &pb.AncestryRequest{}
	if err := readMessage(stream, req); err != nil {
		return
	}

	err := serveAncestry(req, reader, handler, func(resp *pb.AncestryResponse) error {
		if err := stream.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}

		return writeMessage(stream, resp)
	})

	end := &pb.AncestryResponse{Done: true}
	if err != nil {
		end.Error = err.Error()
	}

	if err := writeMessage(stream, end); err != nil {
		stream.CancelWrite(0)
	}
}

func ancestryOverConn(ctx context.Context, conn *quic.Conn, key string, root effects.Tip,
	have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error, acquired ...effects.Tip,
) error {
	req := &pb.AncestryRequest{Key: []byte(key), Root: &pb.EffectRef{NodeId: root[0], Offset: root[1]}}
	for _, tip := range acquired[:min(maxAcquiredTips, len(acquired))] {
		req.Acquired = append(req.Acquired, &pb.EffectRef{NodeId: tip[0], Offset: tip[1]})
	}

	_, err := exchangeAncestry(ctx, conn, req, have, receive)

	return err
}

// SubscribeAncestry enrolls this subscriber at one peer. A reset, including
// after a valid header, cannot complete the handoff.
func (pm *PeerManager) SubscribeAncestry(key string, notify *pb.OffsetNotify, peer NodeId, history bool,
	have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error,
) (*pb.NackNotify, error) {
	req := &pb.AncestryRequest{Key: []byte(key), Subscription: notify, IncludeHistory: history}

	return exchangeAncestry(pm.ctx, pm.ancestryConn(peer), req, have, receive)
}

func exchangeAncestry(ctx context.Context, conn *quic.Conn, req *pb.AncestryRequest,
	have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error,
) (*pb.NackNotify, error) {
	if conn == nil {
		return nil, ErrPeerUnavailable
	}

	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	defer stream.CancelRead(0)
	defer stream.CancelWrite(0)

	stop := context.AfterFunc(ctx, func() {
		stream.CancelRead(0)
		stream.CancelWrite(0)
	})
	defer stop()

	if err := stream.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return nil, err
	}

	if _, err := stream.Write([]byte{streamTypeAncestry}); err != nil {
		return nil, err
	}

	if err := writeMessage(stream, req); err != nil {
		return nil, err
	}

	if err := stream.Close(); err != nil {
		return nil, err
	}

	root := effects.Tip{req.GetRoot().GetNodeId(), req.GetRoot().GetOffset()}
	found, answered := false, false

	var (
		reply   *pb.NackNotify
		missing []effects.Tip
	)

	for count := 0; ; count++ {
		if err := stream.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return nil, err
		}

		resp := &pb.AncestryResponse{}
		if err := readMessage(stream, resp); err != nil {
			return nil, err
		}

		if resp.GetError() != "" {
			return nil, fmt.Errorf("ancestry source: %s", resp.GetError())
		}

		if sub := req.GetSubscription(); sub != nil {
			if count == 0 {
				reply = resp.GetSubscription()
				if reply == nil || resp.GetDone() || resp.GetRef() != nil ||
					!bytes.Equal(reply.GetKey(), sub.GetKey()) || reply.GetConflicting() == nil ||
					reply.GetConflicting().GetNodeId() != sub.GetOrigin().GetNodeId() ||
					reply.GetConflicting().GetOffset() != sub.GetOrigin().GetOffset() ||
					(reply.GetNotSubscribed() && len(reply.GetTips()) != 0) {
					return nil, fmt.Errorf("ancestry source returned an invalid subscription reply")
				}

				continue
			}

			if resp.GetDone() {
				return reply, nil
			}

			if !req.GetIncludeHistory() || reply.GetNotSubscribed() {
				return nil, fmt.Errorf("unsolicited subscription history")
			}
		}

		if resp.GetDone() {
			if !answered {
				return nil, fmt.Errorf("ancestry source omitted root")
			}

			if !found {
				return nil, effects.ErrEffectNotFound
			}

			// Publish boundary evidence only after the stream finishes.
			for _, tip := range missing {
				if err := receive(tip, nil, false); err != nil {
					return nil, err
				}
			}

			return nil, nil
		}

		if resp.GetRef() == nil {
			return nil, fmt.Errorf("ancestry source omitted effect identity")
		}

		tip := effects.Tip{resp.GetRef().GetNodeId(), resp.GetRef().GetOffset()}
		if count == 0 && tip != root {
			return nil, fmt.Errorf("ancestry source returned a different root")
		}

		if tip == root {
			answered, found = true, len(resp.GetEffectData()) != 0
		}

		if len(resp.GetEffectData()) == 0 {
			// A subscription must still run checked closure. A hole at
			// this provider says nothing about another holder.
			if reply == nil {
				missing = append(missing, tip)
			}

			continue
		}

		if have(tip) {
			if resp.GetIsRoot() {
				if err := receive(tip, nil, true); err != nil {
					return nil, err
				}
			}
			// Residency does not prove that this vertex or its siblings have closure.
			continue
		}

		if err := receive(tip, resp.GetEffectData(), resp.GetIsRoot()); err != nil {
			return nil, err
		}
	}
}

func (pm *PeerManager) ancestryConn(peer NodeId) *quic.Conn {
	token := pm.mu.RLock()

	var conn *quic.Conn
	if pc := pm.peers[peer]; pc != nil {
		conn = pc.GetQuicConn()
	}

	pm.mu.RUnlock(token)

	if conn == nil || conn.Context().Err() != nil {
		pm.inboundMu.RLock()
		conn = pm.inboundConns[peer]
		pm.inboundMu.RUnlock()
	}

	return conn
}

// FetchAncestry streams one selected holder's available closure, with one
// fallback peer. Subscription replication reconciles further divergence.
func (pm *PeerManager) FetchAncestry(ctx context.Context, key string, root effects.Tip, peers []pb.NodeID,
	have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error,
) error {
	return pm.FetchMissingAncestry(ctx, key, root, peers, nil, have, receive)
}

// FetchMissingAncestry requests a branch after another holder supplied
// evidence. A peer can skip shared subgraphs without issuing a new round.
func (pm *PeerManager) FetchMissingAncestry(ctx context.Context, key string, root effects.Tip, peers []pb.NodeID, acquired []effects.Tip,
	have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error,
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stop := context.AfterFunc(pm.ctx, cancel)
	defer stop()

	var unavailable error

	for _, peer := range peers[:min(2, len(peers))] {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := ancestryOverConn(ctx, pm.ancestryConn(peer), key, root, have, receive, acquired...)
		if err == nil {
			return nil
		}

		if !errors.Is(err, effects.ErrEffectNotFound) {
			unavailable = errors.Join(unavailable, fmt.Errorf("peer %d: %w", peer, err))
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	token := pm.mu.RLock()
	cdn := pm.cdnFetcher
	pm.mu.RUnlock(token)

	if cdn != nil {
		ctx, cancel := context.WithTimeout(ctx, cloudBackstopTimeout)
		defer cancel()

		data, err := cdn.FetchFromCDN(ctx, &pb.EffectRef{NodeId: root[0], Offset: root[1]})
		if err == nil && len(data) > 0 {
			return receive(root, data, false)
		}

		if err != nil && !errors.Is(err, effects.ErrCDNBlobMissing) {
			unavailable = errors.Join(unavailable, err)
		}

		if unavailable != nil {
			return unavailable
		}

		if err != nil {
			return err
		}

		return fmt.Errorf("CDN returned empty ancestry effect without absence evidence")
	}

	if unavailable != nil {
		return unavailable
	}

	if len(peers) == 0 {
		return ErrPeerUnavailable
	}

	return effects.ErrEffectNotFound
}
