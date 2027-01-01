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
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

// Exercise the wire protocol directly, including requests from older peers.
func ancestryOverConn(ctx context.Context, conn *quic.Conn, key string, root effects.Tip,
	have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error,
) error {
	req := &pb.AncestryRequest{Key: []byte(key), Root: &pb.EffectRef{NodeId: root[0], Offset: root[1]}}

	_, err := exchangeAncestry(ctx, conn, req, have, receive)

	return err
}

type countedAncestryReader struct {
	*EngineLogReader

	calls atomic.Int32
}

func (r *countedAncestryReader) ReadFrontier(key string, roots, acquired []effects.Tip, send func(*pb.AncestryResponse) error) error {
	r.calls.Add(1)

	return r.EngineLogReader.ReadFrontier(key, roots, acquired, send)
}

func ancestryTestEngine(t *testing.T) *effects.Engine {
	t.Helper()

	e := effects.NewEngine(effects.EngineConfig{})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	})

	return e
}

func ancestryTestEffect(offset uint64) *pb.Effect {
	eff := &pb.Effect{
		Key: []byte("k"), IKey: []byte(keytrie.LogicalAddress("k")), NodeId: 42,
		Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}},
	}
	if offset > 1 {
		eff.Deps = []*pb.EffectRef{{NodeId: 42, Offset: offset - 1}}
	}

	return eff
}

// The peer can serve local provider records even without an indexed frontier.
func offerPeerRecords(t *testing.T, e *effects.Engine, records effects.Effects) {
	t.Helper()
	effects.Hooks.GetEffects.Add(0, func(engine *effects.Engine, key string, local bool, current effects.Effects, ids ...effects.Tip) effects.Effects {
		if engine == e && local && key == keytrie.LogicalAddress("k") {
			for _, id := range ids {
				if records[id] != nil {
					current[id] = records[id]
				}
			}
		}

		return current
	})
	t.Cleanup(func() { records = nil; e = nil })
}

func TestAncestryStreamingAndAbsence(t *testing.T) {
	empty, holder := ancestryTestEngine(t), ancestryTestEngine(t)

	records := make(effects.Effects)

	for i := uint64(1); i <= 130; i++ {
		eff := ancestryTestEffect(i)
		if i == 1 {
			eff.Deps = []*pb.EffectRef{{NodeId: 42, Offset: 999}}
		}

		if i == 100 {
			eff.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: &pb.ReducedEffect{}}}
		}

		records[effects.Tip{42, i}] = eff
	}

	offerPeerRecords(t, holder, records)

	readers := []*countedAncestryReader{
		{EngineLogReader: NewEngineLogReader(empty)},
		{EngineLogReader: NewEngineLogReader(empty)},
		{EngineLogReader: NewEngineLogReader(holder)},
		{EngineLogReader: NewEngineLogReader(holder)},
	}
	pms := startNNodeCluster(t, []EffectHandler{&recordingHandler{}, &recordingHandler{}, &recordingHandler{}, &recordingHandler{}},
		[]LogReader{readers[0], readers[1], readers[2], readers[3]})
	local := map[effects.Tip]bool{}

	var boundaries []effects.Tip

	have := func(tip effects.Tip) bool { return local[tip] }
	receive := func(tip effects.Tip, data []byte, isRoot bool) error {
		if len(data) == 0 {
			boundaries = append(boundaries, tip)

			return nil
		}

		local[tip] = true

		return nil
	}
	key := keytrie.LogicalAddress("k")

	root := effects.Tip{42, 130}
	if err := ancestryOverConn(t.Context(), pms[0].ancestryConn(1), key, root, have, receive); !errors.Is(err, effects.ErrEffectNotFound) {
		t.Fatal(err)
	}

	if err := ancestryOverConn(t.Context(), pms[0].ancestryConn(2), key, root, have, receive); err != nil {
		t.Fatal(err)
	}

	if len(local) != 130 || readers[1].calls.Load() != 1 || readers[2].calls.Load() != 1 || readers[3].calls.Load() != 0 {
		t.Fatalf("effects=%d calls=%d/%d/%d", len(local), readers[1].calls.Load(), readers[2].calls.Load(), readers[3].calls.Load())
	}

	if len(boundaries) != 1 || boundaries[0] != (effects.Tip{42, 999}) {
		t.Fatalf("boundaries = %v", boundaries)
	}
	// A resident vertex does not stop the stream: its dependencies may still
	// be missing locally. All 130 records must arrive in one request.
	clear(local)
	local[effects.Tip{42, 125}] = true

	if err := ancestryOverConn(t.Context(), pms[0].ancestryConn(2), key, root, have, receive); err != nil {
		t.Fatal(err)
	}

	if len(local) != 130 {
		t.Fatalf("transfer stopped at local join: %d effects", len(local))
	}

	missing := effects.Tip{42, 999}
	if err := ancestryOverConn(t.Context(), pms[0].ancestryConn(2), key, missing, have, receive); !errors.Is(err, effects.ErrEffectNotFound) {
		t.Fatal(err)
	}
}

func TestAncestryResidentReaderScopesBindAndReportsBoundary(t *testing.T) {
	e := ancestryTestEngine(t)
	root := effects.Tip{42, 3}

	bind := &pb.Effect{IKey: keytrie.LogicalAddressBytes([]byte("k")), Key: []byte("k"), NodeId: 42, Kind: &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{
		Keys: []*pb.TransactionalBindEffect_KeyBind{
			{Key: []byte(keytrie.LogicalAddress("k")), NewTip: &pb.EffectRef{NodeId: 42, Offset: 2}},
			{Key: []byte(keytrie.LogicalAddress("other")), NewTip: &pb.EffectRef{NodeId: 42, Offset: 50}},
		},
	}}}
	offerPeerRecords(t, e, effects.Effects{root: bind})

	var records []*pb.AncestryResponse

	err := NewEngineLogReader(e).ReadFrontier(keytrie.LogicalAddress("k"), []effects.Tip{root}, nil, func(r *pb.AncestryResponse) error {
		records = append(records, r)

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 2 || records[1].GetRef().GetOffset() != 2 || len(records[1].GetEffectData()) != 0 {
		t.Fatalf("unexpected bind ancestry: %v", records)
	}
}

func TestAncestryStreamCancellationAndTruncation(t *testing.T) {
	tls := generateTestTLSConfig(t)
	tls.NextProtos = []string{clusterALPN}

	listener, err := quic.ListenAddr("127.0.0.1:0", tls, clusterQUICConfig())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = listener.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	client, err := quic.DialAddr(ctx, listener.Addr().String(), tls, clusterQUICConfig())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = client.CloseWithError(0, "done") })

	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = server.CloseWithError(0, "done") })

	for _, mode := range []string{"cancel", "truncate", "complete", "resident-root"} {
		requestCtx, cancelRequest := context.WithCancel(ctx)

		var boundaries, roots atomic.Int32

		done := make(chan error, 1)
		go func() {
			done <- ancestryOverConn(requestCtx, client, "k", effects.Tip{42, 1}, func(effects.Tip) bool { return mode == "resident-root" }, func(_ effects.Tip, data []byte, isRoot bool) error {
				if isRoot {
					roots.Add(1)
				} else if len(data) == 0 {
					boundaries.Add(1)
				}

				return nil
			})
		}()

		stream, err := server.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}

		var prefix [1]byte
		if _, err := io.ReadFull(stream, prefix[:]); err != nil {
			t.Fatal(err)
		}

		if err := readMessage(stream, &pb.AncestryRequest{}); err != nil {
			t.Fatal(err)
		}

		if mode == "cancel" {
			cancelRequest()
		} else {
			for _, resp := range []*pb.AncestryResponse{
				{Ref: &pb.EffectRef{NodeId: 42, Offset: 1}, EffectData: []byte{1}},
				{Ref: &pb.EffectRef{NodeId: 42, Offset: 2}, EffectData: []byte{1}, IsRoot: true},
				{Ref: &pb.EffectRef{NodeId: 42, Offset: 3}},
			} {
				if err := writeMessage(stream, resp); err != nil {
					t.Fatal(err)
				}
			}

			if mode == "complete" || mode == "resident-root" {
				if err := writeMessage(stream, &pb.AncestryResponse{Done: true}); err != nil {
					t.Fatal(err)
				}
			}
			// EOF without an explicit terminal record is not definitive absence.
			if err := stream.Close(); err != nil {
				t.Fatal(err)
			}
		}

		select {
		case err := <-done:
			if mode == "complete" || mode == "resident-root" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || errors.Is(err, effects.ErrEffectNotFound) {
				t.Fatalf("incomplete stream classified as absence: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("stream did not cancel")
		}

		if mode == "complete" || mode == "resident-root" {
			if boundaries.Load() != 1 || roots.Load() != 1 {
				t.Fatalf("boundaries=%d roots=%d", boundaries.Load(), roots.Load())
			}
		} else if boundaries.Load() != 0 {
			t.Fatal("incomplete stream published missing boundaries")
		}

		cancelRequest()
		stream.CancelRead(0)
		stream.CancelWrite(0)
	}
}
