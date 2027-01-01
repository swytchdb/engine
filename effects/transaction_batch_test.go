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
	"io"
	"slices"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
	"google.golang.org/protobuf/proto"
)

type batchBroadcaster struct {
	mockBroadcaster

	bind       *pb.OffsetNotify
	records    []*pb.OffsetNotify
	batchCount int
}

func (b *batchBroadcaster) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	bind, decodeErr := decodeTestBind(body)
	if decodeErr != nil {
		return nil, decodeErr
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	b.bind, b.records = bind, slices.Clone(records)
	b.batchCount++

	return nil, nil
}

func captureTransactionBatch(t *testing.T, count int) (*Engine, *batchBroadcaster) {
	t.Helper()

	b := &batchBroadcaster{peerIDs: []pb.NodeID{77}}
	e := newTestEngine(b)

	t.Cleanup(func() { _ = e.Close() })

	c := e.NewContext()
	c.BeginTx()

	for i := range count {
		key := fmt.Sprintf("batch:%d", i)
		preSubscribe(e, key)
		e.index.Insert(key, nil, keytrie.NewTipSet())

		for _, value := range []string{"first", "second"} {
			if err := c.Emit(scalarSet(key, value)); err != nil {
				t.Fatal(err)
			}
		}

		e.addPeerSubscriber(logicalAddress(key), 77)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	return e, b
}

func TestTransactionBatchPublication(t *testing.T) {
	_, b := captureTransactionBatch(t, 8)
	if b.batchCount != 1 || len(b.records) != 16 {
		t.Fatalf("batches=%d records=%d", b.batchCount, len(b.records))
	}

	for _, notify := range b.broadcasts {
		eff, err := parseWireEffect(notify.GetEffectData())
		if err != nil {
			t.Fatal(err)
		}

		if eff.GetData() != nil {
			t.Fatal("batch also broadcast an individual mutation")
		}
	}
}

// A transaction sends its bind as a shared serialized OffsetNotify.
func decodeTestBind(body []byte) (*pb.OffsetNotify, error) {
	n := new(pb.OffsetNotify)
	if err := proto.Unmarshal(body, n); err != nil {
		return nil, err
	}

	return n, nil
}

// Offer the record for acquisition without publishing it.
func pinTestRecord(t *testing.T, e *Engine, tip Tip, eff *pb.Effect) func() {
	t.Helper()

	if err := prepareEffectAddress(eff); err != nil {
		t.Fatal(err)
	}

	records := Effects{tip: eff}
	supplyRecords(t, e, records)

	return func() { delete(records, tip) }
}

func batchReceiver(records []*pb.OffsetNotify, end error) TransactionReceiver {
	return func(accept func(*pb.FetchResponse) error) error {
		for _, record := range records {
			if err := accept(&pb.FetchResponse{Ref: record.GetOrigin(), EffectData: record.GetEffectData()}); err != nil {
				return err
			}
		}

		return end
	}
}

func TestTransactionBatchSurvivesOriginLoss(t *testing.T) {
	source, b := captureTransactionBatch(t, 8)
	receiver := newTestEngine(nil)

	t.Cleanup(func() { _ = receiver.Close() })

	for i := range 8 {
		preSubscribe(receiver, fmt.Sprintf("batch:%d", i))
	}

	if err := source.Close(); err != nil {
		t.Fatal(err)
	}

	if nacks, err := receiver.HandleTransaction(b.bind, batchReceiver(b.records, nil)); err != nil || len(nacks) != 0 {
		t.Fatalf("batch response: %v %v", nacks, err)
	}

	for i := range 8 {
		key := fmt.Sprintf("batch:%d", i)

		value, _, _, err := receiver.GetSnapshot(key)
		if err != nil || string(value.GetScalar().GetRaw()) != "second" {
			t.Fatalf("%s: value=%v err=%v", key, value, err)
		}
	}
}

func TestTransactionBatchIncompleteDoesNotPublish(t *testing.T) {
	_, b := captureTransactionBatch(t, 2)
	for _, tc := range []struct {
		name    string
		records []*pb.OffsetNotify
		end     error
	}{
		{"truncated", b.records[:1], io.ErrUnexpectedEOF},
		{"reset after last record", b.records, io.ErrUnexpectedEOF},
		{"omitted bound tip", b.records[:1], nil},
		{"duplicate", append(slices.Clone(b.records), b.records[0]), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEngine(nil)

			t.Cleanup(func() { _ = e.Close() })
			preSubscribe(e, "batch:0", "batch:1")

			_, err := e.HandleTransaction(b.bind, batchReceiver(tc.records, tc.end))
			if err == nil {
				t.Fatal("incomplete transaction accepted")
			}

			if tc.end != nil && !errors.Is(err, tc.end) {
				t.Fatal(err)
			}

			if e.index.Contains("batch:0").Len() != 0 || e.index.Contains("batch:1").Len() != 0 {
				t.Fatal("partial transfer published a frontier")
			}

			if _, ok := e.residentEffect(r(b.bind.GetOrigin())); ok {
				t.Fatal("partial transfer installed bind")
			}

			for _, record := range tc.records {
				if _, ok := e.residentEffect(r(record.GetOrigin())); ok {
					t.Fatal("failed transfer retained an effect pin")
				}
			}
		})
	}
}

func TestBindNACKDoesNotEchoIncomingBind(t *testing.T) {
	previous := 0

	for _, count := range []int{16, 64} {
		_, batch := captureTransactionBatch(t, count)
		e := newTestEngine(nil)

		t.Cleanup(func() { _ = e.Close() })

		for i := range count {
			key := fmt.Sprintf("batch:%d", i)
			tip := Tip{88, uint64(i + 1)}

			eff := &pb.Effect{IKey: []byte(logicalAddress(key)), Key: []byte(key), NodeId: 88, Kind: &pb.Effect_Subscription{Subscription: &pb.SubscriptionEffect{SubscriberNodeId: 88}}}
			if err := e.putFixture(tip, eff); err != nil {
				t.Fatal(err)
			}

			e.index.Insert(key, nil, keytrie.NewTipSet(tip))
		}

		nacks, err := e.HandleTransaction(batch.bind, batchReceiver(batch.records, nil))
		if err != nil || len(nacks) != count {
			t.Fatalf("nacks=%d err=%v", len(nacks), err)
		}

		size := 0

		for _, nack := range nacks {
			if len(nack.GetTips()) != 1 || nack.GetTips()[0].GetNodeId() != 88 {
				t.Fatal("NACK lost peer evidence or echoed the incoming bind")
			}

			for _, detail := range nack.GetTipDetails() {
				if r(detail.GetRef()) == r(batch.bind.GetOrigin()) {
					t.Fatal("NACK echoed bind metadata")
				}
			}

			size += proto.Size(nack)
		}

		if previous != 0 && size > 5*previous {
			t.Fatalf("4x keys grew NACK size from %d to %d", previous, size)
		}

		previous = size
	}
}

func TestBindClosureFailureIsNotAcceptance(t *testing.T) {
	_, b := captureTransactionBatch(t, 1)
	e := newTestEngine(&mockBroadcaster{}) // no peer has the bound records

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "batch:0")

	if _, err := e.HandleRemote(b.bind); !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("missing bound tip: got %v, want ErrEffectNotFound", err)
	}

	if e.index.Contains("batch:0").Contains(r(b.bind.GetOrigin())) {
		t.Fatal("published bind without its bound tip")
	}

	// A failed bare delivery must leave the complete transfer retryable.
	if _, err := e.HandleTransaction(b.bind, batchReceiver(b.records, nil)); err != nil {
		t.Fatal(err)
	}

	if !e.index.Contains("batch:0").Contains(r(b.bind.GetOrigin())) {
		t.Fatal("complete retry did not publish the bind")
	}
}

func TestMissingBoundTipPreventsPartialPublication(t *testing.T) {
	_, b := captureTransactionBatch(t, 2)
	e := newTestEngine(&mockBroadcaster{})

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "batch:0", "batch:1")

	// The first projection closes successfully. Only the second is missing.
	for _, record := range b.records {
		eff, err := parseWireEffect(record.GetEffectData())
		if err != nil {
			t.Fatal(err)
		}

		if string(eff.GetKey()) == "batch:0" {
			defer pinTestRecord(t, e, r(record.GetOrigin()), eff)()
		}
	}

	if _, err := e.HandleRemote(b.bind); !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("missing second projection: %v", err)
	}

	for _, key := range []string{"batch:0", "batch:1"} {
		if e.index.Contains(key).Contains(r(b.bind.GetOrigin())) {
			t.Fatalf("partial bind published on %s", key)
		}
	}
}

func TestTransactionBatchRetainsReadObservations(t *testing.T) {
	b := &batchBroadcaster{peerIDs: []pb.NodeID{77}}
	e := newTestEngine(b)

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "observed", "written")
	e.index.Insert("observed", nil, keytrie.NewTipSet())
	e.index.Insert("written", nil, keytrie.NewTipSet())
	c := e.NewContext()
	c.BeginTx()

	if _, _, err := c.GetSnapshot("observed"); err != nil {
		t.Fatal(err)
	}

	if err := c.Emit(scalarSet("written", "value")); err != nil {
		t.Fatal(err)
	}

	e.addPeerSubscriber(logicalAddress("observed"), 77)

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	if b.bind == nil {
		t.Fatal("missing batch")
	}

	observed := false

	for _, record := range b.records {
		eff, err := parseWireEffect(record.GetEffectData())
		if err != nil {
			t.Fatal(err)
		}

		if string(eff.GetKey()) == "observed" && eff.GetNoop() != nil {
			observed = true
		}
	}

	if !observed {
		t.Fatal("batch omitted read-only observation")
	}

	receiver := newTestEngine(nil)

	t.Cleanup(func() { _ = receiver.Close() })
	preSubscribe(receiver, "observed", "written")

	if _, err := receiver.HandleTransaction(b.bind, batchReceiver(b.records, nil)); err != nil {
		t.Fatal(err)
	}

	if receiver.index.Contains("observed") == nil {
		t.Fatal("read-only bind projection was not installed")
	}

	// The batch can arrive for "written" just before this node starts
	// serving "observed". After the batch, bootstrap must acquire that record from a holder.
	for _, timing := range []string{"during-batch", "after-batch"} {
		t.Run(timing, func(t *testing.T) {
			node := newTestEngine(nil)

			t.Cleanup(restoreStorageHooks)
			provideTestEffects(1, func(engine *Engine, key string, id Tip, current *pb.Effect) *pb.Effect {
				if engine == node && current == nil && key == logicalAddress("observed") {
					return e.seed(key, id)
				}

				return current
			})
			t.Cleanup(func() { _ = node.Close() })
			preSubscribe(node, "written")

			bind := r(b.bind.GetOrigin())
			key := logicalAddress("observed")
			bootstrap := func() {
				preSubscribe(node, "observed")

				if installed, _ := node.walkAndInstall(key, []Tip{bind}); installed != 1 {
					t.Fatal("bootstrap failed")
				}
			}

			if timing == "during-batch" {
				node.OnKeyDataAdded = func(k string) {
					if k == "observed" {
						bootstrap()
					}
				}
			}

			if _, err := node.HandleTransaction(b.bind, batchReceiver(b.records, nil)); err != nil {
				t.Fatal(err)
			}

			if timing == "after-batch" {
				bootstrap()
			}

			requireCutTips(t, node.index.Contains("observed").Tips(), []Tip{bind})

			if err := newDag(node, key, "").prepare([]Tip{bind}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTransactionBatchDoesNotOwnUnsubscribedKeys(t *testing.T) {
	_, batch := captureTransactionBatch(t, 2)
	e := newTestEngine(nil)

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "batch:1")

	if _, err := e.HandleTransaction(batch.bind, batchReceiver(batch.records, nil)); err != nil {
		t.Fatal(err)
	}

	if e.index.Contains("batch:0") != nil || e.index.Contains("batch:1") == nil {
		t.Fatal("batch changed per-key ownership")
	}

	for _, record := range batch.records {
		if string(record.GetKey()) == "batch:0" {
			if e.HasProjection(logicalAddress("batch:0"), r(record.GetOrigin())) {
				t.Fatal("unsubscribed batch data entered the published DAG")
			}
		}
	}
}
