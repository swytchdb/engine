package effects

import (
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestWatchEmitsObservationOnlyInTransaction(t *testing.T) {
	e := newTestEngine(nil)

	t.Cleanup(func() { _ = e.Close() })

	c := e.NewReadOnlyContext()
	defer c.Abort()

	historicalTestWrite(t, e, map[string]string{"k": "value"}, false)

	tip, ok := e.index.Contains("k").Single()
	if !ok {
		t.Fatal("expected one frontier tip before WATCH")
	}

	if err := c.Watch("k"); err != nil {
		t.Fatal(err)
	}

	if !tipsEqual(e.index.Contains("k").Tips(), []Tip{tip}) || c.txSnapshot != nil || c.txnID != "" || len(c.keys) != 0 {
		t.Fatal("WATCH published an effect or started a transaction")
	}

	c.BeginTx()

	if !c.CheckWatches() {
		t.Fatal("could not observe the key at EXEC")
	}

	pending := c.keys[logicalAddress("k")]
	if pending == nil {
		t.Fatal("missing transactional observation")
	}

	noop, ok := e.effectCache.Get(pending.lastOffset)
	if !ok || noop.GetNoop() == nil || noop.GetTxnId() != c.txnID || !refsContain(noop.GetDeps(), tip) {
		t.Fatalf("unexpected transactional observation: %v", noop)
	}
}

func TestReconstructionCountsFilteredHistory(t *testing.T) {
	e := newTestEngine(nil)

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "key")
	historicalTestWrite(t, e, map[string]string{"key": "value"}, false)

	_, _, before, err := e.GetSnapshot("key")
	if err != nil {
		t.Fatal(err)
	}

	c := e.NewContext()
	if err := c.Emit(&pb.Effect{Key: []byte("key"), TxnId: "observation", Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}}); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	got, _, after, err := e.GetSnapshot("key")
	if err != nil || string(got.GetScalar().GetRaw()) != "value" {
		t.Fatalf("value=%v error=%v", got, err)
	}

	if after != before+1 {
		t.Fatalf("walked count before=%d after=%d: filtered NOOP was not counted", before, after)
	}
}

func TestNoopEmissionMakesContextWritable(t *testing.T) {
	e := newTestEngine(nil)

	t.Cleanup(func() { _ = e.Close() })
	preSubscribe(e, "key")
	historicalTestWrite(t, e, map[string]string{"key": "value"}, false)

	c := e.NewReadOnlyContext()
	defer c.Abort()

	for range 6 {
		if err := c.Emit(&pb.Effect{Key: []byte("key"), Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}}}); err != nil {
			t.Fatal(err)
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	if _, _, err := c.GetSnapshot("key"); err != nil {
		t.Fatal(err)
	}

	pending := c.keys[logicalAddress("key")]
	if pending == nil {
		t.Fatal("context that emitted NOOPs still skips compaction")
	}

	eff, ok := e.effectCache.Get(pending.lastOffset)
	if !ok || eff.GetSnapshot().GetState() == nil {
		t.Fatal("compaction did not produce a state snapshot")
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
}
