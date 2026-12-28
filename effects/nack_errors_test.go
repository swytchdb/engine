package effects

import (
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func contradictoryVerdictNack(t *testing.T, e *Engine) *pb.NackNotify {
	t.Helper()

	nack := &pb.NackNotify{Key: []byte(logicalAddress("evidence")), Conflicting: toPbRef(Tip{42, 100})}

	for i, outcome := range []pb.Verdict{pb.Verdict_WON, pb.Verdict_LOST} {
		owner := Tip{99, uint64(i + 1)}

		err := e.effectCache.Put(owner, &pb.Effect{IKey: []byte(logicalAddress("evidence")), Key: []byte("evidence"), Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{
			TxnVerdicts: map[string]pb.Verdict{"settled": outcome}, OutstandingSubscribers: &pb.SubscriberSet{},
		}}})
		if err != nil {
			t.Fatal(err)
		}

		nack.TipDetails = append(nack.TipDetails, &pb.NackTipDetail{Ref: toPbRef(owner)})
	}

	return nack
}

func TestHandleNackReturnsIngestionError(t *testing.T) {
	e := newSnapshotEngine(nil)
	if err := e.HandleNack(contradictoryVerdictNack(t, e)); !errors.Is(err, ErrTxnAmbiguous) {
		t.Fatalf("error = %v, want contradictory verdict error", err)
	}
}
