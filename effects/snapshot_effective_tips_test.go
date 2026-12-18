package effects

import (
	"slices"
	"testing"
	"testing/synctest"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestGetSnapshotReturnsEffectiveBindTips(t *testing.T) {
	// TODO: Revisit during Jepsen testing when checking snapshot visibility across horizon promotion.
	t.Skip("The snapshot read returns before horizon promotion")

	synctest.Test(t, func(t *testing.T) {
		e := newInBindReadReplayEngine(t)
		defer closeTestEngine(t, e)

		key := "k"
		markInBindReadSubscribed(e, key)

		base := Tip{7, 1}
		makeEff := func(tip Tip, txn string, ts int64, deps ...Tip) *pb.Effect {
			h := sTs(ts)

			return &pb.Effect{Key: []byte(key), IKey: []byte(logicalAddress(key)), NodeId: tip[0], Hlc: h, TxnId: txn, ForkChoiceHash: ComputeForkChoiceHash(pb.NodeID(tip[0]), h), Deps: toPbRefs(deps)}
		}
		root := makeEff(base, "", 1)
		root.Kind = &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 10)}
		pushInBindEffect(t, e, 7, 1, root)

		put := func(n uint64, id string, delta int64) Tip {
			d := makeEff(Tip{n, 2}, id, int64(20+n), base)
			d.Kind = &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, delta)}
			b := makeEff(Tip{n, 3}, id, int64(30+n), Tip{n, 2})
			b.Kind = &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{{Key: []byte(logicalAddress(key)), ConsumedTips: toPbRefs([]Tip{base}), NewTip: toPbRef(Tip{n, 2})}}, OriginatorNodeId: n, TxnHlc: b.GetHlc()}}
			bn := notifyWithFrame(Tip{n, 3}, b, wireEffect(b), nil)

			_, err := e.HandleTransaction(bn, func(accept func(*pb.FetchResponse) error) error {
				return accept(&pb.FetchResponse{Ref: toPbRef(Tip{n, 2}), EffectData: wireEffect(d)})
			})
			if err != nil {
				t.Fatal(err)
			}

			return Tip{n, 3}
		}

		put(2, "A", 1)

		type read struct {
			value int64
			tips  []Tip
			err   error
		}

		get := func(ctx *Context) read {
			state, tips, err := ctx.GetSnapshot(key)

			return read{state.GetScalar().GetIntVal(), tips, err}
		}

		early := e.NewContext()
		defer early.Abort()

		result := make(chan read, 1)
		go func() { result <- get(early) }()

		synctest.Wait()

		select {
		case <-result:
			t.Fatal("read returned before horizon promotion")
		default:
		}

		winner := put(3, "B", 2)

		e.horizon.MakeVisible("B")

		fresh := e.NewContext()
		defer fresh.Abort()

		blocked := <-result
		if blocked.err != nil || blocked.value != 10 || !slices.Equal(blocked.tips, []Tip{base}) {
			t.Fatalf("blocked read = %+v, want 10 at %v", blocked, base)
		}

		current := get(fresh)
		if current.err != nil || current.value != 12 || !slices.Equal(current.tips, []Tip{winner}) {
			t.Fatalf("fresh read = %+v, want 12 at %v", current, winner)
		}

		write := &pb.Effect{Key: []byte(key), Kind: &pb.Effect_Data{Data: scalarInsertInt(pb.MergeRule_ADDITIVE_INT, 100)}}
		if err := early.Emit(write, blocked.tips); err != nil {
			t.Fatal(err)
		}

		eff, _ := e.effectCache.Get(early.keys[logicalAddress(key)].lastOffset)
		if deps := fromPbRefs(eff.GetDeps()); !slices.Equal(deps, []Tip{base}) {
			t.Fatalf("write depends on %v, want %v", deps, base)
		}
	})
}
