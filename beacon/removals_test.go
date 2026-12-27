package beacon

import (
	"maps"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func TestQueuedRemovalsSkipAbsentAndInvalidMembers(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		t.Run(map[bool]string{false: "raw", true: "compressed"}[compressed], func(t *testing.T) {
			e := effects.NewEngine(effects.EngineConfig{CompressValues: compressed})

			t.Cleanup(func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			})

			b := New(Config{}, e, nil)
			if err := b.publishMember(2, NewMember().SetAddr("keep")); err != nil {
				t.Fatal(err)
			}

			changes := NewMembership()
			changes.Members().Set("0", "invalid").Set("3", "")

			if err := b.publish(MembershipKey, changes, nil, false); err != nil {
				t.Fatal(err)
			}

			before := testRoster(t, e)

			for _, id := range []uint64{1, 4} {
				if err := b.publishMember(id, NewMember().SetAddr("remove")); err != nil {
					t.Fatal(err)
				}
			}

			removed := 0

			e.SetOnLocalMint(func(_ effects.Tip, eff *pb.Effect) {
				if eff.GetData().GetOp() == pb.EffectOp_REMOVE_OP {
					removed++
				}
			})

			for range 2 {
				for _, id := range []uint64{99, 1, 0, 3, 4} {
					b.removeMember(id)
				}

				b.applyQueuedRemovals()
			}

			if removed != 2 {
				t.Fatalf("got %d removals, want one per present member", removed)
			}

			if got := testRoster(t, e); !maps.Equal(got, before) {
				t.Fatalf("remaining membership = %v, want %v", got, before)
			}
		})
	}
}

func TestQueuedRemovalsEmptyRoster(t *testing.T) {
	e := effects.NewEngine(effects.EngineConfig{})

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	e.SetOnLocalMint(func(_ effects.Tip, _ *pb.Effect) {
		t.Error("removal from an empty roster emitted an effect")
	})

	b := New(Config{}, e, nil)
	b.removeMember(42)
	b.applyQueuedRemovals()
	b.applyQueuedRemovals()
}
