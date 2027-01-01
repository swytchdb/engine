// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestOrdinaryReplyReportsPublishedFrontier(t *testing.T) {
	e := newSnapshotEngine(nil)
	defer closeTestEngine(t, e)

	preSubscribe(e, "k")

	deliver := func(id uint64, deps []uint64, want ...uint64) {
		t.Helper()

		tip := Tip{7, id}

		replies, err := e.HandleRemote(&pb.OffsetNotify{Origin: toPbRef(tip), EffectData: wireEffect(frontierEffect(id, deps...))})
		if err != nil {
			t.Fatal(err)
		}

		if len(want) == 0 {
			if len(replies) != 0 {
				t.Fatalf("delivery %v: expected ACK, got %v", tip, replies)
			}

			return
		}

		if len(replies) != 1 || string(replies[0].GetKey()) != logicalAddress("k") || r(replies[0].GetConflicting()) != tip {
			t.Fatalf("delivery %v: expected evidence for %v, got %v", tip, want, replies)
		}

		nack := replies[0]

		var expected, details []Tip
		for _, other := range want {
			expected = append(expected, Tip{7, other})
		}

		for _, detail := range nack.GetTipDetails() {
			details = append(details, r(detail.GetRef()))
		}

		requireCutTips(t, appendRefs(nil, nack.GetTips()), expected)
		requireCutTips(t, details, expected)
	}

	deliver(1, nil)            // K
	deliver(2, nil, 1)         // independent Y
	deliver(3, []uint64{1}, 2) // W consumes K, Y survives
	deliver(3, []uint64{1}, 2) // duplicate W
	deliver(4, []uint64{2, 3}) // Z consumes both
	deliver(3, []uint64{1}, 4) // Z has already consumed W
	deliver(5, []uint64{4, 1}) // named an older dependency too
	requireFrontier(t, e, Tip{7, 5})

	// A gap is not a verdict about competition. Advertise the
	// available survivor until the real edge arrives and closes it.
	deliver(7, []uint64{6}, 5)
	requireFrontier(t, e, Tip{7, 5}, Tip{7, 7})
	deliver(6, []uint64{5}, 7)
	requireFrontier(t, e, Tip{7, 7})
}
