package effects

import (
	"sync/atomic"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Beta had the shared bind and its local loss verdict. Only storage had
// the losing INSERT chain. The subscription preceding it was also absent
// on beta, which wasn't a subscriber to the losing row.
func TestOfflineLossPublication(t *testing.T) {
	for _, owned := range []bool{false, true} {
		name := "beta"
		if owned {
			name = "previous-value"
		}

		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			e := durableTestEngine(t, dir)
			key := logicalAddress("k")

			var fetches atomic.Int32

			offline := &cutBroadcaster{load: func(tip Tip) ([]byte, error) {
				fetches.Add(1)

				return nil, ErrEffectNotFound
			}}
			prior, proposed, bind, verdict := Tip{7, 37415}, Tip{7, 37421}, Tip{7, 37431}, Tip{8, 5880}

			if owned {
				durableSet(t, e, "k", "before")
				prior = e.index.ContainsInternal(key).Tips()[0]
			}

			b := residentCutEffect(bind, proposed)
			b.TxnId = "storage"
			b.Kind = &pb.Effect_TxnBind{TxnBind: &pb.TransactionalBindEffect{Keys: []*pb.TransactionalBindEffect_KeyBind{
				{Key: []byte(key), NewTip: toPbRef(proposed), ConsumedTips: toPbRefs([]Tip{prior})},
				{Key: []byte(logicalAddress("index")), NewTip: toPbRef(Tip{7, 37424})},
			}}}
			v := residentCutEffect(verdict, bind)
			v.Kind = &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{TxnVerdicts: map[string]pb.Verdict{"storage": pb.Verdict_LOST, "beta": pb.Verdict_WON}}}
			putCutEffects(t, e, map[Tip]*pb.Effect{verdict: v})

			if err := e.effectCache.put(bind, b, true, func(k []byte) bool { return owned || string(k) != key }); err != nil {
				t.Fatal(err)
			}

			e.updateIndex(key, e.index.ContainsInternal(key), verdict)
			e.SetBroadcaster(offline)

			if err := e.SyncStorage(); err != nil {
				t.Fatal(err)
			}

			if err := e.Close(); err != nil {
				t.Fatal(err)
			}

			e = durableTestEngine(t, dir)
			e.SetBroadcaster(offline)

			if err := e.loadColdGraph(key); err != nil {
				t.Fatal(err)
			}

			requireCutTips(t, e.index.ContainsInternal(key).Tips(), []Tip{verdict})

			if b := e.effectCache.getVertex(bind); b == nil || b.root() {
				t.Fatal("defeated bind missing or marked as a reclamation cut")
			}

			if !owned {
				// Re-publishing after hydration must not turn a decision-only
				// projection into a claim to the missing pre-transaction value.
				if err := e.publishVerdict(key, v.GetSnapshot().GetTxnVerdicts(), nil, nil, nil, []Tip{bind}); err != nil {
					t.Fatal(err)
				}
			}

			if owned {
				order := e.nackOrder(&pendingTxn{keys: []pendingTxnKey{{key: key, newTip: prior}}}, key, nackCandidateDetail(verdict, v))
				if order.err != nil || !order.ancestry.reaches(verdict, prior) {
					t.Fatalf("certification lost consumed ancestry: %v", order.err)
				}

				if got := durableValue(t, e, "k"); got != "before" {
					t.Fatalf("restored %q", got)
				}

				if check := e.newAdmissionCheck(key, []Tip{prior}, "next", Tip{8, 6000}); check.changed() {
					t.Fatalf("lost bind blocked admission: %v", check.abort)
				}
			}

			if err := e.Close(); err != nil {
				t.Fatal(err)
			}

			if n := fetches.Load(); n != 0 {
				t.Fatalf("offline loss required %d peer fetches", n)
			}
		})
	}
}
