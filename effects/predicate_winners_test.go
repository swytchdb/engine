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
	"maps"
	"slices"
	"testing"
	"testing/synctest"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// The link uses the normal receive and NACK paths. Broadcasts include the
// post-Flush verdict snapshots, which must arrive before testing the stale writer.
type winnerTestLink struct {
	bindPublicationBroadcaster

	t       *testing.T
	sent    chan struct{}
	deliver chan struct{}
}

func (l *winnerTestLink) BroadcastVerdict(n *pb.OffsetNotify) { l.Broadcast(n) }

func (l *winnerTestLink) Broadcast(n *pb.OffsetNotify) {
	if _, err := l.peer.HandleRemote(n); err != nil {
		l.t.Errorf("receive broadcast: %v", err)
	}
}

func (l *winnerTestLink) ReplicateTransaction(body []byte, records []*pb.OffsetNotify, _ pb.NodeID) ([]*pb.NackNotify, error) {
	n, decodeErr := decodeTestBind(body)
	if decodeErr != nil {
		return nil, decodeErr
	}

	if l.sent != nil {
		close(l.sent)
		<-l.deliver
	}

	return l.peer.HandleTransaction(n, batchReceiver(records, nil))
}

func pendingRowInsert(t *testing.T, e *Engine, row, value string) (*Context, string) {
	t.Helper()

	c := e.NewContext()
	c.BeginTx()

	state, _, err := c.GetSnapshot("rows")
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := state.GetNetAdds()[row]; ok {
		t.Fatalf("expected absent %q", row)
	}

	cell := &pb.TypedValue{Kind: pb.TypedValue_TEXT, TextVal: row}

	edits := []*pb.Effect{
		{Kind: &pb.Effect_Observation{Observation: &pb.ObservationEffect{Predicate: &pb.Predicate{Kind: pb.Predicate_CMP, Op: pb.PredicateCmpOp_CMP_EQ, Literal: cell}}}},
		{Kind: &pb.Effect_RowWrite{RowWrite: &pb.RowWriteEffect{Kind: pb.RowWriteEffect_INSERT, Pk: []byte(row), Columns: []*pb.TypedValue{cell}}}},
		{Kind: &pb.Effect_Data{Data: keyedInsertRaw(row, []byte(value))}},
	}
	for _, eff := range edits {
		eff.Key = []byte("rows")
		if err := c.Emit(eff); err != nil {
			t.Fatal(err)
		}
	}

	return c, c.txnID
}

func requireWinnerRows(t *testing.T, engines []*Engine, allowed ...map[string]string) {
	t.Helper()

	for i, e := range engines {
		state, _, _, err := e.GetSnapshot("rows")
		if err != nil {
			t.Fatal(err)
		}

		got := map[string]string{}
		for k, v := range state.GetNetAdds() {
			got[k] = string(v.GetData().Decompress())
		}

		if !slices.ContainsFunc(allowed, func(want map[string]string) bool { return maps.Equal(got, want) }) {
			t.Fatalf("node %d: rows=%v, allowed %v", i+1, got, allowed)
		}

		allowed = []map[string]string{got} // Every peer must reconstruct the same outcome.
	}
}

func requireRowWinner(t *testing.T, e *Engine, id string) Tip {
	t.Helper()

	for _, tip := range e.index.Contains("rows").Tips() {
		eff, err := e.getEffect(logicalAddress("rows"), tip)
		if err != nil {
			t.Fatal(err)
		}

		if eff.GetSnapshot().GetTxnVerdicts()[id] != pb.Verdict_WON {
			continue
		}

		proof := make(verdictMap)
		if err := e.harvestProofVerdicts(tip, eff, proof); err != nil {
			t.Fatal(err)
		}

		if !proof[id].proven || proof[id].verdict != pb.Verdict_WON {
			continue
		}

		for _, ref := range eff.GetDeps() {
			bind, err := e.getEffect(logicalAddress("rows"), r(ref))
			if err != nil {
				t.Fatal(err)
			}

			if bind.GetTxnId() == id && bind.GetTxnBind() != nil {
				return r(ref)
			}
		}
	}

	t.Fatalf("node %d: missing proven WON bind for %s", e.NodeID(), id)

	return Tip{}
}

func TestPredicateLocalWinners(t *testing.T) {
	for _, tc := range []struct {
		name, second, external string
		peer                   bool
		schedule               string
	}{
		{"standalone", "b", "", false, ""},
		{"standalone-overlap", "a", "", false, ""},
		{"remote-in-flight-overlap", "b", "b", true, "published"},
		{"remote-in-flight", "b", "c", true, "published"},
		{"remote-fresh", "b", "c", true, "fresh"},
		{"idle-peer", "b", "", true, ""},
		{"remote-disjoint", "b", "c", true, "stale"},
		{"remote-overlap-first", "b", "a", true, "stale"},
		{"remote-overlap-second", "b", "b", true, "stale"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var links []*winnerTestLink

				count := 1
				if tc.peer {
					count = 2
				}

				engines := make([]*Engine, 0, count)
				for range count {
					e := NewEngine(EngineConfig{})
					defer func() {
						if err := e.Close(); err != nil {
							t.Error(err)
						}
					}()

					preSubscribe(e, "rows")
					engines = append(engines, e)
				}

				if tc.peer {
					for i, e := range engines {
						peer := engines[1-i]
						link := &winnerTestLink{t: t}
						link.peer = peer
						link.peerIDs = []pb.NodeID{peer.NodeID()}
						link.allRegionPeersReachable = true
						e.SetBroadcaster(link)
						links = append(links, link)
					}
				}

				seed := engines[0].NewContext()
				if err := seed.Emit(&pb.Effect{Key: []byte("rows"), Kind: &pb.Effect_Data{Data: keyedInsertRaw("seed", []byte("initial"))}}); err != nil {
					t.Fatal(err)
				}

				if err := seed.Flush(); err != nil {
					t.Fatal(err)
				}

				synctest.Wait()

				if tc.peer {
					for i, e := range engines {
						e.addPeerSubscriber(logicalAddress("rows"), engines[1-i].NodeID())
					}
				}

				a, idA := pendingRowInsert(t, engines[0], "a", "A")
				b, idB := pendingRowInsert(t, engines[0], tc.second, "B")

				var remote *Context
				if tc.external != "" && tc.schedule != "fresh" {
					remote, _ = pendingRowInsert(t, engines[1], tc.external, "C")
				}

				var remoteDone chan error

				if tc.schedule == "published" {
					link := links[1]
					link.sent, link.deliver = make(chan struct{}), make(chan struct{})

					remoteDone = make(chan error, 1)
					go func() { remoteDone <- remote.Flush() }()

					select {
					case <-link.sent:
					case err := <-remoteDone:
						t.Fatalf("remote bind never published: %v", err)
					}

					defer func() {
						select {
						case <-link.deliver:
						default:
							close(link.deliver)
						}
					}()
				}

				want := map[string]string{"seed": "initial"}

				var (
					firstBind Tip
					localB    error
				)

				for i, local := range []*Context{a, b} {
					row, id, val := "a", idA, "A"
					if i == 1 {
						row, id, val = tc.second, idB, "B"
					}

					err := local.Flush()
					if i == 1 {
						localB = err
					}

					synctest.Wait()

					if _, overlap := want[row]; overlap {
						if !errors.Is(err, ErrTxnAborted) {
							t.Fatalf("overlapping local writer: %v", err)
						}

						continue
					}

					if remoteDone != nil && row == tc.external && (errors.Is(err, ErrTxnAborted) || errors.Is(err, ErrTxnAmbiguous)) {
						continue
					}

					if err != nil {
						t.Fatalf("local writer %s: %v", val, err)
					}

					want[row] = val

					for j, e := range engines {
						tip := requireRowWinner(t, e, id)

						if j != 0 {
							continue
						}

						if i == 0 {
							firstBind = tip
						} else {
							ancestry := newCausalIndex(e, logicalAddress("rows"))
							if ancestry.reaches(tip, firstBind) || ancestry.reaches(firstBind, tip) {
								t.Fatal("local binds were causally ordered")
							}
						}
					}

					if remoteDone == nil {
						requireWinnerRows(t, engines, want)
					}
				}

				if tc.schedule == "fresh" {
					remote, _ = pendingRowInsert(t, engines[1], tc.external, "C")
				}

				if remote != nil {
					var err error

					if remoteDone != nil {
						close(links[1].deliver)

						err = <-remoteDone
					} else {
						err = remote.Flush()
					}

					synctest.Wait()

					if remoteDone != nil && tc.external == tc.second {
						t.Logf("contested row: local B=%v, remote C=%v", localB, err)

						var allowed []map[string]string

						delete(want, tc.external)

						for _, winner := range []string{"", "B", "C"} {
							// Each writer observed absence. At most one can win; an
							// ambiguous response permits either result for that writer.
							if !compatibleRowResult(localB, winner == "B") || !compatibleRowResult(err, winner == "C") {
								continue
							}

							state := maps.Clone(want)
							if winner != "" {
								state[tc.external] = winner
							}

							allowed = append(allowed, state)
						}

						requireWinnerRows(t, engines, allowed...)

						return
					}

					if _, overlap := want[tc.external]; overlap {
						if !errors.Is(err, ErrTxnAborted) {
							t.Errorf("overlapping remote conditional insert: %v", err)
						}
					} else if err != nil {
						t.Errorf("remote conditional insert: %v", err)
					} else {
						want[tc.external] = "C"
					}
				}

				requireWinnerRows(t, engines, want)
			})
		})
	}
}

func compatibleRowResult(err error, visible bool) bool {
	return errors.Is(err, ErrTxnAmbiguous) || visible && err == nil || !visible && errors.Is(err, ErrTxnAborted)
}
