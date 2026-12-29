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
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestSetOnLocalEffectWaitsForInflightCallback(t *testing.T) {
	engine := NewEngine(EngineConfig{NodeID: 1})
	defer func() {
		if err := engine.Close(); err != nil {
			t.Fatalf("close engine: %v", err)
		}
	}()

	entered := make(chan struct{})
	release := make(chan struct{})

	engine.SetOnLocalEffect(func(Tip, *pb.Effect) {
		close(entered)
		<-release
	})

	fired := make(chan struct{})

	go func() {
		engine.fireLocalEffect(Tip{1, 1}, &pb.Effect{})
		close(fired)
	}()

	<-entered

	detached := make(chan struct{})

	go func() {
		engine.SetOnLocalEffect(nil)
		close(detached)
	}()

	select {
	case <-detached:
		t.Fatal("hook detached while its callback was still in flight")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	<-fired
	<-detached

	// Once detachment returns, later mints must not enter the old callback.
	engine.fireLocalEffect(Tip{1, 2}, &pb.Effect{})
}

func TestLocalPublicationOnlyAnnouncesHeads(t *testing.T) {
	for _, transactional := range []bool{false, true} {
		t.Run(map[bool]string{true: "bind", false: "ordinary"}[transactional], func(t *testing.T) {
			e := NewEngine(EngineConfig{NodeID: 1})
			defer closeTestEngine(t, e)

			for _, k := range []string{"read", "write"} {
				if err := e.Subscribe(k); err != nil {
					t.Fatal(err)
				}
			}

			var minted, published []Tip

			e.SetOnLocalMint(func(id Tip, eff *pb.Effect) {
				if eff.GetData() != nil || eff.GetNoop() != nil {
					minted = append(minted, id)
				}
			})
			e.SetOnLocalEffect(func(id Tip, eff *pb.Effect) {
				if eff.GetData() != nil || eff.GetNoop() != nil || eff.GetTxnBind() != nil {
					published = append(published, id)

					if (eff.GetTxnBind() != nil) != transactional {
						t.Errorf("unexpected publication %v", eff)
					}

					if !e.index.Contains("write").Contains(id) || transactional && !e.index.Contains("read").Contains(id) {
						t.Errorf("announced %v before all projections were published", id)
					}
				}
			})

			for _, commit := range []bool{false, true} {
				c := e.NewContext()
				minted = nil
				want := 2

				if transactional {
					c.BeginTx()

					if _, _, err := c.GetSnapshot("read"); err != nil {
						t.Fatal(err)
					}

					want++
				}

				for _, value := range []string{"first", "last"} {
					if err := c.Emit(scalarSet("write", value)); err != nil {
						t.Fatal(err)
					}
				}

				if len(minted) != want || len(published) != 0 {
					t.Fatalf("before flush: minted %v, published %v", minted, published)
				}

				for _, id := range minted {
					if eff, ok := e.effectCache.residentEffect(id); !ok || e.effectCache.containsProjection(string(eff.GetIKey()), id) {
						t.Fatalf("private record %v must be pinned without projection ownership", id)
					}
				}

				if !commit {
					c.Abort()

					continue
				}

				if err := c.Flush(); err != nil {
					t.Fatal(err)
				}

				if len(published) != 1 || !transactional && published[0] != minted[1] {
					t.Fatalf("wanted exactly the published head, got %v for records %v", published, minted)
				}
			}
		})
	}
}
