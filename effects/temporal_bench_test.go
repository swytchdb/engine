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
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// Generate real effects with Context, including a cross-node witness, before
// benchmarking the affected cached-history and interactive snapshot paths.
func BenchmarkTemporalEngine(b *testing.B) {
	for _, workload := range []string{"CachedLocal", "CachedRemote", "ContextSnapshot", "ContextWrite", "ContextWriteBind"} {
		b.Run(workload, func(b *testing.B) {
			e := NewEngine(EngineConfig{Modules: TestPermissiveModules()})
			source := NewEngine(EngineConfig{Modules: TestPermissiveModules()})

			b.Cleanup(func() {
				if err := source.Close(); err != nil {
					b.Error(err)
				}

				if err := e.Close(); err != nil {
					b.Error(err)
				}
			})

			if err := e.ensureSubscribed(logicalAddress("witness")); err != nil {
				b.Fatal(err)
			}

			var remote Tip

			source.SetOnLocalMint(func(tip Tip, effect *pb.Effect) {
				wire, err := MarshalEffect(effect)
				if err != nil {
					b.Fatal(err)
				}

				if _, err := e.HandleRemote(BuildOffsetNotify(source.NodeID(), tip, effect, wire, context.Background())); err != nil {
					b.Fatal(err)
				}

				if effect.GetData() != nil {
					remote = tip
				}
			})

			write := func(engine *Engine, key string, transactional bool) (Tip, error) {
				c := engine.NewContext()
				if transactional {
					c.BeginTx()
				}

				if err := c.Emit(&pb.Effect{Key: []byte(key), Kind: &pb.Effect_Data{Data: scalarInsertRaw([]byte("value"))}}); err != nil {
					return Tip{}, err
				}

				tip := c.keys[logicalAddress(key)].lastOffset

				return tip, c.Flush()
			}
			if _, err := write(source, "witness", false); err != nil {
				b.Fatal(err)
			}

			local, err := write(e, "witness", false)
			if err != nil {
				b.Fatal(err)
			}

			localEffect, err := e.getEffect("witness", local)
			if err != nil || len(localEffect.GetDeps()) == 0 {
				b.Fatalf("missing real witness dependency: %v", err)
			}

			if _, err := e.getEffect("witness", remote); err != nil {
				b.Fatal(err)
			}

			var workers atomic.Uint64

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(p *testing.PB) {
				key := fmt.Sprintf("worker-%d", workers.Add(1))

				for p.Next() {
					var err error

					switch workload {
					case "CachedLocal":
						_, err = e.getEffect("witness", local)
					case "CachedRemote":
						_, err = e.getEffect("witness", remote)
					case "ContextSnapshot":
						c := e.NewContext()
						c.BeginTx()

						var got *pb.ReducedEffect

						got, _, err = c.GetSnapshot("witness")
						if err == nil && string(got.GetScalar().GetRaw()) != "value" {
							b.Error("incorrect snapshot value")
						}

						c.Abort()
					case "ContextWrite", "ContextWriteBind":
						_, err = write(e, key, workload == "ContextWriteBind")
					}

					if err != nil {
						b.Error(err)

						return
					}
				}
			})
		})
	}
}
