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
	"errors"
	"fmt"
	"runtime"
	"runtime/metrics"
	"sync"
	"sync/atomic"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/durability"
	"github.com/swytchdb/engine/keytrie"
)

var errRecoveryMemory = errors.New("not enough free memory to recover state")

const recoveryMemoryWarning = "not enough free memory to recover state, please restart with more memory. Deleting storage and continuing in 30s"

type recoveryRun struct {
	cancel context.CancelCauseFunc
	count  atomic.Uint64
}

func (r *recoveryRun) checkMemory(target int64) {
	if target <= 0 {
		return
	}
	// Unlike heap/live (last GC), heap/objects includes allocations made by
	// recovery since the last collection. Sample without a stop-the-world read.
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(samples)

	if samples[0].Value.Uint64() > uint64(target) {
		r.cancel(errRecoveryMemory)
	}
}

// NewEngine preserves the original convenience constructor. Applications using
// DataDir should call OpenEngine to handle startup errors and cancellation.
// NewEngine panics if configured durable storage cannot be opened or recovered.
func NewEngine(cfg EngineConfig) *Engine {
	e, err := OpenEngine(context.Background(), cfg)
	if err != nil {
		panic(err)
	}

	return e
}

// OpenEngine restores local effects before returning an engine ready to serve.
// A data directory owns one identity. Restore its subscriptions and reserve
// effect IDs before any peer can send traffic to the new process.
func OpenEngine(ctx context.Context, cfg EngineConfig) (*Engine, error) {
	if cfg.ForceStart && cfg.DataDir == "" {
		return nil, fmt.Errorf("%w: force-start requires a data directory", errIncompleteParticipant)
	}
	e := newEngine(cfg)
	if cfg.DataDir == "" {
		e.startMemoryGovernor(e.memTarget)

		return e, nil
	}

	if err := e.openGraphTier(ctx, cfg.DataDir, cfg.ForceStart); err != nil {
		return nil, errors.Join(err, e.Close())
	}

	return e, nil
}

// A transient per-key edge set makes frontier construction independent of file
// and worker order. An edge can arrive before its vertex. This avoids repeatedly
// copying a growing tipset for a large hot key (quadratic recovery).
type recoveryShard struct {
	mu   sync.Mutex
	keys map[string]map[Tip]bool // true: present frontier candidate; false: consumed
}

func (e *Engine) restoreEffects(ctx context.Context, s *durability.Store, rn *recoveryRun) error {
	var shards [256]recoveryShard

	add := func(key []byte, id Tip, deps []*pb.EffectRef, extra *pb.EffectRef) {
		h := uint32(2166136261)
		for _, v := range key {
			h = (h ^ uint32(v)) * 16777619
		}

		sh := &shards[h%256]
		sh.mu.Lock()
		defer sh.mu.Unlock()

		if sh.keys == nil {
			sh.keys = make(map[string]map[Tip]bool)
		}

		k := string(key)

		tips := sh.keys[k]
		if tips == nil {
			tips = make(map[Tip]bool)
			sh.keys[k] = tips
		}

		if _, seen := tips[id]; !seen {
			tips[id] = true
		}

		for _, dep := range deps {
			tips[r(dep)] = false
		}

		if extra != nil {
			tips[r(extra)] = false
		}
	}

	err := s.Recover(ctx, 0, func(id durability.ID, data []byte) error {
		if rn.count.Add(1)%256 == 1 {
			rn.checkMemory(e.memTarget)
		}

		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}

		eff := new(pb.Effect)
		if err := UnmarshalEffect(data, eff); err != nil {
			return fmt.Errorf("decode effect %v: %w", id, err)
		}

		if err := e.effectCache.Put(id, eff); err != nil {
			return err
		}

		if bind := eff.GetTxnBind(); bind != nil && len(bind.GetKeys()) > 0 {
			for _, kb := range bind.GetKeys() {
				add(kb.GetKey(), id, kb.GetConsumedTips(), kb.GetNewTip())
			}
		} else if !transactionRecord(eff) {
			// A vintage log can end between data and bind. Keep data
			// available for bindings without consuming published history.
			add(eff.GetIKey(), id, eff.GetDeps(), nil)
		}

		return nil
	})
	if err != nil {
		return err
	}
	// Install complete frontiers in parallel; there is no serving or eviction
	// during this phase. Memory pressure still cancels the entire recovery.
	jobs := make(chan *recoveryShard)

	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for sh := range jobs {
				for key, candidates := range sh.keys {
					if ctx.Err() != nil {
						break
					}

					tips := make([]Tip, 0, 1)

					for id, live := range candidates {
						if live {
							tips = append(tips, id)
						}
					}

					if len(tips) > 0 {
						e.index.InsertInternal(key, nil, keytrie.NewTipSet(tips...))
						e.ownFilterAdd(key)
					}

					delete(sh.keys, key)

					if rn.count.Add(1)%256 == 1 {
						rn.checkMemory(e.memTarget)
					}
				}

				sh.keys = nil
			}
		})
	}

	for i := range shards {
		jobs <- &shards[i]
	}

	close(jobs)
	wg.Wait()

	if rn.count.Load() != 0 {
		rn.checkMemory(e.memTarget)
	}

	return context.Cause(ctx)
}
