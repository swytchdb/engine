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

package graphstore

import (
	"sync"
	"time"
)

// BoundedBatchingEnabled lets overlapping writes gather for up to 2 ms before
// dispatch. Both settings coalesce queued updates and group physical commits.
const BoundedBatchingEnabled = false

// Each physical container shares one gathering window among overlapping key
// batches. The first batch on an idle container has no one to gather with.
type batchDispatch struct {
	mu          sync.Mutex
	ready       []func()
	active      int
	outstanding int
	gathering   *dispatchWindow
}
type dispatchWindow struct {
	ready  chan struct{}
	timer  *time.Timer
	offers int
	bytes  int64
}

const (
	maxBatchWait      = 2 * time.Millisecond
	batchChargeTarget = 64 << 10
	batchOfferTarget  = 32
)

// begin registers one batch; finish releases it after its physical operation.
func (d *batchDispatch) begin(charge int64) *dispatchWindow {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.outstanding++
	if d.outstanding == 1 {
		return nil
	}

	w := d.gathering
	if w == nil {
		if charge >= batchChargeTarget {
			return nil
		}

		w = &dispatchWindow{ready: make(chan struct{})}
		d.gathering = w
		w.timer = time.AfterFunc(maxBatchWait, func() {
			d.mu.Lock()
			defer d.mu.Unlock()

			if d.gathering == w {
				d.release(w)
			}
		})
	}

	d.count(w, charge)

	return w
}

func (d *batchDispatch) add(w *dispatchWindow, charge int64) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.gathering == w {
		d.count(w, charge)
	}
}

func (d *batchDispatch) count(w *dispatchWindow, charge int64) {
	w.offers++

	w.bytes += charge
	if w.offers >= batchOfferTarget || w.bytes >= batchChargeTarget {
		w.timer.Stop()
		d.release(w)
	}
}

func (d *batchDispatch) release(w *dispatchWindow) {
	d.gathering = nil

	close(w.ready)
}

func (d *batchDispatch) finish() {
	d.mu.Lock()
	d.outstanding--
	d.mu.Unlock()
}

// Each shard can have one metadata batch committing and another preparing.
// Other admitted keys stay in the queue, charged to their admission lanes.
// Only the scheduler bookkeeping is shared; key work runs outside the lock.
func (s *batchDispatch) schedule(job func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.active < 2*metadataBatch {
		s.active++
		go s.run(job)

		return
	}

	s.ready = append(s.ready, job)
}

func (s *batchDispatch) run(job func()) {
	for {
		job()
		s.mu.Lock()
		if len(s.ready) == 0 {
			s.active--
			s.mu.Unlock()

			return
		}

		job = s.ready[0]
		s.ready[0] = nil

		s.ready = s.ready[1:]
		if len(s.ready) == 0 {
			s.ready = nil
		}
		s.mu.Unlock()
	}
}
