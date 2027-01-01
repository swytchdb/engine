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
	"testing"
	"testing/synctest"
	"time"
)

func TestGatherOverlappingBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d batchDispatch
		if d.begin(1) != nil {
			t.Fatal("idle dispatch waited")
		}

		first := d.begin(1)

		second := d.begin(1)
		if first == nil || second != first {
			t.Fatal("overlapping keys did not share a window")
		}

		time.Sleep(maxBatchWait - time.Nanosecond)

		select {
		case <-first.ready:
			t.Fatal("partial batch dispatched prematurely")
		default:
		}

		d.add(first, 1)
		time.Sleep(time.Nanosecond)
		synctest.Wait()

		select {
		case <-first.ready:
		default:
			t.Fatal("additional offer postponed the original deadline")
		}

		next := d.begin(1)
		for range batchOfferTarget - 2 {
			d.add(next, 1)
		}

		select {
		case <-next.ready:
			t.Fatal("batch released below target")
		default:
		}

		d.add(next, 1)

		select {
		case <-next.ready:
		default:
			t.Fatal("full batch waited for timer")
		}

		bytes := d.begin(1)
		d.add(bytes, batchChargeTarget-1)

		select {
		case <-bytes.ready:
		default:
			t.Fatal("byte target did not dispatch")
		}

		for range 5 {
			d.finish()
		}

		if d.begin(1) != nil {
			t.Fatal("drained container delayed next isolated request")
		}

		d.finish()
	})
}
