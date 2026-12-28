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
