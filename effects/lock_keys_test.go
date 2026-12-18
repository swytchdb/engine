package effects

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestLockKeysStripeCollision(t *testing.T) {
	e := new(Engine)
	seen := make(map[*sync.Mutex]string)

	for i := range len(e.locks) + 1 {
		k := fmt.Sprintf("index:%d", i)

		stripe := e.GetLock(k)
		if other, ok := seen[stripe]; ok {
			done := make(chan func(), 1)
			go func() { done <- e.LockKeys([]string{k, other}) }()

			select {
			case unlock := <-done:
				if stripe.TryLock() {
					t.Fatal("stripe was not locked")
				}

				unlock()

				if !stripe.TryLock() {
					t.Fatal("stripe was not released")
				}
				stripe.Unlock()
			case <-time.After(2 * time.Second):
				t.Fatalf("deadlocked on keys %q and %q sharing a stripe", k, other)
			}

			return
		}

		seen[stripe] = k
	}

	t.Fatal("no colliding keys found")
}
