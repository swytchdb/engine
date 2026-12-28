package cluster

import (
	"errors"
	"runtime"
	"testing"
	"time"
)

func TestQuiesceReplication(t *testing.T) {
	h := new(EngineEffectHandler)
	if !h.accept() {
		t.Fatal("initial notification refused")
	}

	done := make(chan struct{})

	go func() { h.Quiesce(); close(done) }()

	deadline := time.Now().Add(5 * time.Second)

	for h.ingress.TryRLock() {
		h.ingress.RUnlock()

		if time.Now().After(deadline) {
			t.Fatal("drain did not start")
		}

		runtime.Gosched()
	}

	select {
	case <-done:
		t.Fatal("shutdown passed active ingestion")
	default:
	}

	if _, err := h.HandleOffsetNotify(nil); !errors.Is(err, errQuiesced) {
		t.Fatalf("notification during drain: %v", err)
	}

	h.ingress.RUnlock()
	<-done

	if _, err := h.HandleTransaction(nil, nil); !errors.Is(err, errQuiesced) {
		t.Fatalf("transaction after drain: %v", err)
	}
}
