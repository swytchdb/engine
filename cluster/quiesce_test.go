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
