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
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func TestFetchExhaustionPreservesUnreachableHolder(t *testing.T) {
	pms := startNNodeCluster(t,
		[]EffectHandler{&recordingHandler{}, &recordingHandler{}, &recordingHandler{}},
		[]LogReader{newStaticLogReader(), newStaticLogReader(), newStaticLogReader()},
	)

	conns := pms[0].fetchConnsFor("\x00fetch")
	if len(conns) < 2 {
		t.Fatal("test requires multiple peer connections")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req := &pb.FetchRequest{Ref: &pb.EffectRef{NodeId: 42, Offset: 99}}
	if _, err := pms[0].fetchFromConns(ctx, req, conns); !errors.Is(err, effects.ErrEffectNotFound) {
		t.Fatalf("reachable holders with no effect: %v", err)
	}

	if err := conns[0].CloseWithError(0, "test unavailable holder"); err != nil {
		t.Fatal(err)
	}
	// The closed connection fails immediately; the surviving peers reply
	// missing afterward. Arrival order must not turn that into exhaustion.
	if _, err := pms[0].fetchFromConns(ctx, req, conns); err == nil || errors.Is(err, effects.ErrEffectNotFound) {
		t.Fatalf("unreachable holder classified as missing: %v", err)
	}
}
