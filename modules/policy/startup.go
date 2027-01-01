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

package policy

import (
	"context"
	"errors"
	"log/slog"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func (s *runtimeState) start(e *effects.Engine) error {
	ctx := s.startup.Context
	for {
		err := s.acquire(e)
		if err == nil {
			s.ready.Store(true)

			return nil
		}

		if errors.Is(err, ErrIneligible) {
			return err
		}

		slog.Warn("policy: waiting for cluster configuration", "error", err)

		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// Even recovered subscriptions must exchange frontiers with the cluster
// before application replication opens.
func (s *runtimeState) acquire(e *effects.Engine) error {
	view := s.topology.Load()
	if view == nil {
		return effects.ErrBootstrapIncomplete
	}

	var peers []pb.NodeID

	for id, participant := range *view {
		if id != s.id && participant.Connected {
			peers = append(peers, id)
		}
	}

	if len(*view) > 1 && len(peers) == 0 {
		return effects.ErrBootstrapIncomplete
	}

	for _, key := range []string{s.cluster, s.keys, s.placement} {
		if err := e.RefreshSubscription(key, peers); err != nil {
			return err
		}
	}

	ctx := e.NewReadOnlyContext()
	if _, err := s.safety(ctx); err != nil {
		return err
	}

	deployment, _, err := ctx.GetSnapshot(s.placement)
	if err != nil {
		return err
	}

	return s.checkLocation(deployment)
}

func (s *runtimeState) safety(ctx *effects.Context) (*safetyView, error) {
	cluster, _, err := ctx.GetSnapshot(s.cluster)
	if err != nil {
		return defaults, err
	}

	keys, _, err := ctx.GetSnapshot(s.keys)
	if err != nil {
		return defaults, err
	}

	mode, err := ClusterSafetyMode(cluster)
	if err != nil {
		return defaults, nil
	}

	return &safetyView{mode: mode, overrides: keys}, nil
}
