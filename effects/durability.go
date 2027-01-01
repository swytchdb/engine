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

	pb "github.com/swytchdb/engine/cluster/proto"
)

// NewEngine panics if module initialization or startup fails.
// Use OpenEngine to handle those errors.
func NewEngine(cfg EngineConfig) *Engine {
	e, err := OpenEngine(context.Background(), cfg)
	if err != nil {
		panic(err)
	}

	return e
}

// OpenEngine runs startup filters before starting modules and serving traffic.
func OpenEngine(ctx context.Context, cfg EngineConfig) (*Engine, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if cfg.Location != nil && len(cfg.Location) == 0 {
		return nil, errors.New("location must be nonempty")
	}

	e := newEngineBase()

	var err error

	cfg = Hooks.ModInit.Apply(cfg, func(init func(*Engine, EngineConfig) (EngineConfig, error), current EngineConfig) EngineConfig {
		if err != nil {
			return current
		}

		next, initErr := init(e, current)
		err = initErr

		return next
	})

	if err != nil {
		return nil, errors.Join(err, e.Close())
	}

	e.configure(cfg)

	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, e.Close())
	}

	if cfg.NodeID != 0 {
		e.nodeID = cfg.NodeID
	}

	e.nodeID = Hooks.StartupNodeID.Apply(e.nodeID, func(filter NodeIDFilter, current pb.NodeID) pb.NodeID {
		if err != nil {
			return current
		}

		next, failure := filter(e, cfg, current)
		err = failure

		return next
	})
	if err == nil && e.nodeID == 0 {
		err = errors.New("invalid startup node ID")
	}

	offset := Hooks.StartupOffset.Apply(uint64(0), func(filter OffsetFilter, current uint64) uint64 {
		if err != nil {
			return current
		}

		next, failure := filter(e, cfg, current)
		err = failure

		return next
	})
	if err == nil && offset == ^uint64(0) {
		err = errors.New("startup offset exhausted")
	}

	if err != nil {
		return nil, errors.Join(err, e.Close())
	}

	e.nextOff.Store(offset)
	e.temporal.firstEpoch = sampleEpoch(offset + 1)

	Hooks.ModStart.Run(func(start func(*Engine) error) {
		if err == nil {
			err = start(e)
		}
	})

	if err != nil {
		return nil, errors.Join(err, e.Close())
	}

	e.startMemoryGovernor(e.memTarget)

	return e, nil
}
