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
	"bytes"
	"encoding/gob"
	"errors"
	"os"
	"path/filepath"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/storage"
)

type identity struct {
	ID       pb.NodeID
	Reserved uint64
}

// Preserve the checkpoint format used by existing installations. Reserved
// is inclusive. A restart skips the entire last allocation, even after a crash.
const reservationSize uint64 = 1 << 46

func registerIdentity() {
	effects.Hooks.StartupNodeID.Add(5, startupNodeID)
	effects.Hooks.StartupOffset.Add(5, startupOffset)
}

// Older installations kept these two fields in the membership checkpoint.
func readIdentity(dir string) (identity, error) {
	var id identity

	data, err := os.ReadFile(filepath.Join(dir, "identity"))
	if errors.Is(err, os.ErrNotExist) {
		data, err = os.ReadFile(filepath.Join(dir, "participant"))
	}

	if errors.Is(err, os.ErrNotExist) {
		return id, nil
	}

	if err != nil {
		return id, err
	}

	if err = gob.NewDecoder(bytes.NewReader(data)).Decode(&id); err != nil {
		return id, err
	}

	if id.ID == 0 || id.Reserved == 0 {
		return id, errors.New("missing stored node ID or offset reservation")
	}

	return id, nil
}

func startupNodeID(_ *effects.Engine, cfg effects.EngineConfig, current pb.NodeID) (pb.NodeID, error) {
	if cfg.DataDir == "" {
		return current, nil
	}

	id, err := readIdentity(filepath.Join(cfg.DataDir, "graphs"))
	if err != nil || id.ID == 0 {
		return current, err
	}

	return id.ID, nil
}

func startupOffset(e *effects.Engine, cfg effects.EngineConfig, current uint64) (uint64, error) {
	if cfg.DataDir == "" {
		return current, nil
	}

	dir := filepath.Join(cfg.DataDir, "graphs")

	id, err := readIdentity(dir)
	if err != nil {
		return current, err
	}

	if id.ID != 0 && id.ID != e.NodeID() {
		return current, errors.New("stored offset belongs to another node")
	}

	base := max(current, id.Reserved)
	if base > ^uint64(0)-reservationSize {
		return current, errors.New("effect sequence exhausted")
	}

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(identity{ID: e.NodeID(), Reserved: base + reservationSize}); err != nil {
		return current, err
	}

	return base, storage.WriteFile(dir, "identity", buf.Bytes())
}
