// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/modules/graphstore"
)

// Older stores placed application graphs in a numbered namespace. Freeze that
// selection on first open so later writes to any key cannot change visibility.
func (e *Engine) loadStorageNamespace(dir string) error {
	path := filepath.Join(dir, "namespace")

	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		const key = keytrie.LogicalKeyPrefix + "__swytch:epoch"

		tips, err := e.tier.store.Frontier(key)
		if err != nil {
			return err
		}

		data = make([]byte, 8)

		if len(tips) > 0 {
			e.index.InsertInternal(key, nil, keytrie.NewTipSet(tips...))
			e.ownFilterAdd(key)

			ls, _ := e.index.LoadOrStoreDataInternal(key, &leafState{})
			if _, err := e.readGraph(key, ls); err != nil {
				return err
			}

			state, _, err := e.reconstructWithView(key, tips, "", &snapshotReadView{historical: true})
			if err != nil {
				return err
			}

			binary.BigEndian.PutUint64(data, uint64(state.GetScalar().GetIntVal()))
		}

		if err := writeStorageNamespace(dir, data); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}

	if len(data) != 8 {
		return fmt.Errorf("invalid storage namespace length %d", len(data))
	}

	if binary.BigEndian.Uint64(data) != 0 {
		e.tier.legacyNamespace = "\x02" + string(data)
	}

	return nil
}

// The engine directory lock serializes upgrades. Publish the selection before
// admitting writes, including when reopening after an interrupted upgrade.
func writeStorageNamespace(dir string, data []byte) error {
	return writeTierFile(dir, "namespace", data)
}

func writeTierFile(dir, name string, data []byte) error {
	path := filepath.Join(dir, name)

	f, err := os.OpenFile(path+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}

	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}

	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}

	if err = os.Rename(path+".tmp", path); err != nil {
		return err
	}

	return graphstore.SyncDirectory(dir)
}

func (t *diskTier) storageAddress(key string) string {
	if t.legacyNamespace == "" || strings.HasPrefix(keytrie.LogicalKeyString(key), "__swytch:") {
		return key
	}

	return t.legacyNamespace + key
}

func unpackStorageAddress(address string) string {
	if len(address) >= 9 && address[0] == 2 {
		return address[9:]
	}

	return address
}
