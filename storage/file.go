package storage

import (
	"errors"
	"os"
	"path/filepath"
)

// WriteFile replaces a checkpoint under the caller's directory lock.
func WriteFile(dir, name string, data []byte) error {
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

	return SyncDirectory(dir)
}
