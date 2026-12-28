//go:build unix

package graphstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func lockDirectory(dir string) (*os.File, error) { return lockPath(filepath.Join(dir, ".swytch.lock")) }

// LockEngineDirectory excludes concurrent startup and migration of one engine directory.
func LockEngineDirectory(dir string) (*os.File, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}

	return lockPath(filepath.Join(dir, ".swytch.lock"))
}

func lockPath(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}

	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()

		return nil, fmt.Errorf("data directory already in use: %w", err)
	}

	return f, nil
}

func SyncDirectory(path string) (err error) {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()

	return f.Sync()
}
