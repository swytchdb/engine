//go:build windows

package graphstore

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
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

	var overlapped windows.Overlapped

	err = windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlapped)
	if err != nil {
		_ = f.Close()

		return nil, fmt.Errorf("data directory already in use: %w", err)
	}

	return f, nil
}

func SyncDirectory(string) error { return nil }
