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

// Package migration reads the SWYTCH01 effect files used before graph storage.
package migration

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
)

const (
	fileCount     = 64
	formatVersion = 1
	entrySize     = 64
	published     = 1
)

// ID is the original node and effect offset.
type ID = [2]uint64

type bucket struct{ node, index uint64 }

// Read visits each published record under the caller's exclusive data directory
// lock. Calls may run concurrently across files. The mapped bytes are read-only
// and valid only during the call. A failed import must discard partial results.
func Read(ctx context.Context, dir string, visit func(ID, []byte) error) error {
	files, err := inventory(ctx, dir)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	// Each worker owns a mapping until all callbacks for that file return.
	jobs := make(chan bucket)

	var wg sync.WaitGroup
	for range min(len(files), runtime.GOMAXPROCS(0)) {
		wg.Go(func() {
			for b := range jobs {
				if err := b.read(ctx, files[b], visit); err != nil {
					cancel(fmt.Errorf("migrate %s: %w", files[b], err))

					return
				}
			}
		})
	}

send:
	for b := range files {
		select {
		case jobs <- b:
		case <-ctx.Done():
			break send
		}
	}

	close(jobs)
	wg.Wait()

	return context.Cause(ctx)
}

func inventory(ctx context.Context, dir string) (map[bucket]string, error) {
	nodes, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	files := make(map[bucket]string)

	for _, node := range nodes {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}

		if !node.IsDir() {
			continue
		}

		n, err := strconv.ParseUint(node.Name(), 10, 64)
		if err != nil {
			continue
		}

		path := filepath.Join(dir, node.Name())

		entries, err := os.ReadDir(path)
		if err != nil {
			return nil, err
		}

		for _, f := range entries {
			name, ok := strings.CutSuffix(f.Name(), ".swytch")
			if f.IsDir() || !ok {
				continue
			}

			v, err := strconv.ParseUint(name, 10, 64)
			if err != nil || v >= fileCount {
				return nil, fmt.Errorf("invalid durability filename: %s", f.Name())
			}

			b := bucket{n, v}
			if _, duplicate := files[b]; duplicate {
				return nil, errors.New("duplicate durability bucket")
			}

			files[b] = filepath.Join(path, f.Name())
		}
	}

	return files, nil
}

func (b bucket) read(ctx context.Context, path string, visit func(ID, []byte) error) (err error) {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()

	st, err := f.Stat()
	if err != nil {
		return err
	}

	if st.Size() < 4096 {
		return errors.New("truncated durability header")
	}

	if st.Size() > math.MaxInt {
		return fmt.Errorf("mapping too large: %d", st.Size())
	}

	data, err := mapFile(f, int(st.Size()))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, unmapFile(data)) }()

	// The header is little-endian. The marker and TOC words were native-endian.
	header := binary.LittleEndian.Uint64

	word := binary.NativeEndian.Uint64
	if string(data[:8]) != "SWYTCH01" || header(data[8:]) != formatVersion || word(data[48:]) != 0x0102030405060708 {
		return errors.New("unsupported durability format")
	}

	size := uint64(len(data))

	block := header(data[16:])
	if block < 4096 || block > 1<<20 || block%uint64(os.Getpagesize()) != 0 || size < 2*block {
		return errors.New("invalid allocation boundary")
	}

	if header(data[24:]) != b.node || header(data[32:]) != b.index || header(data[40:]) != fileCount {
		return errors.New("durability identity mismatch")
	}

	seen := make(map[uint64]struct{})

	var previous uint64
	for page := block; page != 0; page = word(data[page:]) {
		if page <= previous || page%block != 0 || page > size-block {
			return errors.New("invalid TOC page")
		}

		previous = page

		for pos := page + entrySize; pos < page+block; pos += entrySize {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}

			entry := data[pos : pos+entrySize]
			if word(entry) != published {
				continue
			}

			offset, p, n, allocated := word(entry[8:]), word(entry[16:]), word(entry[24:]), word(entry[32:])
			if offset%fileCount != b.index || p%block != 0 || allocated == 0 || allocated%block != 0 || n > allocated || p > size || allocated > size-p {
				return errors.New("invalid published TOC entry")
			}

			if _, exists := seen[offset]; exists {
				return errors.New("duplicate published effect")
			}

			seen[offset] = struct{}{}

			id := ID{b.node, offset}

			payload := data[p : p+n : p+n]
			if uint64(recordChecksum(offset, p, n, allocated, payload)) != word(entry[40:]) {
				return fmt.Errorf("corrupt effect %v", id)
			}

			if err := visit(id, payload); err != nil {
				return err
			}
		}
	}

	return nil
}

func recordChecksum(offset, pos, size, allocated uint64, data []byte) uint32 {
	var metadata [32]byte
	binary.LittleEndian.PutUint64(metadata[0:], offset)
	binary.LittleEndian.PutUint64(metadata[8:], pos)
	binary.LittleEndian.PutUint64(metadata[16:], size)
	binary.LittleEndian.PutUint64(metadata[24:], allocated)

	return crc32.Update(crc32.ChecksumIEEE(metadata[:]), crc32.IEEETable, data)
}
