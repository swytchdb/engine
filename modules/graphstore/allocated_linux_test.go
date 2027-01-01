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
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func allocatedBytes(t *testing.T, dir string) int64 {
	t.Helper()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}

	var total int64

	for _, entry := range entries {
		info, err := os.Stat(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}

		total += info.Sys().(*syscall.Stat_t).Blocks * 512
	}

	return total
}

func TestGraphStoreAllocatedReuse(t *testing.T) {
	dir := t.TempDir()
	s := openTest(t, dir)
	putTest(t, s, "bounded", 0, []byte("base"))

	var first, last int64

	for i := uint64(1); i <= 300; i++ {
		putTest(t, s, "bounded", i, bytes.Repeat([]byte{byte(i)}, 512))

		c, err := s.Compact("bounded", []ID{{1, i - 1}})
		if err != nil {
			t.Fatal(err)
		}

		if err = c.Wait(); err != nil {
			t.Fatal(err)
		}

		if i == 100 {
			first = allocatedBytes(t, dir)
		}

		if i == 300 {
			last = allocatedBytes(t, dir)
		}
	}
	// WAL files recycle at their checkpoint high-water mark. Include their
	// allocated blocks, not just arena length or SQLite's logical page count.
	if last > first+(2<<20) {
		t.Fatalf("allocated growth: %d -> %d", first, last)
	}

	sh := s.shard("bounded")

	info, err := sh.data.Stat()
	if err != nil {
		t.Fatal(err)
	}

	if info.Size() > 4096 {
		t.Fatalf("bounded arena grew to %d", info.Size())
	}

	t.Logf("allocated bytes cycles100=%d cycles300=%d arena bytes=%d", first, last, info.Size())
}
