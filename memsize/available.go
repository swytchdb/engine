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

package memsize

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

// GetAvailableMemory returns the total memory available to this process.
// It checks (in order):
//  1. Cgroup v2 memory limit (containers)
//  2. Cgroup v1 memory limit (older containers)
//  3. Total system RAM via /proc/meminfo (Linux)
//  4. Fallback: estimate from runtime (all platforms)
func GetAvailableMemory() uint64 {
	if mem := getCgroupV2MemoryLimit(); mem > 0 {
		return mem
	}

	if mem := getCgroupV1MemoryLimit(); mem > 0 {
		return mem
	}

	if mem := getProcMemTotal(); mem > 0 {
		return mem
	}
	// Fallback: use Go's view of available memory
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	return m.Sys + 1024*1024*1024 // Sys + 1GB headroom estimate
}

// getCgroupV2MemoryLimit reads the cgroup v2 memory limit.
func getCgroupV2MemoryLimit() uint64 {
	data, err := os.ReadFile("/sys/fs/cgroup/memory.max")
	if err != nil {
		return 0
	}

	s := strings.TrimSpace(string(data))
	if s == "max" {
		return 0 // no limit set
	}

	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0
	}

	return v
}

// getCgroupV1MemoryLimit reads the cgroup v1 memory limit.
func getCgroupV1MemoryLimit() uint64 {
	data, err := os.ReadFile("/sys/fs/cgroup/memory/memory.limit_in_bytes")
	if err != nil {
		return 0
	}

	s := strings.TrimSpace(string(data))

	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0
	}
	// Cgroup v1 returns a huge number when no limit is set
	if v > uint64(1)<<62 {
		return 0
	}

	return v
}

// getProcMemTotal reads total memory from /proc/meminfo.
func getProcMemTotal() uint64 {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}

	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.HasPrefix(line, "MemTotal:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kb, err := strconv.ParseUint(fields[1], 10, 64)
				if err == nil {
					return kb * 1024
				}
			}
		}
	}

	return 0
}
