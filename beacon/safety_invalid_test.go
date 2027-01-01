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

package beacon

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/swytchdb/engine/modules/policy"
)

func TestRuntimeRestartsWithInvalidSafetyConfiguration(t *testing.T) {
	for _, key := range []string{policy.ClusterSafetyKey, policy.KeySafetyKey} {
		t.Run(key, func(t *testing.T) {
			dir := t.TempDir()

			first, err := NewRuntime(t.Context(), RuntimeConfig{DataDir: dir, MemoryLimit: 256 << 20})
			if err != nil {
				t.Fatal(err)
			}

			e := first.Engine

			t.Cleanup(func() {
				if err := first.Stop(); err != nil {
					t.Error(err)
				}
			})
			emitSafetyTest(t, e, policy.ClusterSafetyKey, "", "unsafe")
			emitSafetyTest(t, e, policy.KeySafetyKey, "sessions::*", "unsafe")

			field := ""
			if key == policy.KeySafetyKey {
				field = "sessions::*"
			}

			emitSafetyTest(t, e, key, field, "typo")

			if err := first.Stop(); err != nil {
				t.Fatal(err)
			}

			rt, err := NewRuntime(t.Context(), RuntimeConfig{DataDir: dir, MemoryLimit: 256 << 20})
			if err != nil {
				t.Fatalf("invalid recovered policy prevented startup: %v", err)
			}

			t.Cleanup(func() {
				if err := rt.Stop(); err != nil {
					t.Error(err)
				}
			})

			for _, applicationKey := range []string{"other", "sessions::a"} {
				if got := policy.SafetyModeForKey(rt.Engine, applicationKey); got != policy.SafeMode {
					t.Fatalf("startup policy for %s = %s, want safe", applicationKey, got)
				}
			}

			// A correction to the restored key must resume normal policy updates.
			emitSafetyTest(t, rt.Engine, key, field, "unsafe")
			waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.UnsafeMode, "sessions::a": policy.UnsafeMode})
		})
	}
}

func TestRuntimeJoinsWithInvalidSafetyConfiguration(t *testing.T) {
	for _, async := range []bool{false, true} {
		for _, key := range []string{policy.ClusterSafetyKey, policy.KeySafetyKey} {
			t.Run(fmt.Sprintf("async=%t/%s", async, key), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()

				first, address := startInvalidSafetyRuntimeTest(t, ctx, "", false)
				emitSafetyTest(t, first.Engine, policy.ClusterSafetyKey, "", "unsafe")
				emitSafetyTest(t, first.Engine, policy.KeySafetyKey, "sessions::*", "unsafe")
				waitSafetyTest(t, first.Engine, map[string]policy.SafetyMode{"other": policy.UnsafeMode, "sessions::a": policy.UnsafeMode})

				field := ""
				if key == policy.KeySafetyKey {
					field = "sessions::*"
				}

				emitSafetyTest(t, first.Engine, key, field, "typo")
				second, _ := startInvalidSafetyRuntimeTest(t, ctx, address, async)
				joined := make(chan struct{})

				go func() {
					second.joinWG.Wait()
					close(joined)
				}()

				select {
				case <-joined:
				case <-ctx.Done():
					t.Fatal("asynchronous join did not finish")
				}

				for _, rt := range []*Runtime{first, second} {
					waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.SafeMode, "sessions::a": policy.SafeMode})
				}

				// Defaults alone cannot prove that an async join kept its watcher.
				// Repair on the peer and require both subscriptions to apply it.
				emitSafetyTest(t, first.Engine, key, field, "unsafe")

				for _, rt := range []*Runtime{first, second} {
					waitSafetyTest(t, rt.Engine, map[string]policy.SafetyMode{"other": policy.UnsafeMode, "sessions::a": policy.UnsafeMode})
				}
			})
		}
	}
}

func startInvalidSafetyRuntimeTest(t *testing.T, ctx context.Context, join string, async bool) (*Runtime, string) {
	t.Helper()

	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	port := listener.LocalAddr().(*net.UDPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	address := fmt.Sprintf("127.0.0.1:%d", port)
	if join == "" {
		join = address
	}

	rt, err := NewRuntime(ctx, RuntimeConfig{
		ClusterPassphrase: t.Name(), ClusterPort: port, AdvertiseAddr: address, JoinAddr: join, AsyncJoin: async,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := rt.Stop(); err != nil {
			t.Error(err)
		}
	})

	return rt, address
}
