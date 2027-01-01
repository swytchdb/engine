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

import "testing"

// Snapshot creation is driven by new history, independently of how quickly
// writes arrive. Repeated reads of the resulting snapshot need no new snapshot.
func TestStateSnapshotsFollowHistoryCount(t *testing.T) {
	e := newTestEngine(nil)
	defer func() { _ = e.Close() }()

	preSubscribe(e, "a", "b")

	for _, key := range []string{"a", "a", "b", "a"} {
		for range 8 {
			historicalTestWrite(t, e, map[string]string{key: "value"}, false)
		}

		c := e.NewContext()

		got, _, err := c.GetSnapshot(key)
		if err != nil || string(got.GetScalar().GetRaw()) != "value" {
			t.Fatalf("read: value=%v err=%v", got, err)
		}

		ck := c.keys[logicalAddress(key)]
		if ck == nil {
			t.Fatalf("key %q: accumulated history did not create a snapshot", key)
		}

		eff, ok := ck.pendingEffect()
		if !ok || eff.GetSnapshot().GetState() == nil {
			t.Fatal("expected a state snapshot")
		}

		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}

		for range 3 {
			if _, _, err := c.GetSnapshot(key); err != nil {
				t.Fatal(err)
			}

			if len(c.keys) != 0 {
				t.Fatal("unchanged state created another snapshot")
			}
		}

		c.Abort()
	}
}

func TestSnapshotThresholdIgnoresOtherBindKeys(t *testing.T) {
	e := NewEngine(EngineConfig{})
	defer func() { _ = e.Close() }()

	keys := []string{"a", "b", "c", "d", "e", "f"}

	historicalTestWrite(t, e, map[string]string{"a": "1", "b": "2", "c": "3", "d": "4", "e": "5", "f": "6"}, true)
	before := e.index.Contains("a")

	c := e.NewContext()
	defer c.Abort()

	c.BeginTx()

	values, err := c.GetSnapshots(keys)
	if err != nil {
		t.Fatal(err)
	}

	if string(values[0].GetScalar().GetRaw()) != "1" {
		t.Fatalf("read a: %v", values[0])
	}

	if after := e.index.Contains("a"); !after.ContainsAll(before.Tips()) {
		t.Fatal("one write on a triggered compaction because its transaction also touched other keys")
	}
}
