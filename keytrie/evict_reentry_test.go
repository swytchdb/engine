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

package keytrie

import (
	"testing"
	"time"
)

func TestReadsProceedDuringEviction(t *testing.T) {
	c := NewCritbit[int]()
	defer closeTestTrie(t, c)

	started, resume := make(chan struct{}), make(chan struct{})

	c.SetEvictHooks(func(key string) bool { return key == "victim" }, nil, nil)
	c.SetEvictDetachInternal(func(string, *int) bool {
		close(started)
		<-resume

		return true
	})

	tips, value := NewTipSet(tip(1)), 42
	c.Insert("stable", nil, tips)
	c.LoadOrStoreData("stable", &value)
	c.Insert("victim", nil, NewTipSet(tip(2)))

	evicted := make(chan bool, 1)
	go func() { evicted <- c.EvictBounded() }()

	select {
	case <-started:
	case <-evicted:
		t.Fatal("eviction skipped detach")
	}

	done := make(chan bool, 1)

	go func() {
		data, loaded := c.LoadOrStoreData("stable", new(int))
		key, found, _ := c.FirstWithPrefix("sta", false)

		var count int

		c.RangePrefix("sta", func(string) bool {
			count++

			return true
		})

		done <- c.Pin("stable") && c.Unpin("stable") && loaded && data == &value && found && key == "stable" && count == 1 &&
			c.DataInternal(LogicalKeyPrefix+"stable") == &value && c.LoadData("stable") == &value &&
			c.Contains("stable") == tips
	}()

	select {
	case ok := <-done:
		if !ok {
			t.Error("reads lost the stable key during eviction")
		}
	case <-time.After(5 * time.Second):
		t.Error("read waited for eviction")
	}

	close(resume)

	if !<-evicted {
		t.Fatal("victim survived eviction")
	}
}

func TestPinDuringEvictionSeesDetachDecision(t *testing.T) {
	for _, allow := range []bool{false, true} {
		c := NewCritbit[int]()

		t.Cleanup(func() { closeTestTrie(t, c) })

		started, resume := make(chan struct{}), make(chan struct{})

		c.SetEvictDetachInternal(func(string, *int) bool {
			close(started)
			<-resume

			return allow
		})
		c.Insert("key", nil, NewTipSet(tip(1)))

		evicted := make(chan bool)
		go func() { evicted <- c.EvictBounded() }()

		<-started

		pinned := make(chan bool)
		go func() { pinned <- c.Pin("key") }()

		close(resume)

		if got, held := <-evicted, <-pinned; got != allow || held == allow {
			t.Fatalf("allow=%t, eviction=%t pin=%t", allow, got, held)
		}

		if !allow && !c.Unpin("key") {
			t.Fatal("lost hold after eviction veto")
		}
	}
}

func TestEvictionYieldsToActiveInsert(t *testing.T) {
	c := NewCritbit[int]()
	defer closeTestTrie(t, c)

	started, resume := make(chan struct{}), make(chan struct{})

	c.SetEvictHooks(func(key string) bool {
		if key == "new" {
			close(started)
			<-resume
		}

		return true
	}, nil, nil)
	c.Insert("old", nil, NewTipSet(tip(1)))

	done := make(chan struct{})

	go func() {
		c.Insert("new", nil, NewTipSet(tip(2)))
		close(done)
	}()

	<-started

	evicted := make(chan bool, 1)
	go func() { evicted <- c.EvictBounded() }()

	select {
	case ok := <-evicted:
		if ok {
			t.Error("eviction ran during active insertion")
		}
	case <-time.After(5 * time.Second):
		t.Error("eviction waited for insertion")
	}

	close(resume)
	<-done

	if c.Size() != 2 || !c.EvictBounded() {
		t.Fatal("expected a successful retry after the insert")
	}
}

func TestEvictionCallbacksCanEvict(t *testing.T) {
	for _, hook := range []string{"notify", "refDelta"} {
		t.Run(hook, func(t *testing.T) {
			c := NewCritbit[struct{}]()

			t.Cleanup(func() { closeTestTrie(t, c) })

			c.Insert("a", nil, NewTipSet(tip(1)))
			c.Insert("b", nil, NewTipSet(tip(2)))

			nested := false
			reenter := func() {
				if !nested {
					nested = true

					c.EvictBatch(1)
				}
			}

			if hook == "notify" {
				c.SetEvictHooks(nil, func(string, []EffectRef, *struct{}) { reenter() }, nil)
			} else {
				c.SetRefDelta(func(_, _ []EffectRef, _ *struct{}) { reenter() })
			}

			done := make(chan struct{})

			go func() {
				c.EvictBatch(1)
				close(done)
			}()

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("eviction callback deadlocked while re-entering eviction")
			}

			if !nested || c.Size() != 0 {
				t.Fatalf("nested eviction did not remove both keys: size=%d", c.Size())
			}
		})
	}
}
