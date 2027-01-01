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
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"
)

// Verify the actual database transaction is shared across two waiting keys.
func TestSharedWALCommit(t *testing.T) {
	s := openTest(t, t.TempDir())
	sh := s.shard("a")
	started, release := make(chan struct{}), make(chan struct{})

	done := make(chan error, 3)

	go func() {
		done <- sh.transaction(func(*sql.Tx) error {
			close(started)
			<-release

			return nil
		})
	}()

	<-started

	results := make(chan *sql.Tx, 2)

	for _, key := range []string{"one", "two"} {
		go func() {
			done <- sh.transaction(func(tx *sql.Tx) error {
				results <- tx

				_, err := tx.Exec("INSERT INTO graphs VALUES(?,1,0,X'')", []byte(key))

				return err
			})
		}()
	}

	deadline := time.Now().Add(3 * time.Second)

	for {
		sh.group.Lock()
		n := len(sh.group.queue)
		sh.group.Unlock()

		if n == 2 {
			break
		}

		if time.Now().After(deadline) {
			close(release)
			t.Fatal("writers did not queue")
		}

		time.Sleep(time.Millisecond)
	}

	close(release)

	for range 3 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}

	first, second := <-results, <-results

	if first != second {
		t.Fatal("keys used separate SQLite transactions")
	}
}

// A dirty lane must still charge an oversized write after its worker dequeues it.
func TestOutstandingIncludesInflight(t *testing.T) {
	s := openTest(t, t.TempDir())
	key := "inflight"
	entered, release := make(chan struct{}), make(chan struct{})

	resumed := false
	defer func() {
		if !resumed {
			close(release)
		}
	}()

	s.shard(key).stage = func(k, phase string) {
		if k == key && phase == "reserved" {
			close(entered)
			<-release
		}
	}

	first, err := s.Append(key, []Record{{ID: ID{1, 1}, Data: make([]byte, maxLaneBytes+1)}})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("write did not reach the arena")
	}

	if pending := s.PendingWrite(key); pending != first || pending.Ready() {
		t.Fatal("in-flight batch missing from key work")
	}

	n, charged := s.Outstanding()
	if n != 1 || charged <= maxLaneBytes {
		t.Fatal(n, charged)
	}

	done := make(chan error, 1)

	started := make(chan struct{})
	go func() { close(started); _, err := s.Publish(key, []ID{{1, 1}}); done <- err }()

	<-started

	select {
	case err := <-done:
		t.Fatalf("second admission returned before oversized write completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(release)

	resumed = true

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	if s.PendingWrite(key) != nil {
		t.Fatal("idle key retained a completed batch")
	}

	if n, charged := s.Outstanding(); n != 0 || charged != 0 {
		t.Fatal(n, charged)
	}
}

func TestFrontierBeforeFirstAppend(t *testing.T) {
	s := openTest(t, t.TempDir())
	key, tip := "new", ID{2, 1}

	first, err := s.Publish(key, []ID{tip})
	if err != nil {
		t.Fatal(err)
	}

	if err := first.Wait(); err != nil {
		t.Fatal(err)
	}

	if got, err := s.Frontier(key); err != nil || len(got) != 1 || got[0] != tip {
		t.Fatalf("frontier before append %v: %v", got, err)
	}

	write, err := s.Append(key, []Record{{ID: tip, Data: []byte("value")}})
	if err != nil {
		t.Fatal(err)
	}

	if err := write.Wait(); err != nil {
		t.Fatal(err)
	}

	records, got, err := s.Read(key)
	if err != nil || len(got) != 1 || got[0] != tip || len(records) != 1 || records[0].ID != tip {
		t.Fatalf("after append %v %v: %v", got, records, err)
	}
}

func TestPendingWriteFollowsQueuedBatch(t *testing.T) {
	s := openTest(t, t.TempDir())
	key := "queued"
	entered, release := make(chan struct{}), make(chan struct{})

	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()

	pause := sync.OnceFunc(func() { close(entered); <-release })
	s.shard(key).stage = func(k, phase string) {
		if k == key && phase == "encoded" {
			pause()
		}
	}

	first, err := s.Append(key, []Record{{ID: ID{1, 1}, Data: []byte("value")}})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("append did not start")
	}

	second, err := s.Publish(key, []ID{{1, 1}})
	if err != nil {
		t.Fatal(err)
	}

	if second == first || s.PendingWrite(key) != second || second.Ready() {
		t.Fatal("pending write did not advance to the queued batch")
	}

	if got, err := s.Frontier(key); err != nil || len(got) != 1 || got[0] != (ID{1, 1}) {
		t.Fatalf("queued frontier %v: %v", got, err)
	}

	// Both batches must supply effects while the writer is still paused.
	if _, err := s.Append(key, []Record{{ID: ID{1, 2}, Data: []byte("queued")}}); err != nil {
		t.Fatal(err)
	}

	pending := s.pendingRecords(key)
	if string(pending[ID{1, 1}]) != "value" || string(pending[ID{1, 2}]) != "queued" {
		t.Fatal("lost an in-flight or queued effect")
	}

	if s.pendingRecords("other") != nil || pending[ID{1, 3}] != nil {
		t.Fatal("pending lookup crossed keys or returned an unrelated effect")
	}

	if _, err := s.Publish(key, []ID{{1, 2}}); err != nil {
		t.Fatal(err)
	}

	if got, err := s.Frontier(key); err != nil || len(got) != 1 || got[0] != (ID{1, 2}) {
		t.Fatalf("folded publication %v: %v", got, err)
	}

	unblock()

	if err := second.Wait(); err != nil {
		t.Fatal(err)
	}

	if !first.Ready() || s.PendingWrite(key) != nil {
		t.Fatal("queued batch did not drain in admission order")
	}

	if got, err := s.Frontier(key); err != nil || len(got) != 1 || got[0] != (ID{1, 2}) {
		t.Fatalf("committed frontier %v: %v", got, err)
	}

	if len(s.pendingRecords(key)) != 0 {
		t.Fatal("completed records retained as pending")
	}

	if string(pending[ID{1, 1}]) != "value" || string(pending[ID{1, 2}]) != "queued" {
		t.Fatal("completing a write invalidated the active read")
	}
}

func TestReservationCommitMode(t *testing.T) {
	sh := openTest(t, t.TempDir()).shard("key")
	for _, test := range []struct {
		name                     string
		reservations             []bool
		wantMode, wantCheckpoint int
	}{
		{"allocation", []bool{true, true}, 1, 0},
		{"publication", []bool{false}, 2, 256},
		{"grouped publication", []bool{true, false}, 2, 256},
	} {
		t.Run(test.name, func(t *testing.T) {
			batch := make([]*commitRequest, 0, len(test.reservations))
			for _, reservation := range test.reservations {
				batch = append(batch, &commitRequest{reservation: reservation, apply: func(tx *sql.Tx) error {
					var mode, checkpoint int
					if err := tx.QueryRow("PRAGMA synchronous").Scan(&mode); err != nil {
						return err
					}

					if err := tx.QueryRow("PRAGMA wal_autocheckpoint").Scan(&checkpoint); err != nil {
						return err
					}

					if mode != test.wantMode || checkpoint != test.wantCheckpoint {
						return fmt.Errorf("synchronous=%d, wal_autocheckpoint=%d", mode, checkpoint)
					}

					return nil
				}})
			}

			if err := sh.commitMetadata(batch); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A stalled WAL commit must leave the preparation slots available to other
// keys. Queue a full physical batch behind it through ordinary store admission.
func TestPreparedKeysFillNextCommit(t *testing.T) {
	s := openTest(t, t.TempDir())
	putTest(t, s, "first", 0, []byte("previous"))

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	sh := s.shard("first")
	entered, release := make(chan struct{}), make(chan struct{})

	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()

	sh.stage = func(key, phase string) {
		if key == "first" && phase == "staged" {
			close(entered)
			<-release
		}
	}
	appendValue := func(key string) *Completion {
		c, err := s.Append(key, []Record{{ID: ID{1, 1}, Data: []byte(key)}})
		if err != nil {
			t.Fatal(err)
		}

		return c
	}
	first := appendValue("first")

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first commit did not reach WAL staging")
	}
	// The writer is stalled inside a real SQL transaction for this key.
	// Its previous manifest and extents can still serve a reader.
	read := make(chan error, 1)

	go func() {
		rs, _, err := s.Read("first")
		if err == nil && (len(rs) != 1 || string(rs[0].Data) != "previous") {
			err = fmt.Errorf("read previous generation: %v", rs)
		}

		read <- err
	}()

	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reader waited for the unpublished commit")
	}

	batch := make(map[string]*Completion)
	for i := 0; len(batch) < metadataBatch; i++ {
		key := fmt.Sprintf("other-%d", i)
		if s.shard(key) == sh {
			batch[key] = appendValue(key)
		}
	}

	deadline := time.Now().Add(5 * time.Second)

	for {
		sh.group.Lock()
		queued := len(sh.group.queue)
		sh.group.Unlock()

		if queued == len(batch) {
			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d keys reached the commit queue", queued, len(batch))
		}

		time.Sleep(time.Millisecond)
	}

	for key, c := range batch {
		if c.Ready() {
			t.Fatalf("%s completed before commit", key)
		}
	}

	unblock()

	if err := first.Wait(); err != nil {
		t.Fatal(err)
	}

	for key, c := range batch {
		if err := c.Wait(); err != nil {
			t.Fatal(err)
		}

		records, _, err := s.Read(key)
		if err != nil || len(records) != 1 || string(records[0].Data) != key {
			t.Fatalf("read %q after commit: %v %v", key, records, err)
		}
	}
}
