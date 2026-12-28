// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package graphstore

import (
	"database/sql"
	"errors"
	"sync"
)

type commitRequest struct {
	apply       func(*sql.Tx) error
	reservation bool
	done        chan error
}

// The leader commits available changes together. Requests arriving during
// disk I/O become the next group. No goroutine or timer lives on an idle shard.
type commitGroup struct {
	sync.Mutex

	queue   []*commitRequest
	running bool
}

func (g *commitGroup) submit(reservation bool, apply func(*sql.Tx) error, commit func([]*commitRequest) error) error {
	r := &commitRequest{reservation: reservation, apply: apply, done: make(chan error, 1)}

	g.Lock()

	g.queue = append(g.queue, r)
	if !g.running {
		g.running = true
		go g.run(commit)
	}
	g.Unlock()

	return <-r.done
}

func (g *commitGroup) run(commit func([]*commitRequest) error) {
	for {
		g.Lock()

		n := min(metadataBatch, len(g.queue))
		if n == 0 {
			g.running = false
			g.Unlock()

			return
		}

		batch := g.queue[:n:n]

		g.queue = g.queue[n:]
		if len(g.queue) == 0 {
			g.queue = nil
		}
		g.Unlock()

		err := commit(batch)
		for _, r := range batch {
			r.done <- err
		}
	}
}

func (sh *mutation) publishDeltas(key string, m manifest, payloads []graphBlock, frontier []byte) error {
	if frontier == nil {
		frontier = []byte{}
	}

	sh.releasePreparation()
	sh.checkpoint(key, "encoded")

	err := sh.transaction(func(tx *sql.Tx) error {
		epoch := max(m.epoch, 1)

		for _, b := range payloads {
			var err error
			if b.load != nil {
				err = b.link(tx, key, epoch, m.next)
			} else {
				_, err = tx.Exec("INSERT INTO deltas VALUES(?,?,?,?)", []byte(key), epoch, m.next, b.data)
			}

			if err != nil {
				return err
			}

			m.next++
		}

		_, err := tx.Exec("INSERT INTO graphs VALUES(?,?,?,?) ON CONFLICT(key) DO UPDATE SET next=excluded.next,frontier=excluded.frontier", []byte(key), epoch, m.next, frontier)
		if err == nil {
			sh.checkpoint(key, "staged")
		}

		return err
	})
	if err == nil {
		sh.checkpoint(key, "published")
	}

	return err
}

func (sh *shard) commitMetadata(batch []*commitRequest) error {
	db := sh.reservations

	for _, r := range batch {
		if !r.reservation {
			db = sh.db

			break
		}
	}

	tx, err := db.Begin()
	if err != nil {
		return err
	}

	for _, r := range batch {
		if err = r.apply(tx); err != nil {
			return errors.Join(err, tx.Rollback())
		}
	}

	return tx.Commit()
}

// Each arena flush covers every completed WriteAt in the waiting group.
func (sh *shard) syncPayload() error {
	return sh.payload.submit(false, nil, func([]*commitRequest) error { return sh.data.Sync() })
}
