// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package graphstore

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
)

type manifest struct {
	epoch, next int64
	frontier    []byte
}
type extent struct {
	seq, offset, size, capacity int64
	inline                      []byte
}

func (sh *shard) manifest(key string) (manifest, error) {
	var m manifest

	err := sh.db.QueryRow("SELECT epoch,next,frontier FROM graphs WHERE key=?", []byte(key)).Scan(&m.epoch, &m.next, &m.frontier)
	if errors.Is(err, sql.ErrNoRows) {
		return m, nil
	}

	return m, err
}

func (sh *shard) read(key string) ([]Record, []ID, error) {
	m, err := sh.manifest(key)
	if err != nil {
		return nil, nil, err
	}

	tips, err := decodeTips(m.frontier)
	if err != nil {
		return nil, nil, err
	}

	rows, err := sh.db.Query(`SELECT seq,offset,size,capacity,NULL FROM blocks WHERE key=?1 AND epoch=?2 AND seq<?3 UNION ALL SELECT seq,0,length(data),length(data),data FROM deltas WHERE key=?1 AND epoch=?2 AND seq<?3 ORDER BY seq`, []byte(key), m.epoch, m.next)
	if err != nil {
		return nil, nil, err
	}
	// Release the SQL reader before payload I/O, so graph decoding cannot pin
	// a WAL checkpoint or a shared database connection.
	var extents []extent

	for rows.Next() {
		var x extent
		if err = rows.Scan(&x.seq, &x.offset, &x.size, &x.capacity, &x.inline); err != nil {
			break
		}

		extents = append(extents, x)
	}

	if err = errors.Join(err, rows.Err(), rows.Close()); err != nil {
		return nil, nil, err
	}

	if int64(len(extents)) != m.next {
		return nil, nil, errors.New("missing graph block")
	}

	var out []Record

	for i, x := range extents {
		if x.seq != int64(i) || x.offset < 0 || x.size <= 0 || x.size > x.capacity || x.size > maxBlockSize {
			return nil, nil, errors.New("invalid graph extent")
		}

		b := x.inline
		if b == nil {
			b = make([]byte, int(x.size))
			if _, err = sh.data.ReadAt(b, x.offset); err != nil {
				return nil, nil, err
			}
		}

		records, e := decode(b)
		if e != nil {
			return nil, nil, e
		}

		out = append(out, records...)
	}

	return out, tips, nil
}

// transaction protects bounded metadata work only. Payload ranges are written
// and read independently, with only the relevant key's lifetime lock held.
func (sh *shard) transaction(fn func(*sql.Tx) error) error {
	return sh.group.submit(false, fn, sh.commitMetadata)
}

func allocate(tx *sql.Tx, size int64) (extent, error) {
	x := extent{size: size, capacity: (size + 63) &^ 63}

	var capacity int64

	err := tx.QueryRow("SELECT offset,capacity FROM free WHERE capacity>=? ORDER BY capacity,offset LIMIT 1", x.capacity).Scan(&x.offset, &capacity)
	if errors.Is(err, sql.ErrNoRows) {
		if err = tx.QueryRow("SELECT next FROM allocator WHERE id=1").Scan(&x.offset); err != nil {
			return x, err
		}

		if x.offset < 0 || x.offset > (1<<62)-x.capacity {
			return x, errors.New("graph arena exhausted")
		}

		_, err = tx.Exec("UPDATE allocator SET next=? WHERE id=1", x.offset+x.capacity)

		return x, err
	}

	if err != nil {
		return x, err
	}

	if _, err = tx.Exec("DELETE FROM free WHERE offset=?", x.offset); err != nil {
		return x, err
	}

	if capacity > x.capacity {
		_, err = tx.Exec("INSERT INTO free VALUES(?,?)", x.offset+x.capacity, capacity-x.capacity)
	}

	return x, err
}

func release(tx *sql.Tx, x extent) error {
	// Indexed predecessor/successor free ranges, never unrelated DAGs or keys.
	var off, capacity int64

	err := tx.QueryRow("SELECT offset,capacity FROM free WHERE offset<? ORDER BY offset DESC LIMIT 1", x.offset).Scan(&off, &capacity)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	if err == nil && off+capacity == x.offset {
		if _, err = tx.Exec("DELETE FROM free WHERE offset=?", off); err != nil {
			return err
		}

		x.offset = off
		x.capacity += capacity
	}

	err = tx.QueryRow("SELECT offset,capacity FROM free WHERE offset=?", x.offset+x.capacity).Scan(&off, &capacity)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	if err == nil {
		if _, err = tx.Exec("DELETE FROM free WHERE offset=?", off); err != nil {
			return err
		}

		x.capacity += capacity
	}

	_, err = tx.Exec("INSERT INTO free VALUES(?,?)", x.offset, x.capacity)

	return err
}

// cleanup resumes a per-key intent: an unpublished tail/generation or retired
// generation. It never frees any part of the current published block range.
func (sh *shard) cleanup(key string) error {
	for {
		finished := false

		err := sh.transaction(func(tx *sql.Tx) error {
			var epoch, start int64

			err := tx.QueryRow("SELECT epoch,start FROM pending WHERE key=?", []byte(key)).Scan(&epoch, &start)
			if errors.Is(err, sql.ErrNoRows) {
				finished = true

				return nil
			}

			if err != nil {
				return err
			}

			var liveEpoch, liveNext int64

			err = tx.QueryRow("SELECT epoch,next FROM graphs WHERE key=?", []byte(key)).Scan(&liveEpoch, &liveNext)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}

			if err == nil && epoch == liveEpoch && start < liveNext {
				return errors.New("reclamation overlaps published graph")
			}

			rows, err := tx.Query("SELECT seq,offset,size,capacity FROM blocks WHERE key=? AND epoch=? AND seq>=? ORDER BY seq LIMIT ?", []byte(key), epoch, start, metadataBatch)
			if err != nil {
				return err
			}

			var extents []extent

			for rows.Next() {
				var x extent
				if err = rows.Scan(&x.seq, &x.offset, &x.size, &x.capacity); err != nil {
					break
				}

				extents = append(extents, x)
			}

			if err = errors.Join(err, rows.Err(), rows.Close()); err != nil {
				return err
			}

			for _, x := range extents {
				if err = release(tx, x); err != nil {
					return err
				}

				if _, err = tx.Exec("DELETE FROM blocks WHERE key=? AND epoch=? AND seq=?", []byte(key), epoch, x.seq); err != nil {
					return err
				}
			}

			// Inline deltas share the same generation and publication boundary.
			res, e := tx.Exec(`DELETE FROM deltas WHERE key=?1 AND epoch=?2 AND seq IN (SELECT seq FROM deltas WHERE key=?1 AND epoch=?2 AND seq>=?3 LIMIT ?4)`, []byte(key), epoch, start, metadataBatch)
			if e != nil {
				return e
			}

			deleted, e := res.RowsAffected()
			if e != nil {
				return e
			}

			if len(extents) < metadataBatch && deleted < metadataBatch {
				finished = true
				_, err = tx.Exec("DELETE FROM pending WHERE key=?", []byte(key))
			}

			return err
		})
		if err != nil || finished {
			return err
		}

		sh.checkpoint(key, "reclaim")
	}
}

func (sh *shard) mutate(key string, batch []request) error {
	// A builder uses the last published frontier. Adjacent builder offers are
	// coalesced at admission; explicit append/compact operations keep their order.
	for len(batch) > 0 {
		i := 0
		for i < len(batch) && batch[i].build == nil {
			i++
		}

		if i > 0 {
			if err := sh.mutateRecords(key, batch[:i]); err != nil {
				return err
			}
		}

		if i == len(batch) {
			break
		}

		if err := sh.buildUpdate(key, batch[i]); err != nil {
			return err
		}

		batch = batch[i+1:]
	}

	return nil
}

func (sh *shard) buildUpdate(key string, r request) error {
	m, err := sh.manifest(key)
	if err != nil {
		return err
	}

	base, err := decodeTips(m.frontier)
	if err != nil {
		return err
	}

	for {
		u, err := r.build(key, base, r.full)
		if err != nil {
			return err
		}

		if u == nil {
			return ErrIncomplete
		}

		err = sh.writeUpdate(key, m, u, encodeTips(u.Tips))
		if errors.Is(err, ErrBaseChanged) && !u.Replace && len(base) != 0 {
			r.full = true
			base = nil

			continue
		}

		if err == nil && u.Committed != nil {
			u.Committed()
		}

		return err
	}
}

func (sh *shard) mutateRecords(key string, batch []request) error {
	m, err := sh.manifest(key)
	if err != nil {
		return err
	}

	var records []Record

	replace, deleted := false, false
	changed := false
	frontier := m.frontier

	for _, r := range batch {
		switch r.kind {
		case 'a':
			if r.published {
				frontier = encodeTips(r.tips)
			}

			records = append(records, r.records...)
			changed = changed || len(r.records) != 0
			deleted = false
		case 'p':
			frontier = encodeTips(r.tips)
		case 'd':
			changed = true
			replace = true
			deleted = true
			records = nil
			frontier = nil
		case 'c':
			if !replace {
				base, _, e := sh.read(key)
				if e != nil {
					return e
				}

				records = append(base, records...)
				replace = true
			}

			drop := make(map[ID]bool, len(r.remove))
			for _, id := range r.remove {
				drop[id] = true
			}

			kept := records[:0]

			seen := make(map[ID]bool, len(records))
			for _, rec := range records {
				if !drop[rec.ID] && !seen[rec.ID] {
					kept = append(kept, rec)
					seen[rec.ID] = true
				}
			}

			changed = changed || len(kept) != len(records)
			records = kept
		}
	}

	if !changed {
		if m.epoch == 0 || bytes.Equal(frontier, m.frontier) {
			return nil
		}

		return sh.publishDeltas(key, m, nil, frontier)
	}

	u := Update{Replace: replace, Delete: deleted, WriteRecords: func(emit func(Record) error) error {
		for _, rec := range records {
			if err := emit(rec); err != nil {
				return err
			}
		}

		return nil
	}}

	return sh.writeUpdate(key, m, &u, frontier)
}

type graphWriter struct {
	sh                          *shard
	key                         string
	epoch, start, next          int64
	replace, staged, largeBlock bool
	records                     []Record
	recordBytes                 int
	blocks                      [][]byte
	blockBytes                  int
}

func (w *graphWriter) emit(rec Record) error {
	size := len(rec.Data) + 32
	if w.recordBytes != 0 && w.recordBytes+size > 64<<10 {
		if err := w.encodeBlock(); err != nil {
			return err
		}
	}

	w.records = append(w.records, rec)

	w.recordBytes += size
	if w.recordBytes >= 64<<10 {
		return w.encodeBlock()
	}

	return nil
}

func (w *graphWriter) encodeBlock() error {
	if len(w.records) == 0 {
		return nil
	}

	block, err := encode(w.records)
	if err != nil {
		return err
	}

	w.largeBlock = w.largeBlock || w.recordBytes > 64<<10
	clear(w.records)
	w.records = w.records[:0]
	w.recordBytes = 0
	w.blocks = append(w.blocks, block)

	w.blockBytes += len(block)
	if len(w.blocks) >= metadataBatch || w.blockBytes >= 4<<20 {
		return w.writeBlocks()
	}

	return nil
}

func (w *graphWriter) begin() error {
	if w.staged {
		return nil
	}

	err := w.sh.transaction(func(tx *sql.Tx) error {
		_, err := tx.Exec("INSERT INTO pending VALUES(?,?,?)", []byte(w.key), w.epoch, w.start)

		return err
	})
	if err == nil {
		w.staged = true
		w.sh.checkpoint(w.key, "intent")
	}

	return err
}

func (w *graphWriter) writeBlocks() error {
	if err := w.begin(); err != nil {
		return err
	}

	if len(w.blocks) == 0 {
		return nil
	}

	offsets := make([]int64, len(w.blocks))

	err := w.sh.group.submit(true, func(tx *sql.Tx) error {
		for i, block := range w.blocks {
			x, err := allocate(tx, int64(len(block)))
			if err != nil {
				return err
			}

			if _, err = tx.Exec("INSERT INTO blocks VALUES(?,?,?,?,?,?)", []byte(w.key), w.epoch, w.next+int64(i), x.offset, x.size, x.capacity); err != nil {
				return err
			}

			offsets[i] = x.offset
		}

		return nil
	}, w.sh.commitMetadata)
	if err != nil {
		return err
	}

	w.sh.checkpoint(w.key, "reserved")

	for i, block := range w.blocks {
		if _, err := w.sh.data.WriteAt(block, offsets[i]); err != nil {
			return err
		}
	}

	w.next += int64(len(w.blocks))
	clear(w.blocks)
	w.blocks = w.blocks[:0]
	w.blockBytes = 0
	w.sh.checkpoint(w.key, "written")

	return nil
}

func (sh *shard) writeUpdate(key string, m manifest, u *Update, frontier []byte) error {
	w := graphWriter{sh: sh, key: key, epoch: max(m.epoch, 1), next: m.next, start: m.next, replace: u.Replace || u.Delete}
	if w.replace {
		w.epoch, w.start, w.next = m.epoch+1, 0, 0
	}

	if u.WriteRecords != nil {
		if err := u.WriteRecords(w.emit); err != nil {
			// An unavailable ancestor or superseded base can be discovered after
			// writing extents. Retire just this unpublished tail before retry.
			if w.staged && (errors.Is(err, ErrIncomplete) || errors.Is(err, ErrBaseChanged)) {
				if cleanupErr := sh.cleanup(key); cleanupErr != nil {
					return cleanupErr
				}
			}

			return err
		}
	}

	if err := w.encodeBlock(); err != nil {
		return err
	}

	if !w.replace && !w.staged && !w.largeBlock && len(w.blocks) <= 8 {
		if len(w.blocks) == 0 && (m.epoch == 0 || bytes.Equal(m.frontier, frontier)) {
			return nil
		}

		return sh.publishDeltas(key, m, w.blocks, frontier)
	}

	if err := w.writeBlocks(); err != nil {
		return err
	}

	if w.next != w.start {
		if err := sh.syncPayload(); err != nil {
			return err
		}
	}

	sh.checkpoint(key, "synced")

	if frontier == nil {
		frontier = []byte{}
	}

	if err := sh.transaction(func(tx *sql.Tx) error {
		if u.Delete {
			if _, e := tx.Exec("DELETE FROM graphs WHERE key=?", []byte(key)); e != nil {
				return e
			}
		} else {
			if _, e := tx.Exec("INSERT INTO graphs VALUES(?,?,?,?) ON CONFLICT(key) DO UPDATE SET epoch=excluded.epoch,next=excluded.next,frontier=excluded.frontier", []byte(key), w.epoch, w.next, frontier); e != nil {
				return e
			}
		}

		if w.replace && m.next > 0 {
			_, e := tx.Exec("UPDATE pending SET epoch=?,start=0 WHERE key=?", m.epoch, []byte(key))

			return e
		}

		_, e := tx.Exec("DELETE FROM pending WHERE key=?", []byte(key))

		return e
	}); err != nil {
		return fmt.Errorf("publish retained graph: %w", err)
	}

	sh.checkpoint(key, "published")

	return sh.cleanup(key)
}
