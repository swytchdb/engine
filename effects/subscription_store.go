// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/internal/graphstore"
	"google.golang.org/protobuf/proto"
)

type localSubscription struct {
	async   bool               // ordinary callers may defer discovery until first blocking access
	state   *subscriptionState // memory implementation
	pending []byte             // original notification, if discovery is unfinished on disk
}

// The complete binary trie address is the identity. A pending notification
// survives interruption so discovery can reuse the original effect ID.
type subscriptionStore interface {
	local(key string) (localSubscription, bool, error)
	publish(key string, pending *pb.OffsetNotify, async bool) error
	remove(key string) error
	keys() ([]string, error)
	peers(key string, leaf *leafState) ([]pb.NodeID, error)
	changePeer(key string, leaf *leafState, peer pb.NodeID, add bool) error
	dropPeer(peer pb.NodeID) error
}

// Set by -ldflags -X for fresh-cluster benchmarks only. Memory subscriptions
// cannot be restored on restart. The graph tier and participant remain durable.
var benchmarkSubscriptions string

func (e *Engine) usesSQLiteSubscriptions() bool {
	return e.tier != nil && e.tier.subs != nil && benchmarkSubscriptions != "memory"
}

func (e *Engine) subscriptionStore() subscriptionStore {
	if e.usesSQLiteSubscriptions() {
		return e.tier.subs
	}

	return memorySubscriptions{e}
}

// In memory the bootstrap state itself represents the local subscription.
// Peer operations run under the existing leaf lock.
type memorySubscriptions struct{ e *Engine }

func (m memorySubscriptions) local(key string) (localSubscription, bool, error) {
	st, ok := m.e.subscriptions.Load(key)

	return localSubscription{state: st}, ok, nil
}

// LoadOrStore of the bootstrap state already published it in memory.
func (m memorySubscriptions) publish(string, *pb.OffsetNotify, bool) error { return nil }

func (m memorySubscriptions) remove(key string) error {
	m.e.releaseBootstrap(key)

	return nil
}

func (m memorySubscriptions) keys() ([]string, error) {
	var keys []string

	m.e.subscriptions.Range(func(k string, _ *subscriptionState) bool {
		keys = append(keys, k)

		return true
	})

	return keys, nil
}

func (m memorySubscriptions) peers(_ string, ls *leafState) ([]pb.NodeID, error) {
	if ls == nil {
		return nil, nil
	}

	return slices.Clone(ls.subscribers), nil
}

func (m memorySubscriptions) changePeer(key string, ls *leafState, id pb.NodeID, add bool) error {
	if ls == nil {
		return nil
	}

	i := slices.Index(ls.subscribers, id)
	if add && i < 0 {
		m.e.setSubscribers(key, ls, append(ls.subscribers, id))
	}

	if !add && i >= 0 {
		m.e.setSubscribers(key, ls, shrinkSlice(slices.Delete(ls.subscribers, i, i+1)))
	}

	return nil
}

func (m memorySubscriptions) dropPeer(peer pb.NodeID) error {
	m.e.index.RangeInternal(func(key string) bool {
		m.e.removePeerSubscriber(key, peer)

		return true
	})

	return nil
}

type sqliteSubscriptions struct{ db *sql.DB }

// Import the old participant inventory exactly once, including keys without
// a checkpointed graph. A crash before the participant file switches formats
// may repeat the open, but must never replay a stale inventory over new rows.
func openSubscriptions(dir string, p participant) (*sqliteSubscriptions, error) {
	db, err := graphstore.OpenSubscriptions(dir, p.SQLite)
	if err != nil {
		return nil, err
	}

	s := &sqliteSubscriptions{db}
	if err = s.initialize(p); err != nil {
		return nil, errors.Join(err, db.Close())
	}

	return s, nil
}

func (s *sqliteSubscriptions) initialize(p participant) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if !p.SQLite {
		_, err = tx.Exec(`CREATE TABLE IF NOT EXISTS member (id INTEGER PRIMARY KEY, registered INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS local (key BLOB PRIMARY KEY, pending BLOB, async INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS peers (key BLOB NOT NULL, peer INTEGER NOT NULL, PRIMARY KEY(key,peer)) WITHOUT ROWID;`)
		if err != nil {
			return err
		}
	}

	var id int64

	err = tx.QueryRow("SELECT id FROM member").Scan(&id)
	switch {
	case err == nil:
		if pb.NodeID(id) != p.ID {
			return errors.New("subscription store belongs to another member")
		}

		if _, err = tx.Exec("SELECT local.key,local.pending,local.async,peers.peer FROM local,peers LIMIT 0"); err != nil {
			return err
		}
	case errors.Is(err, sql.ErrNoRows) && !p.SQLite:
		if _, err = tx.Exec("INSERT INTO member VALUES(?,?)", int64(p.ID), p.Registered); err != nil {
			return err
		}

		for _, r := range p.Keys {
			if r.Local {
				if len(r.Announcement) > 0 {
					if err = proto.Unmarshal(r.Announcement, new(pb.OffsetNotify)); err != nil {
						return err
					}
				}

				if _, err = tx.Exec("INSERT INTO local VALUES(?,?,?)", []byte(r.Key), r.Announcement, len(r.Announcement) > 0); err != nil {
					return err
				}
			}

			for _, peer := range r.Peers {
				if _, err = tx.Exec("INSERT INTO peers VALUES(?,?)", []byte(r.Key), int64(peer)); err != nil {
					return err
				}
			}
		}
	default:
		return fmt.Errorf("read durable member: %w", err)
	}

	return tx.Commit()
}

func (s *sqliteSubscriptions) local(key string) (localSubscription, bool, error) {
	var saved localSubscription

	err := s.db.QueryRow("SELECT pending,async FROM local WHERE key=?", []byte(key)).Scan(&saved.pending, &saved.async)
	if errors.Is(err, sql.ErrNoRows) {
		return localSubscription{}, false, nil
	}

	return saved, err == nil, err
}

func (s *sqliteSubscriptions) publish(key string, n *pb.OffsetNotify, async bool) error {
	var data []byte

	if n != nil {
		var err error

		data, err = proto.Marshal(n)
		if err != nil {
			return err
		}
	}

	_, err := s.db.Exec("INSERT INTO local VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET pending=excluded.pending,async=excluded.async", []byte(key), data, async)

	return err
}

func (s *sqliteSubscriptions) remove(key string) error {
	_, err := s.db.Exec("DELETE FROM local WHERE key=?", []byte(key))

	return err
}

func (s *sqliteSubscriptions) keys() ([]string, error) {
	rows, err := s.db.Query("SELECT key FROM local")
	if err != nil {
		return nil, err
	}

	var keys []string

	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			break
		}

		keys = append(keys, key)
	}

	if err = errors.Join(err, rows.Err(), rows.Close()); err != nil {
		return nil, err
	}

	return keys, nil
}

func (s *sqliteSubscriptions) peers(key string, _ *leafState) ([]pb.NodeID, error) {
	rows, err := s.db.Query("SELECT peer FROM peers WHERE key=?", []byte(key))
	if err != nil {
		return nil, err
	}

	var peers []pb.NodeID

	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			break
		}

		peers = append(peers, pb.NodeID(id))
	}

	if err = errors.Join(err, rows.Err(), rows.Close()); err != nil {
		return nil, err
	}

	return peers, nil
}

func (s *sqliteSubscriptions) changePeer(key string, _ *leafState, id pb.NodeID, add bool) error {
	q := "DELETE FROM peers WHERE key=? AND peer=?"
	if add {
		q = "INSERT INTO peers VALUES(?,?) ON CONFLICT DO NOTHING"
	}

	_, err := s.db.Exec(q, []byte(key), int64(id))

	return err
}

func (s *sqliteSubscriptions) dropPeer(peer pb.NodeID) error {
	_, err := s.db.Exec("DELETE FROM peers WHERE peer=?", int64(peer))

	return err
}

// Some internal consumers (including vertex ownership callbacks) can only
// return a boolean. Never acknowledge or commit with unknown membership.
func (e *Engine) subscriptionError(err error) {
	err = fmt.Errorf("subscription storage: %w", err)
	if e.subFailure.CompareAndSwap(nil, &err) {
		slog.Error("subscription storage unavailable", "error", err)
	}
}

func (e *Engine) subscriptionErr() error {
	if p := e.subFailure.Load(); p != nil {
		return *p
	}

	return nil
}
