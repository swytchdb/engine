// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

// The engine directory lock covers recovery through final checkpoint. Reserve
// offsets before serving: a crash can expose IDs to peers even when the local
// graph containing them has already been reclaimed or was never checkpointed.
const offsetRange uint64 = 1 << 46

type participant struct {
	ID         pb.NodeID
	Reserved   uint64
	SQLite     bool
	Registered bool // legacy checkpoint
	Keys       []subscriptionRecord
}

type subscriptionRecord struct {
	Key          string // complete binary trie address
	Local        bool
	Peers        []pb.NodeID
	Announcement []byte // async subscription still awaiting blocking discovery
}

func (p *participant) write(dir string) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(p); err != nil {
		return err
	}

	return writeTierFile(dir, "participant", buf.Bytes())
}

func (e *Engine) restoreParticipant(dir string) error {
	if _, err := os.Stat(filepath.Join(dir, "retired")); err == nil {
		return errors.New("durable member explicitly removed")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	var p participant

	data, err := os.ReadFile(filepath.Join(dir, "participant"))
	switch {
	case errors.Is(err, os.ErrNotExist):
		// Legacy stores have no trustworthy identity or subscription inventory.
		if _, statErr := os.Stat(filepath.Join(dir, "subscriptions.sqlite")); statErr == nil {
			return errors.New("missing participant for existing subscription store")
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}

		p.ID = e.nodeID
		// The graph tier can be opened on an already populated engine.
		// Transfer ownership at the same boundary as the resident graphs.
		keys, _ := memorySubscriptions{e}.keys()
		for _, key := range keys {
			st, _ := e.subscriptions.Load(key)

			r := subscriptionRecord{Key: key, Local: true, Peers: e.PeerSubscribersInternal(key)}
			if st.announcement != nil {
				r.Announcement, err = proto.Marshal(st.announcement)
				if err != nil {
					return err
				}
			}

			p.Keys = append(p.Keys, r)
		}
	case err != nil:
		return err
	default:
		if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&p); err != nil {
			return fmt.Errorf("restore participant: %w", err)
		}
	}

	if p.ID == 0 || p.Reserved > ^uint64(0)-offsetRange {
		return errors.New("invalid or exhausted durable participant")
	}
	// Reserve the offset range before opening the store. A first boot that
	// crashes during migration must retry with the same identity.
	e.nodeID = p.ID
	e.nextOff.Store(p.Reserved)

	p.Reserved += offsetRange
	if err := p.write(dir); err != nil {
		return err
	}

	subs, err := openSubscriptions(dir, p)
	if err != nil {
		return fmt.Errorf("open subscriptions: %w", err)
	}

	e.tier.subs = subs

	if !p.SQLite {
		for _, r := range p.Keys {
			e.releaseBootstrap(r.Key)

			if ls := e.index.LoadDataInternal(r.Key); ls != nil && len(ls.subscribers) > 0 {
				e.setSubscribers(r.Key, ls, nil)
			}
		}

		p.SQLite = true
		p.Keys = nil

		p.Registered = false
		if err := p.write(dir); err != nil {
			return err
		}
	}

	e.tier.offsetLimit = p.Reserved
	e.tier.checkpointDir = dir

	return nil
}

// Durable reports whether the node retains authority across process lifetimes.
func (e *Engine) Durable() bool { return e.tier != nil }

// Registration reports whether this participant already joined the roster.
func (e *Engine) Registration() (bool, error) {
	if !e.Durable() {
		return false, nil
	}

	var registered bool

	err := e.tier.subs.db.QueryRow("SELECT registered FROM member").Scan(&registered)

	return registered, err
}

func (e *Engine) Registered() bool {
	v, err := e.Registration()
	if err != nil {
		e.subscriptionError(err)
	}

	return v
}

func (e *Engine) MarkRegistered() error {
	if !e.Durable() {
		return nil
	}

	_, err := e.tier.subs.db.Exec("UPDATE member SET registered=1 WHERE registered=0")

	return err
}

// Retire prevents reuse of an explicitly relinquished identity and its graphs.
func (e *Engine) Retire() error {
	if !e.Durable() {
		return nil
	}

	return writeTierFile(e.tier.checkpointDir, "retired", nil)
}
