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

var errIncompleteParticipant = errors.New("incomplete durable participant recovery")

type participant struct {
	ID         pb.NodeID
	Reserved   uint64
	SQLite     bool // legacy inventory stored outside the participant file
	Registered bool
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

func (e *Engine) restoreParticipant(dir string, fresh bool) error {
	if _, err := os.Stat(filepath.Join(dir, "retired")); err == nil {
		return errors.New("durable member explicitly removed")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	var p participant

	data, err := os.ReadFile(filepath.Join(dir, "participant"))
	switch {
	case errors.Is(err, os.ErrNotExist):
		if !fresh {
			return fmt.Errorf("%w: missing participant checkpoint", errIncompleteParticipant)
		}

		p.ID = e.nodeID
	case err != nil:
		return err
	default:
		if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&p); err != nil {
			return fmt.Errorf("restore participant: %w", err)
		}
	}

	if p.SQLite {
		return errors.New("participant uses an external SQLite subscription inventory")
	}

	if p.ID == 0 || p.Reserved > ^uint64(0)-offsetRange {
		return errors.New("invalid or exhausted durable participant")
	}
	// Validate the inventory before reserving offsets or installing authority.
	for _, r := range p.Keys {
		if e.index.ContainsInternal(r.Key).Len() == 0 {
			return fmt.Errorf("%w: member %d missing graph for %q", errIncompleteParticipant, p.ID, r.Key)
		}
	}

	e.nodeID = p.ID
	e.nextOff.Store(p.Reserved)

	p.Reserved += offsetRange
	if err := p.write(dir); err != nil {
		return err
	}

	e.tier.offsetLimit = p.Reserved
	e.tier.registered.Store(p.Registered)

	for _, r := range p.Keys {
		for _, id := range r.Peers {
			e.addPeerSubscriber(r.Key, id)
		}

		if !r.Local {
			continue
		}

		state := &subscriptionState{ready: make(chan struct{}), ownedKey: true}
		if len(r.Announcement) != 0 {
			state.announcement = new(pb.OffsetNotify)
			if err := proto.Unmarshal(r.Announcement, state.announcement); err != nil {
				return err
			}
		} else {
			state.markReady()
		}

		e.subscriptions.Store(e.retainKey(r.Key), state)
	}

	if err := writeTierFile(filepath.Dir(dir), "participant.running", nil); err != nil {
		return err
	}

	e.tier.checkpointDir = dir

	return nil
}

func (e *Engine) saveParticipant() error {
	t := e.tier

	p := participant{ID: e.nodeID, Reserved: t.offsetLimit, Registered: t.registered.Load()}
	if !t.retired.Load() {
		for _, key := range e.index.KeysInternal() {
			r := subscriptionRecord{Key: key, Peers: e.PeerSubscribersInternal(key)}
			if state, ok := e.subscriptions.Load(key); ok {
				state.bootstrapMu.Lock()
				if state.announcement != nil {
					data, err := proto.Marshal(state.announcement)
					state.bootstrapMu.Unlock()

					if err != nil {
						return err
					}

					r.Local, r.Announcement = true, data
				} else {
					state.bootstrapMu.Unlock()

					select {
					case <-state.ready:
						r.Local = !state.incomplete.Load()
					default:
					}
				}
			}

			if r.Local || len(r.Peers) > 0 {
				p.Keys = append(p.Keys, r)
			}
		}
	}

	return p.write(t.checkpointDir)
}

// Durable reports whether the node retains authority across process lifetimes.
func (e *Engine) Durable() bool { return e.tier != nil }

// Registered reports whether this participant already joined the roster.
func (e *Engine) Registered() bool { return e.Durable() && e.tier.registered.Load() }

func (e *Engine) Registration() (bool, error) { return e.Registered(), nil }

func (e *Engine) MarkRegistered() error {
	if e.Durable() {
		e.tier.registered.Store(true)
	}

	return nil
}

// Retire prevents reuse of an explicitly relinquished identity and its graphs.
func (e *Engine) Retire() error {
	if !e.Durable() {
		return nil
	}

	if err := writeTierFile(e.tier.checkpointDir, "retired", nil); err != nil {
		return err
	}

	e.tier.retired.Store(true)

	return nil
}
