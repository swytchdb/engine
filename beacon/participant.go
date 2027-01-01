// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package beacon

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/swytchdb/engine/beacon/events"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/storage"
	"google.golang.org/protobuf/proto"
)

var errIncompleteParticipant = errors.New("incomplete durable participant recovery")

// Keep the existing gob layout readable. Sequence reservation belongs to
// the identity provider and is independent of orderly membership shutdown.
type participant struct {
	ID         pb.NodeID
	Registered bool
	SQLite     bool
	Keys       []subscriptionRecord

	dir     string
	lock    *os.File
	retired bool
	startup *events.Startup
}

type subscriptionRecord struct {
	Key          string
	Local        bool
	Peers        []pb.NodeID
	Announcement []byte
	Retry        bool
}

func (p *participant) write(dir string) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(p); err != nil {
		return err
	}

	return storage.WriteFile(dir, "participant", buf.Bytes())
}

func openParticipant(dir string, force bool) (_ *participant, err error) {
	if dir == "" {
		if force {
			return nil, fmt.Errorf("%w: force-start requires a data directory", errIncompleteParticipant)
		}

		return nil, nil
	}

	lock, err := storage.LockEngineDirectory(dir)
	if err != nil {
		return nil, err
	}

	defer func() {
		if err != nil {
			err = errors.Join(err, lock.Close())
		}
	}()

	if marker, err := os.Lstat(filepath.Join(dir, "participant.running")); err == nil {
		if !marker.Mode().IsRegular() || !force {
			return nil, fmt.Errorf("%w: previous shutdown did not complete", errIncompleteParticipant)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	p := &participant{dir: filepath.Join(dir, "graphs"), lock: lock}
	if _, err := os.Stat(filepath.Join(p.dir, "retired")); err == nil {
		return nil, errors.New("durable member explicitly removed")
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	data, err := os.ReadFile(filepath.Join(p.dir, "participant"))
	if errors.Is(err, os.ErrNotExist) {
		if _, statErr := os.Stat(p.dir); force || !errors.Is(statErr, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: missing participant checkpoint", errIncompleteParticipant)
		}

		return p, nil
	}

	if err != nil {
		return nil, err
	}

	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(p); err != nil {
		return nil, err
	}

	if p.ID == 0 || p.SQLite {
		return nil, fmt.Errorf("%w: invalid identity or unsupported subscription inventory", errIncompleteParticipant)
	}

	return p, nil
}

func (p *participant) join(e *effects.Engine, startup *events.Startup) error {
	if p.ID == 0 {
		p.ID = e.NodeID()
		if err := p.write(p.dir); err != nil {
			return err
		}
	} else if p.ID != e.NodeID() {
		return fmt.Errorf("%w: checkpoint belongs to another node", errIncompleteParticipant)
	}

	for _, r := range p.Keys {
		s := effects.Subscription{Key: r.Key, Local: r.Local, Peers: r.Peers, Retry: r.Retry}
		if len(r.Announcement) > 0 {
			s.Announcement = new(pb.OffsetNotify)
			if err := proto.Unmarshal(r.Announcement, s.Announcement); err != nil {
				return err
			}
		}

		if !keytrie.IsSystemAddress(s.Key) {
			if len(effects.Hooks.ApplyGetFrontier(e, s.Key, true)) == 0 {
				return fmt.Errorf("%w: member %d missing graph for %q", errIncompleteParticipant, p.ID, r.Key)
			}

			startup.Pending = append(startup.Pending, s)

			continue
		}

		if !e.InstallSubscription(s) {
			return fmt.Errorf("%w: member %d missing graph for %q", errIncompleteParticipant, p.ID, r.Key)
		}
	}

	p.startup = startup
	p.Keys = nil

	return storage.WriteFile(filepath.Dir(p.dir), "participant.running", nil)
}

func (p *participant) retire() error {
	if err := storage.WriteFile(p.dir, "retired", nil); err != nil {
		return err
	}

	p.retired = true

	return nil
}

func (p *participant) checkpoint(e *effects.Engine) error {
	if !p.retired {
		// Preserve the checkpoint even if bootstrap is canceled before recovery.
		subscriptions := func(yield func(effects.Subscription) bool) {
			if p.startup != nil {
				for _, s := range p.startup.Pending {
					if !e.HasSubscriptionInternal(s.Key) && !yield(s) {
						return
					}
				}
			}

			e.Subscriptions()(yield)
		}
		for s := range subscriptions {
			if !s.Retry && s.Announcement == nil && len(s.Peers) == 0 {
				continue // the frontier inventory already establishes local interest
			}

			r := subscriptionRecord{Key: s.Key, Local: s.Local, Peers: s.Peers, Retry: s.Retry}
			if s.Announcement != nil {
				data, err := proto.Marshal(s.Announcement)
				if err != nil {
					return err
				}

				r.Announcement = data
			}

			p.Keys = append(p.Keys, r)
		}
	}

	return p.write(p.dir)
}

func (p *participant) close(e *effects.Engine, prior error) error {
	// Preserve inventory on graph failure but leave the running marker
	// until the entire shutdown has succeeded.
	err := errors.Join(prior, p.checkpoint(e))
	if err == nil {
		dir := filepath.Dir(p.dir)
		if err = os.Remove(filepath.Join(dir, "participant.running")); err == nil {
			err = storage.SyncDirectory(dir)
		}
	}

	return errors.Join(err, p.lock.Close())
}
