// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package graphstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/swytchdb/engine/beacon/events"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/storage"
)

type recovery struct {
	*events.Startup

	done chan struct{}
}

func (p *provider) previousLocation(cfg *effects.EngineConfig) error {
	data, err := os.ReadFile(filepath.Join(p.dir, "location"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	if err != nil {
		return err
	}

	var old []string
	if err := json.Unmarshal(data, &old); err != nil || len(old) == 0 {
		return errors.New("graphstore: invalid stored location")
	}

	location := cfg.Location
	if location == nil {
		location = []string{"earth"}
	}

	if !slices.Equal(old, location) {
		cfg.Modules = append(cfg.Modules, effects.StoredLocation{Location: old, Visit: func(visit func(string) error) error {
			return p.inventory(context.Background(), false, visit)
		}})
	}

	return nil
}

func (p *provider) saveLocation(e *effects.Engine) error {
	data, err := json.Marshal(e.Location())
	if err != nil {
		return err
	}

	return storage.WriteFile(p.dir, "location", data)
}

func (p *provider) start(ctx context.Context, e *effects.Engine, bootstrap bool) error {
	return p.inventory(ctx, bootstrap, func(key string) error {
		if p.startup.Load() == nil || keytrie.IsSystemAddress(key) == bootstrap {
			e.InstallStubInternal(key)
		}

		return nil
	})
}

func (p *provider) restore(e *effects.Engine, r *recovery) error {
	if err := p.start(r.Context, e, false); err != nil {
		return err
	}

	for _, s := range r.Pending {
		if !e.InstallSubscription(s) {
			return fmt.Errorf("graphstore: missing graph for %q", s.Key)
		}
	}

	return p.saveLocation(e)
}

func completeRecovery(e *effects.Engine) {
	p, ok := active.Load(e)
	if !ok {
		return
	}

	r := p.startup.Load()
	if r == nil {
		return
	}

	for r.Context.Err() == nil {
		if err := p.restore(e, r); err == nil {
			r.Pending = nil

			p.startup.Store(nil)
			close(r.done)

			return
		} else {
			slog.Error("graphstore: application recovery failed, retrying", "error", err)
		}

		select {
		case <-r.Context.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// Publishing a stub alone leaves a window where an incoming write can
// replace the restored frontier before its checkpoint peers are installed.
// Only application traffic waits, and only until recovery publishes both.
func waitForRecovery(e *effects.Engine, key string) bool {
	p, ok := active.Load(e)
	if !ok {
		return true
	}

	r := p.startup.Load()
	if r == nil || keytrie.IsSystemAddress(key) {
		return true
	}

	select {
	case <-r.done:
		return true
	case <-r.Context.Done():
		return false
	}
}

func registerRecovery() {
	effects.Hooks.ModStart.Add(100, func(e *effects.Engine) error {
		if p, ok := active.Load(e); ok && p.startup.Load() == nil {
			return p.saveLocation(e)
		}

		return nil
	})
	effects.Hooks.FilterSubscribers.Add(1, func(e *effects.Engine, key string, peers []pb.NodeID) []pb.NodeID {
		if !waitForRecovery(e, key) {
			return nil
		}

		return peers
	})
	effects.Hooks.MaySubscribe.Add(1, func(e *effects.Engine, key string, stage effects.SubscriptionStage, current error) error {
		if current == nil && stage == effects.SubscriptionEnrollment && !waitForRecovery(e, key) {
			return effects.ErrClosed
		}

		return current
	})
	effects.Hooks.CanTrustNegativeLookup.Add(1, func(e *effects.Engine, key string, current bool) bool {
		p, ok := active.Load(e)

		return current && (!ok || p.startup.Load() == nil || keytrie.IsSystemAddress(key))
	})
}
