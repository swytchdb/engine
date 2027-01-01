// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package graphstore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/swytchdb/engine/beacon/events"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

var active = xsync.NewMap[*effects.Engine, *provider]()

func init() {
	Register()
	events.Hooks.ClusterBootstrapComplete.Add(100, completeRecovery)
}

type provider struct {
	dir       string
	startup   atomic.Pointer[recovery]
	store     *Store
	namespace string
}

// Existing graph directories can carry a frozen physical namespace.
// The engine and the other providers always see canonical trie addresses.
func (p *provider) address(key string) string {
	if p.namespace != "" && !keytrie.IsSystemAddress(key) {
		return p.namespace + key
	}

	return key
}

func openProvider(dir string) (*provider, error) {
	path := filepath.Join(dir, "graphs")
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		logs, err := filepath.Glob(filepath.Join(dir, "*", "*.swytch"))
		if err != nil {
			return nil, err
		}

		if len(logs) > 0 {
			return nil, errors.New("graphstore: convert SWYTCH01 logs before opening this database")
		}
	}

	p := &provider{dir: path}

	data, err := os.ReadFile(filepath.Join(path, "namespace"))
	if err == nil {
		if len(data) != 8 {
			return nil, errors.New("graphstore: invalid namespace")
		}

		if binary.BigEndian.Uint64(data) != 0 {
			p.namespace = "\x02" + string(data)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	p.store, err = Open(path)

	return p, err
}

func (p *provider) inventory(ctx context.Context, bootstrap bool, visit func(string) error) error {
	return p.store.inventory(ctx, bootstrap, func(address string, tips []ID) error {
		if len(tips) == 0 {
			return nil
		}

		key := address
		if strings.HasPrefix(address, "\x02") {
			if len(address) < 9 || p.namespace == "" {
				return fmt.Errorf("graphstore: missing namespace selection for %q", address)
			}

			key = address[9:]
		}

		if p.address(key) != address {
			return nil
		}

		if _, _, internal := keytrie.SplitInternalKey(key); !internal && !strings.HasPrefix(key, keytrie.LogicalKeyPrefix) {
			return fmt.Errorf("graphstore: invalid address %q", key)
		}

		return visit(key)
	})
}

func Register() {
	registerIdentity()
	registerRecovery()
	effects.Hooks.ModInit.Add(5, func(e *effects.Engine, cfg effects.EngineConfig) (effects.EngineConfig, error) {
		if cfg.DataDir == "" {
			return cfg, nil
		}

		p, err := openProvider(cfg.DataDir)
		if err != nil {
			return cfg, err
		}

		for _, module := range cfg.Modules {
			if startup, ok := module.(*events.Startup); ok {
				p.startup.Store(&recovery{Startup: startup, done: make(chan struct{})})
			}
		}

		active.Store(e, p)
		err = p.previousLocation(&cfg)

		return cfg, err
	})
	effects.Hooks.ModStart.Add(5, func(e *effects.Engine) error {
		p, ok := active.Load(e)
		if !ok {
			return nil
		}

		if r := p.startup.Load(); r != nil {
			return p.start(r.Context, e, true)
		}

		return p.start(context.Background(), e, false)
	})
	effects.Hooks.ShouldUnsubscribe.Add(5, func(e *effects.Engine, _ string, current bool) bool {
		_, enabled := active.Load(e)

		return current && !enabled
	})
	effects.Hooks.GetFrontier.Add(5, func(e *effects.Engine, key string, _ bool, current []ID) []ID {
		p, ok := active.Load(e)
		if !ok || current != nil {
			return current
		}

		tips, err := p.store.Frontier(p.address(key))
		if err != nil {
			slog.Error("graphstore frontier read", "key", key, "error", err)

			return current
		}

		if len(tips) == 0 {
			return current
		}

		return tips
	})
	effects.Hooks.GetEffects.Add(5, func(e *effects.Engine, key string, _ bool, current effects.Effects, tips ...ID) effects.Effects {
		p, ok := active.Load(e)
		if !ok {
			return current
		}

		var data map[ID][]byte

		if !slices.ContainsFunc(tips, func(t ID) bool { return current[t] == nil }) {
			return current
		}

		address := p.address(key)
		pending := p.store.pendingRecords(address)

		for _, t := range tips {
			if current[t] != nil {
				continue
			}

			raw := pending[t]
			if raw == nil && data == nil {
				records, _, err := p.store.Read(address)
				data = make(map[ID][]byte, len(records))

				if err != nil {
					slog.Error("graphstore read", "key", key, "error", err)

					continue
				}

				for _, r := range records {
					data[r.ID] = r.Data
				}
			}

			if raw == nil {
				raw = data[t]
			}

			if raw == nil || current[t] != nil {
				continue
			}

			eff := new(pb.Effect)
			if err := effects.UnmarshalEffect(raw, eff); err != nil {
				slog.Error("graphstore decode", "key", key, "tip", t, "error", err)

				continue
			}

			current[t] = eff
		}

		return current
	})
	effects.Hooks.StoreEffects.Add(5, func(e *effects.Engine, key string, records ...effects.EffectRecord) {
		p, ok := active.Load(e)
		if !ok {
			return
		}

		batch := make([]Record, 0, len(records))
		for _, r := range records {
			data, err := effects.MarshalEffect(r.Effect)
			if err != nil {
				slog.Error("graphstore encode", "key", key, "tip", r.Tip, "error", err)

				continue
			}

			batch = append(batch, Record{ID: r.Tip, Data: data})
		}

		if len(batch) == 0 {
			return
		}

		if _, err := p.store.Append(p.address(key), batch); err != nil {
			slog.Error("graphstore append", "key", key, "error", err)
		}
	})
	// Retain the immutable history of a key until deletion. A physical
	// hole alone cannot tell a recovering reader which boundary was valid.
	effects.Hooks.PublishFrontier.Add(5, func(e *effects.Engine, key string, deleted bool, tips ...ID) {
		p, ok := active.Load(e)
		if !ok {
			return
		}

		var err error
		if deleted {
			_, err = p.store.Delete(p.address(key))
		} else {
			_, err = p.store.Publish(p.address(key), tips)
		}

		if err != nil {
			slog.Error("graphstore frontier", "key", key, "error", err)
		}
	})
	effects.Hooks.Drain.Add(20, func(e *effects.Engine) {
		p, ok := active.LoadAndDelete(e)
		if !ok {
			return
		}

		if err := p.store.Close(); err != nil {
			slog.Error("graphstore drain", "error", err)
		}
	})
}
