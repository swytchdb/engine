// Package cloud owns the Swytch Cloud outbox, reads and membership discovery.
// Importing it registers the hooks. Only engines configured with Config open
// a cloud client.
package cloud

import (
	"fmt"
	"sync"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// Config enables cloud storage when included in EngineConfig.Modules.
type Config struct {
	ConnectionSecret string
	Version          string
}

// Different engines can open and close while other engines publish.
var clients sync.Map // *effects.Engine -> *CloudSync

// ForEngine returns the client owned by e, or nil if cloud is disabled.
func ForEngine(e *effects.Engine) *CloudSync {
	v, _ := clients.Load(e)
	cs, _ := v.(*CloudSync)

	return cs
}

func init() { Register() }

// Register restores the cloud hooks after effects.Hooks.Reset in tests.
func Register() {
	effects.Hooks.ModInit.Add(10, configure)
	effects.Hooks.ModStart.Add(10, func(e *effects.Engine) error {
		if cs := ForEngine(e); cs != nil {
			return cs.Start()
		}

		return nil
	})
	effects.Hooks.Drain.Add(10, func(e *effects.Engine) {
		if cs := ForEngine(e); cs != nil {
			cs.Stop()
		}
	})
	effects.Hooks.OnLocalEffect.Add(10, func(e *effects.Engine, tip effects.Tip, eff *pb.Effect) {
		cs := ForEngine(e)
		if cs == nil || !cs.beginPublication() {
			return
		}
		defer cs.publishers.Done()

		cs.handleLocalEffect(tip, eff)
	})
	effects.Hooks.GetEffect.Add(20, func(e *effects.Engine, _ string, tip effects.Tip, current *pb.Effect) *pb.Effect {
		if current != nil {
			return current
		}

		cs := ForEngine(e)
		if cs == nil {
			return nil
		}
		// Cloud blobs are addressed by tip. Any miss leaves the next
		// provider free to supply the effect.
		eff, err := cs.fetchEffect(cs.ctx, tip)
		if err != nil {
			return nil
		}

		return eff
	})
}

func configure(e *effects.Engine, cfg effects.EngineConfig) (effects.EngineConfig, error) {
	for _, opt := range cfg.Modules {
		c, ok := opt.(Config)
		if !ok {
			continue
		}

		if c.ConnectionSecret == "" {
			return cfg, fmt.Errorf("cloud: missing connection secret")
		}

		if ForEngine(e) != nil {
			return cfg, fmt.Errorf("cloud: duplicate configuration")
		}

		cs, err := New(e, c.ConnectionSecret, c.Version)
		if err != nil {
			return cfg, err
		}

		clients.Store(e, cs)
		e.SetCloudReader(cs)
	}

	return cfg, nil
}
