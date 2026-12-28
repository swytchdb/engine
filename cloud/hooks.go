// Package cloud owns the Swytch Cloud outbox, reads and membership discovery.
// Importing it does not install hooks. The existing Beacon runtime still uses
// the callback and CloudReader interfaces.
package cloud

import (
	"context"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// Module holds the cloud state for each engine. Configure the map before
// dispatch and leave it unchanged while hooks are running.
type Module map[*effects.Engine]*CloudSync

// Register installs the module globally. It does not start workers or
// install the legacy publication callback used by CloudSync.Start.
func (m Module) Register() {
	effects.Hooks.OnLocalEffect.Add(10, func(e *effects.Engine, tip effects.Tip, eff *pb.Effect) {
		if cs := m[e]; cs != nil {
			cs.handleLocalEffect(tip, eff)
		}
	})
	effects.Hooks.GetEffect.Add(20, func(e *effects.Engine, _ string, tip effects.Tip, current *pb.Effect) *pb.Effect {
		if current != nil {
			return current
		}
		cs := m[e]
		if cs == nil {
			return nil
		}
		// Cloud blobs are addressed by tip. A miss or a failed request
		// leaves the next provider free to supply the effect.
		eff, err := cs.fetchEffect(context.Background(), tip)
		if err != nil {
			return nil
		}
		return eff
	})
}
