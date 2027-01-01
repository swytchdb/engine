package policy

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// configurationWatcher projects ordinary subscribed keys into the policy module's immutable
// configuration. Callbacks only enqueue; reconstruction runs off-path.
type configurationWatcher struct {
	bindings

	engine  *effects.Engine
	state   *runtimeState
	changed chan struct{}
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func (w *configurationWatcher) notify(key string) {
	if key == w.cluster || key == w.keys || key == w.placement {
		select {
		case w.changed <- struct{}{}:
		default:
		}
	}
}

func (w *configurationWatcher) refresh() error {
	var peers []pb.NodeID

	if !w.state.ready.Load() {
		view := w.state.topology.Load()
		if view == nil {
			return effects.ErrBootstrapIncomplete
		}

		for id, participant := range *view {
			if id != w.state.id && participant.Connected {
				peers = append(peers, id)
			}
		}

		if len(*view) > 1 && len(peers) == 0 {
			return effects.ErrBootstrapIncomplete
		}
	}

	// Always enroll, including absent configuration keys. On join, explicitly
	// exchange frontiers even if the local subscription was recovered.
	for _, key := range []string{w.cluster, w.keys, w.placement} {
		if err := w.engine.RefreshSubscription(key, peers); err != nil {
			return err
		}
	}

	// Observation must not compact: a compaction effect triggers observers on
	// every node and can turn concurrent snapshots into a feedback loop.
	ctx := w.engine.NewReadOnlyContext()

	cluster, _, err := ctx.GetSnapshot(w.cluster)
	if err != nil {
		return err
	}

	keys, _, err := ctx.GetSnapshot(w.keys)
	if err != nil {
		return err
	}

	deployment, _, err := ctx.GetSnapshot(w.placement)
	if err != nil {
		return err
	}

	if err := w.state.publish(deployment); err != nil {
		return err
	}

	mode, clusterErr := ClusterSafetyMode(cluster)

	overrides, keysErr := KeySafetyModes(keys)
	if err := errors.Join(clusterErr, keysErr); err != nil {
		// Stored policy is untrusted input. Apply the same defaults on live
		// updates and startup, and keep watching for a corrected value.
		slog.Warn("policy: invalid configuration; using defaults", "error", err)

		mode = SafeMode
		overrides = nil
	}

	UpdateSafetyRules(w.engine, mode, SafetyRules(overrides))

	return nil
}

func (w *configurationWatcher) start(parent context.Context) error {
	ctx, cancel := context.WithCancel(parent)

	w.cancel = cancel
	for {
		err := w.refresh()
		if err == nil {
			break
		}

		if errors.Is(err, ErrIneligible) {
			cancel()

			return err
		}

		slog.Warn("policy: waiting for cluster configuration", "error", err)

		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(200 * time.Millisecond):
		}
	}

	w.state.ready.Store(true)

	w.wg.Go(func() {
		var retry <-chan time.Time

		for {
			select {
			case <-ctx.Done():
				return
			case <-w.changed:
			case <-retry:
			}

			retry = nil

			if err := w.refresh(); err != nil {
				slog.Warn("policy: configuration update failed; retaining previous policy", "error", err)

				retry = time.After(time.Second)
			}
		}
	})

	return nil
}

func (w *configurationWatcher) stop() {
	if w.cancel != nil {
		w.cancel()
	}

	w.wg.Wait()
}
