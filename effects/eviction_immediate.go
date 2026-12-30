// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.

//go:build immediate_eviction

package effects

// Exercise the same data-directory fixtures in every package, including
// callers that open their engines through Beacon. Leave memory-only tests alone.
type evictionTestMode bool

func (m *evictionTestMode) configure(cfg EngineConfig) { *m = cfg.DataDir != "" }
func (m evictionTestMode) immediate() bool             { return bool(m) }

// The last publisher still holds dag.mu. Drop the leaf's resident references
// without deleting the frontier, changing subscriptions or waiting for storage.
func (e *Engine) evictForTest(key string, ls *leafState) {
	if !e.evictionTest.immediate() || !e.index.UnpinnedInternal(key, ls) {
		return
	}

	d := &ls.dag
	e.unchargeDAGLocked(d)
	d.first, d.node, d.more = Tip{}, nil, nil
	d.bytes, d.capacity, d.proofs, d.snapshots = 0, 0, 0, 0
	e.evictionEpoch.Add(1)
}
