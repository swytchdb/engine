// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.

//go:build immediate_eviction

package effects

// Exercise the same data-directory fixtures in every package, including
// callers that open their engines through Beacon. Leave memory-only tests alone.
type evictionTestMode bool

func (m *evictionTestMode) configure(cfg EngineConfig) { *m = cfg.DataDir != "" }
func (m evictionTestMode) immediate() bool             { return bool(m) }

// The last publisher still holds dag.mu. Drop the leaf's resident references
// including its tip IDs, while preserving the subscription.
func (e *Engine) evictForTest(key string, ls *leafState) {
	if !e.evictionTest.immediate() {
		return
	}

	e.releaseResidencyLocked(key, ls)
}
