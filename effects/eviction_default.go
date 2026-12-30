// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.

//go:build !immediate_eviction

package effects

// Compile away the eviction test configuration in ordinary builds.
type evictionTestMode struct{}

func (evictionTestMode) configure(EngineConfig) {}
func (evictionTestMode) immediate() bool        { return false }
func (*Engine) evictForTest(string, *leafState) {}
