// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.

//go:build go1.28

package vertexpool

import "sync"

// Lookups update these statistics on every access. Only diagnostics read them.
type lookupCounter struct{ sync.Counter[uint64] }

func (c *lookupCounter) Load() uint64 { return c.Value() }
