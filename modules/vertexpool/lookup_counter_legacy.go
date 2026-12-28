// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.

//go:build !go1.28

package vertexpool

import "sync/atomic"

type lookupCounter = atomic.Uint64
