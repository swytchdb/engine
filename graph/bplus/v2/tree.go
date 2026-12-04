// Package v2 implements B+ trees with predicate-validated lexical graph pages.
// Operations participate in the supplied context's transaction.
package v2

import (
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph/bplus"
)

const (
	Algorithm   = bplus.AlgorithmV2
	RootRegion  = bplus.RootRegion
	RegionLabel = bplus.RegionLabel
)

var (
	ErrExists        = bplus.ErrExists
	ErrNotFound      = bplus.ErrNotFound
	ErrCorrupt       = bplus.ErrCorrupt
	ErrUninitialized = bplus.ErrUninitialized
)

type (
	Tree    = bplus.Tree
	Options = bplus.Options
	Entry   = bplus.Entry
)

func Open(key string) *Tree { return bplus.OpenV2(key) }
func Create(c *effects.Context, key string, opts Options) (*Tree, error) {
	return bplus.CreateV2(c, key, opts)
}
