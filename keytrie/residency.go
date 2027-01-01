// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package keytrie

// EvictFrontierInternal discards only the resident tip IDs. This does not
// publish, delete or alter the key count. The caller excludes local writers.
// Return the previous state, or nil if the leaf is ineligible.
func (c *Critbit[T]) EvictFrontierInternal(key string, data *T) *TipSet {
	if !c.mutationMu.TryRLock() {
		return nil
	}
	defer c.mutationMu.RUnlock()

	n := c.liveLeaf(key)
	if n == nil || n.data.Load() != data || n.pinned || n.pins.Load() != 0 {
		return nil
	}

	old := n.tips.Load()
	if old.Len() == 0 {
		return old
	}

	stub := NewStub()
	if !n.tips.CompareAndSwap(old, stub) {
		return nil
	}

	c.extraBytes.Add(tipSetBytes(stub) - tipSetBytes(old))

	return old
}
