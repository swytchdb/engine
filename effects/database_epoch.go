// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"strings"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/internal/graphstore"
	"github.com/swytchdb/engine/keytrie"
)

// DatabaseEpochKey is the replicated additive counter advanced by FLUSHALL.
const DatabaseEpochKey = "__swytch:epoch"
const epochAddress = keytrie.LogicalKeyPrefix + DatabaseEpochKey

func epochIncrement() *pb.Effect {
	return &pb.Effect{
		Key: []byte(DatabaseEpochKey), IKey: []byte(epochAddress),
		Kind: &pb.Effect_Data{Data: &pb.DataEffect{
			Op:         pb.EffectOp_INSERT_OP,
			Collection: pb.CollectionKind_SCALAR,
			Merge:      pb.MergeRule_ADDITIVE_INT,
			Value:      &pb.DataEffect_IntVal{IntVal: 1},
		}},
	}
}

// Older clients and peers express FLUSHALL as a remove on FlushKey. Treat
// that operation as one increment at ingress. Keeping its original reference
// and deps lets duplicate delivery and partition merges use normal DAG rules.
func normalizeFlushEffect(eff *pb.Effect) {
	if string(eff.GetIKey()) != logicalAddress(FlushKey) {
		return
	}
	if eff.GetData().GetOp() == pb.EffectOp_REMOVE_OP {
		increment := epochIncrement()
		eff.Key, eff.IKey, eff.Kind = increment.Key, increment.IKey, increment.Kind
	} else if eff.GetSubscription() != nil {
		eff.Key, eff.IKey = []byte(DatabaseEpochKey), []byte(epochAddress)
	}
}

func preservedByFlush(key string) bool {
	return strings.HasPrefix(keytrie.LogicalKeyString(key), "__swytch:")
}

func (e *Engine) resolvedEpoch() (uint64, error) {
	// The system counter is nontransactional. Reduce its ordinary effects and
	// snapshots without subscription discovery, compaction, or bind arbitration.
	state, _, err := e.reconstructWithView(epochAddress, e.index.ContainsInternal(epochAddress).Tips(), "", false, &snapshotReadView{historical: true})
	return uint64(state.GetScalar().GetIntVal()), err
}

func (e *Engine) refreshDatabaseEpoch() {
	e.epochMu.Lock()
	epoch, err := e.resolvedEpoch()
	if err != nil {
		e.epochMu.Unlock()
		slog.Warn("database epoch reconstruction failed", "error", err)
		return
	}
	if epoch == e.flushGeneration.Load() {
		e.epochMu.Unlock()
		return
	}
	for _, key := range e.index.KeysInternal() {
		if preservedByFlush(key) {
			continue
		}
		tips, ls := e.index.DeleteForFlushInternal(key)
		if tips != nil {
			e.releaseChainRefs(key, tips.Tips(), ls)
			if e.tier != nil {
				e.tier.policy.forget(key)
			}
		}
	}
	e.flushGeneration.Store(epoch)
	e.epochMu.Unlock()
	if e.tier != nil {
		e.tier.wakeEpochCleanup()
	}
	e.notifyKeyChanged(FlushKey)
	if e.OnFlushAll != nil {
		e.OnFlushAll()
	}
}

// Canonical trie addresses start with 0 or 1. Keep the existing address for
// system graphs and epoch zero. Later user generations occupy disjoint keys.
func (e *Engine) storageEpoch(key string) uint64 {
	epoch := e.flushGeneration.Load()
	if epoch != 0 && preservedByFlush(key) {
		return 0
	}
	return epoch
}

func (e *Engine) storageAddress(key string) string {
	epoch := e.storageEpoch(key)
	if epoch == 0 {
		return key
	}
	var prefix [9]byte
	prefix[0] = 2
	binary.BigEndian.PutUint64(prefix[1:], epoch)
	return string(prefix[:]) + key
}

func unpackStorageAddress(address string) (string, uint64) {
	if len(address) >= 9 && address[0] == 2 {
		return address[9:], binary.BigEndian.Uint64([]byte(address[1:9]))
	}
	return address, 0
}

func (t *diskTier) wakeEpochCleanup() {
	select {
	case t.epochWake <- struct{}{}:
	default:
	}
}

// Work on a database generation only after its counter has reached disk.
// Interrupted cleanup is rediscovered by startup inventory.
func (e *Engine) reclaimFlushedGraphs(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-e.tier.epochWake:
		}
		epoch := e.flushGeneration.Load()
		if err := e.persistKey(context.Background(), epochAddress, true); err != nil {
			if errors.Is(err, graphstore.ErrBusy) {
				// A full lane leaves the global reclamation job eligible.
				select {
				case <-stop:
					return
				case <-time.After(time.Second):
					e.tier.wakeEpochCleanup()
				}
			} else {
				slog.Warn("could not checkpoint database epoch", "error", err)
			}
			continue
		}
		// Finish earlier builders before inventory so a late old publication
		// cannot escape this reclamation pass. Admission stays open.
		if err := e.tier.store.Sync(); err != nil {
			slog.Warn("could not drain before epoch reclamation", "error", err)
			continue
		}
		err := e.tier.store.ReclaimKeys(func(address string) bool {
			key, generation := unpackStorageAddress(address)
			return generation < epoch && !preservedByFlush(key)
		}, stop)
		if err != nil {
			slog.Warn("could not reclaim flushed graphs", "error", err)
		}
	}
}
