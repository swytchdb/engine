/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

package effects

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	rand "math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/durability"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type ContextOptions int

// CanSeeInvisibleBinds returns true if the context allows seeing invisible binds.
// Note: this will not be implemented.
func (c ContextOptions) CanSeeInvisibleBinds() bool {
	return c&ContextOptions(SeeInvisibleBinds) != 0
}

// HasMvccView returns true if transactions have an MVCC view.
func (c ContextOptions) HasMvccView() bool {
	return c&ContextOptions(MvccViewOff) == 0
}

// HasReadObservations returns true if the context allows emitting read observations.
func (c ContextOptions) HasReadObservations() bool {
	return c&ContextOptions(EmitReadObservations) != 0
}

// HasMvccViewStatementScope returns true if the context has an MVCC view with statement scope.
func (c ContextOptions) HasMvccViewStatementScope() bool {
	return c&ContextOptions(MvccViewStatementScope) != 0
}

// HasMvccViewTransactionalScope returns true if the context has an MVCC view with transactional scope.
func (c ContextOptions) HasMvccViewTransactionalScope() bool {
	return c&ContextOptions(MvccViewTransactionalScope) != 0
}

type ContextOption int

const (
	SeeInvisibleBinds          ContextOption = 1
	EmitReadObservations       ContextOption = 2
	MvccViewOff                ContextOption = 4
	MvccViewStatementScope     ContextOption = 8
	MvccViewTransactionalScope ContextOption = 16
)

var (
	MysqlReadUncommitted = []ContextOption{SeeInvisibleBinds, MvccViewOff}
	MysqlReadCommitted   = []ContextOption{MvccViewStatementScope}
	MysqlRepeatableRead  = []ContextOption{MvccViewTransactionalScope}
	MysqlSerializable    = []ContextOption{MvccViewTransactionalScope, EmitReadObservations}
)

func ContextWith(options ...ContextOption) ContextOptions {
	opts := ContextOptions(0)

	for _, o := range options {
		opts |= ContextOptions(o)
	}

	return opts
}

// Context tracks per-key state for dep chaining (Emit) and deferred
// index update + broadcast (Flush). One Context per command invocation.
// A context may be reused after Flush or Abort, but is not safe for concurrent use.
type Context struct {
	engine      *Engine
	traceCtx    context.Context // carries the active OTel span for this command
	inTx        bool
	txnID       string
	keys        map[string]*contextKey
	pending     *contextChange            // linked pending states retained by this context and its savepoints
	reads       map[string]*contextChange // transaction-owned first-read markers
	watchedKeys map[string][]Tip          // live frontier at the first WATCH of each key
	txSnapshot  *transactionSnapshot      // compact boundary and lazily captured causal history
	history     historyOverlay
	readErr     error // failed transactional reads must not flush queued writes

	// readOnly marks a context used only for read-only, non-transactional
	// commands. Such a context may answer a read-miss from the cluster key
	// filters without subscribing (free misses), and skips chain compaction.
	// Recording an observation or emitting an effect makes it writable.
	readOnly bool
	txnOpts  ContextOptions
}

type pendingSnapshot struct {
	tip    Tip
	effect *pb.Effect
}

type contextKey struct {
	address     []byte             // immutable canonical address shared by pending effects
	change      *contextChange     // latest pending change for this key
	initialTips *keytrie.TipSet    // raw frontier before transactional visibility filtering
	consumed    *keytrie.TipSet    // dependencies of the first pending effect
	lastOffset  Tip                // most recently written effect (nodeID + offset)
	notifies    []*pb.OffsetNotify // all notifies in emit order — every effect must be broadcast for durability

	// Transaction metadata (only populated when inTx)
	readOnly   bool              // no data or row writes on this key
	watched    bool              // true if this key was added via WATCH (SSI fork detection in flushTx)
	collection pb.CollectionKind // collection kind
	elementIDs [][]byte          // element IDs touched
	hasData    bool              // at least one DataEffect emitted

	// Notification intent — tracks whether this key should wake blocked clients
	shouldNotifyData   bool // an INSERT_OP was the last data-modifying op on this key
	shouldNotifyDelete bool // a full-key REMOVE was the last data-modifying op

	// Apply subscriptions after updateIndex creates the leaf required
	// by the memory store, before broadcasting the change.
	subOps []subOp
}

// subOp is a deferred peer-subscriber mutation; see contextKey.subOps.
type subOp struct {
	peer        pb.NodeID
	unsubscribe bool
}

// NewContext creates a new write context bound to the engine.
func (e *Engine) NewContext() *Context {
	return &Context{
		engine:  e,
		txnOpts: ContextWith(MysqlSerializable...),
	}
}

// NewReadOnlyContext creates a context for read-only, non-transactional
// commands. It uses the per-node cluster key filters to answer a read-miss
// without issuing a subscription — a key no peer holds returns nil for free.
// Explicit observations or effect emission promote it to a write context.
// It must not be used inside MULTI/EXEC (SSI reads must subscribe).
func (e *Engine) NewReadOnlyContext() *Context {
	return &Context{
		engine:   e,
		readOnly: true,
		txnOpts:  ContextWith(MysqlSerializable...),
	}
}

func (c *Context) SetTxnOpts(opts ContextOptions) {
	c.txnOpts = opts
}

func (c *Context) TxnOpts() ContextOptions {
	return c.txnOpts
}

// PendingKeys returns the names of all keys with pending effects in
// this Context. Callers use this to acquire per-key locks before
// calling Flush — Flush's fork-choice critical section races with
// any other Flush on the same key, and the handler layer (redis
// handler, sql handler) is where that serialisation belongs.
func (c *Context) PendingKeys() []string {
	if c == nil || len(c.keys) == 0 {
		return nil
	}

	out := make([]string, 0, len(c.keys))
	for k := range c.keys {
		out = append(out, wireKey(k))
	}

	return out
}

// PendingKeysInternal returns complete addresses for graph-library locking.
func (c *Context) PendingKeysInternal() []string {
	if c == nil {
		return nil
	}

	out := make([]string, 0, len(c.keys))
	for key := range c.keys {
		out = append(out, key)
	}

	return out
}

// SetTraceCtx sets the OTel trace context for this command.
func (c *Context) SetTraceCtx(ctx context.Context) {
	c.traceCtx = ctx
}

// TraceCtx returns the OTel trace context, or context.Background() if none set.
func (c *Context) TraceCtx() context.Context {
	if c.traceCtx != nil {
		return c.traceCtx
	}

	return context.Background()
}

// GetSnapshot returns the current materialized state of a key, including
// any unflushed effects from this context. Within MULTI/EXEC, earlier
// commands' effects are in the log but not yet in the index; this method
// reconstructs from the log so commands within the same transaction can
// see each other's writes.
// The returned ReducedEffect is immutable and may be shared by later reads.
//
// When a txSnapshot is active (MULTI/EXEC with SSI), reads for keys not
// yet in the context use the snapshot instead of the live index, and a
// NOOP is emitted to record the read in the causal structure.
func (c *Context) GetSnapshot(key string) (*pb.ReducedEffect, []Tip, error) {
	return c.GetSnapshotInternal(logicalAddress(key))
}

// GetSnapshotInternal uses a complete trie address.
func (c *Context) GetSnapshotInternal(key string) (*pb.ReducedEffect, []Tip, error) {
	return c.readSnapshot(key, true)
}

// ReadForPredicate returns the same transactional view as GetSnapshotInternal
// without emitting a whole-key read. The caller must certify the result,
// including absence, with an explicit predicate. Routing reads are covered
// by the reached leaf's structural and value predicates.
func (c *Context) ReadForPredicate(key string) (*pb.ReducedEffect, []Tip, error) {
	return c.readSnapshot(key, false)
}

// ReadCausalInternal reads committed state without selecting a transaction
// view for navigation. Preserve local edits and any already selected view.
// A caller observing the result must pass its returned tips to Emit.
func (c *Context) ReadCausalInternal(key string) (*pb.ReducedEffect, []Tip, error) {
	if tracing.Enabled() {
		_, span := tracing.Tracer().Start(c.TraceCtx(), "effects.read_causal")
		defer span.End()
	}

	if c.readErr != nil {
		return nil, nil, c.readErr
	}

	if _, pending := c.keys[key]; pending || (c.txSnapshot != nil && c.txSnapshot.views[key] != nil) {
		return c.ReadForPredicate(key)
	}

	state, tips, chainLen, err := c.engine.GetSnapshotInternal(key)
	if err != nil {
		if c.txSnapshot != nil {
			c.readErr = err
		}

		return nil, nil, err
	}

	if c.txSnapshot != nil {
		c.markForCompaction(key, state, chainLen)
	}

	return filterSnapshot(state), tips, nil
}

func (c *Context) readSnapshot(key string, recordRead bool) (*pb.ReducedEffect, []Tip, error) {
	if c != nil && c.txSnapshot != nil && slog.Default().Enabled(c.TraceCtx(), slog.LevelDebug) {
		s := c.txSnapshot

		decisions, ambiguous, evidence := len(s.decided), s.ambiguous, s.clocks
		defer func() {
			slog.DebugContext(c.TraceCtx(), "mvcc: read work", "key", key,
				"additional_history", len(s.decided) > decisions,
				"additional_evidence", s.clocks != evidence,
				"ambiguous_inclusion", s.ambiguous > ambiguous,
				"failed", c.readErr != nil)
		}()
	}

	result, tips, err := c.getSnapshot(key, recordRead)
	if err != nil && c != nil && c.txSnapshot != nil {
		c.readErr = err
	}

	return result, tips, err
}

func (c *Context) getSnapshot(key string, recordRead bool) (*pb.ReducedEffect, []Tip, error) {
	if c == nil {
		return nil, nil, nil
	}

	if c.readErr != nil {
		return nil, nil, c.readErr
	}

	if tracing.Enabled() {
		_, snapSpan := tracing.Tracer().Start(c.TraceCtx(), "effects.get_snapshot",
			trace.WithAttributes(attribute.String("effect.key", tracing.Key(key))))
		defer snapSpan.End()
	}

	ck, hasPending := c.keys[key]
	if c.engine.tier != nil && (hasPending || c.txSnapshot != nil) && c.engine.index.PinInternal(key) {
		defer c.engine.index.UnpinInternal(key)
		// A saved view or pending observation can outlive residency of its
		// committed base. Restore that base before walking the selected tips.
		c.engine.tryHydrate(key)
	}

	if !hasPending {
		// SSI: if we have a snapshot, read from it instead of the live index
		if c.txSnapshot != nil {
			return c.getSnapshotFromTx(key, recordRead)
		}
		// No unflushed effects for this key — delegate to committed state.
		// A definite miss (nothing local, no peer filter admits the key) is
		// answered by engine.GetSnapshot's free-miss gate without announcing
		// a subscription; with Cloud configured its backstop still checks
		// durable storage before deciding the read is a miss.
		result, tips, chainLen, err := c.engine.GetSnapshotInternal(key)
		if err != nil {
			return nil, nil, err
		}

		if c.shouldSnapshot(result, chainLen) {
			if err := c.emitStateSnapshot(key, result, tips); err != nil {
				return nil, nil, err
			}
		}

		return filterSnapshot(result), tips, nil
	}

	// Emit chains this key's writes to the selected base. A transactional
	// read starts at that local frontier, even when the live index advances.
	reconTips := []Tip{ck.lastOffset}

	var view *snapshotReadView

	if c.txSnapshot != nil {
		if err := c.txSnapshot.prepare(c.TraceCtx(), []string{key}); err != nil {
			return nil, nil, err
		}

		view = c.txSnapshot.views[key]
		c.engine.retainReadTips(&c.history, key, reconTips)
	} else {
		// Nontransactional pending reads also observe concurrent live writes.
		for _, tip := range c.engine.index.ContainsInternal(key).Tips() {
			if tip != ck.lastOffset {
				reconTips = append(reconTips, tip)
			}
		}
	}

	result, chainLen, err := c.engine.reconstructRead(key, reconTips, c.txnID, view, nil, c.txSnapshot)
	if err != nil {
		return nil, nil, err
	}

	if view != nil && c.shouldSnapshot(result, chainLen) {
		// This materialization includes tentative writes. Its lifetime and
		// visibility follow this transaction; a rollback discards the affected keys.
		if c.txSnapshot.checkpoints == nil {
			c.txSnapshot.checkpoints = make(map[string]*pendingSnapshot)
		}

		c.txSnapshot.checkpoints[key] = &pendingSnapshot{tip: ck.lastOffset, effect: &pb.Effect{
			IKey: []byte(key), TxnId: c.txnID,
			Kind: &pb.Effect_Snapshot{Snapshot: &pb.SnapshotEffect{State: cloneReduced(result)}},
		}}
	}

	if c.txSnapshot != nil {
		result = filterSnapshotAt(result, c.txSnapshot.expiryAt)
	} else {
		result = filterSnapshot(result)
	}

	tips := ck.initialTips.Tips()
	if c.txSnapshot != nil {
		tips = ck.consumed.Tips()
	}

	return result, tips, nil
}

// GetSnapshots reads an ordinary batch from a shared reconstruction view.
// Transactional and pending-effect contexts retain their SSI/read-your-writes
// path, including read-set NOOPs; they must not switch to a live read view.
func (c *Context) GetSnapshots(keys []string) ([]*pb.ReducedEffect, error) {
	internalKeys := make([]string, len(keys))
	for i, key := range keys {
		internalKeys[i] = logicalAddress(key)
	}

	return c.GetSnapshotsInternal(internalKeys)
}

// GetSnapshotsInternal reads complete trie addresses.
func (c *Context) GetSnapshotsInternal(keys []string) ([]*pb.ReducedEffect, error) {
	results := make([]*pb.ReducedEffect, len(keys))
	if c == nil {
		return results, nil
	}

	if c.readErr != nil {
		return nil, c.readErr
	}

	if c.inTx || c.txSnapshot != nil || len(c.keys) != 0 {
		if c.txSnapshot != nil {
			s := c.txSnapshot
			decisions, ambiguous, evidence := len(s.decided), s.ambiguous, s.clocks

			if err := c.txSnapshot.prepare(c.TraceCtx(), keys); err != nil {
				c.readErr = err

				return nil, err
			}

			slog.DebugContext(c.TraceCtx(), "mvcc: batch preparation work", "keys", keys,
				"additional_history", len(s.decided) > decisions,
				"additional_evidence", s.clocks != evidence,
				"ambiguous_inclusion", s.ambiguous > ambiguous)
		}

		for i, key := range keys {
			var err error

			results[i], _, err = c.GetSnapshotInternal(key)
			if err != nil {
				return nil, err
			}
		}

		return results, nil
	}

	results, err := c.engine.GetSnapshotsInternal(c.TraceCtx(), keys)
	if err != nil {
		return nil, err
	}

	for i := range results {
		results[i] = filterSnapshot(results[i])
	}

	return results, nil
}

func (c *Context) markForCompaction(key string, result *pb.ReducedEffect, chainLen int) {
	if c.shouldSnapshot(result, chainLen) {
		if c.txSnapshot.compact == nil {
			c.txSnapshot.compact = make(map[string]bool)
		}

		c.txSnapshot.compact[key] = true
	}
}

func (c *Context) shouldSnapshot(result *pb.ReducedEffect, chainLen int) bool {
	threshold := 5 + rand.IntN(10)
	if c.engine.broadcaster == nil {
		threshold = 5
	}

	return !c.readOnly && result != nil && chainLen >= threshold
}

// emitStateSnapshot reuses a materialized read, preserving its exact frontier.
// The caller decides when to publish the resulting non-transactional snapshot.
func (c *Context) emitStateSnapshot(key string, result *pb.ReducedEffect, tips []Tip) error {
	// The read may alias a cached reduction. Own the emitted state before
	// recording membership for peers bootstrapping after history reclamation.
	state := cloneReduced(result)

	state.Subscribers = c.engine.snapshotSubscribers(key)
	if err := c.engine.subscriptionErr(); err != nil {
		return err
	}

	snapshot := &pb.SnapshotEffect{Collection: state.GetCollection(), State: state}

	for _, tip := range tips {
		eff, err := c.engine.getEffect(key, tip)
		if err == nil && eff.GetSnapshot() != nil {
			snapshot.PrevSnapshot = toPbRef(tip)

			break
		}
	}

	address := []byte(key)
	return c.Emit(&pb.Effect{
		Key: keytrie.WireKeyBytes(address), IKey: address,
		Kind: &pb.Effect_Snapshot{Snapshot: snapshot},
	}, tips)
}

// Plain reads record a NOOP. Predicate readers emit their own evidence
// using the same frozen frontier via transactionSnapshot.writeTips.
func (c *Context) getSnapshotFromTx(key string, recordRead bool) (*pb.ReducedEffect, []Tip, error) {
	slog.Debug("getSnapshotFromTx: entry", "key", key, "txn_id", c.txnID)

	if err := c.txSnapshot.prepare(c.TraceCtx(), []string{key}); err != nil {
		return nil, nil, err
	}

	view := c.txSnapshot.views[key]
	frontier := view.frontiers[key]
	tipOffsets := slices.Concat(frontier.resolved, view.anchors[key])
	c.engine.retainReadTips(&c.history, key, tipOffsets)

	var result *pb.ReducedEffect

	var chainLen int

	if len(tipOffsets) != 0 {
		var err error

		result, chainLen, err = c.engine.reconstructRead(key, tipOffsets, c.txnID, view, &frontier.resolved, nil)
		if err != nil {
			return nil, nil, err
		}
		// Freeze the value roots, including any visible anchors. Keep the
		// original index identity separately for admission.
		view.frontiers[key] = frontier
		delete(view.anchors, key)
		c.engine.retainReadTips(&c.history, key, frontier.resolved)
	}

	snapshotTips := slices.Clone(frontier.resolved)

	// Keep the observation on its original frontier. A winning bind can
	// compact this key in its verdict, including any subsequent writes.
	c.markForCompaction(key, result, chainLen)

	result = filterSnapshotAt(result, c.txSnapshot.expiryAt)

	if !recordRead || !c.TxnOpts().HasReadObservations() {
		return result, snapshotTips, nil
	}

	// Serializable reads include absence. An empty historical
	// frontier is still a dependency: omitting it from c.keys would omit it
	// from SSI validation and the Bind, allowing absent-key write skew.
	// Emit retains the frozen data frontier, adding only subscription metadata.
	address := []byte(key)
	if err := c.Emit(&pb.Effect{
		Key: keytrie.WireKeyBytes(address), IKey: address,
		Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}},
	}, snapshotTips); err != nil {
		slog.Error("getSnapshotFromTx: NOOP emit failed", "key", key, "error", err)

		return nil, nil, err
	}

	c.pending.readTxn = c.txnID

	return result, snapshotTips, nil
}

// Observe returns the live subscribed frontier without reconstructing the value.
func (c *Context) Observe(key string) ([]Tip, error) {
	return c.ObserveInternal(logicalAddress(key))
}

// ObserveInternal uses a complete trie address. The caller owns the returned slice.
func (c *Context) ObserveInternal(key string) ([]Tip, error) {
	if c.engine.closed.Load() {
		return nil, durability.ErrClosed
	}

	if err := c.engine.ensureSubscribedBlocking(key); err != nil {
		return nil, err
	}

	return slices.Clone(c.engine.index.ContainsInternal(key).Tips()), nil
}

// Watch saves the current frontier for optimistic locking at EXEC.
func (c *Context) Watch(key string) error {
	return c.WatchInternal(logicalAddress(key))
}

// WatchInternal uses a complete trie address.
func (c *Context) WatchInternal(key string) error {
	if _, watched := c.watchedKeys[key]; watched {
		return nil
	}

	tips, err := c.ObserveInternal(key)
	if err != nil {
		return err
	}

	if c.watchedKeys == nil {
		c.watchedKeys = make(map[string][]Tip)
	}

	c.watchedKeys[strings.Clone(key)] = tips

	return nil
}

// ClearWatches removes the keys registered by WATCH.
func (c *Context) ClearWatches() {
	c.watchedKeys = nil

	if !c.inTx {
		c.txnID = ""
	}
}

// BeginTx marks subsequent effects as transactional.
// This is called by read-modify-write commands (INCR, LPUSH, etc.) for
// atomicity AND by handleExec for MULTI/EXEC. Watch processing is NOT
// done here — use CheckWatches after BeginTx for EXEC.
func (c *Context) BeginTx() {
	if c.inTx {
		return // nested transaction inherits outer
	}

	c.engine.pinHistory(&c.history)

	c.inTx = true
	if c.txnID == "" {
		c.txnID = c.engine.generateTxnID()
	}
	// O(1) with respect to indexed keys: capture only the temporal boundary.
	// Histories and bind closures are selected when a key is accessed.
	if c.txSnapshot == nil {
		c.txSnapshot = c.engine.newTransactionSnapshot()
		c.txSnapshot.history = &c.history
	}
}

func (c *Context) RefreshMvccView() {
	if c.inTx {
		c.txSnapshot = c.engine.newTransactionSnapshot()
		c.txSnapshot.history = &c.history // todo: this needed?
	}
}

// CheckWatches validates every WATCH before emitting NOOPs on the saved tips.
func (c *Context) CheckWatches() bool {
	if len(c.watchedKeys) == 0 {
		return true
	}

	if !c.inTx {
		return false
	}

	for key, observed := range c.watchedKeys {
		if !tipsEqual(observed, c.engine.index.ContainsInternal(key).Tips()) && c.engine.hasWritesSince(key, observed, c.txnID) {
			c.Abort()

			return false
		}
	}

	for key, observed := range c.watchedKeys {
		address := []byte(key)
		if err := c.emit(&pb.Effect{
			Key: keytrie.WireKeyBytes(address), IKey: address,
			Kind: &pb.Effect_Noop{Noop: &pb.NoopEffect{}},
		}, true, observed); err != nil {
			slog.Error("CheckWatches: transactional NOOP emit failed", "key", key, "error", err)

			c.Abort()

			return false
		}
	}

	c.watchedKeys = nil

	return true
}

// Abort discards pending index updates and broadcasts. Unpublished effects
// become reclaimable once no retained savepoint needs them.
func (c *Context) Abort() {
	c.reset()
	c.watchedKeys = nil
}

// Emit writes a single effect to the log. The context tracks per-key
// state so that consecutive effects on the same key form a dep chain.
// The index is NOT updated until Flush.
//
// Emit takes ownership of eff: it fills causality fields in place and
// caches the message itself, so the caller must not retain, reuse, or
// mutate eff (or its submessages) after the call. Key and IKey are immutable:
// callers may share their backing storage and must keep it immutable for
// every retained reference. Callers with recyclable key buffers must supply
// stable storage. Data payloads and element IDs may borrow parser buffers.
//
// For read-modify-write commands, pass the tip offsets returned by
// GetSnapshot as snapshotTips so that the first effect depends on the
// tips the handler actually read, not whatever the index contains now.
// Pure writes (SET, LPUSH) omit snapshotTips and Emit reads the index.
func (c *Context) Emit(eff *pb.Effect, snapshotTips ...[]Tip) error {
	return c.emit(eff, false, snapshotTips...)
}

func (c *Context) emit(eff *pb.Effect, watched bool, snapshotTips ...[]Tip) error {
	if c.engine.closed.Load() {
		return durability.ErrClosed
	}

	if err := prepareEffectAddress(eff); err != nil {
		return err
	}

	if c.readErr != nil {
		return c.readErr
	}

	before, exists := c.keys[string(eff.GetIKey())]

	var key string
	if exists {
		key = before.change.key
	} else {
		key = immutableKeyString(eff.GetIKey())
	}
	// The pending per-key chain already follows savepoint restoration.
	// Compare only predicates in this transaction, never other keys.
	if obs := eff.GetObservation(); c.inTx && obs != nil {
		for state := before; state != nil; state = state.change.before {
			if prior := state.change.observation; prior != nil && prior.GetTxnId() == c.txnID && proto.Equal(prior.GetObservation(), obs) {
				return nil
			}
		}
	}
	// The first pending change holds its selected ancestry through publication
	// or rollback. A retained savepoint can replay that change after Flush.
	retainAdmission := !exists
	if retainAdmission {
		c.engine.effectCache.holdAdmission(key)

		defer func() {
			if retainAdmission {
				c.engine.effectCache.finishPublication(key)
			}
		}()
	}

	// The effect must dep-reference our own SubscriptionEffect, or the
	// subscription's offset is orphaned in this node's DAG and the subscriber
	// graph splits brain (see ensureSubscribed). Reads no longer subscribe on
	// a definite miss (GetSnapshot's free-miss gate), so ANY context can reach
	// Emit unsubscribed — authority is claimed here, where state is created.
	// Allocation-free no-op when already subscribed.
	var subscribeErr error
	if c.inTx {
		// A fresh transactional key must discover its peer subscribers before
		// commit; an async announcement can leave both origins believing solo.
		subscribeErr = c.engine.ensureSubscribedBlocking(key)
	} else {
		subscribeErr = c.engine.ensureSubscribed(key)
	}

	if subscribeErr != nil {
		return subscribeErr
	}

	if tracing.Enabled() {
		_, emitSpan := tracing.Tracer().Start(c.TraceCtx(), "effects.emit",
			trace.WithAttributes(attribute.String("effect.key", tracing.Key(key))))
		defer emitSpan.End()
	}

	// Fill causality
	eff.Hlc = timestamppb.New(c.engine.clock.Now())
	eff.NodeId = uint64(c.engine.nodeID)

	eff.ForkChoiceHash = ComputeForkChoiceHash(c.engine.nodeID, eff.GetHlc())
	if c.inTx {
		eff.TxnId = c.txnID
	}

	// Fill deps
	ck := &contextKey{}
	if exists {
		*ck = *before
	}

	if watched {
		ck.watched = true
	}

	if !exists {
		var (
			tips *keytrie.TipSet
			view *snapshotReadView
		)
		if !watched && c.txSnapshot != nil {
			view = c.txSnapshot.views[key]
		}

		explicit := len(snapshotTips) > 0 && snapshotTips[0] != nil
		if watched || explicit {
			tips = keytrie.NewTipSet(snapshotTips[0]...)
			// A caller can supply a frontier from a different observation.
			if view != nil && !tipsEqual(snapshotTips[0], view.frontiers[key].resolved) {
				view = nil
			}
		} else if view != nil {
			tips = view.frontiers[key].index
		} else if c.txSnapshot != nil {
			selected, err := c.txSnapshot.writeTips(c.TraceCtx(), key)
			if err != nil {
				c.readErr = err

				return err
			}

			if len(selected) != 0 {
				tips = keytrie.NewTipSet(selected...)
			}
		} else {
			tips = c.engine.index.ContainsInternal(key)
		}

		consumed := tips
		if view != nil {
			tips = view.frontiers[key].index
			if !explicit {
				consumed = keytrie.NewTipSet(slices.Concat(view.frontiers[key].resolved, view.anchors[key])...)
			}
		} else if !watched {
			if resolved := c.engine.resolveTipDeps(tips.Tips()); !slices.Equal(resolved, tips.Tips()) {
				consumed = keytrie.NewTipSet(resolved...)
			}
		}

		if !watched && (c.inTx || len(snapshotTips) > 0 && snapshotTips[0] != nil) {
			// Subscribing after an observation creates metadata outside the observed
			// data frontier. Consume those subscription tips as well: leaving
			// them orphaned loses the shared causal base and can make future
			// retries abort forever on an already-spoken subscription tip.
			// Never adopt newer data, binds, or snapshots from the live index.
			var subscriptions []Tip

			for _, tip := range c.engine.index.ContainsInternal(key).Tips() {
				if parent, ok := c.engine.effectCache.Get(tip); ok && parent.GetSubscription() != nil {
					subscriptions = append(subscriptions, tip)
				}
			}

			if len(subscriptions) != 0 {
				tips = keytrie.NewTipSet(slices.Concat(tips.Tips(), subscriptions)...)
				consumed = keytrie.NewTipSet(slices.Concat(consumed.Tips(), subscriptions)...)
			}
		}

		ck.initialTips = tips
		ck.readOnly = c.inTx
		// A read can stage a snapshot before BeginTx. Its dependencies
		// remain the consumed frontier of any later bind on this key.
		ck.consumed = consumed
		if c.inTx || tips != nil {
			eff.Deps = toPbRefs(consumed.Tips())
		}
	} else {
		eff.Deps = []*pb.EffectRef{toPbRef(ck.lastOffset)}

		if watched {
			// Inline SSI commands may already have emitted effects on this key.
			// Preserve the pending chain as well as the WATCH dependencies.
			for _, tip := range snapshotTips[0] {
				if tip != ck.lastOffset {
					eff.Deps = append(eff.Deps, toPbRef(tip))
				}
			}
		}
	}

	// Track notification intent from DataEffect ops
	if data := eff.GetData(); data != nil {
		switch data.GetOp() {
		case pb.EffectOp_UNKNOWN_OP:
			// Unspecified operations leave notification intent unchanged.
		case pb.EffectOp_INSERT_OP:
			ck.shouldNotifyData = true
			ck.shouldNotifyDelete = false
		case pb.EffectOp_REMOVE_OP:
			if len(data.GetId()) == 0 {
				// Full key delete
				ck.shouldNotifyData = false
				ck.shouldNotifyDelete = true
			} else if data.GetCollection() == pb.CollectionKind_ORDERED || data.GetCollection() == pb.CollectionKind_KEYED {
				// Element remove on ordered/keyed collection — chain-wake
				// so the next blocked client gets a chance to pop
				ck.shouldNotifyData = true
			}
		}
	}

	// Track tx metadata
	if c.inTx {
		if data := eff.GetData(); data != nil {
			ck.readOnly = false
			ck.hasData = true

			ck.collection = data.GetCollection()
			if len(data.GetId()) > 0 {
				ck.elementIDs = append(ck.elementIDs, bytes.Clone(data.GetId()))
			}
		}
		// A RowWriteEffect is semantic evidence of a row-level write
		// on this key — flip readOnly so SSI's "any concurrent write
		// aborts" doesn't fire on write-carrying txs. The refined
		// predicate check in admission / classifyNackTip
		// handles conflict detection for these txs.
		if eff.GetRowWrite() != nil {
			ck.readOnly = false
		}
	}

	// Value compression (--compress): swap raw values for their compressed
	// form before the effect is owned, marshaled, cached, and broadcast —
	// the compressed form IS the effect everywhere downstream, and readers
	// inflate off the per-effect flag at the reduce boundary.
	if c.engine.compressValues {
		CompressEffectValues(eff)
	}

	if !exists {
		ck.address = eff.GetIKey()
	}

	eff.IKey = ck.address
	eff.Key = keytrie.WireKeyBytes(ck.address)
	ownEffectBytes(eff)

	offset, notify, err := c.rawEmit(eff)
	if err != nil {
		clearContextAppends(before, ck)

		return err
	}

	// Update contextKey
	ck.lastOffset = offset
	ck.notifies = append(ck.notifies, notify)
	c.readOnly = false

	// Defer peer-subscriber tracking to Flush: the subscriber set lives on the
	// key's leaf, which updateIndex only creates at Flush time. Self-subscribes
	// are filtered inside changePeer when applied.
	if sub := eff.GetSubscription(); sub != nil && !sub.GetEphemeral() {
		ck.subOps = append(ck.subOps, subOp{
			peer:        pb.NodeID(sub.GetSubscriberNodeId()),
			unsubscribe: sub.GetUnsubscribe(),
		})
	}

	c.recordChange(key, before, ck, offset)

	if c.inTx && eff.GetObservation() != nil {
		c.pending.observation = eff
		if !exists {
			// The first predicate is itself the retained read marker.
			c.pending.readTxn = c.txnID
		}
	}

	retainAdmission = false

	return nil
}

// ownEffectBytes copies the []byte fields of eff that can alias
// caller-pooled memory. Engine-built kinds (TxnBind, Snapshot,
// Subscription, Serialization, Noop) own their memory already — a
// Snapshot's ReducedEffect may share slices with cached effects, but
// cache memory is immutable and never recycled, so aliasing it is safe.
func ownEffectBytes(eff *pb.Effect) {
	switch k := eff.GetKind().(type) {
	case *pb.Effect_Data:
		d := k.Data
		d.Reference = bytes.Clone(d.GetReference())

		d.Id = bytes.Clone(d.GetId())
		if v, ok := d.GetValue().(*pb.DataEffect_Raw); ok {
			v.Raw = bytes.Clone(v.Raw)
		}
		// A compressed arm needs no clone: it only exists as fresh codec
		// output from CompressEffectValues, never as pooled parser memory.
	case *pb.Effect_Meta:
		k.Meta.ElementId = bytes.Clone(k.Meta.GetElementId())
	case *pb.Effect_PubsubMessage:
		m := k.PubsubMessage
		m.Channel = bytes.Clone(m.GetChannel())
		m.Payload = bytes.Clone(m.GetPayload())
	case *pb.Effect_RowWrite:
		rw := k.RowWrite

		rw.Pk = bytes.Clone(rw.GetPk())
		for _, col := range rw.GetColumns() {
			col.BlobVal = bytes.Clone(col.GetBlobVal())
		}
	case *pb.Effect_Observation:
		ownPredicateBytes(k.Observation.GetPredicate())
	}
}

func ownPredicateBytes(p *pb.Predicate) {
	if p == nil {
		return
	}

	if p.GetLiteral() != nil {
		p.Literal.BlobVal = bytes.Clone(p.GetLiteral().GetBlobVal())
	}

	ownPredicateBytes(p.GetChild())

	for _, c := range p.GetChildren() {
		ownPredicateBytes(c)
	}
}

// applySubOps applies a key's deferred peer-subscriber mutations after its leaf
// has been created by updateIndex.
func (c *Context) applySubOps(key string, ck *contextKey) error {
	for _, op := range ck.subOps {
		if err := c.engine.changePeer(key, op.peer, !op.unsubscribe); err != nil {
			return err
		}
	}

	return nil
}

// rawEmit is the core write path: serialize, write to log, cache, and
// build notify. The caller is responsible for setting all fields on the
// effect (Key, IKey, Hlc, NodeId, ForkChoiceHash, TxnId, Deps, Kind).
// Returns the log offset and the constructed OffsetNotify.
func (c *Context) rawEmit(eff *pb.Effect) (Tip, *pb.OffsetNotify, error) {
	offset := c.engine.nextOffset()

	if slog.Default().Enabled(c.TraceCtx(), slog.LevelDebug) {
		slog.Debug("Emit: wrote effect",
			"key", string(eff.GetIKey()), "offset", offset, "deps", eff.GetDeps(), "tx", eff.GetTxnId() != "")
	}

	frame, err := c.prepareNotifyFrame(eff, false)
	if err != nil {
		return Tip{}, nil, err
	}

	if c.engine.effectCache != nil {
		if err := c.engine.effectCache.Put(offset, eff); err != nil {
			return Tip{}, nil, err
		}
	}

	if c.engine.effectCache != nil && !c.engine.effectCache.incref(offset) {
		return Tip{}, nil, fmt.Errorf("retain pending effect %v: missing vertex", offset)
	}

	c.engine.fireLocalEffect(offset, eff)

	// The local effect hook can change the broadcaster after frame preparation.
	if frame == nil {
		return offset, nil, nil
	}

	notify := notifyWithFrame(offset, eff, frame, c.TraceCtx())

	return offset, notify, nil
}

func (c *Context) prepareNotifyFrame(eff *pb.Effect, canonicalBind bool) ([]byte, error) {
	if c.engine.broadcaster == nil {
		return nil, nil
	}

	if canonicalBind {
		return marshalNotifyFrame(eff.GetKey(), eff)
	}

	return c.engine.effectCache.marshalEffect(eff, func(wire *pb.Effect) ([]byte, error) {
		return marshalNotifyFrame(eff.GetKey(), effectForWire(wire))
	})
}

// Flush updates the index for all touched keys and broadcasts all
// notifications per key for durability, then resets the context for reuse.
func (c *Context) Flush() error { return c.flush(false) }

// FlushBeforeLeave sends a departing member's final notifications directly
// and waits for peer replies before the caller closes the transport.
func (c *Context) FlushBeforeLeave() error {
	if c.inTx {
		return errors.New("cannot depart during a transaction")
	}
	return c.flush(true)
}

func (c *Context) flush(leaving bool) error {
	if c.readErr != nil {
		err := c.readErr
		c.Abort()

		return err
	}

	if tracing.Enabled() {
		previous := c.traceCtx
		ctx, flushSpan := tracing.Tracer().Start(c.TraceCtx(), "effects.flush",
			trace.WithAttributes(attribute.Int("flush.keys", len(c.keys))))

		c.traceCtx = ctx
		defer func() { c.traceCtx = previous; flushSpan.End() }()
	}

	// Pace only contexts that published effects. An empty/read-only flush must
	// not wait behind write pressure. Publication finishes before the wait.
	wrote := len(c.keys) != 0

	var err error
	if !c.inTx {
		err = c.flushNonTx(leaving)
	} else {
		defer c.engine.unpinHistory(&c.history)

		err = c.flushTx()
	}

	if wrote {
		c.engine.backpressure(c.TraceCtx())
	} else {
		// Reads can fetch/cache effects too; keep background reclamation
		// prompt without making readers join the write-pressure wait.
		c.engine.wakeMemoryGovernor()
	}

	return err
}

// flushNonTx is the original Flush body for non-transactional writes.
func (c *Context) flushNonTx(leaving bool) error {
	var departureErr error
	var protect []string

	if slog.Default().Enabled(c.TraceCtx(), slog.LevelDebug) {
		slog.Debug("Flush: non-tx", "keys", len(c.keys))
	}

	// Publish and start replicating every key before waiting on any
	// acknowledgement, so a flush pays one replication round trip rather than
	// one per key. Each key's wait, and the callbacks that follow it, run in the
	// second loop in the same key order.
	type flushedKey struct {
		key  string
		ck   *contextKey
		wait func() error // nil when the key needs no acknowledgement
	}

	flushed := make([]flushedKey, 0, len(c.keys))
	async, _ := c.engine.broadcaster.(AsyncReplicator)

	for key, ck := range c.keys {
		mode := c.engine.modeForKey(key)

		var wait func() error

		if tracing.Enabled() {
			_, idxSpan := tracing.Tracer().Start(c.TraceCtx(), "flush.update_index",
				trace.WithAttributes(attribute.String("effect.key", tracing.Key(key))))
			defer idxSpan.End()
		}

		slog.Debug("Flush: updating index", "key", key, "offset", ck.lastOffset)
		c.publishPending(ck)
		c.engine.updateIndex(key, ck.initialTips, ck.lastOffset)

		if err := c.applySubOps(key, ck); err != nil {
			return err
		}

		if c.engine.broadcaster != nil {
			var bcastTrace []byte

			if tracing.Enabled() {
				bcastCtx, bcastSpan := tracing.Tracer().Start(c.TraceCtx(), "flush.broadcast",
					trace.WithAttributes(
						attribute.String("effect.key", tracing.Key(key)),
						attribute.Int("flush.mode", int(mode)),
						attribute.Int("flush.notifies", len(ck.notifies)),
					))
				defer bcastSpan.End()

				bcastTrace = tracing.InjectIntoBytes(bcastCtx)
			}

			for _, n := range ck.notifies {
				n.TraceContext = bcastTrace
			}
			// SafeMode downgrade: if no other node in the cluster holds this
			// key — and we're in the majority partition, so the filter view is
			// authoritative — the first-ACK wait has no target. Every peer
			// would NACK NotSubscribed and discard the write, so the wait is
			// pure latency ending in a swallowed error. Broadcast async
			// instead. This is the write-side mirror of the read-only
			// fast-miss: a key that exists nowhere needs no synchronous
			// handshake. Once any peer subscribes to the key,
			// clusterMaybeHasKey turns true and SafeMode resumes waiting.
			if mode == SafeMode &&
				c.engine.inMajorityPartition() &&
				!c.engine.clusterMaybeHasKey(key) {
				mode = UnsafeMode
			}

			if leaving {
				for _, n := range ck.notifies {
					departureErr = errors.Join(departureErr, c.engine.sendBeforeLeave(n))
				}
			} else if mode == SafeMode {
				// Pre-check already verified all peers are reachable.
				// Index is updated, so the write is committed — replicate
				// but don't fail the client if replication errors out.
				// Submit intermediate effects in emission order. Only the
				// final effect waits for a replication ACK.
				for _, n := range ck.notifies[:len(ck.notifies)-1] {
					c.engine.broadcaster.BroadcastWithData(n, n.GetEffectData())
				}

				last := ck.notifies[len(ck.notifies)-1]
				if async != nil {
					wait = async.ReplicateAsync(last, last.GetEffectData())
				} else {
					err := c.engine.broadcaster.Replicate(last, last.GetEffectData())
					wait = func() error { return err }
				}
			} else {
				for _, n := range ck.notifies {
					c.engine.broadcaster.BroadcastWithData(n, n.GetEffectData())
				}
			}
		}

		flushed = append(flushed, flushedKey{key: key, ck: ck, wait: wait})
	}

	for _, f := range flushed {
		key, ck := f.key, f.ck

		if f.wait != nil {
			if err := f.wait(); err != nil {
				if len(c.engine.broadcaster.PeerIDs()) == 0 {
					slog.Debug("SafeMode replication skipped: no peers", "key", key, "error", err)
				} else {
					slog.Warn("SafeMode replication failed after commit", "key", key, "error", err)
				}
			}
		}

		// Fire notification callbacks after effect is durable
		if ck.shouldNotifyData {
			c.engine.ownFilterAdd(key)

			if c.engine.OnKeyDataAdded != nil {
				c.engine.OnKeyDataAdded(wireKey(key))
			}
		}

		if ck.shouldNotifyDelete && c.engine.OnKeyDeleted != nil {
			c.engine.OnKeyDeleted(wireKey(key))
		}

		if t := c.engine.tier; t != nil && t.policy.requires(key) {
			protect = append(protect, key)
		}

		c.recordChange(key, ck, nil, Tip{})
	}

	c.releasePending()

	for _, f := range flushed {
		c.engine.reclaimPublished(f.key)
	}

	if len(protect) > 0 {
		return errors.Join(departureErr, c.engine.finishProtectedWrites(c.TraceCtx(), protect))
	}

	return departureErr
}

// flushTx implements the transactional commit protocol.
func (c *Context) flushTx() error {
	var keys []string

	err := c.flushTxWithProtection(&keys)
	if err == nil && len(keys) > 0 {
		return c.engine.finishProtectedWrites(c.TraceCtx(), keys)
	}

	return err
}

func (c *Context) flushTxWithProtection(protect *[]string) error {
	slog.Debug("Flush: transactional commit", "keys", len(c.keys))
	c.inTx = false

	c.releaseReadMarkers()

	compact := c.txSnapshot.compact

	c.txSnapshot = nil
	if len(c.keys) == 0 {
		return nil
	}

	// SafeMode pre-check: transactions block when in a minority partition.
	// Commutative (non-tx) writes are allowed — they merge on reconnect.
	if c.engine.broadcaster != nil {
		for key := range c.keys {
			if c.engine.modeForKey(key) == SafeMode {
				if !c.engine.broadcaster.InMajorityPartition() {
					c.reset()

					return ErrRegionPartitioned
				}

				break // one check is enough — reachability is per-region, not per-key
			}
		}
	}

	// Step 0.5: Ensure subscription for every key in the transaction.
	// Per whitepaper §3.3, a node must subscribe before any read or write.
	// If we're in a minority partition, ensureSubscribed returns an error
	// and the transaction must abort. Force the blocking bootstrap: the
	// commit protocol's fork-choice base-sharing requires the round-2 tip
	// collection to finish before the bind is emitted, so the txn path must
	// not take the async-announce shortcut even for a key held nowhere.
	for key := range c.keys {
		if err := c.engine.ensureSubscribedBlocking(key); err != nil {
			c.reset()

			return ErrRegionPartitioned
		}
	}

	// Validate the observed frontier, including newly bound observations.
	// An old tip retained alongside its descendant is not a new arrival.
	admissionChecks := make(map[string]*observationCheck, len(c.keys))

	for key, ck := range c.keys {
		// Only dependencies of the proposed bind are already observed.
		// A bind hidden by the horizon may have received our response and
		// must still be checked against this transaction before publication.
		check := c.engine.newAdmissionCheck(key, ck.consumed.Tips(), c.txnID, ck.lastOffset)

		admissionChecks[key] = check
		if check.changed() {
			return c.rejectAdmission(key, check, "preflight")
		}
	}

	batchBroadcaster := c.engine.transactionBroadcaster()

	var batchRecords []*pb.OffsetNotify

	// Publish locally first. Capable clusters receive the effects with the
	// bind, instead of starting an independent ingestion for every mutation.
	for key, ck := range c.keys {
		c.publishPending(ck)
		c.engine.updateIndex(key, ck.consumed, ck.lastOffset)

		if err := c.applySubOps(key, ck); err != nil {
			return err
		}

		// Register as pending tx tip
		if eff, _ := c.engine.effectCache.Get(ck.lastOffset); eff.GetNoop() == nil {
			c.engine.pendingTxTips.Store(ck.lastOffset, ck.consumed.Tips())
		}

		if c.engine.broadcaster != nil {
			if batchBroadcaster != nil {
				batchRecords = append(batchRecords, ck.notifies...)

				continue
			}

			for _, n := range ck.notifies {
				c.engine.broadcaster.BroadcastWithData(n, n.GetEffectData())
			}
		}
	}

	// Build the bind. Other tentative tips on the frontier are not abort
	// evidence: competing binds are adjudicated below and by peer responses.
	txnHLC := c.engine.clock.Now()
	hlcTs := timestamppb.New(txnHLC)
	bind := &pb.TransactionalBindEffect{
		TxnHlc:           timestamppb.New(txnHLC),
		OriginatorNodeId: uint64(c.engine.nodeID),
	}

	pendingKeys := make([]pendingTxnKey, 0, len(c.keys))
	for key, ck := range c.keys {
		// Use precisely the dependencies emitted before certification, even
		// if the horizon or pending tip set has since changed.
		consumedTips := ck.consumed.Tips()

		kb := &pb.TransactionalBindEffect_KeyBind{
			Key:          ck.address,
			ConsumedTips: toPbRefs(consumedTips),
			NewTip:       toPbRef(ck.lastOffset),
		}
		bind.Keys = append(bind.Keys, kb)
		pendingKeys = append(pendingKeys, pendingTxnKey{
			key: key, consumedTips: consumedTips, newTip: ck.lastOffset,
			readOnly: ck.readOnly, collection: ck.collection, elementIDs: slices.Clone(ck.elementIDs),
		})
	}
	// Sort bind.Keys by key bytes so the canonical key (bind.Keys[0])
	// and every observer's iteration order are deterministic — c.keys
	// is a Go map, raw iteration is random. Any predicate or behavior
	// that branches on eff.Key (or on bind.Keys ordering) needs this
	// to be stable across runs.
	sort.Slice(bind.GetKeys(), func(i, j int) bool {
		return bytes.Compare(bind.GetKeys()[i].GetKey(), bind.GetKeys()[j].GetKey()) < 0
	})

	// Bind deps: the last effect on each key in the transaction.
	// Walk bind.Keys (already sorted) so eff.Deps is deterministic too.
	bindDeps := make([]*pb.EffectRef, 0, len(bind.GetKeys()))
	for _, kb := range bind.GetKeys() {
		bindDeps = append(bindDeps, kb.GetNewTip())
	}

	// One hash, reused for the bind effect, the void check, and the pending
	// txn record — all keyed on (nodeID, hlcTs), so recomputing would be waste.
	bindHash := ComputeForkChoiceHash(c.engine.nodeID, hlcTs)

	canonicalKey := bind.GetKeys()[0].GetKey()

	bindEff := &pb.Effect{
		Key: keytrie.WireKeyBytes(canonicalKey), IKey: canonicalKey,
		Hlc:            hlcTs,
		NodeId:         uint64(c.engine.nodeID),
		ForkChoiceHash: bindHash,
		TxnId:          c.txnID,
		Deps:           bindDeps,
		Kind:           &pb.Effect_TxnBind{TxnBind: bind},
	}

	// Freeze the participant set before publishing the bind. Replication and
	// the verdict's competition-closure accounting use this exact membership.
	subscribers := c.collectSubscribers()
	if err := c.engine.subscriptionErr(); err != nil {
		return err
	}

	slices.Sort(subscribers)

	bind.Subscribers = &pb.SubscriberSet{NodeIds: make([]uint64, len(subscribers))}
	for i, subscriber := range subscribers {
		bind.Subscribers.NodeIds[i] = uint64(subscriber)
	}

	broadcaster := c.engine.broadcaster

	frame, err := c.prepareNotifyFrame(bindEff, batchBroadcaster != nil)
	if err != nil {
		return err
	}

	// Step 4: Create pending txn for NACK tracking
	ptxn := &pendingTxn{
		txnID:          c.txnID,
		txnHLC:         txnHLC,
		originNode:     c.engine.nodeID,
		forkChoiceHash: bindHash,
		keys:           pendingKeys,
		done:           make(chan struct{}),
		resolved:       make(chan struct{}),
	}
	// Release priority waiters before doing maintenance on the published batch.
	defer func() {
		close(ptxn.resolved)
		if ptxn.bindOffset != (Tip{}) {
			for _, pk := range ptxn.keys {
				c.engine.reclaimPublished(pk.key)
			}
		}
	}()

	// Incoming responders must see either the prior frontier or the published
	// bind on every key together with its pending priority record.
	// Validate without nodeMu. Only compare immutable frontier identities
	// at publication. If a response won the race, revalidate its delta outside
	// the lock before attempting to publish again.
	var nodeLock *nodeLockGuard

	for {
		for key, check := range admissionChecks {
			if check.changed() {
				return c.rejectAdmission(key, check, "publication")
			}
		}

		nodeLock = c.takeNodeLock()
		current := true

		for key, check := range admissionChecks {
			if c.engine.index.ContainsInternal(key) != check.frontier {
				current = false

				break
			}
		}

		if current {
			break
		}

		nodeLock.release()
	}

	bindOffset := c.engine.nextOffset()
	if c.engine.effectCache != nil {
		if err := c.engine.effectCache.Put(bindOffset, bindEff); err != nil {
			nodeLock.release()

			return err
		}
	}
	// The Cloud mint hook must claim its outbox slot before another writer
	// can discover this bind in the index and enqueue it as ancestry.
	c.engine.fireLocalEffect(bindOffset, bindEff)

	for _, kb := range bind.GetKeys() {
		key := bindKeyString(kb)
		c.engine.updateIndex(key, keytrie.NewTipSet(c.keys[key].lastOffset), bindOffset)
	}

	ptxn.bindOffset = bindOffset
	c.engine.pendingTxns.Store(bindOffset, ptxn)
	nodeLock.release()

	var bindNotify *pb.OffsetNotify
	if frame != nil {
		bindNotify = notifyWithFrame(bindOffset, bindEff, frame, c.TraceCtx())
	}
	// Step 5: Replicate to the frozen bind-time subscribers.
	decision := txnStateCommitted
	var abortErr error
	responded := map[uint64]bool{uint64(c.engine.nodeID): true}

	var defeatedSet map[string]Tip

	horizonRegistered := false

	if broadcaster != nil {
		c.engine.recordHistoryTargets(bindOffset, subscribers)

		slog.Debug("flushTx: replicating bind",
			"bind_offset", bindOffset,
			"subscribers", len(subscribers))

		if len(subscribers) == 0 {
			// No peers to wait for, so no horizon registration is needed.
			// Verdict evidence is still published before completion below.
			slog.Debug("flushTx: no subscribers, committing immediately",
				"bind_offset", bindOffset)
		} else {
			// Peers exist — bind stays invisible until we finish processing
			// peer responses and explicitly call MakeVisible (commit) or
			// Abort (abort) below. The decision must happen AFTER the NACK
			// loop, otherwise the bind can briefly become visible while a
			// concurrent reader picks up its effects before isRealConflict
			// has had a chance to fire.
			if c.engine.horizon != nil {
				c.engine.horizon.Add(c.txnID, bindOffset, bind)

				horizonRegistered = true
			}
			// Dead subscribers stay on the bind and in history accounting.
			// Only a received ACK or NACK clears their obligation.
			type replicaResult struct {
				subID   pb.NodeID
				replied bool
				nacks   []*pb.NackNotify
				err     error
			}

			// Marshal the bind notify once: the proto body is identical for
			// every subscriber (only the per-peer request header differs), so
			// re-marshalling per goroutine is wasted work — and would race on
			// the shared bindNotify. The fan-out reuses this single body.
			bindBody, marshalErr := proto.Marshal(bindNotify)
			if marshalErr != nil {
				return fmt.Errorf("flushTx: marshal bind notify: %w", marshalErr)
			}

			results := make([]replicaResult, len(subscribers))

			var wg sync.WaitGroup

			var replication trace.Span
			if tracing.Enabled() {
				_, replication = tracing.Tracer().Start(c.TraceCtx(), "bind.replication")
			}

			for i, subID := range subscribers {
				if health := c.engine.rttProvider; health != nil && health.DeclaredDead(subID) {
					continue
				}

				wg.Add(1)
				go func(idx int, target pb.NodeID) {
					defer wg.Done()

					slog.Debug("flushTx: ReplicateTo",
						"bind_offset", bindOffset,
						"target", target)

					var (
						nacks []*pb.NackNotify
						err   error
					)
					if batchBroadcaster != nil {
						nacks, err = batchBroadcaster.ReplicateTransaction(bindNotify, bindBody, batchRecords, target)
					} else {
						nacks, err = broadcaster.ReplicateMarshalled(bindNotify, bindBody, target)
					}

					results[idx] = replicaResult{subID: target, replied: err == nil, nacks: nacks, err: err}
				}(i, subID)
			}

			wg.Wait()

			if replication != nil {
				replication.End()
			}

			for _, res := range results {
				if res.err != nil {
					slog.Warn("flushTx: ReplicateTo failed", "bind_offset", bindOffset, "target", res.subID, "error", res.err)

					continue
				}

				if !res.replied {
					continue
				}

				responded[uint64(res.subID)] = true

				ptxn.responses = append(ptxn.responses, res.nacks...)
			}

			// Certify against the frontier returned by this fan-out.
			var certification trace.Span
			if tracing.Enabled() {
				_, certification = tracing.Tracer().Start(c.TraceCtx(), "bind.certification", trace.WithAttributes(attribute.Int("nacks", len(ptxn.responses))))
			}

			groups := c.engine.groupNacks(ptxn.responses)
			verdicts, verdictErr := c.engine.receiveFrontiers(advertisedFrontiers(groups))

			decision = txnStateAmbiguous

			if c.engine.canCertify(subscribers, responded) {
				err := verdictErr
				if err == nil {
					defeatedSet, err = c.engine.evaluateNacksWithVerdicts(ptxn, groups, verdicts)
				}

				switch {
				case errors.Is(err, ErrTxnAborted):
					abortErr = err
					decision = txnStateAborted
				case err != nil:
					decision = txnStateAmbiguous
				default:
					decision = txnStateCommitted
				}

				slog.Debug("flushTx: priority evaluation", "bind_offset", bindOffset, "state", decision, "error", err)
			}

			if certification != nil {
				certification.End()
			}
		}
	}

	// Older or unversioned members need recomputable evidence. Modern clusters
	// publish the verdict and competition metadata without building or owning
	// an evidence graph, including standalone commits.
	var proof *pb.BindEvidence
	if decision == txnStateCommitted && c.engine.EffectMode() == 1 {
		proof, err = c.engine.bindProof(bindOffset, defeatedSet, ptxn.proofSources)
		defer func() { c.engine.effectCache.releaseEvidence(evidenceTips(proof)) }()

		if err != nil {
			decision = txnStateAmbiguous

			slog.Warn("flushTx: bind proof failed", "bind_offset", bindOffset, "error", err)
		}
	}

	var outstanding *pb.SubscriberSet
	if decision == txnStateCommitted {
		outstanding = c.engine.verdictOutstanding(bindOffset, defeatedSet, ptxn.proofSources, responded)
		// The origin is included in responded. Missing replies require
		// an explicit record of the remaining competition.
		if len(responded) < len(subscribers)+1 && outstanding == nil {
			decision = txnStateAmbiguous
		}
	}

	if decision == txnStateCommitted {
		verdicts := make(map[string]pb.Verdict, 1+len(defeatedSet))
		verdicts[c.txnID] = pb.Verdict_WON

		// Cache the computed outcomes on our keys and the defeated
		// binds' keys. Readers and deferred responses can reuse this
		// evidence without rediscovering cross-key competitors.

		// Keep the bind for each key in case we have no local frontier.
		// A defeated transaction may touch keys we never subscribed to.
		emitKeys := make(map[string][]Tip, len(bind.GetKeys()))
		winner := []Tip{bindOffset}
		for _, kb := range bind.GetKeys() {
			emitKeys[bindKeyString(kb)] = winner
		}

		for beatenTxn, beatenOffset := range defeatedSet {
			verdicts[beatenTxn] = pb.Verdict_LOST

			loserEff, err := c.engine.getEffect("", beatenOffset)
			if err != nil {
				slog.Warn("flushTx: cannot fetch beaten bind for verdict emit",
					"loser_txn", beatenTxn,
					"loser_offset", beatenOffset,
					"bind_offset", bindOffset,
					"error", err)

				continue
			}

			loserBind := loserEff.GetTxnBind()
			if loserBind == nil {
				slog.Warn("flushTx: beaten effect is not a TxnBind",
					"loser_txn", beatenTxn,
					"loser_offset", beatenOffset,
					"bind_offset", bindOffset)

				continue
			}

			for _, kb := range loserBind.GetKeys() {
				key := bindKeyString(kb)
				if _, ours := c.keys[key]; !ours {
					emitKeys[key] = append(emitKeys[key], beatenOffset)
				}
			}
		}

		var roots []string

		for key := range compact {
			if _, emit := emitKeys[key]; emit && compact[key] {
				roots = append(roots, key)
			}
		}

		view := c.engine.verdictView(roots, &pb.SnapshotEffect{TxnVerdicts: verdicts, OutstandingSubscribers: outstanding}, nil)

		for key, binds := range emitKeys {
			var stateView *snapshotReadView
			if compact[key] {
				stateView = view
			}

			if err := c.engine.publishVerdict(key, verdicts, proof, outstanding, stateView, binds); err != nil {
				decision = txnStateAmbiguous

				slog.Warn("flushTx: emitSnapshot for verdict failed",
					"key", key,
					"bind_offset", bindOffset,
					"error", err)
			}
		}
	}
	// Evidence ownership must be published before local completion and
	// before deferred priority responses can use this outcome.
	ptxn.finish(decision)

	if horizonRegistered {
		if decision == txnStateCommitted {
			c.engine.horizon.MakeVisible(c.txnID)
		} else {
			c.engine.horizon.Abort(c.txnID)
		}
	}

	// Step 6: Process result
	state := ptxn.state.Load()

	c.engine.pendingTxns.Delete(bindOffset)

	if state != txnStateCommitted {
		// Release local pending state. Horizon.Abort already did this for
		// registered binds; neither path retracts the published bind from peers.
		if !horizonRegistered {
			for _, pk := range ptxn.keys {
				c.engine.pendingTxTips.Delete(pk.newTip)
			}
		}

		if state == txnStateAmbiguous {
			slog.Debug("Flush: transaction outcome unknown", "bind_offset", bindOffset)
			c.reset()

			return ErrTxnAmbiguous
		}

		slog.Debug("Flush: transaction aborted", "bind_offset", bindOffset)

		// Check serialization escalation (only if no leader already active)
		for _, pk := range ptxn.keys {
			if c.engine.CheckSerializationLeaderInternal(pk.key) == nil && c.engine.incrementAbortCount(pk.key) {
				slog.Info("adaptive serialization: abort threshold exceeded",
					"key", pk.key, "threshold", DefaultSerializationThreshold)
				c.emitSerializationEffect(pk.key)
			}
		}

		c.reset()

		if abortErr != nil {
			return abortErr
		}
		return ErrTxnAborted
	}

	slog.Debug("Flush: transaction committed", "bind_offset", bindOffset)
	// Committed: clean up pending tx tips, reset abort counts.
	// For horizon-registered binds, MakeVisible handles pendingTxTips cleanup.
	for _, pk := range ptxn.keys {
		if !horizonRegistered {
			c.engine.pendingTxTips.Delete(pk.newTip)
		}

		c.engine.resetAbortCount(pk.key)
	}

	// Fire notification callbacks after successful commit
	for key, ck := range c.keys {
		if ck.shouldNotifyData {
			c.engine.ownFilterAdd(key)

			if c.engine.OnKeyDataAdded != nil {
				c.engine.OnKeyDataAdded(wireKey(key))
			}
		}

		if ck.shouldNotifyDelete && c.engine.OnKeyDeleted != nil {
			c.engine.OnKeyDeleted(wireKey(key))
		}
	}

	*protect = c.protectedWriteKeys()
	c.reset()

	return nil
}

// rejectAdmission shares cleanup for preflight and the locked publication check.
func (c *Context) rejectAdmission(key string, check *observationCheck, stage string) error {
	check.abort.Stage, check.abort.TxnID = stage, c.txnID
	slog.Debug("flushTx: observation invalidated, aborting", "key", key, "txn", c.txnID,
		"competing_txn", check.competingTxn)

	for key, pending := range c.keys {
		c.engine.pendingTxTips.Delete(pending.lastOffset)

		if check.competingTxn != "" && c.engine.CheckSerializationLeaderInternal(key) == nil && c.engine.incrementAbortCount(key) {
			slog.Info("adaptive serialization: abort threshold exceeded", "key", key, "threshold", DefaultSerializationThreshold)
			c.emitSerializationEffect(key)
		}
	}

	c.reset()

	return check.abort
}

// emitSerializationEffect emits a serialization request for a key without
// a transaction so it becomes visible immediately. Under heavy contention
// the transactional path would abort or remain invisible behind pending
// tx tips, causing concurrent GetSnapshot calls to clear the leader.
// The leader is selected using RTT measurements when available.
func (c *Context) emitSerializationEffect(key string) {
	if !adaptiveSerializationEnabled {
		return
	}

	leader := c.engine.selectSerializationLeader(key)

	slog.Info("adaptive serialization: requesting leader",
		"key", key, "leader", leader, "self", c.engine.nodeID)

	ctx := c.engine.NewContext()
	address := []byte(key)
	if err := ctx.Emit(&pb.Effect{
		Key: keytrie.WireKeyBytes(address), IKey: address,
		Kind: &pb.Effect_Serialization{Serialization: &pb.SerializationEffect{
			LeaderNodeId: uint64(leader),
		}},
	}); err != nil {
		slog.Error("failed to emit serialization effect", "key", key, "error", err)

		return
	}

	if err := ctx.Flush(); err != nil {
		slog.Debug("serialization effect flush failed",
			"key", key, "error", err)
	}
}

// reset clears the context for reuse.
func (c *Context) reset() {
	c.releaseReadMarkers()
	c.engine.unpinHistory(&c.history)
	// Reuse small command maps, but let an unusually large transaction's map
	// go: clear alone retains its buckets for the lifetime of the context.
	if len(c.keys) > 16 {
		c.keys = nil
	} else {
		clear(c.keys)
	}

	c.releasePending()
	c.inTx = false
	c.txnID = ""
	c.txSnapshot = nil
	c.readErr = nil
}

// updateIndex performs a CAS loop to merge the new offset into the
// index, preserving any tips added by concurrent writers.
// After a successful CAS, records the transition in the Tip recovery log.
func (e *Engine) updateIndex(key string, initialTips *keytrie.TipSet, lastOffset Tip) {
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			slog.Debug("updateIndex: CAS retry", "key", key, "attempt", attempt)
		}

		current := e.index.ContainsInternal(key)

		var offsets []Tip

		if current != nil {
			for _, tp := range current.Tips() {
				if initialTips == nil || !initialTips.Contains(tp) {
					offsets = append(offsets, tp) // keep tips we didn't consume
				}
			}
		}

		offsets = append(offsets, lastOffset)

		newTips := keytrie.NewTipSet(offsets...)
		if _, ok := e.index.InsertInternal(key, current, newTips); ok {
			// Insert fires the trie's refDelta hook (applyRefDelta), which
			// increfs the added tips and decrefs the consumed ones — no manual
			// refcount call here.
			if current.Len() != newTips.Len() || !current.ContainsAll(newTips.Tips()) {
				if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
					slog.Debug("frontier: local update published", "key", key, "consumed", initialTips.Tips(),
						"arrival", lastOffset, "before", current.Tips(), "after", newTips.Tips())
				}

				e.notifyKeyChanged(key)
			}

			return
		}

		if e.index.Closed() {
			// Not a CAS race: Insert fails unconditionally on a closed trie,
			// so retrying would spin forever during shutdown.
			return
		}
	}
}

// BuildOffsetNotify constructs a single-effect notification.
// EffectData is wire format: [4-byte LE keyLen][key][protoData].
// traceCtx is optional; when non-nil, OTel trace context is injected into the notification.
func BuildOffsetNotify(nodeID pb.NodeID, offset Tip, eff *pb.Effect, data []byte, traceCtx context.Context) *pb.OffsetNotify {
	frame := append(notifyFramePrefix(eff.GetKey(), len(data)), data...)

	return notifyWithFrame(offset, eff, frame, traceCtx)
}

func notifyFramePrefix(key []byte, payloadSize int) []byte {
	frame := make([]byte, 4+len(key), 4+len(key)+payloadSize)
	binary.LittleEndian.PutUint32(frame, uint32(len(key)))
	copy(frame[4:], key)

	return frame
}

func marshalNotifyFrame(key []byte, wire *pb.Effect) ([]byte, error) {
	frame := notifyFramePrefix(key, proto.Size(wire))

	return (proto.MarshalOptions{UseCachedSize: true}).MarshalAppend(frame, wire)
}

func notifyWithFrame(offset Tip, eff *pb.Effect, wireData []byte, traceCtx context.Context) *pb.OffsetNotify {
	notify := &pb.OffsetNotify{
		Origin:     toPbRef(offset),
		Hlc:        eff.GetHlc(),
		Key:        wireData[4 : 4+len(eff.GetKey()) : 4+len(eff.GetKey())],
		Deps:       eff.GetDeps(),
		EffectData: wireData,
	}

	if traceCtx != nil {
		notify.TraceContext = tracing.InjectIntoBytes(traceCtx)
	}

	return notify
}
