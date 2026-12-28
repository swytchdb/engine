package effects

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"log/slog"
	"runtime/pprof"
	"slices"
	"sync"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/keytrie"
)

var frontierClosureWalk = pprof.Labels("engine_walk", "frontier_closure")

// installIngestedTips reconciles the incoming and existing causal regions.
// Closure discovers graph relationships, not values: snapshots have the same
// dependency semantics as any other vertex here.
func (e *Engine) installIngestedTips(key string, arrivals ...Tip) {
	if _, _, err := e.installIngestedTipsWithOwnership(key, false, arrivals...); err != nil {
		slog.Warn("frontier closure incomplete; retaining unresolved tips", "key", key, "error", err)
	}
}

// Ordinary receipt can publish unresolved evidence. The returned frontier is
// the one validated at publication, even when the arrival was a duplicate.
func (e *Engine) installIngestedTipsWithOwnership(key string, subscribed bool, arrivals ...Tip) ([]Tip, bool, error) {
	op := newClosureOperation(e, make(map[Tip]error))
	defer op.release()

	if subscribed {
		op.subscribedKey = key
	}

	// A membership announcement is not a new transaction admission. Recover
	// its key's causal dependencies, but do not reopen every other key of an
	// observed bind. Bind receipt and read/bootstrap recovery own that work.
	op.subscriptionOnly = len(arrivals) != 0
	for _, tip := range arrivals {
		if e.effectCache == nil {
			op.subscriptionOnly = false

			break
		}

		eff, ok := e.effectCache.Get(tip)
		if !ok || eff.GetSubscription() == nil {
			op.subscriptionOnly = false

			break
		}
	}

	return op.publish(key, arrivals, false)
}

// ingestedFrontiers collects publication obligations across a recovery batch.
// A bind can be replayed through several keys; publish each projection once,
// after all available history has been ingested.
type ingestedFrontiers map[string]map[Tip]struct{}

func (frontiers ingestedFrontiers) add(key string, arrivals ...Tip) {
	if len(arrivals) == 0 {
		return
	}

	if frontiers[key] == nil {
		frontiers[key] = make(map[Tip]struct{}, len(arrivals))
	}

	for _, tip := range arrivals {
		frontiers[key][tip] = struct{}{}
	}
}

func (e *Engine) installIngestedFrontiers(frontiers ingestedFrontiers, verdicts verdictMap) {
	op := newClosureOperation(e, make(map[Tip]error))
	defer op.release()

	op.publishBatch(frontiers, verdicts)
}

// Bind responses must not report acceptance after a closure fetch failed.
// Missing older history retains the existing reconstruction boundary rules.
func (e *Engine) installBindFrontiers(frontiers ingestedFrontiers) error {
	op := newClosureOperation(e, make(map[Tip]error))
	defer op.release()

	op.recordProgress = true

	return op.publishBatchChecked(frontiers, true)
}

func (op *closureOperation) publishBatch(frontiers ingestedFrontiers, verdicts verdictMap) {
	op.verdicts = verdicts
	_ = op.publishBatchChecked(frontiers, false)
}

func (op *closureOperation) publishBatchChecked(frontiers ingestedFrontiers, failOnError bool) error {
	op.admitted = frontiers
	if !failOnError && len(frontiers) > 1 && op.batchEvidence == nil {
		op.batchEvidence = &batchEvidence{
			keys:        make(map[string]*batchEvidenceKey),
			projections: make(map[Tip]*bindEvidenceKeys),
		}
	}
	defer func() {
		op.admitted = nil
		op.deferEvidence = false
	}()

	keys := make([]string, 0, len(frontiers))
	for key := range frontiers {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	op.deferEvidence = len(keys) > 1

	arrivalsByKey := make([][]Tip, len(keys))
	for i, key := range keys {
		for tip := range frontiers[key] {
			arrivalsByKey[i] = append(arrivalsByKey[i], tip)
		}

		if len(keys) > 1 {
			// Check every advertised projection before publishing any of them.
			// Reuse the per-key work when reconciling against the current index.
			tips := slices.Concat(op.engine.index.ContainsInternal(key).Tips(), arrivalsByKey[i])
			if _, _, err := op.run(key, tips, false, true); failOnError && err != nil {
				return err
			}
		}
	}

	op.deferEvidence = false

	for i, key := range keys {
		arrivals := arrivalsByKey[i]
		// Associated-key discovery from earlier publications remains in op.
		// publish still reloads the current frontier.
		if _, _, err := op.publish(key, arrivals, failOnError); err != nil {
			if failOnError {
				return err
			}

			slog.Warn("frontier closure incomplete; retaining unresolved tips", "key", key, "error", err)
		}
	}

	return nil
}

// closureOperation owns discovery through publication. Cloud and notification
// ingestion share the publisher; recovery uses the same discovery without
// publishing. Optional observation and an explicit CAS let regressions count
// actual graph work and force contention without timing-dependent goroutines.
type closureOperation struct {
	published        []string          // changed frontiers to reconsider once the batch is installed
	subscribedKey    string            // durable subscription confirmed for this notification
	batchEvidence    *batchEvidence    // attribution for best-effort multi-key batches
	evidence         *closureOperation // associated discovery without frontier publication
	deferEvidence    bool              // finish advertised projections before resolving other evidence
	pendingEvidence  map[string][]closureProjection
	admitted         ingestedFrontiers // explicit candidates in this publication batch
	evictionEpoch    uint64
	engine           *Engine
	bootstrap        *subscriptionHistory
	validateArrival  func() error // bootstrap requires a reconstructible arrival before publication
	readOnly         bool         // do not reserve vertices for frontier publication
	recordProgress   bool         // strict bind publication still records successful receipt; cloud does not
	subscriptionOnly bool         // membership publication only needs its own key
	attempted        map[Tip]error
	pins             []Tip                       // downloaded ancestry held through publication
	adoptions        map[string]map[Tip]struct{} // cache-only vertices pinned until their key is published
	work             map[string]*closureWork
	binds            map[Tip]bool             // binds enumerated by this operation
	verdicts         verdictMap               // read-only outcomes supplied by the caller
	completed        map[string]bool          // bind projections already accounted for by received records
	observe          func(Tip, *pb.EffectRef) // nil ref: vertex expansion; otherwise: dependency edge
	observeBind      func(Tip)                // bind-wide enumeration, independent of per-key expansion
	cas              func(string, *keytrie.TipSet, *keytrie.TipSet) (*keytrie.TipSet, bool)
}

func (op *closureOperation) serves(key string) bool {
	return (op.subscribedKey != "" && key == op.subscribedKey) || op.engine.isServed([]byte(key))
}

func newClosureOperation(e *Engine, attempted map[Tip]error) *closureOperation {
	op := &closureOperation{
		engine: e, attempted: attempted, work: make(map[string]*closureWork),
		cas: e.index.InsertInternal,
	}
	if e.effectCache != nil {
		op.evictionEpoch = e.effectCache.evictionEpoch.Load()
	}

	return op
}

// A recorded completion can save fetching sibling projections. Never open
// a proof, arbitrate a bind or change visibility during graph collection.
func (op *closureOperation) noteCompletion(snap *pb.SnapshotEffect) {
	if len(snap.GetTxnVerdicts()) == 0 {
		return
	}

	closed := snap.GetOutstandingSubscribers() != nil && len(snap.GetOutstandingSubscribers().GetNodeIds()) == 0
	for txn, outcome := range snap.GetTxnVerdicts() {
		// A loss that requires evaluating a proof remains open here.
		if !closed && (outcome != pb.Verdict_LOST || snap.GetEvidence() != nil) {
			continue
		}

		if outcome != pb.Verdict_WON && outcome != pb.Verdict_LOST {
			continue
		}

		if op.completed == nil {
			op.completed = make(map[string]bool)
		}

		op.completed[txn] = true
	}
}

func (op *closureOperation) resolved(txn string) bool {
	return op.completed[txn] || op.verdicts.adjudicated(txn)
}

// A resident dependency may have arrived before we subscribed to its key.
// Reserve it during discovery, including the interval before the frontier CAS.
// The pool's claim-and-delete takes the same lock, so a reclaim winner is
// reported as a miss and the ordinary ingestion fetch path can recover it.
// A temporary pin keeps the vertex available but does not establish
// ownership of the key's dependencies.
func (op *closureOperation) reserveForPublication(key string, tip Tip, v *vertex) (alreadyOwned, ok bool) {
	if v == nil {
		return false, false
	}

	if _, held := op.adoptions[key][tip]; held {
		return false, true
	}

	pool := op.engine.effectCache

	shard := pool.lockAdmission(key)
	defer pool.unlockAdmission(shard)

	v.creationMu.Lock()
	defer v.creationMu.Unlock()

	if v.refs.Load() < 0 {
		return false, false
	}

	if shard.entries[key].owns(tip) {
		return true, true
	}

	if !v.hasAddress(key) {
		return false, true
	}

	if op.adoptions == nil {
		op.adoptions = make(map[string]map[Tip]struct{})
	}

	if op.adoptions[key] == nil {
		op.adoptions[key] = make(map[Tip]struct{})
	}

	op.adoptions[key][tip] = struct{}{}

	v.refs.Add(1)

	return false, true
}

func (op *closureOperation) release() {
	op.engine.effectCache.releaseEvidence(op.pins)
	op.pins = nil
	op.resetDiscovery()

	for _, key := range op.published {
		op.engine.reclaimPublished(key)
	}

	op.published = nil
}

func (op *closureOperation) resetDiscovery() {
	if op.batchEvidence != nil {
		clear(op.batchEvidence.keys)
		clear(op.batchEvidence.projections)
	}

	if op.evidence != nil {
		op.evidence.release()
		op.evidence = nil
	}

	for _, tips := range op.adoptions {
		for tip := range tips {
			op.engine.effectCache.decref(tip)
		}
	}

	clear(op.adoptions)

	for _, w := range op.work {
		w.release()
	}

	clear(op.work)
	op.binds = nil
	op.completed = nil
}

// A private write or a borrowed acquisition may already be resident. Only
// creation ownership says that this key has accounted for the arrival. The
// frontier itself must also have completed discovery before we skip the walk.
func (op *closureOperation) coveredReplay(key string, tip Tip) *keytrie.TipSet {
	e := op.engine

	p := e.effectCache
	if p == nil || op.work[key] != nil || len(op.admitted) > 1 || op.validateArrival != nil || op.subscriptionOnly {
		return nil
	}

	current := e.index.ContainsInternal(key)
	if current.Len() == 0 || !p.ownsCreation(key, tip) || !op.serves(key) {
		return nil
	}

	for _, head := range current.Tips() {
		v := p.getVertex(head)
		if v == nil || !v.explored.Load() || head != tip && !p.ownsCreation(key, head) {
			return nil
		}
	}

	if op.evictionEpoch != p.evictionEpoch.Load() || e.index.ContainsInternal(key) != current {
		return nil
	}

	return current
}

func (op *closureOperation) publish(key string, arrivals []Tip, failOnError bool) ([]Tip, bool, error) {
	if len(arrivals) == 1 {
		if current := op.coveredReplay(key, arrivals[0]); current != nil {
			op.noteProgress(current.Tips(), failOnError)

			return slices.Clone(current.Tips()), true, nil
		}
	}

	return op.run(key, arrivals, true, failOnError)
}

func (op *closureOperation) noteProgress(live []Tip, failOnError bool) {
	e := op.engine
	if (!failOnError || op.recordProgress) && len(live) == 1 && e.effectCache != nil {
		if _, ok := e.broadcaster.(historyProgressProvider); ok {
			tip := live[0]
			eff, _ := e.effectCache.Get(tip)
			e.recordHistoryProcessed(tip, eff)
		}
	}
}

func (e *Engine) closeIngestedFrontier(key string, supplied []Tip, attempted map[Tip]error) ([]Tip, bool, error) {
	op := newClosureOperation(e, attempted)
	defer op.release()

	op.readOnly = true

	return op.run(key, supplied, false, false)
}

// run keeps discovery alive through the CAS.
func (op *closureOperation) run(key string, supplied []Tip, publish, failOnError bool) ([]Tip, bool, error) {
	e := op.engine
	// Collect associated projections of unresolved binds. Keep their
	// traversal state separate so it cannot consume or publish index tips.
	walk := func(worker *closureOperation, key string, tips []Tip, projections []closureProjection) []Tip {
		type discoveredBind struct {
			tip Tip
			v   *vertex
		}

		var discovered []discoveredBind

		visitBind := func(tip Tip, v *vertex) {
			eff := v.eff
			if op.subscriptionOnly || op.resolved(eff.GetTxnId()) {
				return
			}

			if op.batchEvidence != nil {
				k := op.batchEvidence.keys[key]
				if k.binds == nil {
					k.binds = make(map[Tip]bool)
				}

				k.binds[tip] = k.binds[tip] || worker == op
			}

			if op.binds[tip] {
				return
			}

			discovered = append(discovered, discoveredBind{tip, v})
		}
		worker.completed = op.completed

		var live []Tip

		pprof.Do(context.Background(), frontierClosureWalk, func(context.Context) {
			live = worker.walk(key, tips, projections, visitBind)
		})

		op.completed = worker.completed
		// A completion on a different path may arrive after its bind.
		for _, candidate := range discovered {
			tip, eff := candidate.tip, candidate.v.eff
			if candidate.v.explored.Load() || op.resolved(eff.GetTxnId()) {
				continue
			}

			bind := eff.GetTxnBind()

			if op.binds == nil {
				op.binds = make(map[Tip]bool)
			}

			if op.batchEvidence != nil {
				op.batchEvidence.projections[tip] = &bindEvidenceKeys{txn: eff.GetTxnId()}
			}

			op.binds[tip] = true
			if op.observeBind != nil {
				op.observeBind(tip)
			}

			// Associated discovery starts at the projection already in hand.
			// Only explicitly admitted frontiers publish the bind itself.
			noFetch := candidate.v.root()

			for _, kb := range bind.GetKeys() {
				other := bindKeyString(kb)
				if !op.serves(other) {
					continue
				}

				if op.batchEvidence != nil {
					projection := op.batchEvidence.projections[tip]
					projection.keys = append(projection.keys, other)
				}

				if other == key {
					continue
				}

				if _, admitted := op.admitted[other][tip]; admitted {
					continue
				}

				dep := r(kb.GetNewTip())
				if dep == (Tip{}) || dep == tip {
					continue
				}

				if op.pendingEvidence == nil {
					op.pendingEvidence = make(map[string][]closureProjection)
				}

				op.pendingEvidence[other] = append(op.pendingEvidence[other], closureProjection{tip, dep, noFetch})
			}
		}

		return live
	}

	for {
		if e.effectCache != nil && op.evictionEpoch != e.effectCache.evictionEpoch.Load() {
			op.resetDiscovery()
			clear(op.pendingEvidence)
			op.evictionEpoch = e.effectCache.evictionEpoch.Load()
		}

		current := e.index.ContainsInternal(key)
		if op.batchEvidence != nil {
			op.batchEvidence.recordIndex(key, current)
		}

		tips := supplied
		if publish {
			tips = slices.Concat(current.Tips(), supplied)
		}

		live := walk(op, key, tips, nil)
		for !op.deferEvidence && len(op.pendingEvidence) > 0 {
			for other, roots := range op.pendingEvidence {
				delete(op.pendingEvidence, other)

				if w := op.work[other]; w != nil && op.admitted[other] != nil {
					// The admitted frontier already established these projections.
					roots = slices.DeleteFunc(roots, func(projection closureProjection) bool {
						i := w.intern(projection.bind)

						return w.visits[i].flags&closureExpanded != 0
					})
				}

				if len(roots) == 0 {
					continue
				}

				if op.evidence == nil {
					op.evidence = newClosureOperation(e, op.attempted)
					op.evidence.readOnly = true
					op.evidence.observe = op.observe
				}

				op.evidence.batchEvidence = op.batchEvidence
				op.evidence.binds = op.binds

				indexed := e.index.ContainsInternal(other)
				if op.batchEvidence != nil {
					op.batchEvidence.recordIndex(other, indexed)
				}

				walk(op.evidence, other, indexed.Tips(), roots)
			}
		}

		err := op.closureFailure(key, failOnError)

		complete := err == nil
		if !publish || failOnError && !complete {
			if complete && !op.readOnly && !op.deferEvidence {
				op.work[key].rememberExploration()
			}

			return live, complete, err
		}

		if op.validateArrival != nil {
			if validationErr := op.validateArrival(); validationErr != nil {
				return live, false, validationErr
			}
		}

		e.effectCache.holdAdmission(key)

		if e.effectCache != nil && op.evictionEpoch != e.effectCache.evictionEpoch.Load() || e.index.ContainsInternal(key) != current {
			e.effectCache.finishPublication(key)

			continue
		}

		// Current tips remain candidates. An arrival already accounted
		// for by this projection and absent from the current frontier was
		// consumed. Recheck after discovery on every CAS retry, including
		// when a competing publication adopted one of our pinned records.
		if current.Len() != 0 {
			live = slices.DeleteFunc(live, func(tip Tip) bool {
				if current.Contains(tip) {
					return false
				}

				w := op.work[key]
				if w.visits[w.intern(tip)].flags&closureOwned != 0 {
					return true
				}

				_, pinned := op.adoptions[key][tip]

				return pinned && e.effectCache.ownsCreation(key, tip)
			})
		}

		next := keytrie.NewTipSet(live...)

		changed := current.Len() != next.Len() || !current.ContainsAll(live)
		if changed {
			if _, ok := op.cas(key, current, next); !ok {
				e.effectCache.finishPublication(key)

				if e.index.Closed() {
					return nil, false, errors.Join(err, errors.New("engine closed"))
				}

				continue
			}

			if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
				slog.Debug("frontier: ingestion published", "key", key, "supplied", supplied,
					"before", current.Tips(), "after", next.Tips(), "complete", complete)
			}
		}

		for tip := range op.adoptions[key] {
			e.effectCache.acquireCreation(key, tip)
			e.effectCache.decref(tip)
		}

		delete(op.adoptions, key)

		if complete && !op.subscriptionOnly {
			op.work[key].rememberExploration()
		}

		e.effectCache.finishPublication(key)

		if changed {
			if complete && !op.subscriptionOnly {
				op.published = append(op.published, key)
				if op.bootstrap == nil {
					e.notifySubscriptionProgress(key)
				}
			}

			e.notifyKeyChanged(key)
		}

		if complete {
			op.noteProgress(live, failOnError)
		}

		return live, complete, err
	}
}

type closureProjection struct {
	bind, dep Tip
	noFetch   bool
}

// closureVisit keeps the per-invocation state of an identity in one place.
// Indices, rather than pointers into visits, survive table and slice growth.
// Cached vertices are only navigation hints: every reuse checks reclamation.
type closureVisit struct {
	tip    Tip
	vertex *vertex
	owner  *closureCut
	flags  uint16
}

const (
	closureScheduled uint16 = 1 << iota
	closureExpanded         // Dependencies visited in this operation.
	closureNoFetch
	closureLive
	closureOwned
	closureConsumed
	closurePrivate // An unbound record supplied as a standalone seed.
)

// Cuts express connected membership, never dominance or downward expansion.
type closureCut struct {
	parent *closureCut
	first  Tip
	ranges map[uint64][2]uint64
	size   int
}

// The table stores index+1, with zero denoting an empty slot. Keeping identity
// lookup separate from the dense state array makes queue processing hash-free.
// A randomized hash avoids depending on origin/offset distributions.
type closureWork struct {
	seed     maphash.Seed
	slots    []int
	visits   []closureVisit
	queue    []int
	pending  map[int]Tip
	failures map[int]error
}

var closureWorkPool = sync.Pool{New: func() any {
	return &closureWork{seed: maphash.MakeSeed(), slots: make([]int, 128)}
}}

func (w *closureWork) grow() {
	w.slots = make([]int, len(w.slots)*2)

	mask := uint64(len(w.slots) - 1)
	for i := range w.visits {
		slot := maphash.Comparable(w.seed, w.visits[i].tip) & mask
		for w.slots[slot] != 0 {
			slot = (slot + 1) & mask
		}

		w.slots[slot] = i + 1
	}
}

func (w *closureWork) intern(tip Tip) int {
	if (len(w.visits)+1)*4 >= len(w.slots)*3 {
		w.grow()
	}

	slot, entry := w.lookup(tip)
	if entry != 0 {
		return entry - 1
	}

	i := len(w.visits)
	w.visits = append(w.visits, closureVisit{tip: tip})
	w.slots[slot] = i + 1

	return i
}

func (w *closureWork) lookup(tip Tip) (uint64, int) {
	mask := uint64(len(w.slots) - 1)
	for slot := maphash.Comparable(w.seed, tip) & mask; ; slot = (slot + 1) & mask {
		entry := w.slots[slot]
		if entry == 0 || w.visits[entry-1].tip == tip {
			return slot, entry
		}
	}
}

func (w *closureWork) release() {
	// No graph, key, cut, or error references survive the invocation. Large
	// exceptional walks are discarded rather than retaining their peak size.
	if cap(w.visits) > 32768 || cap(w.queue) > 65536 {
		return
	}

	clear(w.visits)
	clear(w.pending)
	clear(w.failures)
	clear(w.slots)
	w.visits = w.visits[:0]
	w.queue = w.queue[:0]
	closureWorkPool.Put(w)
}

// Do not let a failed or incomplete traversal close the next operation's
// search. Ownership has transferred before we cache completed discovery.
func (w *closureWork) rememberExploration() {
	for i := range w.visits {
		visit := &w.visits[i]
		if visit.flags&(closureExpanded|closureNoFetch) == closureExpanded && visit.vertex != nil {
			visit.vertex.explored.Store(true)
		}
	}
}

// walk extends this operation's per-key cuts.
// New seeds add work; established consumption and expanded ancestry survive CAS
// retries. Cross-key branches are queued rather than taking a second shard.
func (op *closureOperation) walk(key string, supplied []Tip, projections []closureProjection, visitBind func(Tip, *vertex)) []Tip {
	e, attempted := op.engine, op.attempted

	var scope *batchEvidenceKey
	if op.batchEvidence != nil {
		scope = op.batchEvidence.keys[key]
	}

	w := op.work[key]
	if w == nil {
		w = closureWorkPool.Get().(*closureWork)
		op.work[key] = w
	}

	if w.pending == nil {
		w.pending = make(map[int]Tip)
	}

	pending := w.pending
	owns := !op.readOnly && op.serves(key)
	resident := func(i int) *vertex {
		visit := &w.visits[i]

		v := visit.vertex
		if v == nil || v.refs.Load() < 0 {
			if e.effectCache == nil {
				return nil
			}

			visit.flags &^= closureOwned
			v = e.effectCache.getVertex(visit.tip)
			visit.vertex = v
		}

		// A legacy advertisement can still name a private transaction record.
		// Only a real dependency or an already indexed legacy observation
		// permits traversal of this record.
		if !op.readOnly && v != nil && visit.flags&closureLive != 0 && transactionRecord(v.eff) &&
			!e.index.ContainsInternal(key).Contains(visit.tip) {
			visit.flags &^= closureLive
			visit.flags |= closurePrivate
		}

		if owns && v != nil && visit.flags&(closureNoFetch|closureOwned|closurePrivate) == 0 {
			alreadyOwned, ok := op.reserveForPublication(key, visit.tip, v)
			if !ok {
				visit.vertex = nil

				return nil
			}

			if alreadyOwned {
				visit.flags |= closureOwned
			}
		}

		return v
	}
	// Comparison is rare (seeds, cut joins, and fetch scheduling), and uses
	// current pool residency just as publication-order selection always has.
	compareVertex := func(tip Tip) *vertex {
		if e.effectCache == nil {
			return nil
		}

		return e.effectCache.getVertex(tip)
	}
	compare := func(a, b Tip) int {
		var ah, bh []byte
		if v := compareVertex(a); v != nil {
			ah = v.eff.GetForkChoiceHash()
		}

		if v := compareVertex(b); v != nil {
			bh = v.eff.GetForkChoiceHash()
		}

		if order := bytes.Compare(ah, bh); order != 0 {
			return order
		}

		if order := cmp.Compare(a[0], b[0]); order != 0 {
			return order
		}

		return cmp.Compare(a[1], b[1])
	}
	result := func(seeds []Tip) []Tip {
		var tips []Tip

		for _, tip := range seeds {
			if w.visits[w.intern(tip)].flags&closureLive != 0 {
				tips = append(tips, tip)
			}
		}

		slices.SortFunc(tips, compare)

		return tips
	}
	root := func(c *closureCut) *closureCut {
		for c.parent != nil {
			if c.parent.parent != nil {
				c.parent = c.parent.parent
			}

			c = c.parent
		}

		return c
	}
	observe := func(c *closureCut, tip Tip) {
		r, ok := c.ranges[tip[0]]
		if !ok {
			r = [2]uint64{tip[1], tip[1]}
		} else {
			r[0], r[1] = min(r[0], tip[1]), max(r[1], tip[1])
		}

		c.ranges[tip[0]] = r
	}
	join := func(a, b *closureCut) {
		a, b = root(a), root(b)
		if a == b {
			return
		}

		if a.size < b.size {
			a, b = b, a
		}

		b.parent = a

		a.size += b.size
		if compare(b.first, a.first) < 0 {
			a.first = b.first
		}

		for node, r := range b.ranges {
			observe(a, Tip{node, r[0]})
			observe(a, Tip{node, r[1]})
		}
	}
	claim := func(i int, c *closureCut) {
		c = root(c)
		w.visits[i].owner = c
		c.size++
		observe(c, w.visits[i].tip)
	}
	enqueue := func(i int) {
		if w.visits[i].flags&closureScheduled == 0 {
			w.visits[i].flags |= closureScheduled
			w.queue = append(w.queue, i)
		}
	}

	// Register every candidate before processing downward edges.
	seeds := keytrie.NewTipSet(supplied...).Tips()
	slices.SortFunc(seeds, compare)

	for _, tip := range seeds {
		i := w.intern(tip)

		if w.visits[i].owner != nil {
			if w.visits[i].flags&closureConsumed == 0 {
				w.visits[i].flags |= closureLive
			}
			// In particular, do not make a previously consumed seed live.
			// An unresolved identity may have become resident in the meantime.
			if w.visits[i].flags&closureExpanded == 0 {
				w.queue = append(w.queue, i)
			}

			continue
		}

		c := &closureCut{first: tip, ranges: make(map[uint64][2]uint64)}
		claim(i, c)
		w.visits[i].flags |= closureLive
		enqueue(i)
	}

	// Projected dependencies are edges of the bind, not frontier candidates.
	// Keep them out of tip ordering and feed them directly to the same queue.
	for _, projection := range projections {
		if scope != nil {
			scope.edges = append(scope.edges, [2]Tip{projection.bind, projection.dep})
		}

		i := w.intern(projection.dep)
		if w.visits[i].flags&closureExpanded != 0 {
			continue
		}

		if w.visits[i].owner == nil {
			claim(i, &closureCut{first: projection.dep, ranges: make(map[uint64][2]uint64)})
		}

		if projection.noFetch {
			w.visits[i].flags |= closureNoFetch
		}

		pending[i] = projection.bind
		enqueue(i)
	}

	for {
		// Drain resident downward work before requesting any boundary.
		for next := 0; next < len(w.queue); next++ {
			i := w.queue[next]

			tip := w.visits[i].tip
			if w.visits[i].flags&closureExpanded != 0 {
				continue
			}

			v := resident(i)
			if v == nil {
				if w.visits[i].flags&closureNoFetch != 0 {
					delete(pending, i)
					delete(w.failures, i)

					continue
				}

				if _, exists := pending[i]; !exists {
					pending[i] = Tip{}
				}

				continue
			}

			delete(pending, i)
			delete(w.failures, i)

			if w.visits[i].flags&closurePrivate != 0 {
				w.visits[i].flags &^= closureScheduled

				continue
			}

			w.visits[i].flags |= closureExpanded

			op.noteCompletion(v.eff.GetSnapshot())
			// An explored vertex may still need adoption after eviction or a
			// new subscription. Follow this key without reopening the other keys.
			explored := !op.subscriptionOnly && !op.readOnly && v.explored.Load()

			needsOwnership := owns && w.visits[i].flags&(closureOwned|closureNoFetch) == 0
			if explored && !needsOwnership && !op.binds[tip] {
				continue
			}

			deps := v.eff.GetDeps()

			expandBind := v.eff.GetTxnBind() != nil
			if expandBind {
				deps = nil

				if ref := v.bindKeys[key].GetNewTip(); ref != nil {
					deps = []*pb.EffectRef{ref}
				} else if explored && !needsOwnership {
					continue
				}
			}

			if v.root() {
				w.visits[i].flags |= closureNoFetch
			}

			if op.observe != nil {
				op.observe(tip, nil)
			}

			for _, ref := range deps {
				dep := r(ref)
				if dep == (Tip{}) || dep == tip {
					continue
				}

				if op.observe != nil {
					op.observe(tip, ref)
				}

				if scope != nil {
					scope.edges = append(scope.edges, [2]Tip{tip, dep})
				}

				j := w.intern(dep)
				// Only this genuine downward edge establishes consumption.
				w.visits[j].flags &^= closureLive | closurePrivate
				w.visits[j].flags |= closureConsumed

				if w.visits[i].flags&closureNoFetch != 0 && w.visits[j].flags&closureNoFetch == 0 {
					w.visits[j].flags |= closureNoFetch
				}

				dv := resident(j)
				if known := w.visits[j].owner; known != nil {
					join(w.visits[i].owner, known)
				} else {
					claim(j, w.visits[i].owner)
				}

				if w.visits[j].flags&closureExpanded != 0 {
					continue
				}

				if dv == nil {
					pending[j] = tip
				}

				enqueue(j)
			}

			if expandBind && !explored {
				visitBind(tip, v)
			}
		}

		w.queue = w.queue[:0]

		if len(pending) == 0 {
			return result(seeds)
		}

		// Resolve each boundary once. Exhaustion and failed availability
		// are different outcomes even though neither produces runnable work.
		var roots []int

		for i := range pending {
			tip := w.visits[i].tip
			if resident(i) != nil {
				w.queue = append(w.queue, i)

				continue
			}

			// A resident parent may have joined a marked root after it
			// scheduled this miss. Check its final flag before fetching.
			if parent := pending[i]; parent != (Tip{}) {
				_, slot := w.lookup(parent)
				if slot != 0 && w.visits[slot-1].flags&closureNoFetch != 0 {
					w.visits[i].flags |= closureNoFetch
				}
			}

			if w.visits[i].flags&closureNoFetch != 0 {
				delete(pending, i)
				delete(w.failures, i)

				continue
			}

			if err, tried := attempted[tip]; tried {
				if err == nil {
					// A successful load lost during a publication retry is
					// not a definitive response from the history holders.
					err = fmt.Errorf("effect %v reclaimed during frontier closure", tip)
				}

				if !errors.Is(err, ErrEffectNotFound) && !errors.Is(err, ErrCDNBlobMissing) {
					if w.failures == nil {
						w.failures = make(map[int]error)
					}

					w.failures[i] = err
				} else {
					delete(pending, i)
					delete(w.failures, i)
				}
			} else {
				roots = append(roots, i)
			}
		}

		if len(w.queue) != 0 {
			continue
		}

		if len(roots) == 0 {
			return result(seeds)
		}

		// Counter ranges prioritize cuts; they never establish dominance.
		// Pairwise range preferences need not be transitive, so use a stable
		// scan rather than passing them to a sorting comparator.
		slices.SortFunc(roots, func(a, b int) int { return compare(w.visits[a].tip, w.visits[b].tip) })

		best := roots[0]
		for _, candidate := range roots[1:] {
			a, b := root(w.visits[candidate].owner), root(w.visits[best].owner)
			newer, older := false, false

			for node, ar := range a.ranges {
				if br, ok := b.ranges[node]; ok {
					newer = newer || ar[0] > br[1]
					older = older || ar[1] < br[0]
				}
			}

			if newer && !older || newer == older && compare(a.first, b.first) < 0 {
				best = candidate
			}
		}

		missing, err := e.fetchFrontierAncestry(key, w.visits[best].tip, &op.pins, op.bootstrap)
		for _, tip := range missing {
			attempted[tip] = ErrEffectNotFound
		}

		if err == nil && resident(best) == nil {
			if absent := attempted[w.visits[best].tip]; errors.Is(absent, ErrEffectNotFound) {
				err = absent
			} else {
				err = fmt.Errorf("effect %v reclaimed during frontier closure", w.visits[best].tip)
			}
		}

		attempted[w.visits[best].tip] = err
		if err == nil {
			w.queue = append(w.queue, best)
		}
	}
}
