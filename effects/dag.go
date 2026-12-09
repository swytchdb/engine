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
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"runtime/pprof"
	"slices"
	"sort"
	"strings"
	"sync"

	pb "github.com/swytchdb/engine/cluster/proto"
)

// allDeps visits ordinary dependencies followed by a bind's new tips without
// copying or modifying the immutable effect's slices.
func allDeps(eff *pb.Effect) iter.Seq[*pb.EffectRef] {
	return func(yield func(*pb.EffectRef) bool) {
		for _, ref := range eff.GetDeps() {
			if !yield(ref) {
				return
			}
		}

		for _, kb := range eff.GetTxnBind().GetKeys() {
			if !yield(kb.GetNewTip()) {
				return
			}
		}
	}
}

// keyDeps follows a bind through this key's new tip, excluding other keys.
// Ordinary effects retain all dependencies, including cross-key read evidence.
func keyDeps(key string, eff *pb.Effect) iter.Seq[*pb.EffectRef] {
	return func(yield func(*pb.EffectRef) bool) {
		if bind := eff.GetTxnBind(); bind != nil {
			for _, kb := range bind.GetKeys() {
				if string(kb.GetKey()) == key {
					yield(kb.GetNewTip())

					return
				}
			}

			return
		}

		for _, ref := range eff.GetDeps() {
			if !yield(ref) {
				return
			}
		}
	}
}

// normalizeTipCandidates removes candidates named by the key-scoped ancestry
// of other candidates or additional roots. Only candidates can be removed.
// A nil effect or failed load is a gap: retain unresolved candidates rather than
// infer edges. Continue other branches and return load errors alongside the
// partial proof. The caller decides whether incomplete history prevents its
// operation; it does not change the walk or discard successful ancestry proof.
func normalizeTipCandidates(key string, candidates, roots []Tip, load func(Tip) (*pb.Effect, error)) (realTips, superseded []Tip, err error) {
	candidateSet := make(map[Tip]struct{}, len(candidates))

	unique := make([]Tip, 0, len(candidates))
	for _, candidate := range candidates {
		if _, exists := candidateSet[candidate]; exists {
			continue
		}

		candidateSet[candidate] = struct{}{}
		unique = append(unique, candidate)
	}

	supersededSet := make(map[Tip]struct{}, len(unique))

	nodes, err := walkKeyHistory(key, slices.Concat(unique, roots), load)
	for cur, eff := range nodes {
		for ref := range keyDeps(key, eff) {
			dep := r(ref)
			if _, candidate := candidateSet[dep]; candidate && dep != cur {
				supersededSet[dep] = struct{}{}
			}
		}
	}

	for _, candidate := range unique {
		if _, stale := supersededSet[candidate]; stale {
			superseded = append(superseded, candidate)
		} else {
			realTips = append(realTips, candidate)
		}
	}

	return realTips, superseded, err
}

type dag struct {
	lastReclamation *reclamationAttempt
	engine          *Engine
	key             string
	activeTxnID     string
	nodes           map[Tip]*pb.Effect
	lcaTip          Tip
	// topoOrder is the post-order DFS sequence of every tip reached
	// during preparation, including tx-data effects that iterate filters
	// out of the processor stream. Callers that need to propagate
	// per-tip state along dependency edges (e.g. HorizonSet
	// invisibility propagation in reconstruct) read this between
	// prepare and iterate.
	topoOrder   []Tip
	foldLatches bool // causal placement is needed only for a fork with defaults
	compact     bool // only a live frontier may release folded history
}

var errEffectNotResident = errors.New("required effect is not resident")

// dagTip carries the effect while sorting, avoiding map lookups per comparison.
type dagTip struct {
	tip Tip
	eff *pb.Effect
}

func compareDagTips(a, b dagTip) int {
	return bytes.Compare(a.eff.GetForkChoiceHash(), b.eff.GetForkChoiceHash())
}

func newDag(engine *Engine, key string, activeTxnID string) *dag {
	return &dag{engine: engine, key: key, activeTxnID: activeTxnID}
}

// prepare builds the causal order directly from resident vertices. Safe to read
// d.nodes and d.topoOrder after this returns successfully. Ingestion owns fetches;
// iterate applies transaction and snapshot filtering to the resulting order.
func (d *dag) prepare(tips []Tip) error {
	d.lcaTip = Tip{}
	d.topoOrder = nil
	d.nodes = make(map[Tip]*pb.Effect)

	if _, err := d.topoCollect(tips); err != nil {
		return err
	}

	if len(d.nodes) == 0 {
		return nil
	}

	// Snapshot relationships were established from resident edges. Remove the
	// folded ancestors from the output, retaining compaction's ownership checks.
	if err := d.trimAncestorsOfLCA(tips); err != nil {
		return err
	}

	fork := len(tips) > 1
	hasLatch := false

	order := d.topoOrder[:0]
	for _, tip := range d.topoOrder {
		eff, selected := d.nodes[tip]
		if !selected {
			continue
		}

		if eff == nil {
			d.logMissingPaths(tips, tip)

			return fmt.Errorf("reconstruct %q: effect %v: %w", d.key, tip, errEffectNotResident)
		}

		fork = fork || len(eff.GetDeps()) > 1
		hasLatch = hasLatch || eff.GetData().GetMerge() == pb.MergeRule_LATCH

		order = append(order, tip)
	}

	d.foldLatches = fork && hasLatch
	d.topoOrder = order

	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		slog.Debug("dag.walk", "key", d.key, "nodes", len(d.nodes),
			"lca", d.lcaTip, "encoded", d.encode(tips))
	}

	d.recordHistoryProcessed()

	return nil
}

func (d *dag) logMissingPaths(tips []Tip, tip Tip) {
	if !slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	// Postorder lets us recover a failing path from each affected
	// tip using only the vertices this read already selected.
	next := map[Tip]Tip{tip: {}}

	for _, child := range d.topoOrder {
		for ref := range keyDeps(d.key, d.nodes[child]) {
			dep := r(ref)
			if _, reaches := next[dep]; reaches {
				next[child] = dep

				break
			}
		}
	}

	for _, root := range tips {
		if _, reaches := next[root]; !reaches {
			continue
		}

		path := []Tip{root}
		for t := root; t != tip; {
			t = next[t]
			path = append(path, t)
		}

		slog.Debug("reconstruct: missing dependency path", "key", d.key, "txn", d.activeTxnID,
			"tips", tips, "lca", d.lcaTip, "missing", tip, "path", path)
	}
}

// ingest is used by recovery entry points, not by the resident graph traversal.
// Preserve the fetch outcome when a definitively absent dependency is still
// required for reconstruction; absence below the selected LCA is harmless.
func (d *dag) ingest(tips []Tip) error {
	attempted := make(map[Tip]error)
	if _, _, err := d.engine.closeIngestedFrontier(d.key, tips, attempted); err != nil {
		return err
	}

	err := d.prepare(tips)
	if !errors.Is(err, errEffectNotResident) {
		return err
	}

	var missing []error

	for tip, eff := range d.nodes {
		if eff != nil {
			continue
		}

		failure := attempted[tip]
		if !errors.Is(failure, ErrCDNBlobMissing) {
			return errors.Join(err, failure)
		}

		missing = append(missing, failure)
	}

	return errors.Join(append(missing, err)...)
}

// iterate calls processor for each emitted tip in d.topoOrder, filtering
// out tx-data effects (TxnId != "", not a bind, not the active txn) and
// non-LCA snapshots. Requires prepare to have run.
func (d *dag) iterate(processor func(Tip, *pb.Effect) error) error {
	for _, t := range d.topoOrder {
		eff := d.nodes[t]
		if d.shouldEmit(t, eff) {
			if err := processor(t, eff); err != nil {
				return err
			}
		}
	}

	return nil
}

// shouldEmit returns true iff the effect at tip t should be passed to
// the processor. Non-LCA snapshots and tx-data from non-active txns
// participate in dependency walking but are not emitted.
func (d *dag) shouldEmit(t Tip, eff *pb.Effect) bool {
	if eff.GetSnapshot() != nil {
		return t == d.lcaTip
	}

	if eff.GetTxnId() != "" && eff.GetTxnBind() == nil && eff.GetTxnId() != d.activeTxnID {
		return false
	}

	return true
}

// An empty subscription records no observed data. Referencing it records an
// observation of metadata, not another data branch. Subscription membership is
// maintained separately; keep the effect for causal bookkeeping only.
func emptySubscription(eff *pb.Effect) bool {
	return eff.GetSubscription() != nil && len(eff.GetDeps()) == 0
}

// visitDataDeps loads causal dependencies while treating subscription metadata
// as transparent. An unsubscribe can carry observed data deps: follow those,
// without making the subscription itself a data root. A chain containing only
// subscription observations has the same data ancestry as no dependencies.
// Missing effects remain unresolved data dependencies, never assumed metadata.
func visitDataDeps(key string, eff *pb.Effect, visit func(Tip) *pb.Effect, local bool) bool {
	pending := []*pb.Effect{eff}

	var subscriptions map[Tip]bool

	hasDataDeps := false

	for len(pending) > 0 {
		cur := pending[len(pending)-1]
		pending = pending[:len(pending)-1]

		for ref := range keyDeps(key, cur) {
			tip := r(ref)

			dep := visit(tip)
			if local && dep != nil && !effectHasAddress(dep, key) {
				continue
			}

			if dep.GetSubscription() == nil {
				hasDataDeps = true

				continue
			}

			if emptySubscription(dep) || subscriptions[tip] {
				continue
			}

			if subscriptions == nil {
				subscriptions = make(map[Tip]bool)
			}

			subscriptions[tip] = true

			pending = append(pending, dep)
		}
	}

	return hasDataDeps
}

// walkKeyHistory loads history for cloud tip normalization.
// Missing nodes remain on the dependency frontier, so an exhausted queue cannot
// disguise an unresolved branch. Non-missing load errors take precedence over
// confirmed missing blobs: joining both would let errors.Is classify a transport
// failure as a recoverable hole. State snapshots stop traversal only at
// convergence; their folded history need not remain available. Callers decide
// how to use partial nodes when errors occur.
func walkKeyHistory(key string, tips []Tip, load func(Tip) (*pb.Effect, error)) (map[Tip]*pb.Effect, error) {
	nodes, _, err := walkDataFrontier(key, tips, load, false)

	return nodes, err
}

// walkDataFrontier treats roots and unresolved dependencies as sets. Defer
// snapshots until ordinary paths converge; only the common snapshot is a cut.
// Local reconstruction excludes cross-key observations, while recovery retains
// them to establish causal availability.
func walkDataFrontier(key string, tips []Tip, load func(Tip) (*pb.Effect, error), local bool) (map[Tip]*pb.Effect, Tip, error) {
	nodes := make(map[Tip]*pb.Effect, len(tips)*8)

	var (
		loadErrors    []error
		missingErrors []error
	)

	recordError := func(err error) {
		if errors.Is(err, ErrCDNBlobMissing) {
			missingErrors = append(missingErrors, err)
		} else {
			loadErrors = append(loadErrors, err)
		}
	}
	walkError := func() error {
		if len(loadErrors) > 0 {
			return errors.Join(loadErrors...)
		}

		return errors.Join(missingErrors...)
	}

	queue := make([]Tip, 0, len(tips)*2)
	queuePos := 0
	snapshots := make([]Tip, 0, len(tips))
	frontier := make(map[Tip]struct{}, len(tips))
	enqueue := func(t Tip, eff *pb.Effect) {
		if eff.GetSubscription() != nil {
			delete(frontier, t)

			return
		}

		if snap := eff.GetSnapshot(); snap != nil && snap.GetState() != nil {
			snapshots = append(snapshots, t)
		} else {
			queue = append(queue, t)
		}
	}

	visit := func(t Tip) *pb.Effect {
		if eff, seen := nodes[t]; seen {
			return eff
		}

		eff, err := load(t)
		if err != nil {
			nodes[t] = nil
			frontier[t] = struct{}{}

			recordError(err)

			return nil
		}

		nodes[t] = eff
		if local && eff != nil && !effectHasAddress(eff, key) {
			return eff
		}

		frontier[t] = struct{}{}

		if eff == nil {
			return nil
		}

		enqueue(t, eff)

		return eff
	}

	for _, t := range tips {
		if eff := visit(t); eff.GetSubscription() != nil {
			visitDataDeps(key, eff, visit, local)
		}
	}

	for len(queue) > 0 || len(snapshots) > 0 {
		var cur Tip
		if len(queue) > 0 {
			cur = queue[queuePos]
			queuePos++

			if queuePos == len(queue) {
				queue = queue[:0]
				queuePos = 0
			}
		} else {
			// Let ordinary paths reach a pending snapshot before expanding
			// its ancestry. Each effect is still fetched and expanded once.
			cur = snapshots[0]
			snapshots = snapshots[1:]
		}

		eff := nodes[cur]

		if snap := eff.GetSnapshot(); snap != nil && snap.GetState() != nil && len(frontier) == 1 {
			return nodes, cur, walkError()
		}

		// A data effect with only subscription observations is a data root,
		// exactly as if those metadata references had not been attached.
		hasDataDeps := visitDataDeps(key, eff, visit, local)
		if hasDataDeps {
			delete(frontier, cur)
		}
	}

	return nodes, Tip{}, walkError()
}

// trimAncestorsOfLCA removes folded nodes already present in the read DAG.
func (d *dag) trimAncestorsOfLCA(tips []Tip) error {
	if d.lcaTip == (Tip{}) || d.nodes[d.lcaTip].GetSnapshot().GetState() == nil {
		return nil
	}

	history := &dag{key: d.key, nodes: d.nodes}
	if _, err := history.profiledCollectPaths([]Tip{d.lcaTip}, false, nil, reconstructionWalk); err != nil {
		return err
	}

	for _, tip := range history.topoOrder {
		if tip != d.lcaTip {
			delete(d.nodes, tip)
		}
	}

	if d.compact {
		return d.reclaimIfEligible(tips)
	}

	return nil
}

func (d *dag) reclaimIfEligible(tips []Tip) error {
	if d.lcaTip == (Tip{}) || d.nodes[d.lcaTip].GetSnapshot().GetState() == nil {
		return nil
	}

	peers := d.engine.reclamationPeers(d.key)
	if d.lastReclamation.unchanged(d, peers) {
		return nil
	}

	if d.engine.effectCache.publicationInProgress(d.key) {
		return nil
	}

	coverage := compactionPool.Get().(*compactionCoverage)
	defer coverage.recycle()

	boundary := &coverage.boundary
	d.engine.historyBoundary(d.key, peers, boundary, &coverage.roots)

	indexed := d.engine.index.ContainsInternal(d.key).Tips()
	if !coverage.matchesIndex(indexed, tips) {
		return nil
	}

	if boundary.missingHeartbeat != nil {
		d.lastReclamation = &reclamationAttempt{peerConstraint: peerHeartbeat, peer: *boundary.missingHeartbeat}

		return nil
	}

	if !coverage.project(d.engine, d.key, indexed, boundary.oldest) {
		return nil
	}

	transactionRoots := len(coverage.roots)
	if !coverage.project(d.engine, d.key, indexed, boundary.heartbeat) {
		return nil
	}

	projectedRoots := len(coverage.roots)
	coverage.roots = append(coverage.roots, indexed...)
	history := &dag{engine: d.engine, key: d.key, nodes: d.nodes}

	paths, err := history.profiledCollectPaths([]Tip{d.lcaTip}, false, coverage, reclamationWalk)
	if err != nil {
		return err
	}

	cut := paths[history.lcaTip].parent
	attempt := reclamationAttempt{snapshot: d.lcaTip}

	if i := coverage.limitingRoot; i >= 0 && i < projectedRoots {
		if i >= transactionRoots {
			attempt = reclamationAttempt{peerConstraint: peerHeartbeat, peer: boundary.heartbeatPeer}
		} else {
			owner := boundary.oldestOwner
			for _, p := range boundary.protections {
				if i < p.rootsEnd {
					owner = p.released

					break
				}
			}

			attempt = reclamationAttempt{}
			attempt.releases[0] = owner
		}
	}

	coverage.witnesses = append(coverage.witnesses[:0], make([]peerWitness, len(boundary.peers))...)
	known := coverage.witnesses

	for _, tip := range history.topoOrder {
		for i, peer := range boundary.peers {
			if (tip[0] == peer.Node && tip[1] <= peer.Minted) ||
				(tip[0] == uint64(d.engine.nodeID) && tip[1] == peer.Processed) {
				// A witness proves only its own ancestry. Intersect it with the
				// common snapshot chain before it can authorize reclamation.
				safe := paths.intersect(cut, paths[tip].root)
				if safe != (Tip{}) && (known[i].cut == (Tip{}) || paths[safe].order > paths[known[i].cut].order) {
					known[i].cut = safe
				}
			} else if tip[0] == peer.Node && tip[1] > peer.Minted && tip[1] <= peers[i].Minted {
				known[i].mintedOrder = max(known[i].mintedOrder, paths.witnessOrder(cut, tip))
			} else if tip[0] == uint64(d.engine.nodeID) && tip[1] > peer.Processed && tip[1] <= peers[i].Processed {
				// Processed is exact. Releasing a cap can expose only the
				// reported offset or another live overlay's pinned offset.
				if tip[1] == peers[i].Processed || boundary.limitOwner(peer.Node, tip[1], true) != nil {
					known[i].processedOrder = max(known[i].processedOrder, paths.witnessOrder(cut, tip))
				}
			}
		}
	}

	for i, witness := range known {
		next := paths.intersect(cut, witness.cut)
		if next != cut {
			raw, capped := peers[i], boundary.peers[i]
			attempt = reclamationAttempt{peerConstraint: peerWitnessProgress, peer: raw}
			// A frozen counter matters only if lifting it could expose
			// a better witness. Other active contexts cannot help.
			order := 0
			if witness.cut != (Tip{}) {
				order = paths[witness.cut].order + 1
			}

			if witness.mintedOrder > order {
				attempt.releases[0] = boundary.limitOwner(raw.Node, capped.Minted, false)
			}

			if witness.processedOrder > order {
				attempt.releases[1] = boundary.limitOwner(raw.Node, capped.Processed, true)
			}
		}

		cut = next
	}

	for cut != (Tip{}) && boundary.overlays && cut[1] > boundary.limits[cut[0]].Minted {
		attempt = reclamationAttempt{}
		attempt.releases[0] = boundary.limitOwner(cut[0], boundary.limits[cut[0]].Minted, false)
		cut = paths[cut].parent
	}

	if cut != (Tip{}) {
		if v := d.engine.effectCache.getVertex(cut); v != nil {
			first := v.markRoot()

			release := coverage.ancestors(history.topoOrder, paths[cut].order)
			if len(release) > 0 && slog.Default().Enabled(context.Background(), slog.LevelDebug) {
				slog.Debug("compaction: release proof", "key", d.key, "indexed", tips, "roots", coverage.roots,
					"oldest_txn", coverage.boundary.oldest, "heartbeat", coverage.boundary.heartbeat,
					"peers", coverage.boundary.peers, "witnesses", coverage.witnesses,
					"read_lca", d.lcaTip, "common_lca", history.lcaTip, "cut", cut, "release", release)
			}

			for _, tip := range release {
				d.engine.effectCache.decrefChainNode(d.key, tip)
			}

			if first && d.engine.tier != nil {
				if ls := d.engine.index.LoadDataInternal(d.key); ls != nil {
					ls.covered.Store(nil)
				}

				if d.engine.tier.policy.requires(d.key) {
					d.engine.scheduleGraph(d.key, true)
				}
			}
		}
	}

	d.lastReclamation = &attempt

	return nil
}

type peerWitness struct {
	cut                         Tip
	mintedOrder, processedOrder int // best cut a frozen counter could expose, one-based
}

func (paths dagPaths) witnessOrder(cut, tip Tip) int {
	if safe := paths.intersect(cut, paths[tip].root); safe != (Tip{}) {
		return paths[safe].order + 1
	}

	return 0
}

// compactionCoverage records the resident, key-scoped edges accepted by the
// dominance calculation. Postorder puts every dependency before its child.
type compactionCoverage struct {
	limitingRoot        int // index of the last retention root that narrowed the read LCA
	edges               []compactionEdge
	roots, stack, order []Tip
	witnesses           []peerWitness
	covered             []bool
	release             []Tip
	seen                map[Tip]struct{}
	nodes               map[Tip]*pb.Effect
	paths               dagPaths
	boundary            historyBoundary
}

var compactionPool = sync.Pool{New: func() any {
	return &compactionCoverage{
		seen:     make(map[Tip]struct{}),
		nodes:    make(map[Tip]*pb.Effect),
		paths:    make(dagPaths),
		boundary: historyBoundary{limits: make(map[uint64]HistoryProgress)},
	}
}}

// Index tips are unique. A differently ordered read must cover each one once.
func (c *compactionCoverage) matchesIndex(indexed, tips []Tip) bool {
	if slices.Equal(indexed, tips) {
		return true
	}

	if len(indexed) != len(tips) {
		return false
	}

	for _, t := range tips {
		c.seen[t] = struct{}{}
	}

	for _, t := range indexed {
		if _, ok := c.seen[t]; !ok {
			return false
		}
	}

	return true
}

func (c *compactionCoverage) recycle() {
	clear(c.nodes)
	clear(c.paths)
	clear(c.seen)
	clear(c.boundary.limits)
	c.boundary = historyBoundary{peers: c.boundary.peers[:0], limits: c.boundary.limits}
	c.roots = c.roots[:0]
	c.edges = c.edges[:0]
	c.order = c.order[:0]
	compactionPool.Put(c)
}

type compactionEdge struct{ child, dependency int }

// ancestors projects the chosen cut onto the recorded proof. A plain postorder
// prefix would include unrelated branches visited before the cut.
func (c *compactionCoverage) ancestors(order []Tip, cut int) []Tip {
	c.covered = append(c.covered[:0], make([]bool, cut+1)...)
	covered := c.covered

	covered[cut] = true
	for _, edge := range slices.Backward(c.edges) {
		if edge.child <= cut && covered[edge.child] {
			covered[edge.dependency] = true
		}
	}

	release := c.release[:0]

	for i, eligible := range covered[:cut] {
		if eligible {
			release = append(release, order[i])
		}
	}

	c.release = release

	return release
}

// dagPaths is temporary traversal state shared by reconstruction and
// reclamation. parent links state snapshots on the common-ancestor chain.
type dagPath struct {
	root, parent Tip
	order        int
	data         bool
}

type dagPaths map[Tip]dagPath

func (paths dagPaths) intersect(a, b Tip) Tip {
	for a != b && a != (Tip{}) && b != (Tip{}) {
		if paths[a].order > paths[b].order {
			a = paths[a].parent
		} else {
			b = paths[b].parent
		}
	}

	if a == b {
		return a
	}

	return Tip{}
}

// topoCollect visits resident vertices once in fork-choice DFS post-order.
// For each vertex, root is the nearest state snapshot crossed by EVERY data
// path from it. A snapshot's parent is the next such snapshot in its ancestry.
// Intersecting those chains at forks establishes the LCA without depending on
// discovery order. The order numbers are local DFS positions, not clocks.
func (d *dag) topoCollect(tips []Tip) (dagPaths, error) {
	return d.profiledCollectPaths(tips, true, nil, reconstructionWalk)
}

var (
	reconstructionWalk = pprof.Labels("engine_walk", "reconstruction")
	bindEvidenceWalk   = pprof.Labels("engine_walk", "bind-evidence")
	reclamationWalk    = pprof.Labels("engine_walk", "reclamation")
)

// Label once at walk entry: a deep recursive CPU sample can lose every
// caller frame while retaining the goroutine's profile labels.
func (d *dag) profiledCollectPaths(tips []Tip, stopAtSnapshot bool, coverage *compactionCoverage, label pprof.LabelSet) (paths dagPaths, err error) {
	pprof.Do(context.Background(), label, func(context.Context) {
		paths, err = d.collectPaths(tips, stopAtSnapshot, coverage)
	})

	return paths, err
}

func (d *dag) collectPaths(tips []Tip, stopAtSnapshot bool, coverage *compactionCoverage) (dagPaths, error) {
	var paths dagPaths
	if coverage != nil {
		paths = coverage.paths
		d.topoOrder = coverage.order
	} else {
		paths = make(dagPaths)
	}

	resident := func(tip Tip) *pb.Effect {
		if eff, seen := d.nodes[tip]; seen {
			return eff
		}

		if coverage != nil {
			if eff, ok := coverage.nodes[tip]; ok {
				return eff
			}
		}

		var eff *pb.Effect
		if d.engine != nil && d.engine.effectCache != nil {
			eff, _ = d.engine.effectCache.Get(tip)
		}

		if coverage != nil {
			coverage.nodes[tip] = eff
		} else {
			d.nodes[tip] = eff
		}

		return eff
	}

	if coverage == nil {
		tips = compactTips(slices.Clone(tips))
	}

	var cut Tip

	if stopAtSnapshot {
		var err error

		_, cut, err = walkDataFrontier(d.key, tips, func(t Tip) (*pb.Effect, error) {
			return resident(t), nil
		}, true)
		if err != nil {
			return nil, err
		}
	}

	var visit func(Tip) (dagPath, error)

	visit = func(tip Tip) (dagPath, error) {
		if p, seen := paths[tip]; seen {
			if p.order < 0 {
				return p, fmt.Errorf("reconstruct %q: dependency cycle at %v", d.key, tip)
			}

			return p, nil
		}

		paths[tip] = dagPath{order: -1}
		eff := resident(tip)
		// Frontier convergence established this snapshot covers every data path.
		if cut != (Tip{}) && tip == cut {
			p := dagPath{root: tip, order: len(d.topoOrder), data: true}
			paths[tip] = p
			d.topoOrder = append(d.topoOrder, tip)

			return p, nil
		}

		var local [8]dagTip

		deps := local[:0]

		for ref := range keyDeps(d.key, eff) {
			dep := r(ref)
			value := resident(dep)
			// A cross-key observation supplies causality, not this key's value
			// or compaction boundary. Shared binds still belong to every bound key.
			if value != nil && !effectHasAddress(value, d.key) {
				continue
			}

			deps = append(deps, dagTip{dep, value})
		}

		slices.SortFunc(deps, compareDagTips)

		p := dagPath{}

		for _, dep := range deps {
			ancestor, err := visit(dep.tip)
			if err != nil {
				return p, err
			}

			if !ancestor.data {
				continue
			}

			if p.data {
				p.root = paths.intersect(p.root, ancestor.root)
			} else {
				p.root = ancestor.root
			}

			p.data = true
		}
		// Metadata-only observations do not introduce a data root. Missing
		// payloads do: they cannot be assumed to contain only metadata.
		p.data = p.data || eff.GetSubscription() == nil
		if eff.GetSnapshot().GetState() != nil {
			p.parent, p.root = p.root, tip
		}

		p.order = len(d.topoOrder)

		if coverage != nil {
			for _, dep := range deps {
				if dep.eff != nil {
					coverage.edges = append(coverage.edges, compactionEdge{child: p.order, dependency: paths[dep.tip].order})
				}
			}
		}

		paths[tip] = p
		d.topoOrder = append(d.topoOrder, tip)

		return p, nil
	}
	// The first root is the reconstruction LCA. Track its ancestry
	// separately for reconstruction while extending the same proof with
	// retention-only roots. Never splice those roots into the read's DAG.
	if coverage != nil {
		p, err := visit(tips[0])
		if err != nil {
			return nil, err
		}

		d.lcaTip = p.root

		coverage.limitingRoot = -1
		for i, tip := range coverage.roots {
			p, err := visit(tip)
			if err != nil {
				return nil, err
			}

			if p.data {
				next := paths.intersect(d.lcaTip, p.root)
				if next != d.lcaTip {
					coverage.limitingRoot = i
				}

				d.lcaTip = next
			}

			if d.lcaTip == (Tip{}) {
				break
			}
		}

		coverage.order = d.topoOrder

		return paths, nil
	}

	sorted := make([]dagTip, 0, len(tips))

	for _, tip := range tips {
		eff := resident(tip)

		sorted = append(sorted, dagTip{tip, eff})
	}

	slices.SortFunc(sorted, compareDagTips)

	hasData := false

	for _, entry := range sorted {
		p, err := visit(entry.tip)
		if err != nil {
			return nil, err
		}

		if !p.data {
			continue
		}

		if hasData {
			d.lcaTip = paths.intersect(d.lcaTip, p.root)
		} else {
			d.lcaTip = p.root
		}

		hasData = true
	}

	return paths, nil
}

// encode produces a compact string encoding of the collected dag nodes.
// Format: "N<count>;L<lca_node>:<lca_off>;T<tip_node>:<tip_off>,...;[<node>:<off>:kind:val:dep_node:dep_off,...;...]"
// Effects are identified by their full (nodeID, offset) so log readers can
// directly check whether a specific emitted offset shows up — and with what
// kind — without reverse-mapping position indexes.
func (d *dag) encode(tips []Tip) string {
	offsets := make([]Tip, 0, len(d.nodes))
	for off := range d.nodes {
		offsets = append(offsets, off)
	}

	sort.Slice(offsets, func(i, j int) bool {
		if offsets[i][0] != offsets[j][0] {
			return offsets[i][0] < offsets[j][0]
		}

		return offsets[i][1] < offsets[j][1]
	})

	var b strings.Builder
	fmt.Fprintf(&b, "N%d;", len(d.nodes))

	if d.lcaTip != (Tip{}) {
		fmt.Fprintf(&b, "L%d:%d;", d.lcaTip[0], d.lcaTip[1])
	}

	b.WriteString("T")

	first := true

	for _, t := range tips {
		if _, ok := d.nodes[t]; ok {
			if !first {
				b.WriteByte(',')
			}

			fmt.Fprintf(&b, "%d:%d", t[0], t[1])

			first = false
		}
	}

	b.WriteByte(';')

	for _, off := range offsets {
		eff := d.nodes[off]

		kind := byte('?')
		val := int64(0)

		switch {
		case eff.GetData() != nil:
			kind = 'D'
			val = eff.GetData().GetIntVal()
		case eff.GetSnapshot() != nil:
			kind = 'S'

			if s := eff.GetSnapshot().GetState(); s != nil && s.GetScalar() != nil {
				val = s.GetScalar().GetIntVal()
			}
		case eff.GetNoop() != nil:
			kind = 'N'
		case eff.GetMeta() != nil:
			kind = 'M'
		case eff.GetSubscription() != nil:
			kind = 'U'
		case eff.GetTxnBind() != nil:
			kind = 'B'
		case eff.GetSerialization() != nil:
			kind = 'X'
		}

		fmt.Fprintf(&b, "%d:%d:%c:%d:", off[0], off[1], kind, val)

		depFirst := true

		for _, dep := range eff.GetDeps() {
			dt := r(dep)
			if _, ok := d.nodes[dt]; ok {
				if !depFirst {
					b.WriteByte(',')
				}

				fmt.Fprintf(&b, "%d:%d", dt[0], dt[1])

				depFirst = false
			}
		}

		b.WriteByte(';')
	}

	return b.String()
}
