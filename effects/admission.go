package effects

import (
	"hash/maphash"
	"maps"
	"strings"
	"sync"
	"unsafe"

	"github.com/puzpuzpuz/xsync/v4"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/memsize"
)

var admissionSeed = maphash.MakeSeed()

type admissionShard struct {
	mu       sync.Mutex
	entries  map[string]*keyAdmission
	capacity int
}

func (p *History) shard(key string) *admissionShard {
	return &p.admissionShards[maphash.String(admissionSeed, key)%uint64(len(p.admissionShards))]
}

func (p *History) lockAdmission(key string) *admissionShard {
	s := p.shard(key)

	s.mu.Lock()

	return s
}

func (p *History) unlockAdmission(s *admissionShard) { s.mu.Unlock() }

// Track publication progress and the tips in each key's DAG.
type keyAdmission struct {
	writers   int
	snapshots int // state snapshots in this projection
	capacity  int
	first     Tip
	hasFirst  bool
	more      map[Tip]struct{}
}

func (a *keyAdmission) owns(t Tip) bool {
	if a == nil {
		return false
	}

	if a.hasFirst && a.first == t {
		return true
	}

	_, ok := a.more[t]

	return ok
}

// Keep the capacity charged while entries are detached and awaiting drain.
func resizeOwnershipMap[K comparable, V any](table *map[K]V, peak *int, width int64) int64 {
	count := len(*table)

	old := *peak
	if count == 0 {
		*table = nil
	} else if count > old {
		// The underlying table may have grown.
	} else if old > 8 && count <= old/4 {
		smaller := make(map[K]V, count)
		maps.Copy(smaller, *table)
		*table = smaller
	} else {
		return 0
	}

	*peak = count

	return ownershipMapBytes(count, width) - ownershipMapBytes(old, width)
}

func ownershipMapBytes(n int, width int64) int64 {
	if n == 0 {
		return 0
	}

	return memsize.Map(n, width)
}

func (p *History) removeOwnerLocked(key string, a *keyAdmission, t Tip) {
	if a.hasFirst && a.first == t {
		a.hasFirst = false
	} else {
		delete(a.more, t)
		p.vertexBytes.Add(resizeOwnershipMap(&a.more, &a.capacity, 16))
	}

	p.forgetEmptyLocked(key, a)
}

func (p *History) forgetEmptyLocked(key string, a *keyAdmission) {
	if a.writers == 0 && !a.hasFirst && len(a.more) == 0 {
		p.forgetAdmissionLocked(key)
		p.vertexBytes.Add(-admissionSize(key))
	}
}

func admissionSize(key string) int64 {
	return memsize.Alloc(int64(unsafe.Sizeof(keyAdmission{}))) + memsize.Alloc(int64(len(key)))
}

func (p *History) forgetAdmissionLocked(key string) {
	s := p.shard(key)
	delete(s.entries, key)
	p.vertexBytes.Add(resizeOwnershipMap(&s.entries, &s.capacity, 24))
}

func (p *History) admissionLocked(key string) *keyAdmission {
	s := p.shard(key)

	a := s.entries[key]
	if a == nil {
		a = &keyAdmission{}

		if s.entries == nil {
			s.entries = make(map[string]*keyAdmission)
		}

		s.entries[strings.Clone(key)] = a
		p.vertexBytes.Add(admissionSize(key) + resizeOwnershipMap(&s.entries, &s.capacity, 24))
	}

	return a
}

func (p *History) addOwnerLocked(a *keyAdmission, t Tip, v *vertex) {
	if v.sharedSnapshot() {
		a.snapshots++
	}

	if !a.hasFirst {
		a.first = t
		a.hasFirst = true

		return
	}

	if a.more == nil {
		a.more = make(map[Tip]struct{})
	}

	a.more[t] = struct{}{}
	p.vertexBytes.Add(resizeOwnershipMap(&a.more, &a.capacity, 16))
}

func (p *History) containsProjection(key string, t Tip) bool {
	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	return s.entries[key].owns(t)
}

// Emit records dependencies before Flush samples the current frontier.
// Without this hold eviction between the two lets updateIndex CAS against
// nil and install a successor whose selected predecessor has disappeared.
func (p *History) HoldAdmission(key string) {
	if p == nil {
		return
	}

	s := p.lockAdmission(key)
	p.admissionLocked(key).writers++
	p.unlockAdmission(s)
}

func (p *History) FinishPublication(key string) {
	if p == nil {
		return
	}

	s := p.lockAdmission(key)
	a := s.entries[key]
	a.writers--
	p.forgetEmptyLocked(key, a)
	p.unlockAdmission(s)
}

// A cut requires a common state snapshot and its predecessor. Skip the
// proof while a publisher may still need unindexed history.
func (p *History) CanReclaim(key string) bool {
	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	a := s.entries[key]

	return a != nil && a.writers == 0 && a.snapshots >= 2
}

// DetachAdmission transfers key ownership for deferred release. If provided,
// onDetach runs under the existing admission lock before the key is removed.
func (p *History) DetachAdmission(key string, onDetach func(string)) (*keyAdmission, bool) {
	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	a := s.entries[key]
	if a != nil && a.writers != 0 {
		return nil, false
	}

	if onDetach != nil {
		onDetach(key)
	}
	// Detach in constant time under the trie lock. The governor can shrink
	// the active map after this batch has left the eviction path.
	delete(s.entries, key)
	p.evictionEpoch.Add(1)

	return a, true
}

func (p *History) ReleaseAdmission(key string, a *keyAdmission) {
	s := p.lockAdmission(key)
	p.vertexBytes.Add(resizeOwnershipMap(&s.entries, &s.capacity, 24))
	p.unlockAdmission(s)

	if a == nil {
		return
	}

	if a.hasFirst {
		p.unlink(a.first, key, a)
	}

	for t := range a.more {
		p.unlink(t, key, a)
	}

	p.vertexBytes.Add(-admissionSize(key) - ownershipMapBytes(a.capacity, 16))
}

func (e *Engine) detachAdmission(key string) (*keyAdmission, bool) {
	return e.effectCache.DetachAdmission(key, e.dropSubscription)
}

func (p *History) attach(key string, t Tip, v *vertex) bool {
	s := p.lockAdmission(key)
	a := p.admissionLocked(key)
	if a.owns(t) {
		p.unlockAdmission(s)
		return false
	}

	p.addOwnerLocked(a, t, v)
	p.nodes.Compute(t, func(current *vertex, ok bool) (*vertex, xsync.ComputeOp) {
		if !ok {
			current = v
			p.vertexBytes.Add(v.size)
		}

		if len(current.bindKeys) == 0 {
			current.owner = a
		} else {
			if current.projections == nil {
				current.projections = make(map[string]*keyAdmission)
			}

			current.projections[key] = a
		}

		if ok {
			return current, xsync.CancelOp
		}

		return current, xsync.UpdateOp
	})
	p.unlockAdmission(s)
	return true
}

func (p *History) detach(key string, t Tip) (*pb.Effect, bool) {
	s := p.lockAdmission(key)
	a := s.entries[key]
	v, _ := p.nodes.Load(t)

	owned := a.owns(t)
	if owned {
		if v != nil && v.sharedSnapshot() {
			a.snapshots--
		}

		p.removeOwnerLocked(key, a, t)
		// A reattach can reuse a while other tips remain on this key.
		p.unlink(t, key, a)
	}

	p.unlockAdmission(s)

	if owned && p.engine != nil {
		Hooks.RunReclaimEffects(p.engine, key, t)
	}

	return v.Effect(), v != nil
}
