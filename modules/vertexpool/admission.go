package vertexpool

import (
	"hash/maphash"
	"maps"
	"strings"
	"sync"
	"unsafe"

	"github.com/swytchdb/engine/memsize"
)

var admissionSeed = maphash.MakeSeed()

type admissionShard struct {
	mu       sync.Mutex
	entries  map[string]*Admission
	capacity int
}

func (p *Pool) shard(key string) *admissionShard {
	return &p.admissionShards[maphash.String(admissionSeed, key)%uint64(len(p.admissionShards))]
}

func (p *Pool) lockAdmission(key string) *admissionShard {
	s := p.shard(key)
	p.admissionGate.RLock()
	s.mu.Lock()

	return s
}

// A multi-key bind holds the gate exclusively and needs no shard locks.
func (p *Pool) unlockAdmission(s *admissionShard) {
	if s == nil {
		p.admissionGate.Unlock()

		return
	}
	s.mu.Unlock()
	p.admissionGate.RUnlock()
}

// Each live admission holds one reference per distinct vertex. Detaching the
// admission transfers its references to the governor without visiting history.
// The usual single-vertex key needs no separate map.
type Admission struct {
	writers   int
	snapshots int // owned state snapshots, counted with their creation references
	capacity  int
	first     Tip
	hasFirst  bool
	more      map[Tip]struct{}
}

func (a *Admission) owns(t Tip) bool {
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

func (p *Pool) removeOwnerLocked(key string, a *Admission, t Tip) {
	if a.hasFirst && a.first == t {
		a.hasFirst = false
	} else {
		delete(a.more, t)
		p.vertexBytes.Add(resizeOwnershipMap(&a.more, &a.capacity, 16))
	}

	p.forgetEmptyLocked(key, a)
}

func (p *Pool) forgetEmptyLocked(key string, a *Admission) {
	if a.writers == 0 && !a.hasFirst && len(a.more) == 0 {
		p.forgetAdmissionLocked(key)
		p.vertexBytes.Add(-admissionSize(key))
	}
}

func admissionSize(key string) int64 {
	return memsize.Alloc(int64(unsafe.Sizeof(Admission{}))) + memsize.Alloc(int64(len(key)))
}

func (p *Pool) forgetAdmissionLocked(key string) {
	s := p.shard(key)
	delete(s.entries, key)
	p.vertexBytes.Add(resizeOwnershipMap(&s.entries, &s.capacity, 24))
}

func (p *Pool) admissionLocked(key string) *Admission {
	s := p.shard(key)

	a := s.entries[key]
	if a == nil {
		a = &Admission{}

		if s.entries == nil {
			s.entries = make(map[string]*Admission)
		}

		s.entries[strings.Clone(key)] = a
		p.vertexBytes.Add(admissionSize(key) + resizeOwnershipMap(&s.entries, &s.capacity, 24))
	}

	return a
}

func (p *Pool) addOwnerLocked(key string, t Tip, v *Vertex) {
	a := p.admissionLocked(key)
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

func (p *Pool) OwnsCreation(key string, t Tip) bool {
	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	return s.entries[key].owns(t)
}

// A publisher that has selected dependencies keeps the admission live until
// its frontier is installed. Other keys can still be evicted during publication.
func (p *Pool) HoldAdmission(key string) {
	if p == nil {
		return
	}

	s := p.lockAdmission(key)
	p.admissionLocked(key).writers++
	p.unlockAdmission(s)
}

func (p *Pool) FinishPublication(key string) {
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
func (p *Pool) CanReclaim(key string) bool {
	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	a := s.entries[key]

	return a != nil && a.writers == 0 && a.snapshots >= 2
}

// DetachAdmission transfers key ownership for deferred release. If provided,
// onDetach runs under the existing admission lock before the key is removed.
func (p *Pool) DetachAdmission(key string, onDetach func(string)) (*Admission, bool) {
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

func (p *Pool) ReleaseAdmission(key string, a *Admission) {
	s := p.lockAdmission(key)
	p.vertexBytes.Add(resizeOwnershipMap(&s.entries, &s.capacity, 24))
	p.unlockAdmission(s)

	if a == nil {
		return
	}

	if a.hasFirst {
		p.decref(a.first)
	}

	for t := range a.more {
		p.decref(t)
	}

	p.vertexBytes.Add(-admissionSize(key) - ownershipMapBytes(a.capacity, 16))
}

// ReserveForPublication pins an addressed vertex unless the key already owns it.
// A successful reservation must be released by the caller after publication.
func (pool *Pool) ReserveForPublication(key string, tip Tip, v *Vertex) (owned, reserved, live bool) {
	shard := pool.lockAdmission(key)
	defer pool.unlockAdmission(shard)

	v.creationMu.Lock()
	defer v.creationMu.Unlock()

	if v.refs.Load() < 0 {
		return false, false, false
	}

	if shard.entries[key].owns(tip) {
		return true, false, true
	}

	if !v.HasAddress(key) {
		return false, false, true
	}

	v.refs.Add(1)

	return false, true, true
}
