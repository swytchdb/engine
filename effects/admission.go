package effects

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
	entries  map[string]*keyAdmission
	capacity int
}

func (p *VertexPool) shard(key string) *admissionShard {
	return &p.admissionShards[maphash.String(admissionSeed, key)%uint64(len(p.admissionShards))]
}

func (p *VertexPool) lockAdmission(key string) *admissionShard {
	s := p.shard(key)
	p.admissionGate.RLock()
	s.mu.Lock()

	return s
}

// A multi-key bind holds the gate exclusively and needs no shard locks.
func (p *VertexPool) unlockAdmission(s *admissionShard) {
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
type keyAdmission struct {
	writers  int
	capacity int
	epoch    uint64
	first    Tip
	hasFirst bool
	more     map[Tip]struct{}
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

func (p *VertexPool) removeOwnerLocked(key string, a *keyAdmission, t Tip) {
	if a.hasFirst && a.first == t {
		a.hasFirst = false
	} else {
		delete(a.more, t)
		p.vertexBytes.Add(resizeOwnershipMap(&a.more, &a.capacity, 16))
	}

	p.forgetEmptyLocked(key, a)
}

func (p *VertexPool) forgetEmptyLocked(key string, a *keyAdmission) {
	if a.writers == 0 && !a.hasFirst && len(a.more) == 0 {
		p.forgetAdmissionLocked(key)
		p.vertexBytes.Add(-admissionSize(key))
	}
}

func admissionSize(key string) int64 {
	return memsize.Alloc(int64(unsafe.Sizeof(keyAdmission{}))) + memsize.Alloc(int64(len(key)))
}

func (p *VertexPool) forgetAdmissionLocked(key string) {
	s := p.shard(key)
	delete(s.entries, key)
	p.vertexBytes.Add(resizeOwnershipMap(&s.entries, &s.capacity, 24))
}

func (p *VertexPool) admissionLocked(key string) *keyAdmission {
	s := p.shard(key)

	a := s.entries[key]
	if a == nil {
		a = &keyAdmission{epoch: p.evictionEpoch.Load()}

		if s.entries == nil {
			s.entries = make(map[string]*keyAdmission)
		}

		s.entries[strings.Clone(key)] = a
		p.vertexBytes.Add(admissionSize(key) + resizeOwnershipMap(&s.entries, &s.capacity, 24))
	}

	return a
}

func (p *VertexPool) addOwnerLocked(key string, t Tip) {
	a := p.admissionLocked(key)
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

func (p *VertexPool) admissionEpoch(key string) uint64 {
	if p == nil {
		return 0
	}

	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	if a := s.entries[key]; a != nil {
		return a.epoch
	}

	return p.evictionEpoch.Load()
}

func (p *VertexPool) ownsCreation(key string, t Tip) bool {
	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	return s.entries[key].owns(t)
}

// A publisher that has selected dependencies keeps the admission live until
// its frontier is installed. Other keys can still be evicted during publication.
func (p *VertexPool) holdAdmission(key string) {
	if p == nil {
		return
	}

	s := p.lockAdmission(key)
	p.admissionLocked(key).writers++
	p.unlockAdmission(s)
}

func (p *VertexPool) finishPublication(key string) {
	if p == nil {
		return
	}

	s := p.lockAdmission(key)
	a := s.entries[key]
	a.writers--
	p.forgetEmptyLocked(key, a)
	p.unlockAdmission(s)
}

// An unpublished branch can still depend on history below the indexed
// frontier. Wait for its publication hold to end before proving a cut.
func (p *VertexPool) publicationInProgress(key string) bool {
	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	a := s.entries[key]

	return a != nil && a.writers != 0
}

func (e *Engine) detachAdmission(key string) (*keyAdmission, bool) {
	p := e.effectCache

	s := p.lockAdmission(key)
	defer p.unlockAdmission(s)

	a := s.entries[key]
	if a != nil && a.writers != 0 {
		return nil, false
	}

	e.dropSubscription(key)
	// Detach in constant time under the trie lock. The governor can shrink
	// the active map after this batch has left the eviction path.
	delete(s.entries, key)
	p.evictionEpoch.Add(1)

	return a, true
}

func (p *VertexPool) releaseAdmission(key string, a *keyAdmission) {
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
