package hooks

import (
	"cmp"
	"slices"
	"sync"
)

type callback[T any] struct {
	f        T
	priority int
}

type Filter[T any] struct {
	callbacks []callback[T]
	mu        sync.RWMutex
}

func (f *Filter[T]) Add(priority int, cb T) {
	f.mu.Lock()
	defer f.mu.Unlock()

	cbs := slices.Clone(f.callbacks)
	cbs = append(cbs, callback[T]{
		f:        cb,
		priority: priority,
	})

	slices.SortStableFunc(cbs, func(a, b callback[T]) int {
		return cmp.Compare(a.priority, b.priority)
	})

	f.callbacks = cbs
}

// All iterates registrations in execution order. Callers can stop at a
// priority boundary when a lookup must remain local.
func (f *Filter[T]) All(yield func(int, T) bool) {
	for _, cb := range f.callbacks {
		if !yield(cb.priority, cb.f) {
			return
		}
	}
}

func (f *Filter[T]) Run(invoke func(T)) {
	for _, cb := range f.callbacks {
		invoke(cb.f)
	}
}

func (f *Filter[T]) Apply[R any](initial R, invoke func(T, R) R) R {
	for _, cb := range f.callbacks {
		initial = invoke(cb.f, initial)
	}

	return initial
}

// Reset clears this filter. Like registration, it must finish before dispatch.
func (f *Filter[T]) Reset() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.callbacks = nil
}
