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
