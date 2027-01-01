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

package graphstore

// Record is an immutable effect envelope. Identity is preserved across packages.
type Record struct {
	ID   ID
	Data []byte
}

// Completion records the outcome of a physical batch in this store.
type Completion struct {
	done chan struct{}
	err  error
}

func (c *Completion) Done() <-chan struct{} { return c.done }

func (c *Completion) Ready() bool {
	if c == nil {
		return true
	}

	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *Completion) Wait() error {
	if c == nil {
		return nil
	}

	<-c.done

	return c.err
}

func NewCompletion() *Completion { return &Completion{done: make(chan struct{})} }

// Finish publishes the result to all waiters. The writer calls it once.
func (c *Completion) Finish(err error) {
	c.err = err
	close(c.done)
}
