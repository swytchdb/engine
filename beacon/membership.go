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

package beacon

import (
	"crypto/rand"
	"fmt"
	"strconv"
	"strings"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph"
)

// MembershipKey maps decimal node IDs to immutable Member keys.
const MembershipKey = "__swytch:members"

const memberPrefix = "__swytch:member:"

// publishMember writes a fresh record before changing the roster. A single
// non-transactional flush can publish different keys in either order. Readers
// of an earlier roster must still be able to resolve the earlier record.
func (b *Beacon) publishMember(nodeID uint64, member *Member) error {
	id := strconv.FormatUint(nodeID, 10)
	key := memberPrefix + id + "-" + rand.Text()

	if err := b.publish(key, member, nil, false); err != nil {
		return err
	}

	roster := NewMembership()
	roster.Members().Set(id, key)

	return b.publish(MembershipKey, roster, nil, false)
}

// publish transfers the generated value's pending operations to the engine.
func (b *Beacon) publish(key string, value graph.Value, tips []effects.Tip, beforeLeave bool) error {
	ctx := b.engine.NewContext()
	if err := graph.Emit(value, key, ctx, tips); err != nil {
		ctx.Abort()

		return err
	}

	if beforeLeave {
		return ctx.FlushBeforeLeave()
	}

	return ctx.Flush()
}

// A roster is replicated input. Only follow links to records for this ID.
func validMemberKey(id, key string) bool {
	version, ok := strings.CutPrefix(key, memberPrefix+id+"-")

	return ok && version != ""
}

// Explicit subscription bypasses the free-miss optimization. A newly
// published record may not yet be in the provider's advertised key filter.
func (b *Beacon) readMember(id uint64, key string) (*pb.ReducedEffect, error) {
	if err := b.engine.Subscribe(key); err != nil {
		return nil, err
	}

	ctx := b.engine.NewReadOnlyContext()

	snapshot, _, err := ctx.GetSnapshot(key)
	if err != nil || snapshot != nil || id == uint64(b.cfg.NodeID) || b.pm == nil {
		return snapshot, err
	}

	// A joiner can reach us before we know its dial address. Subscribe
	// contacts configured peers only. Send the existing subscription back
	// over the joiner's inbound connection to learn its member record.
	if err := b.engine.RefreshSubscriptionFrom(key, pb.NodeID(id)); err != nil {
		return nil, err
	}

	snapshot, _, err = ctx.GetSnapshot(key)

	return snapshot, err
}

// resolveMembership also serves Cloud discovery, where the engine has no peers
// yet. Only the exact immutable record referenced by the roster can be reused.
func resolveMembership(snapshot *pb.ReducedEffect, applied map[uint64]MemberInfo, exclude uint64, read func(uint64, string) (*pb.ReducedEffect, error)) (map[uint64]MemberInfo, error) {
	roster, err := MembershipFromSnap(snapshot)
	if err != nil {
		return nil, err
	}

	refs := roster.Members().Values()

	var members map[uint64]MemberInfo

	unchanged := 0

	for field, key := range refs {
		id, err := strconv.ParseUint(field, 10, 64)
		if err != nil || id == 0 || id == exclude || strings.HasPrefix(field, "0") || !validMemberKey(field, key) {
			continue
		}

		if applied[id].Key == key {
			unchanged++

			continue
		}

		state, err := read(id, key)
		if err != nil {
			return nil, fmt.Errorf("read member %q: %w", key, err)
		}

		if state == nil {
			// The pointer can arrive over the network before its target. The
			// observer retains the last complete topology and retries.
			return nil, fmt.Errorf("member %q unavailable", key)
		}

		member, err := MemberFromSnap(state)
		if err != nil {
			return nil, err
		}

		if addr := member.Addr(); addr != "" {
			if members == nil {
				members = make(map[uint64]MemberInfo, len(refs))
			}

			members[id] = MemberInfo{
				NodeID:       id,
				Key:          key,
				Addr:         addr,
				Capabilities: member.Capabilities().Values(),
				Location:     member.Location().Values(),
			}
		}
	}

	if members == nil {
		if unchanged == len(applied) {
			return applied, nil
		}

		members = make(map[uint64]MemberInfo, unchanged)
	}

	// Copy unchanged declarations only when the routing table actually
	// changes. Removed references must not survive the new snapshot.
	for id, member := range applied {
		if id != exclude && refs[strconv.FormatUint(id, 10)] == member.Key {
			members[id] = member
		}
	}

	return members, nil
}
