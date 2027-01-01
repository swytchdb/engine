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

package cluster

import (
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// EffectHandler is called when a remote notification or data arrives.
type EffectHandler interface {
	HandleOffsetNotify(notify *pb.OffsetNotify) ([]*pb.NackNotify, error)
	HandleTransaction(notify *pb.OffsetNotify, receive effects.TransactionReceiver) ([]*pb.NackNotify, error)
	// Reconcile the full response against the original fan-out request.
	HandleReplicationNacks(sent *pb.OffsetNotify, nacks []*pb.NackNotify) error
	HandleSubscriptionInternal(key string, notify *pb.OffsetNotify) (*pb.NackNotify, error)
}

// LogReader serves a single record or a shared frontier from local storage.
type LogReader interface {
	ReadFrontier(key string, roots, acquired []effects.Tip, send func(*pb.AncestryResponse) error) error
	ReadEffectForKey(address string, offset *pb.EffectRef) ([]byte, error)
}
