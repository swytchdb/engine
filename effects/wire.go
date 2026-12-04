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
	"encoding/hex"

	pb "github.com/swytchdb/engine/cluster/proto"
	"google.golang.org/protobuf/proto"
)

// MarshalEffect serializes an Effect to its wire bytes, hex-encoding any
// map<string, X> keys inside an embedded ReducedEffect (Snapshot state).
// Proto3 requires string map keys to be valid UTF-8, but Redis-style
// collections (hashes, sets, zsets, streams) accept arbitrary byte
// sequences as element IDs — and the cluster membership encodes a uint64
// as raw little-endian bytes. Without encoding, proto.Marshal silently
// rejects snapshots whose state has any binary-keyed elements.
//
// The encoding is hex (always-on, no discriminator). The reverse step is
// in UnmarshalEffect. The original *pb.Effect is not mutated; if any
// sanitization is required the snapshot state is cloned first.
func MarshalEffect(eff *pb.Effect) ([]byte, error) {
	return proto.Marshal(effectForWire(eff))
}

func effectForWire(eff *pb.Effect) *pb.Effect {
	if len(eff.GetIKey()) != 0 && len(eff.GetTxnBind().GetKeys()) != 0 {
		if logicalOnlyBind(eff) {
			eff = proto.Clone(eff).(*pb.Effect)

			eff.IKey = nil
			for _, kb := range eff.GetTxnBind().GetKeys() {
				kb.Key = kb.GetKey()[1:]
			}
		} else if eff.GetIKey()[0] == 0 {
			// Legacy peers cannot interpret canonical keys in a mixed bind. Select
			// its internal envelope only at serialization, leaving engine identity alone.
			eff = proto.Clone(eff).(*pb.Effect)
			for _, kb := range eff.GetTxnBind().GetKeys() {
				if len(kb.GetKey()) != 0 && kb.GetKey()[0] != 0 {
					eff.Key, eff.IKey = kb.GetKey(), kb.GetKey()

					break
				}
			}
		}
	}

	state := eff.GetSnapshot().GetState()
	if needsKeyEncoding(state) {
		clone := proto.Clone(eff).(*pb.Effect)
		state = clone.GetSnapshot().GetState()
		sanitizeReducedKeys(state)

		for _, part := range state.GetPartitions() {
			if part.GetMerge() == pb.MergeRule_LEXICAL {
				sanitizeReducedKeys(part)
			}
		}

		return clone
	}

	return eff
}

// Legacy partition maps were sent verbatim. Lexical partitions can carry
// arbitrary binary element IDs in NetRemoves, just like root collections.
func needsKeyEncoding(state *pb.ReducedEffect) bool {
	if len(state.GetNetAdds()) > 0 || len(state.GetNetRemoves()) > 0 {
		return true
	}

	for _, part := range state.GetPartitions() {
		if part.GetMerge() == pb.MergeRule_LEXICAL && len(part.GetNetRemoves()) > 0 {
			return true
		}
	}

	return false
}

// UnmarshalEffect parses wire bytes into eff and reverses the hex encoding
// applied by MarshalEffect on any embedded ReducedEffect (Snapshot state).
func UnmarshalEffect(data []byte, eff *pb.Effect) error {
	if err := proto.Unmarshal(data, eff); err != nil {
		return err
	}

	if snap := eff.GetSnapshot(); snap != nil && snap.GetState() != nil {
		desanitizeReducedKeys(snap.GetState())

		for _, part := range snap.GetState().GetPartitions() {
			if part.GetMerge() == pb.MergeRule_LEXICAL {
				desanitizeReducedKeys(part)
			}
		}
	}

	return prepareEffectAddress(eff)
}

// sanitizeReducedKeys hex-encodes the keys of NetAdds and NetRemoves in
// place. Mutates r — callers must clone first if r is shared.
func sanitizeReducedKeys(r *pb.ReducedEffect) {
	if len(r.GetNetAdds()) > 0 {
		out := make(map[string]*pb.ReducedElement, len(r.GetNetAdds()))
		for k, v := range r.GetNetAdds() {
			out[hex.EncodeToString([]byte(k))] = v
		}

		r.NetAdds = out
	}

	if len(r.GetNetRemoves()) > 0 {
		out := make(map[string]bool, len(r.GetNetRemoves()))
		for k, v := range r.GetNetRemoves() {
			out[hex.EncodeToString([]byte(k))] = v
		}

		r.NetRemoves = out
	}
}

// desanitizeReducedKeys hex-decodes the keys of NetAdds and NetRemoves in
// place. Keys that do not decode cleanly are kept verbatim (they predate
// the wire-encoding scheme or are corrupt — either way, dropping them
// silently would lose data).
func desanitizeReducedKeys(r *pb.ReducedEffect) {
	if len(r.GetNetAdds()) > 0 {
		out := make(map[string]*pb.ReducedElement, len(r.GetNetAdds()))
		for k, v := range r.GetNetAdds() {
			if b, err := hex.DecodeString(k); err == nil {
				out[string(b)] = v
			} else {
				out[k] = v
			}
		}

		r.NetAdds = out
	}

	if len(r.GetNetRemoves()) > 0 {
		out := make(map[string]bool, len(r.GetNetRemoves()))
		for k, v := range r.GetNetRemoves() {
			if b, err := hex.DecodeString(k); err == nil {
				out[string(b)] = v
			} else {
				out[k] = v
			}
		}

		r.NetRemoves = out
	}
}

// logicalOnlyBind is a transport compatibility decision, never an engine-key policy.
func logicalOnlyBind(eff *pb.Effect) bool {
	for _, kb := range eff.GetTxnBind().GetKeys() {
		if len(kb.GetKey()) == 0 || kb.GetKey()[0] != 0 {
			return false
		}
	}

	return true
}
