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
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
)

func TestFetchResponseFrameLimit(t *testing.T) {
	var wire bytes.Buffer

	payload := bytes.Repeat([]byte{0x5a}, 42428729)
	if err := writeMessage(&wire, &pb.FetchResponse{EffectData: payload}); err != nil {
		t.Fatal(err)
	}

	var response pb.FetchResponse
	if err := readMessage(&wire, &response); err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(response.GetEffectData(), payload) {
		t.Fatal("fetch response changed")
	}

	var header [4]byte
	binary.LittleEndian.PutUint32(header[:], maxFrameSize+1)

	if err := readMessage(bytes.NewReader(header[:]), &pb.FetchRequest{}); err == nil || !strings.Contains(err.Error(), "exceeds maximum") {
		t.Fatalf("oversized request: %v", err)
	}

	binary.LittleEndian.PutUint32(header[:], maxFetchResponseSize+1)

	if err := readMessage(bytes.NewReader(header[:]), &pb.FetchResponse{}); err == nil || !strings.Contains(err.Error(), "exceeds maximum") {
		t.Fatalf("oversized response: %v", err)
	}
}
