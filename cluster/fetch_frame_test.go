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
