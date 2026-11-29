// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package graphstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"runtime"
	"sync"

	"github.com/klauspost/compress"

	"github.com/klauspost/compress/zstd"
)

type ID = [2]uint64

const maxBlockSize = 1 << 30

// Record is an immutable effect envelope. Identity is preserved across packages.
type Record struct {
	ID   ID
	Data []byte
}

// EncodeAll and DecodeAll support concurrent callers. Bound workspace count,
// independently of the number of keys, lanes, and blocks.
var blockEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderConcurrency(min(4, runtime.GOMAXPROCS(0))), zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(true))
})

var blockDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
	return zstd.NewReader(nil, zstd.WithDecoderConcurrency(min(4, runtime.GOMAXPROCS(0))), zstd.WithDecoderMaxMemory(maxBlockSize))
})

// A block is a versioned, checksummed zstd frame of delta-coded identities and
// protobuf envelopes. Prefix lengths refer only to the preceding envelope in
// this block: blocks can be decoded independently, including after compaction.
// No runtime ownership, root flags, or effect-location index is serialized.
func encode(records []Record) ([]byte, error) {
	size := 16
	for _, r := range records {
		if len(r.Data) > maxBlockSize-64 || size > maxBlockSize-len(r.Data)-40 {
			return nil, errors.New("graph delta block exceeds decoder limit")
		}

		size += len(r.Data) + 40
	}

	// Large high-entropy envelopes would otherwise be copied into a frame
	// input and compressed back to essentially the same bytes. A short sample
	// only selects the encoding. The checksum covers the complete ID and value.
	if len(records) == 1 && len(records[0].Data) >= 64<<10 {
		rec := records[0]

		middle := len(rec.Data) / 2
		if compress.Estimate(rec.Data[middle:middle+4096]) < 0.08 {
			frame := make([]byte, 0, 21+len(rec.Data))
			frame = append(frame, rawFrame)
			frame = binary.LittleEndian.AppendUint64(frame, rec.ID[0])
			frame = binary.LittleEndian.AppendUint64(frame, rec.ID[1])
			frame = append(frame, rec.Data...)

			return binary.LittleEndian.AppendUint32(frame, crc32.Checksum(frame, crcTable)), nil
		}
	}

	b := make([]byte, 1, size)
	b[0] = 1
	b = binary.AppendUvarint(b, uint64(len(records)))

	var id ID

	var previous []byte

	for _, r := range records {
		b = binary.AppendUvarint(b, r.ID[0]^id[0])
		b = binary.AppendUvarint(b, r.ID[1]^id[1])

		prefix := 0
		for prefix < min(len(previous), len(r.Data)) && previous[prefix] == r.Data[prefix] {
			prefix++
		}

		b = binary.AppendUvarint(b, uint64(prefix))
		b = binary.AppendUvarint(b, uint64(len(r.Data)-prefix))
		b = append(b, r.Data[prefix:]...)
		id, previous = r.ID, r.Data
	}

	w, err := blockEncoder()
	if err != nil {
		return nil, err
	}

	encoded := w.EncodeAll(b, nil)

	if len(encoded) > maxBlockSize {
		err = errors.Join(err, errors.New("encoded graph block exceeds extent limit"))
	}

	return encoded, err
}

const rawFrame byte = 0x52 // distinct from zstd frame magic (0x28)
var crcTable = crc32.MakeTable(crc32.Castagnoli)

func decode(data []byte) ([]Record, error) {
	if len(data) > 0 && data[0] == rawFrame {
		if len(data) < 21 || crc32.Checksum(data[:len(data)-4], crcTable) != binary.LittleEndian.Uint32(data[len(data)-4:]) {
			return nil, errors.New("invalid raw graph frame")
		}

		return []Record{{ID: ID{binary.LittleEndian.Uint64(data[1:9]), binary.LittleEndian.Uint64(data[9:17])}, Data: data[17 : len(data)-4]}}, nil
	}

	r, err := blockDecoder()
	if err != nil {
		return nil, err
	}

	b, err := r.DecodeAll(data, nil)
	if err != nil {
		return nil, err
	}

	bad := errors.New("invalid graph delta block")
	if len(b) == 0 || b[0] != 1 {
		return nil, bad
	}

	b = b[1:]
	u := func() (uint64, error) {
		n, k := binary.Uvarint(b)
		if k <= 0 {
			return 0, bad
		}

		b = b[k:]

		return n, nil
	}

	n, err := u()
	if err != nil || n > uint64(len(b))/4 {
		return nil, bad
	}

	out := make([]Record, 0, int(n))

	var id ID

	var previous []byte

	for range n {
		a, e := u()
		if e != nil {
			return nil, e
		}

		c, e := u()
		if e != nil {
			return nil, e
		}

		p, e := u()
		if e != nil {
			return nil, e
		}

		l, e := u()
		if e != nil {
			return nil, e
		}

		if p > uint64(len(previous)) || l > uint64(len(b)) || p+l > maxBlockSize {
			return nil, bad
		}

		value := make([]byte, int(p+l))
		copy(value, previous[:p])
		copy(value[p:], b[:l])
		b = b[l:]
		id = ID{id[0] ^ a, id[1] ^ c}
		out = append(out, Record{id, value})
		previous = value
	}

	if len(b) != 0 {
		return nil, fmt.Errorf("%w: trailing bytes", bad)
	}

	return out, nil
}
