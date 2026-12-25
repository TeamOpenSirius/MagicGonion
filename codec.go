package magicgonion

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/pierrec/lz4/v4"
	"github.com/vmihailenco/msgpack/v5"
)

// RawFrame carries raw MessagePack bytes across a gRPC stream without protobuf framing.
type RawFrame struct {
	Data []byte
}

// RawCodec is a gRPC encoding.Codec that passes RawFrame bytes through untouched.
// Use grpc.ForceServerCodec(magicgonion.RawCodec{}) when creating a gRPC server for MagicOnion.
type RawCodec struct{}

// Name returns the codec name registered with gRPC.
func (RawCodec) Name() string { return "magicgonion-msgpack" }

// Marshal encodes a RawFrame into wire bytes.
func (RawCodec) Marshal(v any) ([]byte, error) {
	f, ok := v.(*RawFrame)
	if !ok {
		return nil, fmt.Errorf("magicgonion: RawCodec.Marshal expects *RawFrame, got %T", v)
	}
	return f.Data, nil
}

// Unmarshal stores wire bytes into a RawFrame without mutating them.
func (RawCodec) Unmarshal(data []byte, v any) error {
	f, ok := v.(*RawFrame)
	if !ok {
		return fmt.Errorf("magicgonion: RawCodec.Unmarshal expects *RawFrame, got %T", v)
	}
	f.Data = append(f.Data[:0], data...)
	return nil
}

// MaybeDecompressLz4 transparently decompresses MessagePack-CSharp Lz4Block (ext 99)
// or Lz4BlockArray (ext 98) payloads sent by Unity/.NET clients when crossing the LZ4 threshold.
//
// MessagePack-CSharp encodes Lz4BlockArray as a MessagePack array of length (1 + N):
//   [ ext(98, msgpack-int-sequence-of-N-uncompressed-lengths), bin_chunk_0, ..., bin_chunk_{N-1} ]
func MaybeDecompressLz4(block []byte) ([]byte, error) {
	if len(block) < 2 {
		return block, nil
	}

	// Fast path: MessagePack-CSharp standard Lz4BlockArray starts with an array whose
	// first element is ext type 98 (0x62).
	if isArrayPrefix(block[0]) {
		out, ok, err := tryDecompressStandardLz4BlockArray(block)
		if err != nil {
			return nil, err
		}
		if ok {
			return out, nil
		}
		return block, nil
	}

	var length, hdr int
	switch block[0] {
	case 0xc7:
		if len(block) < 3 {
			return nil, io.ErrUnexpectedEOF
		}
		length, hdr = int(block[1]), 2
	case 0xc8:
		if len(block) < 4 {
			return nil, io.ErrUnexpectedEOF
		}
		length, hdr = int(binary.BigEndian.Uint16(block[1:3])), 3
	case 0xc9:
		if len(block) < 6 {
			return nil, io.ErrUnexpectedEOF
		}
		length, hdr = int(binary.BigEndian.Uint32(block[1:5])), 5
	default:
		return block, nil
	}
	if hdr+1+length > len(block) {
		return nil, io.ErrUnexpectedEOF
	}
	extType := int8(block[hdr])
	payload := block[hdr+1 : hdr+1+length]

	switch extType {
	case 99: // Lz4Block
		dec := msgpack.NewDecoder(bytes.NewReader(payload))
		uncompLen, err := dec.DecodeInt64()
		if err != nil {
			return nil, fmt.Errorf("lz4 block length: %w", err)
		}
		if uncompLen < 0 || uncompLen > 64<<20 {
			return nil, fmt.Errorf("invalid lz4 block length: %d", uncompLen)
		}
		consumed := len(payload) - dec.Buffered().(*bytes.Reader).Len()
		out := make([]byte, uncompLen)
		n, err := lz4.UncompressBlock(payload[consumed:], out)
		if err != nil {
			return nil, fmt.Errorf("lz4 block uncompress: %w", err)
		}
		return out[:n], nil

	case 98: // Legacy single-ext Lz4BlockArray
		dec := msgpack.NewDecoder(bytes.NewReader(payload))
		count, err := dec.DecodeArrayLen()
		if err != nil {
			return nil, fmt.Errorf("lz4 array count: %w", err)
		}
		sizes := make([]int, count)
		total := 0
		for i := 0; i < count; i++ {
			sz, err := dec.DecodeInt()
			if err != nil {
				return nil, fmt.Errorf("lz4 array size %d: %w", i, err)
			}
			if sz < 0 || total+sz > 64<<20 {
				return nil, fmt.Errorf("invalid lz4 array size %d", sz)
			}
			sizes[i] = sz
			total += sz
		}
		rest := payload[len(payload)-dec.Buffered().(*bytes.Reader).Len():]
		out := make([]byte, 0, total)
		for i, sz := range sizes {
			sub := msgpack.NewDecoder(bytes.NewReader(rest))
			bin, err := sub.DecodeBytes()
			if err != nil {
				return nil, fmt.Errorf("lz4 array chunk %d: %w", i, err)
			}
			rest = rest[len(rest)-sub.Buffered().(*bytes.Reader).Len():]
			chunk := make([]byte, sz)
			n, err := lz4.UncompressBlock(bin, chunk)
			if err != nil {
				return nil, fmt.Errorf("lz4 array uncompress %d: %w", i, err)
			}
			out = append(out, chunk[:n]...)
		}
		return out, nil

	default:
		return block, nil
	}
}

func isArrayPrefix(b byte) bool {
	return (b&0xf0) == 0x90 || b == 0xdc || b == 0xdd
}

func tryDecompressStandardLz4BlockArray(block []byte) ([]byte, bool, error) {
	dec := msgpack.NewDecoder(bytes.NewReader(block))
	arrLen, err := dec.DecodeArrayLen()
	if err != nil || arrLen < 2 {
		return nil, false, nil
	}
	firstElem, err := dec.DecodeRaw()
	if err != nil || len(firstElem) < 3 {
		return nil, false, nil
	}
	extType, extPayload, ok := parseExt(firstElem)
	if !ok || extType != 98 {
		return nil, false, nil
	}

	chunkCount := arrLen - 1
	sizeDec := msgpack.NewDecoder(bytes.NewReader(extPayload))
	sizes := make([]int, chunkCount)
	total := 0
	for i := 0; i < chunkCount; i++ {
		sz, err := sizeDec.DecodeInt()
		if err != nil {
			return nil, true, fmt.Errorf("lz4 standard array size %d: %w", i, err)
		}
		if sz < 0 || total+sz > 64<<20 {
			return nil, true, fmt.Errorf("invalid lz4 standard array chunk size %d", sz)
		}
		sizes[i] = sz
		total += sz
	}

	out := make([]byte, 0, total)
	for i, sz := range sizes {
		bin, err := dec.DecodeBytes()
		if err != nil {
			return nil, true, fmt.Errorf("lz4 standard array chunk %d: %w", i, err)
		}
		chunk := make([]byte, sz)
		n, err := lz4.UncompressBlock(bin, chunk)
		if err != nil {
			return nil, true, fmt.Errorf("lz4 standard array uncompress %d: %w", i, err)
		}
		out = append(out, chunk[:n]...)
	}
	return out, true, nil
}

func parseExt(data []byte) (int8, []byte, bool) {
	if len(data) < 2 {
		return 0, nil, false
	}
	var length, hdr int
	switch data[0] {
	case 0xd4:
		length, hdr = 1, 1
	case 0xd5:
		length, hdr = 2, 1
	case 0xd6:
		length, hdr = 4, 1
	case 0xd7:
		length, hdr = 8, 1
	case 0xd8:
		length, hdr = 16, 1
	case 0xc7:
		if len(data) < 3 {
			return 0, nil, false
		}
		length, hdr = int(data[1]), 2
	case 0xc8:
		if len(data) < 4 {
			return 0, nil, false
		}
		length, hdr = int(binary.BigEndian.Uint16(data[1:3])), 3
	case 0xc9:
		if len(data) < 6 {
			return 0, nil, false
		}
		length, hdr = int(binary.BigEndian.Uint32(data[1:5])), 5
	default:
		return 0, nil, false
	}
	if hdr+1+length > len(data) {
		return 0, nil, false
	}
	return int8(data[hdr]), data[hdr+1 : hdr+1+length], true
}
