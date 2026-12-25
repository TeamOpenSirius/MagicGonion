package magicgonion

import (
	"bytes"
	"fmt"

	"github.com/vmihailenco/msgpack/v5"
)

// ClientRequest represents a decoded MagicOnion StreamingHub client invocation frame.
// Wire format:
//   - With response (len 3):    [messageId (int32), methodId (int32), args (raw msgpack)]
//   - Fire-and-forget (len 2):  [methodId (int32), args (raw msgpack)]
type ClientRequest struct {
	HasMessageID bool
	MessageID    int32
	MethodID     int32
	Args         msgpack.RawMessage
}

// DecodeClientRequest decodes a MagicOnion StreamingHub client frame (supporting optional LZ4).
func DecodeClientRequest(raw []byte) (ClientRequest, error) {
	data, err := MaybeDecompressLz4(raw)
	if err != nil {
		return ClientRequest{}, fmt.Errorf("decompress client frame: %w", err)
	}
	dec := msgpack.NewDecoder(bytes.NewReader(data))
	n, err := dec.DecodeArrayLen()
	if err != nil {
		return ClientRequest{}, fmt.Errorf("decode frame array len: %w", err)
	}

	var req ClientRequest
	switch n {
	case 2:
		methodID, err := dec.DecodeInt32()
		if err != nil {
			return ClientRequest{}, fmt.Errorf("decode methodId: %w", err)
		}
		args, err := dec.DecodeRaw()
		if err != nil {
			return ClientRequest{}, fmt.Errorf("decode args: %w", err)
		}
		if args, err = MaybeDecompressLz4(args); err != nil {
			return ClientRequest{}, fmt.Errorf("decompress args: %w", err)
		}
		req.MethodID = methodID
		req.Args = args
		return req, nil

	case 3:
		msgID, err := dec.DecodeInt32()
		if err != nil {
			return ClientRequest{}, fmt.Errorf("decode messageId: %w", err)
		}
		methodID, err := dec.DecodeInt32()
		if err != nil {
			return ClientRequest{}, fmt.Errorf("decode methodId: %w", err)
		}
		args, err := dec.DecodeRaw()
		if err != nil {
			return ClientRequest{}, fmt.Errorf("decode args: %w", err)
		}
		if args, err = MaybeDecompressLz4(args); err != nil {
			return ClientRequest{}, fmt.Errorf("decompress args: %w", err)
		}
		req.HasMessageID = true
		req.MessageID = msgID
		req.MethodID = methodID
		req.Args = args
		return req, nil

	default:
		return ClientRequest{}, fmt.Errorf("unexpected streaming hub client frame length: %d", n)
	}
}

// EncodeResponse encodes a MagicOnion StreamingHub response frame: [messageId, methodId, result].
func EncodeResponse(messageID, methodID int32, result any) ([]byte, error) {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	if err := enc.EncodeArrayLen(3); err != nil {
		return nil, err
	}
	if err := enc.EncodeInt32(messageID); err != nil {
		return nil, err
	}
	if err := enc.EncodeInt32(methodID); err != nil {
		return nil, err
	}
	if err := enc.Encode(result); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// EncodeError encodes a MagicOnion StreamingHub error frame: [messageId, statusCode, detail, message].
func EncodeError(messageID, statusCode int32, detail, message string) ([]byte, error) {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	if err := enc.EncodeArrayLen(4); err != nil {
		return nil, err
	}
	if err := enc.EncodeInt32(messageID); err != nil {
		return nil, err
	}
	if err := enc.EncodeInt32(statusCode); err != nil {
		return nil, err
	}
	if err := enc.EncodeString(detail); err != nil {
		return nil, err
	}
	if err := enc.EncodeString(message); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// EncodeBroadcast encodes a MagicOnion StreamingHub server-to-client push frame: [methodId, args].
func EncodeBroadcast(methodID int32, args any) ([]byte, error) {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	if err := enc.EncodeArrayLen(2); err != nil {
		return nil, err
	}
	if err := enc.EncodeInt32(methodID); err != nil {
		return nil, err
	}
	if err := enc.Encode(args); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// EncodeBroadcastArgs encodes a server-to-client push frame [methodId, encodedArgs]
// using MagicOnion's DynamicArgumentTuple convention (0 args -> nil, 1 arg -> value, N args -> array).
func EncodeBroadcastArgs(methodID int32, args ...any) ([]byte, error) {
	argBytes, err := EncodeArgs(args...)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	if err := enc.EncodeArrayLen(2); err != nil {
		return nil, err
	}
	if err := enc.EncodeInt32(methodID); err != nil {
		return nil, err
	}
	buf.Write(argBytes)
	return buf.Bytes(), nil
}
