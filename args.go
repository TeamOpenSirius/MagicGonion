package magicgonion

import (
	"bytes"
	"fmt"

	"github.com/vmihailenco/msgpack/v5"
)

// EncodeArgs encodes method arguments following MagicOnion's DynamicArgumentTuple wire convention:
//   - 0 args: MessagePack nil (0xc0)
//   - 1 arg:  the argument encoded directly
//   - N args: MessagePack array [arg0, arg1, ..., argN-1]
func EncodeArgs(args ...any) ([]byte, error) {
	switch len(args) {
	case 0:
		return []byte{0xc0}, nil
	case 1:
		return msgpack.Marshal(args[0])
	default:
		var buf bytes.Buffer
		enc := msgpack.NewEncoder(&buf)
		if err := enc.EncodeArrayLen(len(args)); err != nil {
			return nil, err
		}
		for i, arg := range args {
			if err := enc.Encode(arg); err != nil {
				return nil, fmt.Errorf("encode arg[%d]: %w", i, err)
			}
		}
		return buf.Bytes(), nil
	}
}

// DecodeArgs decodes MagicOnion DynamicArgumentTuple bytes into target pointers:
//   - 0 targets: accepts nil or empty array
//   - 1 target:  unmarshals directly into targets[0]
//   - N targets: decodes an N-element MessagePack array into targets[0..N-1]
func DecodeArgs(raw []byte, targets ...any) error {
	switch len(targets) {
	case 0:
		return nil
	case 1:
		if len(raw) == 0 {
			return nil
		}
		if err := msgpack.Unmarshal(raw, targets[0]); err != nil {
			return fmt.Errorf("decode arg[0]: %w", err)
		}
		return nil
	default:
		dec := msgpack.NewDecoder(bytes.NewReader(raw))
		n, err := dec.DecodeArrayLen()
		if err != nil {
			return fmt.Errorf("decode argument tuple length: %w", err)
		}
		if n < len(targets) {
			return fmt.Errorf("argument tuple length %d is smaller than expected %d", n, len(targets))
		}
		for i, target := range targets {
			if err := dec.Decode(target); err != nil {
				return fmt.Errorf("decode arg[%d]: %w", i, err)
			}
		}
		return nil
	}
}
