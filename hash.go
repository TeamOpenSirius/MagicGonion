package magicgonion

const (
	fnvOffset32 uint32 = 2166136261
	fnvPrime32  uint32 = 16777619
)

// FNV1A32 computes the 32-bit FNV-1a hash of a UTF-8 string, matching Cysharp's
// MagicOnion.Internal.FNV1A32.GetHashCode used to derive StreamingHub method IDs.
func FNV1A32(s string) int32 {
	h := fnvOffset32
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= fnvPrime32
	}
	return int32(h)
}
