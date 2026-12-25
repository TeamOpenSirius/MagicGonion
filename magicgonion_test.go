package magicgonion

import (
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

func TestFNV1A32(t *testing.T) {
	// Known FNV-1a 32-bit vectors (matching MagicOnion.Internal.FNV1A32.GetHashCode).
	wantEmpty := fnvOffset32
	if got := FNV1A32(""); got != int32(wantEmpty) {
		t.Fatalf("FNV1A32(\"\") = %d, want %d", got, int32(wantEmpty))
	}
	// Deterministic check for a typical hub method name.
	if a, b := FNV1A32("JoinAsync"), FNV1A32("JoinAsync"); a != b || a == 0 {
		t.Fatalf("FNV1A32(JoinAsync) unexpected: %d", a)
	}
}

func TestStreamingHubFrames(t *testing.T) {
	// Encode a 3-element client request: [messageId=7, methodId=FNV1A32("Ping"), args=["hello"]]
	methodID := FNV1A32("Ping")
	rawReq, err := msgpack.Marshal([]any{int32(7), methodID, []string{"hello"}})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}

	req, err := DecodeClientRequest(rawReq)
	if err != nil {
		t.Fatalf("DecodeClientRequest: %v", err)
	}
	if !req.HasMessageID || req.MessageID != 7 || req.MethodID != methodID {
		t.Fatalf("unexpected decoded request: %+v", req)
	}
	var args []string
	if err := msgpack.Unmarshal(req.Args, &args); err != nil || len(args) != 1 || args[0] != "hello" {
		t.Fatalf("unexpected args: %v, err=%v", args, err)
	}

	respBytes, err := EncodeResponse(7, methodID, "pong")
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	var resp []any
	if err := msgpack.Unmarshal(respBytes, &resp); err != nil || len(resp) != 3 || resp[2] != "pong" {
		t.Fatalf("unexpected response frame: %v, err=%v", resp, err)
	}

	bcastBytes, err := EncodeBroadcast(methodID, []any{123})
	if err != nil {
		t.Fatalf("EncodeBroadcast: %v", err)
	}
	var bcast []any
	if err := msgpack.Unmarshal(bcastBytes, &bcast); err != nil || len(bcast) != 2 {
		t.Fatalf("unexpected broadcast frame: %v, err=%v", bcast, err)
	}
}
