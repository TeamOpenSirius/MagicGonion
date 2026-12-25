package magicgonion

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func startTestServer(t *testing.T, configure func(s *Server)) (*grpc.ClientConn, func()) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := NewServer(WithGlobalHubFilters(RecoveryHubFilter(nil)))
	configure(srv)

	go func() {
		_ = srv.Serve(lis)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(RawCodec{})),
	)
	if err != nil {
		srv.Stop()
		t.Fatalf("grpc.NewClient: %v", err)
	}

	cleanup := func() {
		_ = conn.Close()
		srv.Stop()
		_ = lis.Close()
	}
	return conn, cleanup
}

func sendHubCall(t *testing.T, stream grpc.ClientStream, msgID int32, method string, args ...any) {
	t.Helper()
	argBytes, err := EncodeArgs(args...)
	if err != nil {
		t.Fatalf("EncodeArgs: %v", err)
	}
	raw, err := msgpack.Marshal([]any{msgID, FNV1A32(method), msgpack.RawMessage(argBytes)})
	if err != nil {
		t.Fatalf("marshal hub call: %v", err)
	}
	if err := stream.SendMsg(&RawFrame{Data: raw}); err != nil {
		t.Fatalf("SendMsg(%s): %v", method, err)
	}
}

func recvHubFrame(t *testing.T, stream grpc.ClientStream) []any {
	t.Helper()
	var frame RawFrame
	if err := stream.RecvMsg(&frame); err != nil {
		t.Fatalf("RecvMsg: %v", err)
	}
	var arr []any
	if err := msgpack.Unmarshal(frame.Data, &arr); err != nil {
		t.Fatalf("unmarshal server frame: %v", err)
	}
	return arr
}

func TestStreamingHubEndToEnd(t *testing.T) {
	var disconnected atomic.Int32
	hub := NewHub("IChatHub")

	hub.OnConnecting(func(conn *Connection) error {
		if len(conn.Headers().Get("x-auth")) == 0 {
			return NewReturnStatusError(codes.Unauthenticated, "missing x-auth")
		}
		return nil
	})
	hub.OnDisconnected(func(conn *Connection) {
		disconnected.Add(1)
	})

	hub.Handle("JoinAsync", func(ctx *HubContext) (any, error) {
		var room, user string
		if err := ctx.DecodeArgs(&room, &user); err != nil {
			return nil, NewReturnStatusError(codes.InvalidArgument, err.Error())
		}
		ctx.Conn.SetItem("user", user)
		g := ctx.Groups.Add(room, ctx.Conn)
		ctx.Conn.SetItem("group", g)
		_ = g.BroadcastToSelf(ctx.Conn, "OnJoin", user)
		return ctx.Conn.ContextID(), nil
	})

	hub.Handle("SayAsync", func(ctx *HubContext) (any, error) {
		var text string
		if err := ctx.DecodeArgs(&text); err != nil {
			return nil, err
		}
		gVal, _ := ctx.Conn.GetItem("group")
		uVal, _ := ctx.Conn.GetItem("user")
		g := gVal.(*Group)
		_ = g.BroadcastExceptSelf(ctx.Conn, "OnSay", uVal.(string), text)
		return true, nil
	})

	hub.Handle("ForbiddenAsync", func(ctx *HubContext) (any, error) {
		return nil, NewReturnStatusError(codes.PermissionDenied, "banned")
	})

	hub.Handle("PanicAsync", func(ctx *HubContext) (any, error) {
		panic("boom")
	})

	conn, cleanup := startTestServer(t, func(s *Server) {
		s.RegisterHub(hub)
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Client A & B connect with auth header.
	authedCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("x-auth", "tok"))
	streamDesc := &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}

	streamA, err := conn.NewStream(authedCtx, streamDesc, "/IChatHub/Connect")
	if err != nil {
		t.Fatalf("NewStream A: %v", err)
	}
	streamB, err := conn.NewStream(authedCtx, streamDesc, "/IChatHub/Connect")
	if err != nil {
		t.Fatalf("NewStream B: %v", err)
	}

	// Join both clients into "room-1".
	sendHubCall(t, streamA, 1, "JoinAsync", "room-1", "alice")
	f1 := recvHubFrame(t, streamA) // OnJoin push
	f2 := recvHubFrame(t, streamA) // JoinAsync response
	if len(f1) != 2 || len(f2) != 3 {
		t.Fatalf("unexpected join frames for A: f1=%v f2=%v", f1, f2)
	}

	sendHubCall(t, streamB, 1, "JoinAsync", "room-1", "bob")
	_ = recvHubFrame(t, streamB) // OnJoin push
	_ = recvHubFrame(t, streamB) // JoinAsync response

	if hub.Groups().Get("room-1").Count() != 2 {
		t.Fatalf("expected 2 members in room-1, got %d", hub.Groups().Get("room-1").Count())
	}

	// Client B sends a message; Client A must receive OnSay broadcast, B receives response.
	sendHubCall(t, streamB, 2, "SayAsync", "hello alice")
	respB := recvHubFrame(t, streamB)
	if len(respB) != 3 || respB[2] != true {
		t.Fatalf("unexpected SayAsync response: %v", respB)
	}
	pushA := recvHubFrame(t, streamA)
	if len(pushA) != 2 {
		t.Fatalf("expected 2-element broadcast frame on A, got %v", pushA)
	}

	// ReturnStatusError wire check
	sendHubCall(t, streamA, 3, "ForbiddenAsync")
	errFrame := recvHubFrame(t, streamA)
	if len(errFrame) != 4 || errFrame[2] != "banned" {
		t.Fatalf("unexpected error frame: %v", errFrame)
	}

	// Panic recovery filter check
	sendHubCall(t, streamA, 4, "PanicAsync")
	panicFrame := recvHubFrame(t, streamA)
	if len(panicFrame) != 4 {
		t.Fatalf("expected 4-element panic error frame, got %v", panicFrame)
	}

	// Close both streams and verify automatic group pruning and OnDisconnected.
	_ = streamA.CloseSend()
	_ = streamB.CloseSend()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if disconnected.Load() == 2 && hub.Groups().Count() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if disconnected.Load() != 2 {
		t.Fatalf("expected 2 disconnects, got %d", disconnected.Load())
	}
	if hub.Groups().Count() != 0 {
		t.Fatalf("expected empty groups to be pruned, got %d", hub.Groups().Count())
	}
}

func TestUnaryServiceEndToEnd(t *testing.T) {
	svc := NewUnaryService("IGreeterService").
		Handle("AddAsync", func(ctx context.Context, rawArgs []byte) (any, error) {
			var a, b int32
			if err := DecodeArgs(rawArgs, &a, &b); err != nil {
				return nil, NewReturnStatusError(codes.InvalidArgument, err.Error())
			}
			return a + b, nil
		}).
		Handle("DenyAsync", func(ctx context.Context, _ []byte) (any, error) {
			return nil, NewReturnStatusError(codes.PermissionDenied, "denied")
		})

	conn, cleanup := startTestServer(t, func(s *Server) {
		s.RegisterUnaryService(svc)
	})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Call AddAsync(17, 25) -> 42
	argBytes, err := EncodeArgs(int32(17), int32(25))
	if err != nil {
		t.Fatalf("EncodeArgs: %v", err)
	}
	var resp RawFrame
	if err := conn.Invoke(ctx, "/IGreeterService/AddAsync", &RawFrame{Data: argBytes}, &resp); err != nil {
		t.Fatalf("Invoke AddAsync: %v", err)
	}
	var sum int32
	if err := msgpack.Unmarshal(resp.Data, &sum); err != nil || sum != 42 {
		t.Fatalf("unexpected AddAsync result: sum=%d err=%v", sum, err)
	}

	// Call DenyAsync() -> codes.PermissionDenied
	var errResp RawFrame
	err = conn.Invoke(ctx, "/IGreeterService/DenyAsync", &RawFrame{Data: []byte{0xc0}}, &errResp)
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.PermissionDenied || st.Message() != "denied" {
		t.Fatalf("expected PermissionDenied/denied, got %v", err)
	}
}
