package magicgonion

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// HubContext carries per-invocation metadata and helpers for a StreamingHub method call.
type HubContext struct {
	Conn       *Connection
	Groups     *GroupRepository
	MethodID   int32
	MethodName string
	MessageID  int32
	HasMsgID   bool
	RawArgs    []byte
}

// Context returns the connection's context.
func (c *HubContext) Context() context.Context { return c.Conn.Context() }

// DecodeArgs decodes the request's DynamicArgumentTuple bytes into targets.
func (c *HubContext) DecodeArgs(targets ...any) error {
	return DecodeArgs(c.RawArgs, targets...)
}

type hubMethodEntry struct {
	name string
	fn   HubInvokeFunc
}

// HubBuilder configures a MagicOnion StreamingHub (mounted at /{ServiceName}/Connect).
type HubBuilder struct {
	serviceName    string
	groups         *GroupRepository
	methods        map[int32]hubMethodEntry
	filters        []StreamingHubFilter
	onConnecting   func(conn *Connection) error
	onDisconnected func(conn *Connection)
	sendQueueSize  int
}

// NewHub creates a StreamingHub builder for serviceName (e.g. "ICommonHub", "IMultiLiveHub").
func NewHub(serviceName string) *HubBuilder {
	return &HubBuilder{
		serviceName:   serviceName,
		groups:        NewGroupRepository(),
		methods:       make(map[int32]hubMethodEntry),
		sendQueueSize: DefaultSendQueueSize,
	}
}

// ServiceName returns the gRPC service name of this hub.
func (b *HubBuilder) ServiceName() string { return b.serviceName }

// Groups returns the hub's GroupRepository (equivalent to StreamingHubBase.Group).
func (b *HubBuilder) Groups() *GroupRepository { return b.groups }

// WithSendQueueSize sets the per-connection outbound frame queue capacity.
func (b *HubBuilder) WithSendQueueSize(size int) *HubBuilder {
	if size > 0 {
		b.sendQueueSize = size
	}
	return b
}

// Use appends hub-scoped StreamingHubFilter middlewares.
func (b *HubBuilder) Use(filters ...StreamingHubFilter) *HubBuilder {
	b.filters = append(b.filters, filters...)
	return b
}

// OnConnecting sets a hook invoked once when a client opens /{ServiceName}/Connect.
// Returning a non-nil error rejects the connection with the corresponding gRPC status.
func (b *HubBuilder) OnConnecting(fn func(conn *Connection) error) *HubBuilder {
	b.onConnecting = fn
	return b
}

// OnDisconnected sets a hook invoked when a client disconnects or is aborted,
// right before automatic group cleanup.
func (b *HubBuilder) OnDisconnected(fn func(conn *Connection)) *HubBuilder {
	b.onDisconnected = fn
	return b
}

// Handle registers a StreamingHub method by name (hashed with FNV1A32).
func (b *HubBuilder) Handle(methodName string, fn HubInvokeFunc) *HubBuilder {
	return b.HandleByID(FNV1A32(methodName), methodName, fn)
}

// HandleByID registers a StreamingHub method with an explicit methodId.
func (b *HubBuilder) HandleByID(methodID int32, methodName string, fn HubInvokeFunc) *HubBuilder {
	b.methods[methodID] = hubMethodEntry{name: methodName, fn: fn}
	return b
}

// Register mounts /{ServiceName}/Connect on the given gRPC server.
func (b *HubBuilder) Register(s grpc.ServiceRegistrar, globalFilters ...StreamingHubFilter) {
	allFilters := append(append([]StreamingHubFilter(nil), globalFilters...), b.filters...)
	wrappedMethods := make(map[int32]hubMethodEntry, len(b.methods))
	for id, entry := range b.methods {
		wrappedMethods[id] = hubMethodEntry{
			name: entry.name,
			fn:   ChainHubFilters(allFilters, entry.fn),
		}
	}

	desc := &grpc.ServiceDesc{
		ServiceName: b.serviceName,
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{
			{
				StreamName:    "Connect",
				ServerStreams: true,
				ClientStreams: true,
				Handler: func(_ any, stream grpc.ServerStream) error {
					return b.serveStream(stream, wrappedMethods)
				},
			},
		},
	}
	s.RegisterService(desc, struct{}{})
}

func (b *HubBuilder) serveStream(stream grpc.ServerStream, methods map[int32]hubMethodEntry) error {
	conn := newConnection(stream, b.sendQueueSize)
	defer func() {
		if b.onDisconnected != nil {
			b.onDisconnected(conn)
		}
		conn.shutdown()
	}()

	if b.onConnecting != nil {
		if err := b.onConnecting(conn); err != nil {
			code, detail, _ := ExtractStatus(err)
			return status.Error(codes.Code(code), detail)
		}
	}

	// MagicOnion StreamingHubClient.ConnectAsync negotiates the protocol version via
	// the x-magiconion-streaminghub-version response header ("2" for MagicOnion v5/v6/v7).
	if err := stream.SendHeader(metadata.Pairs("x-magiconion-streaminghub-version", "2")); err != nil {
		return err
	}

	// Read frames in a goroutine so server-side conn.Abort() can unblock immediately.
	type recvResult struct {
		frame RawFrame
		err   error
	}
	recvCh := make(chan recvResult, 1)
	go func() {
		for {
			var f RawFrame
			err := stream.RecvMsg(&f)
			select {
			case recvCh <- recvResult{frame: f, err: err}:
			case <-conn.Context().Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	for {
		select {
		case <-conn.Context().Done():
			return nil
		case res := <-recvCh:
			if res.err != nil {
				if errors.Is(res.err, io.EOF) || errors.Is(res.err, context.Canceled) {
					return nil
				}
				return res.err
			}

			req, err := DecodeClientRequest(res.frame.Data)
			if err != nil {
				return status.Errorf(codes.InvalidArgument, "decode streaming hub frame: %v", err)
			}

			entry, ok := methods[req.MethodID]
			if !ok {
				if req.HasMessageID {
					_ = conn.SendError(req.MessageID, int32(codes.Unimplemented), "Method not found", "")
				}
				continue
			}

			hubCtx := &HubContext{
				Conn:       conn,
				Groups:     b.groups,
				MethodID:   req.MethodID,
				MethodName: entry.name,
				MessageID:  req.MessageID,
				HasMsgID:   req.HasMessageID,
				RawArgs:    req.Args,
			}

			result, callErr := entry.fn(hubCtx)
			if !req.HasMessageID {
				continue
			}
			if callErr != nil {
				code, detail, msg := ExtractStatus(callErr)
				_ = conn.SendError(req.MessageID, code, detail, msg)
				continue
			}
			_ = conn.SendResponse(req.MessageID, req.MethodID, result)
		}
	}
}
