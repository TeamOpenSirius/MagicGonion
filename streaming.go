package magicgonion

import (
	"context"

	"github.com/vmihailenco/msgpack/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ServerStreamWriter writes MessagePack items to a MagicOnion ServerStreamingResult stream.
type ServerStreamWriter struct {
	stream grpc.ServerStream
}

// Send marshals v as MessagePack and writes it to the server stream.
func (w *ServerStreamWriter) Send(v any) error {
	data, err := msgpack.Marshal(v)
	if err != nil {
		return err
	}
	return w.stream.SendMsg(&RawFrame{Data: data})
}

// ClientStreamReader reads MessagePack items from a MagicOnion ClientStreamingResult or DuplexStreamingResult stream.
type ClientStreamReader struct {
	stream grpc.ServerStream
}

// Recv reads the next raw MessagePack frame (automatically decompressing LZ4 if present)
// and unmarshals it into target. Returns io.EOF when the client finishes sending.
func (r *ClientStreamReader) Recv(target any) error {
	var frame RawFrame
	if err := r.stream.RecvMsg(&frame); err != nil {
		return err
	}
	raw, err := MaybeDecompressLz4(frame.Data)
	if err != nil {
		return err
	}
	return msgpack.Unmarshal(raw, target)
}

// RecvRaw reads the next decompressed MessagePack payload bytes from the stream.
func (r *ClientStreamReader) RecvRaw() ([]byte, error) {
	var frame RawFrame
	if err := r.stream.RecvMsg(&frame); err != nil {
		return nil, err
	}
	return MaybeDecompressLz4(frame.Data)
}

// ServerStreamHandler handles a MagicOnion ServerStreamingResult RPC.
type ServerStreamHandler func(ctx context.Context, rawArgs []byte, w *ServerStreamWriter) error

// ClientStreamHandler handles a MagicOnion ClientStreamingResult RPC.
type ClientStreamHandler func(ctx context.Context, r *ClientStreamReader) (any, error)

// DuplexStreamHandler handles a MagicOnion DuplexStreamingResult RPC.
type DuplexStreamHandler func(ctx context.Context, r *ClientStreamReader, w *ServerStreamWriter) error

// ServiceBuilder registers Unary, ServerStreaming, ClientStreaming, and DuplexStreaming
// RPC methods under a single MagicOnion service interface (/{ServiceName}/{MethodName}).
type ServiceBuilder struct {
	serviceName     string
	unaryMethods    map[string]UnaryMethodFunc
	serverStreams   map[string]ServerStreamHandler
	clientStreams   map[string]ClientStreamHandler
	duplexStreams   map[string]DuplexStreamHandler
	unaryFilters    []UnaryFilter
}

// NewService creates a full-featured MagicOnion service builder supporting Unary and all
// gRPC streaming modes (ServerStreaming, ClientStreaming, DuplexStreaming).
func NewService(serviceName string) *ServiceBuilder {
	return &ServiceBuilder{
		serviceName:   serviceName,
		unaryMethods:  make(map[string]UnaryMethodFunc),
		serverStreams: make(map[string]ServerStreamHandler),
		clientStreams: make(map[string]ClientStreamHandler),
		duplexStreams: make(map[string]DuplexStreamHandler),
	}
}

// UseUnary appends service-scoped UnaryFilter middlewares.
func (b *ServiceBuilder) UseUnary(filters ...UnaryFilter) *ServiceBuilder {
	b.unaryFilters = append(b.unaryFilters, filters...)
	return b
}

// Unary registers a UnaryResult method.
func (b *ServiceBuilder) Unary(methodName string, fn UnaryMethodFunc) *ServiceBuilder {
	b.unaryMethods[methodName] = fn
	return b
}

// ServerStreaming registers a ServerStreamingResult method.
func (b *ServiceBuilder) ServerStreaming(methodName string, fn ServerStreamHandler) *ServiceBuilder {
	b.serverStreams[methodName] = fn
	return b
}

// ClientStreaming registers a ClientStreamingResult method.
func (b *ServiceBuilder) ClientStreaming(methodName string, fn ClientStreamHandler) *ServiceBuilder {
	b.clientStreams[methodName] = fn
	return b
}

// DuplexStreaming registers a DuplexStreamingResult method.
func (b *ServiceBuilder) DuplexStreaming(methodName string, fn DuplexStreamHandler) *ServiceBuilder {
	b.duplexStreams[methodName] = fn
	return b
}

// Register mounts all registered Unary and Streaming methods on s.
func (b *ServiceBuilder) Register(s grpc.ServiceRegistrar, globalUnaryFilters ...UnaryFilter) {
	allFilters := append(append([]UnaryFilter(nil), globalUnaryFilters...), b.unaryFilters...)
	methods := make([]grpc.MethodDesc, 0, len(b.unaryMethods))

	for name, fn := range b.unaryMethods {
		methodName := name
		fullMethod := "/" + b.serviceName + "/" + methodName
		handler := ChainUnaryFilters(fullMethod, allFilters, UnaryInvokeFunc(fn))

		methods = append(methods, grpc.MethodDesc{
			MethodName: methodName,
			Handler: func(_ any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				var req RawFrame
				if err := dec(&req); err != nil {
					return nil, err
				}
				call := func(c context.Context, in any) (any, error) {
					frame := in.(*RawFrame)
					rawArgs, err := MaybeDecompressLz4(frame.Data)
					if err != nil {
						return nil, status.Errorf(codes.InvalidArgument, "decompress unary request: %v", err)
					}
					res, err := handler(c, rawArgs)
					if err != nil {
						code, detail, _ := ExtractStatus(err)
						return nil, status.Error(codes.Code(code), detail)
					}
					out, err := msgpack.Marshal(res)
					if err != nil {
						return nil, status.Errorf(codes.Internal, "marshal unary response: %v", err)
					}
					return &RawFrame{Data: out}, nil
				}
				if interceptor == nil {
					return call(ctx, &req)
				}
				return interceptor(ctx, &req, &grpc.UnaryServerInfo{
					Server:     struct{}{},
					FullMethod: fullMethod,
				}, call)
			},
		})
	}

	streams := make([]grpc.StreamDesc, 0, len(b.serverStreams)+len(b.clientStreams)+len(b.duplexStreams))

	for name, fn := range b.serverStreams {
		handler := fn
		streams = append(streams, grpc.StreamDesc{
			StreamName:    name,
			ServerStreams: true,
			ClientStreams: false,
			Handler: func(_ any, stream grpc.ServerStream) error {
				var req RawFrame
				if err := stream.RecvMsg(&req); err != nil {
					return err
				}
				rawArgs, err := MaybeDecompressLz4(req.Data)
				if err != nil {
					return status.Errorf(codes.InvalidArgument, "decompress server-stream request: %v", err)
				}
				if err := handler(stream.Context(), rawArgs, &ServerStreamWriter{stream: stream}); err != nil {
					code, detail, _ := ExtractStatus(err)
					return status.Error(codes.Code(code), detail)
				}
				return nil
			},
		})
	}

	for name, fn := range b.clientStreams {
		handler := fn
		streams = append(streams, grpc.StreamDesc{
			StreamName:    name,
			ServerStreams: false,
			ClientStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				res, err := handler(stream.Context(), &ClientStreamReader{stream: stream})
				if err != nil {
					code, detail, _ := ExtractStatus(err)
					return status.Error(codes.Code(code), detail)
				}
				out, err := msgpack.Marshal(res)
				if err != nil {
					return status.Errorf(codes.Internal, "marshal client-stream response: %v", err)
				}
				return stream.SendMsg(&RawFrame{Data: out})
			},
		})
	}

	for name, fn := range b.duplexStreams {
		handler := fn
		streams = append(streams, grpc.StreamDesc{
			StreamName:    name,
			ServerStreams: true,
			ClientStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				err := handler(
					stream.Context(),
					&ClientStreamReader{stream: stream},
					&ServerStreamWriter{stream: stream},
				)
				if err != nil {
					code, detail, _ := ExtractStatus(err)
					return status.Error(codes.Code(code), detail)
				}
				return nil
			},
		})
	}

	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: b.serviceName,
		HandlerType: (*any)(nil),
		Methods:     methods,
		Streams:     streams,
	}, struct{}{})
}
