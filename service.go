package magicgonion

import (
	"context"

	"github.com/vmihailenco/msgpack/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// UnaryMethodFunc handles a single MagicOnion Unary RPC method.
// rawArgs contains the decompressed DynamicArgumentTuple MessagePack bytes.
type UnaryMethodFunc func(ctx context.Context, rawArgs []byte) (any, error)

// UnaryServiceBuilder collects Unary RPC methods for a MagicOnion service interface
// (mounted at /{ServiceName}/{MethodName}).
type UnaryServiceBuilder struct {
	serviceName string
	methods     map[string]UnaryMethodFunc
	filters     []UnaryFilter
}

// NewUnaryService creates a builder for a MagicOnion Unary gRPC service.
func NewUnaryService(serviceName string) *UnaryServiceBuilder {
	return &UnaryServiceBuilder{
		serviceName: serviceName,
		methods:     make(map[string]UnaryMethodFunc),
	}
}

// Use appends service-scoped UnaryFilter middlewares.
func (b *UnaryServiceBuilder) Use(filters ...UnaryFilter) *UnaryServiceBuilder {
	b.filters = append(b.filters, filters...)
	return b
}

// Handle registers a Unary RPC method under /{serviceName}/{methodName}.
func (b *UnaryServiceBuilder) Handle(methodName string, fn UnaryMethodFunc) *UnaryServiceBuilder {
	b.methods[methodName] = fn
	return b
}

// Register mounts all registered Unary RPC methods on the given gRPC server.
func (b *UnaryServiceBuilder) Register(s grpc.ServiceRegistrar, globalFilters ...UnaryFilter) {
	allFilters := append(append([]UnaryFilter(nil), globalFilters...), b.filters...)
	methods := make([]grpc.MethodDesc, 0, len(b.methods))

	for name, fn := range b.methods {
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
				info := &grpc.UnaryServerInfo{
					Server:     struct{}{},
					FullMethod: fullMethod,
				}
				return interceptor(ctx, &req, info, call)
			},
		})
	}

	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: b.serviceName,
		HandlerType: (*any)(nil),
		Methods:     methods,
	}, struct{}{})
}
