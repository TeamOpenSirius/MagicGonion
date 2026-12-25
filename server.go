package magicgonion

import (
	"net"

	"google.golang.org/grpc"
)

// Server wraps a google.golang.org/grpc.Server configured for MagicOnion's raw
// MessagePack framing, global StreamingHub/Unary filters, and hub/service registration.
type Server struct {
	grpcServer       *grpc.Server
	globalHubFilters []StreamingHubFilter
	globalUnary      []UnaryFilter
}

// ServerOption configures a MagicGonion Server.
type ServerOption func(*serverConfig)

type serverConfig struct {
	grpcOptions      []grpc.ServerOption
	globalHubFilters []StreamingHubFilter
	globalUnary      []UnaryFilter
}

// WithGRPCOptions appends extra google.golang.org/grpc.ServerOption values.
func WithGRPCOptions(opts ...grpc.ServerOption) ServerOption {
	return func(c *serverConfig) {
		c.grpcOptions = append(c.grpcOptions, opts...)
	}
}

// WithGlobalHubFilters registers filters applied to every StreamingHub method.
func WithGlobalHubFilters(filters ...StreamingHubFilter) ServerOption {
	return func(c *serverConfig) {
		c.globalHubFilters = append(c.globalHubFilters, filters...)
	}
}

// WithGlobalUnaryFilters registers filters applied to every Unary RPC method.
func WithGlobalUnaryFilters(filters ...UnaryFilter) ServerOption {
	return func(c *serverConfig) {
		c.globalUnary = append(c.globalUnary, filters...)
	}
}

// NewServer creates a MagicGonion Server with RawCodec forced on the underlying gRPC server.
func NewServer(opts ...ServerOption) *Server {
	cfg := &serverConfig{}
	for _, opt := range opts {
		opt(cfg)
	}
	grpcOpts := append([]grpc.ServerOption{grpc.ForceServerCodec(RawCodec{})}, cfg.grpcOptions...)
	return &Server{
		grpcServer:       grpc.NewServer(grpcOpts...),
		globalHubFilters: cfg.globalHubFilters,
		globalUnary:      cfg.globalUnary,
	}
}

// GRPCServer exposes the underlying *grpc.Server.
func (s *Server) GRPCServer() *grpc.Server { return s.grpcServer }

// RegisterHub mounts a HubBuilder with the server's global StreamingHub filters.
func (s *Server) RegisterHub(hub *HubBuilder) {
	hub.Register(s.grpcServer, s.globalHubFilters...)
}

// RegisterUnaryService mounts a UnaryServiceBuilder with the server's global Unary filters.
func (s *Server) RegisterUnaryService(svc *UnaryServiceBuilder) {
	svc.Register(s.grpcServer, s.globalUnary...)
}

// RegisterService mounts a ServiceBuilder (Unary + Streaming RPCs) with global Unary filters.
func (s *Server) RegisterService(svc *ServiceBuilder) {
	svc.Register(s.grpcServer, s.globalUnary...)
}

// Serve accepts incoming connections on lis.
func (s *Server) Serve(lis net.Listener) error {
	return s.grpcServer.Serve(lis)
}

// GracefulStop gracefully stops the underlying gRPC server.
func (s *Server) GracefulStop() {
	s.grpcServer.GracefulStop()
}

// Stop immediately stops the underlying gRPC server.
func (s *Server) Stop() {
	s.grpcServer.Stop()
}
