package magicgonion

import (
	"context"
	"fmt"
	"runtime/debug"

	"google.golang.org/grpc/codes"
)

// HubInvokeFunc represents the next StreamingHub handler in a filter chain.
type HubInvokeFunc func(ctx *HubContext) (any, error)

// StreamingHubFilter wraps a StreamingHub method invocation (middleware).
type StreamingHubFilter func(ctx *HubContext, next HubInvokeFunc) (any, error)

// UnaryInvokeFunc represents the next Unary RPC handler in a filter chain.
type UnaryInvokeFunc func(ctx context.Context, rawArgs []byte) (any, error)

// UnaryFilter wraps a MagicOnion Unary RPC invocation (middleware).
type UnaryFilter func(ctx context.Context, method string, rawArgs []byte, next UnaryInvokeFunc) (any, error)

// ChainHubFilters composes multiple StreamingHubFilter middlewares around a final handler.
func ChainHubFilters(filters []StreamingHubFilter, final HubInvokeFunc) HubInvokeFunc {
	wrapped := final
	for i := len(filters) - 1; i >= 0; i-- {
		f := filters[i]
		next := wrapped
		wrapped = func(ctx *HubContext) (any, error) {
			return f(ctx, next)
		}
	}
	return wrapped
}

// ChainUnaryFilters composes multiple UnaryFilter middlewares around a final handler.
func ChainUnaryFilters(method string, filters []UnaryFilter, final UnaryInvokeFunc) UnaryInvokeFunc {
	wrapped := final
	for i := len(filters) - 1; i >= 0; i-- {
		f := filters[i]
		next := wrapped
		wrapped = func(ctx context.Context, rawArgs []byte) (any, error) {
			return f(ctx, method, rawArgs, next)
		}
	}
	return wrapped
}

// RecoveryHubFilter catches panics inside StreamingHub methods and converts them into
// codes.Internal ReturnStatusError responses instead of crashing the server process.
func RecoveryHubFilter(onPanic func(ctx *HubContext, recovered any, stack []byte)) StreamingHubFilter {
	return func(ctx *HubContext, next HubInvokeFunc) (res any, err error) {
		defer func() {
			if r := recover(); r != nil {
				if onPanic != nil {
					onPanic(ctx, r, debug.Stack())
				}
				err = NewReturnStatusError(codes.Internal, fmt.Sprintf("internal hub panic: %v", r))
			}
		}()
		return next(ctx)
	}
}
