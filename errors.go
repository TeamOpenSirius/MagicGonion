package magicgonion

import (
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ReturnStatusError mirrors Cysharp MagicOnion's ReturnStatusException.
// Returning it from a StreamingHub or Unary handler preserves the explicit gRPC
// status code and detail string on the wire instead of turning into codes.Internal.
type ReturnStatusError struct {
	Code    codes.Code
	Detail  string
	Message string
}

// NewReturnStatusError creates a ReturnStatusError with the given gRPC status code and detail.
func NewReturnStatusError(code codes.Code, detail string) *ReturnStatusError {
	return &ReturnStatusError{
		Code:   code,
		Detail: detail,
	}
}

func (e *ReturnStatusError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("magiconion status %s: %s (%s)", e.Code, e.Detail, e.Message)
	}
	return fmt.Sprintf("magiconion status %s: %s", e.Code, e.Detail)
}

// GRPCStatus allows ReturnStatusError to integrate natively with google.golang.org/grpc/status.
func (e *ReturnStatusError) GRPCStatus() *status.Status {
	return status.New(e.Code, e.Detail)
}

// ExtractStatus converts any error into wire-level (statusCode, detail, message) fields.
// Both *ReturnStatusError and standard gRPC status errors preserve their exact code and detail.
func ExtractStatus(err error) (int32, string, string) {
	if err == nil {
		return int32(codes.OK), "", ""
	}
	var rse *ReturnStatusError
	if errors.As(err, &rse) {
		return int32(rse.Code), rse.Detail, rse.Message
	}
	if st, ok := status.FromError(err); ok {
		return int32(st.Code()), st.Message(), ""
	}
	return int32(codes.Internal), err.Error(), ""
}
