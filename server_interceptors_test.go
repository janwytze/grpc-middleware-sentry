// SPDX-License-Identifier: Apache-2.0
package grpc_sentry

import (
	"context"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// mockUnaryHandler is a mock handler for testing unary interceptors
type mockUnaryHandler struct {
	response interface{}
	err      error
	panic    bool
}

func (h *mockUnaryHandler) handle(ctx context.Context, req interface{}) (interface{}, error) {
	if h.panic {
		panic("test panic")
	}
	return h.response, h.err
}

// mockStreamHandler is a mock handler for testing stream interceptors
type mockStreamHandler struct {
	err   error
	panic bool
}

func (h *mockStreamHandler) handle(srv interface{}, stream grpc.ServerStream) error {
	if h.panic {
		panic("test panic")
	}
	return h.err
}

// mockServerStream implements grpc.ServerStream for testing
type mockServerStream struct {
	ctx context.Context
}

func (m *mockServerStream) SetHeader(metadata.MD) error  { return nil }
func (m *mockServerStream) SendHeader(metadata.MD) error { return nil }
func (m *mockServerStream) SetTrailer(metadata.MD)       {}
func (m *mockServerStream) Context() context.Context     { return m.ctx }
func (m *mockServerStream) SendMsg(interface{}) error    { return nil }
func (m *mockServerStream) RecvMsg(interface{}) error    { return nil }

func TestUnaryServerInterceptor_Configuration(t *testing.T) {
	// Test that the interceptor can be created with different options
	tests := []struct {
		name    string
		options []Option
	}{
		{
			name:    "default options",
			options: []Option{},
		},
		{
			name:    "with repanic",
			options: []Option{WithRepanicOption(true)},
		},
		{
			name:    "with wait for delivery",
			options: []Option{WithWaitForDelivery(true)},
		},
		{
			name:    "with timeout",
			options: []Option{WithTimeout(5 * time.Second)},
		},
		{
			name:    "with operation name override",
			options: []Option{WithOperationNameOverride("custom.operation")},
		},
		{
			name:    "with capture request body disabled",
			options: []Option{WithCaptureRequestBody(false)},
		},
		{
			name:    "with custom report function",
			options: []Option{WithReportOn(ReportOnCodes(codes.Internal))},
		},
		{
			name: "multiple options",
			options: []Option{
				WithRepanicOption(true),
				WithWaitForDelivery(true),
				WithTimeout(10 * time.Second),
				WithOperationNameOverride("test.operation"),
				WithCaptureRequestBody(false),
				WithReportOn(ReportOnCodes(codes.Internal, codes.NotFound)),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// This should not panic
			interceptor := UnaryServerInterceptor(tt.options...)
			if interceptor == nil {
				t.Error("Expected interceptor to be created, got nil")
			}
		})
	}
}

func TestStreamServerInterceptor_Configuration(t *testing.T) {
	// Test that the interceptor can be created with different options
	tests := []struct {
		name    string
		options []Option
	}{
		{
			name:    "default options",
			options: []Option{},
		},
		{
			name:    "with repanic",
			options: []Option{WithRepanicOption(true)},
		},
		{
			name:    "with wait for delivery",
			options: []Option{WithWaitForDelivery(true)},
		},
		{
			name:    "with timeout",
			options: []Option{WithTimeout(5 * time.Second)},
		},
		{
			name:    "with operation name override",
			options: []Option{WithOperationNameOverride("custom.stream")},
		},
		{
			name:    "with custom report function",
			options: []Option{WithReportOn(ReportOnCodes(codes.Internal))},
		},
		{
			name: "multiple options",
			options: []Option{
				WithRepanicOption(true),
				WithWaitForDelivery(true),
				WithTimeout(10 * time.Second),
				WithOperationNameOverride("test.stream"),
				WithReportOn(ReportOnCodes(codes.Internal, codes.NotFound)),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// This should not panic
			interceptor := StreamServerInterceptor(tt.options...)
			if interceptor == nil {
				t.Error("Expected interceptor to be created, got nil")
			}
		})
	}
}

// tracedIncomingContext returns a server-side context carrying a valid
// sentry-trace header, mirroring a real request whose caller propagates the
// trace. The untraced case (no sentry-trace header) is exercised separately by
// the NoTraceDoesNotPanic regression tests.
func tracedIncomingContext() context.Context {
	md := metadata.New(map[string]string{
		sentry.SentryTraceHeader: "1234567890abcdef1234567890abcdef-1234567890abcdef-1",
	})
	return metadata.NewIncomingContext(context.Background(), md)
}

func TestUnaryServerInterceptor_RecoversPanicAsInternal(t *testing.T) {
	// With the default options (Repanic disabled), a panicking handler must be
	// recovered and returned as a codes.Internal error rather than a nil error.
	interceptor := UnaryServerInterceptor()
	handler := &mockUnaryHandler{panic: true}
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	resp, err := interceptor(tracedIncomingContext(), "request", info, handler.handle)

	if resp != nil {
		t.Errorf("Expected nil response on panic, got %v", resp)
	}
	if got := status.Code(err); got != codes.Internal {
		t.Fatalf("Expected codes.Internal, got %v (err=%v)", got, err)
	}
}

func TestUnaryServerInterceptor_RepanicsWhenEnabled(t *testing.T) {
	// With Repanic enabled the panic must propagate to the caller unchanged.
	interceptor := UnaryServerInterceptor(WithRepanicOption(true))
	handler := &mockUnaryHandler{panic: true}
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	defer func() {
		if r := recover(); r == nil {
			t.Error("Expected interceptor to re-panic, but it did not")
		}
	}()
	_, _ = interceptor(tracedIncomingContext(), "request", info, handler.handle)
}

func TestUnaryServerInterceptor_PassesThroughError(t *testing.T) {
	// A normal handler error must be returned unchanged.
	interceptor := UnaryServerInterceptor()
	handler := &mockUnaryHandler{err: status.Error(codes.NotFound, "missing")}
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	_, err := interceptor(tracedIncomingContext(), "request", info, handler.handle)

	if got := status.Code(err); got != codes.NotFound {
		t.Fatalf("Expected codes.NotFound to pass through, got %v (err=%v)", got, err)
	}
}

func TestStreamServerInterceptor_RecoversPanicAsInternal(t *testing.T) {
	// With the default options (Repanic disabled), a panicking handler must be
	// recovered and returned as a codes.Internal error rather than a nil error.
	interceptor := StreamServerInterceptor()
	handler := &mockStreamHandler{panic: true}
	info := &grpc.StreamServerInfo{FullMethod: "/test.Service/Stream"}
	stream := &mockServerStream{ctx: tracedIncomingContext()}

	err := interceptor(nil, stream, info, handler.handle)

	if got := status.Code(err); got != codes.Internal {
		t.Fatalf("Expected codes.Internal, got %v (err=%v)", got, err)
	}
}

func TestStreamServerInterceptor_RepanicsWhenEnabled(t *testing.T) {
	// With Repanic enabled the panic must propagate to the caller unchanged.
	interceptor := StreamServerInterceptor(WithRepanicOption(true))
	handler := &mockStreamHandler{panic: true}
	info := &grpc.StreamServerInfo{FullMethod: "/test.Service/Stream"}
	stream := &mockServerStream{ctx: tracedIncomingContext()}

	defer func() {
		if r := recover(); r == nil {
			t.Error("Expected interceptor to re-panic, but it did not")
		}
	}()
	_ = interceptor(nil, stream, info, handler.handle)
}

func TestStreamServerInterceptor_PassesThroughError(t *testing.T) {
	// A normal handler error must be returned unchanged.
	interceptor := StreamServerInterceptor()
	handler := &mockStreamHandler{err: status.Error(codes.NotFound, "missing")}
	info := &grpc.StreamServerInfo{FullMethod: "/test.Service/Stream"}
	stream := &mockServerStream{ctx: tracedIncomingContext()}

	err := interceptor(nil, stream, info, handler.handle)

	if got := status.Code(err); got != codes.NotFound {
		t.Fatalf("Expected codes.NotFound to pass through, got %v (err=%v)", got, err)
	}
}

func TestUnaryServerInterceptor_NoTraceDoesNotPanic(t *testing.T) {
	// A request without a sentry-trace header (no incoming metadata) must flow
	// through to the handler. Regression test: ContinueFromGrpcMetadata used to
	// return a nil SpanOption in this case, which panicked inside sentry.StartSpan
	// (it applies every option unconditionally) on every untraced request.
	interceptor := UnaryServerInterceptor()
	handler := &mockUnaryHandler{response: "ok"}
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	resp, err := interceptor(context.Background(), "request", info, handler.handle)
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}
	if resp != "ok" {
		t.Fatalf("Expected handler response %q, got %v", "ok", resp)
	}
}

func TestStreamServerInterceptor_NoTraceDoesNotPanic(t *testing.T) {
	// A stream without a sentry-trace header must flow through to the handler.
	// Regression test for the nil SpanOption panic in sentry.StartSpan.
	interceptor := StreamServerInterceptor()
	handler := &mockStreamHandler{}
	info := &grpc.StreamServerInfo{FullMethod: "/test.Service/Stream"}
	stream := &mockServerStream{ctx: context.Background()}

	if err := interceptor(nil, stream, info, handler.handle); err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}
}

func TestContinueFromGrpcMetadata(t *testing.T) {
	// ContinueFromGrpcMetadata must always return a non-nil SpanOption, whether or
	// not the request carries a trace: sentry.StartSpan applies every option with
	// option(&span), so a nil option panics. The absence of a trace is handled by
	// sentry.ContinueFromHeaders, which no-ops instead of returning nil.
	tests := []struct {
		name     string
		metadata metadata.MD
	}{
		{
			name:     "nil metadata",
			metadata: nil,
		},
		{
			name:     "empty metadata",
			metadata: metadata.New(map[string]string{}),
		},
		{
			name: "empty trace header",
			metadata: metadata.New(map[string]string{
				sentry.SentryTraceHeader: "",
			}),
		},
		{
			name: "valid trace metadata",
			metadata: metadata.New(map[string]string{
				sentry.SentryTraceHeader: "1234567890abcdef1234567890abcdef-1234567890abcdef-1",
			}),
		},
		{
			name: "valid trace and baggage metadata",
			metadata: metadata.New(map[string]string{
				sentry.SentryTraceHeader:   "1234567890abcdef1234567890abcdef-1234567890abcdef-1",
				sentry.SentryBaggageHeader: "sentry-trace_id=1234567890abcdef1234567890abcdef",
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			option := ContinueFromGrpcMetadata(tt.metadata)
			if option == nil {
				t.Fatal("Expected non-nil SpanOption, got nil")
			}

			// Applying the option must not panic, mirroring how StartTransaction
			// consumes it inside the interceptors.
			span := sentry.StartSpan(context.Background(), "test", option)
			span.Finish()
		})
	}
}

func TestToSpanStatus(t *testing.T) {
	tests := []struct {
		name     string
		code     codes.Code
		expected sentry.SpanStatus
	}{
		{"OK", codes.OK, sentry.SpanStatusOK},
		{"Canceled", codes.Canceled, sentry.SpanStatusCanceled},
		{"Unknown", codes.Unknown, sentry.SpanStatusUnknown},
		{"InvalidArgument", codes.InvalidArgument, sentry.SpanStatusInvalidArgument},
		{"DeadlineExceeded", codes.DeadlineExceeded, sentry.SpanStatusDeadlineExceeded},
		{"NotFound", codes.NotFound, sentry.SpanStatusNotFound},
		{"AlreadyExists", codes.AlreadyExists, sentry.SpanStatusAlreadyExists},
		{"PermissionDenied", codes.PermissionDenied, sentry.SpanStatusPermissionDenied},
		{"ResourceExhausted", codes.ResourceExhausted, sentry.SpanStatusResourceExhausted},
		{"FailedPrecondition", codes.FailedPrecondition, sentry.SpanStatusFailedPrecondition},
		{"Aborted", codes.Aborted, sentry.SpanStatusAborted},
		{"OutOfRange", codes.OutOfRange, sentry.SpanStatusOutOfRange},
		{"Unimplemented", codes.Unimplemented, sentry.SpanStatusUnimplemented},
		{"Internal", codes.Internal, sentry.SpanStatusInternalError},
		{"Unavailable", codes.Unavailable, sentry.SpanStatusUnavailable},
		{"DataLoss", codes.DataLoss, sentry.SpanStatusDataLoss},
		{"Unauthenticated", codes.Unauthenticated, sentry.SpanStatusUnauthenticated},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := toSpanStatus(tt.code)
			if result != tt.expected {
				t.Errorf("Expected %v, got %v", tt.expected, result)
			}
		})
	}
}

func TestUpdateFromSentryTrace(t *testing.T) {
	tests := []struct {
		name   string
		header []byte
	}{
		{
			name:   "valid trace header",
			header: []byte("1234567890abcdef1234567890abcdef-1234567890abcdef-1"),
		},
		{
			name:   "valid trace header without sampling",
			header: []byte("1234567890abcdef1234567890abcdef-1234567890abcdef"),
		},
		{
			name:   "invalid trace header",
			header: []byte("invalid-header"),
		},
		{
			name:   "empty header",
			header: []byte{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Use a valid span for testing
			span := sentry.StartSpan(context.Background(), "test-span")
			updateFromSentryTrace(span, tt.header)
			span.Finish()
		})
	}
}
