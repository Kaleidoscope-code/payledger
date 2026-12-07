package grpcserver

import (
	"context"
	"crypto/subtle"
	"log/slog"
	"runtime/debug"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Kaleidoscope-code/payledger/pkg/logger"
)

const (
	TraceIDMetadataKey      = "x-trace-id"
	InternalTokenMetaKey    = "x-internal-token"
)

// UnaryServerInterceptor enforces service-to-service token authentication, extracts trace IDs,
// logs RPC latency/status, and recovers panics.
func UnaryServerInterceptor(log *slog.Logger, internalToken string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()

		md, _ := metadata.FromIncomingContext(ctx)
		if vals := md.Get(TraceIDMetadataKey); len(vals) > 0 && vals[0] != "" {
			ctx = logger.WithTraceID(ctx, vals[0])
		}

		reqLog := logger.WithContext(log, ctx)
		defer func() {
			if r := recover(); r != nil {
				reqLog.Error("grpc handler panic recovered",
					"method", info.FullMethod,
					"panic", r,
					"stack", string(debug.Stack()),
				)
				err = status.Error(codes.Internal, "internal rpc panic")
			}
			st := status.Convert(err)
			reqLog.Info("grpc request handled",
				"method", info.FullMethod,
				"code", st.Code().String(),
				"duration_ms", time.Since(start).Milliseconds(),
			)
		}()

		if internalToken != "" {
			tokens := md.Get(InternalTokenMetaKey)
			if len(tokens) == 0 || subtle.ConstantTimeCompare([]byte(tokens[0]), []byte(internalToken)) != 1 {
				return nil, status.Error(codes.Unauthenticated, "invalid or missing internal service token")
			}
		}

		return handler(ctx, req)
	}
}
