package handler

import (
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/Kaleidoscope-code/payledger/internal/cache"
	"github.com/Kaleidoscope-code/payledger/pkg/auth"
	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
	"github.com/Kaleidoscope-code/payledger/pkg/logger"
)

const (
	HeaderTraceID = "X-Trace-ID"
	ctxUserIDKey  = "auth_user_id"
	ctxUserRole   = "auth_user_role"
	ctxUsername   = "auth_username"
)

type APIResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	TraceID string `json:"trace_id,omitempty"`
	Data    any    `json:"data,omitempty"`
}

func respondOK(c *gin.Context, data any) {
	c.JSON(http.StatusOK, APIResponse{
		Code:    0,
		Message: "ok",
		TraceID: logger.TraceIDFromContext(c.Request.Context()),
		Data:    data,
	})
}

func respondErr(c *gin.Context, err error) {
	appErr := errcode.AsAppError(err)
	c.JSON(appErr.HTTPStatus, APIResponse{
		Code:    appErr.Code,
		Message: appErr.Message,
		TraceID: logger.TraceIDFromContext(c.Request.Context()),
	})
}

func TraceAndLogMiddleware(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		traceID := c.GetHeader(HeaderTraceID)
		if traceID == "" {
			traceID = uuid.NewString()
		}
		ctx := logger.WithTraceID(c.Request.Context(), traceID)
		c.Request = c.Request.WithContext(ctx)
		c.Header(HeaderTraceID, traceID)

		c.Next()

		logger.WithContext(log, ctx).Info("http request",
			"method", c.Request.Method,
			"path", c.FullPath(),
			"status", c.Writer.Status(),
			"latency_ms", time.Since(start).Milliseconds(),
			"client_ip", c.ClientIP(),
		)
	}
}

func RecoveryMiddleware(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if r := recover(); r != nil {
				logger.WithContext(log, c.Request.Context()).Error("http panic recovered",
					"panic", r, "stack", string(debug.Stack()))
				respondErr(c, errcode.ErrInternal)
				c.Abort()
			}
		}()
		c.Next()
	}
}

func AuthMiddleware(jwtMgr *auth.JWTManager) gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.GetHeader("Authorization")
		if !strings.HasPrefix(h, "Bearer ") {
			respondErr(c, errcode.ErrUnauthorized.WithMessage("missing bearer token"))
			c.Abort()
			return
		}
		claims, err := jwtMgr.Parse(strings.TrimPrefix(h, "Bearer "))
		if err != nil {
			respondErr(c, errcode.ErrUnauthorized.WithMessage("invalid or expired token"))
			c.Abort()
			return
		}
		c.Set(ctxUserIDKey, claims.UserID)
		c.Set(ctxUserRole, claims.Role)
		c.Set(ctxUsername, claims.Username)
		c.Next()
	}
}

func RequireRole(role string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.GetString(ctxUserRole) != role {
			respondErr(c, errcode.ErrForbidden.WithMessage("admin role required"))
			c.Abort()
			return
		}
		c.Next()
	}
}

func RateLimitMiddleware(limiter *cache.SlidingWindowLimiter, enabled bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !enabled || limiter == nil {
			c.Next()
			return
		}
		subject := c.ClientIP()
		if uid := c.GetInt64(ctxUserIDKey); uid > 0 {
			subject = "u:" + c.GetString(ctxUsername)
		}
		allowed, _, err := limiter.Allow(c.Request.Context(), subject+":"+c.FullPath())
		if err == nil && !allowed {
			respondErr(c, errcode.ErrRateLimited)
			c.Abort()
			return
		}
		c.Next()
	}
}
