package handler

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/Kaleidoscope-code/payledger/internal/cache"
	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/internal/service"
	"github.com/Kaleidoscope-code/payledger/pkg/auth"
	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
	"github.com/Kaleidoscope-code/payledger/pkg/hmacsig"
	"github.com/Kaleidoscope-code/payledger/pkg/metrics"
)

type RouterDeps struct {
	AuthSvc        *service.AuthService
	OrderSvc       *service.OrderService
	JWTMgr         *auth.JWTManager
	Limiter        *cache.SlidingWindowLimiter
	Metrics        *metrics.Registry
	RateLimitOn    bool
	CallbackSecret string
	EnablePprof    bool
	Logger         *slog.Logger
}

func NewRouter(d RouterDeps) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(TraceAndLogMiddleware(d.Logger), RecoveryMiddleware(d.Logger))
	if d.Metrics != nil {
		r.Use(func(c *gin.Context) {
			d.Metrics.HTTPRequestsTotal.Add(1)
			c.Next()
		})
	}

	r.GET("/healthz", func(c *gin.Context) {
		respondOK(c, gin.H{"status": "healthy", "time": time.Now().UTC()})
	})

	if d.Metrics != nil {
		r.GET("/metrics", func(c *gin.Context) {
			c.Data(http.StatusOK, "text/plain; version=0.0.4; charset=utf-8", []byte(d.Metrics.PrometheusText()))
		})
	}

	if d.EnablePprof {
		p := r.Group("/debug/pprof")
		p.GET("/", gin.WrapF(pprof.Index))
		p.GET("/cmdline", gin.WrapF(pprof.Cmdline))
		p.GET("/profile", gin.WrapF(pprof.Profile))
		p.GET("/symbol", gin.WrapF(pprof.Symbol))
		p.POST("/symbol", gin.WrapF(pprof.Symbol))
		p.GET("/trace", gin.WrapF(pprof.Trace))
		p.GET("/heap", gin.WrapH(pprof.Handler("heap")))
		p.GET("/goroutine", gin.WrapH(pprof.Handler("goroutine")))
		p.GET("/allocs", gin.WrapH(pprof.Handler("allocs")))
		p.GET("/block", gin.WrapH(pprof.Handler("block")))
		p.GET("/mutex", gin.WrapH(pprof.Handler("mutex")))
	}

	v1 := r.Group("/api/v1")
	{
		v1.GET("/plans", func(c *gin.Context) {
			respondOK(c, model.Catalog)
		})

		// Public registration strictly assigns RoleUser and server-controlled initial balance.
		v1.POST("/auth/register", func(c *gin.Context) {
			var req struct {
				Username string `json:"username" binding:"required"`
				Password string `json:"password" binding:"required"`
			}
			if err := c.ShouldBindJSON(&req); err != nil {
				respondErr(c, errcode.ErrInvalidParam.WithMessage(err.Error()))
				return
			}
			res, err := d.AuthSvc.Register(c.Request.Context(), req.Username, req.Password)
			if err != nil {
				respondErr(c, err)
				return
			}
			respondOK(c, res)
		})

		v1.POST("/auth/login", func(c *gin.Context) {
			var req struct {
				Username string `json:"username" binding:"required"`
				Password string `json:"password" binding:"required"`
			}
			if err := c.ShouldBindJSON(&req); err != nil {
				respondErr(c, errcode.ErrInvalidParam.WithMessage(err.Error()))
				return
			}
			token, user, err := d.AuthSvc.Login(c.Request.Context(), req.Username, req.Password)
			if err != nil {
				respondErr(c, err)
				return
			}
			respondOK(c, gin.H{"token": token, "user": user})
		})

		v1.POST("/callbacks/payment", func(c *gin.Context) {
			body, err := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))
			if err != nil {
				respondErr(c, errcode.ErrInvalidParam.WithMessage("failed to read callback body"))
				return
			}
			tsHeader := c.GetHeader("X-PayGW-Timestamp")
			sigHeader := c.GetHeader("X-PayGW-Signature")
			if err := hmacsig.Verify(d.CallbackSecret, tsHeader, sigHeader, body, time.Now().UTC(), 5*time.Minute); err != nil {
				respondErr(c, errcode.ErrInvalidSignature.WithCause(err))
				return
			}
			var in service.PaymentCallbackInput
			if err := unmarshalJSON(body, &in); err != nil {
				respondErr(c, errcode.ErrInvalidParam.WithMessage(err.Error()))
				return
			}
			outcome, err := d.OrderSvc.HandlePaymentCallback(c.Request.Context(), in)
			if err != nil {
				respondErr(c, err)
				return
			}
			respondOK(c, outcome)
		})

		authed := v1.Group("", AuthMiddleware(d.JWTMgr), RateLimitMiddleware(d.Limiter, d.RateLimitOn))
		{
			authed.GET("/accounts/me", func(c *gin.Context) {
				summary, err := d.OrderSvc.GetAccountSummary(c.Request.Context(), c.GetInt64(ctxUserIDKey))
				if err != nil {
					respondErr(c, err)
					return
				}
				respondOK(c, summary)
			})

			authed.POST("/accounts/topup", func(c *gin.Context) {
				var req struct {
					AmountCents int64  `json:"amount_cents" binding:"required,gt=0"`
					BizOrderNo  string `json:"biz_order_no"`
					Remark      string `json:"remark"`
				}
				if err := c.ShouldBindJSON(&req); err != nil {
					respondErr(c, errcode.ErrInvalidParam.WithMessage(err.Error()))
					return
				}
				resp, err := d.OrderSvc.TopUp(c.Request.Context(), c.GetInt64(ctxUserIDKey), req.BizOrderNo, req.AmountCents, req.Remark)
				if err != nil {
					respondErr(c, err)
					return
				}
				respondOK(c, resp)
			})

			authed.GET("/accounts/ledger", func(c *gin.Context) {
				cursorTime, _ := strconv.ParseInt(c.Query("cursor_created_at_nano"), 10, 64)
				cursorID, _ := strconv.ParseInt(c.Query("cursor_id"), 10, 64)
				limit, _ := strconv.Atoi(c.DefaultQuery("limit", "20"))
				resp, err := d.OrderSvc.ListLedgerEntries(c.Request.Context(), c.GetInt64(ctxUserIDKey), cursorTime, cursorID, int32(limit))
				if err != nil {
					respondErr(c, err)
					return
				}
				respondOK(c, resp)
			})

			authed.GET("/benefits/me", func(c *gin.Context) {
				list, err := d.OrderSvc.ListBenefits(c.Request.Context(), c.GetInt64(ctxUserIDKey))
				if err != nil {
					respondErr(c, err)
					return
				}
				respondOK(c, list)
			})

			authed.POST("/orders", func(c *gin.Context) {
				idemKey := c.GetHeader("Idempotency-Key")
				var req struct {
					PlanCode string `json:"plan_code" binding:"required"`
				}
				if err := c.ShouldBindJSON(&req); err != nil {
					respondErr(c, errcode.ErrInvalidParam.WithMessage(err.Error()))
					return
				}
				order, created, err := d.OrderSvc.CreateOrder(c.Request.Context(), c.GetInt64(ctxUserIDKey), idemKey, req.PlanCode)
				if err != nil {
					respondErr(c, err)
					return
				}
				status := http.StatusOK
				if created {
					status = http.StatusCreated
				}
				c.JSON(status, APIResponse{
					Code:    0,
					Message: "ok",
					Data: gin.H{
						"order":   order,
						"created": created,
					},
				})
			})

			authed.GET("/orders/:order_no", func(c *gin.Context) {
				order, err := d.OrderSvc.GetOrder(c.Request.Context(), c.GetInt64(ctxUserIDKey), c.GetString(ctxUserRole), c.Param("order_no"))
				if err != nil {
					respondErr(c, err)
					return
				}
				respondOK(c, order)
			})

			authed.POST("/orders/:order_no/refund", func(c *gin.Context) {
				order, err := d.OrderSvc.RefundOrder(c.Request.Context(), c.GetInt64(ctxUserIDKey), c.GetString(ctxUserRole), c.Param("order_no"))
				if err != nil {
					respondErr(c, err)
					return
				}
				respondOK(c, order)
			})

			admin := authed.Group("/admin", RequireRole(model.RoleAdmin))
			{
				admin.POST("/reconcile-expired", func(c *gin.Context) {
					n, err := d.OrderSvc.ReconcileExpiredOrders(c.Request.Context(), time.Now().UTC())
					if err != nil {
						respondErr(c, err)
						return
					}
					respondOK(c, gin.H{"reconciled": n})
				})

				admin.POST("/reconcile-batch", func(c *gin.Context) {
					autoHeal := c.Query("auto_heal") != "false"
					rep, err := d.OrderSvc.RunBatchReconciliation(c.Request.Context(), autoHeal)
					if err != nil {
						respondErr(c, err)
						return
					}
					respondOK(c, rep)
				})

				admin.GET("/audit/trial-balance/:user_id", func(c *gin.Context) {
					uid, err := strconv.ParseInt(c.Param("user_id"), 10, 64)
					if err != nil || uid <= 0 {
						respondErr(c, errcode.ErrInvalidParam.WithMessage("invalid user_id"))
						return
					}
					rep, err := d.OrderSvc.AuditTrialBalance(c.Request.Context(), uid)
					if err != nil {
						respondErr(c, err)
						return
					}
					respondOK(c, rep)
				})
			}
		}
	}

	return r
}
