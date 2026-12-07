package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/Kaleidoscope-code/payledger/pkg/hmacsig"
	"github.com/Kaleidoscope-code/payledger/pkg/logger"
)

type gwRecord struct {
	OrderNo     string `json:"order_no"`
	Status      string `json:"status"`
	GatewayTxID string `json:"gateway_tx_id"`
	AmountCents int64  `json:"amount_cents"`
}

func main() {
	addr := flag.String("addr", ":8089", "listen address")
	targetCallback := flag.String("callback-url", "http://127.0.0.1:8080/api/v1/callbacks/payment", "order-api callback URL")
	secret := flag.String("secret", "payledger-dev-callback-hmac-secret", "shared HMAC secret")
	flag.Parse()

	if env := os.Getenv("MOCK_CALLBACK_URL"); env != "" {
		*targetCallback = env
	}
	if env := os.Getenv("MOCK_CALLBACK_SECRET"); env != "" {
		*secret = env
	}

	log := logger.New("info", false)
	var (
		mu      sync.RWMutex
		records = make(map[string]gwRecord)
	)

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	r.GET("/query/:order_no", func(c *gin.Context) {
		orderNo := c.Param("order_no")
		mu.RLock()
		rec, ok := records[orderNo]
		mu.RUnlock()
		if !ok {
			c.JSON(http.StatusOK, gwRecord{OrderNo: orderNo, Status: "UNPAID"})
			return
		}
		c.JSON(http.StatusOK, rec)
	})

	// Batch settlement feed used by order-api /api/v1/admin/reconcile-batch.
	r.GET("/settlements", func(c *gin.Context) {
		mu.RLock()
		items := make([]gwRecord, 0, len(records))
		for _, rec := range records {
			items = append(items, rec)
		}
		mu.RUnlock()
		c.JSON(http.StatusOK, gin.H{"items": items})
	})

	r.POST("/simulate/callback", func(c *gin.Context) {
		var req struct {
			OrderNo      string `json:"order_no" binding:"required"`
			Status       string `json:"status"` // PAID | FAILED
			AmountCents  int64  `json:"amount_cents"`
			Duplicates   int    `json:"duplicates"`
			DelayMs      int    `json:"delay_ms"`
			TamperSig    bool   `json:"tamper_sig"`
			SkipCallback bool   `json:"skip_callback"` // simulates dropped webhook so batch reconciler can heal it
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if req.Status == "" {
			req.Status = "PAID"
		}
		if req.Duplicates <= 0 {
			req.Duplicates = 1
		}

		txID := "GW-" + uuid.NewString()[:12]
		mu.Lock()
		records[req.OrderNo] = gwRecord{
			OrderNo:     req.OrderNo,
			Status:      req.Status,
			GatewayTxID: txID,
			AmountCents: req.AmountCents,
		}
		mu.Unlock()

		if req.SkipCallback {
			c.JSON(http.StatusOK, gin.H{
				"order_no":      req.OrderNo,
				"gateway_tx_id": txID,
				"recorded_only": true,
			})
			return
		}

		payload, _ := json.Marshal(map[string]any{
			"order_no":      req.OrderNo,
			"gateway_tx_id": txID,
			"status":        req.Status,
			"amount_cents":  req.AmountCents,
		})

		if req.DelayMs > 0 {
			time.Sleep(time.Duration(req.DelayMs) * time.Millisecond)
		}

		client := &http.Client{Timeout: 5 * time.Second}
		results := make([]int, req.Duplicates)
		var wg sync.WaitGroup
		for i := 0; i < req.Duplicates; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				ts := time.Now().UTC().Unix()
				sig := hmacsig.Sign(*secret, ts, payload)
				if req.TamperSig {
					sig = "deadbeef"
				}
				httpReq, _ := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, *targetCallback, bytes.NewReader(payload))
				httpReq.Header.Set("Content-Type", "application/json")
				httpReq.Header.Set("X-PayGW-Timestamp", fmt.Sprintf("%d", ts))
				httpReq.Header.Set("X-PayGW-Signature", sig)
				resp, err := client.Do(httpReq)
				if err != nil {
					log.Error("callback delivery failed", "err", err)
					results[idx] = 0
					return
				}
				defer resp.Body.Close()
				results[idx] = resp.StatusCode
			}(i)
		}
		wg.Wait()

		c.JSON(http.StatusOK, gin.H{
			"order_no":      req.OrderNo,
			"gateway_tx_id": txID,
			"dispatched":    req.Duplicates,
			"http_statuses": results,
		})
	})

	srv := &http.Server{Addr: *addr, Handler: r, ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		slog.Info("mock-paygw listening", "addr", *addr, "target", *targetCallback)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("mock-paygw exited", "err", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
