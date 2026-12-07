package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"gorm.io/gorm"

	ledgerv1 "github.com/Kaleidoscope-code/payledger/api/gen/ledger/v1"
	"github.com/Kaleidoscope-code/payledger/internal/cache"
	"github.com/Kaleidoscope-code/payledger/internal/config"
	"github.com/Kaleidoscope-code/payledger/internal/grpcclient"
	"github.com/Kaleidoscope-code/payledger/internal/grpcserver"
	"github.com/Kaleidoscope-code/payledger/internal/handler"
	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/internal/mq"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
	"github.com/Kaleidoscope-code/payledger/internal/service"
	"github.com/Kaleidoscope-code/payledger/pkg/auth"
	"github.com/Kaleidoscope-code/payledger/pkg/errcode"
	"github.com/Kaleidoscope-code/payledger/pkg/hmacsig"
	"github.com/Kaleidoscope-code/payledger/pkg/metrics"
	"github.com/Kaleidoscope-code/payledger/pkg/snowflake"
)

const testInternalRPCToken = "test-internal-rpc-secret"

type fakeGateway struct {
	mu       sync.RWMutex
	statuses map[string]*service.GatewayStatus
	failErr  error
}

func (f *fakeGateway) QueryOrder(_ context.Context, orderNo string) (*service.GatewayStatus, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.failErr != nil {
		return nil, f.failErr
	}
	if st, ok := f.statuses[orderNo]; ok {
		return st, nil
	}
	return &service.GatewayStatus{OrderNo: orderNo, Status: "UNPAID"}, nil
}

func (f *fakeGateway) ListSettlements(_ context.Context) ([]service.GatewayStatus, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.failErr != nil {
		return nil, f.failErr
	}
	out := make([]service.GatewayStatus, 0, len(f.statuses))
	for _, st := range f.statuses {
		out = append(out, *st)
	}
	return out, nil
}

// faultInjectLedgerClient delegates to the real gRPC client while allowing tests to inject
// post-commit RPC response timeouts (e.g., Freeze succeeds on ledger-rpc, client receives timeout).
type faultInjectLedgerClient struct {
	grpcclient.LedgerClient
	timeoutAfterFreeze atomic.Bool
}

func (f *faultInjectLedgerClient) Freeze(ctx context.Context, userID int64, bizOrderNo string, amountCents int64, remark string) (*ledgerv1.LedgerOpResponse, error) {
	resp, err := f.LedgerClient.Freeze(ctx, userID, bizOrderNo, amountCents, remark)
	if err == nil && f.timeoutAfterFreeze.Swap(false) {
		return nil, errcode.ErrUpstreamTimeout.WithMessage("simulated post-commit rpc response timeout")
	}
	return resp, err
}

type testEnv struct {
	db             *gorm.DB
	orderRepo      *repo.OrderRepo
	ledgerCli      *faultInjectLedgerClient
	rawLis         *bufconn.Listener
	authSvc        *service.AuthService
	orderSvc       *service.OrderService
	outboxRelay    *service.OutboxRelay
	benefitCons    *service.BenefitConsumer
	bus            *mq.InMemoryBus
	gateway        *fakeGateway
	router         http.Handler
	callbackSecret string
	cleanup        func()
}

func setupTestEnv(t *testing.T, signupBonus int64) *testEnv {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	db, err := repo.OpenDB(config.DBConfig{Driver: "sqlite", DSN: ":memory:"})
	require.NoError(t, err)
	require.NoError(t, repo.AutoMigrate(db))

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpcserver.NewGRPCServer(repo.NewLedgerRepo(db), log, testInternalRPCToken)
	go func() { _ = grpcSrv.Serve(lis) }()

	realCli, err := grpcclient.New("passthrough:///bufnet", testInternalRPCToken, 3*time.Second, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}))
	require.NoError(t, err)
	wrappedCli := &faultInjectLedgerClient{LedgerClient: realCli}

	reg := metrics.New()
	userRepo := repo.NewUserRepo(db)
	orderRepo := repo.NewOrderRepo(db)
	benefitCons := service.NewBenefitConsumer(orderRepo, reg, log)
	bus := mq.NewInMemoryBus(128, benefitCons.SaveDeadLetter)
	gw := &fakeGateway{statuses: map[string]*service.GatewayStatus{}}
	acctCache := cache.NewAccountCache(rdb, time.Minute)
	distLock := cache.NewDistributedLock(rdb)
	limiter := cache.NewSlidingWindowLimiter(rdb, 1000, time.Minute)
	jwtMgr := auth.NewJWTManager("test-jwt-secret", time.Hour)
	idGen, err := snowflake.New(1)
	require.NoError(t, err)
	cbSecret := "test-cb-secret"

	authSvc := service.NewAuthService(userRepo, wrappedCli, jwtMgr, signupBonus)
	orderSvc := service.NewOrderService(orderRepo, wrappedCli, acctCache, distLock, gw, idGen, reg, "payledger.order.events", 15*time.Minute, log)
	outboxRelay := service.NewOutboxRelay(orderRepo, bus, distLock, reg, 50*time.Millisecond, log)

	router := handler.NewRouter(handler.RouterDeps{
		AuthSvc:        authSvc,
		OrderSvc:       orderSvc,
		JWTMgr:         jwtMgr,
		Limiter:        limiter,
		Metrics:        reg,
		RateLimitOn:    false,
		CallbackSecret: cbSecret,
		Logger:         log,
	})

	return &testEnv{
		db:             db,
		orderRepo:      orderRepo,
		ledgerCli:      wrappedCli,
		rawLis:         lis,
		authSvc:        authSvc,
		orderSvc:       orderSvc,
		outboxRelay:    outboxRelay,
		benefitCons:    benefitCons,
		bus:            bus,
		gateway:        gw,
		router:         router,
		callbackSecret: cbSecret,
		cleanup: func() {
			_ = bus.Close()
			_ = realCli.Close()
			grpcSrv.Stop()
			_ = lis.Close()
			_ = rdb.Close()
		},
	}
}

func assertBalanced(t *testing.T, env *testEnv, userID int64) {
	t.Helper()
	rep, err := env.orderSvc.AuditTrialBalance(context.Background(), userID)
	require.NoError(t, err)
	require.True(t, rep.GetBalanced(), "trial balance mismatch: %+v", rep)
}

func TestFreezeCommittedThenRPCTimeoutRecovery(t *testing.T) {
	env := setupTestEnv(t, 10000)
	defer env.cleanup()
	ctx := context.Background()

	reg, err := env.authSvc.Register(ctx, "freeze_timeout_user", "secret123")
	require.NoError(t, err)
	uid := reg.User.ID

	// Case A: Freeze commits on ledger-rpc, client receives timeout -> idempotent retry recovers CREATED -> PAYING without double-freeze.
	env.ledgerCli.timeoutAfterFreeze.Store(true)
	_, _, err = env.orderSvc.CreateOrder(ctx, uid, "idem-recover-retry", "PRO_MONTHLY")
	require.Error(t, err)

	// Verify freeze committed while order remained recoverable in CREATED (not prematurely CLOSED).
	acct, err := env.orderSvc.GetAccountSummary(ctx, uid)
	require.NoError(t, err)
	require.Equal(t, int64(7100), acct.AvailableCents)
	require.Equal(t, int64(2900), acct.FrozenCents)

	// Retry with same Idempotency-Key -> resumes cleanly to PAYING, no second freeze!
	o1, _, err := env.orderSvc.CreateOrder(ctx, uid, "idem-recover-retry", "PRO_MONTHLY")
	require.NoError(t, err)
	require.Equal(t, model.OrderStatusPaying, o1.Status)

	acct, err = env.orderSvc.GetAccountSummary(ctx, uid)
	require.NoError(t, err)
	require.Equal(t, int64(7100), acct.AvailableCents)
	require.Equal(t, int64(2900), acct.FrozenCents)
	assertBalanced(t, env, uid)

	// Case B: Freeze commits, client times out and NEVER retries -> expire reconciler inspects LedgerHold, releases 2,900 cents, closes cleanly!
	env.ledgerCli.timeoutAfterFreeze.Store(true)
	_, _, err = env.orderSvc.CreateOrder(ctx, uid, "idem-recover-expire", "PRO_MONTHLY")
	require.Error(t, err)

	// Confirm second freeze committed (now 5800 frozen across 2 orders).
	acct, err = env.orderSvc.GetAccountSummary(ctx, uid)
	require.NoError(t, err)
	require.Equal(t, int64(4200), acct.AvailableCents)
	require.Equal(t, int64(5800), acct.FrozenCents)

	// Advance clock past expire_at for ONLY the second (CREATED) order by moving order 1 expire_at into future.
	require.NoError(t, env.db.Model(&model.Order{}).Where("order_no = ?", o1.OrderNo).
		Update("expire_at", time.Now().UTC().Add(2*time.Hour)).Error)

	reconciled, err := env.orderSvc.ReconcileExpiredOrders(ctx, time.Now().UTC().Add(30*time.Minute))
	require.NoError(t, err)
	require.Equal(t, 1, reconciled)

	// Second order's 2900 frozen cents were cleanly released; first order's 2900 frozen cents remain intact!
	acct, err = env.orderSvc.GetAccountSummary(ctx, uid)
	require.NoError(t, err)
	require.Equal(t, int64(7100), acct.AvailableCents)
	require.Equal(t, int64(2900), acct.FrozenCents)
	assertBalanced(t, env, uid)
}

func TestConcurrentCaptureVsExpireCloseWithSiblingHold(t *testing.T) {
	env := setupTestEnv(t, 10000)
	defer env.cleanup()
	ctx := context.Background()

	reg, err := env.authSvc.Register(ctx, "race_user", "secret123")
	require.NoError(t, err)
	uid := reg.User.ID

	// Order A (will race capture vs close) + Order B (sibling hold on the EXACT same account).
	orderA, _, err := env.orderSvc.CreateOrder(ctx, uid, "order-a", "PRO_MONTHLY")
	require.NoError(t, err)
	orderB, _, err := env.orderSvc.CreateOrder(ctx, uid, "order-b", "PRO_MONTHLY")
	require.NoError(t, err)

	// Expire ONLY Order A; keep Order B active.
	require.NoError(t, env.db.Model(&model.Order{}).Where("order_no = ?", orderA.OrderNo).
		Update("expire_at", time.Now().UTC().Add(-time.Minute)).Error)

	// Race PaymentCallback(PAID) against ReconcileExpiredOrders(CLOSE) on Order A.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = env.orderSvc.HandlePaymentCallback(ctx, service.PaymentCallbackInput{
			OrderNo: orderA.OrderNo, GatewayTxID: "GW-RACE", Status: "PAID", AmountCents: 2900,
		})
	}()
	go func() {
		defer wg.Done()
		_, _ = env.orderSvc.ReconcileExpiredOrders(ctx, time.Now().UTC())
	}()
	wg.Wait()

	finalA, err := env.orderSvc.GetOrder(ctx, uid, model.RoleUser, orderA.OrderNo)
	require.NoError(t, err)
	holdA, err := env.ledgerCli.GetOrderHold(ctx, orderA.OrderNo)
	require.NoError(t, err)
	holdB, err := env.ledgerCli.GetOrderHold(ctx, orderB.OrderNo)
	require.NoError(t, err)
	acct, err := env.orderSvc.GetAccountSummary(ctx, uid)
	require.NoError(t, err)
	outboxes, err := env.orderRepo.ListOutboxByAggregate(ctx, orderA.OrderNo)
	require.NoError(t, err)

	// Sibling Order B must ALWAYS remain HELD with 2900 frozen untouched.
	require.Equal(t, string(model.HoldStatusHeld), holdB.GetStatus())

	switch finalA.Status {
	case model.OrderStatusPaid:
		require.Equal(t, string(model.HoldStatusCaptured), holdA.GetStatus())
		require.Equal(t, int64(4200), acct.AvailableCents)
		require.Equal(t, int64(2900), acct.FrozenCents)
		require.Len(t, outboxes, 1)
	case model.OrderStatusClosed:
		require.Equal(t, string(model.HoldStatusReleased), holdA.GetStatus())
		require.Equal(t, int64(7100), acct.AvailableCents)
		require.Equal(t, int64(2900), acct.FrozenCents)
		require.Len(t, outboxes, 0)
	default:
		t.Fatalf("unexpected final status for order A: %s", finalA.Status)
	}
	assertBalanced(t, env, uid)
}

func TestGatewayOutageDoesNotCloseAndRefundRecovery(t *testing.T) {
	env := setupTestEnv(t, 10000)
	defer env.cleanup()
	ctx := context.Background()

	reg, err := env.authSvc.Register(ctx, "gw_refund_user", "secret123")
	require.NoError(t, err)
	uid := reg.User.ID

	order, _, err := env.orderSvc.CreateOrder(ctx, uid, "gw-outage-order", "PRO_MONTHLY")
	require.NoError(t, err)

	// 1. Gateway transiently fails during expiration reconcile -> order MUST stay PAYING (not closed!).
	env.gateway.mu.Lock()
	env.gateway.failErr = errors.New("gateway 503 temporary outage")
	env.gateway.mu.Unlock()

	n, err := env.orderSvc.ReconcileExpiredOrders(ctx, time.Now().UTC().Add(30*time.Minute))
	require.NoError(t, err)
	require.Equal(t, 0, n)

	stillPaying, err := env.orderSvc.GetOrder(ctx, uid, model.RoleUser, order.OrderNo)
	require.NoError(t, err)
	require.Equal(t, model.OrderStatusPaying, stillPaying.Status)

	// 2. Gateway recovers and reports PAID -> active reconciliation captures & marks PAID.
	env.gateway.mu.Lock()
	env.gateway.failErr = nil
	env.gateway.statuses[order.OrderNo] = &service.GatewayStatus{
		OrderNo: order.OrderNo, Status: "PAID", GatewayTxID: "GW-RECOVERED", AmountCents: 2900,
	}
	env.gateway.mu.Unlock()

	n, err = env.orderSvc.ReconcileExpiredOrders(ctx, time.Now().UTC().Add(30*time.Minute))
	require.NoError(t, err)
	require.Equal(t, 1, n)

	paidOrder, err := env.orderSvc.GetOrder(ctx, uid, model.RoleUser, order.OrderNo)
	require.NoError(t, err)
	require.Equal(t, model.OrderStatusPaid, paidOrder.Status)

	// 3. Simulate refund crash: transition order to REFUNDING + commit RefundCaptured on ledger,
	//    leaving order stuck in REFUNDING -> calling RefundOrder again resumes & completes cleanly!
	require.NoError(t, env.orderRepo.TransitionStatus(ctx, paidOrder.OrderNo, model.OrderStatusPaid, model.OrderStatusRefunding, paidOrder.Version, nil, nil))
	_, err = env.ledgerCli.RefundCaptured(ctx, uid, paidOrder.OrderNo, paidOrder.AmountCents, "committed before crash")
	require.NoError(t, err)

	recovered, err := env.orderSvc.RefundOrder(ctx, uid, model.RoleUser, paidOrder.OrderNo)
	require.NoError(t, err)
	require.Equal(t, model.OrderStatusRefunded, recovered.Status)

	acct, err := env.orderSvc.GetAccountSummary(ctx, uid)
	require.NoError(t, err)
	require.Equal(t, int64(10000), acct.AvailableCents, "must not double-refund on recovery")
	require.Equal(t, int64(0), acct.FrozenCents)

	outboxes, err := env.orderRepo.ListOutboxByAggregate(ctx, paidOrder.OrderNo)
	require.NoError(t, err)
	require.Len(t, outboxes, 2, "must contain 1 order.paid and 1 order.refunded outbox event")
	assertBalanced(t, env, uid)
}

func TestAuthTighteningRPCSecurityAndIdempotencyConflict(t *testing.T) {
	env := setupTestEnv(t, 0) // default signup bonus = 0
	defer env.cleanup()
	ctx := context.Background()

	// 1. Public register attempts to inject admin role & 999999 initial_cents -> server ignores both!
	body := []byte(`{"username":"hacker","password":"password123","role":"admin","initial_cents":999999}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/register", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	env.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)

	var resp struct {
		Data struct {
			Token          string     `json:"token"`
			AvailableCents int64      `json:"available_cents"`
			User           model.User `json:"user"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Equal(t, model.RoleUser, resp.Data.User.Role, "client must not self-assign admin")
	require.Equal(t, int64(0), resp.Data.AvailableCents, "client must not mint balance")

	// Normal user calling admin endpoint receives 403 Forbidden.
	adminReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/reconcile-expired", nil)
	adminReq.Header.Set("Authorization", "Bearer "+resp.Data.Token)
	adminW := httptest.NewRecorder()
	env.router.ServeHTTP(adminW, adminReq)
	require.Equal(t, http.StatusForbidden, adminW.Code)

	// 2. Direct ledger-rpc call with missing/wrong internal token is rejected with Unauthenticated.
	badCli, err := grpcclient.New("passthrough:///bufnet", "wrong-token", 2*time.Second, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return env.rawLis.DialContext(ctx)
	}))
	require.NoError(t, err)
	defer badCli.Close()

	_, err = badCli.GetAccount(ctx, resp.Data.User.ID)
	require.Error(t, err)
	require.Equal(t, errcode.ErrUnauthorized.Code, errcode.AsAppError(err).Code)

	// 3. Idempotency-Key reused with different plan -> 409 Conflict.
	_, err = env.orderSvc.TopUp(ctx, resp.Data.User.ID, "TOPUP-1", 50000, "topup")
	require.NoError(t, err)
	_, _, err = env.orderSvc.CreateOrder(ctx, resp.Data.User.ID, "same-key", "PRO_MONTHLY")
	require.NoError(t, err)
	_, _, err = env.orderSvc.CreateOrder(ctx, resp.Data.User.ID, "same-key", "PRO_YEARLY")
	require.Error(t, err)
	require.Equal(t, errcode.ErrConflict.Code, errcode.AsAppError(err).Code)

	// Ledger TopUp reused with mismatched amount -> 409 Conflict.
	_, err = env.orderSvc.TopUp(ctx, resp.Data.User.ID, "TOPUP-1", 1000, "mismatch")
	require.Error(t, err)
	require.Equal(t, errcode.ErrConflict.Code, errcode.AsAppError(err).Code)
}

func TestConsumerInPlaceRetryAndOutOfOrderRefundBenefitRevocation(t *testing.T) {
	env := setupTestEnv(t, 10000)
	defer env.cleanup()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reg, err := env.authSvc.Register(ctx, "benefit_user", "secret123")
	require.NoError(t, err)
	uid := reg.User.ID

	// 1. Partition message #1 fails once transiently, recovers on retry -> BOTH msg #1 and msg #2 granted without skipping!
	var firstMsgAttempts atomic.Int64
	go func() {
		_ = env.bus.Run(ctx, func(c context.Context, m mq.Message) error {
			if m.Key == "ORD-FIRST" && firstMsgAttempts.Add(1) == 1 {
				return errors.New("transient DB hiccup on first message")
			}
			return env.benefitCons.HandleMessage(c, m)
		})
	}()

	pubEvent := func(evType, orderNo string) {
		p, _ := json.Marshal(service.OrderEventPayload{
			EventID: "E-" + evType + "-" + orderNo, EventType: evType, OrderNo: orderNo,
			UserID: uid, PlanCode: "PRO_MONTHLY", AmountCents: 2900, Days: 30,
		})
		require.NoError(t, env.bus.Publish(ctx, mq.Message{Topic: "payledger.order.events", Key: orderNo, Value: p}))
	}

	pubEvent(service.EventTypeOrderPaid, "ORD-FIRST")
	pubEvent(service.EventTypeOrderPaid, "ORD-SECOND")

	require.Eventually(t, func() bool {
		list, bErr := env.orderSvc.ListBenefits(ctx, uid)
		return bErr == nil && len(list) == 2
	}, 2*time.Second, 20*time.Millisecond)
	require.Equal(t, int64(2), firstMsgAttempts.Load(), "first message must be retried in-place without skipping")

	// 2. Normal refund revokes ORD-FIRST idempotently.
	pubEvent(service.EventTypeOrderRefunded, "ORD-FIRST")
	pubEvent(service.EventTypeOrderRefunded, "ORD-FIRST") // duplicate refund event

	require.Eventually(t, func() bool {
		list, _ := env.orderSvc.ListBenefits(ctx, uid)
		for _, b := range list {
			if b.OrderNo == "ORD-FIRST" && b.Status == model.BenefitStatusRevoked {
				return true
			}
		}
		return false
	}, 2*time.Second, 20*time.Millisecond)

	// 3. Out-of-order: order.refunded arrives BEFORE late order.paid -> tombstone stays REVOKED!
	pubEvent(service.EventTypeOrderRefunded, "ORD-OOO")
	pubEvent(service.EventTypeOrderPaid, "ORD-OOO")

	require.Eventually(t, func() bool {
		list, _ := env.orderSvc.ListBenefits(ctx, uid)
		for _, b := range list {
			if b.OrderNo == "ORD-OOO" {
				return b.Status == model.BenefitStatusRevoked
			}
		}
		return false
	}, 2*time.Second, 20*time.Millisecond)

	// Double-check late order.paid did not overwrite tombstone.
	time.Sleep(80 * time.Millisecond)
	list, err := env.orderSvc.ListBenefits(ctx, uid)
	require.NoError(t, err)
	for _, b := range list {
		if b.OrderNo == "ORD-OOO" {
			require.Equal(t, model.BenefitStatusRevoked, b.Status)
		}
	}
}

func TestBatchReconciliationHealsDroppedCallbackAndConcurrency(t *testing.T) {
	env := setupTestEnv(t, 10000)
	defer env.cleanup()
	ctx := context.Background()

	reg, err := env.authSvc.Register(ctx, "recon_user", "secret123")
	require.NoError(t, err)
	uid := reg.User.ID

	// Create order, simulate dropped webhook (gateway has PAID settlement, local order still PAYING).
	order, _, err := env.orderSvc.CreateOrder(ctx, uid, "dropped-cb-order", "PRO_MONTHLY")
	require.NoError(t, err)

	env.gateway.mu.Lock()
	env.gateway.statuses[order.OrderNo] = &service.GatewayStatus{
		OrderNo: order.OrderNo, Status: "PAID", GatewayTxID: "GW-DROPPED", AmountCents: 2900,
	}
	env.gateway.mu.Unlock()

	summary, err := env.orderSvc.RunBatchReconciliation(ctx, true)
	require.NoError(t, err)
	require.Equal(t, 1, summary.AutoHealed)

	healed, err := env.orderSvc.GetOrder(ctx, uid, model.RoleUser, order.OrderNo)
	require.NoError(t, err)
	require.Equal(t, model.OrderStatusPaid, healed.Status)

	// Verify 15 concurrent HMAC callbacks via router (no TCP socket needed).
	body, _ := json.Marshal(service.PaymentCallbackInput{
		OrderNo: order.OrderNo, GatewayTxID: "GW-DROPPED", Status: "PAID", AmountCents: 2900,
	})
	var wg sync.WaitGroup
	wg.Add(15)
	for i := 0; i < 15; i++ {
		go func() {
			defer wg.Done()
			ts := time.Now().UTC().Unix()
			req := httptest.NewRequest(http.MethodPost, "/api/v1/callbacks/payment", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-PayGW-Timestamp", fmt.Sprintf("%d", ts))
			req.Header.Set("X-PayGW-Signature", hmacsig.Sign(env.callbackSecret, ts, body))
			w := httptest.NewRecorder()
			env.router.ServeHTTP(w, req)
			require.Equal(t, http.StatusOK, w.Code)
		}()
	}
	wg.Wait()
	assertBalanced(t, env, uid)
}

func TestConcurrentIdempotentOrderAndOverspendAndCursorPagination(t *testing.T) {
	env := setupTestEnv(t, 6000)
	defer env.cleanup()
	ctx := context.Background()

	reg, err := env.authSvc.Register(ctx, "alice_concurrent", "secret123")
	require.NoError(t, err)
	uid := reg.User.ID

	// 40 concurrent requests sharing the exact same Idempotency-Key -> only 1 order created, frozen once.
	const dupN = 40
	orderNos := make([]string, dupN)
	var createdCount atomic.Int64
	var wg sync.WaitGroup
	wg.Add(dupN)
	for i := 0; i < dupN; i++ {
		go func(idx int) {
			defer wg.Done()
			o, created, cErr := env.orderSvc.CreateOrder(ctx, uid, "idem-same-key", "PRO_MONTHLY")
			require.NoError(t, cErr)
			orderNos[idx] = o.OrderNo
			if created {
				createdCount.Add(1)
			}
		}(i)
	}
	wg.Wait()
	require.Equal(t, int64(1), createdCount.Load())
	for i := 1; i < dupN; i++ {
		require.Equal(t, orderNos[0], orderNos[i])
	}

	// 20 concurrent DISTINCT orders with 3100 cents left -> strictly 1 succeeds, 19 rejected insufficient funds.
	var succ, fail atomic.Int64
	wg.Add(20)
	for i := 0; i < 20; i++ {
		go func(idx int) {
			defer wg.Done()
			_, _, cErr := env.orderSvc.CreateOrder(ctx, uid, fmt.Sprintf("distinct-key-%d", idx), "PRO_MONTHLY")
			if cErr == nil {
				succ.Add(1)
			} else {
				fail.Add(1)
			}
		}(i)
	}
	wg.Wait()
	require.Equal(t, int64(1), succ.Load())
	require.Equal(t, int64(19), fail.Load())
	assertBalanced(t, env, uid)

	// Cursor pagination traverses all entries without duplicates.
	seen := map[int64]bool{}
	var cursorTime, cursorID int64
	for {
		page, pErr := env.orderSvc.ListLedgerEntries(ctx, uid, cursorTime, cursorID, 2)
		require.NoError(t, pErr)
		for _, item := range page.GetItems() {
			require.False(t, seen[item.GetId()])
			seen[item.GetId()] = true
		}
		if !page.GetHasMore() {
			break
		}
		cursorTime = page.GetNextCursorCreatedAtUnixNano()
		cursorID = page.GetNextCursorId()
	}
	require.Equal(t, 3, len(seen), "INIT topup + 2 FREEZE entries")
}
