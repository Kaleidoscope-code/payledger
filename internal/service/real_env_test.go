package service_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/Kaleidoscope-code/payledger/internal/cache"
	"github.com/Kaleidoscope-code/payledger/internal/config"
	"github.com/Kaleidoscope-code/payledger/internal/grpcclient"
	"github.com/Kaleidoscope-code/payledger/internal/grpcserver"
	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/internal/mq"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
	"github.com/Kaleidoscope-code/payledger/internal/service"
	"github.com/Kaleidoscope-code/payledger/pkg/auth"
	"github.com/Kaleidoscope-code/payledger/pkg/metrics"
	"github.com/Kaleidoscope-code/payledger/pkg/snowflake"

	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"fmt"
)

// TestRealMySQLAndRedisFullFlow runs against real MySQL 8.4 InnoDB + real Redis (+ optional real Kafka)
// whenever PAYLEDGER_TEST_MYSQL_DSN and PAYLEDGER_TEST_REDIS_ADDR are provided in the environment.
func TestRealMySQLAndRedisFullFlow(t *testing.T) {
	mysqlDSN := os.Getenv("PAYLEDGER_TEST_MYSQL_DSN")
	redisAddr := os.Getenv("PAYLEDGER_TEST_REDIS_ADDR")
	if mysqlDSN == "" || redisAddr == "" {
		t.Skip("set PAYLEDGER_TEST_MYSQL_DSN and PAYLEDGER_TEST_REDIS_ADDR to run against real MySQL + Redis")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	db, err := repo.OpenDB(config.DBConfig{
		Driver: "mysql", DSN: mysqlDSN, MaxOpenConns: 30, MaxIdleConns: 10, ConnMaxLifetime: 5 * time.Minute,
	})
	require.NoError(t, err)
	require.NoError(t, repo.AutoMigrate(db))

	// Clean test tables before running real InnoDB concurrency checks.
	for _, tbl := range []string{
		"user_benefits", "outbox_events", "ledger_entries", "ledger_holds",
		"orders", "accounts", "users", "failed_consumer_events", "reconciliation_discrepancies",
	} {
		require.NoError(t, db.Exec("DELETE FROM " + tbl).Error)
	}

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr, DB: 14})
	defer rdb.Close()
	require.NoError(t, rdb.FlushDB(ctx).Err())

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpcserver.NewGRPCServer(repo.NewLedgerRepo(db), log, testInternalRPCToken)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	realCli, err := grpcclient.New("passthrough:///bufnet", testInternalRPCToken, 5*time.Second, grpc.WithContextDialer(func(c context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(c)
	}))
	require.NoError(t, err)
	defer realCli.Close()

	reg := metrics.New()
	orderRepo := repo.NewOrderRepo(db)
	benefitCons := service.NewBenefitConsumer(orderRepo, reg, log)

	var (
		pub mq.Publisher
		con mq.Consumer
	)
	kafkaBrokers := os.Getenv("PAYLEDGER_TEST_KAFKA_BROKERS")
	nowNano := time.Now().UnixNano()
	topic := fmt.Sprintf("payledger.realtest.%d", nowNano)
	if kafkaBrokers != "" {
		brokers := strings.Split(kafkaBrokers, ",")
		pub = mq.NewKafkaPublisher(brokers)
		con = mq.NewKafkaConsumer(brokers, topic, fmt.Sprintf("payledger-realtest-grp-%d", nowNano), log, benefitCons.SaveDeadLetter)
	} else {
		bus := mq.NewInMemoryBus(128, benefitCons.SaveDeadLetter)
		pub, con = bus, bus
	}
	defer pub.Close()
	defer con.Close()
	go func() { _ = con.Run(ctx, benefitCons.HandleMessage) }()

	acctCache := cache.NewAccountCache(rdb, time.Minute)
	distLock := cache.NewDistributedLock(rdb)
	limiter := cache.NewSlidingWindowLimiter(rdb, 3, time.Second)
	idGen, err := snowflake.New(2)
	require.NoError(t, err)

	gw := &fakeGateway{statuses: map[string]*service.GatewayStatus{}}
	authSvc := service.NewAuthService(repo.NewUserRepo(db), realCli, auth.NewJWTManager("real-sec", time.Hour), 10000)
	orderSvc := service.NewOrderService(orderRepo, realCli, acctCache, distLock, gw, idGen, reg, topic, 15*time.Minute, log)
	outboxRelay := service.NewOutboxRelay(orderRepo, pub, distLock, reg, 50*time.Millisecond, log)

	// 1. Real Redis Lua sliding-window limiter & distributed lock.
	for i := 0; i < 3; i++ {
		ok, _, lErr := limiter.Allow(ctx, "real-redis-key")
		require.NoError(t, lErr)
		require.True(t, ok)
	}
	ok, _, lErr := limiter.Allow(ctx, "real-redis-key")
	require.NoError(t, lErr)
	require.False(t, ok)

	unlock, acquired := distLock.TryLock(ctx, "real-lock-test", 2*time.Second)
	require.True(t, acquired)
	_, acquired2 := distLock.TryLock(ctx, "real-lock-test", 2*time.Second)
	require.False(t, acquired2)
	unlock()

	// 2. Real MySQL 8.4 InnoDB 30-goroutine concurrent overspend + sibling hold capture/close race!
	userReg, err := authSvc.Register(ctx, "mysql_real_user", "secret123")
	require.NoError(t, err)
	uid := userReg.User.ID

	// 10,000 cents available; 2900 per order -> strictly 3 orders can succeed under real MySQL InnoDB concurrency!
	var succ, fail atomic.Int64
	var succeededOrders sync.Map
	var wg sync.WaitGroup
	wg.Add(30)
	for i := 0; i < 30; i++ {
		go func(idx int) {
			defer wg.Done()
			o, _, cErr := orderSvc.CreateOrder(ctx, uid, fmt.Sprintf("real-mysql-idem-%d", idx), "PRO_MONTHLY")
			if cErr == nil {
				succ.Add(1)
				succeededOrders.Store(o.OrderNo, o)
			} else {
				fail.Add(1)
			}
		}(i)
	}
	wg.Wait()
	require.Equal(t, int64(3), succ.Load(), "strictly 3 orders (8700 cents) must succeed out of 10000 cents on real InnoDB")
	require.Equal(t, int64(27), fail.Load())

	// Pick Order 1 for concurrent Capture vs Expire Close while Orders 2 & 3 stay HELD on the same MySQL account.
	var orderNos []string
	succeededOrders.Range(func(k, _ any) bool {
		orderNos = append(orderNos, k.(string))
		return true
	})
	require.Len(t, orderNos, 3)

	require.NoError(t, db.Model(&model.Order{}).Where("order_no = ?", orderNos[0]).
		Update("expire_at", time.Now().UTC().Add(-time.Minute)).Error)

	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = orderSvc.HandlePaymentCallback(ctx, service.PaymentCallbackInput{
			OrderNo: orderNos[0], GatewayTxID: "GW-MYSQL-1", Status: "PAID", AmountCents: 2900,
		})
	}()
	go func() {
		defer wg.Done()
		_, _ = orderSvc.ReconcileExpiredOrders(ctx, time.Now().UTC())
	}()
	wg.Wait()

	// Verify sibling holds #2 & #3 remained untouched HELD and MySQL Trial Balance is 100% conserved!
	h2, err := realCli.GetOrderHold(ctx, orderNos[1])
	require.NoError(t, err)
	require.Equal(t, string(model.HoldStatusHeld), h2.GetStatus())
	h3, err := realCli.GetOrderHold(ctx, orderNos[2])
	require.NoError(t, err)
	require.Equal(t, string(model.HoldStatusHeld), h3.GetStatus())

	// Pay order #2 cleanly -> flush Outbox -> Kafka/Bus -> benefit granted -> refund -> benefit revoked!
	_, err = orderSvc.HandlePaymentCallback(ctx, service.PaymentCallbackInput{
		OrderNo: orderNos[1], GatewayTxID: "GW-MYSQL-2", Status: "PAID", AmountCents: 2900,
	})
	require.NoError(t, err)
	flushed, err := outboxRelay.FlushOnce(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, flushed, 1)

	require.Eventually(t, func() bool {
		list, bErr := orderSvc.ListBenefits(ctx, uid)
		if bErr != nil {
			return false
		}
		for _, b := range list {
			if b.OrderNo == orderNos[1] && b.Status == model.BenefitStatusActive {
				return true
			}
		}
		return false
	}, 10*time.Second, 50*time.Millisecond)

	_, err = orderSvc.RefundOrder(ctx, uid, model.RoleUser, orderNos[1])
	require.NoError(t, err)
	_, err = outboxRelay.FlushOnce(ctx)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		list, bErr := orderSvc.ListBenefits(ctx, uid)
		if bErr != nil {
			return false
		}
		for _, b := range list {
			if b.OrderNo == orderNos[1] && b.Status == model.BenefitStatusRevoked {
				return true
			}
		}
		return false
	}, 10*time.Second, 50*time.Millisecond)

	rep, err := orderSvc.AuditTrialBalance(ctx, uid)
	require.NoError(t, err)
	require.True(t, rep.GetBalanced(), "real MySQL 8.4 trial balance must be strictly balanced: %+v", rep)
}
