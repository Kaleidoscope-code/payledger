package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Kaleidoscope-code/payledger/internal/cache"
	"github.com/Kaleidoscope-code/payledger/internal/config"
	"github.com/Kaleidoscope-code/payledger/internal/grpcclient"
	"github.com/Kaleidoscope-code/payledger/internal/handler"
	"github.com/Kaleidoscope-code/payledger/internal/mq"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
	"github.com/Kaleidoscope-code/payledger/internal/service"
	"github.com/Kaleidoscope-code/payledger/pkg/auth"
	"github.com/Kaleidoscope-code/payledger/pkg/logger"
	"github.com/Kaleidoscope-code/payledger/pkg/metrics"
	"github.com/Kaleidoscope-code/payledger/pkg/snowflake"
)

func main() {
	cfgPath := flag.String("config", "", "path to optional yaml config file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		panic("load config: " + err.Error())
	}
	log := logger.New(cfg.App.LogLevel, cfg.App.LogJSON)

	db, err := repo.OpenDB(cfg.DB)
	if err != nil {
		log.Error("failed to open db", "err", err)
		os.Exit(1)
	}
	if err := repo.AutoMigrateOrder(db); err != nil {
		log.Error("failed to migrate db", "err", err)
		os.Exit(1)
	}

	var rdb *redis.Client
	if cfg.Redis.Addr != "" {
		rdb = redis.NewClient(&redis.Options{
			Addr:     cfg.Redis.Addr,
			Password: cfg.Redis.Password,
			DB:       cfg.Redis.DB,
		})
		pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := rdb.Ping(pingCtx).Err(); err != nil {
			log.Warn("redis unreachable at startup, continuing without redis cache/lock", "addr", cfg.Redis.Addr, "err", err)
			_ = rdb.Close()
			rdb = nil
		}
		cancel()
	}

	ledgerCli, err := grpcclient.New(cfg.GRPC.TargetAddr, cfg.GRPC.InternalToken, cfg.GRPC.DefaultTimeout)
	if err != nil {
		log.Error("failed to dial ledger-rpc", "target", cfg.GRPC.TargetAddr, "err", err)
		os.Exit(1)
	}
	defer ledgerCli.Close()

	idGen, err := snowflake.New(cfg.App.NodeID)
	if err != nil {
		log.Error("failed to init snowflake generator", "err", err)
		os.Exit(1)
	}

	reg := metrics.New()
	userRepo := repo.NewUserRepo(db)
	orderRepo := repo.NewOrderRepo(db)
	benefitConsumer := service.NewBenefitConsumer(orderRepo, reg, log)

	var (
		publisher mq.Publisher
		consumer  mq.Consumer
	)
	if cfg.Kafka.Enabled {
		publisher = mq.NewKafkaPublisher(cfg.Kafka.Brokers)
		consumer = mq.NewKafkaConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID, log, benefitConsumer.SaveDeadLetter)
	} else {
		bus := mq.NewInMemoryBus(256, benefitConsumer.SaveDeadLetter)
		publisher = bus
		consumer = bus
	}
	defer publisher.Close()
	defer consumer.Close()

	acctCache := cache.NewAccountCache(rdb, cfg.Redis.CacheTTL)
	distLock := cache.NewDistributedLock(rdb)
	limiter := cache.NewSlidingWindowLimiter(rdb, cfg.RateLimit.Requests, cfg.RateLimit.Window)
	jwtMgr := auth.NewJWTManager(cfg.Auth.JWTSecret, cfg.Auth.JWTTTL)
	gwClient := service.NewHTTPPaymentGateway(cfg.Gateway.BaseURL, cfg.Gateway.Timeout)

	authSvc := service.NewAuthService(userRepo, ledgerCli, jwtMgr, cfg.Auth.SignupBonusCents)
	if cfg.Auth.AdminUsername != "" && cfg.Auth.AdminPassword != "" {
		seedCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if _, err := authSvc.EnsureAdminUser(seedCtx, cfg.Auth.AdminUsername, cfg.Auth.AdminPassword); err != nil {
			log.Warn("admin bootstrap skipped", "err", err)
		}
		cancel()
	}

	orderSvc := service.NewOrderService(orderRepo, ledgerCli, acctCache, distLock, gwClient, idGen, reg, cfg.Kafka.Topic, cfg.App.OrderTTL, log)
	outboxRelay := service.NewOutboxRelay(orderRepo, publisher, distLock, reg, cfg.App.OutboxPollInterval, log)

	router := handler.NewRouter(handler.RouterDeps{
		AuthSvc:        authSvc,
		OrderSvc:       orderSvc,
		JWTMgr:         jwtMgr,
		Limiter:        limiter,
		Metrics:        reg,
		RateLimitOn:    cfg.RateLimit.Enabled,
		CallbackSecret: cfg.Auth.CallbackSecret,
		EnablePprof:    cfg.App.EnablePprof,
		Logger:         log,
	})

	httpSrv := &http.Server{
		Addr:              cfg.App.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		outboxRelay.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		orderSvc.RunExpireScanner(ctx, cfg.App.ExpireScanInterval)
	}()
	go func() {
		defer wg.Done()
		_ = consumer.Run(ctx, benefitConsumer.HandleMessage)
	}()

	go func() {
		log.Info("order-api listening", "addr", cfg.App.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server failed", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("order-api shutting down gracefully")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.App.ShutdownGracePeriod)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Error("http shutdown error", "err", err)
	}
	wg.Wait()
	if rdb != nil {
		_ = rdb.Close()
	}
	log.Info("order-api stopped cleanly")
}
