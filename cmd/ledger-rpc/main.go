package main

import (
	"context"
	"flag"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Kaleidoscope-code/payledger/internal/config"
	"github.com/Kaleidoscope-code/payledger/internal/grpcserver"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
	"github.com/Kaleidoscope-code/payledger/pkg/logger"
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
	if err := repo.AutoMigrateLedger(db); err != nil {
		log.Error("failed to migrate db", "err", err)
		os.Exit(1)
	}

	lis, err := net.Listen("tcp", cfg.GRPC.ListenAddr)
	if err != nil {
		log.Error("failed to listen grpc", "addr", cfg.GRPC.ListenAddr, "err", err)
		os.Exit(1)
	}

	srv := grpcserver.NewGRPCServer(repo.NewLedgerRepo(db), log, cfg.GRPC.InternalToken)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Info("ledger-rpc listening (service token auth enabled)", "addr", cfg.GRPC.ListenAddr)
		if err := srv.Serve(lis); err != nil {
			log.Error("grpc serve exited", "err", err)
		}
	}()

	<-ctx.Done()
	log.Info("ledger-rpc shutting down gracefully")
	srv.GracefulStop()
	log.Info("ledger-rpc stopped")
}
