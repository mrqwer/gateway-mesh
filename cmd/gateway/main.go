package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/gateway"
	"github.com/mrqwer/gateway-mesh/pkg/registry"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	"github.com/mrqwer/gateway-mesh/pkg/telemetry"
)

func main() {
	ctx := context.Background()
	cfg := svcconfig.Load("gateway-service")

	logger, err := telemetry.NewLogger(cfg.ServiceName, cfg.LogLevel, cfg.Environment)
	if err != nil {
		log.Fatalf("failed to create logger: %v", err)
	}
	defer func() { _ = logger.Sync() }()

	shutdownTracer, err := telemetry.InitTracer(ctx, cfg.ServiceName, cfg.OTLPEndpoint)
	if err != nil {
		logger.Warn("tracing disabled: failed to init otel exporter", zap.Error(err))
		shutdownTracer = func(context.Context) error { return nil }
	}

	metrics := telemetry.NewMetrics(cfg.ServiceName)

	consul, err := registry.NewConsulRegistry(cfg.ConsulAddress)
	if err != nil {
		logger.Fatal("failed to create consul registry", zap.Error(err))
	}

	httpPort, _ := strconv.Atoi(cfg.HTTPPort)
	if err := consul.RegisterService("gateway-service-"+cfg.Host, "gateway-service", cfg.Host, httpPort); err != nil {
		logger.Fatal("failed to register gateway with consul", zap.Error(err))
	}
	logger.Info("gateway registered with consul")

	gw, err := gateway.NewGateway(ctx, cfg, logger, metrics, consul)
	if err != nil {
		logger.Fatal("failed to create gateway", zap.Error(err))
	}

	server := &http.Server{
		Addr:         cfg.HTTPAddr(),
		Handler:      gw.Router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		logger.Info("gateway listening", zap.String("addr", cfg.HTTPAddr()))
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("gateway server failed", zap.Error(err))
		}
	}()

	waitForShutdown(server, logger, gw, consul, shutdownTracer)
}

func waitForShutdown(server *http.Server, logger *zap.Logger, gw *gateway.Gateway, consul *registry.ConsulRegistry, shutdownTracer func(context.Context) error) {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down gateway")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Order matters for zero-downtime rollouts: leave discovery first, then
	// drain in-flight HTTP requests, and only then close the gRPC clients
	// those requests are still using.
	if err := consul.DeregisterService("gateway-service-" + gw.Config.Host); err != nil {
		logger.Warn("failed to deregister gateway from consul", zap.Error(err))
	}
	if err := server.Shutdown(ctx); err != nil {
		logger.Error("gateway server forced to shutdown", zap.Error(err))
	}
	gw.Close()
	if err := shutdownTracer(ctx); err != nil {
		logger.Warn("tracer shutdown failed", zap.Error(err))
	}

	logger.Info("gateway shutdown complete")
}
