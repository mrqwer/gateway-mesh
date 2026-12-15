// Package bootstrap is the shared boot sequence for every backend service
// (auth, user, wallet, billing, notification, analytics): load config, set
// up logging/metrics/tracing, optionally connect+migrate Postgres, start a
// gRPC server with the standard interceptor chain, register with Consul,
// serve /health and /metrics over HTTP, and shut down cleanly on SIGTERM.
// Extracting this once avoids five copies of nearly-identical main.go
// wiring drifting out of sync with each other.
package bootstrap

import (
	"context"
	"embed"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/pkg/db"
	"github.com/mrqwer/gateway-mesh/pkg/registry"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	"github.com/mrqwer/gateway-mesh/pkg/telemetry"
)

type Options struct {
	// UsesDB connects and self-migrates Postgres before Start returns.
	UsesDB       bool
	MigrationsFS embed.FS
}

type Service struct {
	Name     string
	Config   *svcconfig.Config
	Logger   *zap.Logger
	Metrics  *telemetry.Metrics
	DB       *pgxpool.Pool
	Registry *registry.ConsulRegistry

	GRPCServer *grpc.Server
	// HTTP serves /health and /metrics; services may add routes (webhooks)
	// before Start.
	HTTP *http.ServeMux

	grpcListener   net.Listener
	healthServer   *http.Server
	serviceID      string
	shutdownTracer func(context.Context) error
	shutdownHooks  []func()
}

// OnShutdown runs f after in-flight RPCs drain and before the DB pool
// closes - the slot for stopping background workers that still use the DB.
func (s *Service) OnShutdown(f func()) { s.shutdownHooks = append(s.shutdownHooks, f) }

// RunInBackground runs worker until shutdown, then waits for it to return
// before the DB pool is closed underneath it.
func (s *Service) RunInBackground(worker func(ctx context.Context)) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); worker(ctx) }()
	s.OnShutdown(func() { cancel(); <-done })
}

func New(ctx context.Context, serviceName string, opts Options) (*Service, error) {
	cfg := svcconfig.Load(serviceName)

	logger, err := telemetry.NewLogger(serviceName, cfg.LogLevel, cfg.Environment)
	if err != nil {
		return nil, err
	}

	shutdownTracer, err := telemetry.InitTracer(ctx, serviceName, cfg.OTLPEndpoint)
	if err != nil {
		logger.Warn("tracing disabled: failed to init otel exporter", zap.Error(err))
		shutdownTracer = func(context.Context) error { return nil }
	}

	metrics := telemetry.NewMetrics(serviceName)

	consul, err := registry.NewConsulRegistry(cfg.ConsulAddress)
	if err != nil {
		return nil, err
	}

	svc := &Service{
		Name:           serviceName,
		Config:         cfg,
		Logger:         logger,
		Metrics:        metrics,
		Registry:       consul,
		shutdownTracer: shutdownTracer,
	}

	if opts.UsesDB {
		if err := db.EnsureDatabase(ctx, cfg.MigrateDatabaseURL); err != nil {
			logger.Warn("could not ensure database exists, assuming it is provisioned", zap.Error(err))
		}
		pool, err := db.Connect(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
		if err != nil {
			return nil, err
		}
		if err := db.Migrate(cfg.MigrateDatabaseURL, opts.MigrationsFS); err != nil {
			pool.Close()
			return nil, err
		}
		svc.DB = pool
		logger.Info("database connected and migrated")
	}

	svc.GRPCServer = grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(
			recoveryInterceptor(logger),
			metrics.UnaryServerInterceptor(),
		),
		// Must agree with the client keepalive in pkg/resilience
		// (PermitWithoutStream, Time: 10s). Without an explicit
		// enforcement policy here, grpc-go's server default (no idle pings
		// more often than every 5 minutes) treats every client's 10s
		// keepalive ping as abuse and GOAWAYs the connection with
		// ENHANCE_YOUR_CALM/too_many_pings - which silently breaks any
		// client that had gone quiet for a while (e.g. a client only
		// called occasionally, like the gateway's analytics-service link).
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
	)

	svc.HTTP = http.NewServeMux()
	return svc, nil
}

// Start binds the gRPC listener, registers the service with Consul, and
// begins serving gRPC + a /health + /metrics HTTP endpoint. It returns once
// both listeners are up; call WaitForShutdown to block until SIGTERM/SIGINT.
func (s *Service) Start() error {
	lis, err := net.Listen("tcp", s.Config.GRPCAddr())
	if err != nil {
		return err
	}
	s.grpcListener = lis

	s.serviceID = s.Name + "-" + s.Config.Host // unique per replica, see registry.RegisterService
	if err := s.Registry.RegisterService(s.serviceID, s.Name, s.Config.Host, mustInt(s.Config.GRPCPort)); err != nil {
		return err
	}
	s.Logger.Info("registered with consul", zap.String("service", s.Name), zap.String("id", s.serviceID))

	mux := s.HTTP
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"OK","service":"` + s.Name + `"}`))
	})
	mux.Handle("/metrics", s.Metrics.Handler())
	s.healthServer = &http.Server{Addr: s.Config.HTTPAddr(), Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		s.Logger.Info("grpc server starting", zap.String("addr", s.Config.GRPCAddr()))
		if err := s.GRPCServer.Serve(lis); err != nil {
			s.Logger.Error("grpc server stopped", zap.Error(err))
		}
	}()

	go func() {
		s.Logger.Info("health/metrics server starting", zap.String("addr", s.Config.HTTPAddr()))
		if err := s.healthServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.Logger.Error("health server stopped", zap.Error(err))
		}
	}()

	return nil
}

// WaitForShutdown blocks until SIGINT/SIGTERM, then drains connections and
// tears everything down in the safe order: stop accepting new gRPC work,
// deregister from Consul (so the gateway stops routing to us), close the
// DB pool, flush traces.
func (s *Service) WaitForShutdown() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch

	s.Logger.Info("shutting down", zap.String("service", s.Name))

	if err := s.Registry.DeregisterService(s.serviceID); err != nil {
		s.Logger.Warn("consul deregister failed", zap.Error(err))
	}

	s.GRPCServer.GracefulStop()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.healthServer.Shutdown(ctx); err != nil {
		s.Logger.Warn("health server shutdown failed", zap.Error(err))
	}

	for _, hook := range s.shutdownHooks {
		hook()
	}

	if s.DB != nil {
		s.DB.Close()
	}

	if err := s.shutdownTracer(ctx); err != nil {
		s.Logger.Warn("tracer shutdown failed", zap.Error(err))
	}

	s.Logger.Info("shutdown complete", zap.String("service", s.Name))
}

var grpcInternalError = status.Error(codes.Internal, "internal error")

func mustInt(v string) int {
	n, _ := strconv.Atoi(v)
	return n
}

// recoveryInterceptor converts a handler panic into a codes.Internal error
// instead of crashing the process - one malformed request must not take
// down every other in-flight request on the same server.
func recoveryInterceptor(logger *zap.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("panic in grpc handler", zap.String("method", info.FullMethod), zap.Any("panic", r))
				err = grpcInternalError
			}
		}()
		return handler(ctx, req)
	}
}
