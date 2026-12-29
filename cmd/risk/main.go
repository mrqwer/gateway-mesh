package main

import (
	"context"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/risk/handler"
	"github.com/mrqwer/gateway-mesh/internal/risk/repository"
	"github.com/mrqwer/gateway-mesh/internal/risk/service"
	migrations "github.com/mrqwer/gateway-mesh/migrations/risk"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
	riskpb "github.com/mrqwer/gateway-mesh/proto/risk"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "risk-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:                  svc.Config.RedisAddr,
		ContextTimeoutEnabled: true,
		DialTimeout:           200 * time.Millisecond,
	})
	defer func() { _ = rdb.Close() }()

	publisher := eventbus.NewPublisher(svc.Config.KafkaBrokers, svc.Config.KafkaEventsTopic, svc.Name)
	defer func() { _ = publisher.Close() }()
	svc.RunInBackground(outbox.NewRelay(svc.DB, publisher, svc.Logger, svc.Metrics.Registerer()).Run)

	limits, err := service.LimitsFromEnv()
	if err != nil {
		log.Fatalf("risk limits: %v", err)
	}
	svc.Logger.Info("risk limits", zap.Int64("max_single_cents", limits.MaxSingleCents),
		zap.Int64("max_ops_per_minute", limits.MaxOpsPerMinute), zap.Int64("max_daily_cents", limits.MaxDailyCents))

	repo := repository.NewRiskRepository(svc.DB)
	riskSvc := service.NewRiskService(repo, rdb, limits, svc.Logger)
	riskpb.RegisterRiskServiceServer(svc.GRPCServer, handler.NewRiskHandler(riskSvc, repo, svc.Logger))

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}
	svc.WaitForShutdown()
}
