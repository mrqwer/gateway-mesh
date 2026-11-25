package main

import (
	"context"
	"log"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/analytics/handler"
	"github.com/mrqwer/gateway-mesh/internal/analytics/repository"
	"github.com/mrqwer/gateway-mesh/internal/analytics/service"
	migrations "github.com/mrqwer/gateway-mesh/migrations/analytics"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	analyticspb "github.com/mrqwer/gateway-mesh/proto/analytics"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "analytics-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}

	repo := repository.NewAnalyticsRepository(svc.DB)
	analyticsSvc := service.NewAnalyticsService(repo, svc.Logger)
	h := handler.NewAnalyticsHandler(analyticsSvc, svc.Logger)
	analyticspb.RegisterAnalyticsServiceServer(svc.GRPCServer, h)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}

	consumerCtx, stopConsumer := context.WithCancel(context.Background())
	consumer := eventbus.NewConsumer(svc.Config.KafkaBrokers, svc.Config.KafkaEventsTopic, svc.Name, svc.Logger)
	go func() {
		if err := consumer.Run(consumerCtx, analyticsSvc.HandleEvent); err != nil {
			svc.Logger.Error("kafka consumer stopped", zap.Error(err))
		}
	}()

	svc.WaitForShutdown()
	stopConsumer()
	_ = consumer.Close()
}
