package main

import (
	"context"
	"log"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/notification/handler"
	"github.com/mrqwer/gateway-mesh/internal/notification/repository"
	"github.com/mrqwer/gateway-mesh/internal/notification/service"
	migrations "github.com/mrqwer/gateway-mesh/migrations/notification"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	notificationpb "github.com/mrqwer/gateway-mesh/proto/notification"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "notification-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}

	repo := repository.NewNotificationRepository(svc.DB)
	notifSvc := service.NewNotificationService(repo, svc.Logger)
	h := handler.NewNotificationHandler(notifSvc, svc.Logger)
	notificationpb.RegisterNotificationServiceServer(svc.GRPCServer, h)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}

	// Consumer group id = service name, so this and analytics-service each
	// get their own full copy of the event stream (Kafka fan-out).
	consumerCtx, stopConsumer := context.WithCancel(context.Background())
	consumer := eventbus.NewConsumer(svc.Config.KafkaBrokers, svc.Config.KafkaEventsTopic, svc.Name, svc.Logger)
	go func() {
		if err := consumer.Run(consumerCtx, notifSvc.HandleEvent); err != nil {
			svc.Logger.Error("kafka consumer stopped", zap.Error(err))
		}
	}()

	svc.WaitForShutdown()
	stopConsumer()
	_ = consumer.Close()
}
