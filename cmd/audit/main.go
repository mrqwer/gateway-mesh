package main

import (
	"context"
	"log"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/audit"
	migrations "github.com/mrqwer/gateway-mesh/migrations/audit"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	auditpb "github.com/mrqwer/gateway-mesh/proto/audit"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "audit-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}

	auditLog := audit.New(svc.DB, svc.Logger)
	auditpb.RegisterAuditServiceServer(svc.GRPCServer, auditLog)

	consumer := eventbus.NewConsumer(svc.Config.KafkaBrokers, svc.Config.KafkaEventsTopic, svc.Name, svc.Logger)
	svc.RunInBackground(func(ctx context.Context) {
		if err := consumer.Run(ctx, auditLog.HandleEvent); err != nil {
			svc.Logger.Error("kafka consumer stopped", zap.Error(err))
		}
		_ = consumer.Close()
	})

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}
	svc.WaitForShutdown()
}
