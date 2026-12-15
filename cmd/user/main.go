package main

import (
	"context"
	"errors"
	"log"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/user/handler"
	"github.com/mrqwer/gateway-mesh/internal/user/repository"
	"github.com/mrqwer/gateway-mesh/internal/user/service"
	migrations "github.com/mrqwer/gateway-mesh/migrations/user"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
	userpb "github.com/mrqwer/gateway-mesh/proto/user"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "user-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}

	publisher := eventbus.NewPublisher(svc.Config.KafkaBrokers, svc.Config.KafkaEventsTopic, svc.Name)
	defer func() { _ = publisher.Close() }()

	repo := repository.NewUserRepository(svc.DB)
	userSvc := service.NewUserService(repo, svc.Logger)
	svc.RunInBackground(outbox.NewRelay(svc.DB, publisher, svc.Logger, svc.Metrics.Registerer()).Run)
	h := handler.NewUserHandler(userSvc, svc.Logger)
	userpb.RegisterUserServiceServer(svc.GRPCServer, h)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}

	seedDemoUser(ctx, userSvc, svc.Logger)

	svc.WaitForShutdown()
}

// seedDemoUser gives a fresh stack a login that works out of the box for
// manual testing / the e2e smoke script, without requiring a seed script.
func seedDemoUser(ctx context.Context, userSvc *service.UserService, logger *zap.Logger) {
	_, err := userSvc.CreateUser(ctx, "Demo User", "demo@example.com", "password123")
	if err != nil && !errors.Is(err, repository.ErrEmailTaken) {
		logger.Warn("failed to seed demo user", zap.Error(err))
		return
	}
	logger.Info("demo user ready", zap.String("email", "demo@example.com"))
}
