package main

import (
	"context"
	"log"

	"github.com/mrqwer/gateway-mesh/internal/wallet/handler"
	"github.com/mrqwer/gateway-mesh/internal/wallet/repository"
	"github.com/mrqwer/gateway-mesh/internal/wallet/service"
	migrations "github.com/mrqwer/gateway-mesh/migrations/wallet"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "wallet-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}

	publisher := eventbus.NewPublisher(svc.Config.KafkaBrokers, svc.Config.KafkaEventsTopic, svc.Name)
	defer func() { _ = publisher.Close() }()

	repo := repository.NewWalletRepository(svc.DB)
	walletSvc := service.NewWalletService(repo, publisher, svc.Logger)
	h := handler.NewWalletHandler(walletSvc, svc.Logger)
	walletpb.RegisterWalletServiceServer(svc.GRPCServer, h)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}

	svc.WaitForShutdown()
}
