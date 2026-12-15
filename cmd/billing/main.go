package main

import (
	"context"
	"log"

	"github.com/mrqwer/gateway-mesh/internal/billing/handler"
	"github.com/mrqwer/gateway-mesh/internal/billing/repository"
	"github.com/mrqwer/gateway-mesh/internal/billing/service"
	migrations "github.com/mrqwer/gateway-mesh/migrations/billing"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
	"github.com/mrqwer/gateway-mesh/pkg/resilience"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	billingpb "github.com/mrqwer/gateway-mesh/proto/billing"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "billing-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}

	walletConn, err := resilience.DiscoverAndDial(ctx, svc.Registry, svcconfig.ConsulServiceName("wallet"), svc.Logger)
	if err != nil {
		log.Fatalf("failed to connect to wallet-service: %v", err)
	}
	defer func() { _ = walletConn.Close() }()

	publisher := eventbus.NewPublisher(svc.Config.KafkaBrokers, svc.Config.KafkaEventsTopic, svc.Name)
	defer func() { _ = publisher.Close() }()

	repo := repository.NewBillingRepository(svc.DB)
	billingSvc := service.NewBillingService(repo, walletpb.NewWalletServiceClient(walletConn), svc.Logger)
	svc.RunInBackground(outbox.NewRelay(svc.DB, publisher, svc.Logger, svc.Metrics.Registerer()).Run)
	h := handler.NewBillingHandler(billingSvc, svc.Logger)
	billingpb.RegisterBillingServiceServer(svc.GRPCServer, h)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}

	svc.WaitForShutdown()
}
