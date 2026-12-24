package main

import (
	"context"
	"log"
	"time"

	"github.com/mrqwer/gateway-mesh/internal/wallet/handler"
	"github.com/mrqwer/gateway-mesh/internal/wallet/repository"
	"github.com/mrqwer/gateway-mesh/internal/wallet/service"
	migrations "github.com/mrqwer/gateway-mesh/migrations/wallet"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
	"github.com/mrqwer/gateway-mesh/pkg/resilience"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	riskpb "github.com/mrqwer/gateway-mesh/proto/risk"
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
	riskConn, err := resilience.DiscoverAndDial(ctx, svc.Registry, svcconfig.ConsulServiceName("risk"), svc.Logger)
	if err != nil {
		log.Fatalf("connect to risk-service: %v", err)
	}
	defer func() { _ = riskConn.Close() }()
	riskPolicy := service.RiskPolicy{
		Client:           riskpb.NewRiskServiceClient(riskConn),
		FailOpenMaxCents: int64(svc.Config.Int("RISK_FAIL_OPEN_MAX_CENTS", 10_000)),
	}

	walletSvc := service.NewWalletService(repo, riskPolicy, svc.Logger)
	svc.RunInBackground(walletSvc.ExpireLoop(5 * time.Second))
	svc.RunInBackground(outbox.NewRelay(svc.DB, publisher, svc.Logger, svc.Metrics.Registerer()).Run)
	h := handler.NewWalletHandler(walletSvc, svc.Logger)
	walletpb.RegisterWalletServiceServer(svc.GRPCServer, h)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}

	svc.WaitForShutdown()
}
