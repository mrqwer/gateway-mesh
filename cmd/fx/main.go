package main

import (
	"context"
	"log"
	"time"

	"github.com/mrqwer/gateway-mesh/internal/fx"
	migrations "github.com/mrqwer/gateway-mesh/migrations/fx"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/resilience"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	fxpb "github.com/mrqwer/gateway-mesh/proto/fx"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "fx-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}
	rates, err := fx.ParseRates(svc.Config.String("FX_RATES", "EUR=0.92,GBP=0.79,KZT=470,RUB=92,JPY=157,KWD=0.307"), int64(svc.Config.Int("FX_SPREAD_BPS", 50)))
	if err != nil {
		log.Fatalf("fx rates: %v", err)
	}

	walletConn, err := resilience.DiscoverAndDial(ctx, svc.Registry, svcconfig.ConsulServiceName("wallet"), svc.Logger)
	if err != nil {
		log.Fatalf("connect to wallet-service: %v", err)
	}
	defer func() { _ = walletConn.Close() }()

	ttl := time.Duration(svc.Config.Int("FX_QUOTE_TTL_SECONDS", 30)) * time.Second
	fxpb.RegisterFxServiceServer(svc.GRPCServer, fx.New(svc.DB, walletpb.NewWalletServiceClient(walletConn), rates, ttl, svc.Logger))

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}
	svc.WaitForShutdown()
}
