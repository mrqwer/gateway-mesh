package main

import (
	"context"
	"log"
	"strings"
	"time"

	"github.com/mrqwer/gateway-mesh/internal/cards"
	migrations "github.com/mrqwer/gateway-mesh/migrations/cards"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
	"github.com/mrqwer/gateway-mesh/pkg/resilience"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	cardspb "github.com/mrqwer/gateway-mesh/proto/cards"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "cards-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}
	secret := svc.Config.String("CARD_NETWORK_SECRET", "")
	if secret == "" {
		log.Fatal("CARD_NETWORK_SECRET is required")
	}

	walletConn, err := resilience.DiscoverAndDial(ctx, svc.Registry, svcconfig.ConsulServiceName("wallet"), svc.Logger)
	if err != nil {
		log.Fatalf("connect to wallet-service: %v", err)
	}
	defer func() { _ = walletConn.Close() }()

	cardSvc := cards.New(svc.DB, walletpb.NewWalletServiceClient(walletConn), svc.Logger)
	cardSvc.HoldTTL = time.Duration(svc.Config.Int("CARDS_HOLD_TTL_SECONDS", 7*24*3600)) * time.Second
	cardSvc.BlockedMCC = map[string]bool{}
	for _, mcc := range strings.Split(svc.Config.String("CARDS_BLOCKED_MCC", "7995"), ",") {
		if mcc = strings.TrimSpace(mcc); mcc != "" {
			cardSvc.BlockedMCC[mcc] = true
		}
	}
	cardspb.RegisterCardsServiceServer(svc.GRPCServer, cardSvc)
	svc.HTTP.Handle("/network/", cardSvc.NetworkHandler([]byte(secret)))

	publisher := eventbus.NewPublisher(svc.Config.KafkaBrokers, svc.Config.KafkaEventsTopic, svc.Name)
	defer func() { _ = publisher.Close() }()
	svc.RunInBackground(outbox.NewRelay(svc.DB, publisher, svc.Logger, svc.Metrics.Registerer()).Run)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}
	svc.WaitForShutdown()
}
