package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/mrqwer/gateway-mesh/internal/payments"
	migrations "github.com/mrqwer/gateway-mesh/migrations/payments"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
	"github.com/mrqwer/gateway-mesh/pkg/resilience"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	paymentspb "github.com/mrqwer/gateway-mesh/proto/payments"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "payments-service", bootstrap.Options{UsesDB: true, MigrationsFS: migrations.FS})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}
	secret := svc.Config.String("PSP_WEBHOOK_SECRET", "")
	if secret == "" {
		log.Fatal("PSP_WEBHOOK_SECRET is required")
	}

	walletConn, err := resilience.DiscoverAndDial(ctx, svc.Registry, svcconfig.ConsulServiceName("wallet"), svc.Logger)
	if err != nil {
		log.Fatalf("connect to wallet-service: %v", err)
	}
	defer func() { _ = walletConn.Close() }()

	psp := &payments.PSP{
		BaseURL:     svc.Config.String("PSP_URL", "http://psp-sim:8090"),
		CallbackURL: svc.Config.String("PSP_CALLBACK_URL", "http://payments-service:8009/webhooks/psp"),
		Secret:      []byte(secret),
		HTTP:        &http.Client{Timeout: 3 * time.Second},
	}
	paySvc := payments.New(svc.DB, walletpb.NewWalletServiceClient(walletConn), psp, svc.Logger)
	paySvc.ReconcileAfter = time.Duration(svc.Config.Int("PAYMENTS_RECONCILE_AFTER_SECONDS", 30)) * time.Second
	paymentspb.RegisterPaymentsServiceServer(svc.GRPCServer, paySvc)
	svc.HTTP.Handle("/webhooks/psp", paySvc.Webhook([]byte(secret)))

	publisher := eventbus.NewPublisher(svc.Config.KafkaBrokers, svc.Config.KafkaEventsTopic, svc.Name)
	defer func() { _ = publisher.Close() }()
	svc.RunInBackground(outbox.NewRelay(svc.DB, publisher, svc.Logger, svc.Metrics.Registerer()).Run)
	svc.RunInBackground(paySvc.Reconcile)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}
	svc.WaitForShutdown()
}
