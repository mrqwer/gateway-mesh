package handlers

import (
	"context"

	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/mrqwer/gateway-mesh/pkg/registry"
	"github.com/mrqwer/gateway-mesh/pkg/resilience"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	"github.com/mrqwer/gateway-mesh/proto/analytics"
	"github.com/mrqwer/gateway-mesh/proto/audit"
	"github.com/mrqwer/gateway-mesh/proto/auth"
	"github.com/mrqwer/gateway-mesh/proto/billing"
	"github.com/mrqwer/gateway-mesh/proto/cards"
	"github.com/mrqwer/gateway-mesh/proto/fx"
	"github.com/mrqwer/gateway-mesh/proto/notification"
	"github.com/mrqwer/gateway-mesh/proto/payments"
	"github.com/mrqwer/gateway-mesh/proto/recon"
	"github.com/mrqwer/gateway-mesh/proto/risk"
	"github.com/mrqwer/gateway-mesh/proto/user"
	"github.com/mrqwer/gateway-mesh/proto/wallet"
)

// ServiceClients holds one resilient gRPC client per downstream domain
// service, each discovered through Consul and wrapped with the standard
// retry/circuit-breaker/tracing stack (pkg/resilience.DiscoverAndDial).
type ServiceClients struct {
	Auth         auth.AuthServiceClient
	User         user.UserServiceClient
	Wallet       wallet.WalletServiceClient
	Billing      billing.BillingServiceClient
	Notification notification.NotificationServiceClient
	Analytics    analytics.AnalyticsServiceClient
	Risk         risk.RiskServiceClient
	Audit        audit.AuditServiceClient
	Payments     payments.PaymentsServiceClient
	Fx           fx.FxServiceClient
	Recon        recon.ReconServiceClient
	Cards        cards.CardsServiceClient

	connections []*grpc.ClientConn
	logger      *zap.Logger
}

// NewServiceClients connects to every downstream service. It blocks (with
// retry/backoff inside DiscoverAndDial) until each one is registered in
// Consul, so the gateway never serves traffic before its dependencies are
// reachable.
func NewServiceClients(ctx context.Context, consul *registry.ConsulRegistry, logger *zap.Logger) (*ServiceClients, error) {
	clients := &ServiceClients{logger: logger}

	dial := func(domain string) (*grpc.ClientConn, error) {
		conn, err := resilience.DiscoverAndDial(ctx, consul, svcconfig.ConsulServiceName(domain), logger)
		if err != nil {
			return nil, err
		}
		clients.connections = append(clients.connections, conn)
		return conn, nil
	}

	authConn, err := dial("auth")
	if err != nil {
		return nil, err
	}
	clients.Auth = auth.NewAuthServiceClient(authConn)

	userConn, err := dial("user")
	if err != nil {
		return nil, err
	}
	clients.User = user.NewUserServiceClient(userConn)

	walletConn, err := dial("wallet")
	if err != nil {
		return nil, err
	}
	clients.Wallet = wallet.NewWalletServiceClient(walletConn)

	billingConn, err := dial("billing")
	if err != nil {
		return nil, err
	}
	clients.Billing = billing.NewBillingServiceClient(billingConn)

	notificationConn, err := dial("notification")
	if err != nil {
		return nil, err
	}
	clients.Notification = notification.NewNotificationServiceClient(notificationConn)

	analyticsConn, err := dial("analytics")
	if err != nil {
		return nil, err
	}
	clients.Analytics = analytics.NewAnalyticsServiceClient(analyticsConn)

	riskConn, err := dial("risk")
	if err != nil {
		return nil, err
	}
	clients.Risk = risk.NewRiskServiceClient(riskConn)

	auditConn, err := dial("audit")
	if err != nil {
		return nil, err
	}
	clients.Audit = audit.NewAuditServiceClient(auditConn)

	paymentsConn, err := dial("payments")
	if err != nil {
		return nil, err
	}
	clients.Payments = payments.NewPaymentsServiceClient(paymentsConn)

	fxConn, err := dial("fx")
	if err != nil {
		return nil, err
	}
	clients.Fx = fx.NewFxServiceClient(fxConn)

	reconConn, err := dial("recon")
	if err != nil {
		return nil, err
	}
	clients.Recon = recon.NewReconServiceClient(reconConn)

	cardsConn, err := dial("cards")
	if err != nil {
		return nil, err
	}
	clients.Cards = cards.NewCardsServiceClient(cardsConn)

	logger.Info("connected to all downstream services")
	return clients, nil
}

func (c *ServiceClients) Close() {
	for _, conn := range c.connections {
		if conn != nil {
			if err := conn.Close(); err != nil {
				c.logger.Error("failed to close grpc connection", zap.Error(err))
			}
		}
	}
}
