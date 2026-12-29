package gateway

import (
	"context"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/gateway/handlers"
	"github.com/mrqwer/gateway-mesh/internal/gateway/middleware"
	"github.com/mrqwer/gateway-mesh/pkg/authtoken"
	"github.com/mrqwer/gateway-mesh/pkg/ratelimit"
	"github.com/mrqwer/gateway-mesh/pkg/registry"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	"github.com/mrqwer/gateway-mesh/pkg/telemetry"
)

type Gateway struct {
	Router  *gin.Engine
	Clients *handlers.ServiceClients
	Logger  *zap.Logger
	Config  *svcconfig.Config
	Consul  *registry.ConsulRegistry
	redis   *redis.Client
}

func NewGateway(ctx context.Context, cfg *svcconfig.Config, logger *zap.Logger, metrics *telemetry.Metrics, consul *registry.ConsulRegistry) (*Gateway, error) {
	clients, err := handlers.NewServiceClients(ctx, consul, logger)
	if err != nil {
		return nil, err
	}

	redisClient := redis.NewClient(&redis.Options{
		Addr: cfg.RedisAddr,
		// Honour the limiter's per-call context deadline; go-redis's own
		// defaults (5s dial, 3s read, 3 retries) would let a dead Redis
		// stall every request for seconds.
		ContextTimeoutEnabled: true,
		DialTimeout:           200 * time.Millisecond,
		MaxRetries:            -1,
	})
	limiter := ratelimit.NewLimiter(redisClient, cfg.RateLimitRPS, cfg.RateLimitBurst)

	router := setupRouter(clients, logger, metrics, cfg, limiter, authtoken.NewRevocations(redisClient))

	return &Gateway{
		Router:  router,
		Clients: clients,
		Logger:  logger,
		Config:  cfg,
		Consul:  consul,
		redis:   redisClient,
	}, nil
}

func (g *Gateway) Close() {
	if g.Clients != nil {
		g.Clients.Close()
	}
	if g.redis != nil {
		_ = g.redis.Close()
	}
}

func setupRouter(clients *handlers.ServiceClients, logger *zap.Logger, metrics *telemetry.Metrics, cfg *svcconfig.Config, limiter *ratelimit.Limiter, gens middleware.Generations) *gin.Engine {
	router := gin.New()
	// gin trusts X-Forwarded-For from *any* peer by default, which lets a
	// client pick its own "IP" and walk straight past the per-IP rate
	// limiter. Only the load balancer in front of us may set it.
	if err := router.SetTrustedProxies(cfg.TrustedProxies); err != nil {
		logger.Fatal("invalid TRUSTED_PROXIES", zap.Error(err))
	}

	router.Use(middleware.Recovery(logger))
	router.Use(telemetry.RequestIDMiddleware())
	router.Use(otelgin.Middleware("gateway"))
	router.Use(metrics.GinMiddleware())
	router.Use(middleware.GinLogger(logger))
	router.Use(middleware.CORS(cfg.AllowedOrigins))
	// Per user once authenticated (users behind one NAT/CGNAT no longer
	// share a bucket), per IP where there is no user yet.
	byIP := limiter.GinMiddleware(logger, ratelimit.ByIP)
	byUser := limiter.GinMiddleware(logger, ratelimit.ByKey("userID"))

	router.GET("/health", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "OK", "service": "gateway"})
	})
	router.GET("/metrics", gin.WrapH(metrics.Handler()))

	api := router.Group("/api/v1")
	{
		public := api.Group("/auth")
		public.Use(byIP)
		{
			public.POST("/register", handlers.RegisterUser(clients))
			public.POST("/login", handlers.LoginUser(clients))
			public.POST("/refresh", handlers.RefreshToken(clients))
			public.POST("/logout", handlers.Logout(clients))
		}

		protected := api.Group("/")
		protected.Use(middleware.JWTAuth(cfg.JWTSecret, gens), byUser)
		{
			protected.GET("/users/me", handlers.GetMyProfile(clients))

			wallets := protected.Group("/wallets")
			wallets.POST("", handlers.CreateWallet(clients))
			wallets.GET("/me", handlers.GetMyWallet(clients))
			wallets.GET("/:id", handlers.GetWallet(clients))
			wallets.GET("/:id/transactions", handlers.ListWalletTransactions(clients))
			wallets.POST("/:id/deposit", handlers.DepositToWallet(clients))
			wallets.POST("/:id/withdraw", handlers.WithdrawFromWallet(clients))
			wallets.POST("/:id/transfer", handlers.TransferFromWallet(clients))

			invoices := protected.Group("/billing/invoices")
			invoices.POST("", handlers.CreateInvoice(clients))
			invoices.GET("", handlers.ListMyInvoices(clients))
			invoices.GET("/:id", handlers.GetInvoice(clients))
			invoices.POST("/:id/pay", handlers.PayInvoice(clients))

			protected.GET("/notifications", handlers.ListNotifications(clients))

			reports := protected.Group("/analytics/reports")
			reports.GET("", handlers.ListReports(clients))
			reports.GET("/:id", handlers.GetReport(clients))

			protected.GET("/risk/decisions", handlers.ListMyRiskDecisions(clients))

			protected.POST("/payments/topups", handlers.CreateTopUp(clients))
			protected.GET("/payments", handlers.ListPayments(clients))
			protected.GET("/payments/:id", handlers.GetPayment(clients))
			protected.GET("/fx/rates", handlers.GetFxRates(clients))
			protected.POST("/fx/quotes", handlers.CreateFxQuote(clients))
			protected.POST("/fx/quotes/:id/execute", handlers.ExecuteFxQuote(clients))

			protected.POST("/cards", handlers.IssueCard(clients))
			protected.GET("/cards", handlers.ListCards(clients))
			protected.POST("/cards/:id/freeze", handlers.SetCardFrozen(clients, true))
			protected.POST("/cards/:id/unfreeze", handlers.SetCardFrozen(clients, false))
			protected.GET("/cards/:id/authorizations", handlers.ListCardAuthorizations(clients))

			protected.POST("/payouts", handlers.CreatePayout(clients))
			protected.GET("/payouts", handlers.ListPayouts(clients))
			protected.GET("/payouts/:id", handlers.GetPayout(clients))
		}

		admin := api.Group("/admin")
		admin.Use(byIP, handlers.AdminToken(cfg.AdminTokens))
		{
			admin.POST("/risk/blocks", handlers.BlockUser(clients))
			admin.DELETE("/risk/blocks/:user_id", handlers.UnblockUser(clients))
			admin.GET("/audit/verify", handlers.VerifyAudit(clients))
			admin.GET("/audit/events", handlers.ListAuditEvents(clients))
			admin.GET("/recon", handlers.RunRecon(clients))
		}
	}

	return router
}
