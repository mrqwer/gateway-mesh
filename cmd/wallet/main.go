package main

import (
	"context"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/wallet/handler"
	"github.com/mrqwer/gateway-mesh/internal/wallet/repository"
	"github.com/mrqwer/gateway-mesh/internal/wallet/service"
	"github.com/mrqwer/gateway-mesh/internal/wallet/shard"
	migrations "github.com/mrqwer/gateway-mesh/migrations/wallet"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/db"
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

	shards := []*repository.WalletRepository{repository.NewWalletRepository(svc.DB)}
	pools := []*pgxpool.Pool{svc.DB}
	for _, p := range extraShards(ctx, svc) {
		shards = append(shards, repository.NewWalletRepository(p))
		pools = append(pools, p)
	}
	riskConn, err := resilience.DiscoverAndDial(ctx, svc.Registry, svcconfig.ConsulServiceName("risk"), svc.Logger)
	if err != nil {
		log.Fatalf("connect to risk-service: %v", err)
	}
	defer func() { _ = riskConn.Close() }()
	riskPolicy := service.RiskPolicy{
		Client:           riskpb.NewRiskServiceClient(riskConn),
		FailOpenMaxCents: int64(svc.Config.Int("RISK_FAIL_OPEN_MAX_CENTS", 10_000)),
	}

	shardMap := shard.Even(len(shards))
	if spec := svc.Config.String("WALLET_SHARD_MAP", ""); spec != "" {
		if shardMap, err = shard.ParseMap(spec, len(shards)); err != nil {
			log.Fatalf("WALLET_SHARD_MAP: %v", err)
		}
	}
	svc.Logger.Info("wallet shard map", zap.String("map", shardMap.String()))
	walletSvc := service.NewWalletService(shards, shardMap, riskPolicy, svc.Logger)
	svc.RunInBackground(walletSvc.ExpireLoop(5 * time.Second))
	svc.RunInBackground(walletSvc.DeliverLoop(time.Second))
	for i, p := range pools {
		reg := prometheus.WrapRegistererWith(prometheus.Labels{"shard": strconv.Itoa(i)}, svc.Metrics.Registerer())
		svc.RunInBackground(outbox.NewRelay(p, publisher, svc.Logger.With(zap.Int("shard", i)), reg).Run)
	}
	h := handler.NewWalletHandler(walletSvc, svc.Logger)
	walletpb.RegisterWalletServiceServer(svc.GRPCServer, h)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}

	svc.WaitForShutdown()
}

// extraShards connects and migrates wallet shards 1..N-1. WALLET_SHARD_URLS
// lists them (comma-separated), WALLET_SHARD_MIGRATE_URLS their direct,
// non-pooled URLs in the same order. Shard 0 is DATABASE_URL.
// The list only grows. WALLET_SHARD_MAP says which logical ranges each
// database holds (default: equal ranges); change it only together with
// moving those ranges' data, or existing wallets are routed to a
// database that does not have them.
func extraShards(ctx context.Context, svc *bootstrap.Service) []*pgxpool.Pool {
	urls := split(svc.Config.String("WALLET_SHARD_URLS", ""))
	migrate := split(svc.Config.String("WALLET_SHARD_MIGRATE_URLS", ""))
	if len(migrate) == 0 {
		migrate = urls
	}
	if len(migrate) != len(urls) {
		log.Fatalf("WALLET_SHARD_MIGRATE_URLS has %d entries, WALLET_SHARD_URLS %d", len(migrate), len(urls))
	}
	var pools []*pgxpool.Pool
	for i, u := range urls {
		if err := db.EnsureDatabase(ctx, migrate[i]); err != nil {
			svc.Logger.Warn("could not ensure shard database exists", zap.Int("shard", i+1), zap.Error(err))
		}
		if err := db.Migrate(migrate[i], migrations.FS); err != nil {
			log.Fatalf("migrate wallet shard %d: %v", i+1, err)
		}
		p, err := db.Connect(ctx, u, svc.Config.DBMaxConns)
		if err != nil {
			log.Fatalf("connect wallet shard %d: %v", i+1, err)
		}
		svc.OnShutdown(p.Close)
		pools = append(pools, p)
	}
	return pools
}

func split(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}
