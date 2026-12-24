package main

import (
	"context"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mrqwer/gateway-mesh/internal/recon"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/db"
	reconpb "github.com/mrqwer/gateway-mesh/proto/recon"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "recon-service", bootstrap.Options{})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}
	var pools []*pgxpool.Pool
	connect := func(env string) *pgxpool.Pool {
		url := svc.Config.String(env, "")
		if url == "" {
			log.Fatalf("%s is required", env)
		}
		pool, err := db.Connect(ctx, url, 2)
		if err != nil {
			log.Fatalf("%s: %v", env, err)
		}
		pools = append(pools, pool)
		return pool
	}
	src := recon.Sources{
		Wallets:  []*pgxpool.Pool{connect("WALLET_DATABASE_URL")},
		Payments: connect("PAYMENTS_DATABASE_URL"),
		Fx:       connect("FX_DATABASE_URL"),
		Cards:    connect("CARDS_DATABASE_URL"),
	}
	// Further wallet shards, in shard order (WALLET_SHARD_URLS of wallet).
	for _, u := range strings.Split(svc.Config.String("WALLET_SHARD_URLS", ""), ",") {
		if u = strings.TrimSpace(u); u != "" {
			pool, err := db.Connect(ctx, u, 2)
			if err != nil {
				log.Fatalf("wallet shard: %v", err)
			}
			pools = append(pools, pool)
			src.Wallets = append(src.Wallets, pool)
		}
	}
	r := recon.New(src, svc.Metrics.Registerer(), svc.Logger)
	reconpb.RegisterReconServiceServer(svc.GRPCServer, r)
	svc.RunInBackground(r.Loop(time.Duration(svc.Config.Int("RECON_INTERVAL_SECONDS", 300)) * time.Second))

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}
	svc.WaitForShutdown() // stops the loop first
	for _, p := range pools {
		p.Close()
	}
}
