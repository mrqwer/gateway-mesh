package main

import (
	"context"
	"log"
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
		Wallet:   connect("WALLET_DATABASE_URL"),
		Payments: connect("PAYMENTS_DATABASE_URL"),
		Fx:       connect("FX_DATABASE_URL"),
		Cards:    connect("CARDS_DATABASE_URL"),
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
