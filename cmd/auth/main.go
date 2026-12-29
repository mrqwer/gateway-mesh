package main

import (
	"context"
	"log"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mrqwer/gateway-mesh/internal/auth/handler"
	"github.com/mrqwer/gateway-mesh/internal/auth/repository"
	"github.com/mrqwer/gateway-mesh/internal/auth/service"
	"github.com/mrqwer/gateway-mesh/pkg/authtoken"
	"github.com/mrqwer/gateway-mesh/pkg/bootstrap"
	"github.com/mrqwer/gateway-mesh/pkg/resilience"
	"github.com/mrqwer/gateway-mesh/pkg/svcconfig"
	authpb "github.com/mrqwer/gateway-mesh/proto/auth"
	userpb "github.com/mrqwer/gateway-mesh/proto/user"
)

func main() {
	ctx := context.Background()

	svc, err := bootstrap.New(ctx, "auth-service", bootstrap.Options{})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}

	userConn, err := resilience.DiscoverAndDial(ctx, svc.Registry, svcconfig.ConsulServiceName("user"), svc.Logger)
	if err != nil {
		log.Fatalf("failed to connect to user-service: %v", err)
	}
	defer func() { _ = userConn.Close() }()

	repo := repository.NewAuthRepository(userpb.NewUserServiceClient(userConn))
	rdb := redis.NewClient(&redis.Options{Addr: svc.Config.RedisAddr, ContextTimeoutEnabled: true, DialTimeout: 200 * time.Millisecond})
	defer func() { _ = rdb.Close() }()
	authSvc := service.NewAuthService(repo, authtoken.NewRevocations(rdb), svc.Config.JWTSecret, svc.Config.JWTAccessTTL, svc.Config.JWTRefreshTTL)
	h := handler.NewAuthHandler(authSvc)
	authpb.RegisterAuthServiceServer(svc.GRPCServer, h)

	if err := svc.Start(); err != nil {
		log.Fatalf("start failed: %v", err)
	}

	svc.WaitForShutdown()
}
