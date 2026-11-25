package resilience

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/mrqwer/gateway-mesh/pkg/registry"
)

// DiscoverAndDial looks up serviceName in Consul (retrying - a dependency
// started slightly later in docker-compose/k8s is normal, not an error)
// and opens a resilient gRPC connection to it. Every inter-service client
// in the mesh (gateway -> *, auth -> user, billing -> wallet) goes through
// this single code path.
func DiscoverAndDial(ctx context.Context, consul *registry.ConsulRegistry, serviceName string, logger *zap.Logger) (*grpc.ClientConn, error) {
	const attempts = 20
	const delay = 2 * time.Second

	var address string
	var err error
	for attempt := 1; attempt <= attempts; attempt++ {
		address, err = consul.DiscoverService(serviceName)
		if err == nil {
			break
		}
		logger.Warn("waiting for dependency to register",
			zap.String("service", serviceName), zap.Int("attempt", attempt), zap.Int("max_attempts", attempts), zap.Error(err))
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if err != nil {
		return nil, fmt.Errorf("discover %s after %d attempts: %w", serviceName, attempts, err)
	}

	return DialService(ctx, address, serviceName, logger)
}
