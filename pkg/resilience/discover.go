package resilience

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/resolver"

	"github.com/mrqwer/gateway-mesh/pkg/registry"
)

const consulScheme = "consul"

// DiscoverAndDial waits until serviceName has at least one healthy instance
// in Consul (a dependency starting slightly later is normal, not an error),
// then opens a resilient gRPC connection that load-balances round-robin over
// *every* healthy replica and follows the instance set live via a Consul
// blocking query. Every inter-service client in the mesh goes through here.
func DiscoverAndDial(ctx context.Context, consul *registry.ConsulRegistry, serviceName string, logger *zap.Logger) (*grpc.ClientConn, error) {
	const attempts = 20
	const delay = 2 * time.Second

	for attempt := 1; ; attempt++ {
		addrs, _, err := consul.Instances(ctx, serviceName, 0, 0)
		if err == nil && len(addrs) > 0 {
			break
		}
		if err == nil {
			err = fmt.Errorf("no healthy instances")
		}
		if attempt == attempts {
			return nil, fmt.Errorf("discover %s after %d attempts: %w", serviceName, attempts, err)
		}
		logger.Warn("waiting for dependency to register",
			zap.String("service", serviceName), zap.Int("attempt", attempt), zap.Int("max_attempts", attempts), zap.Error(err))
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	return DialService(ctx, consulScheme+":///"+serviceName, serviceName, logger,
		grpc.WithResolvers(&consulBuilder{consul: consul, logger: logger}))
}

type consulBuilder struct {
	consul *registry.ConsulRegistry
	logger *zap.Logger
}

func (b *consulBuilder) Scheme() string { return consulScheme }

func (b *consulBuilder) Build(target resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &consulResolver{cancel: cancel}
	go b.watch(ctx, target.Endpoint(), cc)
	return r, nil
}

// watch long-polls Consul and pushes every change of the healthy instance
// set to gRPC. An empty set is still pushed: gRPC then fails RPCs fast with
// Unavailable instead of hammering replicas Consul already declared dead.
func (b *consulBuilder) watch(ctx context.Context, service string, cc resolver.ClientConn) {
	var index uint64
	for ctx.Err() == nil {
		addrs, next, err := b.consul.Instances(ctx, service, index, 30*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			b.logger.Warn("consul watch failed, keeping last known instances", zap.String("service", service), zap.Error(err))
			time.Sleep(time.Second)
			continue
		}
		if next == index {
			continue // wait timed out with no change
		}
		// Consul indexes can go backwards (e.g. after a Consul restart);
		// the documented fix is to reset to 0 and re-read.
		if next < index {
			index = 0
			continue
		}
		index = next

		state := resolver.State{Addresses: make([]resolver.Address, len(addrs))}
		for i, a := range addrs {
			state.Addresses[i] = resolver.Address{Addr: a}
		}
		if err := cc.UpdateState(state); err != nil {
			b.logger.Debug("resolver state rejected", zap.String("service", service), zap.Error(err))
		}
		b.logger.Info("service instances updated", zap.String("service", service), zap.Strings("instances", addrs))
	}
}

type consulResolver struct{ cancel context.CancelFunc }

// ResolveNow is a no-op: the blocking query already reacts within
// milliseconds of a change, so there is nothing to poll on demand.
func (r *consulResolver) ResolveNow(resolver.ResolveNowOptions) {}
func (r *consulResolver) Close()                                { r.cancel() }
