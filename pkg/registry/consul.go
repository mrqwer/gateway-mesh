package registry

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/hashicorp/consul/api"
)

type ConsulRegistry struct {
	client *api.Client
}

func NewConsulRegistry(address string) (*ConsulRegistry, error) {
	config := api.DefaultConfig()
	config.Address = address

	client, err := api.NewClient(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create Consul client: %w", err)
	}

	return &ConsulRegistry{client: client}, nil
}

// RegisterService registers one *instance*. serviceID must be unique per
// replica (bootstrap uses name + hostname): with a shared ID every replica
// overwrites the others, and the first one to shut down deregisters them all.
func (c *ConsulRegistry) RegisterService(serviceID, serviceName, address string, port int) error {
	registration := &api.AgentServiceRegistration{
		ID:      serviceID,
		Name:    serviceName,
		Address: address,
		Port:    port,
		Check: &api.AgentServiceCheck{
			TCP:      fmt.Sprintf("%s:%d", address, port),
			Interval: "5s",
			Timeout:  "2s",
			// A replica killed with SIGKILL/OOM never deregisters itself;
			// reap it instead of leaving a critical entry forever.
			DeregisterCriticalServiceAfter: "1m",
		},
	}

	return c.client.Agent().ServiceRegister(registration)
}

// Instances returns every healthy "host:port" of serviceName. With a
// non-zero waitIndex it is a Consul blocking query: it returns as soon as
// the instance set changes, or after waitTime with the same set. The
// returned index is passed back in on the next call.
func (c *ConsulRegistry) Instances(ctx context.Context, serviceName string, waitIndex uint64, waitTime time.Duration) ([]string, uint64, error) {
	opts := (&api.QueryOptions{WaitIndex: waitIndex, WaitTime: waitTime}).WithContext(ctx)
	services, meta, err := c.client.Health().Service(serviceName, "", true, opts)
	if err != nil {
		return nil, 0, fmt.Errorf("discover %s: %w", serviceName, err)
	}

	addrs := make([]string, 0, len(services))
	for _, s := range services {
		host := s.Service.Address
		if host == "" {
			host = s.Node.Address
		}
		addrs = append(addrs, host+":"+strconv.Itoa(s.Service.Port))
	}
	return addrs, meta.LastIndex, nil
}

func (c *ConsulRegistry) DeregisterService(serviceID string) error {
	return c.client.Agent().ServiceDeregister(serviceID)
}
