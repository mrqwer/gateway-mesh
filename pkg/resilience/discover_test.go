package resilience

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/mrqwer/gateway-mesh/pkg/registry"
)

type countingHealth struct {
	healthpb.UnimplementedHealthServer
	calls atomic.Int64
}

func (h *countingHealth) Check(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	h.calls.Add(1)
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

func startReplica(t *testing.T) (*countingHealth, *grpc.Server, int) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := &countingHealth{}
	srv := grpc.NewServer()
	healthpb.RegisterHealthServer(srv, h)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return h, srv, lis.Addr().(*net.TCPAddr).Port
}

// fakeConsul serves /v1/health/service/<name> with blocking-query semantics:
// a request carrying the current index waits until the instance set changes.
type fakeConsul struct {
	mu    sync.Mutex
	index uint64
	ports []int
}

func (f *fakeConsul) set(ports ...int) {
	f.mu.Lock()
	f.ports, f.index = ports, f.index+1
	f.mu.Unlock()
}

func (f *fakeConsul) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/v1/health/service/") {
		http.NotFound(w, r)
		return
	}
	want, _ := strconv.ParseUint(r.URL.Query().Get("index"), 10, 64)
	f.mu.Lock()
	deadline := time.Now().Add(200 * time.Millisecond)
	for want != 0 && want == f.index && time.Now().Before(deadline) {
		f.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		f.mu.Lock()
	}
	entries := make([]map[string]any, 0, len(f.ports))
	for _, p := range f.ports {
		entries = append(entries, map[string]any{
			"Node":    map[string]any{"Address": "127.0.0.1"},
			"Service": map[string]any{"Address": "127.0.0.1", "Port": p},
		})
	}
	w.Header().Set("X-Consul-Index", fmt.Sprint(f.index))
	f.mu.Unlock()
	_ = json.NewEncoder(w).Encode(entries)
}

func TestDiscoverAndDial_BalancesAcrossReplicasAndFollowsConsul(t *testing.T) {
	h1, _, p1 := startReplica(t)
	h2, srv2, p2 := startReplica(t)

	fc := &fakeConsul{}
	fc.set(p1, p2)
	consulSrv := httptest.NewServer(fc)
	defer consulSrv.Close()

	reg, err := registry.NewConsulRegistry(strings.TrimPrefix(consulSrv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := DiscoverAndDial(ctx, reg, "svc", zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := healthpb.NewHealthClient(conn)

	call := func(n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
				t.Fatalf("call %d: %v", i, err)
			}
		}
	}

	// round_robin only spreads load once both subchannels are READY;
	// keep calling until it does instead of racing the connection setup.
	for h2.calls.Load() == 0 || h1.calls.Load() == 0 {
		if ctx.Err() != nil {
			t.Fatalf("traffic never reached both replicas: r1=%d r2=%d", h1.calls.Load(), h2.calls.Load())
		}
		call(1)
	}

	// Replica 2 leaves Consul (graceful shutdown deregisters first) and dies.
	fc.set(p1)
	time.Sleep(300 * time.Millisecond) // let the blocking query deliver the change
	srv2.Stop()

	before := h1.calls.Load()
	call(20) // every call must succeed and land on the surviving replica
	if got := h1.calls.Load() - before; got != 20 {
		t.Fatalf("surviving replica served %d/20 calls", got)
	}
}
