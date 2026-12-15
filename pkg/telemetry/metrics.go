// Package telemetry is the shared observability kernel: RED metrics
// (Rate, Errors, Duration) for HTTP and gRPC, OpenTelemetry tracing, and a
// common structured logger. Every service exposes the same /metrics shape
// so one Grafana dashboard (deploy/observability/grafana/) works for all
// of them.
package telemetry

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

type Metrics struct {
	registry *prometheus.Registry

	httpRequests *prometheus.CounterVec
	httpDuration *prometheus.HistogramVec
	httpInFlight prometheus.Gauge

	grpcRequests *prometheus.CounterVec
	grpcDuration *prometheus.HistogramVec
}

// durationBuckets is tuned for interactive request/response paths
// (milliseconds to low seconds), not batch jobs.
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

func NewMetrics(service string) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))

	labels := prometheus.Labels{"service": service}

	m := &Metrics{
		registry: reg,
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "http_requests_total",
			Help:        "Total HTTP requests processed, by method/path/status.",
			ConstLabels: labels,
		}, []string{"method", "path", "status"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "http_request_duration_seconds",
			Help:        "HTTP request duration in seconds.",
			Buckets:     durationBuckets,
			ConstLabels: labels,
		}, []string{"method", "path"}),
		httpInFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "http_requests_in_flight",
			Help:        "HTTP requests currently being served.",
			ConstLabels: labels,
		}),
		grpcRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "grpc_requests_total",
			Help:        "Total unary gRPC requests processed, by method/code.",
			ConstLabels: labels,
		}, []string{"method", "code"}),
		grpcDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "grpc_request_duration_seconds",
			Help:        "Unary gRPC request duration in seconds.",
			Buckets:     durationBuckets,
			ConstLabels: labels,
		}, []string{"method"}),
	}

	reg.MustRegister(m.httpRequests, m.httpDuration, m.httpInFlight, m.grpcRequests, m.grpcDuration)
	return m
}

// Handler serves the Prometheus exposition format at /metrics.
// Registerer lets other packages (e.g. pkg/outbox) expose their own metrics
// on this service's /metrics endpoint.
func (m *Metrics) Registerer() prometheus.Registerer { return m.registry }

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// GinMiddleware records RED metrics for every HTTP request through the gateway.
func (m *Metrics) GinMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		m.httpInFlight.Inc()
		start := time.Now()

		c.Next()

		m.httpInFlight.Dec()
		path := c.FullPath()
		if path == "" {
			path = "unmatched"
		}
		status := strconv.Itoa(c.Writer.Status())
		m.httpRequests.WithLabelValues(c.Request.Method, path, status).Inc()
		m.httpDuration.WithLabelValues(c.Request.Method, path).Observe(time.Since(start).Seconds())
	}
}

// UnaryServerInterceptor records RED metrics for every unary gRPC handler.
func (m *Metrics) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		m.grpcRequests.WithLabelValues(info.FullMethod, grpcCodeString(err)).Inc()
		m.grpcDuration.WithLabelValues(info.FullMethod).Observe(time.Since(start).Seconds())
		return resp, err
	}
}

func grpcCodeString(err error) string {
	return status.Code(err).String()
}
