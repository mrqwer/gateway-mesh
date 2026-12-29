// Package svcconfig is the single environment-first config loader used by
// every service in the mesh (gateway included). It replaces the three
// divergent loaders the repo used to have (pkg/config, internal/auth/config,
// an inline struct in cmd/user) with one 12-factor implementation: every
// setting comes from the environment, with defaults sane enough to run the
// whole stack with nothing but `docker compose up`.
package svcconfig

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

// defaultPorts is the static service -> (grpc, http) port map. Docker
// Compose and Kubernetes both rely on these being stable so service
// discovery config doesn't need a port per environment.
var defaultPorts = map[string][2]string{
	"gateway-service":      {"", "8080"},
	"auth-service":         {"50051", "8001"},
	"user-service":         {"50052", "8002"},
	"wallet-service":       {"50053", "8003"},
	"billing-service":      {"50054", "8004"},
	"notification-service": {"50055", "8005"},
	"analytics-service":    {"50056", "8006"},
	"risk-service":         {"50057", "8007"},
	"audit-service":        {"50058", "8008"},
	"payments-service":     {"50059", "8009"},
	"fx-service":           {"50060", "8010"},
	"recon-service":        {"50061", "8011"},
	"cards-service":        {"50062", "8012"},
}

type Config struct {
	ServiceName string
	Host        string
	GRPCPort    string
	HTTPPort    string // health + /metrics
	Environment string
	LogLevel    string

	ConsulAddress string

	DatabaseURL string
	// MigrateDatabaseURL bypasses PgBouncer: golang-migrate holds a
	// session-level advisory lock, which transaction pooling cannot keep.
	MigrateDatabaseURL string
	DBMaxConns         int32

	KafkaBrokers     []string
	KafkaEventsTopic string

	RedisAddr string

	JWTSecret      string
	JWTAccessTTL   time.Duration
	JWTRefreshTTL  time.Duration
	AllowedOrigins []string
	TrustedProxies []string // CIDRs/IPs allowed to set X-Forwarded-For; empty = trust nobody
	// AdminTokens maps an X-Admin-Token to the operator it identifies
	// (ADMIN_API_TOKENS="alice=tok1,bob=tok2"; ADMIN_API_TOKEN alone is
	// operator "admin"). Empty disables the admin routes.
	AdminTokens map[string]string
	RateLimitRPS   int
	RateLimitBurst int

	OTLPEndpoint string
}

// Load builds config for serviceName. Every field has a default that makes
// the service boot standalone; docker-compose/k8s override via env vars.
func Load(serviceName string) *Config {
	ports := defaultPorts[serviceName]

	cfg := &Config{
		ServiceName: serviceName,
		Host:        getString("SERVICE_HOST", ownIP(serviceName)),
		GRPCPort:    getString("GRPC_PORT", ports[0]),
		HTTPPort:    getString("HTTP_PORT", ports[1]),
		Environment: getString("ENVIRONMENT", "development"),
		LogLevel:    getString("LOG_LEVEL", "info"),

		ConsulAddress: getString("CONSUL_ADDRESS", "127.0.0.1:8500"),

		// Database-per-service: each service gets its own physical database
		// (not just its own tables) so there is no shared schema_migrations
		// bookkeeping table to collide over and no way to accidentally join
		// across service boundaries at the SQL level. The default derives
		// the DB name from the service ("wallet-service" -> "wallet_db") so
		// `go run ./cmd/wallet` works against a local Postgres with zero
		// config; docker-compose sets DATABASE_URL explicitly per service
		// for clarity anyway.
		DatabaseURL: getString("DATABASE_URL", defaultDatabaseURL(serviceName)),
		DBMaxConns:  int32(getInt("DB_MAX_CONNS", 20)),

		KafkaBrokers:     splitCSV(getString("KAFKA_BROKERS", "localhost:9092")),
		KafkaEventsTopic: getString("KAFKA_EVENTS_TOPIC", "domain-events"),

		RedisAddr: getString("REDIS_ADDR", "localhost:6379"),

		JWTSecret:      getString("JWT_SECRET", "dev-secret-change-me"),
		JWTAccessTTL:   getDuration("JWT_ACCESS_TTL_MIN", 15*time.Minute, time.Minute),
		JWTRefreshTTL:  getDuration("JWT_REFRESH_TTL_HOURS", 168*time.Hour, time.Hour),
		AllowedOrigins: splitCSV(getString("ALLOWED_ORIGINS", "*")),
		TrustedProxies: trustedProxies(),
		AdminTokens:    adminTokens(),
		RateLimitRPS:   getInt("RATE_LIMIT_RPS", 100),
		RateLimitBurst: getInt("RATE_LIMIT_BURST", 50),

		OTLPEndpoint: getString("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317"),
	}

	cfg.MigrateDatabaseURL = getString("MIGRATE_DATABASE_URL", cfg.DatabaseURL)
	return cfg
}

// GRPCAddr returns the bindable ":<port>" address for the gRPC listener.
func (c *Config) GRPCAddr() string { return ":" + c.GRPCPort }

// Int reads a service-specific integer setting (one that only one service
// uses and so does not deserve a Config field) with a fallback.
func (c *Config) Int(key string, fallback int) int { return getInt(key, fallback) }

// String is Int for strings.
func (c *Config) String(key, fallback string) string { return getString(key, fallback) }

// HTTPAddr returns the bindable ":<port>" address for the health/metrics listener.
func (c *Config) HTTPAddr() string { return ":" + c.HTTPPort }

func getString(key, fallback string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	return v
}

func getInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

// getDuration reads key as a plain integer in `unit` (e.g. minutes),
// matching the *_MIN / *_HOURS env var naming used across the stack.
func getDuration(key string, fallback time.Duration, unit time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return time.Duration(n) * unit
}

func splitCSV(value string) []string {
	items := strings.Split(value, ",")
	out := make([]string, 0, len(items))
	for _, item := range items {
		trimmed := strings.TrimSpace(item)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return []string{"*"}
	}
	return out
}

// trustedProxies is deliberately not splitCSV: that defaults to "*", and
// "trust every proxy" is exactly the hole this setting exists to close.
func trustedProxies() []string {
	v := getString("TRUSTED_PROXIES", "")
	if v == "" {
		return nil
	}
	return splitCSV(v)
}

// ownIP is this replica's routable address, registered in Consul so callers
// can reach each replica individually (client-side load balancing). Docker
// and Kubernetes both map the container/pod hostname to its own IP in
// /etc/hosts, so this needs no network call. Falls back to the shared
// service name (one replica only) when the lookup fails, e.g. `go run`.
func ownIP(fallback string) string {
	host, err := os.Hostname()
	if err != nil {
		return fallback
	}
	addrs, err := net.LookupHost(host)
	if err != nil {
		return fallback
	}
	for _, a := range addrs {
		if ip := net.ParseIP(a); ip != nil && !ip.IsLoopback() {
			return a
		}
	}
	return fallback
}

func defaultDatabaseURL(serviceName string) string {
	dbName := strings.TrimSuffix(serviceName, "-service") + "_db"
	return fmt.Sprintf("postgres://postgres:password@localhost:5432/%s?sslmode=disable", dbName)
}

// ConsulServiceName returns the canonical consul registration name for a
// well-known downstream (e.g. "user" -> "user-service"). Kept centralized
// so every caller agrees on naming instead of hand-typing string literals.
func ConsulServiceName(domain string) string {
	return fmt.Sprintf("%s-service", domain)
}

func adminTokens() map[string]string {
	m := map[string]string{}
	for _, pair := range splitCSV(getString("ADMIN_API_TOKENS", "")) {
		if name, token, ok := strings.Cut(pair, "="); ok && name != "" && token != "" {
			m[token] = name
		}
	}
	if t := getString("ADMIN_API_TOKEN", ""); t != "" {
		m[t] = "admin"
	}
	return m
}
