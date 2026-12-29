// Package service holds risk-service's decision logic. Rules, cheapest
// first, so a request denied by a static rule never spends velocity quota:
//
//  1. single-operation amount limit      (pure arithmetic)
//  2. blocklist                           (Postgres, source of truth)
//  3. velocity + daily amount limits      (Redis, one atomic Lua script)
//
// Limits are per *user*, not per wallet: someone draining several wallets
// still hits one budget.
package service

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/fx"
	"github.com/mrqwer/gateway-mesh/internal/risk/repository"
)

var ErrInvalidInput = errors.New("invalid risk assessment request")

// operations are the movements checked. exchange keeps money with its
// owner but is still checked: a blocked user must not move value, and
// rapid exchanges are how stale quotes get arbitraged.
var operations = map[string]bool{"withdraw": true, "transfer": true, "card": true, "exchange": true}

//go:embed limits.lua
var limitsScript string

const idempotencyTTL = 24 * time.Hour

// Limits are in USD cents; Rates values other currencies in USD. A zero
// Rates (tests) treats every amount as USD.
type Limits struct {
	MaxSingleCents  int64
	MaxOpsPerMinute int64
	MaxDailyCents   int64
	Rates           fx.Rates
}

// LimitsFromEnv reads RISK_MAX_SINGLE_CENTS, RISK_MAX_OPS_PER_MINUTE and
// RISK_MAX_DAILY_CENTS, defaulting to $10k per operation, 30 outgoing
// operations a minute and $50k a day, and FX_RATES (same format and
// default as fx-service) to value other currencies.
func LimitsFromEnv() (Limits, error) {
	spec := os.Getenv("FX_RATES")
	if spec == "" {
		spec = fx.DefaultRates
	}
	rates, err := fx.ParseRates(spec, 0)
	return Limits{
		MaxSingleCents:  envInt("RISK_MAX_SINGLE_CENTS", 1_000_000),
		MaxOpsPerMinute: envInt("RISK_MAX_OPS_PER_MINUTE", 30),
		MaxDailyCents:   envInt("RISK_MAX_DAILY_CENTS", 5_000_000),
		Rates:           rates,
	}, err
}

type Assessment struct {
	UserID, WalletID, Operation, IdempotencyKey string
	Currency                                    string // "" = USD
	AmountCents                                 int64  // minor units of Currency
}

type Result struct {
	Allowed    bool
	Reason     string
	DecisionID string
}

// Store is the durable side (repository.RiskRepository in production).
type Store interface {
	BlockReason(ctx context.Context, userID string) (string, error)
	RecordDenial(ctx context.Context, d repository.Decision, idemKey string) (string, error)
}

type RiskService struct {
	store  Store
	redis  redis.Scripter
	script *redis.Script
	limits Limits
	logger *zap.Logger
	now    func() time.Time
}

func NewRiskService(store Store, rdb redis.Scripter, limits Limits, logger *zap.Logger) *RiskService {
	return &RiskService{store: store, redis: rdb, script: redis.NewScript(limitsScript), limits: limits, logger: logger, now: time.Now}
}

func (s *RiskService) Assess(ctx context.Context, a Assessment) (Result, error) {
	if a.UserID == "" || a.WalletID == "" || a.AmountCents <= 0 || !operations[a.Operation] {
		return Result{}, fmt.Errorf("%w: user_id, wallet_id, positive amount and operation withdraw|transfer|card|exchange are required", ErrInvalidInput)
	}
	if a.IdempotencyKey == "" {
		a.IdempotencyKey = "anon-" + uuid.NewString() // no key: nothing to dedupe against
	}

	// From here on the amount is USD cents, also in recorded decisions.
	if a.Currency != "" && a.Currency != "USD" && s.limits.Rates.PerUSD != nil {
		usd, err := s.limits.Rates.ToUSDCents(a.Currency, a.AmountCents)
		if err != nil {
			return s.deny(ctx, a, "unknown_currency") // cannot value it: cannot let it through
		}
		a.AmountCents = usd
	}

	if a.AmountCents > s.limits.MaxSingleCents {
		return s.deny(ctx, a, "amount_limit")
	}

	blocked, err := s.store.BlockReason(ctx, a.UserID)
	if err != nil {
		return Result{}, err
	}
	if blocked != "" {
		return s.deny(ctx, a, "blocked")
	}

	now := s.now().UTC()
	tag := "{" + a.UserID + "}"
	keys := []string{
		"risk:" + tag + ":idem:" + a.IdempotencyKey,
		"risk:" + tag + ":ops:" + now.Format("200601021504"),
		"risk:" + tag + ":day:" + now.Format("20060102"),
	}
	verdict, err := s.script.Run(ctx, s.redis, keys,
		a.AmountCents, s.limits.MaxOpsPerMinute, s.limits.MaxDailyCents, int(idempotencyTTL.Seconds())).Text()
	if err != nil {
		return Result{}, fmt.Errorf("evaluate rolling limits: %w", err)
	}
	if reason, denied := strings.CutPrefix(verdict, "deny:"); denied {
		return s.deny(ctx, a, reason)
	}
	return Result{Allowed: true}, nil
}

func (s *RiskService) deny(ctx context.Context, a Assessment, reason string) (Result, error) {
	id, err := s.store.RecordDenial(ctx, repository.Decision{
		UserID: a.UserID, WalletID: a.WalletID, Operation: a.Operation, AmountCents: a.AmountCents, Reason: reason,
	}, a.IdempotencyKey)
	if err != nil {
		// The denial itself stands even if recording it failed: refusing
		// to block a suspicious payment because of a logging problem would
		// be the wrong way round.
		s.logger.Error("failed to record risk denial", zap.String("user_id", a.UserID), zap.String("reason", reason), zap.Error(err))
	}
	s.logger.Info("transaction denied", zap.String("user_id", a.UserID), zap.String("operation", a.Operation),
		zap.Int64("amount_cents", a.AmountCents), zap.String("reason", reason))
	return Result{Allowed: false, Reason: reason, DecisionID: id}, nil
}

func envInt(key string, fallback int64) int64 {
	if v, err := strconv.ParseInt(strings.TrimSpace(os.Getenv(key)), 10, 64); err == nil && v > 0 {
		return v
	}
	return fallback
}
