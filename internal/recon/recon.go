// Package recon cross-checks money records across services. It reads
// other services' databases directly, read-only.
// In production the *_DATABASE_URLs point at standbys (the prod overlay
// uses postgres-ha-ro), never at the primary.
//
// Standbys lag, and two reads may land on two standbys at different
// points. Reading "payment completed" on a fresh standby and the ledger on
// a stale one would report a missing deposit that is not missing. Every
// database lives in one Postgres cluster with one WAL stream, so positions
// compare: each owner read notes the WAL position its standby had
// replayed, and the ledger is read only from a connection that has
// replayed at least that far.
// ponytail: each run scans everything; switch to per-day windows once the
// ledger is large.
package recon

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	reconpb "github.com/mrqwer/gateway-mesh/proto/recon"
)

type Sources struct {
	Payments, Fx, Cards *pgxpool.Pool
	Wallets             []*pgxpool.Pool // every wallet shard
}

type Service struct {
	reconpb.UnimplementedReconServiceServer
	src         Sources
	logger      *zap.Logger
	discrepancy *prometheus.GaugeVec
	lastSuccess prometheus.Gauge
}

func New(src Sources, reg prometheus.Registerer, logger *zap.Logger) *Service {
	s := &Service{
		src:    src,
		logger: logger,
		discrepancy: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "recon_discrepancies", Help: "Records whose ledger effect disagrees with their owning service, by check.",
		}, []string{"check"}),
		lastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "recon_last_success_timestamp_seconds", Help: "When reconciliation last completed.",
		}),
	}
	reg.MustRegister(s.discrepancy, s.lastSuccess)
	return s
}

// Loop reconciles every interval until ctx ends.
func (s *Service) Loop(interval time.Duration) func(context.Context) {
	return func(ctx context.Context) {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			if _, err := s.Run(ctx, &reconpb.RunRequest{}); err != nil && ctx.Err() == nil {
				s.logger.Error("reconciliation failed", zap.Error(err))
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}
}

func (s *Service) Run(ctx context.Context, _ *reconpb.RunRequest) (*reconpb.Report, error) {
	rep, err := s.run(ctx)
	if err != nil {
		s.logger.Error("reconciliation failed", zap.Error(err))
		return nil, status.Error(codes.Internal, "reconciliation failed")
	}
	counts := map[string]int{"topups": 0, "payouts": 0, "fx": 0, "balances": 0, "ledger": 0, "books": 0, "cards": 0, "holds": 0}
	for _, d := range rep.Discrepancies {
		counts[d.Check]++
		s.logger.Error("recon discrepancy", zap.String("check", d.Check), zap.String("id", d.Id),
			zap.Int64("expected_cents", d.ExpectedCents), zap.Int64("actual_cents", d.ActualCents))
	}
	for check, n := range counts {
		s.discrepancy.WithLabelValues(check).Set(float64(n))
	}
	s.lastSuccess.SetToCurrentTime()
	return rep, nil
}

func (s *Service) run(ctx context.Context) (*reconpb.Report, error) {
	// Owners first, ledger second, and only ledger rows older than the
	// start: anything an owner calls settled already has its ledger rows,
	// and ledger rows of records the owners have not seen yet are ignored.
	cutoff := time.Now()
	var lsns []string
	topExp, topFlight, err := expectations(ctx, s.src.Payments,
		`SELECT id::text, status, amount_cents FROM payments`, map[string]bool{"completed": true}, map[string]bool{"captured": true}, &lsns)
	if err != nil {
		return nil, fmt.Errorf("payments: %w", err)
	}
	poExp, poFlight, err := expectations(ctx, s.src.Payments,
		`SELECT id::text, status, amount_cents FROM payouts`, map[string]bool{"completed": true},
		map[string]bool{"pending": true, "debited": true, "reversing": true}, &lsns)
	if err != nil {
		return nil, fmt.Errorf("payouts: %w", err)
	}
	fxExp, fxFlight, err := expectations(ctx, s.src.Fx,
		`SELECT id::text, CASE WHEN transaction_id IS NOT NULL THEN 'executed'
		                       WHEN from_wallet_id IS NOT NULL THEN 'claimed' ELSE 'open' END, amount_out_cents FROM quotes`,
		map[string]bool{"executed": true}, map[string]bool{"claimed": true}, &lsns)
	if err != nil {
		return nil, fmt.Errorf("fx: %w", err)
	}
	// Keyed by wallet hold id: a captured authorization expects its
	// captured amount in the ledger; an approved one may be mid-clearing.
	cardExp, cardFlight, err := expectations(ctx, s.src.Cards,
		`SELECT hold_id::text, status, captured_cents FROM authorizations WHERE hold_id IS NOT NULL`,
		map[string]bool{"captured": true}, map[string]bool{"approved": true}, &lsns)
	if err != nil {
		return nil, fmt.Errorf("cards: %w", err)
	}

	// Cross-shard transfers: the sender's outgoing_transfers row is the
	// owner, the receiver shard's transit: credit (or, for a returned
	// one, the sender's transit-return: credit) the ledger; one row with
	// both would show double. Delivered/returned only counts if settled
	// before the cutoff (the credit commits
	// first, so it is older than the cutoff too); pending longer than five
	// minutes is stuck and expects its credit.
	trExp, trFlight := map[string]int64{}, map[string]bool{}
	for i, w := range s.src.Wallets {
		exp, flight, err := expectations(ctx, w,
			`SELECT id::text, CASE WHEN status IN ('delivered', 'returned') AND delivered_at < '`+cutoff.UTC().Format(time.RFC3339Nano)+`'::timestamptz THEN 'delivered'
			                       WHEN status = 'pending' AND created_at < now() - interval '5 minutes' THEN 'stuck' ELSE 'pending' END,
			        amount_cents FROM outgoing_transfers`,
			map[string]bool{"delivered": true, "stuck": true}, map[string]bool{"pending": true}, &lsns)
		if err != nil {
			return nil, fmt.Errorf("transit shard %d: %w", i, err)
		}
		maps.Copy(trExp, exp)
		maps.Copy(trFlight, flight)
	}

	rep := &reconpb.Report{RanAt: cutoff.UTC().Format(time.RFC3339), Checked: map[string]int64{
		"topups": int64(len(topExp) + len(topFlight)), "payouts": int64(len(poExp) + len(poFlight)), "fx": int64(len(fxExp) + len(fxFlight)),
		"cards": int64(len(cardExp) + len(cardFlight)), "transit": int64(len(trExp) + len(trFlight)),
	}}
	add := func(check string, ms []Mismatch) {
		for _, m := range ms {
			rep.Discrepancies = append(rep.Discrepancies, &reconpb.Discrepancy{Check: check, Id: m.ID, ExpectedCents: m.Expected, ActualCents: m.Actual})
		}
	}
	topAct, poAct, fxAct, cardAct, trAct := map[string]int64{}, map[string]int64{}, map[string]int64{}, map[string]int64{}, map[string]int64{}
	for i, w := range s.src.Wallets {
		if err := s.walletShard(ctx, w, lsns, cutoff, rep, add, topAct, poAct, fxAct, cardAct, trAct); err != nil {
			return nil, fmt.Errorf("wallet shard %d: %w", i, err)
		}
	}
	add("topups", Diff(topExp, topAct, topFlight))
	add("payouts", Diff(poExp, poAct, poFlight))
	add("fx", Diff(fxExp, fxAct, fxFlight))
	add("cards", Diff(cardExp, cardAct, cardFlight))
	add("transit", Diff(trExp, trAct, trFlight))
	return rep, nil
}

// walletShard reads one wallet shard: its ledger rows that owners expect
// (into the act maps) and the checks local to the shard.
func (s *Service) walletShard(ctx context.Context, pool *pgxpool.Pool, lsns []string, cutoff time.Time, rep *reconpb.Report,
	add func(string, []Mismatch), topAct, poAct, fxAct, cardAct, trAct map[string]int64) error {
	wallet, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer wallet.Release()
	if err := caughtUp(ctx, wallet, lsns); err != nil {
		return err
	}

	rows, _ := wallet.Query(ctx,
		`SELECT idempotency_key, type, amount_cents FROM wallet_transactions
		 WHERE created_at < $1 AND (idempotency_key LIKE 'payment:%' OR idempotency_key LIKE 'payout:%'
		    OR idempotency_key LIKE 'payout-reversal:%' OR idempotency_key LIKE 'card-capture:%'
		    OR idempotency_key LIKE 'transit:%' OR idempotency_key LIKE 'transit-return:%'
		    OR (idempotency_key LIKE 'fx:%' AND type = 'exchange_out'))`, cutoff)
	var key, typ string
	var amount int64
	_, err = pgx.ForEachRow(rows, []any{&key, &typ, &amount}, func() error {
		prefix, id, _ := strings.Cut(key, ":")
		switch prefix {
		case "payment":
			topAct[id] += amount
		case "payout":
			poAct[id] += amount
		case "payout-reversal":
			poAct[id] -= amount
		case "fx":
			fxAct[id] += amount
		case "card-capture":
			cardAct[id] += amount
		case "transit", "transit-return":
			trAct[id] += amount
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("ledger: %w", err)
	}

	// Inside wallet-service: every balance equals its own ledger (one
	// snapshot, so no in-flight problem).
	rows, _ = wallet.Query(ctx,
		`SELECT w.id::text, coalesce(l.s, 0), w.balance_cents FROM wallets w
		 LEFT JOIN (SELECT wallet_id, sum(CASE WHEN type IN ('deposit','transfer_in','exchange_in') THEN amount_cents ELSE -amount_cents END) s
		            FROM wallet_transactions GROUP BY wallet_id) l ON l.wallet_id = w.id
		 WHERE w.balance_cents <> coalesce(l.s, 0)`)
	var id string
	var ledger, balance, n int64
	_, err = pgx.ForEachRow(rows, []any{&id, &ledger, &balance}, func() error {
		add("balances", []Mismatch{{ID: id, Expected: ledger, Actual: balance}})
		return nil
	})
	if err != nil {
		return fmt.Errorf("balances: %w", err)
	}
	if err := wallet.QueryRow(ctx, `SELECT count(*) FROM wallets`).Scan(&n); err != nil {
		return fmt.Errorf("balances: %w", err)
	}
	rep.Checked["balances"] += n

	// Double-entry: each wallet equals its account's entries, and all
	// entries of a currency sum to zero (no money created or destroyed).
	// Per shard: a cross-shard transfer is two journals, each balanced on
	// its own shard through system:transit.
	rows, _ = wallet.Query(ctx,
		`SELECT w.id::text, coalesce(e.s, 0), w.balance_cents FROM wallets w
		 LEFT JOIN (SELECT account, sum(amount_cents)::bigint s FROM ledger_entries
		            WHERE account LIKE 'wallet:%' GROUP BY account) e ON e.account = 'wallet:' || w.id
		 WHERE w.balance_cents <> coalesce(e.s, 0)`)
	_, err = pgx.ForEachRow(rows, []any{&id, &ledger, &balance}, func() error {
		add("ledger", []Mismatch{{ID: id, Expected: ledger, Actual: balance}})
		return nil
	})
	if err != nil {
		return fmt.Errorf("ledger: %w", err)
	}
	rep.Checked["ledger"] += n
	rows, _ = wallet.Query(ctx, `SELECT currency, sum(amount_cents)::bigint FROM ledger_entries GROUP BY currency`)
	var cur string
	var total int64
	_, err = pgx.ForEachRow(rows, []any{&cur, &total}, func() error {
		rep.Checked["books"]++
		if total != 0 {
			add("books", []Mismatch{{ID: cur, Expected: 0, Actual: total}})
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("books: %w", err)
	}

	// Held amount on each wallet equals its pending holds.
	rows, _ = wallet.Query(ctx,
		`SELECT w.id::text, coalesce(h.s, 0), w.held_cents FROM wallets w
		 LEFT JOIN (SELECT wallet_id, sum(amount_cents)::bigint s FROM holds WHERE status = 'pending' GROUP BY wallet_id) h
		        ON h.wallet_id = w.id
		 WHERE w.held_cents <> coalesce(h.s, 0)`)
	_, err = pgx.ForEachRow(rows, []any{&id, &ledger, &balance}, func() error {
		add("holds", []Mismatch{{ID: id, Expected: ledger, Actual: balance}})
		return nil
	})
	if err != nil {
		return fmt.Errorf("holds: %w", err)
	}
	rep.Checked["holds"] += n
	return nil
}

// expectations reads (id, status, amount) rows: settled statuses expect
// their amount in the ledger, in-flight ones are skipped, everything else
// expects nothing (absent = 0).
func expectations(ctx context.Context, db *pgxpool.Pool, query string, settled, inFlight map[string]bool, lsns *[]string) (map[string]int64, map[string]bool, error) {
	exp, flight := map[string]int64{}, map[string]bool{}
	conn, err := db.Acquire(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer conn.Release()
	rows, _ := conn.Query(ctx, query)
	var id, st string
	var amount int64
	_, err = pgx.ForEachRow(rows, []any{&id, &st, &amount}, func() error {
		switch {
		case settled[st]:
			exp[id] = amount
		case inFlight[st]:
			flight[id] = true
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	// Read after the query on the same connection: an upper bound of the
	// state the query saw.
	var lsn string
	err = conn.QueryRow(ctx, walPosition).Scan(&lsn)
	*lsns = append(*lsns, lsn)
	return exp, flight, err
}

const walPosition = `SELECT (CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END)::text`

// caughtUp waits until conn's server has replayed every position in lsns.
func caughtUp(ctx context.Context, conn *pgxpool.Conn, lsns []string) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		var ok bool
		err := conn.QueryRow(ctx, `SELECT bool_and(l::pg_lsn <= (`+walPosition+`)::pg_lsn) FROM unnest($1::text[]) l`, lsns).Scan(&ok)
		if err != nil || ok {
			return err
		}
		if time.Now().After(deadline) {
			return errors.New("wallet standby too far behind the owners' standbys")
		}
		time.Sleep(200 * time.Millisecond)
	}
}
