// Package repository implements wallet-service's ledger. Money movement
// correctness rules (read before touching this file):
//
//  1. Every balance change happens inside one DB transaction that also
//     writes exactly one wallet_transactions row - the balance column is
//     never trusted as the source of truth by itself, it's always
//     reconstructable from the ledger.
//  2. Balance reads use `SELECT ... FOR UPDATE` to take a row lock before
//     deciding whether a mutation is legal (e.g. sufficient funds), so the
//     check-then-act sequence can't race with a concurrent mutation on the
//     same wallet.
//  3. Transfer locks the two wallets in a fixed order (lower UUID first),
//     not in "from, to" order, specifically to prevent deadlock: two
//     concurrent transfers moving money in opposite directions between the
//     same pair of wallets would otherwise each hold one lock and wait
//     forever for the other.
//  4. Every mutation accepts an idempotency key; replaying the same key
//     against the same wallet returns the original result instead of
//     applying the change twice - required for safe client-side retries.
//  5. Every movement also posts a double-entry journal (ledger_entries):
//     signed entries summing to zero per currency, the other side being a
//     system account (PSP clearing, billing revenue, FX liquidity). The
//     database rejects an unbalanced journal at COMMIT.
//  6. The wallet.transaction_completed event is written to the outbox in
//     the same transaction (pkg/outbox), so a committed money movement can
//     never be missing its event, and a rolled-back one never has one.
package repository

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mrqwer/gateway-mesh/pkg/events"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
)

const eventSource = "wallet-service"

var (
	ErrNotFound          = errors.New("wallet not found")
	ErrWalletExists      = errors.New("wallet already exists for this user and currency")
	ErrInsufficientFunds = errors.New("insufficient funds")
	ErrCurrencyMismatch  = errors.New("wallets have different currencies")
	ErrNotSameOwner      = errors.New("exchange is only between the same user's wallets")
	ErrIdempotencyReuse  = errors.New("idempotency key already used for a different operation")
)

type Wallet struct {
	ID           string
	UserID       string
	Currency     string
	BalanceCents int64
	HeldCents    int64 // reserved by card authorizations
}

// AvailableCents is what can still be spent: balance minus holds.
func (w Wallet) AvailableCents() int64 { return w.BalanceCents - w.HeldCents }

type Transaction struct {
	ID                   string
	WalletID             string
	Type                 string
	AmountCents          int64
	BalanceAfterCents    int64
	CounterpartyWalletID *string
	CreatedAt            time.Time
}

// queryRower is satisfied by both *pgxpool.Pool and pgx.Tx, so helpers can
// run either standalone or inside an in-flight transaction.
type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type WalletRepository struct {
	pool *pgxpool.Pool
}

func NewWalletRepository(pool *pgxpool.Pool) *WalletRepository {
	return &WalletRepository{pool: pool}
}

// Create inserts a wallet. id is chosen by the caller (it carries the
// shard, see internal/wallet/shard); empty lets the database pick a v4 id
// (legacy cell).
func (r *WalletRepository) Create(ctx context.Context, id, userID, currency string) (Wallet, error) {
	var w Wallet
	err := r.pool.QueryRow(ctx,
		`INSERT INTO wallets (id, user_id, currency, balance_cents) VALUES (coalesce(nullif($1, '')::uuid, gen_random_uuid()), $2, $3, 0)
		 RETURNING id, user_id, currency, balance_cents, held_cents`,
		id, userID, currency,
	).Scan(&w.ID, &w.UserID, &w.Currency, &w.BalanceCents, &w.HeldCents)
	if err != nil {
		if isUniqueViolation(err) {
			return Wallet{}, ErrWalletExists
		}
		return Wallet{}, fmt.Errorf("insert wallet: %w", err)
	}
	return w, nil
}

func (r *WalletRepository) GetByID(ctx context.Context, id string) (Wallet, error) {
	return r.scanOne(ctx, `SELECT id, user_id, currency, balance_cents, held_cents FROM wallets WHERE id = $1`, id)
}

func (r *WalletRepository) GetByUserID(ctx context.Context, userID string) (Wallet, error) {
	return r.scanOne(ctx, `SELECT id, user_id, currency, balance_cents, held_cents FROM wallets WHERE user_id = $1 LIMIT 1`, userID)
}

func (r *WalletRepository) scanOne(ctx context.Context, query string, arg any) (Wallet, error) {
	var w Wallet
	err := r.pool.QueryRow(ctx, query, arg).Scan(&w.ID, &w.UserID, &w.Currency, &w.BalanceCents, &w.HeldCents)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Wallet{}, ErrNotFound
		}
		return Wallet{}, fmt.Errorf("query wallet: %w", err)
	}
	return w, nil
}

func (r *WalletRepository) List(ctx context.Context) ([]Wallet, error) {
	rows, err := r.pool.Query(ctx, `SELECT id, user_id, currency, balance_cents, held_cents FROM wallets ORDER BY id ASC LIMIT 500`)
	if err != nil {
		return nil, fmt.Errorf("list wallets: %w", err)
	}
	defer rows.Close()

	var wallets []Wallet
	for rows.Next() {
		var w Wallet
		if err := rows.Scan(&w.ID, &w.UserID, &w.Currency, &w.BalanceCents, &w.HeldCents); err != nil {
			return nil, fmt.Errorf("scan wallet: %w", err)
		}
		wallets = append(wallets, w)
	}
	return wallets, rows.Err()
}

func (r *WalletRepository) Deposit(ctx context.Context, walletID string, amountCents int64, idemKey string) (Transaction, error) {
	dbtx, err := r.pool.Begin(ctx)
	if err != nil {
		return Transaction{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = dbtx.Rollback(ctx) }()

	if err := lockForReplay(ctx, dbtx, idemKey, walletID); err != nil {
		return Transaction{}, err
	}
	if existing, ok, err := findExistingTx(ctx, dbtx, walletID, idemKey, "deposit", amountCents); err != nil {
		return Transaction{}, err
	} else if ok {
		return existing, nil
	}

	newBalance, currency, err := lockAndAdjust(ctx, dbtx, walletID, amountCents)
	if err != nil {
		return Transaction{}, err
	}

	record, err := insertLedgerRow(ctx, dbtx, walletID, "deposit", amountCents, newBalance, nil, idemKey)
	if err != nil {
		return Transaction{}, err
	}
	if err := postJournal(ctx, dbtx, record.ID, currency,
		entry{walletAccount(walletID), amountCents}, entry{counterAccount(idemKey, currency), -amountCents}); err != nil {
		return Transaction{}, err
	}

	if err := enqueueTxEvent(ctx, dbtx, record); err != nil {
		return Transaction{}, err
	}

	if err := dbtx.Commit(ctx); err != nil {
		return Transaction{}, fmt.Errorf("commit deposit: %w", err)
	}
	return record, nil
}

func (r *WalletRepository) Withdraw(ctx context.Context, walletID string, amountCents int64, idemKey string) (Transaction, error) {
	dbtx, err := r.pool.Begin(ctx)
	if err != nil {
		return Transaction{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = dbtx.Rollback(ctx) }()

	if err := lockForReplay(ctx, dbtx, idemKey, walletID); err != nil {
		return Transaction{}, err
	}
	if existing, ok, err := findExistingTx(ctx, dbtx, walletID, idemKey, "withdraw", amountCents); err != nil {
		return Transaction{}, err
	} else if ok {
		return existing, nil
	}

	newBalance, currency, err := lockAndAdjust(ctx, dbtx, walletID, -amountCents)
	if err != nil {
		return Transaction{}, err
	}

	record, err := insertLedgerRow(ctx, dbtx, walletID, "withdraw", amountCents, newBalance, nil, idemKey)
	if err != nil {
		return Transaction{}, err
	}
	if err := postJournal(ctx, dbtx, record.ID, currency,
		entry{walletAccount(walletID), -amountCents}, entry{counterAccount(idemKey, currency), amountCents}); err != nil {
		return Transaction{}, err
	}

	if err := enqueueTxEvent(ctx, dbtx, record); err != nil {
		return Transaction{}, err
	}

	if err := dbtx.Commit(ctx); err != nil {
		return Transaction{}, fmt.Errorf("commit withdraw: %w", err)
	}
	return record, nil
}

// Transfer moves amountCents from fromWalletID to toWalletID and returns
// the transfer_out ledger row (the "from" side), whose BalanceAfterCents
// is the sender's resulting balance.
func (r *WalletRepository) Transfer(ctx context.Context, fromWalletID, toWalletID string, amountCents int64, idemKey string) (Transaction, error) {
	return r.move(ctx, fromWalletID, toWalletID, amountCents, amountCents, "transfer", idemKey, func(from, to Wallet) error {
		if from.Currency != to.Currency {
			return fmt.Errorf("%w: %s -> %s, convert through /fx first", ErrCurrencyMismatch, from.Currency, to.Currency)
		}
		return nil
	})
}

// Exchange converts between two wallets of the same user at amounts fixed
// by an fx quote: amountOut leaves `from` in fromCurrency, amountIn lands in
// `to` in toCurrency.
func (r *WalletRepository) Exchange(ctx context.Context, fromWalletID, toWalletID, userID, fromCurrency, toCurrency string, amountOut, amountIn int64, idemKey string) (Transaction, error) {
	return r.move(ctx, fromWalletID, toWalletID, amountOut, amountIn, "exchange", idemKey, func(from, to Wallet) error {
		if from.UserID != userID || to.UserID != userID {
			return ErrNotSameOwner
		}
		if from.Currency != fromCurrency || to.Currency != toCurrency {
			return fmt.Errorf("%w: quote is %s -> %s, wallets are %s -> %s",
				ErrCurrencyMismatch, fromCurrency, toCurrency, from.Currency, to.Currency)
		}
		return nil
	})
}

// move debits amountOut from one wallet and credits amountIn to another in
// one transaction, writing <kind>_out / <kind>_in ledger rows. check sees
// both wallets before any money moves.
func (r *WalletRepository) move(ctx context.Context, fromWalletID, toWalletID string, amountOut, amountIn int64, kind, idemKey string, check func(from, to Wallet) error) (Transaction, error) {
	if fromWalletID == toWalletID {
		return Transaction{}, fmt.Errorf("%w: cannot move money to the same wallet", ErrInsufficientFunds)
	}

	dbtx, err := r.pool.Begin(ctx)
	if err != nil {
		return Transaction{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = dbtx.Rollback(ctx) }()

	if err := lockForReplay(ctx, dbtx, idemKey, fromWalletID, toWalletID); err != nil {
		return Transaction{}, err
	}
	if existing, ok, err := findExistingTx(ctx, dbtx, fromWalletID, idemKey, kind+"_out", amountOut); err != nil {
		return Transaction{}, err
	} else if ok {
		return existing, nil
	}

	// Owner and currency never change, so no lock is needed to check them.
	var from, to Wallet
	for _, w := range []*Wallet{&from, &to} {
		id := fromWalletID
		if w == &to {
			id = toWalletID
		}
		err := dbtx.QueryRow(ctx, `SELECT id, user_id, currency FROM wallets WHERE id = $1`, id).Scan(&w.ID, &w.UserID, &w.Currency)
		if errors.Is(err, pgx.ErrNoRows) {
			return Transaction{}, ErrNotFound
		}
		if err != nil {
			return Transaction{}, fmt.Errorf("load wallet: %w", err)
		}
	}
	if err := check(from, to); err != nil {
		return Transaction{}, err
	}

	// Deadlock prevention: always lock wallets in a fixed (lexicographic)
	// order, never in caller-supplied "from, to" order.
	firstID, secondID := fromWalletID, toWalletID
	firstDelta, secondDelta := -amountOut, amountIn
	if toWalletID < fromWalletID {
		firstID, secondID = toWalletID, fromWalletID
		firstDelta, secondDelta = amountIn, -amountOut
	}
	if _, _, err := lockAndAdjust(ctx, dbtx, firstID, firstDelta); err != nil {
		return Transaction{}, err
	}
	if _, _, err := lockAndAdjust(ctx, dbtx, secondID, secondDelta); err != nil {
		return Transaction{}, err
	}

	// Both rows are locked+updated; plain reads get the post-move balances.
	fromBalance, err := currentBalance(ctx, dbtx, fromWalletID)
	if err != nil {
		return Transaction{}, err
	}
	toBalance, err := currentBalance(ctx, dbtx, toWalletID)
	if err != nil {
		return Transaction{}, err
	}

	outRecord, err := insertLedgerRow(ctx, dbtx, fromWalletID, kind+"_out", amountOut, fromBalance, &toWalletID, idemKey)
	if err != nil {
		return Transaction{}, err
	}
	if _, err := insertLedgerRow(ctx, dbtx, toWalletID, kind+"_in", amountIn, toBalance, &fromWalletID, idemKey); err != nil {
		return Transaction{}, err
	}
	if from.Currency == to.Currency {
		err = postJournal(ctx, dbtx, outRecord.ID, from.Currency,
			entry{walletAccount(fromWalletID), -amountOut}, entry{walletAccount(toWalletID), amountIn})
	} else {
		// A conversion is two balanced legs: the FX desk takes the source
		// currency and pays out the target currency.
		err = postJournal(ctx, dbtx, outRecord.ID, from.Currency,
			entry{walletAccount(fromWalletID), -amountOut}, entry{"system:fx_liquidity:" + from.Currency, amountOut})
		if err == nil {
			err = postJournal(ctx, dbtx, outRecord.ID, to.Currency,
				entry{"system:fx_liquidity:" + to.Currency, -amountIn}, entry{walletAccount(toWalletID), amountIn})
		}
	}
	if err != nil {
		return Transaction{}, err
	}
	if err := enqueueTxEvent(ctx, dbtx, outRecord); err != nil {
		return Transaction{}, err
	}
	if err := dbtx.Commit(ctx); err != nil {
		return Transaction{}, fmt.Errorf("commit %s: %w", kind, err)
	}
	return outRecord, nil
}

func (r *WalletRepository) ListTransactions(ctx context.Context, walletID string) ([]Transaction, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id, wallet_id, type, amount_cents, balance_after_cents, counterparty_wallet_id, created_at
		 FROM wallet_transactions WHERE wallet_id = $1 ORDER BY created_at DESC LIMIT 200`,
		walletID,
	)
	if err != nil {
		return nil, fmt.Errorf("list transactions: %w", err)
	}
	defer rows.Close()

	var txs []Transaction
	for rows.Next() {
		var t Transaction
		if err := rows.Scan(&t.ID, &t.WalletID, &t.Type, &t.AmountCents, &t.BalanceAfterCents, &t.CounterpartyWalletID, &t.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan transaction: %w", err)
		}
		txs = append(txs, t)
	}
	return txs, rows.Err()
}

// lockAndAdjust takes a row lock on wallet id, applies delta (positive or
// negative) and persists the new balance, all still inside the caller's
// transaction. Returns ErrInsufficientFunds if a debit would take the
// balance below what card authorizations hold (credits always pass).
func lockAndAdjust(ctx context.Context, dbtx pgx.Tx, walletID string, delta int64) (int64, string, error) {
	var current, held int64
	var currency string
	err := dbtx.QueryRow(ctx, `SELECT balance_cents, held_cents, currency FROM wallets WHERE id = $1 FOR UPDATE`, walletID).Scan(&current, &held, &currency)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, "", ErrNotFound
		}
		return 0, "", fmt.Errorf("lock wallet: %w", err)
	}

	newBalance := current + delta
	if delta < 0 && newBalance < held {
		return 0, "", ErrInsufficientFunds
	}

	if _, err := dbtx.Exec(ctx, `UPDATE wallets SET balance_cents = $1 WHERE id = $2`, newBalance, walletID); err != nil {
		return 0, "", fmt.Errorf("update balance: %w", err)
	}
	return newBalance, currency, nil
}

type entry struct {
	account string
	amount  int64
}

func walletAccount(id string) string { return "wallet:" + id }

// counterAccount names the system account on the other side of a deposit
// or withdrawal, from who asked for it (the idempotency key namespace).
// ponytail: derived from the key prefix; an explicit "purpose" field on
// the RPC is the upgrade once callers multiply.
func counterAccount(idemKey, currency string) string {
	prefix, _, _ := strings.Cut(idemKey, ":")
	switch prefix {
	case "payment", "payout", "payout-reversal":
		return "system:psp_clearing:" + currency
	case "invoice":
		return "system:billing_revenue:" + currency
	case "card-capture":
		return "system:card_settlement:" + currency
	case "transit", "transit-return":
		return "system:transit:" + currency
	}
	return "system:external:" + currency
}

// postJournal writes one balanced set of entries in one currency. The
// deferred trigger re-checks the balance at COMMIT, so a bug here fails
// the whole money movement instead of corrupting the books.
func postJournal(ctx context.Context, dbtx pgx.Tx, journalID, currency string, entries ...entry) error {
	accounts := make([]string, len(entries))
	amounts := make([]int64, len(entries))
	for i, e := range entries {
		accounts[i], amounts[i] = e.account, e.amount
	}
	_, err := dbtx.Exec(ctx,
		`INSERT INTO ledger_entries (journal_id, account, currency, amount_cents)
		 SELECT $1, a, $2, v FROM unnest($3::text[], $4::bigint[]) AS t(a, v)`,
		journalID, currency, accounts, amounts)
	if err != nil {
		return fmt.Errorf("post journal: %w", err)
	}
	return nil
}

func currentBalance(ctx context.Context, dbtx pgx.Tx, walletID string) (int64, error) {
	var balance int64
	if err := dbtx.QueryRow(ctx, `SELECT balance_cents FROM wallets WHERE id = $1`, walletID).Scan(&balance); err != nil {
		return 0, fmt.Errorf("read balance: %w", err)
	}
	return balance, nil
}

// lockForReplay takes the wallet row locks before the idempotency lookup,
// so a concurrent request with the same key waits for the first one and
// then sees its ledger row (returning its result) instead of both missing
// it and the second failing on the unique index. Locks in id order, like
// lockAndAdjust, so it cannot deadlock with it.
func lockForReplay(ctx context.Context, dbtx pgx.Tx, idemKey string, walletIDs ...string) error {
	if idemKey == "" {
		return nil
	}
	sort.Strings(walletIDs)
	for _, id := range walletIDs {
		var one int
		err := dbtx.QueryRow(ctx, `SELECT 1 FROM wallets WHERE id = $1 FOR UPDATE`, id).Scan(&one)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("lock wallet: %w", err)
		}
	}
	return nil
}

// findExistingTx returns the earlier result of a replayed request. A key
// that was used for another operation type or amount is an error, never a
// silent "already done": otherwise a key chosen by one caller could make a
// different caller's operation look completed without moving any money.
func findExistingTx(ctx context.Context, q queryRower, walletID, idemKey, txType string, amountCents int64) (Transaction, bool, error) {
	if idemKey == "" {
		return Transaction{}, false, nil
	}
	var t Transaction
	err := q.QueryRow(ctx,
		`SELECT id, wallet_id, type, amount_cents, balance_after_cents, counterparty_wallet_id, created_at
		 FROM wallet_transactions WHERE wallet_id = $1 AND idempotency_key = $2`,
		walletID, idemKey,
	).Scan(&t.ID, &t.WalletID, &t.Type, &t.AmountCents, &t.BalanceAfterCents, &t.CounterpartyWalletID, &t.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Transaction{}, false, nil
		}
		return Transaction{}, false, fmt.Errorf("check idempotency: %w", err)
	}
	if t.Type != txType || t.AmountCents != amountCents {
		return Transaction{}, false, fmt.Errorf("%w (was %s of %d)", ErrIdempotencyReuse, t.Type, t.AmountCents)
	}
	return t, true, nil
}

func insertLedgerRow(ctx context.Context, dbtx pgx.Tx, walletID, txType string, amountCents, balanceAfter int64, counterparty *string, idemKey string) (Transaction, error) {
	var key *string
	if idemKey != "" {
		key = &idemKey
	}

	var t Transaction
	err := dbtx.QueryRow(ctx,
		`INSERT INTO wallet_transactions (wallet_id, type, amount_cents, balance_after_cents, counterparty_wallet_id, idempotency_key)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 RETURNING id, wallet_id, type, amount_cents, balance_after_cents, counterparty_wallet_id, created_at`,
		walletID, txType, amountCents, balanceAfter, counterparty, key,
	).Scan(&t.ID, &t.WalletID, &t.Type, &t.AmountCents, &t.BalanceAfterCents, &t.CounterpartyWalletID, &t.CreatedAt)
	if err != nil {
		return Transaction{}, fmt.Errorf("insert ledger row: %w", err)
	}
	return t, nil
}

func enqueueTxEvent(ctx context.Context, dbtx pgx.Tx, t Transaction) error {
	// Amounts are minor units of the wallet's currency: consumers must not
	// add them up across currencies.
	var currency string
	if err := dbtx.QueryRow(ctx, `SELECT currency FROM wallets WHERE id = $1`, t.WalletID).Scan(&currency); err != nil {
		return fmt.Errorf("wallet currency: %w", err)
	}
	return outbox.Enqueue(ctx, dbtx, eventSource, events.TypeWalletTxCompleted, t.WalletID, events.WalletTxCompletedPayload{
		WalletID:      t.WalletID,
		Currency:      currency,
		Type:          t.Type,
		AmountCents:   t.AmountCents,
		BalanceCents:  t.BalanceAfterCents,
		TransactionID: t.ID,
	})
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
