package repository

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	migrations "github.com/mrqwer/gateway-mesh/migrations/wallet"
	"github.com/mrqwer/gateway-mesh/pkg/db"
)

// testPool creates a throwaway migrated wallet database.
// TEST_POSTGRES_URL=postgres://postgres:password@localhost:5432 (superuser)
func testPool(t *testing.T) *pgxpool.Pool {
	base := os.Getenv("TEST_POSTGRES_URL")
	if base == "" {
		t.Skip("TEST_POSTGRES_URL not set")
	}
	ctx := context.Background()
	name := "wallet_test_" + uuid.NewString()[:8]
	url := base + "/" + name + "?sslmode=disable"
	t.Cleanup(func() {
		if admin, err := pgx.Connect(ctx, base+"/postgres?sslmode=disable"); err == nil {
			_, _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
			_ = admin.Close(ctx)
		}
	})
	if err := db.EnsureDatabase(ctx, url); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(url, migrations.FS); err != nil {
		t.Fatal(err)
	}
	pool, err := db.Connect(ctx, url, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestDoubleEntry_BooksBalance(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	r := NewWalletRepository(pool)
	alice, bob := uuid.NewString(), uuid.NewString()
	aUSD, _ := r.Create(ctx, alice, "USD")
	aKZT, _ := r.Create(ctx, alice, "KZT")
	bUSD, _ := r.Create(ctx, bob, "USD")

	steps := []func() error{
		func() error { _, err := r.Deposit(ctx, aUSD.ID, 10000, "payment:p1"); return err },
		func() error { _, err := r.Withdraw(ctx, aUSD.ID, 1500, "invoice:i1"); return err },
		func() error { _, err := r.Transfer(ctx, aUSD.ID, bUSD.ID, 2500, "client:t1"); return err },
		func() error {
			_, err := r.Exchange(ctx, aUSD.ID, aKZT.ID, alice, "USD", "KZT", 1000, 467650, "fx:q1")
			return err
		},
		func() error { _, err := r.Withdraw(ctx, bUSD.ID, 500, "payout:o1"); return err },
	}
	for i, step := range steps {
		if err := step(); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}

	balances := map[string]int64{}
	rows, _ := pool.Query(ctx, `SELECT account, sum(amount_cents)::bigint FROM ledger_entries GROUP BY account`)
	var acct string
	var sum int64
	if _, err := pgx.ForEachRow(rows, []any{&acct, &sum}, func() error { balances[acct] = sum; return nil }); err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{
		"wallet:" + aUSD.ID:          10000 - 1500 - 2500 - 1000,
		"wallet:" + bUSD.ID:          2500 - 500,
		"wallet:" + aKZT.ID:          467650,
		"system:psp_clearing:USD":    -10000 + 500,
		"system:billing_revenue:USD": 1500,
		"system:fx_liquidity:USD":    1000,
		"system:fx_liquidity:KZT":    -467650,
	}
	for a, v := range want {
		if balances[a] != v {
			t.Errorf("%s = %d, want %d", a, balances[a], v)
		}
	}
	for _, w := range []Wallet{aUSD, aKZT, bUSD} {
		got, _ := r.GetByID(ctx, w.ID)
		if got.BalanceCents != balances["wallet:"+w.ID] {
			t.Errorf("wallet %s balance %d, entries %d", w.Currency, got.BalanceCents, balances["wallet:"+w.ID])
		}
	}

	// The database refuses unbalanced books and edits of history.
	tx, _ := pool.Begin(ctx)
	_, _ = tx.Exec(ctx, `INSERT INTO ledger_entries (journal_id, account, currency, amount_cents) VALUES (gen_random_uuid(), 'wallet:x', 'USD', 100)`)
	if err := tx.Commit(ctx); err == nil || !strings.Contains(err.Error(), "does not balance") {
		t.Fatalf("unbalanced journal committed: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE ledger_entries SET amount_cents = amount_cents * 2`); err == nil {
		t.Fatal("ledger entries were editable")
	}
}
