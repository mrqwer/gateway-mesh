package repository

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestHolds_AuthorizeCaptureExpire(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	r := NewWalletRepository(pool)
	w, _ := r.Create(ctx, "", uuid.NewString(), "USD")
	if _, err := r.Deposit(ctx, w.ID, 10000, "seed"); err != nil {
		t.Fatal(err)
	}
	soon := time.Now().Add(time.Hour)
	get := func() Wallet { got, _ := r.GetByID(ctx, w.ID); return got }

	// A hold reduces what can be spent, not the balance; retries are one hold.
	h1, err := r.CreateHold(ctx, "", w.ID, 6000, "card-auth:a1", soon)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := r.CreateHold(ctx, "", w.ID, 6000, "card-auth:a1", soon); again.ID != h1.ID {
		t.Fatal("retried authorization created a second hold")
	}
	if g := get(); g.BalanceCents != 10000 || g.AvailableCents() != 4000 {
		t.Fatalf("after hold: %+v", g)
	}
	if _, err := r.Withdraw(ctx, w.ID, 5000, "w1"); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("withdraw spent held money: %v", err)
	}
	if _, err := r.CreateHold(ctx, "", w.ID, 5000, "card-auth:a2", soon); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("second hold over available: %v", err)
	}

	// Partial capture (merchant shipped less): the rest is freed.
	tx, forced, err := r.CaptureHold(ctx, h1.ID, 4500)
	if err != nil || forced {
		t.Fatal(err, forced)
	}
	if again, _, err := r.CaptureHold(ctx, h1.ID, 4500); err != nil || again.ID != tx.ID {
		t.Fatalf("re-capture: %v", err)
	}
	if _, err := r.ReleaseHold(ctx, h1.ID); !errors.Is(err, ErrHoldCaptured) {
		t.Fatalf("released a captured hold: %v", err)
	}
	if g := get(); g.BalanceCents != 5500 || g.HeldCents != 0 {
		t.Fatalf("after capture: %+v", g)
	}

	// Expired hold, money spent meanwhile, then the merchant captures late:
	// the network capture is honored and the wallet goes negative.
	h2, _ := r.CreateHold(ctx, "", w.ID, 5000, "card-auth:a3", time.Now().Add(-time.Second))
	if n, err := r.ExpireHolds(ctx, 10); err != nil || n != 1 {
		t.Fatalf("expired %d: %v", n, err)
	}
	if _, err := r.Withdraw(ctx, w.ID, 5000, "w2"); err != nil {
		t.Fatal(err)
	}
	if _, forced, err := r.CaptureHold(ctx, h2.ID, 5000); err != nil || !forced {
		t.Fatalf("late capture: forced=%v %v", forced, err)
	}
	if g := get(); g.BalanceCents != -4500 {
		t.Fatalf("after forced capture: %+v", g)
	}

	// Outside a forced capture the database itself refuses an overdraft.
	if _, err := pool.Exec(ctx, `UPDATE wallets SET balance_cents = -9999 WHERE id = $1`, w.ID); err == nil {
		t.Fatal("database allowed a negative balance")
	}
	// A deposit pays the debt back first.
	if _, err := r.Deposit(ctx, w.ID, 5000, "repay"); err != nil {
		t.Fatal(err)
	}
	if g := get(); g.BalanceCents != 500 {
		t.Fatalf("after repay: %+v", g)
	}
	var sum int64
	_ = pool.QueryRow(ctx, `SELECT sum(amount_cents) FROM ledger_entries WHERE account = $1`, "wallet:"+w.ID).Scan(&sum)
	if sum != 500 {
		t.Fatalf("ledger says %d, balance 500", sum)
	}
}
