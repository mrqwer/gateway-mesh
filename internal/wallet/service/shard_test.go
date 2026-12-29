package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/wallet/repository"
	"github.com/mrqwer/gateway-mesh/internal/wallet/shard"
	"github.com/mrqwer/gateway-mesh/internal/wallet/walletdbtest"
)

// userOn finds a user id whose wallets land on physical shard want.
func userOn(m shard.Map, want int) string {
	for {
		if u := uuid.NewString(); m.Physical(shard.ForUser(u)) == want {
			return u
		}
	}
}

func TestCrossShardTransfer(t *testing.T) {
	ctx := context.Background()
	p0, p1 := walletdbtest.Pool(t), walletdbtest.Pool(t)
	r0, r1 := repository.NewWalletRepository(p0), repository.NewWalletRepository(p1)
	s := NewWalletService([]*repository.WalletRepository{r0, r1}, shard.Even(2), RiskPolicy{}, zap.NewNop())

	alice, _ := s.CreateWallet(ctx, userOn(s.m, 0), "USD")
	bob, _ := s.CreateWallet(ctx, userOn(s.m, 1), "USD")
	if s.m.OfWallet(alice.ID) != 0 || s.m.OfWallet(bob.ID) != 1 {
		t.Fatal("wallets not on their user's shard")
	}
	if _, err := r1.GetByID(ctx, bob.ID); err != nil {
		t.Fatalf("bob not stored on shard 1: %v", err)
	}
	if _, err := s.Deposit(ctx, alice.ID, 10000, "payment:p1"); err != nil {
		t.Fatal(err)
	}

	// A second wallet of the same user goes to the same shard.
	aliceKZT, _ := s.CreateWallet(ctx, alice.UserID, "KZT")
	if s.m.OfWallet(aliceKZT.ID) != 0 {
		t.Fatal("second wallet of a user on another shard")
	}

	tx, err := s.Transfer(ctx, alice.ID, bob.ID, 3000, "client:t1")
	if err != nil {
		t.Fatal(err)
	}
	// Replay: no second debit, no second credit.
	again, err := s.Transfer(ctx, alice.ID, bob.ID, 3000, "client:t1")
	if err != nil || again.ID != tx.ID {
		t.Fatalf("replay: %v %v", again.ID, err)
	}
	if a, _ := s.GetWallet(ctx, alice.ID); a.BalanceCents != 7000 {
		t.Fatalf("alice %d", a.BalanceCents)
	}
	if b, _ := s.GetWallet(ctx, bob.ID); b.BalanceCents != 3000 {
		t.Fatalf("bob %d", b.BalanceCents)
	}
	if _, err := s.Transfer(ctx, alice.ID, aliceKZT.ID, 100, "client:t2"); err == nil {
		t.Fatal("cross-currency transfer accepted")
	}

	// The credit failed (simulated: undo it as if it never ran) - the loop
	// must redo it exactly once.
	_, err = s.Transfer(ctx, alice.ID, bob.ID, 1000, "client:t3")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p0.Exec(ctx, `UPDATE outgoing_transfers SET status = 'pending' WHERE status = 'delivered'`); err != nil {
		t.Fatal(err)
	}
	loopCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	s.DeliverLoop(100 * time.Millisecond)(loopCtx)
	if b, _ := s.GetWallet(ctx, bob.ID); b.BalanceCents != 4000 {
		t.Fatalf("redelivery credited twice or not at all: bob %d", b.BalanceCents)
	}
	var pending int
	_ = p0.QueryRow(ctx, `SELECT count(*) FROM outgoing_transfers WHERE status = 'pending'`).Scan(&pending)
	if pending != 0 {
		t.Fatalf("%d transfers still pending", pending)
	}

	// A receiver that can never accept (wallet gone): the transfer goes
	// back to the sender instead of retrying forever, exactly once.
	ghost := shard.NewID(shard.ForUser(userOn(s.m, 1)))
	sent, err := r0.SendCrossShard(ctx, alice.ID, ghost, "USD", 500, "client:t4")
	if err != nil {
		t.Fatal(err)
	}
	loopCtx2, cancel2 := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel2()
	s.DeliverLoop(100 * time.Millisecond)(loopCtx2)
	if a, _ := s.GetWallet(ctx, alice.ID); a.BalanceCents != 6000 {
		t.Fatalf("returned transfer not credited back exactly once: alice %d", a.BalanceCents)
	}
	var status string
	_ = p0.QueryRow(ctx, `SELECT status FROM outgoing_transfers WHERE id = $1`, sent.ID).Scan(&status)
	if status != "returned" {
		t.Fatalf("status %q", status)
	}

	// Each shard's books balance on their own; transit nets to zero over
	// the shards once nothing is in flight.
	var t0, t1, b0, b1 int64
	_ = p0.QueryRow(ctx, `SELECT coalesce(sum(amount_cents),0) FROM ledger_entries WHERE account LIKE 'system:transit:%'`).Scan(&t0)
	_ = p1.QueryRow(ctx, `SELECT coalesce(sum(amount_cents),0) FROM ledger_entries WHERE account LIKE 'system:transit:%'`).Scan(&t1)
	_ = p0.QueryRow(ctx, `SELECT coalesce(sum(amount_cents),0) FROM ledger_entries`).Scan(&b0)
	_ = p1.QueryRow(ctx, `SELECT coalesce(sum(amount_cents),0) FROM ledger_entries`).Scan(&b1)
	if t0+t1 != 0 || b0 != 0 || b1 != 0 || t0 != 4000 {
		t.Fatalf("transit %d+%d, books %d / %d", t0, t1, b0, b1)
	}

	// Holds live with their wallet and route by their id.
	h, err := s.CreateHold(ctx, bob.ID, 500, "card-auth:x", time.Minute)
	if err != nil || s.m.OfWallet(h.ID) != 1 {
		t.Fatalf("hold %v on shard %d", err, s.m.OfWallet(h.ID))
	}
	if _, _, err := s.CaptureHold(ctx, h.ID, 500); err != nil {
		t.Fatal(err)
	}
}
