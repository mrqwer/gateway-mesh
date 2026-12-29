package shard

import (
	"testing"

	"github.com/google/uuid"
)

func TestWalletIDCarriesItsShard(t *testing.T) {
	for _, l := range []int{0, 1, 15, 16, 2047, 4095} {
		id := NewID(l)
		u := uuid.MustParse(id)
		if u.Version() != 8 || u.Variant() != uuid.RFC4122 {
			t.Fatalf("%s: version %d variant %v", id, u.Version(), u.Variant())
		}
		if got, ok := LogicalOf(id); !ok || got != l {
			t.Fatalf("logical %d -> %s -> %d", l, id, got)
		}
	}
	if _, ok := LogicalOf(uuid.NewString()); ok {
		t.Fatal("a legacy v4 id was read as sharded")
	}
	if Even(8).OfWallet(uuid.NewString()) != 0 {
		t.Fatal("legacy wallets must stay in shard 0")
	}
}

func TestMapUsesContiguousBalancedRanges(t *testing.T) {
	m := Even(3)
	count := make([]int, 3)
	prev := 0
	for l := 0; l < Logical; l++ {
		p := m.Physical(l)
		if p < prev {
			t.Fatalf("logical %d went back to %d: ranges must be contiguous", l, p)
		}
		prev = p
		count[p]++
	}
	for p, c := range count {
		if c < Logical/3-1 || c > Logical/3+1 {
			t.Fatalf("physical %d got %d logical shards", p, c)
		}
	}
	// Users spread evenly over logical shards.
	users := make([]int, 2)
	for i := 0; i < 10000; i++ {
		users[Even(2).Physical(ForUser(uuid.NewString()))]++
	}
	if users[0] < 4700 || users[1] < 4700 {
		t.Fatalf("users per shard %v", users)
	}
}

// Doubling by splitting moves half the wallets; the old formula
// (logical*N/4096) moved three quarters.
func TestSplitMovesOnlyTheNewHalves(t *testing.T) {
	split, err := ParseMap("0=0,1024=2,2048=1,3072=3", 4)
	if err != nil {
		t.Fatal(err)
	}
	moves := Even(2).Moves(split)
	want := []Move{{1024, 2048, 0, 2}, {3072, 4096, 1, 3}}
	if len(moves) != 2 || moves[0] != want[0] || moves[1] != want[1] {
		t.Fatalf("moves %v, want %v", moves, want)
	}
	if split.String() != "0=0,1024=2,2048=1,3072=3" || Even(2).String() != "0=0,2048=1" {
		t.Fatal("String")
	}
	for _, bad := range []string{"1=0", "0=0,0=1", "0=0,10=5", "0=0", "0=0,x=1"} {
		if _, err := ParseMap(bad, 2); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
