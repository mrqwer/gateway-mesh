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
	if (Map{N: 8}).OfWallet(uuid.NewString()) != 0 {
		t.Fatal("legacy wallets must stay in shard 0")
	}
}

func TestMapUsesContiguousBalancedRanges(t *testing.T) {
	m := Map{N: 3}
	count := make([]int, m.N)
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
		if c < Logical/m.N-1 || c > Logical/m.N+1 {
			t.Fatalf("physical %d got %d logical shards", p, c)
		}
	}
	// Users spread evenly over logical shards.
	users := make([]int, 2)
	for i := 0; i < 10000; i++ {
		users[Map{N: 2}.Physical(ForUser(uuid.NewString()))]++
	}
	if users[0] < 4700 || users[1] < 4700 {
		t.Fatalf("users per shard %v", users)
	}
}
