// Package shard routes wallets to databases.
//
// One Postgres primary takes every wallet write, so it is the ceiling of
// the whole platform. Wallets are therefore spread over physical shards
// (separate databases, in production separate Postgres clusters; each
// with its wallet pods is a "cell"):
//
//   - There are Logical = 4096 logical shards, fixed forever. A user's
//     logical shard is a hash of the user id, so all of a user's wallets
//     share a shard and an exchange between them stays one transaction.
//   - The logical shard is written into the wallet id itself (and into
//     the ids of its holds), a UUIDv8
//     (RFC 9562's custom version), so routing a request needs no lookup
//     table and no extra hop.
//   - Logical shards map to physical databases by contiguous ranges, an
//     explicit map (WALLET_SHARD_MAP). Growing splits a range: a new
//     database takes half of one existing range and nothing else moves
//     (copy, catch up, switch the map); nothing is rehashed.
//   - Wallets created before sharding have UUIDv4 ids and live in the
//     original database, physical shard 0 (the legacy cell).
//
// Sizing: 4096 logical shards allow up to 4096 databases. If one primary
// sustains ~5k money movements per second (an assumption to measure on
// real hardware, not a number from this laptop), 64 databases carry
// ~300k/s, above the published peaks of the largest card networks.
package shard

import (
	"crypto/rand"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// Logical is the number of logical shards. Never change it: it is part of
// every wallet id.
const Logical = 4096

// ForUser is the user's logical shard.
func ForUser(userID string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(userID))
	return int(h.Sum32() % Logical)
}

// NewID returns a fresh UUIDv8 carrying the logical shard in its
// first 12 bits.
func NewID(logical int) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[0] = byte(logical >> 4)
	b[1] = byte(logical&0xf)<<4 | b[1]&0x0f
	b[6] = 0x80 | b[6]&0x0f // version 8
	b[8] = 0x80 | b[8]&0x3f // RFC 9562 variant
	return uuid.UUID(b).String()
}

// LogicalOf reads the logical shard from a wallet id; ok is false for
// legacy (non-v8) ids and for anything that is not a UUID.
func LogicalOf(walletID string) (int, bool) {
	id, err := uuid.Parse(walletID)
	if err != nil || id.Version() != 8 {
		return 0, false
	}
	return int(id[0])<<4 | int(id[1]>>4), true
}

// Map assigns logical shards to databases by contiguous ranges: range i
// starts at starts[i] and lives in dbs[i].
//
// Explicit, not physical = logical*N/4096: with the formula, going from
// 2 to 4 databases shifts every boundary and moves 75% of all wallets;
// splitting ranges moves only the halves that go to the new databases.
type Map struct{ starts, dbs []int }

// Even is n equal ranges in order, the map to start with.
func Even(n int) Map {
	m := Map{}
	for i := 0; i < n; i++ {
		m.starts = append(m.starts, i*Logical/n)
		m.dbs = append(m.dbs, i)
	}
	return m
}

// ParseMap reads "start=db,..." (e.g. "0=0,1024=2,2048=1,3072=3", the
// result of splitting both halves of Even(2) onto new databases 2 and 3)
// for n databases: starts ascending from 0, every database used.
func ParseMap(spec string, n int) (Map, error) {
	m := Map{}
	used := make([]bool, n)
	for _, part := range strings.Split(spec, ",") {
		a, b, ok := strings.Cut(strings.TrimSpace(part), "=")
		start, err1 := strconv.Atoi(a)
		db, err2 := strconv.Atoi(b)
		if !ok || err1 != nil || err2 != nil || db < 0 || db >= n || start < 0 || start >= Logical ||
			(len(m.starts) == 0) != (start == 0) || (len(m.starts) > 0 && start <= m.starts[len(m.starts)-1]) {
			return Map{}, fmt.Errorf("bad shard map entry %q (want start=db, starts ascending from 0, db < %d)", part, n)
		}
		m.starts, m.dbs = append(m.starts, start), append(m.dbs, db)
		used[db] = true
	}
	for db, u := range used {
		if !u {
			return Map{}, fmt.Errorf("database %d holds no range", db)
		}
	}
	return m, nil
}

func (m Map) String() string {
	parts := make([]string, len(m.starts))
	for i := range m.starts {
		parts[i] = fmt.Sprintf("%d=%d", m.starts[i], m.dbs[i])
	}
	return strings.Join(parts, ",")
}

// Physical is the database index of a logical shard.
func (m Map) Physical(logical int) int {
	return m.dbs[sort.SearchInts(m.starts, logical+1)-1]
}

// OfWallet is the database index holding a wallet: legacy ids are in 0.
func (m Map) OfWallet(walletID string) int {
	if l, ok := LogicalOf(walletID); ok {
		return m.Physical(l)
	}
	return 0
}

// Move is a run of logical shards [From, To) changing database.
type Move struct{ From, To, FromDB, ToDB int }

// Moves lists what changes database between m and next: the reshard plan.
func (m Map) Moves(next Map) []Move {
	var out []Move
	for l := 0; l < Logical; l++ {
		a, b := m.Physical(l), next.Physical(l)
		if a == b {
			continue
		}
		if n := len(out); n > 0 && out[n-1].To == l && out[n-1].FromDB == a && out[n-1].ToDB == b {
			out[n-1].To++
			continue
		}
		out = append(out, Move{From: l, To: l + 1, FromDB: a, ToDB: b})
	}
	return out
}
