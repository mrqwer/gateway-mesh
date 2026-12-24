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
//   - Logical shards map to physical databases by contiguous ranges.
//     Growing from N to M databases moves whole ranges (copy, catch up,
//     switch the map); nothing is rehashed.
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
	"hash/fnv"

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

// Map assigns logical shards to N physical databases by ranges.
type Map struct{ N int }

// Physical is the database index of a logical shard.
func (m Map) Physical(logical int) int { return logical * m.N / Logical }

// OfWallet is the database index holding a wallet: legacy ids are in 0.
func (m Map) OfWallet(walletID string) int {
	if l, ok := LogicalOf(walletID); ok {
		return m.Physical(l)
	}
	return 0
}
