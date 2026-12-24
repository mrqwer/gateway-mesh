// Package walletdbtest gives tests a fresh, migrated wallet database.
package walletdbtest

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	migrations "github.com/mrqwer/gateway-mesh/migrations/wallet"
	"github.com/mrqwer/gateway-mesh/pkg/db"
)

// Pool creates a database on TEST_POSTGRES_URL (skips the test when unset)
// and drops it when the test ends.
func Pool(t *testing.T) *pgxpool.Pool {
	t.Helper()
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
