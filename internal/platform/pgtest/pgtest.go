// Package pgtest creates a throwaway Postgres database for integration
// tests. Tests that use it are skipped unless TEST_PG_ADMIN_URL is set, for
// example postgres://postgres:secret@localhost:5432/postgres.
package pgtest

import (
	"context"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
)

// NewDB creates an empty database, applies migrations from files/dir, and
// drops the database when the test ends.
func NewDB(t *testing.T, files fs.FS, dir string, maxConns int32) *pgxpool.Pool {
	t.Helper()
	admin := os.Getenv("TEST_PG_ADMIN_URL")
	if admin == "" {
		t.Skip("TEST_PG_ADMIN_URL not set; skipping database test")
	}
	ctx := context.Background()
	name := fmt.Sprintf("test_%d", rand.Uint64()%1_000_000_000_000)

	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	conn.Close(ctx)

	u, err := url.Parse(admin)
	if err != nil {
		t.Fatalf("parse admin url: %v", err)
	}
	u.Path = "/" + name
	pool, err := pg.Connect(ctx, u.String(), maxConns)
	if err != nil {
		t.Fatalf("connect test db: %v", err)
	}
	if err := pg.Migrate(ctx, pool, files, dir); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		c, err := pgx.Connect(context.Background(), admin)
		if err != nil {
			return
		}
		defer c.Close(context.Background())
		_, _ = c.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})
	return pool
}
