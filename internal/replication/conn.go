package replication

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func openConnections(ctx context.Context, dsn string) (*pgxpool.Pool, *pgconn.PgConn, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("regular connection: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("ping failed: %w", err)
	}

	// Append replication=database correctly whether or not
	// the DSN already has query parameters
	var replDSN string
	if strings.Contains(dsn, "?") {
		replDSN = dsn + "&replication=database"
	} else {
		replDSN = dsn + "?replication=database"
	}

	replConn, err := pgconn.Connect(ctx, replDSN)
	if err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("replication connection: %w", err)
	}

	return pool, replConn, nil
}
