package replication

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const pgErrDuplicateObject = "42710"

// ensureSlot creates a logical replication slot using pgoutput.
// If the slot already exists it returns nil and we resume from the stored LSN.
// pgoutput is built into Postgres 10+ and requires no extensions.
func ensureSlot(ctx context.Context, pool *pgxpool.Pool, slotName string) error {
	_, err := pool.Exec(ctx,
		"SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
		slotName,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgErrDuplicateObject {
			return nil // slot exists, resume from stored LSN
		}
		return fmt.Errorf("create replication slot: %w", err)
	}
	return nil
}
