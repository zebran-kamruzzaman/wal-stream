package store

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"

	_ "modernc.org/sqlite"
)

// Store persists the last acknowledged LSN across restarts.
// This allows wal-stream to resume from where it left off after a crash.
type Store struct {
	db *sql.DB
}

func New(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS state (
			key   TEXT PRIMARY KEY,
			value TEXT
		)
	`)
	if err != nil {
		return nil, fmt.Errorf("create state table: %w", err)
	}

	return &Store{db: db}, nil
}

// SaveLSN persists the last successfully processed LSN.
func (s *Store) SaveLSN(ctx context.Context, lsn uint64) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT OR REPLACE INTO state (key, value) VALUES ('lsn', ?)`,
		strconv.FormatUint(lsn, 10),
	)
	return err
}

// LoadLSN returns the last saved LSN, or 0 on first run.
func (s *Store) LoadLSN(ctx context.Context) (uint64, error) {
	var val string
	err := s.db.QueryRowContext(ctx,
		`SELECT value FROM state WHERE key = 'lsn'`,
	).Scan(&val)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(val, 10, 64)
}

func (s *Store) Close() error {
	return s.db.Close()
}
