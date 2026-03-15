package replication

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"github.com/zebran-kamruzzaman/wal-stream/internal/store"
)

// Config holds everything the Engine needs to start.
type Config struct {
	DSN      string
	SlotName string
	Tables   map[string]bool
	StartLSN uint64
	Sink     Sink // replication.Sink — defined in event.go
	Store    *store.Store
	Logger   *zap.Logger
}

// Engine manages the replication connection and the decode loop.
type Engine struct {
	cfg      Config
	pool     *pgxpool.Pool
	replConn *pgconn.PgConn
	decoder  *Decoder
	lastLSN  pglogrepl.LSN
}

// New opens connections, ensures the replication slot exists,
// and returns a ready Engine. Call Run to start streaming.
func New(ctx context.Context, cfg Config) (*Engine, error) {
	pool, replConn, err := openConnections(ctx, cfg.DSN)
	if err != nil {
		return nil, err
	}

	if err := ensureSlot(ctx, pool, cfg.SlotName); err != nil {
		return nil, err
	}

	cfg.Logger.Info("replication slot ready", zap.String("slot", cfg.SlotName))

	return &Engine{
		cfg:      cfg,
		pool:     pool,
		replConn: replConn,
		decoder:  NewDecoder(),
		lastLSN:  pglogrepl.LSN(cfg.StartLSN),
	}, nil
}

// Run starts the WAL decode loop. Blocks until ctx is cancelled or an error occurs.
func (e *Engine) Run(ctx context.Context) error {
	sysIdent, err := pglogrepl.IdentifySystem(ctx, e.replConn)
	if err != nil {
		return fmt.Errorf("identify system: %w", err)
	}

	startLSN := e.lastLSN
	if startLSN == 0 {
		startLSN = sysIdent.XLogPos
	}

	pluginArgs := []string{
		`proto_version '1'`,
		`publication_names 'wal_stream_pub'`,
	}

	err = pglogrepl.StartReplication(
		ctx,
		e.replConn,
		e.cfg.SlotName,
		startLSN,
		pglogrepl.StartReplicationOptions{PluginArgs: pluginArgs},
	)
	if err != nil {
		return fmt.Errorf("start replication: %w", err)
	}

	e.cfg.Logger.Info("streaming started",
		zap.String("slot", e.cfg.SlotName),
		zap.String("from_lsn", startLSN.String()),
	)

	standbyDeadline := time.Now().Add(10 * time.Second)

	for {
		if ctx.Err() != nil {
			return nil
		}

		// Send keepalive if deadline passed
		if time.Now().After(standbyDeadline) {
			e.sendKeepalive(ctx)
			standbyDeadline = time.Now().Add(10 * time.Second)
		}

		// Use a short timeout context so we loop regularly
		receiveCtx, cancel := context.WithDeadline(ctx, time.Now().Add(500*time.Millisecond))
		rawMsg, err := e.replConn.ReceiveMessage(receiveCtx)
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				return nil // clean shutdown
			}
			// Timeout is normal — just loop and try again
			if strings.Contains(err.Error(), "timeout") ||
				strings.Contains(err.Error(), "deadline") {
				continue
			}
			return fmt.Errorf("receive: %w", err)
		}

		// Handle primary keepalive from Postgres
		if pk, ok := rawMsg.(*pgproto3.CopyData); ok {
			if len(pk.Data) > 0 && pk.Data[0] == 'k' {
				// Primary keepalive message — respond if requested
				if len(pk.Data) >= 9 && pk.Data[8] == 1 {
					e.sendKeepalive(ctx)
				}
				continue
			}
		}

		event, commitLSN, err := e.decoder.Decode(rawMsg)
		if err != nil {
			e.cfg.Logger.Warn("decode error", zap.Error(err))
			continue
		}

		if commitLSN > 0 {
			e.lastLSN = pglogrepl.LSN(commitLSN)
			e.sendKeepalive(ctx)
			if err := e.cfg.Store.SaveLSN(ctx, commitLSN); err != nil {
				e.cfg.Logger.Error("save LSN failed", zap.Error(err))
			}
		}

		if event == nil {
			continue
		}

		if len(e.cfg.Tables) > 0 && !e.cfg.Tables[event.Table] {
			continue
		}

		event.LSN = uint64(e.lastLSN)

		if err := e.cfg.Sink.Send(ctx, *event); err != nil {
			e.cfg.Logger.Error("sink error", zap.Error(err), zap.String("table", event.Table))
		}
	}
}

// Flush saves the current LSN before shutdown.
func (e *Engine) Flush(ctx context.Context, s *store.Store) error {
	if e.lastLSN == 0 {
		return nil
	}
	return s.SaveLSN(ctx, uint64(e.lastLSN))
}

func (e *Engine) sendKeepalive(ctx context.Context) {
	_ = pglogrepl.SendStandbyStatusUpdate(ctx, e.replConn,
		pglogrepl.StandbyStatusUpdate{
			WALWritePosition: e.lastLSN,
			WALFlushPosition: e.lastLSN,
			WALApplyPosition: e.lastLSN,
		},
	)
}
