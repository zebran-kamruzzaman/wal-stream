package cmd

import (
	"context"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/spf13/cobra"
	"github.com/zebran-kamruzzaman/wal-stream/internal/replication"
	"github.com/zebran-kamruzzaman/wal-stream/internal/sink"
	"github.com/zebran-kamruzzaman/wal-stream/internal/store"
)

var startCmd = &cobra.Command{
	Use:   "start",
	Short: "Start streaming WAL changes",
	RunE:  runStart,
}

var (
	flagPostgresDSN string
	flagTables      string
	flagSink        string
	flagSinkURL     string
	flagSinkChannel string
	flagSinkPath    string
	flagSlotName    string
)

func init() {
	startCmd.Flags().StringVar(&flagPostgresDSN, "postgres", "", "Postgres DSN (required)")
	startCmd.Flags().StringVar(&flagTables, "tables", "*", "Comma-separated table names to watch")
	startCmd.Flags().StringVar(&flagSink, "sink", "stdout", "Sink type: stdout, webhook, redis, file")
	startCmd.Flags().StringVar(&flagSinkURL, "sink-url", "", "URL for webhook or redis sink")
	startCmd.Flags().StringVar(&flagSinkChannel, "sink-channel", "wal-events", "Redis channel name")
	startCmd.Flags().StringVar(&flagSinkPath, "sink-path", "events.jsonl", "File path for file sink")
	startCmd.Flags().StringVar(&flagSlotName, "slot-name", "wal_stream", "Replication slot name")
	startCmd.MarkFlagRequired("postgres")
}

func runStart(cmd *cobra.Command, args []string) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	lsnStore, err := store.New("wal-stream.db")
	if err != nil {
		return err
	}
	defer lsnStore.Close()

	lastLSN, _ := lsnStore.LoadLSN(ctx)

	s, err := buildSink(flagSink)
	if err != nil {
		return err
	}
	defer s.Close()

	tables := map[string]bool{}
	if flagTables != "*" && flagTables != "" {
		for _, t := range strings.Split(flagTables, ",") {
			tables[strings.TrimSpace(t)] = true
		}
	}

	engine, err := replication.New(ctx, replication.Config{
		DSN:      flagPostgresDSN,
		SlotName: flagSlotName,
		Tables:   tables,
		StartLSN: lastLSN,
		Sink:     s,
		Store:    lsnStore,
		Logger:   logger,
	})
	if err != nil {
		return err
	}

	errCh := make(chan error, 1)
	go func() { errCh <- engine.Run(ctx) }()

	select {
	case <-sigCh:
		logger.Info("shutting down")
		cancel()
		return engine.Flush(context.Background(), lsnStore)
	case err := <-errCh:
		return err
	}
}

func buildSink(kind string) (replication.Sink, error) {
	switch kind {
	case "stdout":
		return sink.NewStdout(), nil
	case "webhook":
		return sink.NewWebhook(flagSinkURL), nil
	case "redis":
		return sink.NewRedis(flagSinkURL, flagSinkChannel)
	case "file":
		return sink.NewFile(flagSinkPath)
	default:
		return sink.NewStdout(), nil
	}
}
