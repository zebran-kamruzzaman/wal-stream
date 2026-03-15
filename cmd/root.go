package cmd

import (
	"os"

	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

var logger *zap.Logger

var rootCmd = &cobra.Command{
	Use:   "wal-stream",
	Short: "Stream Postgres WAL changes to any sink",
}

func Execute() {
	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}

func init() {
	logger, _ = zap.NewProduction()
	rootCmd.AddCommand(startCmd)
}
