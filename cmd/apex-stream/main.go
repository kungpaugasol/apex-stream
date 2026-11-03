package main

import (
	"os"

	"github.com/kungpaugasol/apex-stream/internal/apex"
	"github.com/kungpaugasol/apex-stream/internal/config"
	"github.com/kungpaugasol/apex-stream/internal/logging"
)

func main() {
	cfg := config.Load()
	logger := logging.Init(cfg.LogLevel, cfg.LogFormat)

	logger.Info("starting apex-stream", "host", cfg.Host, "port", cfg.Port)
	if err := apex.Serve(cfg, logger); err != nil {
		logger.Error("server failed", "err", err)
		os.Exit(1)
	}
}
