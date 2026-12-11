package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/kungpaugasol/apex-stream/internal/config"
	"github.com/kungpaugasol/apex-stream/internal/ingest"
	"github.com/kungpaugasol/apex-stream/internal/ingest/kafka"
	"github.com/kungpaugasol/apex-stream/internal/logging"
	"github.com/kungpaugasol/apex-stream/internal/metrics"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ingest-worker:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := config.Load()
	logger := logging.Init(cfg.LogLevel, cfg.LogFormat)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := metrics.Serve(ctx, cfg.MetricsAddr, logger); err != nil {
			logger.Error("metrics server", "err", err)
		}
	}()

	publisher, err := kafka.NewPublisherWithRunID(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaRunID)
	if err != nil {
		return fmt.Errorf("create kafka publisher: %w", err)
	}

	feed, source, err := openFeed(ctx, cfg)
	if err != nil {
		_ = publisher.Close()
		return err
	}

	logger.Info("starting ingestion worker",
		"source", source,
		"topic", cfg.KafkaTopic,
		"brokers", cfg.KafkaBrokers,
		"run_id", publisher.RunID(),
	)

	worker := ingest.NewWorker(feed, publisher,
		ingest.WithSource(source),
		ingest.WithTopic(cfg.KafkaTopic),
		ingest.WithBatchSize(cfg.IngestBatch),
		ingest.WithFlushInterval(cfg.IngestFlush),
		ingest.WithLogger(logger),
	)
	if err := worker.Run(ctx); err != nil {
		return err
	}
	logger.Info("ingestion worker stopped", "source", source)
	return nil
}

// openFeed connects to the configured market feed, or reads length-delimited
// protobuf trades from stdin when no feed address is configured.
func openFeed(ctx context.Context, cfg config.Config) (ingest.Feed, string, error) {
	if cfg.FeedAddr == "" {
		return ingest.NewReaderFeed(os.Stdin), "stdin", nil
	}
	feed, err := ingest.DialFeed(ctx, cfg.FeedNetwork, cfg.FeedAddr)
	if err != nil {
		return nil, "", fmt.Errorf("dial feed %s://%s: %w", cfg.FeedNetwork, cfg.FeedAddr, err)
	}
	return feed, cfg.FeedNetwork + "://" + cfg.FeedAddr, nil
}
