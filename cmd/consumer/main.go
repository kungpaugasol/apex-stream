package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/config"
	"github.com/kungpaugasol/apex-stream/internal/consumers"
	"github.com/kungpaugasol/apex-stream/internal/consumers/clickhouse"
	"github.com/kungpaugasol/apex-stream/internal/consumers/kafka"
	"github.com/kungpaugasol/apex-stream/internal/consumers/redis"
	"github.com/kungpaugasol/apex-stream/internal/logging"
	"github.com/kungpaugasol/apex-stream/internal/metrics"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "consumer:", err)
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

	redisWriter, err := redis.NewWriter(redis.Config{
		Addr:      cfg.RedisAddr,
		Password:  cfg.RedisPassword,
		DB:        cfg.RedisDB,
		KeyPrefix: cfg.RedisKeyPrefix,
	})
	if err != nil {
		return fmt.Errorf("create redis writer: %w", err)
	}
	defer func() {
		if err := redisWriter.Close(); err != nil {
			logger.Error("closing redis writer", "err", err)
		}
	}()

	clickhouseWriter, err := clickhouse.NewWriter(clickhouse.Config{
		DSN:             cfg.ClickHouseDSN,
		Table:           cfg.ClickHouseTable,
		MaxOpenConns:    cfg.ClickHouseMaxOpenConns,
		MaxIdleConns:    cfg.ClickHouseMaxIdleConns,
		ConnMaxLifetime: cfg.ClickHouseConnMaxLifetime,
		DialTimeout:     cfg.ClickHouseDialTimeout,
	})
	if err != nil {
		return fmt.Errorf("create clickhouse writer: %w", err)
	}
	defer func() {
		if err := clickhouseWriter.Close(); err != nil {
			logger.Error("closing clickhouse writer", "err", err)
		}
	}()
	if err := clickhouseWriter.EnsureSchema(ctx); err != nil {
		return err
	}
	if err := redisWriter.Ping(ctx); err != nil {
		return fmt.Errorf("ping redis: %w", err)
	}
	logger.Info("connected to stores",
		"redis", cfg.RedisAddr,
		"clickhouse_table", cfg.ClickHouseTable,
	)
	go sampleDuplicateRatio(ctx, clickhouseWriter,
		cfg.ClickHouseDuplicateWindow, cfg.ClickHouseDuplicateInterval, logger)

	consumer, err := kafka.NewConsumer(
		kafka.Config{
			Brokers: cfg.KafkaBrokers,
			Topic:   cfg.KafkaTopic,
			Group:   cfg.KafkaGroup,
		},
		[]consumers.TradeWriter{redisWriter, clickhouseWriter},
		kafka.WithLogger(logger),
	)
	if err != nil {
		return fmt.Errorf("create kafka consumer: %w", err)
	}

	logger.Info("starting consumer",
		"brokers", cfg.KafkaBrokers,
		"topic", cfg.KafkaTopic,
		"group", cfg.KafkaGroup,
		"writers", []string{"redis", "clickhouse"},
	)
	if err := consumer.Run(ctx); err != nil {
		return err
	}
	logger.Info("consumer stopped")
	return nil
}

// sampleDuplicateRatio periodically publishes the ClickHouse replay estimate.
// It never blocks the consume loop: a slow or unavailable store logs at debug
// level and the next tick retries. The gauge is an observability signal, not a
// correctness gate; reconciliation remains the authority on loss.
func sampleDuplicateRatio(ctx context.Context, writer *clickhouse.Writer, window, interval time.Duration, logger *slog.Logger) {
	if interval <= 0 || window <= 0 {
		return
	}
	label := window.String()
	sample := func() {
		sampleCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		ratio, err := writer.DuplicateRatio(sampleCtx, window)
		if err != nil {
			logger.Debug("duplicate ratio sample failed", "err", err)
			return
		}
		metrics.ConsumerDuplicateRatio.WithLabelValues(label).Set(ratio)
	}

	sample()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sample()
		}
	}
}
