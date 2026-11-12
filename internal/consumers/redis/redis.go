// Package redis provides a Redis-backed consumer.TradeWriter that keeps the
// latest trade per symbol in a hash. It supports both single and batched writes,
// committing batches atomically through a Redis transaction.
package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/consumers"
	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	goredis "github.com/redis/go-redis/v9"
)

// Config configures the Redis writer.
type Config struct {
	Addr      string
	Password  string
	DB        int
	KeyPrefix string
}

// Writer writes the latest trade per symbol to Redis.
type Writer struct {
	client    goredis.UniversalClient
	keyPrefix string
}

var _ consumers.TradeWriter = (*Writer)(nil)
var _ consumers.BatchTradeWriter = (*Writer)(nil)

// NewWriter opens a Redis client from cfg.
func NewWriter(cfg Config) (*Writer, error) {
	if cfg.Addr == "" {
		return nil, errors.New("redis: no address configured")
	}
	client := goredis.NewClient(&goredis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})
	return NewWriterWithClient(client, cfg.KeyPrefix), nil
}

// NewWriterWithClient builds a Writer around an existing client. It is useful
// for tests and for callers that manage the client lifecycle.
func NewWriterWithClient(client goredis.UniversalClient, keyPrefix string) *Writer {
	if keyPrefix == "" {
		keyPrefix = "apex:"
	}
	return &Writer{client: client, keyPrefix: keyPrefix}
}

// WriteTrade stores the trade fields in a per-symbol hash.
func (w *Writer) WriteTrade(ctx context.Context, trade *marketdatav1.Trade) error {
	symbol := trade.GetSymbol()
	if symbol == "" {
		return errors.New("redis: trade has empty symbol")
	}
	if err := w.commit(ctx, []*marketdatav1.Trade{trade}); err != nil {
		return fmt.Errorf("redis: write trade %q: %w", symbol, err)
	}
	return nil
}

// WriteTrades stores every trade in the batch in per-symbol hashes. The writes
// are committed atomically in a single transaction, so either the whole batch
// is applied or the error from the failed transaction is returned. The batch is
// validated up front and nothing is written if any trade is invalid.
func (w *Writer) WriteTrades(ctx context.Context, trades []*marketdatav1.Trade) error {
	if len(trades) == 0 {
		return nil
	}
	for _, trade := range trades {
		if trade.GetSymbol() == "" {
			return errors.New("redis: trade has empty symbol")
		}
	}
	if err := w.commit(ctx, trades); err != nil {
		return fmt.Errorf("redis: write %d trades: %w", len(trades), err)
	}
	return nil
}

// commit queues an HSet per trade and executes them in a single MULTI/EXEC
// transaction. It returns the first command error from the transaction.
func (w *Writer) commit(ctx context.Context, trades []*marketdatav1.Trade) error {
	pipe := w.client.TxPipeline()
	for _, trade := range trades {
		symbol := trade.GetSymbol()

		timestamp := time.Now().UTC()
		if ts := trade.GetTimestamp(); ts != nil {
			timestamp = ts.AsTime().UTC()
		}

		key := w.keyPrefix + "trades:last:" + symbol
		pipe.HSet(ctx, key,
			"symbol", symbol,
			"price", trade.GetPrice(),
			"quantity", trade.GetQuantity(),
			"timestamp", timestamp.UnixNano(),
		)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	return nil
}

// Ping verifies connectivity to Redis.
func (w *Writer) Ping(ctx context.Context) error {
	return w.client.Ping(ctx).Err()
}

// Close releases the underlying client.
func (w *Writer) Close() error {
	return w.client.Close()
}
