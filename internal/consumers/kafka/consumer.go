// Package kafka consumes market data trades from Kafka and dispatches them to
// downstream consumers.TradeWriter sinks.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/consumers"
	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"github.com/kungpaugasol/apex-stream/internal/metrics"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

// Config configures the Kafka consumer.
type Config struct {
	Brokers []string
	Topic   string
	Group   string
}

// Consumer polls records across the assigned partitions of a topic and
// dispatches decoded trades to the configured writers.
type Consumer struct {
	cfg     Config
	client  *kgo.Client
	lag     lagClient
	writers []consumers.TradeWriter
	logger  *slog.Logger

	polled    atomic.Int64
	committed atomic.Int64
}

// Option configures a Consumer.
type Option func(*Consumer)

// WithWriter adds a downstream writer.
func WithWriter(writer consumers.TradeWriter) Option {
	return func(c *Consumer) {
		if writer != nil {
			c.writers = append(c.writers, writer)
		}
	}
}

// WithLogger sets the logger used by the consumer.
func WithLogger(logger *slog.Logger) Option {
	return func(c *Consumer) {
		if logger != nil {
			c.logger = logger
		}
	}
}

// NewConsumer builds a consumer that reads topic across partitions in group and
// dispatches trades to writers.
func NewConsumer(cfg Config, writers []consumers.TradeWriter, opts ...Option) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}
	if cfg.Topic == "" {
		return nil, errors.New("kafka: no topic configured")
	}
	if cfg.Group == "" {
		return nil, errors.New("kafka: no consumer group configured")
	}

	c := &Consumer{
		cfg:    cfg,
		logger: slog.Default(),
	}
	for _, writer := range writers {
		if writer != nil {
			c.writers = append(c.writers, writer)
		}
	}
	for _, opt := range opts {
		opt(c)
	}
	if len(c.writers) == 0 {
		return nil, errors.New("kafka: no writers configured")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: create consumer: %w", err)
	}
	c.client = client
	c.lag = kadm.NewClient(client)
	return c, nil
}

// Run polls the topic until ctx is cancelled. Records from all assigned
// partitions are decoded and written to every writer concurrently; offsets are
// committed only after all writers succeed for the poll. Undecodable records
// are logged, counted, and skipped so a poison pill cannot block the partition.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.client.Close()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.lag != nil {
		reporter := newLagReporter(c.lag, c.cfg.Group, c.cfg.Topic, c.inflight, c.logger)
		go reporter.Run(runCtx)
	}

	for {
		fetches := c.client.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return nil
		}
		if err := c.handleFetchErrors(fetches.Errors()); err != nil {
			return err
		}

		records := fetches.Records()
		if len(records) == 0 {
			continue
		}

		trades, processed := c.collect(records)
		if err := c.dispatch(ctx, trades); err != nil {
			metrics.ConsumerErrorsTotal.WithLabelValues("write").Inc()
			return err
		}
		if err := c.client.CommitRecords(ctx, processed...); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			metrics.ConsumerErrorsTotal.WithLabelValues("commit").Inc()
			return fmt.Errorf("kafka: commit offsets: %w", err)
		}
		metrics.ConsumerCommittedTotal.WithLabelValues(c.cfg.Group).Add(float64(len(processed)))
		c.committed.Add(int64(len(processed)))
	}
}

func (c *Consumer) handleFetchErrors(fetchErrors []kgo.FetchError) error {
	for _, fetchErr := range fetchErrors {
		if errors.Is(fetchErr.Err, context.Canceled) {
			continue
		}
		metrics.ConsumerErrorsTotal.WithLabelValues("fetch").Inc()
		c.logger.Error("kafka fetch error",
			"topic", fetchErr.Topic,
			"partition", fetchErr.Partition,
			"err", fetchErr.Err,
		)
		return fmt.Errorf("kafka: fetch: %w", fetchErr.Err)
	}
	return nil
}

// collect decodes records into trades. Every record is returned as processed,
// including ones that fail to decode, so their offsets can be committed.
func (c *Consumer) collect(records []*kgo.Record) ([]*marketdatav1.Trade, []*kgo.Record) {
	trades := make([]*marketdatav1.Trade, 0, len(records))
	processed := make([]*kgo.Record, 0, len(records))
	c.polled.Add(int64(len(records)))

	for _, record := range records {
		metrics.ConsumerRecordsTotal.WithLabelValues(record.Topic).Inc()
		observeE2ELatency(record.Topic, record.Headers, time.Now())

		trade := &marketdatav1.Trade{}
		if err := proto.Unmarshal(record.Value, trade); err != nil {
			metrics.ConsumerErrorsTotal.WithLabelValues("decode").Inc()
			c.logger.Warn("dropping undecodable record",
				"topic", record.Topic,
				"partition", record.Partition,
				"offset", record.Offset,
				"err", err,
			)
			processed = append(processed, record)
			continue
		}
		trades = append(trades, trade)
		processed = append(processed, record)
	}
	return trades, processed
}

// dispatch writes trades to every writer concurrently and waits for them all to
// finish. Errors from all writers are joined so a failure in one sink does not
// hide a failure in another.
func (c *Consumer) dispatch(ctx context.Context, trades []*marketdatav1.Trade) error {
	if len(trades) == 0 {
		return nil
	}

	var wg sync.WaitGroup
	errs := make([]error, len(c.writers))
	for i, writer := range c.writers {
		wg.Add(1)
		go func(i int, writer consumers.TradeWriter) {
			defer wg.Done()
			start := time.Now()
			errs[i] = c.write(ctx, writer, trades)
			metrics.ConsumerWriteDuration.WithLabelValues(writerName(writer)).Observe(time.Since(start).Seconds())
		}(i, writer)
	}
	wg.Wait()

	return errors.Join(errs...)
}

// write persists trades to a single writer, using its batch method when
// available and falling back to trade-by-trade writes otherwise.
func (c *Consumer) write(ctx context.Context, writer consumers.TradeWriter, trades []*marketdatav1.Trade) error {
	if batchWriter, ok := writer.(consumers.BatchTradeWriter); ok {
		if err := batchWriter.WriteTrades(ctx, trades); err != nil {
			return fmt.Errorf("kafka: write batch to %T: %w", writer, err)
		}
		return nil
	}
	for _, trade := range trades {
		if err := writer.WriteTrade(ctx, trade); err != nil {
			return fmt.Errorf("kafka: write trade %q to %T: %w", trade.GetSymbol(), writer, err)
		}
	}
	return nil
}

// inflight reports records polled but not yet committed.
func (c *Consumer) inflight() int64 {
	return c.polled.Load() - c.committed.Load()
}

// writerName returns a stable, package-qualified label for a writer.
func writerName(writer consumers.TradeWriter) string {
	return fmt.Sprintf("%T", writer)
}
