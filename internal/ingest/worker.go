package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"github.com/kungpaugasol/apex-stream/internal/metrics"
)

// shutdownFlushTimeout bounds how long buffered trades may be flushed after the
// run context is cancelled.
const shutdownFlushTimeout = 5 * time.Second

// Worker reads trades from a Feed and publishes each one via a Publisher.
type Worker struct {
	feed          Feed
	publisher     Publisher
	logger        *slog.Logger
	source        string
	topic         string
	batchSize     int
	flushInterval time.Duration
}

// Option configures a Worker.
type Option func(*Worker)

// WithSource sets the source label used in logs and metrics.
func WithSource(source string) Option {
	return func(w *Worker) { w.source = source }
}

// WithTopic sets the topic label used in metrics.
func WithTopic(topic string) Option {
	return func(w *Worker) { w.topic = topic }
}

// WithBatchSize sets the maximum number of trades to buffer before publishing.
// Values below 1 are treated as 1. Batches are only combined when the publisher
// implements BatchPublisher.
func WithBatchSize(size int) Option {
	return func(w *Worker) {
		if size < 1 {
			size = 1
		}
		w.batchSize = size
	}
}

// WithFlushInterval sets how long a partial batch may wait before it is
// published. Values below or equal to zero disable periodic flushing, so
// partial batches are only flushed when the batch fills or the feed ends.
func WithFlushInterval(interval time.Duration) Option {
	return func(w *Worker) { w.flushInterval = interval }
}

// WithLogger sets the logger used by the worker.
func WithLogger(logger *slog.Logger) Option {
	return func(w *Worker) {
		if logger != nil {
			w.logger = logger
		}
	}
}

// NewWorker builds a Worker that consumes feed and publishes through publisher.
func NewWorker(feed Feed, publisher Publisher, opts ...Option) *Worker {
	w := &Worker{
		feed:          feed,
		publisher:     publisher,
		logger:        slog.Default(),
		source:        "unknown",
		topic:         "unknown",
		batchSize:     1,
		flushInterval: time.Second,
	}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

// Run reads and publishes trades until the feed is exhausted or ctx is
// cancelled. It returns io.EOF as nil, and any read or publish failure as an
// error. Buffered trades are flushed before returning. The feed and publisher
// are closed on exit.
func (w *Worker) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var closeOnce sync.Once
	closeFeed := func() {
		closeOnce.Do(func() {
			_ = w.feed.Close()
		})
	}
	defer closeFeed()
	defer w.closePublisher()

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-runCtx.Done():
			closeFeed()
		case <-done:
		}
	}()

	type result struct {
		trade *marketdatav1.Trade
		err   error
	}
	incoming := make(chan result)
	go func() {
		for {
			trade, err := w.feed.Next(runCtx)
			select {
			case incoming <- result{trade: trade, err: err}:
			case <-runCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	batch := make([]*marketdatav1.Trade, 0, w.batchSize)
	flush := func(fctx context.Context) error {
		if len(batch) == 0 {
			return nil
		}
		if err := w.publishBatch(fctx, batch); err != nil {
			if fctx.Err() != nil {
				w.logger.Info("publish cancelled", "source", w.source)
				batch = batch[:0]
				return nil
			}
			metrics.IngestErrorsTotal.WithLabelValues(w.source, "publish").Inc()
			return err
		}
		batch = batch[:0]
		return nil
	}

	var ticker *time.Ticker
	if w.flushInterval > 0 {
		ticker = time.NewTicker(w.flushInterval)
		defer ticker.Stop()
	}
	var tick <-chan time.Time
	if ticker != nil {
		tick = ticker.C
	}

	for {
		select {
		case <-runCtx.Done():
			// Give buffered trades a bounded chance to reach Kafka even though
			// the run context has been cancelled.
			shutdownCtx, shutdownCancel := context.WithTimeout(
				context.WithoutCancel(ctx), shutdownFlushTimeout)
			err := flush(shutdownCtx)
			shutdownCancel()
			if err != nil {
				return err
			}
			w.logger.Info("feed read cancelled", "source", w.source)
			return nil

		case <-tick:
			if err := flush(runCtx); err != nil {
				return err
			}

		case res := <-incoming:
			if res.err != nil {
				if flushErr := flush(runCtx); flushErr != nil {
					return flushErr
				}
				if errors.Is(res.err, io.EOF) {
					w.logger.Info("feed exhausted", "source", w.source)
					return nil
				}
				if runCtx.Err() != nil {
					w.logger.Info("feed read cancelled", "source", w.source)
					return nil
				}
				metrics.IngestErrorsTotal.WithLabelValues(w.source, "read").Inc()
				return fmt.Errorf("read feed: %w", res.err)
			}

			metrics.IngestReadTotal.WithLabelValues(w.source).Inc()
			batch = append(batch, res.trade)
			if len(batch) >= w.batchSize {
				if err := flush(runCtx); err != nil {
					return err
				}
			}
		}
	}
}

func (w *Worker) publishBatch(ctx context.Context, trades []*marketdatav1.Trade) error {
	start := time.Now()
	err := w.publish(ctx, trades)
	metrics.IngestPublishDuration.WithLabelValues(w.source, w.topic).Observe(time.Since(start).Seconds())
	if err != nil {
		return err
	}
	for _, trade := range trades {
		metrics.IngestPublishedTotal.WithLabelValues(w.source, w.topic).Inc()
		w.logger.Debug("published trade", "symbol", trade.GetSymbol(), "source", w.source)
	}
	return nil
}

func (w *Worker) publish(ctx context.Context, trades []*marketdatav1.Trade) error {
	if publisher, ok := w.publisher.(BatchPublisher); ok {
		if err := publisher.PublishBatch(ctx, trades); err != nil {
			return fmt.Errorf("publish %d trades: %w", len(trades), err)
		}
		return nil
	}
	for _, trade := range trades {
		if err := w.publisher.Publish(ctx, trade); err != nil {
			return fmt.Errorf("publish trade %q: %w", trade.GetSymbol(), err)
		}
	}
	return nil
}

func (w *Worker) closePublisher() {
	if err := w.publisher.Close(); err != nil {
		w.logger.Error("closing publisher", "err", err, "source", w.source)
	}
}
