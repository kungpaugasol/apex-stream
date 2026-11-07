package ingest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
)

type fakePublisher struct {
	mu      sync.Mutex
	trades  []*marketdatav1.Trade
	err     error
	closed  bool
	closeMu sync.Mutex
}

func (p *fakePublisher) Publish(_ context.Context, trade *marketdatav1.Trade) error {
	if p.err != nil {
		return p.err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.trades = append(p.trades, trade)
	return nil
}

func (p *fakePublisher) Close() error {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	p.closed = true
	return nil
}

func (p *fakePublisher) published() []*marketdatav1.Trade {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]*marketdatav1.Trade(nil), p.trades...)
}

type fakeBatchPublisher struct {
	mu      sync.Mutex
	batches [][]*marketdatav1.Trade
	err     error
}

func (p *fakeBatchPublisher) Publish(ctx context.Context, trade *marketdatav1.Trade) error {
	return p.PublishBatch(ctx, []*marketdatav1.Trade{trade})
}

func (p *fakeBatchPublisher) PublishBatch(_ context.Context, trades []*marketdatav1.Trade) error {
	if p.err != nil {
		return p.err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.batches = append(p.batches, append([]*marketdatav1.Trade(nil), trades...))
	return nil
}

func (p *fakeBatchPublisher) Close() error { return nil }

func (p *fakeBatchPublisher) batchSizes() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	sizes := make([]int, len(p.batches))
	for i, batch := range p.batches {
		sizes[i] = len(batch)
	}
	return sizes
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestWorkerPublishesAllTrades(t *testing.T) {
	feed := &fakeFeed{trades: []*marketdatav1.Trade{
		{Symbol: "AAPL", Price: 100, Quantity: 1},
		{Symbol: "MSFT", Price: 200, Quantity: 2},
	}}
	pub := &fakePublisher{}

	worker := NewWorker(feed, pub, WithSource("test"), WithTopic("trades"), WithLogger(discardLogger()))
	if err := worker.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}

	got := pub.published()
	if len(got) != 2 {
		t.Fatalf("published %d trades, want 2", len(got))
	}
	if got[0].GetSymbol() != "AAPL" || got[1].GetSymbol() != "MSFT" {
		t.Errorf("published symbols = %q, %q; want AAPL, MSFT", got[0].GetSymbol(), got[1].GetSymbol())
	}
	if !feed.closed.Load() {
		t.Error("feed was not closed")
	}
	if !pub.closed {
		t.Error("publisher was not closed")
	}
}

func TestWorkerReturnsPublishError(t *testing.T) {
	feed := &fakeFeed{trades: []*marketdatav1.Trade{{Symbol: "AAPL"}}}
	pub := &fakePublisher{err: errors.New("broker down")}

	worker := NewWorker(feed, pub, WithLogger(discardLogger()))
	err := worker.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "publish trade") {
		t.Fatalf("Run error = %v, want publish error", err)
	}
}

func TestWorkerReturnsReadError(t *testing.T) {
	feed := &fakeFeed{err: errors.New("connection reset")}
	pub := &fakePublisher{}

	worker := NewWorker(feed, pub, WithLogger(discardLogger()))
	err := worker.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "read feed") {
		t.Fatalf("Run error = %v, want read error", err)
	}
}

func TestWorkerBatchesTrades(t *testing.T) {
	trades := []*marketdatav1.Trade{
		{Symbol: "A"}, {Symbol: "B"}, {Symbol: "C"}, {Symbol: "D"}, {Symbol: "E"},
	}
	pub := &fakeBatchPublisher{}

	worker := NewWorker(&fakeFeed{trades: trades}, pub,
		WithBatchSize(2),
		WithLogger(discardLogger()),
	)
	if err := worker.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if got, want := pub.batchSizes(), []int{2, 2, 1}; !reflect.DeepEqual(got, want) {
		t.Errorf("batch sizes = %v, want %v", got, want)
	}
}

func TestWorkerFlushesPartialBatchOnInterval(t *testing.T) {
	feed := &fakeFeed{
		trades: []*marketdatav1.Trade{{Symbol: "A"}, {Symbol: "B"}},
		block:  make(chan struct{}),
	}
	pub := &fakeBatchPublisher{}

	ctx, cancel := context.WithCancel(context.Background())
	worker := NewWorker(feed, pub,
		WithBatchSize(100),
		WithFlushInterval(10*time.Millisecond),
		WithLogger(discardLogger()),
	)
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()

	deadline := time.After(time.Second)
	for {
		if got := pub.batchSizes(); len(got) == 1 && got[0] == 2 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("partial batch was not flushed, batch sizes = %v", pub.batchSizes())
		case <-time.After(5 * time.Millisecond):
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}
}

func TestWorkerStopsOnContextCancel(t *testing.T) {
	feed := &fakeFeed{started: make(chan struct{}), block: make(chan struct{})}
	pub := &fakePublisher{}

	ctx, cancel := context.WithCancel(context.Background())
	worker := NewWorker(feed, pub, WithLogger(discardLogger()))

	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()

	<-feed.started
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}
}
