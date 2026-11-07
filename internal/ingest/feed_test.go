package ingest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"google.golang.org/protobuf/encoding/protodelim"
)

func encodeTrades(t *testing.T, trades ...*marketdatav1.Trade) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	for _, trade := range trades {
		if _, err := protodelim.MarshalTo(&buf, trade); err != nil {
			t.Fatalf("marshal trade: %v", err)
		}
	}
	return &buf
}

func TestReaderFeedReadsUntilEOF(t *testing.T) {
	buf := encodeTrades(t,
		&marketdatav1.Trade{Symbol: "AAPL", Price: 100.5, Quantity: 10},
		&marketdatav1.Trade{Symbol: "MSFT", Price: 200.25, Quantity: 5},
	)
	feed := NewReaderFeed(buf)
	defer feed.Close()

	ctx := context.Background()

	first, err := feed.Next(ctx)
	if err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if got, want := first.GetSymbol(), "AAPL"; got != want {
		t.Errorf("first symbol = %q, want %q", got, want)
	}

	second, err := feed.Next(ctx)
	if err != nil {
		t.Fatalf("second Next: %v", err)
	}
	if got, want := second.GetSymbol(), "MSFT"; got != want {
		t.Errorf("second symbol = %q, want %q", got, want)
	}

	if _, err := feed.Next(ctx); !errors.Is(err, io.EOF) {
		t.Errorf("third Next error = %v, want io.EOF", err)
	}
}

func TestReaderFeedHonorsCancelledContext(t *testing.T) {
	feed := NewReaderFeed(bytes.NewReader(nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := feed.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Next error = %v, want context.Canceled", err)
	}
}

func TestMultiFeedMergesUntilAllExhausted(t *testing.T) {
	one := NewReaderFeed(encodeTrades(t, &marketdatav1.Trade{Symbol: "AAPL"}))
	two := NewReaderFeed(encodeTrades(t, &marketdatav1.Trade{Symbol: "MSFT"}))
	feed := NewMultiFeed(one, two)
	defer feed.Close()

	ctx := context.Background()
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		trade, err := feed.Next(ctx)
		if err != nil {
			t.Fatalf("Next %d: %v", i, err)
		}
		seen[trade.GetSymbol()] = true
	}
	if !seen["AAPL"] || !seen["MSFT"] {
		t.Errorf("seen = %v, want both AAPL and MSFT", seen)
	}

	if _, err := feed.Next(ctx); !errors.Is(err, io.EOF) {
		t.Errorf("final Next error = %v, want io.EOF", err)
	}
}

type fakeFeed struct {
	trades  []*marketdatav1.Trade
	err     error
	started chan struct{}
	block   chan struct{}
	closed  atomic.Bool
}

func (f *fakeFeed) Next(ctx context.Context) (*marketdatav1.Trade, error) {
	if f.started != nil {
		select {
		case <-f.started:
		default:
			close(f.started)
		}
	}
	if len(f.trades) > 0 {
		trade := f.trades[0]
		f.trades = f.trades[1:]
		return trade, nil
	}
	if f.block != nil {
		select {
		case <-f.block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if f.err != nil {
		return nil, f.err
	}
	return nil, io.EOF
}

func (f *fakeFeed) Close() error {
	f.closed.Store(true)
	if f.block != nil {
		select {
		case <-f.block:
		default:
			close(f.block)
		}
	}
	return nil
}
