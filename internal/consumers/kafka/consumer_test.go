package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/consumers"
	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type fakeBatchWriter struct {
	trades  []*marketdatav1.Trade
	batches [][]*marketdatav1.Trade
	err     error
	closed  bool
}

func (w *fakeBatchWriter) WriteTrade(_ context.Context, trade *marketdatav1.Trade) error {
	if w.err != nil {
		return w.err
	}
	w.trades = append(w.trades, trade)
	return nil
}

func (w *fakeBatchWriter) WriteTrades(_ context.Context, trades []*marketdatav1.Trade) error {
	if w.err != nil {
		return w.err
	}
	w.batches = append(w.batches, trades)
	return nil
}

func (w *fakeBatchWriter) Close() error {
	w.closed = true
	return nil
}

type fakeSingleWriter struct {
	trades []*marketdatav1.Trade
	err    error
}

func (w *fakeSingleWriter) WriteTrade(_ context.Context, trade *marketdatav1.Trade) error {
	if w.err != nil {
		return w.err
	}
	w.trades = append(w.trades, trade)
	return nil
}

func (w *fakeSingleWriter) Close() error { return nil }

type blockingWriter struct {
	started chan<- struct{}
	release <-chan struct{}
}

func (w *blockingWriter) WriteTrade(_ context.Context, _ *marketdatav1.Trade) error {
	w.started <- struct{}{}
	<-w.release
	return nil
}

func (w *blockingWriter) Close() error { return nil }

func TestNewConsumerValidatesConfig(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
	}{
		{name: "no brokers", cfg: Config{Topic: "t", Group: "g"}},
		{name: "no topic", cfg: Config{Brokers: []string{"localhost:9092"}, Group: "g"}},
		{name: "no group", cfg: Config{Brokers: []string{"localhost:9092"}, Topic: "t"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewConsumer(tc.cfg, []consumers.TradeWriter{&fakeSingleWriter{}}); err == nil {
				t.Errorf("NewConsumer(%s) returned nil error", tc.name)
			}
		})
	}

	valid := Config{Brokers: []string{"localhost:9092"}, Topic: "t", Group: "g"}
	if _, err := NewConsumer(valid, nil); err == nil {
		t.Error("NewConsumer with no writers returned nil error")
	}
}

func TestCollectDecodesAndSkipsInvalid(t *testing.T) {
	valid, err := proto.Marshal(&marketdatav1.Trade{Symbol: "AAPL", Price: 100})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	records := []*kgo.Record{
		{Topic: "trades", Partition: 0, Offset: 1, Value: valid},
		{Topic: "trades", Partition: 0, Offset: 2, Value: []byte("not-protobuf")},
	}

	c := &Consumer{logger: discardLogger()}
	trades, processed := c.collect(records)

	if len(trades) != 1 || trades[0].GetSymbol() != "AAPL" {
		t.Fatalf("trades = %v, want one AAPL trade", trades)
	}
	if len(processed) != 2 {
		t.Fatalf("processed %d records, want 2", len(processed))
	}
}

func TestDispatchRoutesToBatchAndSingleWriters(t *testing.T) {
	batch := &fakeBatchWriter{}
	single := &fakeSingleWriter{}
	c := &Consumer{writers: []consumers.TradeWriter{batch, single}, logger: discardLogger()}

	trades := []*marketdatav1.Trade{{Symbol: "AAPL"}, {Symbol: "MSFT"}}
	if err := c.dispatch(context.Background(), trades); err != nil {
		t.Fatalf("dispatch: %v", err)
	}

	if len(batch.batches) != 1 || len(batch.batches[0]) != 2 {
		t.Errorf("batch writer batches = %v, want one batch of 2", batch.batches)
	}
	if len(single.trades) != 2 {
		t.Errorf("single writer got %d trades, want 2", len(single.trades))
	}
}

func TestDispatchReturnsWriterError(t *testing.T) {
	writer := &fakeSingleWriter{err: errors.New("redis down")}
	c := &Consumer{writers: []consumers.TradeWriter{writer}, logger: discardLogger()}

	err := c.dispatch(context.Background(), []*marketdatav1.Trade{{Symbol: "AAPL"}})
	if err == nil {
		t.Fatal("dispatch returned nil error")
	}
}

func TestDispatchWritesInParallel(t *testing.T) {
	const n = 2
	started := make(chan struct{}, n)
	release := make(chan struct{})
	writers := make([]consumers.TradeWriter, n)
	for i := range writers {
		writers[i] = &blockingWriter{started: started, release: release}
	}
	c := &Consumer{writers: writers, logger: discardLogger()}

	done := make(chan error, 1)
	go func() {
		done <- c.dispatch(context.Background(), []*marketdatav1.Trade{{Symbol: "AAPL"}})
	}()

	for i := 0; i < n; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d writers started; dispatch is not parallel", i, n)
		}
	}
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("dispatch: %v", err)
	}
}

func TestDispatchJoinsAllWriterErrors(t *testing.T) {
	redisErr := errors.New("redis down")
	clickhouseErr := errors.New("clickhouse down")
	c := &Consumer{
		writers: []consumers.TradeWriter{
			&fakeSingleWriter{err: redisErr},
			&fakeSingleWriter{err: clickhouseErr},
		},
		logger: discardLogger(),
	}

	err := c.dispatch(context.Background(), []*marketdatav1.Trade{{Symbol: "AAPL"}})
	if !errors.Is(err, redisErr) {
		t.Errorf("dispatch error = %v, want it to wrap redis error", err)
	}
	if !errors.Is(err, clickhouseErr) {
		t.Errorf("dispatch error = %v, want it to wrap clickhouse error", err)
	}
}
