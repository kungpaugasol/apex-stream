package redis

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newTestWriter(t *testing.T) (*Writer, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: server.Addr(), MaxRetries: -1})
	writer := NewWriterWithClient(client, "test:")
	t.Cleanup(func() { _ = writer.Close() })
	return writer, server
}

func TestNewWriterValidatesConfig(t *testing.T) {
	if _, err := NewWriter(Config{}); err == nil {
		t.Error("NewWriter with no address returned nil error")
	}
}

func TestWriteTradeStoresLatestTrade(t *testing.T) {
	writer, server := newTestWriter(t)

	timestamp := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	trade := &marketdatav1.Trade{
		Symbol:    "AAPL",
		Price:     100.5,
		Quantity:  10,
		Timestamp: timestamppb.New(timestamp),
	}
	if err := writer.WriteTrade(context.Background(), trade); err != nil {
		t.Fatalf("WriteTrade: %v", err)
	}

	key := "test:trades:last:AAPL"
	if got := server.HGet(key, "symbol"); got != "AAPL" {
		t.Errorf("symbol = %q, want AAPL", got)
	}
	if got := server.HGet(key, "quantity"); got != "10" {
		t.Errorf("quantity = %q, want 10", got)
	}
	price, err := strconv.ParseFloat(server.HGet(key, "price"), 64)
	if err != nil || price != 100.5 {
		t.Errorf("price = %q (%v), want 100.5", server.HGet(key, "price"), err)
	}
	if got := server.HGet(key, "timestamp"); got != strconv.FormatInt(timestamp.UnixNano(), 10) {
		t.Errorf("timestamp = %q, want %d", got, timestamp.UnixNano())
	}
}

func TestWriteTradesStoresEverySymbol(t *testing.T) {
	writer, server := newTestWriter(t)

	timestamp := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	trades := []*marketdatav1.Trade{
		{Symbol: "AAPL", Price: 100.5, Quantity: 10, Timestamp: timestamppb.New(timestamp)},
		{Symbol: "MSFT", Price: 200.25, Quantity: 5, Timestamp: timestamppb.New(timestamp)},
	}
	if err := writer.WriteTrades(context.Background(), trades); err != nil {
		t.Fatalf("WriteTrades: %v", err)
	}

	if got := server.HGet("test:trades:last:AAPL", "quantity"); got != "10" {
		t.Errorf("AAPL quantity = %q, want 10", got)
	}
	key := "test:trades:last:MSFT"
	if got := server.HGet(key, "symbol"); got != "MSFT" {
		t.Errorf("MSFT symbol = %q, want MSFT", got)
	}
	if got := server.HGet(key, "timestamp"); got != strconv.FormatInt(timestamp.UnixNano(), 10) {
		t.Errorf("MSFT timestamp = %q, want %d", got, timestamp.UnixNano())
	}
}

func TestWriteTradesEmptyIsNoop(t *testing.T) {
	writer, _ := newTestWriter(t)
	if err := writer.WriteTrades(context.Background(), nil); err != nil {
		t.Fatalf("WriteTrades(nil) = %v, want nil", err)
	}
}

func TestWriteTradesRejectsEmptySymbolWithoutWriting(t *testing.T) {
	writer, server := newTestWriter(t)

	trades := []*marketdatav1.Trade{{Symbol: "AAPL"}, {Symbol: ""}}
	if err := writer.WriteTrades(context.Background(), trades); err == nil {
		t.Fatal("WriteTrades with empty symbol returned nil error")
	}
	if server.Exists("test:trades:last:AAPL") {
		t.Error("valid trade was written despite an invalid trade in the batch")
	}
}

func TestWriteTradesWrapsClientError(t *testing.T) {
	writer, server := newTestWriter(t)
	server.Close()

	err := writer.WriteTrades(context.Background(), []*marketdatav1.Trade{{Symbol: "AAPL"}})
	if err == nil {
		t.Fatal("WriteTrades after server close returned nil error")
	}
	if !strings.Contains(err.Error(), "write 1 trades") {
		t.Fatalf("WriteTrades error = %v, want wrapped batch context", err)
	}
}

func TestWriteTradeRejectsEmptySymbol(t *testing.T) {
	writer, _ := newTestWriter(t)
	if err := writer.WriteTrade(context.Background(), &marketdatav1.Trade{}); err == nil {
		t.Error("WriteTrade with empty symbol returned nil error")
	}
}

func TestWriteTradeWrapsClientError(t *testing.T) {
	writer, server := newTestWriter(t)
	server.Close()

	err := writer.WriteTrade(context.Background(), &marketdatav1.Trade{Symbol: "AAPL"})
	if err == nil {
		t.Fatal("WriteTrade after server close returned nil error")
	}
	if !strings.Contains(err.Error(), "write trade") {
		t.Fatalf("WriteTrade error = %v, want wrapped context", err)
	}
}
