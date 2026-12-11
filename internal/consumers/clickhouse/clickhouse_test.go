package clickhouse

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeBatch struct {
	driver.Batch
	rows      [][]any
	sent      bool
	aborted   bool
	appendErr error
	sendErr   error
}

func (b *fakeBatch) Append(values ...any) error {
	if b.appendErr != nil {
		return b.appendErr
	}
	b.rows = append(b.rows, values)
	return nil
}

func (b *fakeBatch) Send() error {
	b.sent = true
	return b.sendErr
}

func (b *fakeBatch) Abort() error {
	b.aborted = true
	return nil
}

func (b *fakeBatch) Close() error { return nil }

type fakeConn struct {
	driver.Conn
	batch    *fakeBatch
	prepared string
	executed string
	closed   bool
}

func (c *fakeConn) PrepareBatch(_ context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	c.prepared = query
	return c.batch, nil
}

func (c *fakeConn) Exec(_ context.Context, query string, _ ...any) error {
	c.executed = query
	return nil
}

func (c *fakeConn) Ping(context.Context) error { return nil }

func (c *fakeConn) Close() error {
	c.closed = true
	return nil
}

func TestNewWriterValidatesConfig(t *testing.T) {
	if _, err := NewWriter(Config{}); err == nil {
		t.Error("NewWriter with no DSN returned nil error")
	}
	if _, err := NewWriter(Config{DSN: "clickhouse://localhost:9000", Table: "bad; DROP"}); err == nil {
		t.Error("NewWriter with invalid table returned nil error")
	}
}

func TestApplyPoolOptionsOverridesConfiguredValues(t *testing.T) {
	opts := &ch.Options{
		MaxOpenConns:    2,
		MaxIdleConns:    1,
		ConnMaxLifetime: 5 * time.Minute,
		DialTimeout:     time.Second,
	}
	applyPoolOptions(opts, Config{
		MaxOpenConns:    16,
		MaxIdleConns:    8,
		ConnMaxLifetime: time.Hour,
		DialTimeout:     10 * time.Second,
	})

	if opts.MaxOpenConns != 16 {
		t.Errorf("MaxOpenConns = %d, want 16", opts.MaxOpenConns)
	}
	if opts.MaxIdleConns != 8 {
		t.Errorf("MaxIdleConns = %d, want 8", opts.MaxIdleConns)
	}
	if opts.ConnMaxLifetime != time.Hour {
		t.Errorf("ConnMaxLifetime = %v, want 1h", opts.ConnMaxLifetime)
	}
	if opts.DialTimeout != 10*time.Second {
		t.Errorf("DialTimeout = %v, want 10s", opts.DialTimeout)
	}
}

func TestApplyPoolOptionsKeepsDefaultsWhenUnset(t *testing.T) {
	opts := &ch.Options{
		MaxOpenConns:    2,
		MaxIdleConns:    1,
		ConnMaxLifetime: 5 * time.Minute,
		DialTimeout:     time.Second,
	}
	applyPoolOptions(opts, Config{})

	if opts.MaxOpenConns != 2 || opts.MaxIdleConns != 1 {
		t.Errorf("pool sizes = %d/%d, want 2/1", opts.MaxOpenConns, opts.MaxIdleConns)
	}
	if opts.ConnMaxLifetime != 5*time.Minute || opts.DialTimeout != time.Second {
		t.Errorf("timeouts = %v/%v, want 5m/1s", opts.ConnMaxLifetime, opts.DialTimeout)
	}
}

func TestWriteTradesAppendsAndSends(t *testing.T) {
	batch := &fakeBatch{}
	conn := &fakeConn{batch: batch}
	writer := NewWriterWithConn(conn, "trades")

	timestamp := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	trades := []*marketdatav1.Trade{
		{Symbol: "AAPL", Price: 100.5, Quantity: 10, Timestamp: timestamppb.New(timestamp), RunId: "run-1", Seq: 1},
		{Symbol: "MSFT", Price: 200.25, Quantity: 5, Timestamp: timestamppb.New(timestamp), RunId: "run-1", Seq: 2},
	}
	if err := writer.WriteTrades(context.Background(), trades); err != nil {
		t.Fatalf("WriteTrades: %v", err)
	}

	if !strings.HasPrefix(conn.prepared, "INSERT INTO trades") {
		t.Errorf("prepared query = %q, want INSERT INTO trades", conn.prepared)
	}
	if len(batch.rows) != 2 {
		t.Fatalf("appended %d rows, want 2", len(batch.rows))
	}
	if got := batch.rows[0][0]; got != "AAPL" {
		t.Errorf("row 0 symbol = %v, want AAPL", got)
	}
	if got := batch.rows[0][3]; got != timestamp {
		t.Errorf("row 0 timestamp = %v, want %v", got, timestamp)
	}
	if got, want := batch.rows[0][4], "run-1"; got != want {
		t.Errorf("row 0 run_id = %v, want %v", got, want)
	}
	if got, want := batch.rows[0][5], uint64(1); got != want {
		t.Errorf("row 0 seq = %v, want %v", got, want)
	}
	if got, want := batch.rows[1][5], uint64(2); got != want {
		t.Errorf("row 1 seq = %v, want %v", got, want)
	}
	if got, ok := batch.rows[0][6].(time.Time); !ok || got.IsZero() {
		t.Errorf("row 0 ingested_at = %v, want a non-zero time.Time", batch.rows[0][6])
	}
	if !batch.sent {
		t.Error("batch was not sent")
	}
}

func TestWriteTradesRejectsEmptySymbolBeforePreparing(t *testing.T) {
	batch := &fakeBatch{}
	conn := &fakeConn{batch: batch}
	writer := NewWriterWithConn(conn, "trades")

	trades := []*marketdatav1.Trade{{Symbol: "AAPL"}, {Symbol: ""}}
	err := writer.WriteTrades(context.Background(), trades)
	if err == nil {
		t.Fatal("WriteTrades with empty symbol returned nil error")
	}
	if conn.prepared != "" {
		t.Errorf("prepared %q despite invalid batch", conn.prepared)
	}
	if len(batch.rows) != 0 {
		t.Errorf("appended %d rows despite invalid batch", len(batch.rows))
	}
}

func TestWriteTradesAbortsOnAppendError(t *testing.T) {
	batch := &fakeBatch{appendErr: errors.New("append failed")}
	writer := NewWriterWithConn(&fakeConn{batch: batch}, "trades")

	err := writer.WriteTrades(context.Background(), []*marketdatav1.Trade{{Symbol: "AAPL"}})
	if err == nil {
		t.Fatal("WriteTrades with append error returned nil error")
	}
	if !batch.aborted {
		t.Error("batch was not aborted")
	}
	if batch.sent {
		t.Error("batch was sent despite append error")
	}
}

func TestWriteTradesAbortsOnSendError(t *testing.T) {
	batch := &fakeBatch{sendErr: errors.New("send failed")}
	writer := NewWriterWithConn(&fakeConn{batch: batch}, "trades")

	err := writer.WriteTrades(context.Background(), []*marketdatav1.Trade{{Symbol: "AAPL"}})
	if err == nil {
		t.Fatal("WriteTrades with send error returned nil error")
	}
	if !batch.aborted {
		t.Error("batch was not aborted")
	}
}

func TestEnsureSchemaCreatesTable(t *testing.T) {
	conn := &fakeConn{batch: &fakeBatch{}}
	writer := NewWriterWithConn(conn, "apex.trades")

	if err := writer.EnsureSchema(context.Background()); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	if !strings.Contains(conn.executed, "CREATE TABLE IF NOT EXISTS apex.trades") {
		t.Errorf("executed query = %q, want CREATE TABLE", conn.executed)
	}
	for _, want := range []string{
		"run_id String",
		"seq UInt64",
		"ingested_at DateTime64(9, 'UTC')",
		"ENGINE = ReplacingMergeTree(ingested_at)",
		"ORDER BY (symbol, timestamp, run_id, seq)",
	} {
		if !strings.Contains(conn.executed, want) {
			t.Errorf("executed query missing %q: %q", want, conn.executed)
		}
	}
}

func TestExactEventCountSQLUsesProducerIdentity(t *testing.T) {
	writer := NewWriterWithConn(&fakeConn{batch: &fakeBatch{}}, "trades")
	if got, want := writer.ExactEventCountSQL(), "SELECT uniqExact(run_id, seq) FROM trades"; got != want {
		t.Errorf("ExactEventCountSQL = %q, want %q", got, want)
	}
}

func TestCloseClosesConnection(t *testing.T) {
	conn := &fakeConn{batch: &fakeBatch{}}
	writer := NewWriterWithConn(conn, "trades")
	if err := writer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !conn.closed {
		t.Error("connection was not closed")
	}
}

func TestDuplicateRatio(t *testing.T) {
	tests := []struct {
		name   string
		rows   uint64
		unique uint64
		want   float64
	}{
		{name: "empty", rows: 0, unique: 0, want: 0},
		{name: "no duplicates", rows: 100, unique: 100, want: 0},
		{name: "one replay", rows: 101, unique: 100, want: 1.0 / 101.0},
		{name: "fully collapsed", rows: 100, unique: 120, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := duplicateRatio(tt.rows, tt.unique); got != tt.want {
				t.Errorf("duplicateRatio(%d, %d) = %v, want %v", tt.rows, tt.unique, got, tt.want)
			}
		})
	}
}
