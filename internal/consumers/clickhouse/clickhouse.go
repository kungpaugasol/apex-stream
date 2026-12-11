// Package clickhouse provides a ClickHouse-backed consumer.TradeWriter.
package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kungpaugasol/apex-stream/internal/consumers"
	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
)

const (
	defaultTable = "trades"
	// The sort key includes the producer identity (run_id, seq) so an exact
	// event replay lands on the same key and ReplacingMergeTree collapses it
	// to a single row. ingested_at is the replacement version.
	schema = "(" +
		"symbol LowCardinality(String), " +
		"price Float64, " +
		"quantity Int64, " +
		"timestamp DateTime64(9, 'UTC'), " +
		"run_id String, " +
		"seq UInt64, " +
		"ingested_at DateTime64(9, 'UTC')" +
		") ENGINE = ReplacingMergeTree(ingested_at) " +
		"ORDER BY (symbol, timestamp, run_id, seq)"
)

var tablePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// Config configures the ClickHouse writer.
type Config struct {
	DSN   string
	Table string

	// Connection pool settings. Zero values keep the driver defaults.
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	DialTimeout     time.Duration
}

// Writer batches trades into ClickHouse inserts.
type Writer struct {
	conn  driver.Conn
	table string
}

var _ consumers.TradeWriter = (*Writer)(nil)
var _ consumers.BatchTradeWriter = (*Writer)(nil)

// NewWriter opens a ClickHouse connection from cfg. It does not ping the
// server; call Ping or EnsureSchema before writing.
func NewWriter(cfg Config) (*Writer, error) {
	if cfg.DSN == "" {
		return nil, errors.New("clickhouse: no DSN configured")
	}
	table := cfg.Table
	if table == "" {
		table = defaultTable
	}
	if !tablePattern.MatchString(table) {
		return nil, fmt.Errorf("clickhouse: invalid table %q", table)
	}

	opts, err := ch.ParseDSN(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: parse DSN: %w", err)
	}
	applyPoolOptions(opts, cfg)
	conn, err := ch.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: open: %w", err)
	}
	return NewWriterWithConn(conn, table), nil
}

// applyPoolOptions overrides the DSN-derived connection pool settings with any
// values configured explicitly. Zero values leave the driver defaults intact.
func applyPoolOptions(opts *ch.Options, cfg Config) {
	if cfg.MaxOpenConns > 0 {
		opts.MaxOpenConns = cfg.MaxOpenConns
	}
	if cfg.MaxIdleConns > 0 {
		opts.MaxIdleConns = cfg.MaxIdleConns
	}
	if cfg.ConnMaxLifetime > 0 {
		opts.ConnMaxLifetime = cfg.ConnMaxLifetime
	}
	if cfg.DialTimeout > 0 {
		opts.DialTimeout = cfg.DialTimeout
	}
}

// NewWriterWithConn builds a Writer around an existing connection. The caller
// owns the connection when using this constructor.
func NewWriterWithConn(conn driver.Conn, table string) *Writer {
	if table == "" {
		table = defaultTable
	}
	return &Writer{conn: conn, table: table}
}

// EnsureSchema creates the trades table if it does not exist.
func (w *Writer) EnsureSchema(ctx context.Context) error {
	query := "CREATE TABLE IF NOT EXISTS " + w.table + " " + schema
	if err := w.conn.Exec(ctx, query); err != nil {
		return fmt.Errorf("clickhouse: ensure schema: %w", err)
	}
	return nil
}

// ExactEventCountSQL returns a query that counts distinct producer identities.
// Reconciliation must use uniqExact(run_id, seq) rather than a physical row
// count because ReplacingMergeTree only collapses replays after background
// merges, so the visible row count is not stable.
func (w *Writer) ExactEventCountSQL() string {
	return "SELECT uniqExact(run_id, seq) FROM " + w.table
}

// DuplicateRatio returns the share of physical rows in the trailing window that
// are extra copies of an already-present event identity. Background merges
// eventually collapse those rows, so this is a live estimate of replay pressure
// rather than the correctness gate; reconciliation still uses uniqExact over
// the whole run.
func (w *Writer) DuplicateRatio(ctx context.Context, window time.Duration) (float64, error) {
	if window <= 0 {
		return 0, errors.New("clickhouse: duplicate window must be positive")
	}
	since := time.Now().UTC().Add(-window)
	var rows, unique uint64
	row := w.conn.QueryRow(ctx,
		"SELECT count(), uniqExact(run_id, seq) FROM "+w.table+" WHERE ingested_at >= ?",
		since,
	)
	if err := row.Scan(&rows, &unique); err != nil {
		return 0, fmt.Errorf("clickhouse: sample duplicate ratio: %w", err)
	}
	return duplicateRatio(rows, unique), nil
}

// duplicateRatio computes (rows-unique)/rows, tolerating empty and fully
// collapsed windows.
func duplicateRatio(rows, unique uint64) float64 {
	if rows == 0 || unique >= rows {
		return 0
	}
	return float64(rows-unique) / float64(rows)
}

// WriteTrades inserts all trades in a single prepared batch. The batch is
// validated up front so an invalid trade rejects the whole batch before
// anything is prepared, and any append or send failure aborts the batch so
// ClickHouse never receives a partial insert.
func (w *Writer) WriteTrades(ctx context.Context, trades []*marketdatav1.Trade) error {
	if len(trades) == 0 {
		return nil
	}
	for _, trade := range trades {
		if trade.GetSymbol() == "" {
			return errors.New("clickhouse: trade has empty symbol")
		}
	}

	batch, err := w.conn.PrepareBatch(ctx, "INSERT INTO "+w.table+" (symbol, price, quantity, timestamp, run_id, seq, ingested_at)")
	if err != nil {
		return fmt.Errorf("clickhouse: prepare batch: %w", err)
	}
	defer batch.Close()

	for _, trade := range trades {
		symbol := trade.GetSymbol()
		timestamp := time.Now().UTC()
		if ts := trade.GetTimestamp(); ts != nil {
			timestamp = ts.AsTime().UTC()
		}
		ingestedAt := time.Now().UTC()
		if err := batch.Append(symbol, trade.GetPrice(), trade.GetQuantity(), timestamp, trade.GetRunId(), trade.GetSeq(), ingestedAt); err != nil {
			_ = batch.Abort()
			return fmt.Errorf("clickhouse: append trade %q: %w", symbol, err)
		}
	}

	if err := batch.Send(); err != nil {
		_ = batch.Abort()
		return fmt.Errorf("clickhouse: send batch of %d trades: %w", len(trades), err)
	}
	return nil
}

// WriteTrade inserts a single trade.
func (w *Writer) WriteTrade(ctx context.Context, trade *marketdatav1.Trade) error {
	return w.WriteTrades(ctx, []*marketdatav1.Trade{trade})
}

// Ping verifies connectivity to ClickHouse.
func (w *Writer) Ping(ctx context.Context) error {
	return w.conn.Ping(ctx)
}

// Close releases the underlying connection.
func (w *Writer) Close() error {
	return w.conn.Close()
}
